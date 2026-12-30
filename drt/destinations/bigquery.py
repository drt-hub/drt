"""BigQuery destination — write records back to BigQuery tables.

Supports:

- INSERT (append, ``config.mode: insert``) via the streaming insert API
  (``insert_rows_json``), which reports per-row errors.
- MERGE (upsert, ``config.mode: merge``) — partition a batch into contiguous
  runs with the same exact key set, load each run into a per-sync temp table
  (``<table>_drt_tmp_<run-id>``) via ``load_table_from_json``, and issue a
  ``MERGE INTO target USING tmp ON <upsert_key>`` whose UPDATE / INSERT column
  lists contain only that run's present fields. BigQuery load + MERGE are
  job-level, so merge error handling is run-level (coarser than the per-row
  staging used by the Snowflake / Databricks destinations).
- ``sync.mode: replace`` (#1055) — load-job replacement, with two strategies:
  - ``replace_strategy: truncate`` (default) — the first batch uses
    ``WRITE_TRUNCATE`` and later batches use ``WRITE_APPEND``. This avoids
    BigQuery's streaming-buffer restriction on ``TRUNCATE TABLE``.
  - ``replace_strategy: swap`` — load the same way into a
    ``<table>__drt_swap_<run-id>`` shadow, then atomically overwrite the target with a
    copy job using ``WRITE_TRUNCATE`` and drop the shadow.
- ``sync.mode: mirror`` (#1055) — MERGE each batch, stage its observed keys in
  ``<table>__drt_mirror_keys_<run-id>``, then delete target rows missing from that key
  table in :meth:`finalize_sync`. ``mirror.strategy: destination`` (the
  default), ``mirror.scope``, and ``mirror.strategy: diff`` are supported;
  ``tracked`` is rejected explicitly. Diff mirror stages only the exact keys
  the source snapshot classified as removed and deletes their matches.

Auth mirrors the BigQuery source: Application Default Credentials by default,
or a service-account ``keyfile``.

Install: ``pip install drt-core[bigquery]`` (``google-cloud-bigquery``).

The MERGE-via-temp-table approach and the ADC / keyfile auth are based on the
original contribution by @PFCAaron12 (Gloria Aaron) in
https://github.com/drt-hub/drt/pull/584; reshaped here to drt's ``Destination``
protocol (``load`` returning a ``SyncResult``, per-row error capture, and
``config.mode`` dispatch).
"""

from __future__ import annotations

import os
import unicodedata
from typing import Any
from uuid import uuid4

from drt.config.models import BigQueryDestinationConfig, DestinationConfig, SyncOptions
from drt.config.query_tags import normalize_bigquery_label
from drt.destinations.base import SyncResult
from drt.destinations.row_errors import RowError, record_row_error
from drt.destinations.sql_base import _union_columns
from drt.destinations.sql_utils import (
    check_mirror_supported,
    unsupported_tracked_scope_msg,
)
from drt.engine.guards import (
    delete_guards_enabled,
    judge_delete_guards,
    run_cleanup_preserving_guard,
    verify_committed_delete,
)

_SWAP_SUFFIX = "__drt_swap"
_MIRROR_KEYS_SUFFIX = "__drt_mirror_keys"
_MIRROR_DIFF_KEYS_SUFFIX = "__drt_mirror_keys_diff"
_TMP_SUFFIX = "_drt_tmp"


class BigQueryDestination:
    """Write records into BigQuery tables."""

    @classmethod
    def backfill_unsupported_reason(cls, config: DestinationConfig) -> str | None:
        """Only keyed MERGE is replay-safe; streaming INSERT may duplicate."""
        if not isinstance(config, BigQueryDestinationConfig):
            return "the destination config is not a BigQuery config"
        if config.mode != "merge":
            return "destination.mode must be 'merge'; 'insert' is append-only"
        if not config.upsert_key:
            return "destination.upsert_key must contain at least one column"
        return None

    identifiers_case_insensitive = True

    def __init__(self) -> None:
        self._replace_started = False
        self._swap_shadow_created = False
        self._swap_table_id: str | None = None
        self._mirror_keys_table_id: str | None = None
        self._mirror_aborted = False
        self._run_id = uuid4().hex[:8]

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, BigQueryDestinationConfig)
        self._validate_sync_options(config, sync_options)
        if not records:
            return SyncResult()

        self._validate_records(records)
        table_id = self._table_id(config)

        if sync_options.mode == "mirror":
            self._validate_sql_columns(records)
            self._validate_mirror(records, config, sync_options)
        elif sync_options.mode != "replace" and config.mode == "merge":
            self._validate_sql_columns(records)
            self._validate_upsert_keys_present(records, config.upsert_key)

        client = self._build_client(config)
        if sync_options.mode == "replace":
            return self._replace(client, table_id, records, sync_options)
        if sync_options.mode == "mirror":
            mirror_diff = sync_options.mirror is not None and sync_options.mirror.strategy == "diff"
            return self._merge(
                client,
                table_id,
                records,
                config,
                sync_options,
                # Diff mirror consumes the source-side removed-key list at
                # finalize time. Staging added/changed keys here would mix
                # them into that exact-delete set.
                mirror=not mirror_diff,
            )

        result = SyncResult()
        if config.mode == "insert":
            self._insert(client, table_id, records, sync_options, result)
        elif config.mode == "merge":
            self._merge(client, table_id, records, config, sync_options, result)
        else:
            raise ValueError(f"Unsupported mode: {config.mode}")

        return result

    def _insert(
        self,
        client: Any,
        table_id: str,
        records: list[dict[str, Any]],
        sync_options: SyncOptions,
        result: SyncResult,
    ) -> None:
        """Append via the streaming insert API, mapping per-row errors."""
        # insert_rows_json returns a list of {"index": int, "errors": [...]}
        # dicts — empty means every row landed.
        errors = client.insert_rows_json(table_id, records)
        failed_indices = {e.get("index") for e in errors if "index" in e}
        if errors and not failed_indices:
            # Errors without row indices — treat the whole batch as failed.
            failed_indices = set(range(len(records)))

        for i, row in enumerate(records):
            if i in failed_indices:
                msg = next(
                    (str(e.get("errors", e)) for e in errors if e.get("index") == i),
                    "insert failed",
                )
                record_row_error(
                    result,
                    i,
                    str(row)[:200],
                    RuntimeError(msg),
                    error_message=msg,
                )
            else:
                result.success += 1

        if failed_indices and sync_options.on_error == "fail":
            raise RuntimeError(f"BigQuery insert failed for {len(failed_indices)} row(s)")

    def _merge(
        self,
        client: Any,
        table_id: str,
        records: list[dict[str, Any]],
        config: BigQueryDestinationConfig,
        sync_options: SyncOptions,
        result: SyncResult | None = None,
        *,
        mirror: bool = False,
    ) -> SyncResult:
        """Upsert via one typed temp load + MERGE per key-signature run.

        Each load and MERGE is a BigQuery *job* (unlike ``_insert``'s
        streaming-insert REST call, which has no job to label), so every job
        gets ``labels`` from ``sync_options._query_tags`` (#768). A run's
        columns come from key presence, not value: an explicit ``None`` is
        staged and written as NULL, while an omitted key is absent from that
        run's UPDATE / INSERT clauses and therefore cannot NULL-clobber a
        target value (#1134).

        BigQuery has no transaction spanning the independently committed jobs.
        Under ``on_error: skip`` a failed run is reported at its original batch
        indexes and later runs continue; under ``fail`` processing stops, but
        earlier completed runs remain committed.
        """
        keys = config.upsert_key
        assert keys  # guarded in load() / _validate_mirror()
        if result is None:
            result = SyncResult()
        tmp_table_id = self._scratch_table_id(table_id, _TMP_SUFFIX)
        labels = self._labels(sync_options._query_tags)
        mirror_keys_staged = False

        try:
            target_schema = self._get_target_schema(client, table_id)
        except Exception as e:
            if mirror and not mirror_keys_staged:
                # Without a complete source-key staging set, the final
                # anti-join could delete rows this run actually observed.
                self._mirror_aborted = True
            result.failed += len(records)
            result.row_errors.extend(
                RowError(
                    batch_index=i,
                    record_preview=str(record)[:200],
                    http_status=None,
                    error_message=str(e),
                )
                for i, record in enumerate(records)
            )
            client.delete_table(tmp_table_id, not_found_ok=True)
            if sync_options.on_error == "fail":
                if mirror:
                    self._cleanup_mirror_staging(client)
                raise
            return result

        # A typo in an override must fail before staging or MERGE. BigQuery
        # identifiers are case-insensitive, so validation follows the same
        # folding used to resolve the policy below.
        self._validate_write_policy_overrides(sync_options, target_schema)

        try:
            try:
                if mirror:
                    # Mirror deletion needs the complete source-key set even
                    # though the upserts below are split by sparse signature.
                    self._stage_mirror_keys(
                        client,
                        table_id,
                        records,
                        keys,
                        sync_options,
                        labels,
                        target_schema,
                    )
                    mirror_keys_staged = True
            except Exception as e:
                if mirror and not mirror_keys_staged:
                    # Without a complete source-key staging set, the final
                    # anti-join could delete rows this run actually observed.
                    self._mirror_aborted = True
                result.failed += len(records)
                result.row_errors.extend(
                    RowError(
                        batch_index=i,
                        record_preview=str(record)[:200],
                        http_status=None,
                        error_message=str(e),
                    )
                    for i, record in enumerate(records)
                )
                if sync_options.on_error == "fail":
                    if mirror:
                        self._cleanup_mirror_staging(client)
                    raise
                return result

            base_index = 0
            for merge_columns, run_records in self._contiguous_signature_runs(records):
                try:
                    client.load_table_from_json(
                        run_records,
                        tmp_table_id,
                        job_config=self._load_job_config(
                            labels,
                            write_disposition="truncate",
                            schema=self._schema_for_columns(target_schema, merge_columns),
                        ),
                    ).result()

                    on_clause = " AND ".join(
                        [f"T.{self._quote_column(k)} = S.{self._quote_column(k)}" for k in keys]
                    )
                    update_cols = [c for c in merge_columns if c not in keys]
                    fill_cols = sync_options.fill_empty_columns(
                        update_cols,
                        case_insensitive=self.identifiers_case_insensitive,
                    )
                    string_cols = self._target_string_columns(target_schema)

                    def update_assignment(column: str) -> str:
                        quoted = self._quote_column(column)
                        if column not in fill_cols:
                            # Keep default-policy SQL byte-identical to the
                            # sparse MERGE introduced by #1134/#1137.
                            return f"{quoted} = S.{quoted}"
                        target = f"T.{quoted}"
                        empty = f"{target} IS NULL"
                        if column.lower() in string_cols:
                            # BigQuery has no typeof(). TRIM is legal only for
                            # STRING, so schema decides whether blank text is
                            # empty; every other type is NULL-only.
                            empty += f" OR TRIM({target}) = ''"
                        return f"{quoted} = CASE WHEN {empty} THEN S.{quoted} ELSE {target} END"

                    update_set = ", ".join(update_assignment(column) for column in update_cols)
                    insert_cols = ", ".join(self._quote_column(c) for c in merge_columns)
                    insert_vals = ", ".join([f"S.{self._quote_column(c)}" for c in merge_columns])
                    matched = f"WHEN MATCHED THEN UPDATE SET {update_set} " if update_cols else ""

                    merge_sql = (
                        f"MERGE {self._quote_table(table_id)} T "
                        f"USING {self._quote_table(tmp_table_id)} S "
                        f"ON {on_clause} "
                        f"{matched}"
                        f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
                    )
                    client.query(
                        merge_sql,
                        job_config=self._query_job_config(labels),
                    ).result()
                    result.success += len(run_records)
                except Exception as e:
                    result.failed += len(run_records)
                    result.row_errors.extend(
                        RowError(
                            batch_index=base_index + i,
                            record_preview=str(record)[:200],
                            http_status=None,
                            error_message=str(e),
                        )
                        for i, record in enumerate(run_records)
                    )
                    if sync_options.on_error == "fail":
                        if mirror:
                            self._cleanup_mirror_staging(client)
                        raise
                base_index += len(run_records)
        finally:
            client.delete_table(tmp_table_id, not_found_ok=True)

        return result

    @staticmethod
    def _contiguous_signature_runs(
        records: list[dict[str, Any]],
    ) -> list[tuple[list[str], list[dict[str, Any]]]]:
        """Partition records by contiguous exact key signature (#1134).

        Runs preserve input order, including when an earlier signature appears
        again after a different one. Column order is the first record's order
        within each run, matching :meth:`BaseSqlDestination`'s #1091 helper.
        """
        if not records:
            return []
        runs: list[tuple[list[str], list[dict[str, Any]]]] = []
        run_columns = list(records[0].keys())
        run_signature = frozenset(run_columns)
        run_records: list[dict[str, Any]] = [records[0]]
        for record in records[1:]:
            signature = frozenset(record.keys())
            if signature == run_signature:
                run_records.append(record)
                continue
            runs.append((run_columns, run_records))
            run_columns = list(record.keys())
            run_signature = signature
            run_records = [record]
        runs.append((run_columns, run_records))
        return runs

    def _replace(
        self,
        client: Any,
        table_id: str,
        records: list[dict[str, Any]],
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Load one replace batch via atomic BigQuery load-job dispositions."""
        swap = sync_options.replace_strategy == "swap"
        destination = self._scratch_table_id(table_id, _SWAP_SUFFIX) if swap else table_id
        labels = self._labels(sync_options._query_tags)
        result = SyncResult()

        try:
            if swap and not self._swap_shadow_created:
                # Seed the shadow from the target so its schema, partitioning,
                # and clustering match. The copied rows are immediately
                # discarded: copy jobs do not copy the target's streaming
                # buffer, so this shadow is safe to TRUNCATE even when the
                # live target is not (#1055).
                client.copy_table(
                    table_id,
                    destination,
                    job_config=self._copy_job_config(labels),
                ).result()
                # Track the shadow as soon as the copy succeeds so the
                # unconditional reset hook can remove it even if the
                # following TRUNCATE or a later source batch fails.
                self._swap_table_id = table_id
                client.query(
                    f"TRUNCATE TABLE {self._quote_table(destination)}",
                    job_config=self._query_job_config(labels),
                ).result()
                self._swap_shadow_created = True

            disposition = "append" if swap or self._replace_started else "truncate"
            client.load_table_from_json(
                records,
                destination,
                job_config=self._load_job_config(labels, write_disposition=disposition),
            ).result()
            result.success = len(records)
            if not swap:
                self._replace_started = True
        except Exception as e:
            result.failed = len(records)
            result.row_errors.extend(
                RowError(
                    batch_index=i,
                    record_preview=str(record)[:200],
                    http_status=None,
                    error_message=str(e),
                )
                for i, record in enumerate(records)
            )
            if sync_options.on_error == "fail":
                if swap:
                    try:
                        client.delete_table(destination, not_found_ok=True)
                    finally:
                        self._reset_swap_state()
                else:
                    self._replace_started = False
                raise
        return result

    def _stage_mirror_keys(
        self,
        client: Any,
        table_id: str,
        records: list[dict[str, Any]],
        upsert_key: list[str],
        sync_options: SyncOptions,
        labels: dict[str, str] | None,
        target_schema: list[Any] | None,
        *,
        scratch_suffix: str = _MIRROR_KEYS_SUFFIX,
    ) -> None:
        """Stage key records with the target's types, never an IN list.

        The empty CTAS copies the key/scope column types from the target. The
        subsequent JSON load appends into that existing schema, so an all-NULL
        scope in the first destination-strategy batch cannot be autodetected as
        STRING and conflict with a typed value in a later batch. Diff strategy
        reuses the same typed path for its exact removed-key set.
        """
        scope = sync_options.mirror.scope if sync_options.mirror is not None else None
        columns = list(dict.fromkeys([*upsert_key, *(scope or [])]))
        column_sql = ", ".join(self._quote_column(c) for c in columns)
        keys_table_id = self._scratch_table_id(table_id, scratch_suffix)
        keys_table = self._quote_table(keys_table_id)
        if self._mirror_keys_table_id is None:
            sql = (
                f"CREATE OR REPLACE TABLE {keys_table} AS "
                f"SELECT {column_sql} FROM {self._quote_table(table_id)} WHERE FALSE"
            )
            client.query(sql, job_config=self._query_job_config(labels)).result()
            # Record ownership immediately after CTAS so any later load error
            # is cleaned by the fail path / reset_write_state.
            self._mirror_keys_table_id = keys_table_id
        key_records = [{column: record[column] for column in columns} for record in records]
        client.load_table_from_json(
            key_records,
            keys_table_id,
            job_config=self._load_job_config(
                labels,
                write_disposition="append",
                schema=self._schema_for_columns(target_schema, columns),
            ),
        ).result()

    def finalize_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """Finish a swap replace or the mirror delete pass."""
        assert isinstance(config, BigQueryDestinationConfig)
        # This must run before every no-op guard below. In particular, a
        # removal-only ``mirror.strategy: diff`` run never calls load(); if
        # finalize silently returned here, the engine would promote the new
        # source snapshot and permanently forget the removed keys.
        self._validate_sync_options(config, sync_options)
        if sync_options.mode == "mirror":
            if sync_options._interrupted:
                # The staged keys cover only the processed source prefix.
                # Leave cleanup to the engine's unconditional
                # reset_write_state() hook; never run the destructive DELETE.
                return None
            return self._finalize_mirror(config, sync_options)
        if sync_options.mode == "replace" and sync_options.replace_strategy != "swap":
            self._replace_started = False
            return None
        if (
            sync_options.mode != "replace"
            or not self._swap_shadow_created
            or self._swap_table_id is None
        ):
            return None

        client = self._build_client(config)
        table_id = self._swap_table_id
        shadow_table_id = self._scratch_table_id(table_id, _SWAP_SUFFIX)
        labels = self._labels(sync_options._query_tags)
        try:
            if delete_guards_enabled(sync_options):
                self._judge_swap(client, config, sync_options, table_id, shadow_table_id, labels)
            client.copy_table(
                shadow_table_id,
                table_id,
                job_config=self._copy_job_config(labels),
            ).result()
            return SyncResult()
        finally:
            try:
                run_cleanup_preserving_guard(
                    lambda: client.delete_table(shadow_table_id, not_found_ok=True)
                )
            finally:
                self._reset_swap_state()

    def _finalize_mirror(
        self,
        config: BigQueryDestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        if sync_options.mirror is not None and sync_options.mirror.strategy == "diff":
            return self._finalize_mirror_diff(config, sync_options)

        keys_table_id = self._mirror_keys_table_id
        if keys_table_id is None:
            self._mirror_aborted = False
            return None

        client = self._build_client(config)
        labels = self._labels(sync_options._query_tags)
        try:
            if self._mirror_aborted:
                return None
            upsert_key = config.upsert_key
            assert upsert_key  # guarded by _validate_mirror()
            key_match = " AND ".join(
                [f"T.{self._quote_column(c)} = K.{self._quote_column(c)}" for c in upsert_key]
            )
            scope = sync_options.mirror.scope if sync_options.mirror is not None else None
            scope_prefix = ""
            if scope:
                # BigQuery rejects a correlated EXISTS that isn't a plain
                # equality (IS NOT DISTINCT FROM fails: "LEFT SEMI JOIN
                # cannot be used without ... equality"); TO_JSON_STRING keeps
                # it an equality while mapping NULL to 'null' on both sides.
                scope_match = " AND ".join(
                    [
                        f"TO_JSON_STRING(T.{self._quote_column(c)}) = "
                        f"TO_JSON_STRING(K.{self._quote_column(c)})"
                        for c in scope
                    ]
                )
                scope_prefix = (
                    f"EXISTS (SELECT 1 FROM {self._quote_table(keys_table_id)} K "
                    f"WHERE {scope_match}) AND "
                )
            target = self._quote_table(self._table_id(config))
            predicate = (
                f"{scope_prefix}NOT EXISTS "
                f"(SELECT 1 FROM {self._quote_table(keys_table_id)} K WHERE {key_match})"
            )
            sql = f"DELETE FROM {target} AS T WHERE {predicate}"
            counted = baseline = None
            if delete_guards_enabled(sync_options):
                counted = self._count_rows(
                    client, f"SELECT COUNT(*) FROM {target} AS T WHERE {predicate}", labels
                )
                if sync_options.guards.max_delete_pct is not None:  # type: ignore[union-attr]
                    baseline_where = f" WHERE {scope_prefix[: -len(' AND ')]}" if scope else ""
                    baseline = self._count_rows(
                        client, f"SELECT COUNT(*) FROM {target} AS T{baseline_where}", labels
                    )
                # Nothing has been deleted yet: a refusal here is a clean stop.
                judge_delete_guards(sync_options, deletes=counted, baseline=baseline)
            job = client.query(sql, job_config=self._query_job_config(labels))
            job.result()
            if counted is not None:
                verify_committed_delete(
                    sync_options,
                    counted=counted,
                    actual=self._affected_rows(job),
                    baseline=baseline,
                )
            return SyncResult()
        finally:
            try:
                run_cleanup_preserving_guard(
                    lambda: client.delete_table(keys_table_id, not_found_ok=True)
                )
            finally:
                self._mirror_keys_table_id = None
                self._mirror_aborted = False

    def _finalize_mirror_diff(
        self,
        config: BigQueryDestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """Delete exactly the keys source-side snapshot diff marked removed.

        A removal-only run never calls :meth:`load`, so this path owns the
        complete scratch-table lifecycle. Removed values are loaded into an
        empty target-shaped table rather than interpolated into a giant
        ``IN`` predicate; that also preserves composite-key types.
        """
        removed_keys = sync_options._diff_removed_keys
        if not removed_keys:
            return None

        self._validate_records(removed_keys)
        self._validate_sql_columns(removed_keys)
        self._validate_mirror(removed_keys, config, sync_options)

        table_id = self._table_id(config)
        client = self._build_client(config)
        labels = self._labels(sync_options._query_tags)
        upsert_key = config.upsert_key
        assert upsert_key  # guarded by _validate_sync_options()
        try:
            target_schema = self._get_target_schema(client, table_id)
            self._stage_mirror_keys(
                client,
                table_id,
                removed_keys,
                upsert_key,
                sync_options,
                labels,
                target_schema,
                scratch_suffix=_MIRROR_DIFF_KEYS_SUFFIX,
            )
            keys_table_id = self._mirror_keys_table_id
            assert keys_table_id is not None
            key_match = " AND ".join(
                [f"T.{self._quote_column(c)} = K.{self._quote_column(c)}" for c in upsert_key]
            )
            predicate = (
                f"EXISTS (SELECT 1 FROM {self._quote_table(keys_table_id)} K WHERE {key_match})"
            )
            sql = f"DELETE FROM {self._quote_table(table_id)} AS T WHERE {predicate}"
            counted = None
            if delete_guards_enabled(sync_options):
                # Diff reports no percentage baseline: max_delete_pct fails closed.
                counted = self._count_rows(
                    client,
                    f"SELECT COUNT(*) FROM {self._quote_table(table_id)} AS T WHERE {predicate}",
                    labels,
                )
                judge_delete_guards(sync_options, deletes=counted, baseline=None)
            job = client.query(sql, job_config=self._query_job_config(labels))
            job.result()
            if counted is not None:
                verify_committed_delete(
                    sync_options,
                    counted=counted,
                    actual=self._affected_rows(job),
                    baseline=None,
                )
            return SyncResult()
        finally:
            run_cleanup_preserving_guard(lambda: self._cleanup_mirror_staging(client))

    # --- run-time delete guards (#1218 part 2) ----------------------------
    def _count_rows(self, client: Any, sql: str, labels: Any) -> int:
        rows = list(client.query(sql, job_config=self._query_job_config(labels)).result())
        return int(rows[0][0])

    @staticmethod
    def _affected_rows(job: Any) -> int | None:
        """Rows the DML job reports; ``None`` when absent or implausible."""
        value = getattr(job, "num_dml_affected_rows", None)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return None
        return value

    def _judge_swap(
        self,
        client: Any,
        config: BigQueryDestinationConfig,
        sync_options: SyncOptions,
        table_id: str,
        shadow_table_id: str,
        labels: Any,
    ) -> None:
        """Compare the shadow table with the live one before the copy overwrites it."""
        live = self._quote_table(table_id)
        shadow = self._quote_table(shadow_table_id)
        live_rows = self._count_rows(client, f"SELECT COUNT(*) FROM {live}", labels)
        upsert_key = list(config.upsert_key or [])
        if upsert_key:
            # BigQuery rejects IS NOT DISTINCT FROM in a correlated EXISTS;
            # TO_JSON_STRING keeps it an equality and maps NULL to 'null' on both sides.
            match = " AND ".join(
                f"TO_JSON_STRING(L.{self._quote_column(c)}) = "
                f"TO_JSON_STRING(S.{self._quote_column(c)})"
                for c in upsert_key
            )
            deletes = self._count_rows(
                client,
                f"SELECT COUNT(*) FROM {live} AS L "
                f"WHERE NOT EXISTS (SELECT 1 FROM {shadow} AS S WHERE {match})",
                labels,
            )
        else:
            # A keyless replace cannot tell replacement rows from deleted rows:
            # the documented cardinality-only fallback.
            shadow_rows = self._count_rows(client, f"SELECT COUNT(*) FROM {shadow}", labels)
            deletes = max(live_rows - shadow_rows, 0)
        judge_delete_guards(sync_options, deletes=deletes, baseline=live_rows)

    def _cleanup_mirror_staging(self, client: Any) -> None:
        if self._mirror_keys_table_id is not None:
            client.delete_table(self._mirror_keys_table_id, not_found_ok=True)
        self._mirror_keys_table_id = None
        self._mirror_aborted = False

    def _reset_swap_state(self) -> None:
        self._swap_shadow_created = False
        self._swap_table_id = None

    def _scratch_table_id(self, table_id: str, suffix: str) -> str:
        """Return a BigQuery-safe scratch id unique to this write run."""
        return f"{table_id}{suffix}_{self._run_id}"

    def reset_write_state(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Drop incomplete per-run staging and clear all write bookkeeping.

        Unlike :meth:`finalize_sync`, the engine calls this hook on every exit
        path, including a source failure after one or more batches. Cleanup is
        best-effort: attempt every known table, retain the first failure for
        the engine's warning path, and always clear in-memory state so a reused
        destination instance starts its next run fresh.
        """
        assert isinstance(config, BigQueryDestinationConfig)

        cleanup_table_ids: list[str] = []
        if self._swap_table_id is not None:
            cleanup_table_ids.append(self._scratch_table_id(self._swap_table_id, _SWAP_SUFFIX))
        if self._mirror_keys_table_id is not None:
            cleanup_table_ids.append(self._mirror_keys_table_id)

        cleanup_error: Exception | None = None
        try:
            if cleanup_table_ids:
                try:
                    client = self._build_client(config)
                except Exception as exc:  # noqa: BLE001 — best-effort cleanup hook
                    cleanup_error = exc
                else:
                    for table_id in cleanup_table_ids:
                        try:
                            client.delete_table(table_id, not_found_ok=True)
                        except Exception as exc:  # noqa: BLE001 — try remaining tables
                            if cleanup_error is None:
                                cleanup_error = exc
        finally:
            self._replace_started = False
            self._reset_swap_state()
            self._mirror_keys_table_id = None
            self._mirror_aborted = False
            self._run_id = uuid4().hex[:8]
            sync_options._interrupted = False

        if cleanup_error is not None:
            raise cleanup_error

    def _validate_sync_options(
        self,
        config: BigQueryDestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Reject unsupported run shapes before any BigQuery operation."""
        mirror = sync_options.mirror
        if sync_options.mode == "mirror":
            if "$" in config.table:
                raise ValueError(
                    "sync.mode: mirror is not supported for BigQuery "
                    f"partition-decorated target {config.table!r}; target the "
                    "base table instead."
                )
            if mirror is not None and mirror.strategy == "tracked":
                raise ValueError(unsupported_tracked_scope_msg("bigquery"))
            check_mirror_supported(
                config,
                sync_options,
                "bigquery",
                # BigQuery supports scope with destination strategy. The tracked
                # strategy was rejected explicitly just above.
                supports_tracked_scope=True,
                supports_diff_strategy=True,
            )

        if (
            sync_options.mode == "replace"
            and sync_options.replace_strategy == "swap"
            and "$" in config.table
        ):
            raise ValueError(
                "replace_strategy: swap is not supported for BigQuery "
                f"partition-decorated target {config.table!r}; use "
                "replace_strategy: truncate to replace that partition."
            )

        if (
            sync_options.mode != "mirror"
            and config.mode == "insert"
            and sync_options.uses_fill_empty
        ):
            raise ValueError(
                "sync.write_policy: fill_empty needs destination.mode: merge (or sync.mode: "
                "mirror); mode: insert appends rows and would ignore the policy."
            )

    def _validate_mirror(
        self,
        records: list[dict[str, Any]],
        config: BigQueryDestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        mirror = sync_options.mirror
        assert config.upsert_key
        self._validate_upsert_keys_present(records, config.upsert_key)
        null_key_indices = [
            i
            for i, record in enumerate(records)
            if any(record[key] is None for key in config.upsert_key)
        ]
        if null_key_indices:
            raise ValueError(
                "sync.mode: mirror does not support NULL destination.upsert_key "
                f"values (record indexes: {null_key_indices})"
            )
        if mirror is not None and mirror.scope:
            missing = [c for c in mirror.scope if not all(c in record for record in records)]
            if missing:
                raise ValueError(
                    "mirror.scope columns missing from the model output: "
                    f"{missing} (available: {sorted(_union_columns(records))})"
                )

    def _validate_records(self, records: list[dict[str, Any]]) -> None:
        empty = [i for i, record in enumerate(records) if not record]
        if empty:
            raise ValueError(f"records at index {empty} have no fields at all -- nothing to write")

    def _validate_sql_columns(self, records: list[dict[str, Any]]) -> None:
        for column in _union_columns(records):
            self._validate_identifier("column", column)

    def _validate_upsert_keys_present(
        self, records: list[dict[str, Any]], upsert_key: list[str] | None
    ) -> None:
        if not upsert_key:
            raise ValueError("upsert_key is required for merge mode")
        missing = [c for c in upsert_key if not all(c in record for record in records)]
        if missing:
            raise ValueError(
                f"upsert_key columns missing from the model output: {missing} "
                "(every record must include every upsert_key column)"
            )

    @staticmethod
    def _validate_identifier(kind: str, value: str) -> str:
        unsafe = any(char in {"`", "\\"} or unicodedata.category(char) == "Cc" for char in value)
        if not value or unsafe:
            raise ValueError(f"Invalid BigQuery {kind} identifier: {value!r}")
        return value

    def _table_id(self, config: BigQueryDestinationConfig) -> str:
        project = self._validate_identifier("project", config.project)
        dataset = self._validate_identifier("dataset", config.dataset)
        table = self._validate_identifier("table", config.table)
        return f"{project}.{dataset}.{table}"

    def _quote_column(self, column: str) -> str:
        return f"`{self._validate_identifier('column', column)}`"

    @staticmethod
    def _quote_table(table_id: str) -> str:
        return f"`{table_id}`"

    def get_table_name(self, config: DestinationConfig) -> str:
        """Implement the read-only ``QueryableDestination`` capability."""
        assert isinstance(config, BigQueryDestinationConfig)
        return self._table_id(config)

    def execute_test_query(self, config: DestinationConfig, query: str) -> int:
        """Run a validation SELECT and return its first scalar result."""
        assert isinstance(config, BigQueryDestinationConfig)
        client = self._build_client(config)
        rows = client.query(query, job_config=None).result()
        row = next(iter(rows), None)
        if row is None:
            return 0
        try:
            value = row[0]
        except (KeyError, IndexError, TypeError):
            value = next(iter(dict(row).values()))
        return int(value)

    def supported_modes(self) -> frozenset[str]:
        """Declare the advanced sync modes implemented by BigQuery (#1055)."""
        return frozenset({"replace", "mirror"})

    def supported_write_policies(self) -> frozenset[str]:
        """BigQuery honours ``fill_empty`` in the MERGE update clause (#1238)."""
        return frozenset({"overwrite", "fill_empty"})

    def _labels(self, query_tags: dict[str, str] | None) -> dict[str, str] | None:
        """BigQuery-safe label dict from the raw tag payload (#768), or
        ``None`` when tagging is off — see :func:`normalize_bigquery_label`
        for the constraint (lowercase ``[a-z0-9_-]``, <=63 chars)."""
        if not query_tags:
            return None
        return {
            normalize_bigquery_label(k): normalize_bigquery_label(v) for k, v in query_tags.items()
        }

    def _load_job_config(
        self,
        labels: dict[str, str] | None,
        *,
        write_disposition: str | None = None,
        schema: list[Any] | None = None,
    ) -> Any:
        if labels is None and write_disposition is None and schema is None:
            return None
        from google.cloud import bigquery

        kwargs: dict[str, Any] = {}
        if labels is not None:
            kwargs["labels"] = labels
        if write_disposition is not None:
            dispositions = {
                "truncate": bigquery.WriteDisposition.WRITE_TRUNCATE,
                "append": bigquery.WriteDisposition.WRITE_APPEND,
            }
            kwargs["write_disposition"] = dispositions[write_disposition]
        if schema is not None:
            kwargs["schema"] = schema
            kwargs["autodetect"] = False
        return bigquery.LoadJobConfig(**kwargs)

    @staticmethod
    def _get_target_schema(client: Any, table_id: str) -> list[Any] | None:
        """Fetch a target schema once for all staging loads in this batch."""
        from google.api_core.exceptions import NotFound

        try:
            return list(client.get_table(table_id).schema)
        except NotFound:
            # Preserve load_table_from_json's existing autodetect behavior for
            # a target that does not exist yet.
            return None

    @staticmethod
    def _validate_write_policy_overrides(
        sync_options: SyncOptions,
        target_schema: list[Any] | None,
    ) -> None:
        """Require override names to exist in the target schema (#1238)."""
        if target_schema is None or not sync_options.write_policy_overrides:
            return
        known = {str(field.name).lower() for field in target_schema}
        unknown = sorted(
            column for column in sync_options.write_policy_overrides if column.lower() not in known
        )
        if unknown:
            raise ValueError(
                f"sync.write_policy_overrides names column(s) {unknown} that are not columns "
                "of the destination table; check the spelling."
            )

    @staticmethod
    def _target_string_columns(target_schema: list[Any] | None) -> set[str]:
        """Case-folded scalar STRING columns; unavailable schemas are conservative."""
        if target_schema is None:
            return set()
        return {
            str(field.name).lower()
            for field in target_schema
            if str(field.field_type).upper() == "STRING" and str(field.mode).upper() != "REPEATED"
        }

    @staticmethod
    def _schema_for_columns(
        target_schema: list[Any] | None,
        columns: list[str],
    ) -> list[Any] | None:
        """Select target fields in input order, or retain autodetect fallback."""
        if target_schema is None:
            return None
        fields_by_name = {field.name: field for field in target_schema}
        if any(column not in fields_by_name for column in columns):
            # A partial explicit schema would reject or discard fields absent
            # from the target. Keep the pre-existing autodetect path instead.
            return None
        return [fields_by_name[column] for column in columns]

    def _query_job_config(self, labels: dict[str, str] | None) -> Any:
        if labels is None:
            return None
        from google.cloud import bigquery

        return bigquery.QueryJobConfig(labels=labels)

    def _copy_job_config(self, labels: dict[str, str] | None) -> Any:
        from google.cloud import bigquery

        kwargs: dict[str, Any] = {
            "write_disposition": bigquery.WriteDisposition.WRITE_TRUNCATE,
        }
        if labels is not None:
            kwargs["labels"] = labels
        return bigquery.CopyJobConfig(**kwargs)

    def test_connection(self, config: DestinationConfig) -> None:
        """Test access to the configured target table without creating a job.

        ``get_table`` requires ``bigquery.tables.get``, which is included in
        the same ``roles/bigquery.dataEditor`` role used by the documented
        minimal append-only credential. This avoids requiring the broader
        project-level ``bigquery.jobs.create`` permission just to validate.
        """
        assert isinstance(config, BigQueryDestinationConfig)
        client = self._build_client(config)
        table_id = self._table_id(config)
        client.get_table(table_id)

    def _build_client(self, config: BigQueryDestinationConfig) -> Any:
        """Build a BigQuery client (ADC by default, or a service-account keyfile)."""
        try:
            from google.cloud import bigquery
        except ImportError as e:
            raise ImportError(
                "BigQuery destination requires: pip install drt-core[bigquery]"
            ) from e

        if config.method == "keyfile":
            if not config.keyfile:
                raise ValueError("keyfile is required when method is 'keyfile'.")
            from google.oauth2 import service_account

            creds = service_account.Credentials.from_service_account_file(  # type: ignore[no-untyped-call]
                os.path.expanduser(config.keyfile)
            )
            return bigquery.Client(
                project=config.project,
                credentials=creds,
                location=config.location,
            )

        return bigquery.Client(project=config.project, location=config.location)
