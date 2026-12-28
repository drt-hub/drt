"""Snowflake destination — write data back to Snowflake tables.

Supports:
- INSERT (append, ``config.mode: insert``)
- MERGE (upsert using key columns, ``config.mode: merge``)
- ``sync.mode: replace`` (#434) — full table replace, two strategies:
  - ``replace_strategy: truncate`` (default) — ``TRUNCATE`` (once) then INSERT.
  - ``replace_strategy: swap`` — write to a per-run shadow
    ``<table>__drt_swap_<16 hex>`` built with ``CREATE TABLE ... LIKE`` (copies clustering keys,
    but NOT masking / row-access policies or tags), then an atomic
    ``ALTER TABLE ... SWAP WITH`` in :meth:`finalize_sync`. ``SWAP WITH``
    preserves grants (role privileges) on the original name; tables that rely
    on column policies should re-apply them or front the table with a
    policy-bearing view. First run (target absent) falls through to a
    direct write.
- ``sync.mode: mirror`` (#340 Step 4) — MERGE upsert, then end-of-sync
  ``DELETE FROM ... WHERE upsert_key NOT IN (observed)`` from
  :meth:`finalize_sync`. Mirror mode forces the MERGE write path
  regardless of ``config.mode``, so users only need to set
  ``destination.upsert_key`` and ``sync.mode: mirror``.

Install: snowflake-connector-python.
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import Any

from drt.config.credentials import resolve_env
from drt.config.hooks import (
    HookSqlValidationError,
    validate_hook_sql_shape,
    validate_snowflake_hook_sql_shape,
)
from drt.config.models import DestinationConfig, SnowflakeDestinationConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.destinations.row_errors import record_row_error
from drt.destinations.sql_base import BaseSqlDestination, _union_columns
from drt.destinations.sql_utils import check_mirror_supported, tagged_cursor
from drt.sources.base import HookExecutionStatement, HookStatementOutcome
from drt.sources.hooks import dbapi_hook_executor, safe_error_code

_SWAP_SUFFIX = "__drt_swap"
_SWAP_RUN_SUFFIX = "__drt_swap_"
_SWAP_TOKEN_LENGTH = 16
_MAX_IDENTIFIER_LENGTH = 255
MAX_SWAP_SHADOWS = 3
logger = logging.getLogger(__name__)


def _is_snowflake_statement_timeout(exc: BaseException) -> bool:
    """Recognize Snowflake's server-side statement timeout outcome."""
    return any(
        getattr(exc, name, None) in {604, "604", "57014"}
        for name in ("errno", "sqlstate", "errorcode")
    )


class _SnowflakeHookStatementNotAllowed(Exception):
    """Marker for a hook outside Snowflake's single-DML safety contract."""


def _validate_snowflake_hook_statement(sql: str, *, original_sql: str | None = None) -> None:
    """Validate authored SQL and the final tagged text without leaking SQL."""
    try:
        if original_sql is not None:
            validate_snowflake_hook_sql_shape(original_sql)
        validate_hook_sql_shape(sql)
        stripped = sql.rstrip()
        semicolon = stripped.find(";")
        if semicolon >= 0 and semicolon != len(stripped) - 1:
            raise HookSqlValidationError("multiple statements")
    except HookSqlValidationError:
        raise _SnowflakeHookStatementNotAllowed from None


def _value_clause(columns: list[str], schema_map: dict[str, str] | None) -> tuple[str, list[str]]:
    """Build the per-row value clause for an INSERT and the JSON column list.

    Layer 3 (#317): VARIANT / OBJECT / ARRAY columns (category ``json``) must be
    loaded via ``PARSE_JSON``. Snowflake **disallows functions in a ``VALUES``
    clause**, so when any column needs wrapping we switch to the ``SELECT`` form
    (``INSERT INTO t (cols) SELECT %s, PARSE_JSON(%s)``). With no JSON columns
    the clause is the unchanged ``VALUES (%s, %s, ...)`` — byte-identical to
    pre-#317 behaviour.

    Returns ``(clause, json_columns)`` where ``clause`` already includes the
    ``VALUES (...)`` / ``SELECT ...`` keyword.
    """
    exprs: list[str] = []
    json_columns: list[str] = []
    # Snowflake's INFORMATION_SCHEMA returns column names in their stored case
    # (UPPERCASE for unquoted DDL) while source record keys are usually
    # lowercase — fold both sides so PARSE_JSON wrapping actually fires for the
    # common unquoted-table + lowercase-key pipeline (#317 review).
    folded = {str(k).lower(): v for k, v in schema_map.items()} if schema_map is not None else None
    for col in columns:
        if folded is not None and folded.get(str(col).lower()) == "json":
            exprs.append("PARSE_JSON(%s)")
            json_columns.append(col)
        else:
            exprs.append("%s")
    if json_columns:
        return "SELECT " + ", ".join(exprs), json_columns
    return "VALUES (" + ", ".join(exprs) + ")", json_columns


def _bind_row(row: dict[str, Any], columns: list[str], json_columns: list[str]) -> list[Any]:
    """Order a row's values to ``columns``; ``json.dumps`` the JSON columns so
    ``PARSE_JSON`` receives a JSON string."""
    js = set(json_columns)
    return [json.dumps(row.get(c), default=str) if c in js else row.get(c) for c in columns]


# #988: a MERGE ... USING (VALUES ...) statement replaces the old CREATE TEMP
# TABLE staging step, so `sync.mode: mirror` no longer needs schema-level
# CREATE TABLE on Snowflake at all (staging via a physical temp table was the
# one remaining DDL requirement after #987 fixed the finalize-side diff).
# Verified live against a real account: 1000 rows x 3 columns (3000 scalar
# bind params) executed in well under a second with no degradation across
# 10/25/50/100/250/500/1000-row checkpoints; an unbounded single statement
# (tried up to 32000 rows in an earlier, cruder probe) became impractically
# slow. This budget stays comfortably under the verified-safe ceiling while
# scaling down automatically for wide tables, the same shape as
# databricks.py's `_rows_per_chunk` (driven by a different, driver-imposed
# limit there — Snowflake's own ceiling isn't documented, see #988).
_MERGE_PARAM_BUDGET = 2000


def _rows_per_merge_chunk(n_cols: int) -> int:
    """How many rows fit in one VALUES-sourced MERGE under the verified budget."""
    return max(1, _MERGE_PARAM_BUDGET // max(1, n_cols))


def _merge_using_subquery(
    columns: list[str], schema_map: dict[str, str] | None, n_rows: int
) -> str:
    """Build the ``(SELECT ... FROM (VALUES ...) AS t(...))`` subquery that
    sources a MERGE's ``USING`` clause from ``n_rows`` worth of scalar-bound
    values, instead of a physical staging table.

    PARSE_JSON wraps JSON-category columns in the outer SELECT rather than
    inside the VALUES clause itself — Snowflake disallows functions inside
    ``VALUES()`` (the same reason ``_value_clause`` switches a plain INSERT
    to ``SELECT`` form for #317's Layer 3 JSON columns; applying PARSE_JSON
    to the *projection* of a literal VALUES table hits neither restriction).
    Generic ``v0..vN`` aliases on the VALUES table (rather than the real
    column names) sidestep any edge case where a column name collides with a
    SQL keyword when used as a bare alias.
    """
    folded = {str(k).lower(): v for k, v in schema_map.items()} if schema_map is not None else None
    alias_names = [f"v{i}" for i in range(len(columns))]
    select_parts = [
        f"PARSE_JSON({alias_names[i]}) AS {col}"
        if folded is not None and folded.get(str(col).lower()) == "json"
        else f"{alias_names[i]} AS {col}"
        for i, col in enumerate(columns)
    ]
    row_placeholder = "(" + ", ".join(["%s"] * len(columns)) + ")"
    values_sql = ", ".join([row_placeholder] * n_rows)
    return (
        f"SELECT {', '.join(select_parts)} FROM (VALUES {values_sql}) "
        f"AS t({', '.join(alias_names)})"
    )


def _build_merge_sql(
    table_fq: str,
    columns: list[str],
    upsert_key: list[str],
    using_subquery: str,
    fill_cols: set[str] | frozenset[str] = frozenset(),
    null_only_cols: set[str] | frozenset[str] = frozenset(),
) -> str:
    """Build the full ``MERGE INTO ... USING (<subquery>) AS source`` statement.

    ``fill_cols`` (``write_policy: fill_empty``, #1238) keep a stored value
    unless it is NULL, ``''`` or only spaces. The STRING cast is for the
    comparison only, so non-text values such as ``0`` remain non-empty.
    ``null_only_cols`` (a subset of ``fill_cols``, semi-structured columns) are
    empty only when NULL: their text form is not what drt compares, and a
    VARIANT holding ``\"\"`` is a value.
    """
    key_clause = " AND ".join([f"target.{k} = source.{k}" for k in upsert_key])
    update_cols = [c for c in columns if c not in upsert_key]

    def _assignment(c: str) -> str:
        if c not in fill_cols:
            return f"{c} = source.{c}"
        if c in null_only_cols:
            return f"{c} = CASE WHEN target.{c} IS NULL THEN source.{c} ELSE target.{c} END"
        return (
            f"{c} = CASE WHEN target.{c} IS NULL OR TRIM(target.{c}::STRING) = '' "
            f"THEN source.{c} ELSE target.{c} END"
        )

    update_clause = ", ".join(_assignment(c) for c in update_cols)
    insert_cols = ", ".join(columns)
    insert_vals = ", ".join([f"source.{c}" for c in columns])
    matched_clause = f"WHEN MATCHED THEN UPDATE SET {update_clause}" if update_cols else ""
    return f"""
        MERGE INTO {table_fq} target
        USING ({using_subquery}) AS source
        ON {key_clause}
        {matched_clause}
        WHEN NOT MATCHED THEN INSERT ({insert_cols})
        VALUES ({insert_vals})
    """


class SnowflakeDestination(BaseSqlDestination):
    """Write records into Snowflake tables."""

    @classmethod
    def backfill_unsupported_reason(cls, config: DestinationConfig) -> str | None:
        """Only keyed MERGE is replay-safe; INSERT is append-only."""
        if not isinstance(config, SnowflakeDestinationConfig):
            return "the destination config is not a Snowflake config"
        if config.mode != "merge":
            return "destination.mode must be 'merge'; 'insert' is append-only"
        if not config.upsert_key:
            return "destination.upsert_key must contain at least one column"
        return None

    identifiers_case_insensitive = True

    def __init__(self) -> None:
        super().__init__()
        # Snowflake-only first-run fall-through: target table doesn't exist
        # yet, so replace-swap writes straight to it and skips the swap.
        self._swap_direct_write: bool = False
        self._swap_shadow: str | None = None
        self._swap_delivery_unknown: bool = False
        # Run-time guards (#1218): True between an explicit BEGIN and its
        # COMMIT/ROLLBACK, so ``_commit_mirror`` knows to issue a real COMMIT.
        self._guard_txn_open: bool = False

    def _resolve_schema(self, config: SnowflakeDestinationConfig) -> dict[str, str] | None:
        """Column → type-category map for the target table, cached per sync.

        Returns ``None`` (Layer 3 inactive) when ``introspect_schema`` is off or
        introspection is unavailable.
        """
        if not config.introspect_schema:
            return None
        if config.table not in self._schema_cache:
            from drt.destinations.schema import describe_columns

            self._schema_cache[config.table] = describe_columns(config)
        return self._schema_cache[config.table]

    def _validate_mirror_scope(
        self,
        records: list[dict[str, Any]],
        config: Any,
        sync_options: SyncOptions,
    ) -> None:
        assert isinstance(config, SnowflakeDestinationConfig)
        check_mirror_supported(
            config,
            sync_options,
            "snowflake",
            supports_tracked_scope=True,
            supports_diff_strategy=True,
        )
        if (
            sync_options.mode == "mirror"
            and sync_options.mirror is not None
            and sync_options.mirror.scope
        ):
            # #1091: require every record to have every scope column (see
            # BaseSqlDestination._validate_mirror_scope's docstring for why
            # a per-record omission, not just records[0], must reject —
            # tightened after Codex review on #1135).
            missing = [
                c for c in sync_options.mirror.scope if not all(c in record for record in records)
            ]
            if missing:
                raise ValueError(
                    "mirror.scope columns missing from the model output: "
                    f"{missing} (available: {sorted(_union_columns(records))})"
                )

    def _load_replace(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: SnowflakeDestinationConfig,
    ) -> SyncResult:
        """``replace_strategy: truncate`` — TRUNCATE once, then INSERT rows.

        Built per contiguous key-signature run (#1091), not once for the
        whole batch — a column absent from a run is omitted from that
        run's INSERT, letting the destination's own DEFAULT apply, rather
        than binding an explicit NULL that would override it (caught in
        Codex review on #1135).
        """
        del conn
        assert isinstance(config, SnowflakeDestinationConfig)
        result = SyncResult()
        table_fq = f"{config.database}.{config.schema_}.{table}"
        schema_map = self._resolve_schema(config)

        if not self._replace_truncated:
            cur.execute(f"TRUNCATE TABLE {table_fq}")
            self._replace_truncated = True

        base_index = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            col_list = ", ".join(run_columns)
            value_clause, json_cols = _value_clause(run_columns, schema_map)
            sql = f"INSERT INTO {table_fq} ({col_list}) {value_clause}"
            self._insert_rows(
                cur,
                sql,
                run_records,
                sync_options,
                result,
                run_columns,
                json_cols,
                base_index=base_index,
            )
            base_index += len(run_records)
        return result

    def _load_replace_swap(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: SnowflakeDestinationConfig,
    ) -> SyncResult:
        """``replace_strategy: swap`` — write to a shadow table; SWAP in finalize.

        First batch: if the target table doesn't exist yet, fall through to a
        direct write (no shadow, no swap). Otherwise build a unique shadow with
        ``CREATE TABLE ... LIKE`` (carries clustering keys).
        """
        del conn
        assert isinstance(config, SnowflakeDestinationConfig)
        result = SyncResult()
        table_fq = f"{config.database}.{config.schema_}.{table}"
        schema_map = self._resolve_schema(config)
        if not self._swap_shadow_created and not self._swap_direct_write:
            self._swap_shadow = self._new_swap_shadow_name(table_fq)
        shadow_fq = self._swap_shadow

        if not self._swap_shadow_created and not self._swap_direct_write:
            if self._target_exists(cur, config):
                assert shadow_fq is not None
                self._refuse_leftover_shadows(cur, config, table)
                try:
                    cur.execute(f"CREATE TABLE {shadow_fq} LIKE {table_fq}")
                except Exception:
                    self._drop_abandoned_shadow(config, shadow_fq)
                    raise
                self._swap_shadow_created = True
                self._swap_table = table_fq
            else:
                # First run: nothing to swap against — write straight to target.
                self._swap_direct_write = True

        write_fq = table_fq if self._swap_direct_write else shadow_fq
        assert write_fq is not None

        try:
            # Built per contiguous key-signature run (#1091) — see
            # _load_replace's docstring for why.
            base_index = 0
            for run_columns, run_records in self._contiguous_signature_runs(records):
                col_list = ", ".join(run_columns)
                value_clause, json_cols = _value_clause(run_columns, schema_map)
                sql = f"INSERT INTO {write_fq} ({col_list}) {value_clause}"
                self._insert_rows(
                    cur,
                    sql,
                    run_records,
                    sync_options,
                    result,
                    run_columns,
                    json_cols,
                    base_index=base_index,
                )
                base_index += len(run_records)
        except Exception:
            # on_error=fail mid-swap: drop the half-built shadow and reset so a
            # re-run starts clean. (Direct-write path has no shadow to drop.)
            if self._swap_shadow_created:
                assert shadow_fq is not None
                try:
                    cur.execute(f"DROP TABLE IF EXISTS {shadow_fq}")
                except Exception as cleanup_error:
                    logger.warning(
                        "Could not drop swap shadow table %s: %s", shadow_fq, cleanup_error
                    )
                finally:
                    self._reset_swap_state()
            raise
        return result

    def _load_upsert(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        config: SnowflakeDestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del conn
        assert isinstance(config, SnowflakeDestinationConfig)
        result = SyncResult()
        table_fq = f"{config.database}.{config.schema_}.{config.table}"
        schema_map = self._resolve_schema(config)
        effective_mode = "merge" if sync_options.mode == "mirror" else config.mode

        if effective_mode not in ("insert", "merge"):
            raise ValueError(f"Unsupported mode: {config.mode}")
        upsert_key = config.upsert_key
        if effective_mode == "merge" and not upsert_key:
            raise ValueError("upsert_key is required for merge mode")

        if effective_mode == "insert" and sync_options.uses_fill_empty:
            raise ValueError(
                "sync.write_policy: fill_empty needs destination.mode: merge (or sync.mode: "
                "mirror); mode: insert appends rows and would ignore the policy."
            )
        self._validate_write_policy_overrides(sync_options, schema_map)

        # Built per contiguous key-signature run (#1091), not once for the
        # whole batch: a column absent from a run is omitted from that
        # run's statement, letting the destination's own DEFAULT apply,
        # rather than binding an explicit NULL that would override it
        # (caught in Codex review on #1135). No atomicity change — this
        # method never wraps writes in a transaction (Snowflake autocommits
        # per statement; ``conn`` above is unused), so chunking further by
        # run adds no new partial-failure exposure beyond what per-chunk
        # ``on_error`` handling already has.
        base_index = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            col_list = ", ".join(run_columns)
            value_clause, json_cols = _value_clause(run_columns, schema_map)

            if effective_mode == "insert":
                sql = f"""
                    INSERT INTO {table_fq} ({col_list})
                    {value_clause}
                """

                for local_i, row in enumerate(run_records):
                    i = base_index + local_i
                    try:
                        cur.execute(sql, _bind_row(row, run_columns, json_cols))
                        result.success += 1
                    except Exception as e:
                        record_row_error(
                            result,
                            i,
                            str(row)[:200],
                            e,
                        )
                        if sync_options.on_error == "fail":
                            raise

            else:  # merge
                assert upsert_key  # guarded above
                update_cols = [c for c in run_columns if c not in upsert_key]
                # write_policy: fill_empty (#1238): these columns keep a
                # non-empty destination value in both bulk and fallback MERGEs.
                # Snowflake folds unquoted names, so use the shared policy
                # resolver that diff/plan also calls.
                fill_cols = sync_options.fill_empty_columns(
                    update_cols, case_insensitive=self.identifiers_case_insensitive
                )
                folded = {str(k).lower(): v for k, v in (schema_map or {}).items()}
                null_only_cols = {
                    c for c in fill_cols if folded.get(c.lower(), "scalar") != "scalar"
                }
                # #988: chunked MERGE ... USING (VALUES ...) replaces the old
                # CREATE TEMP TABLE staging step — no DDL privilege needed at
                # all now. A chunk-level failure falls back to one MERGE per
                # row.
                chunk_size = _rows_per_merge_chunk(len(run_columns))
                for chunk_start in range(0, len(run_records), chunk_size):
                    chunk = run_records[chunk_start : chunk_start + chunk_size]
                    try:
                        using_sql = _merge_using_subquery(run_columns, schema_map, len(chunk))
                        merge_sql = _build_merge_sql(
                            table_fq, run_columns, upsert_key, using_sql, fill_cols, null_only_cols
                        )
                        flat_params: list[Any] = [
                            v for row in chunk for v in _bind_row(row, run_columns, json_cols)
                        ]
                        cur.execute(merge_sql, flat_params)
                        result.success += len(chunk)
                    except Exception:
                        for offset, row in enumerate(chunk):
                            idx = base_index + chunk_start + offset
                            try:
                                using_sql = _merge_using_subquery(run_columns, schema_map, 1)
                                merge_sql = _build_merge_sql(
                                    table_fq,
                                    run_columns,
                                    upsert_key,
                                    using_sql,
                                    fill_cols,
                                    null_only_cols,
                                )
                                cur.execute(merge_sql, _bind_row(row, run_columns, json_cols))
                                result.success += 1
                            except Exception as e:
                                record_row_error(
                                    result,
                                    idx,
                                    str(row)[:200],
                                    e,
                                )
                                if sync_options.on_error == "fail":
                                    raise
            base_index += len(run_records)

        return result

    def _insert_rows(
        self,
        cur: Any,
        sql: str,
        records: list[dict[str, Any]],
        sync_options: SyncOptions,
        result: SyncResult,
        columns: list[str],
        json_cols: list[str],
        *,
        base_index: int = 0,
    ) -> None:
        """Execute a parameterised INSERT per row, honouring ``on_error``.

        Values are ordered to ``columns`` and JSON columns (``json_cols``) are
        ``json.dumps``'d to feed the ``PARSE_JSON`` bind sites. Ordering by
        ``columns`` (via ``row.get`` in ``_bind_row``) keeps binds correct even
        when a source yields rows with a varying key order/set — so
        ``columns``/``json_cols`` are required, not an optional
        ``list(row.values())`` fallback (#699).

        ``base_index`` offsets ``RowError.batch_index`` when the caller
        dispatches this per contiguous key-signature run (#1091) rather
        than for the whole batch at once — each run's own ``sql``/
        ``columns``/``json_cols`` reflect only that run's columns, but
        error indices still need to land on the record's position in the
        original full batch.
        """
        for local_i, row in enumerate(records):
            i = base_index + local_i
            try:
                cur.execute(sql, _bind_row(row, columns, json_cols))
                result.success += 1
            except Exception as e:
                record_row_error(
                    result,
                    i,
                    str(row)[:200],
                    e,
                )
                if sync_options.on_error == "fail":
                    raise

    def _target_exists(self, cur: Any, config: SnowflakeDestinationConfig) -> bool:
        """Return True if the target table exists (``SHOW TABLES LIKE``)."""
        cur.execute(
            f"SHOW TABLES LIKE '{config.table}' IN SCHEMA {config.database}.{config.schema_}"
        )
        return bool(cur.fetchall())

    def supported_modes(self) -> frozenset[str]:
        """Declare the advanced sync modes implemented by Snowflake (#1042)."""
        return frozenset({"replace", "mirror"})

    def supported_write_policies(self) -> frozenset[str]:
        """Snowflake honours ``fill_empty`` in the MERGE update clause (#1238)."""
        return frozenset({"overwrite", "fill_empty"})

    @staticmethod
    def _new_swap_shadow_name(table: str) -> str:
        qualifier, _, name = table.rpartition(".")
        suffix = f"{_SWAP_RUN_SUFFIX}{uuid.uuid4().hex[:_SWAP_TOKEN_LENGTH]}"
        max_name_length = _MAX_IDENTIFIER_LENGTH - len(suffix)
        if max_name_length <= 0:
            raise ValueError("Snowflake swap shadow suffix exceeds the identifier length limit")
        shadow_name = f"{name[:max_name_length]}{suffix}"
        return f"{qualifier}.{shadow_name}" if qualifier else shadow_name

    def _shadow_name(self, table: str) -> str:
        if self._swap_shadow is not None and self._swap_table == table:
            return self._swap_shadow
        return self._new_swap_shadow_name(table)

    @staticmethod
    def _legacy_shadow_name(base_table: str) -> str:
        return f"{base_table.rsplit('.', 1)[-1]}{_SWAP_SUFFIX}"

    @classmethod
    def _matches_swap_shadow(cls, name: str, base_table: str | None = None) -> bool:
        if not name or "." in name:
            return False
        if base_table is None:
            # Snowflake reports unquoted names in upper case.
            pattern = r".+__drt_swap(?:_[0-9a-f]{16})?"
            return bool(re.fullmatch(pattern, name, re.IGNORECASE))
        base = base_table.rsplit(".", 1)[-1]
        legacy = cls._legacy_shadow_name(base)
        run_base = base[: _MAX_IDENTIFIER_LENGTH - len(_SWAP_RUN_SUFFIX) - _SWAP_TOKEN_LENGTH]
        run_pattern = rf"{re.escape(run_base)}{re.escape(_SWAP_RUN_SUFFIX)}[0-9a-fA-F]{{16}}"
        return bool(re.fullmatch(re.escape(legacy), name, re.IGNORECASE)) or bool(
            re.fullmatch(run_pattern, name, re.IGNORECASE)
        )

    @classmethod
    def _shadow_names_from_rows(cls, rows: list[Any], base_table: str) -> list[str]:
        names: list[str] = []
        for row in rows:
            # SHOW TABLES returns name in column 2; one-column fake cursors are
            # used by the unit tests and older drivers.
            name = str(row[1] if len(row) > 1 else row[0])
            if cls._matches_swap_shadow(name, base_table):
                names.append(name)
        return names

    def _show_swap_shadows(
        self, cur: Any, config: SnowflakeDestinationConfig, table: str
    ) -> list[str]:
        base = table.rsplit(".", 1)[-1]
        pattern = f"{base}{_SWAP_SUFFIX}%".replace("'", "''")
        cur.execute(f"SHOW TABLES LIKE '{pattern}' IN SCHEMA {config.database}.{config.schema_}")
        return self._shadow_names_from_rows(cur.fetchall(), base)

    def _refuse_leftover_shadows(
        self, cur: Any, config: SnowflakeDestinationConfig, table: str
    ) -> None:
        found = self._show_swap_shadows(cur, config, table)
        if len(found) >= MAX_SWAP_SHADOWS:
            raise RuntimeError(
                f"{len(found)} swap shadow tables already exist for {table!r}: "
                f"{', '.join(found)}. Drop the ones no running sync is using, then run again."
            )

    def _drop_abandoned_shadow(self, config: DestinationConfig, shadow: str) -> None:
        """Best-effort cleanup for a shadow whose cutover has not started."""
        assert isinstance(config, SnowflakeDestinationConfig)
        try:
            conn = self._connect(config)
            try:
                with conn.cursor() as cur:
                    cur.execute(f"DROP TABLE IF EXISTS {shadow}")
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001 — cleanup must not mask the run error
            logger.warning("Could not drop swap shadow table %s: %s", shadow, exc)

    def reset_write_state(self, config: DestinationConfig, sync_options: SyncOptions) -> None:
        """Drop an unfinished pre-cutover shadow and clear per-run state."""
        shadow = self._swap_shadow
        try:
            if self._swap_shadow_created and shadow is not None and not self._swap_delivery_unknown:
                self._drop_abandoned_shadow(config, shadow)
        finally:
            self._reset_swap_state()
            self._replace_truncated = False
            self._mirror_keys = None
            self._mirror_scopes = None
            super().reset_write_state(config, sync_options)

    def _swap_cursor_context(self, conn: Any, sync_options: SyncOptions) -> Any:
        return tagged_cursor(conn.cursor(), sync_options)

    def _complete_swap(self, conn: Any, cur: Any, table: str, shadow: str) -> None:
        """Atomically exchange target/shadow, then drop the old shadow."""
        # Atomic exchange — preserves grants on the original name.
        # Snowflake autocommits, so the SWAP commits before the DROP
        # (mirrors the separate-transaction split in postgres.py).
        try:
            cur.execute(f"ALTER TABLE {table} SWAP WITH {shadow}")
        except Exception:
            # Snowflake autocommits the SWAP. A lost/ambiguous response must
            # leave the shadow recoverable rather than being dropped by the
            # unconditional write-state reset.
            self._swap_delivery_unknown = True
            raise
        # SWAP succeeded — the replace is committed. Reset in-memory state
        # only now: a failed SWAP leaves it intact so the shadow stays
        # recoverable (`drt clean --orphans`) and a retry is still possible.
        self._reset_swap_state()
        # Best-effort cleanup of the now-old shadow.
        cur.execute(f"DROP TABLE {shadow}")

    def _reset_swap_state(self) -> None:
        super()._reset_swap_state()
        self._swap_direct_write = False
        self._swap_shadow = None
        self._swap_delivery_unknown = False

    def _reset_swap_state_after_completion(self) -> None:
        # A failed SWAP must retain state; successful SWAP resets inside
        # _complete_swap before the cleanup DROP.
        pass

    def _reset_swap_state_after_noop(self) -> None:
        self._swap_direct_write = False

    @staticmethod
    def _scope_clause(
        scope_cols: list[str] | None, scopes: list[tuple[Any, ...]] | None
    ) -> tuple[str, list[Any]]:
        """``scope IN (observed) AND `` prefix shared by the DELETE and its COUNT."""
        if not (scope_cols and scopes):
            return "", []
        if len(scope_cols) == 1:
            placeholders = ", ".join(["%s"] * len(scopes))
            return f"{scope_cols[0]} IN ({placeholders}) AND ", [s[0] for s in scopes]
        col_tuple = "(" + ", ".join(scope_cols) + ")"
        row_placeholder = "(" + ", ".join(["%s"] * len(scope_cols)) + ")"
        placeholders = ", ".join([row_placeholder] * len(scopes))
        return f"{col_tuple} IN ({placeholders}) AND ", [v for s in scopes for v in s]

    # --- run-time delete guards (#1218 part 2) ----------------------------
    def _supports_runtime_delete_guards(self) -> bool:
        return True

    def _begin_guarded_delete(self, cur: Any) -> None:
        """Snowflake autocommits: only an explicit BEGIN makes a refusal roll back.

        Everything between this BEGIN and the judgment must be DML — DDL would
        commit the open transaction and the DELETE with it.
        """
        cur.execute("BEGIN")
        self._guard_txn_open = True

    def _end_guarded_delete(self) -> None:
        self._guard_txn_open = False

    def _build_mirror_count(
        self,
        table: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        scope_cols: list[str] | None = None,
        scopes: list[tuple[Any, ...]] | None = None,
        negate: bool = True,
        *,
        baseline: bool = False,
    ) -> tuple[str, list[Any]]:
        """Count the exact rows the mirror DELETE would remove (or the scoped baseline)."""
        if baseline:
            clause, params = self._scope_clause(scope_cols, scopes)
            where = f" WHERE {clause[: -len(' AND ')]}" if clause else ""
            return f"SELECT COUNT(*) FROM {table}{where}", params
        stmt, params = self._build_mirror_delete(
            table, upsert_cols, keys, scope_cols, scopes, negate=negate
        )
        prefix = "DELETE FROM "
        assert stmt.startswith(prefix)
        return "SELECT COUNT(*) FROM " + stmt[len(prefix) :], params

    def _build_table_count(self, table: str) -> str:
        return f"SELECT COUNT(*) FROM {table}"

    def _build_swap_delete_count(self, table: str, shadow: str, upsert_cols: list[str]) -> str:
        equality = " AND ".join(f"l.{c} IS NOT DISTINCT FROM s.{c}" for c in upsert_cols)
        return (
            f"SELECT COUNT(*) FROM {table} AS l "
            f"WHERE NOT EXISTS (SELECT 1 FROM {shadow} AS s WHERE {equality})"
        )

    def _build_drop_table(self, table: str) -> str:
        return f"DROP TABLE IF EXISTS {table}"

    def _build_mirror_delete(
        self,
        table_fq: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        scope_cols: list[str] | None = None,
        scopes: list[tuple[Any, ...]] | None = None,
        negate: bool = True,
    ) -> tuple[str, list[Any]]:
        """Build a mirror ``DELETE`` statement (#340 Step 4 / #687 / #692).

        The connector uses ``%s`` placeholders (same family as psycopg2 /
        pymysql), but Snowflake SQL does not auto-expand a tuple-of-tuples —
        so, mirroring the MySQL destination's approach (rather than
        Postgres's tuple auto-expansion), the placeholder list is always
        built explicitly:

        - single-column form: ``WHERE col [NOT] IN (%s, %s, ...)`` with a
          flat values list
        - composite form: ``WHERE (c1, c2) [NOT] IN ((%s, %s), (%s, %s), ...)``
          with the values flattened in row-major order

        ``scope_cols``/``scopes`` (#692, mirroring Postgres/MySQL's #687
        handling) prepend a ``scope IN (observed) AND`` clause in the same
        shape. ``negate`` selects destination-strategy (``NOT IN``, delete
        what's absent) vs. tracked-strategy (``IN``, delete exactly these
        keys).
        """
        op = "NOT IN" if negate else "IN"
        scope_clause, scope_params = self._scope_clause(scope_cols, scopes)

        if len(upsert_cols) == 1:
            placeholders = ", ".join(["%s"] * len(keys))
            stmt = (
                f"DELETE FROM {table_fq} WHERE {scope_clause}{upsert_cols[0]} {op} ({placeholders})"
            )
            params = [*scope_params, *(k[0] for k in keys)]
        else:
            col_tuple = "(" + ", ".join(upsert_cols) + ")"
            row_placeholder = "(" + ", ".join(["%s"] * len(upsert_cols)) + ")"
            placeholders = ", ".join([row_placeholder] * len(keys))
            stmt = f"DELETE FROM {table_fq} WHERE {scope_clause}{col_tuple} {op} ({placeholders})"
            params = [*scope_params, *(v for key in keys for v in key)]
        return stmt, params

    # --- mirror-template hooks (#720 phase 3) ----------------------------
    def _mirror_table_ident(self, config: Any) -> str:
        assert isinstance(config, SnowflakeDestinationConfig)
        return f"{config.database}.{config.schema_}.{config.table}"

    def _commit_mirror(self, conn: Any) -> None:
        # Snowflake's existing mirror path relies on connection autocommit,
        # except for a guarded DELETE, which ran inside an explicit BEGIN.
        if self._guard_txn_open:
            self._guard_txn_open = False
            conn.cursor().execute("COMMIT")

    def _state_table_ident(self, config: Any) -> tuple[Any, Any, Any]:
        from drt.destinations._mirror_state import STATE_TABLE

        assert isinstance(config, SnowflakeDestinationConfig)
        ident = f"{config.database}.{config.schema_}.{STATE_TABLE}"
        return ident, (config.database, config.schema_), ident

    def _state_table_exists(self, cur: Any, scope: Any, raw: str) -> bool:
        from drt.destinations._mirror_state import STATE_TABLE

        del raw
        database, schema = scope
        cur.execute(f"SHOW TABLES LIKE '{STATE_TABLE}' IN SCHEMA {database}.{schema}")
        return bool(cur.fetchall())

    def _create_state_table(self, cur: Any, ident: Any) -> None:
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {ident} ("
            "sync_name VARCHAR(255) NOT NULL, "
            "key_hash CHAR(64) NOT NULL, "
            "key_json VARCHAR NOT NULL, "
            "scope_spec VARCHAR, "
            "scope_key VARCHAR, "
            "PRIMARY KEY (sync_name, key_hash))"
        )

    def _state_scope_columns_exist(self, cur: Any, scope: Any, raw: str) -> bool:
        from drt.destinations._mirror_state import STATE_TABLE

        del raw
        database, schema = scope
        cur.execute(
            f"SELECT COUNT(*) FROM {database}.information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s "
            "AND column_name IN ('SCOPE_SPEC', 'SCOPE_KEY')",
            [schema.upper(), STATE_TABLE.upper()],
        )
        row = cur.fetchone()
        return bool(row is not None and row[0] == 2)

    def _add_state_scope_columns(self, cur: Any, ident: Any) -> None:
        cur.execute(f"ALTER TABLE {ident} ADD COLUMN scope_spec VARCHAR, scope_key VARCHAR")

    def _state_sql(self, template: str, ident: Any) -> Any:
        return template.format(ident)

    def _state_params(self, *values: Any) -> Any:
        return list(values)

    def _try_add_state_scope_columns(self, cur: Any, ident: Any) -> bool:
        # Snowflake autocommits and has no savepoints. A refused ALTER fails
        # independently and leaves the connection usable.
        try:
            self._add_state_scope_columns(cur, ident)
        except Exception:  # noqa: BLE001 — no ALTER privilege is a supported state
            return False
        return True

    def _stage_mirror_keys(
        self,
        cur: Any,
        config: Any,
        rows: list[tuple[str, str]],
    ) -> tuple[bool, str]:
        from drt.destinations._mirror_state import DIFF_STAGING_TABLE

        assert isinstance(config, SnowflakeDestinationConfig)
        ident = f"{config.database}.{config.schema_}.{DIFF_STAGING_TABLE}"
        try:
            cur.execute(f"CREATE TEMPORARY TABLE {ident} (key_hash VARCHAR(64), key_json VARCHAR)")
            if rows:
                cur.executemany(
                    f"INSERT INTO {ident} (key_hash, key_json) VALUES (%s, %s)",
                    rows,
                )
        except Exception:  # noqa: BLE001 — no temporary-table privilege is supported
            return False, ident
        return True, ident

    def test_connection(self, config: DestinationConfig) -> None:
        """Test connectivity by establishing a connection and running SELECT 1."""
        assert isinstance(config, SnowflakeDestinationConfig)
        conn = self._connect(config)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        finally:
            conn.close()

    # --- dialect hooks (#720 phase 1) -------------------------------------
    def _dialect_connect(self, config: Any, query_tags: dict[str, str] | None = None) -> Any:
        assert isinstance(config, SnowflakeDestinationConfig)
        return self._connect(config, query_tags=query_tags)

    def _qualify_ident(self, name: str) -> str:
        # Snowflake's existing path uses unquoted, fully-qualified strings.
        return name

    def get_table_name(self, config: DestinationConfig) -> str:
        """Implements ``QueryableDestination`` (#469).

        Fully-qualified — the connection sets the database/schema context,
        but the FQN matches how this destination writes and is unambiguous
        for test / diff queries.
        """
        assert isinstance(config, SnowflakeDestinationConfig)
        return f"{config.database}.{config.schema_}.{config.table}"

    def execute_test_query(self, config: DestinationConfig, query: str) -> int:
        """Implements ``QueryableDestination`` (#469).

        Raises:
            Exception: If connection or query fails.
        """
        assert isinstance(config, SnowflakeDestinationConfig)
        conn = self._connect(config)
        try:
            with conn.cursor() as cur:
                cur.execute(query)
                result: Any = cur.fetchone()[0]
                return int(result)
        finally:
            conn.close()

    def execute_hook(
        self,
        statements: Sequence[HookExecutionStatement],
        config: DestinationConfig,
        context: Mapping[str, Any],
        query_tags: dict[str, str] | None,
    ) -> list[HookStatementOutcome]:
        """Execute one transactional phase of bounded single-DML hooks.

        Snowflake's ``STATEMENT_TIMEOUT_IN_SECONDS`` is a server-side session
        parameter.  It is set immediately before each hook statement, so the
        timeout remains bounded even if an authored statement tries to change
        session settings.  Utility statements, procedures, and multi-statement
        text are rejected because this path cannot prove the same contract for
        them.
        """
        assert isinstance(config, SnowflakeDestinationConfig)
        phase = str(context["phase"])
        native_tags = dict(query_tags or {})
        if query_tags is not None:
            native_tags["hook_phase"] = phase

        def connect() -> Any:
            conn = self._connect(config, query_tags=native_tags)
            # Keep all supported DML in one phase transaction. Snowflake's
            # driver defaults to autocommit, which would make rollback unable
            # to preserve the hook phase's all-or-nothing behavior.
            conn.autocommit(False)
            return conn

        def configure_timeout(_conn: Any, cur: Any, timeout: float) -> None:
            seconds = max(1, int(timeout))
            cur.execute(f"ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = {seconds}")
            # Time spent queued for the warehouse has its own limit.
            cur.execute(f"ALTER SESSION SET STATEMENT_QUEUED_TIMEOUT_IN_SECONDS = {seconds}")

        def execute_statement(
            _conn: Any,
            cur: Any,
            statement: HookExecutionStatement,
            tagged_sql: str,
            _timeout: float,
        ) -> None:
            _validate_snowflake_hook_statement(tagged_sql, original_sql=statement.sql)
            cur.execute(tagged_sql)

        def map_error(exc: BaseException) -> str:
            if isinstance(exc, _SnowflakeHookStatementNotAllowed):
                return "hook_statement_not_allowed"
            return safe_error_code(exc)

        return dbapi_hook_executor(
            statements,
            context,
            query_tags,
            connect=connect,
            cursor=lambda conn: conn.cursor(),
            configure_timeout=configure_timeout,
            execute_statement=execute_statement,
            client_watchdog=False,
            is_timeout=_is_snowflake_statement_timeout,
            map_error_code=map_error,
        )

    def list_orphan_swap_tables(
        self,
        config: DestinationConfig,
        base_table: str,
        older_than: timedelta | None = None,
    ) -> list[str]:
        """List legacy and per-run shadow tables for ``base_table``.

        Used by ``drt clean --orphans``. Snowflake exposes no portable table
        creation timestamp, so ``older_than`` is accepted for Protocol
        compatibility but not applied. Scoped to the current sync's table so one
        sync never sees another sync's shadow. Snowflake's ``SHOW TABLES LIKE``
        is a wildcard query, so returned names are filtered again by exact
        legacy/per-run patterns before they are returned.
        """
        assert isinstance(config, SnowflakeDestinationConfig)
        base_name = base_table.rsplit(".", 1)[-1]
        conn = self._connect(config)
        try:
            with conn.cursor() as cur:
                names = self._show_swap_shadows(cur, config, base_name)
        finally:
            conn.close()
        return [f"{config.database}.{config.schema_}.{name}" for name in names]

    def drop_orphan_swap_tables(
        self, config: DestinationConfig, tables: list[str]
    ) -> tuple[list[str], list[str]]:
        """Drop the given orphan swap tables; returns ``(dropped, failed)``.

        Safety: only exact legacy or 16-hex per-run shadow names in this
        destination's configured database and schema are dropped.
        """
        assert isinstance(config, SnowflakeDestinationConfig)
        dropped: list[str] = []
        failed: list[str] = []
        conn = self._connect(config)
        try:
            with conn.cursor() as cur:
                for name in tables:
                    parts = name.split(".") if name else []
                    if (
                        len(parts) != 3
                        or parts[0].upper() != config.database.upper()
                        or parts[1].upper() != config.schema_.upper()
                        or not self._matches_swap_shadow(parts[2])
                    ):
                        failed.append(name)
                        continue
                    try:
                        cur.execute(f"DROP TABLE {name}")
                        dropped.append(name)
                    except Exception:
                        failed.append(name)
        finally:
            conn.close()
        return dropped, failed

    @classmethod
    def _connect(
        cls, config: SnowflakeDestinationConfig, *, query_tags: dict[str, str] | None = None
    ) -> Any:
        """Establish a connection to Snowflake.

        ``query_tags`` (#768) sets the session's ``QUERY_TAG`` — Snowflake's
        native cost-attribution mechanism, applied to every query the session
        runs. Same approach as the Snowflake source's ``_connect``.
        """
        try:
            import snowflake.connector
        except ImportError as e:
            raise ImportError(
                "Snowflake destination requires: pip install drt-core[snowflake]"
            ) from e

        account = resolve_env(None, config.account_env)
        user = resolve_env(None, config.user_env)
        private_key_pem = resolve_env(None, config.private_key_env)
        password = resolve_env(None, config.password_env)

        if not account or not user or not (private_key_pem or password):
            raise ValueError(
                "Missing Snowflake credentials. Check environment variables or secrets.toml."
            )

        # Key-pair auth (#737) wins over password — the SERVICE-user path for
        # accounts that enforce MFA on password sign-ins.
        auth: dict[str, Any] = {}
        if private_key_pem:
            from drt.config.credentials import load_snowflake_private_key

            auth["private_key"] = load_snowflake_private_key(
                private_key_pem,
                resolve_env(None, config.private_key_passphrase_env),
            )
        else:
            auth["password"] = password

        if query_tags:
            import json

            auth["session_parameters"] = {"QUERY_TAG": json.dumps(query_tags, sort_keys=True)}

        return snowflake.connector.connect(
            account=account,
            user=user,
            warehouse=config.warehouse,
            database=config.database,
            schema=config.schema_,
            **auth,
        )
