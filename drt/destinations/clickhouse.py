"""ClickHouse destination — insert rows into a ClickHouse table.

Uses clickhouse-connect for HTTP-based batch inserts. An ambiguously failed
batch is retried once with the same ClickHouse deduplication token before it
is replayed record by record for row-level error tracking.

Application-level deduplication is handled by ClickHouse's ReplacingMergeTree
engine at merge time. The insert token is a best-effort mitigation for the
retry specifically, **not a guarantee**: ``insert_deduplication_token`` only
takes effect if the target table's insert-deduplication window is actually
enabled server-side — on by default for ``Replicated*MergeTree`` tables
(``replicated_deduplication_window``), but **off by default** for a plain,
non-replicated ``MergeTree``/``ReplacingMergeTree`` table unless the operator
has explicitly set ``non_replicated_deduplication_window`` > 0. drt does not
verify or configure this setting — doing so would need an extra round trip
and table-level assumptions out of scope for a batching perf fix. On a table
without an enabled dedup window, an ambiguous HTTP failure (the request
committed server-side but the response was lost) can still result in a
duplicated batch on retry, or duplicated rows if it takes two ambiguous
failures to reach the row-by-row fallback. Operators who need a hard
guarantee against this should enable the appropriate deduplication window on
their table.

Supports ``sync.mode: replace`` (TRUNCATE TABLE → INSERT) and
``replace_strategy: swap`` (zero-downtime: build a shadow table via
``CREATE TABLE ... AS ...``, INSERT into the shadow, then atomically
``EXCHANGE TABLES`` in :meth:`finalize_sync`).

Also supports ``sync.mode: mirror`` (#340 Step 3): INSERT every source
row, then in :meth:`finalize_sync` issue a single ``ALTER TABLE ...
DELETE WHERE <upsert_key> NOT IN (<observed>)`` mutation that removes
destination rows whose key was not in the source. The mutation runs
with ``mutations_sync=1`` so it completes before the call returns.
Mutations rewrite affected parts and are expensive — mirror mode is
appropriate for small/medium reference tables, not for high-volume
fact tables.

``sync.match_policy: update_only`` is also supported. It reads the existing
keys and applies matching rows with synchronous ``ALTER TABLE ... UPDATE``
mutations; rows without a target key are skipped. ``create_only`` remains
rejected because ClickHouse has no atomic keyed insert/uniqueness primitive:
``ReplacingMergeTree`` resolves duplicate keys only during eventual merges,
so an insert-only filter cannot guarantee that an existing logical row stays
untouched.

Requires: pip install drt-core[clickhouse]

Example sync YAML:

    destination:
      type: clickhouse
      host_env: TARGET_CH_HOST
      database_env: TARGET_CH_DATABASE
      user_env: TARGET_CH_USER
      password_env: TARGET_CH_PASSWORD
      table: analytics_scores
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal

from drt.config.credentials import resolve_env
from drt.config.models import ClickHouseDestinationConfig, DestinationConfig, SyncOptions
from drt.destinations.base import SyncResult, TablePreparation
from drt.destinations.row_errors import RowError
from drt.destinations.sql_utils import (
    backtick_quote_ident_part,
    check_mirror_supported,
    tag_query,
)
from drt.engine.guards import (
    delete_guards_enabled,
    judge_delete_guards,
    run_cleanup_preserving_guard,
)


@dataclass(frozen=True)
class _ClickHouseTableColumn:
    """The small part of DESCRIBE TABLE needed by managed-table checks."""

    name: str
    data_type: str
    nullable: bool
    has_default: bool


logger = logging.getLogger(__name__)

# Room for overlapping runs of one table; beyond this, leftovers are assumed.
MAX_SWAP_SHADOWS = 3


class ClickHouseDestination:
    """Insert records into a ClickHouse table.

    Implements ConnectionTestable via test_connection().
    """

    def __init__(self) -> None:
        self._replace_truncated: bool = False
        self._swap_shadow_created: bool = False
        self._swap_table: str | None = None
        self._swap_shadow: str | None = None
        # sync.mode: mirror (#340 Step 3) — accumulates upsert_key tuples seen
        # across batches so finalize_sync can DELETE missing rows.
        # ``None`` means mirror mode hasn't engaged yet (no batch with
        # records); finalize_sync treats that as "skip DELETE" — safety
        # against deleting everything when the source produced no data.
        self._mirror_keys: list[tuple[Any, ...]] | None = None
        # mirror.scope (#692, mirroring #687) — distinct scope-column value
        # tuples observed across batches; the finalize DELETE (destination or
        # tracked strategy) is restricted to rows whose scope values are in
        # this set.
        self._mirror_scopes: set[tuple[Any, ...]] | None = None
        # Managed destination tables (#760). ClickHouse has a separate HTTP
        # command/query API rather than the DB-API cursor used by the SQL base.
        self._managed_table_checked = False
        self._managed_known_columns: dict[str, str] = {}
        self._managed_known_destination_types: dict[str, str] = {}
        self._managed_required_columns: set[str] = set()
        self._managed_allowed_columns: set[str] | None = None
        self._managed_dry_run_created = False
        self._managed_is_replacing_merge_tree: bool | None = None
        self._managed_engine_name: str | None = None
        self._managed_engine_version_column: str | None = None
        self._managed_json_columns: set[str] = set()
        self._managed_decimal_string_columns: set[str] = set()

    def supported_modes(self) -> frozenset[str]:
        """Declare the advanced sync modes implemented by ClickHouse."""
        return frozenset({"replace", "mirror"})

    def supported_match_policies(self) -> frozenset[str]:
        """ClickHouse can update existing rows, but cannot guarantee create-only."""
        return frozenset({"upsert", "update_only"})

    def prepare_table(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
        *,
        dry_run: bool,
    ) -> TablePreparation:
        """Reconcile an opted-in ClickHouse table before a batch is written.

        The check is deliberately independent of the insert path. Existing
        ClickHouse configs do not issue an extra query, while managed configs
        get the same plan/dry-run DDL preview contract as Postgres/MySQL.
        """
        configured_fields = set(getattr(config, "model_fields_set", set()))
        self._managed_validate_record_shape(records)
        if records:
            self._validate_mirror_config(records, config, sync_options)
        if self._managed_allowed_columns is not None:
            assert isinstance(config, ClickHouseDestinationConfig)
            records = self._managed_filter_managed_columns(records)
            self._managed_validate_filtered_records(records, config)
        if (
            not records
            or not isinstance(config, ClickHouseDestinationConfig)
            or not ({"manage_table", "on_schema_change", "version_column"} & configured_fields)
        ):
            return TablePreparation(records)
        batch_columns = self._managed_union_columns(records)
        normalized_batch = {column: column for column in batch_columns}
        # Preserve the first-seen order from the batch. This is part of the
        # plan/apply contract: iterating a set here made equivalent plans vary
        # with PYTHONHASHSEED.
        unseen = [
            column for column in normalized_batch if column not in self._managed_known_columns
        ]
        active_upsert_keys = list(config.upsert_key or [])
        self._managed_validate_upsert_key_values(records, active_upsert_keys, config.table)

        source_by_name = dict(self._managed_known_columns)
        source_by_name.update(normalized_batch)
        source_columns = list(source_by_name.values())
        self._managed_validate_version_column(
            config,
            source_by_name,
            sync_options._source_column_types,
            records,
        )

        if self._managed_table_checked:
            self._managed_validate_declared_string_values(
                records, sync_options._source_column_types
            )
            self._managed_validate_required_columns(records, config.table)
            sparse = bool(config.upsert_key) and self._managed_batch_is_sparse(
                records, self._managed_known_destination_types
            )
            if self._managed_is_replacing_merge_tree:
                self._managed_validate_replacing_merge_records(
                    records, self._managed_known_destination_types, config.table
                )
            self._managed_reconstruct_encoded_columns(
                records,
                self._managed_destination_columns(),
                sync_options._source_column_types,
                config.table,
            )
            self._managed_validate_values_against_destination_types(
                records, self._managed_known_destination_types, config.table
            )
            if not unseen and not (sparse and self._managed_is_replacing_merge_tree is None):
                return TablePreparation(self._managed_encode_json_columns(records))

        table_q = self._quote_ident(config.table)
        client = self._connect_for_sync(config, sync_options)
        ddl: list[str] = []
        warnings: list[str] = []
        try:
            exists_result = client.query(tag_query(f"EXISTS TABLE {table_q}", sync_options))
            exists = bool(exists_result.result_rows and exists_result.result_rows[0][0])

            if not exists and self._managed_dry_run_created:
                new_columns = [normalized_batch[column] for column in unseen]
                sync_options._managed_new_columns.update(new_columns)
                if config.on_schema_change == "fail" and new_columns:
                    raise self._managed_new_columns_error(config.table, new_columns)
                if config.on_schema_change == "ignore":
                    self._managed_allowed_columns = set(self._managed_known_columns)
                    records = self._managed_filter_managed_columns(records)
                    self._managed_validate_filtered_records(
                        records,
                        config,
                        sync_options.mirror.scope if sync_options.mirror is not None else None,
                    )
                    if new_columns:
                        warnings.append(
                            f"Ignoring new source column(s) {sorted(new_columns)} for "
                            f"destination table {config.table!r}; only columns in the planned "
                            "table will be loaded."
                        )
                self._managed_validate_declared_string_values(
                    records, sync_options._source_column_types
                )
                if new_columns and config.on_schema_change != "ignore":
                    for column in new_columns:
                        ddl.append(
                            self._managed_build_add_column(
                                config,
                                column,
                                sync_options._source_column_types.get(column),
                                records,
                            )
                        )
                self._managed_known_columns.update(normalized_batch)
                new_types = (
                    {
                        column: self._managed_clickhouse_type(
                            column, sync_options._source_column_types.get(column), records
                        )
                        for column in unseen
                    }
                    if config.on_schema_change != "ignore"
                    else {}
                )
                if self._managed_is_replacing_merge_tree:
                    self._managed_validate_replacing_merge_records(
                        records,
                        {**self._managed_known_destination_types, **new_types},
                        config.table,
                    )
                self._managed_known_destination_types.update(new_types)
                self._managed_validate_values_against_destination_types(
                    records, self._managed_known_destination_types, config.table
                )
                self._managed_table_checked = True
                return TablePreparation(
                    self._managed_encode_json_columns(records),
                    ddl=ddl,
                    warnings=warnings,
                )

            if not exists:
                sync_options._managed_table_missing = True
                if not config.manage_table:
                    message = (
                        f"Destination table {config.table!r} does not exist. Create it first, "
                        "or set destination.manage_table: true to let drt create it."
                    )
                    if sync_options._planning:
                        sync_options._managed_table_unavailable_reason = message
                        self._managed_known_columns.update(normalized_batch)
                        self._managed_table_checked = True
                        return TablePreparation(records)
                    raise ValueError(message)

                self._managed_validate_declared_string_values(
                    records, sync_options._source_column_types
                )
                statement = self._managed_build_create_table(
                    config, source_columns, sync_options._source_column_types, records
                )
                if config.upsert_key:
                    self._managed_engine_name = "ReplacingMergeTree"
                    self._managed_is_replacing_merge_tree = True
                    self._managed_engine_version_column = config.version_column
                    self._managed_validate_replacing_merge_records(
                        records, source_columns, config.table
                    )
                else:
                    self._managed_engine_name = "MergeTree"
                    self._managed_is_replacing_merge_tree = False
                ddl.append(statement)
                if config.upsert_key and not config.version_column:
                    warnings.append(self._managed_replacing_warning(config.table))
                if dry_run:
                    self._managed_dry_run_created = True
                    self._managed_required_columns = set(active_upsert_keys)
                    self._managed_validate_required_columns(records, config.table)
                    self._managed_known_columns.update(normalized_batch)
                    self._managed_known_destination_types.update(
                        {
                            column: self._managed_clickhouse_type(
                                column, sync_options._source_column_types.get(column), records
                            )
                            for column in normalized_batch
                        }
                    )
                    self._managed_validate_values_against_destination_types(
                        records, self._managed_known_destination_types, config.table
                    )
                    self._managed_table_checked = True
                    return TablePreparation(
                        self._managed_encode_json_columns(records),
                        ddl=ddl,
                        warnings=warnings,
                    )

                self._execute_managed_ddl(client, statement, "CREATE", config.table)
                sync_options._executed_ddl.append(statement)
                # IF NOT EXISTS may have raced with another creator, or the
                # table may already have used a different engine.  Force the
                # subsequent validation to inspect the real table metadata.
                self._managed_engine_name = None
                self._managed_is_replacing_merge_tree = None
                self._managed_engine_version_column = None
                exists = True

            destination_columns = self._managed_describe_table(client, table_q)
            if not destination_columns:
                raise RuntimeError(
                    f"Destination table {config.table!r} is still unavailable after CREATE."
                )
            by_name = {column.name: column for column in destination_columns}
            self._managed_known_destination_types = {
                column.name: column.data_type for column in destination_columns
            }
            self._managed_required_columns = {
                column.name
                for column in destination_columns
                if not column.nullable and not column.has_default
            }
            new_columns = [column for column in source_columns if column not in by_name]
            self._managed_validate_required_columns(records, config.table)
            missing_upsert_columns = [key for key in active_upsert_keys if key not in by_name]
            if missing_upsert_columns:
                raise ValueError(
                    f"Destination table {config.table!r} is missing upsert_key column(s) "
                    f"{missing_upsert_columns}; drt never adds or changes key constraints."
                )
            if config.on_schema_change == "ignore":
                self._managed_allowed_columns = set(by_name)
                records = self._managed_filter_managed_columns(records)
                self._managed_validate_filtered_records(
                    records,
                    config,
                    sync_options.mirror.scope if sync_options.mirror is not None else None,
                )
            sparse_columns = dict(self._managed_known_destination_types)
            new_column_types: dict[str, str] = {}
            if config.on_schema_change == "append_new_columns":
                new_column_types = {
                    column: self._managed_clickhouse_type(
                        column, sync_options._source_column_types.get(column), records
                    )
                    for column in new_columns
                }
                sparse_columns.update(new_column_types)
            engine_name, engine_version_column = self._managed_describe_engine(client, config.table)
            if config.version_column and (
                not self._managed_is_replacing_merge_tree
                or engine_version_column != config.version_column
            ):
                configured = config.version_column
                actual = engine_version_column or "no version column"
                raise ValueError(
                    f"Managed ClickHouse table {config.table!r} uses engine "
                    f"{engine_name} with {actual}, not the configured version_column "
                    f"{configured!r}; it must use ReplacingMergeTree({configured})."
                )
            if config.upsert_key and not self._managed_is_replacing_merge_tree:
                raise ValueError(
                    f"Managed ClickHouse table {config.table!r} has engine {engine_name}, but "
                    "destination.upsert_key requires ReplacingMergeTree."
                )
            if not config.upsert_key and self._managed_is_replacing_merge_tree:
                raise ValueError(
                    f"Managed ClickHouse table {config.table!r} has engine {engine_name}, but "
                    "destination.upsert_key is not configured; use the table's ReplacingMergeTree "
                    "key or migrate the table to MergeTree."
                )
            if config.version_column:
                destination_version = by_name.get(config.version_column)
                if destination_version is None:
                    raise ValueError(
                        f"Destination table {config.table!r} is missing configured "
                        f"destination.version_column {config.version_column!r}; migrate the "
                        "table manually before using versioned replacement."
                    )
                destination_version_family = self._managed_type_family(
                    destination_version.data_type
                )
                if destination_version_family not in {"integer", "datetime"}:
                    raise ValueError(
                        f"Destination table {config.table!r} version column "
                        f"{config.version_column!r} has type {destination_version.data_type}, "
                        "but it must be a UInt/Int or DateTime family column. Migrate the "
                        "table before loading."
                    )
            self._managed_validate_declared_string_values(
                records, sync_options._source_column_types
            )
            if self._managed_is_replacing_merge_tree:
                self._managed_validate_replacing_merge_records(
                    records, sparse_columns, config.table
                )

            self._managed_reconstruct_encoded_columns(
                records,
                by_name,
                sync_options._source_column_types,
                config.table,
            )
            incompatible = self._managed_incompatible_columns(
                [column for column in source_columns if column in by_name]
                if config.on_schema_change == "ignore"
                else source_columns,
                by_name,
                sync_options._source_column_types,
                records,
            )
            if incompatible:
                raise ValueError(
                    f"Source and destination types are incompatible for column(s) "
                    f"{incompatible} in {config.table!r}. Migrate the table or cast/rename the "
                    "model output; drt never retypes destination columns."
                )
            destination_types = {**self._managed_known_destination_types, **new_column_types}
            self._managed_validate_values_against_destination_types(
                records, destination_types, config.table
            )

            sync_options._managed_new_columns.update(new_columns)
            if new_columns and config.on_schema_change == "fail":
                raise self._managed_new_columns_error(config.table, new_columns)
            elif new_columns and config.on_schema_change != "ignore":
                statements = [
                    self._managed_build_add_column(
                        config,
                        column,
                        sync_options._source_column_types.get(column),
                        records,
                        data_type=new_column_types[column],
                    )
                    for column in new_columns
                ]
                if dry_run:
                    ddl.extend(statements)
                else:
                    for statement in statements:
                        self._execute_managed_ddl(client, statement, "ALTER", config.table)
                        ddl.append(statement)
                        sync_options._executed_ddl.append(statement)
            elif new_columns:
                warnings.append(
                    f"Ignoring new source column(s) {sorted(new_columns)} for destination "
                    f"table {config.table!r}; only columns already shared with the table will "
                    "be loaded."
                )

            self._managed_known_columns.update(normalized_batch)
            self._managed_known_destination_types.update(new_column_types)
            self._managed_table_checked = True
            return TablePreparation(
                self._managed_encode_json_columns(records),
                ddl=ddl,
                warnings=warnings,
            )
        finally:
            client.close()

    @staticmethod
    def _managed_union_columns(records: list[dict[str, Any]]) -> list[str]:
        columns: list[str] = []
        seen: set[str] = set()
        for record in records:
            for column in record:
                if column not in seen:
                    seen.add(column)
                    columns.append(column)
        return columns

    @staticmethod
    def _managed_validate_record_shape(records: list[dict[str, Any]]) -> None:
        """Reject empty records before any managed-table DDL can run."""
        empty_indices = [i for i, record in enumerate(records) if not record]
        if empty_indices:
            raise ValueError(
                f"records at index {empty_indices} have no fields at all -- nothing to write"
            )

    @staticmethod
    def _managed_batch_is_sparse(
        records: list[dict[str, Any]], destination_columns: dict[str, str]
    ) -> bool:
        return any(column not in record for record in records for column in destination_columns)

    @staticmethod
    def _managed_new_columns_error(table: str, columns: list[str]) -> ValueError:
        return ValueError(
            f"Source has new column(s) {sorted(columns)} not present in destination table "
            f"{table!r}. Set destination.on_schema_change to fail, ignore, or "
            "append_new_columns, "
            "or migrate the table manually. drt never drops, renames, or retypes columns."
        )

    def _managed_filter_managed_columns(
        self, records: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Keep only destination columns for ``on_schema_change: ignore``."""
        if self._managed_allowed_columns is None:
            return records
        allowed = self._managed_allowed_columns
        return [
            {column: value for column, value in record.items() if column in allowed}
            for record in records
        ]

    @staticmethod
    def _managed_validate_filtered_records(
        records: list[dict[str, Any]],
        config: ClickHouseDestinationConfig,
        mirror_scope: list[str] | None = None,
    ) -> None:
        """Reject records that ``on_schema_change: ignore`` made unwritable.

        A filtered empty dict becomes an empty tuple in clickhouse-connect's
        insert payload. The driver can accept that payload as a successful
        insert even though no source data was written, so this must fail before
        the insert path is reached.
        """
        missing_keys = sorted(
            {key for record in records for key in (config.upsert_key or []) if key not in record}
        )
        if missing_keys:
            raise ValueError(
                f"destination.upsert_key column(s) {missing_keys} are not writable after "
                "on_schema_change='ignore' filtered the source records; include the key "
                "columns in the destination table or change the schema-change policy."
            )

        missing_scope = sorted(
            {
                column
                for record in records
                for column in (mirror_scope or [])
                if column not in record
            }
        )
        if missing_scope:
            raise ValueError(
                f"mirror.scope column(s) {missing_scope} are not writable after "
                "on_schema_change='ignore' filtered the source records; include the scope "
                "columns in the destination table or change the schema-change policy."
            )

        empty_indices = [index for index, record in enumerate(records) if not record]
        if empty_indices:
            raise ValueError(
                "on_schema_change='ignore' removed every writable column from source record(s) "
                f"at index {empty_indices} for destination table {config.table!r}; refusing "
                "an empty ClickHouse INSERT."
            )

    @staticmethod
    def _managed_engine_arguments(engine_full: str) -> list[str]:
        """Return top-level arguments from a ClickHouse engine expression."""
        open_index = engine_full.find("(")
        if open_index < 0:
            return []

        arguments: list[str] = []
        argument_start = open_index + 1
        depth = 0
        quote: str | None = None
        index = argument_start
        while index < len(engine_full):
            character = engine_full[index]
            if quote is not None:
                if character == quote:
                    if index + 1 < len(engine_full) and engine_full[index + 1] == quote:
                        index += 2
                        continue
                    quote = None
                elif character == "\\" and quote in {"'", '"'}:
                    index += 2
                    continue
            elif character in {"`", "'", '"'}:
                quote = character
            elif character == "(":
                depth += 1
            elif character == ")":
                if depth == 0:
                    arguments.append(engine_full[argument_start:index].strip())
                    return arguments
                depth -= 1
            elif character == "," and depth == 0:
                arguments.append(engine_full[argument_start:index].strip())
                argument_start = index + 1
            index += 1
        return []

    @classmethod
    def _managed_replacing_version_column(cls, engine_full: str) -> str | None:
        """Extract ReplacingMergeTree's first argument, if it has one."""
        arguments = cls._managed_engine_arguments(engine_full)
        version = arguments[0] if arguments else ""
        if version.startswith("`") and version.endswith("`"):
            version = version[1:-1].replace("``", "`")
        return version or None

    def _managed_describe_engine(self, client: Any, table: str) -> tuple[str, str | None]:
        """Inspect the existing table engine and ReplacingMergeTree version."""
        if self._managed_engine_name is None:
            table_name = table.rsplit(".", 1)[-1]
            if "." in table:
                database_clause = "database = {database_name:String}"
                parameters = {
                    "database_name": table.rsplit(".", 1)[0],
                    "table_name": table_name,
                }
            else:
                database_clause = "database = currentDatabase()"
                parameters = {"table_name": table_name}
            result = client.query(
                "SELECT engine, engine_full FROM system.tables "
                f"WHERE {database_clause} AND name = {{table_name:String}}",
                parameters=parameters,
            )
            if not result.result_rows:
                raise RuntimeError(
                    f"Could not inspect the engine for managed ClickHouse table {table!r}."
                )
            row = result.result_rows[0]
            engine_name = str(row[0]).strip() if row else ""
            if not engine_name:
                raise RuntimeError(
                    f"Could not determine the engine for managed ClickHouse table {table!r}."
                )
            engine_full = str(row[1]).strip() if len(row) > 1 else engine_name
            engine_key = engine_name.casefold()
            if engine_key not in {"mergetree", "replacingmergetree"}:
                raise ValueError(
                    f"Managed ClickHouse table {table!r} uses unsupported engine "
                    f"{engine_name!r}; managed tables must use MergeTree or "
                    "ReplacingMergeTree."
                )
            self._managed_engine_name = engine_name
            self._managed_is_replacing_merge_tree = engine_key == "replacingmergetree"
            if self._managed_is_replacing_merge_tree:
                self._managed_engine_version_column = self._managed_replacing_version_column(
                    engine_full
                )
        assert self._managed_is_replacing_merge_tree is not None
        return self._managed_engine_name, self._managed_engine_version_column

    def _managed_destination_columns(self) -> dict[str, _ClickHouseTableColumn]:
        return {
            column: _ClickHouseTableColumn(column, data_type, True, False)
            for column, data_type in self._managed_known_destination_types.items()
        }

    def _managed_validate_required_columns(self, records: list[dict[str, Any]], table: str) -> None:
        if not self._managed_required_columns:
            return
        missing = sorted(
            {
                column
                for record in records
                for column in self._managed_required_columns
                if column not in record
            }
        )
        if missing:
            raise ValueError(
                f"Destination table {table!r} has required column(s) {missing} missing from one "
                "or more source records. Make them nullable, add a default, or include them "
                "in every record; drt will not drop or weaken columns."
            )

    @staticmethod
    def _managed_validate_replacing_merge_records(
        records: list[dict[str, Any]], destination_columns: Any, table: str
    ) -> None:
        """Reject sparse rows whose ReplacingMergeTree write would reset columns.

        ClickHouse replaces a keyed row as a whole during a ReplacingMergeTree
        merge. Omitting a column from INSERT therefore writes its default value
        in the replacement row; it is not a partial update.
        """
        missing = sorted(
            {column for record in records for column in destination_columns if column not in record}
        )
        if missing:
            raise ValueError(
                f"Managed ClickHouse table {table!r} uses ReplacingMergeTree with an "
                f"upsert_key; sparse records are unsafe because omitted columns are "
                f"replaced by their defaults. Every record must include every destination "
                f"column; missing column(s): {missing}."
            )

    @staticmethod
    def _managed_validate_upsert_key_values(
        records: list[dict[str, Any]], keys: list[str], table: str
    ) -> None:
        if not keys:
            return
        missing = sorted({key for record in records for key in keys if key not in record})
        if missing:
            raise ValueError(
                f"upsert_key columns missing from the model output: {missing} "
                "(every record must include every upsert_key column)"
            )
        null = sorted({key for record in records for key in keys if record[key] is None})
        if null:
            raise ValueError(
                f"destination.upsert_key column(s) {null} are missing or null in one or "
                f"more source records for {table!r}; refusing schema reconciliation before "
                "any DDL or write. Every upsert_key value must be non-null."
            )

    def _validate_mirror_config(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Validate mirror settings before managed-table preparation or INSERT."""
        check_mirror_supported(
            config,
            sync_options,
            "clickhouse",
            supports_tracked_scope=True,
            supports_diff_strategy=True,
        )
        if sync_options.mode != "mirror":
            return

        assert isinstance(config, ClickHouseDestinationConfig)
        self._managed_validate_upsert_key_values(
            records, list(config.upsert_key or []), config.table
        )
        scope = sync_options.mirror.scope if sync_options.mirror is not None else None
        if scope:
            missing = sorted(
                {column for record in records for column in scope if column not in record}
            )
            if missing:
                columns = self._managed_union_columns(records)
                raise ValueError(
                    "mirror.scope columns missing from the model output: "
                    f"{missing} (available: {sorted(columns)})"
                )

    @classmethod
    def _managed_validate_version_column(
        cls,
        config: ClickHouseDestinationConfig,
        source_columns: dict[str, str],
        source_types: dict[str, str],
        records: list[dict[str, Any]],
    ) -> None:
        """Validate the optional ReplacingMergeTree version before connecting."""
        column = config.version_column
        if column is None:
            return
        if column not in source_columns:
            raise ValueError(
                f"destination.version_column {column!r} is absent from the source batch; "
                "include it in every record or remove destination.version_column."
            )
        missing = [
            index
            for index, record in enumerate(records)
            if column not in record or record[column] is None
        ]
        if missing:
            raise ValueError(
                f"destination.version_column {column!r} is missing or null at record index "
                f"{missing}; every version value must be present and non-null."
            )
        data_type = cls._managed_clickhouse_type(column, source_types.get(column), records)
        family = cls._managed_type_family(data_type)
        if family not in {"integer", "datetime"}:
            raise ValueError(
                f"destination.version_column {column!r} maps to {data_type}, but it must be "
                "a UInt/Int or DateTime family column for ReplacingMergeTree."
            )

    @staticmethod
    def _managed_replacing_warning(table: str) -> str:
        return (
            f"Managed ClickHouse table {table!r} uses ReplacingMergeTree without a version "
            "column; duplicate-key replacement is resolved at merge time and is "
            "nondeterministic. Set destination.version_column to a monotonic UInt/Int or "
            "DateTime column for deterministic winner selection."
        )

    def _managed_encode_json_columns(self, records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Encode managed JSON and numeric values for String columns."""
        if not self._managed_json_columns and not self._managed_decimal_string_columns:
            return records
        return [
            {
                key: json.dumps(value, default=str)
                if key in self._managed_json_columns and isinstance(value, (dict, list))
                else self._managed_numeric_text(value)
                if key in self._managed_decimal_string_columns
                else value
                for key, value in record.items()
            }
            for record in records
        ]

    def _managed_canonical_key_tuple(
        self, columns: list[str], values: tuple[Any, ...]
    ) -> tuple[Any, ...]:
        """Use the exact key representation sent to a managed INSERT."""
        encoded = self._managed_encode_json_columns([dict(zip(columns, values, strict=True))])[0]
        return tuple(encoded[column] for column in columns)

    def _managed_canonical_key_tuples(
        self, columns: list[str], values: list[tuple[Any, ...]]
    ) -> list[tuple[Any, ...]]:
        return [self._managed_canonical_key_tuple(columns, value) for value in values]

    def _managed_mirror_target_key_tuple(
        self, columns: list[str], values: tuple[Any, ...]
    ) -> tuple[str, ...]:
        """Return the representation used by ClickHouse mirror predicates."""
        return tuple(str(value) for value in self._managed_canonical_key_tuple(columns, values))

    def _managed_validate_values_against_destination_types(
        self,
        records: list[dict[str, Any]],
        destination_types: dict[str, str],
        table: str,
    ) -> None:
        """Validate every batch against the types already present in ClickHouse."""
        for column, data_type in destination_types.items():
            values = [record[column] for record in records if column in record]
            if not values:
                continue
            family = self._managed_type_family(data_type)
            if family == "integer":
                invalid_types = [
                    value
                    for value in values
                    if value is not None and (not isinstance(value, int) or isinstance(value, bool))
                ]
                if invalid_types:
                    raise ValueError(
                        f"Values for ClickHouse column {column!r} in {table!r} must be integers "
                        f"for destination type {data_type}; refusing the batch before INSERT."
                    )
                self._managed_validate_integer_values(column, data_type, values)
            elif family == "bool" and any(
                not isinstance(value, bool) for value in values if value is not None
            ):
                raise ValueError(
                    f"Values for ClickHouse column {column!r} in {table!r} must be booleans "
                    f"for destination type {data_type}; refusing the batch before INSERT."
                )
            elif family == "float" and any(
                not isinstance(value, (int, float, Decimal)) or isinstance(value, bool)
                for value in values
                if value is not None
            ):
                raise ValueError(
                    f"Values for ClickHouse column {column!r} in {table!r} must be numeric "
                    f"for destination type {data_type}; refusing the batch before INSERT."
                )
            elif family == "decimal" and any(
                not isinstance(value, (int, float, Decimal)) or isinstance(value, bool)
                for value in values
                if value is not None
            ):
                raise ValueError(
                    f"Values for ClickHouse column {column!r} in {table!r} must be numeric "
                    f"for destination type {data_type}; refusing the batch before INSERT."
                )
            elif family == "datetime" and any(
                not isinstance(value, (datetime, str)) for value in values if value is not None
            ):
                raise ValueError(
                    f"Values for ClickHouse column {column!r} in {table!r} must be datetimes "
                    f"for destination type {data_type}; refusing the batch before INSERT."
                )
            elif family == "date" and any(
                not isinstance(value, (date, str)) for value in values if value is not None
            ):
                raise ValueError(
                    f"Values for ClickHouse column {column!r} in {table!r} must be dates "
                    f"for destination type {data_type}; refusing the batch before INSERT."
                )

    @staticmethod
    def _managed_validate_declared_string_values(
        records: list[dict[str, Any]], source_types: dict[str, str]
    ) -> None:
        for column, source_type in source_types.items():
            normalized_source_type = source_type.strip().lower()
            if not any(
                token in normalized_source_type for token in ("char", "text", "string", "uuid")
            ):
                continue
            values = [
                record[column]
                for record in records
                if column in record and record[column] is not None
            ]
            ClickHouseDestination._managed_validate_string_values(column, source_type, values)

    @staticmethod
    def _managed_numeric_text(value: Any) -> Any:
        if isinstance(value, Decimal):
            return format(value, "f")
        if isinstance(value, (bool, int, float)):
            return str(value)
        return value

    @staticmethod
    def _managed_unwrap_type(type_name: str) -> tuple[str, set[str]]:
        """Unwrap ClickHouse's nullable/low-cardinality type wrappers."""
        normalized = type_name.strip().lower()
        wrappers: set[str] = set()
        while normalized.endswith(")"):
            opening = normalized.find("(")
            if opening <= 0:
                break
            wrapper = normalized[:opening].strip()
            if wrapper not in {"nullable", "lowcardinality"}:
                break
            wrappers.add(wrapper)
            normalized = normalized[opening + 1 : -1].strip()
        return normalized, wrappers

    @staticmethod
    def _managed_describe_table(client: Any, table_q: str) -> list[_ClickHouseTableColumn]:
        result = client.query(f"DESCRIBE TABLE {table_q}")
        columns: list[_ClickHouseTableColumn] = []
        for row in result.result_rows:
            name = str(row[0])
            data_type = str(row[1])
            default_type = str(row[2]) if len(row) > 2 else ""
            _, wrappers = ClickHouseDestination._managed_unwrap_type(data_type)
            columns.append(
                _ClickHouseTableColumn(
                    name=name,
                    data_type=data_type,
                    nullable="nullable" in wrappers,
                    has_default=bool(default_type),
                )
            )
        return columns

    @staticmethod
    def _managed_clickhouse_type(
        column: str,
        source_type: str | None,
        records: list[dict[str, Any]],
    ) -> str:
        if source_type:
            normalized, _ = ClickHouseDestination._managed_unwrap_type(source_type)
            if any(token in normalized for token in ("bool", "boolean")):
                return "Bool"
            if any(token in normalized for token in ("date_time", "datetime", "timestamp")):
                return "DateTime64(6)"
            if normalized in {"date", "date32"} or normalized.startswith("date("):
                return "Date"
            if normalized.startswith(("decimal", "numeric")):
                values = [
                    record[column]
                    for record in records
                    if column in record and isinstance(record[column], Decimal)
                ]
                if values:
                    return ClickHouseDestination._managed_decimal_type(values)
                return "Decimal(38,9)"
            integer_type = ClickHouseDestination._managed_declared_integer_type(normalized)
            if integer_type is not None:
                values = [
                    record[column]
                    for record in records
                    if column in record and record[column] is not None
                ]
                ClickHouseDestination._managed_validate_integer_values(column, integer_type, values)
                return integer_type
            if any(
                token in normalized for token in ("float", "double", "decimal", "numeric", "number")
            ):
                return "Float64"
            if any(token in normalized for token in ("json", "variant", "object", "array", "map")):
                return "String"
            if any(token in normalized for token in ("char", "text", "string", "uuid")):
                return "String"
            raise ValueError(
                f"Cannot map source type {source_type!r} for ClickHouse column {column!r}; "
                "declare a supported sync.columns type or cast the model output."
            )

        values = [
            record[column] for record in records if column in record and record[column] is not None
        ]
        if not values:
            raise ValueError(
                f"Cannot infer a ClickHouse type for column {column!r}: all values are null. "
                "Declare sync.columns[].type or provide a non-null value."
            )
        if all(isinstance(value, bool) for value in values):
            return "Bool"
        if all(isinstance(value, int) and not isinstance(value, bool) for value in values):
            minimum = min(values)
            maximum = max(values)
            if minimum >= -(2**63) and maximum <= 2**63 - 1:
                return "Int64"
            if minimum >= 0 and maximum <= 2**64 - 1:
                return "UInt64"
            if minimum >= -(2**127) and maximum <= 2**127 - 1:
                return "Int128"
            raise ValueError(
                f"Cannot map integer values for ClickHouse column {column!r}: values exceed "
                "the supported Int128 range. Declare a string column and cast the model "
                "output if these values are identifiers, or reduce their range."
            )
        if all(isinstance(value, (int, float)) and not isinstance(value, bool) for value in values):
            return "Float64"
        if all(isinstance(value, Decimal) for value in values):
            return ClickHouseDestination._managed_decimal_type(values)
        if all(isinstance(value, datetime) for value in values):
            return "DateTime64(6)"
        if all(isinstance(value, date) and not isinstance(value, datetime) for value in values):
            return "Date"
        if all(isinstance(value, str) for value in values):
            return "String"
        if all(isinstance(value, (dict, list)) for value in values):
            return "String"
        found = sorted({type(value).__name__ for value in values})
        raise ValueError(
            f"Cannot map Python value type(s) {found} for ClickHouse column {column!r}; "
            "supported values are str, int, float, Decimal, bool, date, datetime, and JSON "
            "objects/lists."
        )

    @staticmethod
    def _managed_decimal_type(values: list[Decimal]) -> str:
        """Choose a lossless Decimal128 type, falling back to String if needed."""
        max_scale = 0
        max_integer_digits = 1
        for value in values:
            if not value.is_finite():
                return "String"
            exponent = value.as_tuple().exponent
            if not isinstance(exponent, int):  # pragma: no cover - NaN/Inf handled above
                return "String"
            scale = max(-exponent, 0)
            integer_digits = max(value.adjusted() + 1, 1) if value else 1
            max_scale = max(max_scale, scale)
            max_integer_digits = max(max_integer_digits, integer_digits)
        precision = max_integer_digits + max_scale
        if precision > 38 or max_scale > 38:
            return "String"
        return f"Decimal({max(precision, 1)},{max_scale})"

    @staticmethod
    def _managed_declared_integer_type(normalized: str) -> str | None:
        """Map declared integer names while preserving explicit UInt widths."""
        normalized, _ = ClickHouseDestination._managed_unwrap_type(normalized)
        widths = {8, 16, 32, 64, 128, 256}
        if normalized.startswith("uint"):
            suffix = normalized[4:]
            width = int(suffix) if suffix.isdigit() else 64
            if width not in widths:
                raise ValueError(
                    f"Unsupported UInt width in declared ClickHouse type {normalized!r}."
                )
            return f"UInt{width}"
        if normalized.startswith("int") and normalized[3:].isdigit():
            width = int(normalized[3:])
            if width not in widths:
                raise ValueError(
                    f"Unsupported Int width in declared ClickHouse type {normalized!r}."
                )
            return f"Int{width}"
        if normalized in {"int", "integer", "bigint", "smallint", "tinyint"}:
            return "Int64"
        return None

    @staticmethod
    def _managed_validate_integer_values(column: str, data_type: str, values: list[Any]) -> None:
        bounds = ClickHouseDestination._managed_integer_bounds(data_type)
        if bounds is None:
            return
        lower, upper = bounds
        invalid = [
            value
            for value in values
            if isinstance(value, int)
            and not isinstance(value, bool)
            and not lower <= value <= upper
        ]
        if invalid:
            raise ValueError(
                f"Values for ClickHouse column {column!r} exceed {data_type} range "
                f"[{lower}, {upper}]; refusing the batch before CREATE or INSERT."
            )

    @staticmethod
    def _managed_validate_string_values(column: str, source_type: str, values: list[Any]) -> None:
        if any(not isinstance(value, (bytes, str)) for value in values):
            raise ValueError(
                f"Values for ClickHouse column {column!r} declared as {source_type!r} "
                "must be strings (bytes or str); refusing the batch before CREATE or ALTER."
            )

    @staticmethod
    def _managed_integer_bounds(data_type: str) -> tuple[int, int] | None:
        normalized, _ = ClickHouseDestination._managed_unwrap_type(data_type)
        if normalized.startswith("uint") and normalized[4:].isdigit():
            width = int(normalized[4:])
            return 0, 2**width - 1
        if normalized.startswith("int") and normalized[3:].isdigit():
            width = int(normalized[3:])
            return -(2 ** (width - 1)), 2 ** (width - 1) - 1
        return None

    @staticmethod
    def _managed_type_family(type_name: str) -> str:
        """Return the ClickHouse managed-table compatibility family."""
        normalized, _ = ClickHouseDestination._managed_unwrap_type(type_name)
        if normalized.startswith(("decimal", "numeric")):
            return "decimal"
        if normalized.startswith(("datetime", "date_time")):
            return "datetime"
        if normalized.startswith(("date",)):
            return "date"
        if normalized in {"bool", "boolean"} or "bool" in normalized:
            return "bool"
        if normalized.startswith(("float", "double")):
            return "float"
        if normalized.startswith(("int", "uint")) or normalized in {"integer", "bigint"}:
            return "integer"
        if normalized.startswith(("string", "fixedstring")):
            return "string"
        if normalized.startswith("enum"):
            return "enum"
        if normalized.startswith("array"):
            return "array"
        if normalized.startswith("map"):
            return "map"
        if normalized.startswith("tuple"):
            return "tuple"
        return "unsupported"

    @classmethod
    def _managed_source_family(
        cls,
        column: str,
        source_type: str | None,
        records: list[dict[str, Any]],
    ) -> str:
        if source_type:
            normalized = source_type.strip().lower()
            if any(token in normalized for token in ("json", "variant", "object", "array", "map")):
                return "json"
            if any(token in normalized for token in ("decimal", "numeric")):
                return "decimal"
            mapped = cls._managed_type_family(
                cls._managed_clickhouse_type(column, source_type, records)
            )
            if mapped:
                return mapped
        values = [
            record[column] for record in records if column in record and record[column] is not None
        ]
        if not values:
            return ""
        if all(isinstance(value, bool) for value in values):
            return "bool"
        if all(isinstance(value, int) and not isinstance(value, bool) for value in values):
            return "integer"
        if all(isinstance(value, Decimal) for value in values):
            return "decimal"
        if all(isinstance(value, (int, float)) and not isinstance(value, bool) for value in values):
            return "float"
        if all(isinstance(value, datetime) for value in values):
            return "datetime"
        if all(isinstance(value, date) and not isinstance(value, datetime) for value in values):
            return "date"
        if all(isinstance(value, str) for value in values):
            return "string"
        if all(isinstance(value, (dict, list)) for value in values):
            return "json"
        return ""

    @classmethod
    def _managed_incompatible_columns(
        cls,
        source_columns: list[str],
        destination_by_name: dict[str, _ClickHouseTableColumn],
        source_types: dict[str, str],
        records: list[dict[str, Any]],
    ) -> list[str]:
        incompatible: list[str] = []
        for column in source_columns:
            destination = destination_by_name.get(column)
            if destination is None:
                continue
            source_family = cls._managed_source_family(column, source_types.get(column), records)
            destination_family = cls._managed_type_family(destination.data_type)
            if not source_family or destination_family == "unsupported":
                if not source_family and destination.nullable:
                    continue
                detail = source_family or "unknown source"
                if destination_family == "unsupported":
                    detail += "; unsupported destination type family"
                incompatible.append(f"{column} ({detail} -> {destination.data_type})")
                continue
            compatible = source_family == destination_family
            compatible = compatible or (
                source_family == "integer" and destination_family in {"float", "decimal"}
            )
            compatible = compatible or (
                source_family in {"json", "bool", "integer", "float", "decimal"}
                and destination_family == "string"
            )
            if not compatible:
                incompatible.append(f"{column} ({source_family} -> {destination.data_type})")
        return sorted(incompatible)

    def _managed_reconstruct_encoded_columns(
        self,
        records: list[dict[str, Any]],
        destination_by_name: dict[str, _ClickHouseTableColumn],
        source_types: dict[str, str],
        table: str,
    ) -> None:
        """Recover String encodings when a fresh destination sees an existing table."""
        for column, destination in destination_by_name.items():
            source_type = source_types.get(column)
            values = [record[column] for record in records if column in record]
            if self._managed_type_family(destination.data_type) != "string":
                continue
            source_family = self._managed_source_family(column, source_type, records)
            has_json_values = any(isinstance(value, (dict, list)) for value in values)
            if has_json_values and (source_type is None or source_family != "json"):
                if source_type is None:
                    raise ValueError(
                        f"Existing ClickHouse String column {column!r} in {table!r} received "
                        "dict/list values without a declared JSON type; declare "
                        "sync.columns[].type: json so drt can encode them safely."
                    )
                raise ValueError(
                    f"Source column {column!r} is declared as {source_type!r} but contains "
                    "dict/list values; declare sync.columns[].type: json or cast the model "
                    "output before loading."
                )
            if source_family == "json":
                self._managed_json_columns.add(column)
            if source_family in {"bool", "integer", "float", "decimal"}:
                self._managed_decimal_string_columns.add(column)

    def _managed_build_create_table(
        self,
        config: ClickHouseDestinationConfig,
        columns: list[str],
        source_types: dict[str, str],
        records: list[dict[str, Any]],
    ) -> str:
        self._managed_validate_version_column(
            config, {column: column for column in columns}, source_types, records
        )
        keys = set(config.upsert_key or [])
        definitions = []
        for column in columns:
            data_type = self._managed_clickhouse_type(column, source_types.get(column), records)
            if source_types.get(column) and any(
                token in source_types[column].strip().lower()
                for token in ("json", "variant", "object", "array", "map")
            ):
                self._managed_json_columns.add(column)
            elif any(isinstance(record.get(column), (dict, list)) for record in records):
                self._managed_json_columns.add(column)
            elif data_type == "String" and any(
                isinstance(record.get(column), (bool, int, float, Decimal)) for record in records
            ):
                self._managed_decimal_string_columns.add(column)
            nullability = "" if column in keys or column == config.version_column else "Nullable"
            definitions.append(
                f"{backtick_quote_ident_part(column)} "
                f"{data_type if not nullability else f'{nullability}({data_type})'}"
            )
        if config.upsert_key:
            order_by = (
                backtick_quote_ident_part(config.upsert_key[0])
                if len(config.upsert_key) == 1
                else "("
                + ", ".join(backtick_quote_ident_part(column) for column in config.upsert_key)
                + ")"
            )
            engine = "ReplacingMergeTree"
            if config.version_column:
                engine += f"({backtick_quote_ident_part(config.version_column)})"
        else:
            order_by = "tuple()"
            engine = "MergeTree"
        return (
            f"CREATE TABLE IF NOT EXISTS {self._quote_ident(config.table)} "
            f"({', '.join(definitions)}) ENGINE = {engine} ORDER BY {order_by}"
        )

    def _managed_build_add_column(
        self,
        config: ClickHouseDestinationConfig,
        column: str,
        source_type: str | None,
        records: list[dict[str, Any]],
        *,
        data_type: str | None = None,
    ) -> str:
        if data_type is None:
            data_type = self._managed_clickhouse_type(column, source_type, records)
        if source_type and any(
            token in source_type.strip().lower()
            for token in ("json", "variant", "object", "array", "map")
        ):
            self._managed_json_columns.add(column)
        elif any(isinstance(record.get(column), (dict, list)) for record in records):
            self._managed_json_columns.add(column)
        elif data_type == "String" and any(
            isinstance(record.get(column), (bool, int, float, Decimal)) for record in records
        ):
            self._managed_decimal_string_columns.add(column)
        return (
            f"ALTER TABLE {self._quote_ident(config.table)} ADD COLUMN IF NOT EXISTS "
            f"{backtick_quote_ident_part(column)} Nullable({data_type})"
        )

    @staticmethod
    def _execute_managed_ddl(client: Any, statement: str, privilege: str, table: str) -> None:
        try:
            client.command(statement)
        except Exception as exc:  # noqa: BLE001 — preserve a useful DDL boundary
            raise RuntimeError(
                f"Could not {privilege} destination table {table!r} before loading: "
                f"{type(exc).__name__}: {exc}"
            ) from None

    def _refuse_leftover_shadows(self, client: Any, table: str, sync_options: SyncOptions) -> None:
        """Stop before copies of the table pile up.

        A shadow stays behind when its DROP fails (no privilege, a table over
        ``max_table_size_to_drop``, server unreachable) or the process is killed.
        """
        database, _, name = table.rpartition(".")
        prefix = f"{name}__drt_swap_"
        database_clause = (
            "database = {database_name:String}" if database else "database = currentDatabase()"
        )
        parameters: dict[str, Any] = {"prefix": prefix, "length": len(prefix) + 16}
        if database:
            parameters["database_name"] = database
        found = client.query(
            tag_query(
                f"SELECT name FROM system.tables WHERE {database_clause} "
                "AND startsWith(name, {prefix:String}) "
                "AND lengthUTF8(name) = {length:UInt64} ORDER BY name",
                sync_options,
            ),
            parameters=parameters,
        ).result_rows
        if len(found) >= MAX_SWAP_SHADOWS:
            names = ", ".join(str(row[0]) for row in found)
            raise RuntimeError(
                f"{len(found)} swap shadow tables already exist for {table!r}: {names}. "
                "Drop the ones no running sync is using, then run again."
            )

    def _drop_abandoned_shadow(self, config: DestinationConfig, shadow: str) -> None:
        """Best effort: the run has already failed, so never raise from here."""
        assert isinstance(config, ClickHouseDestinationConfig)
        try:
            client = self._connect(config)
            try:
                client.command(f"DROP TABLE IF EXISTS {self._quote_ident(shadow)}")
            finally:
                client.close()
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not drop swap shadow table %s: %s", shadow, exc)

    def list_orphan_swap_tables(
        self,
        config: DestinationConfig,
        base_table: str,
        older_than: timedelta | None = None,
    ) -> list[str]:
        """List exact legacy and per-run ClickHouse swap shadows.

        Current runs use ``<table>__drt_swap_<16 hex>``; releases before the
        per-run shadow change used exactly ``<table>__drt_swap``. No other
        prefix match is accepted. ClickHouse has no portable table-creation
        timestamp in this catalog, so ``older_than`` is best-effort and is
        intentionally reported rather than guessed from modification time.
        """
        assert isinstance(config, ClickHouseDestinationConfig)
        configured_database, _, configured_name = config.table.rpartition(".")
        base_database, _, base_name = base_table.rpartition(".")
        if configured_name != (base_name or base_table):
            return []
        if configured_database and base_database and configured_database != base_database:
            return []
        if older_than is not None:
            logger.info(
                "older_than filter requested but ClickHouse table age is not reliable; "
                "returning all exact swap-name matches"
            )

        pattern = rf"^{re.escape(configured_name)}__drt_swap(?:_[0-9a-fA-F]{{16}})?$"
        client = self._connect(config)
        try:
            database_clause = (
                "database = {database_name:String}"
                if configured_database
                else "database = currentDatabase()"
            )
            parameters: dict[str, Any] = {
                "legacy_name": f"{configured_name}__drt_swap",
                "pattern": pattern,
            }
            if configured_database:
                parameters["database_name"] = configured_database
            result = client.query(
                "SELECT database, name FROM system.tables "
                f"WHERE {database_clause} "
                "AND engine NOT LIKE '%View%' "
                "AND (name = {legacy_name:String} OR match(name, {pattern:String})) "
                "ORDER BY name",
                parameters=parameters,
            )
            matches: list[str] = []
            for database, name in result.result_rows:
                if re.fullmatch(pattern[1:-1], str(name)):
                    matches.append(f"{database}.{name}")
            return matches
        finally:
            client.close()

    def drop_orphan_swap_tables(
        self, config: DestinationConfig, tables: list[str]
    ) -> tuple[list[str], list[str]]:
        """Drop only exact swap shadows for the configured ClickHouse table."""
        assert isinstance(config, ClickHouseDestinationConfig)
        configured_database, _, configured_name = config.table.rpartition(".")
        pattern = rf"^{re.escape(configured_name)}__drt_swap(?:_[0-9a-fA-F]{{16}})?$"
        dropped: list[str] = []
        failed: list[str] = []
        client = self._connect(config)
        try:
            current_database = configured_database
            if not current_database:
                current_database = str(client.query("SELECT currentDatabase()").result_rows[0][0])
            for full_name in tables:
                if not full_name or full_name.count(".") != 1:
                    failed.append(full_name)
                    continue
                database, name = full_name.split(".", 1)
                if database != current_database or re.fullmatch(pattern[1:-1], name) is None:
                    failed.append(full_name)
                    continue
                try:
                    client.command(f"DROP TABLE IF EXISTS {self._quote_ident(full_name)}")
                    dropped.append(full_name)
                except Exception:
                    failed.append(full_name)
            return dropped, failed
        finally:
            client.close()

    def reset_write_state(self, config: DestinationConfig, sync_options: SyncOptions) -> None:
        """Clear per-run managed-table state after real or preview runs."""
        del sync_options
        # A run that failed before the exchange still owns a shadow, and no
        # later run would know its name.
        if self._swap_shadow_created and self._swap_shadow is not None:
            self._drop_abandoned_shadow(config, self._swap_shadow)
        self._replace_truncated = False
        self._swap_shadow_created = False
        self._swap_table = None
        self._mirror_keys = None
        self._mirror_scopes = None
        self._managed_table_checked = False
        self._managed_known_columns = {}
        self._managed_known_destination_types = {}
        self._managed_required_columns = set()
        self._managed_allowed_columns = None
        self._managed_dry_run_created = False
        self._managed_is_replacing_merge_tree = None
        self._managed_engine_name = None
        self._managed_engine_version_column = None
        self._managed_json_columns = set()
        self._managed_decimal_string_columns = set()

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, ClickHouseDestinationConfig)
        if not records:
            return SyncResult()

        update_only_key_types: dict[str, str] | None = None
        if sync_options.match_policy == "update_only":
            self._validate_update_only_records(records, config.upsert_key, config.table)
            update_only_key_types = self._inspect_update_only_key_types(config, sync_options)
            self._validate_update_only_key_values(records, update_only_key_types, config.table)

        preparation = self.prepare_table(records, config, sync_options, dry_run=False)
        records = preparation.records
        # Managed ``on_schema_change: ignore`` filtering is validated during
        # preparation. Keep the insert boundary defensive as well: an empty
        # record must never become an empty tuple in clickhouse-connect.
        self._managed_validate_record_shape(records)
        for warning in preparation.warnings:
            logging.getLogger(__name__).warning(warning)

        client = self._connect_for_sync(config, sync_options)
        result = SyncResult()

        try:
            if sync_options.mode == "replace" and sync_options.replace_strategy == "swap":
                result = self._load_replace_swap(
                    client,
                    records,
                    config.table,
                    sync_options,
                    config,
                )
            elif sync_options.match_policy == "update_only":
                assert update_only_key_types is not None
                result = self._load_update_only(
                    client, records, config, sync_options, update_only_key_types
                )
            else:
                if sync_options.mode == "replace" and not self._replace_truncated:
                    client.command(
                        tag_query(f"TRUNCATE TABLE {self._quote_ident(config.table)}", sync_options)
                    )
                    self._replace_truncated = True

                # clickhouse-connect's client.insert(table=...) interpolates
                # the table raw into "INSERT INTO {table} ..." with no quoting
                # (see clickhouse_connect/driver/insert.py), so pre-quote here.
                table_q = self._quote_ident(config.table)

                if not self._insert_all_runs(
                    client,
                    table_q,
                    records,
                    sync_options,
                    result,
                ):
                    return result

                # sync.mode: mirror (#340 Step 3) — accumulate upsert_key
                # tuples for the finalize_sync DELETE pass. Only keys from
                # successfully-loaded records are tracked (failed records
                # don't count as "source state").
                if sync_options.mode == "mirror":
                    assert config.upsert_key  # guarded above
                    if self._mirror_keys is None:
                        self._mirror_keys = []
                    scope_cols = (
                        sync_options.mirror.scope if sync_options.mirror is not None else None
                    )
                    if scope_cols and self._mirror_scopes is None:
                        self._mirror_scopes = set()
                    failed_indices = {re.batch_index for re in result.row_errors}
                    for idx, record in enumerate(records):
                        if idx in failed_indices:
                            continue
                        self._mirror_keys.append(
                            self._managed_canonical_key_tuple(
                                config.upsert_key,
                                tuple(record[k] for k in config.upsert_key),
                            )
                        )
                        if scope_cols:
                            assert self._mirror_scopes is not None
                            self._mirror_scopes.add(
                                self._managed_canonical_key_tuple(
                                    scope_cols, tuple(record[c] for c in scope_cols)
                                )
                            )
        finally:
            client.close()

        result.ddl.extend(preparation.ddl)
        return result

    def _load_update_only(
        self,
        client: Any,
        records: list[dict[str, Any]],
        config: ClickHouseDestinationConfig,
        sync_options: SyncOptions,
        key_types: dict[str, str],
    ) -> SyncResult:
        """Update only physical rows already present in ClickHouse.

        ClickHouse has no transactional keyed UPDATE/INSERT operation. A
        synchronous mutation is nevertheless safe for ``update_only`` because
        it can only rewrite rows selected by its key predicate; it never
        inserts a missing key. The existence read is used for
        ``skipped_no_match`` accounting. Counts are based on that pre-write
        check and assume no concurrent delete and reinsert of the same keys
        between the check and the mutation.
        """
        if not config.upsert_key:
            raise ValueError("sync.match_policy: update_only requires destination.upsert_key.")

        self._validate_update_only_records(records, config.upsert_key, config.table)
        self._validate_update_only_key_values(records, key_types, config.table)
        result = SyncResult()
        existing = self._existing_match_keys(
            client, config.table, config.upsert_key, records, sync_options
        )
        base_index = 0
        for columns, run_records in self._contiguous_signature_runs(records):
            update_columns = [column for column in columns if column not in config.upsert_key]
            if not update_columns:
                raise ValueError(
                    "sync.match_policy: update_only needs at least one non-key "
                    "column to update, but every column is in upsert_key."
                )

            for local_index, record in enumerate(run_records):
                index = base_index + local_index
                key = self._managed_mirror_target_key_tuple(
                    config.upsert_key,
                    tuple(record[column] for column in config.upsert_key),
                )
                if key not in existing:
                    result.skipped += 1
                    result.skipped_no_match += 1
                    continue

                assignments = ", ".join(
                    f"{backtick_quote_ident_part(column)} = %(value_{offset})s"
                    for offset, column in enumerate(update_columns)
                )
                predicates = " AND ".join(
                    f"{backtick_quote_ident_part(column)} = %(key_{offset})s"
                    for offset, column in enumerate(config.upsert_key)
                )
                statement = (
                    f"ALTER TABLE {self._quote_ident(config.table)} UPDATE {assignments} "
                    f"WHERE {predicates}"
                )
                parameters = {
                    **{
                        f"value_{offset}": record[column]
                        for offset, column in enumerate(update_columns)
                    },
                    **{
                        f"key_{offset}": record[column]
                        for offset, column in enumerate(config.upsert_key)
                    },
                }
                try:
                    client.command(
                        tag_query(statement, sync_options),
                        parameters=parameters,
                        settings={"mutations_sync": 1},
                    )
                    result.success += 1
                except Exception as exc:  # noqa: BLE001 — preserve row-level destination contract
                    result.failed += 1
                    result.row_errors.append(
                        RowError(
                            batch_index=index,
                            record_preview=json.dumps(record, default=str)[:200],
                            http_status=None,
                            error_message=str(exc),
                        )
                    )
                    if sync_options.on_error == "fail":
                        return result
            base_index += len(run_records)
        return result

    @staticmethod
    def _validate_update_only_records(
        records: list[dict[str, Any]], keys: list[str] | None, table: str
    ) -> None:
        """Validate all update-only records before touching ClickHouse."""
        if not keys:
            raise ValueError("sync.match_policy: update_only requires destination.upsert_key.")

        missing_by_record: dict[int, list[str]] = {}
        key_only_records: list[int] = []
        key_set = set(keys)
        for index, record in enumerate(records):
            missing = [key for key in keys if key not in record]
            if missing:
                missing_by_record[index] = missing
            if not any(column not in key_set for column in record):
                key_only_records.append(index)

        problems: list[str] = []
        if missing_by_record:
            problems.append(
                "upsert_key column(s) missing by record: "
                + ", ".join(f"{index}: {columns}" for index, columns in missing_by_record.items())
            )
        if key_only_records:
            problems.append(
                "update_only needs at least one non-key column to update; "
                "record(s): " + str(key_only_records)
            )
        if problems:
            raise ValueError(
                f"sync.match_policy: update_only records for {table!r} are invalid; "
                + "; ".join(problems)
            )

    @staticmethod
    def _validate_update_only_key_values(
        records: list[dict[str, Any]], key_types: dict[str, str], table: str
    ) -> None:
        """Require Python key values to match the inspected ClickHouse types."""
        for key, data_type in key_types.items():
            family = ClickHouseDestination._update_only_key_type_family(data_type)
            assert family is not None
            expected = "int" if family == "integer" else "str"
            for index, record in enumerate(records):
                value = record[key]
                matches = (
                    isinstance(value, int) and not isinstance(value, bool)
                    if family == "integer"
                    else isinstance(value, str)
                )
                if not matches:
                    raise ValueError(
                        "sync.match_policy: update_only key "
                        f"{key!r} in record {index} for {table!r} must be a Python "
                        f"{expected} for ClickHouse type {data_type!r}; got "
                        f"{type(value).__name__}."
                    )

    def _inspect_update_only_key_types(
        self, config: ClickHouseDestinationConfig, sync_options: SyncOptions
    ) -> dict[str, str]:
        """Read and validate update-only key types before any write or DDL."""
        assert config.upsert_key
        client = self._connect_for_sync(config, sync_options)
        try:
            database, separator, table_name = config.table.rpartition(".")
            database_clause = (
                "database = {database_name:String}" if separator else "database = currentDatabase()"
            )
            parameters: dict[str, Any] = {
                "table_name": table_name if separator else config.table,
                "key_names": config.upsert_key,
            }
            if separator:
                parameters["database_name"] = database
            result = client.query(
                tag_query(
                    "SELECT name, type FROM system.columns "
                    f"WHERE {database_clause} AND table = {{table_name:String}} "
                    "AND name IN {key_names:Array(String)}",
                    sync_options,
                ),
                parameters=parameters,
            )
        finally:
            client.close()

        found = {str(row[0]): str(row[1]) for row in result.result_rows}
        missing = [key for key in config.upsert_key if key not in found]
        if missing:
            raise ValueError(
                "sync.match_policy: update_only destination.upsert_key column(s) "
                f"{missing} were not found in ClickHouse table {config.table!r}."
            )

        key_types = {key: found[key] for key in config.upsert_key}
        for key, data_type in key_types.items():
            if self._update_only_key_type_family(data_type) is None:
                raise ValueError(
                    "sync.match_policy: update_only only supports integer or String "
                    "ClickHouse upsert_key columns (optionally wrapped in Nullable "
                    f"or LowCardinality); column {key!r} is {data_type!r}."
                )
        return key_types

    @staticmethod
    def _update_only_key_type_family(data_type: str) -> str | None:
        """Return the supported update-only key family, after known wrappers."""
        normalized = re.sub(r"\s+", "", data_type)
        while True:
            match = re.fullmatch(r"(?:Nullable|LowCardinality)\((.*)\)", normalized)
            if not match:
                break
            normalized = match.group(1)
        if normalized == "String":
            return "string"
        if re.fullmatch(r"(?:U?Int)(?:8|16|32|64|128|256)", normalized):
            return "integer"
        return None

    def _existing_match_keys(
        self,
        client: Any,
        table: str,
        upsert_columns: list[str],
        records: list[dict[str, Any]],
        sync_options: SyncOptions,
    ) -> set[tuple[str, ...]]:
        """Read the physical key set used to classify ``update_only`` rows."""
        keys = list(
            {
                self._managed_mirror_target_key_tuple(
                    upsert_columns,
                    tuple(record[column] for column in upsert_columns),
                )
                for record in records
            }
        )
        table_q = self._quote_ident(table)
        if len(upsert_columns) == 1:
            key_expr = f"toString({backtick_quote_ident_part(upsert_columns[0])})"
            statement = (
                f"SELECT {key_expr} FROM {table_q} WHERE {key_expr} IN {{keys:Array(String)}}"
            )
            parameters: dict[str, Any] = {"keys": [key[0] for key in keys]}
        else:
            key_expr = (
                "("
                + ", ".join(
                    f"toString({backtick_quote_ident_part(column)})" for column in upsert_columns
                )
                + ")"
            )
            tuple_type = "Tuple(" + ", ".join("String" for _ in upsert_columns) + ")"
            statement = (
                f"SELECT {key_expr} FROM {table_q} WHERE {key_expr} IN {{keys:Array({tuple_type})}}"
            )
            parameters = {"keys": keys}
        rows = client.query(tag_query(statement, sync_options), parameters=parameters).result_rows
        return {tuple(str(value) for value in row) for row in rows}

    def _contiguous_signature_runs(
        self, records: list[dict[str, Any]]
    ) -> list[tuple[list[str], list[dict[str, Any]]]]:
        """Partition ``records`` into runs of *contiguous* records sharing the
        same exact key set (#1091), preserving original order. Mirrors
        ``BaseSqlDestination._contiguous_signature_runs`` — duplicated here
        rather than imported, since ``ClickHouseDestination`` doesn't
        inherit that class (its ``client.insert()``-based write model has
        no shared base with the transactional SQL dialects).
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

    def _insert_all_runs(
        self,
        client: Any,
        table_q: str,
        records: list[dict[str, Any]],
        sync_options: SyncOptions,
        result: SyncResult,
    ) -> bool:
        """Dispatch ``_insert_batched`` once per contiguous key-signature run
        (#1091) instead of once for the whole batch with the batch-wide
        column union — a column absent from a run is omitted from that
        run's ``client.insert()`` call, letting the destination table's own
        ``DEFAULT`` apply, rather than binding an explicit ``NULL`` that
        would override it (caught in Codex review on #1135). No new
        atomicity exposure: ``client.insert()`` is never wrapped in an
        app-level transaction here — each call lands immediately regardless
        of chunking — so this adds nothing beyond the existing
        ``sync_options.batch_size`` chunking ``_insert_batched`` already
        does internally.
        """
        base_index = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            if not self._insert_batched(
                client,
                table_q,
                run_records,
                run_columns,
                sync_options,
                result,
                base_index=base_index,
            ):
                return False
            base_index += len(run_records)
        return True

    def _insert_batched(
        self,
        client: Any,
        table_q: str,
        records: list[dict[str, Any]],
        columns: list[str],
        sync_options: SyncOptions,
        result: SyncResult,
        *,
        base_index: int = 0,
    ) -> bool:
        """Insert batches, falling back to rows for exact error attribution."""
        for start in range(0, len(records), sync_options.batch_size):
            record_batch = records[start : start + sync_options.batch_size]

            # Keep a one-record batch on the existing row path. If it fails,
            # replaying the same insert would both add a round trip and change
            # the previous single-attempt semantics.
            if len(record_batch) > 1:
                rows = [[record.get(c) for c in columns] for record in record_batch]
                token = str(uuid.uuid4())
                settings = {"insert_deduplication_token": token}

                # HTTP failure is ambiguous: ClickHouse may have committed the
                # batch before the response was lost. Retry the identical batch
                # once with the same server-side dedup token before attributing
                # errors row by row. Per-row tokens cannot extend this safety:
                # the token belongs to the whole INSERT and would not match the
                # original batch token.
                #
                # Best-effort, not a guarantee: insert_deduplication_token only
                # takes effect if the table's dedup window is enabled server-
                # side (on by default for Replicated*MergeTree, off by default
                # for a plain non-replicated table) -- see the module docstring.
                # drt does not verify this, so on a table without it enabled, an
                # ambiguous failure can still duplicate rows on retry.
                for _attempt in range(2):
                    try:
                        client.insert(
                            table_q,
                            rows,
                            column_names=columns,
                            settings=settings,
                        )
                        result.success += len(record_batch)
                        break
                    except Exception:
                        pass
                else:
                    # Two failed identical batch requests fall back to the
                    # existing row path for exact RowError attribution.
                    for local_index, record in enumerate(record_batch):
                        index = base_index + start + local_index
                        batch_index = index
                        try:
                            row = [[record.get(c) for c in columns]]
                            client.insert(table_q, row, column_names=columns)
                            result.success += 1
                        except Exception as e:
                            result.failed += 1
                            result.row_errors.append(
                                RowError(
                                    batch_index=batch_index,
                                    record_preview=json.dumps(record, default=str)[:200],
                                    http_status=None,
                                    error_message=str(e),
                                )
                            )
                            if sync_options.on_error == "fail":
                                return False
                    continue

                continue

            # Existing per-row insert/error path for singleton batches.
            record = record_batch[0]
            try:
                row = [[record.get(c) for c in columns]]
                client.insert(table_q, row, column_names=columns)
                result.success += 1
            except Exception as e:
                index = base_index + start
                batch_index = index
                result.failed += 1
                result.row_errors.append(
                    RowError(
                        batch_index=batch_index,
                        record_preview=json.dumps(record, default=str)[:200],
                        http_status=None,
                        error_message=str(e),
                    )
                )
                if sync_options.on_error == "fail":
                    return False

        return True

    def _load_replace_swap(
        self,
        client: Any,
        records: list[dict[str, Any]],
        table: str,
        sync_options: SyncOptions,
        config: DestinationConfig,
    ) -> SyncResult:
        """Build a shadow table per sync; atomic EXCHANGE happens in finalize_sync.

        ClickHouse's ``CREATE TABLE shadow AS original`` clones the engine,
        partitioning, ORDER BY, and column definitions. INSERTs go to the shadow
        until :meth:`finalize_sync` runs ``EXCHANGE TABLES`` (atomic since 21.8).
        """
        result = SyncResult()
        if not self._swap_shadow_created:
            # A per-run name: two runs sharing one shadow could publish a mix
            # of both runs' rows and report success.
            self._swap_shadow = f"{table}__drt_swap_{uuid.uuid4().hex[:16]}"
        assert self._swap_shadow is not None
        shadow_q = self._quote_ident(self._swap_shadow)
        table_q = self._quote_ident(table)

        if not self._swap_shadow_created:
            self._refuse_leftover_shadows(client, table, sync_options)
            try:
                client.command(tag_query(f"CREATE TABLE {shadow_q} AS {table_q}", sync_options))
            except Exception:
                # The server may have created it and lost the response.
                self._drop_abandoned_shadow(config, self._swap_shadow)
                raise
            self._swap_shadow_created = True
            self._swap_table = table

        if not self._insert_all_runs(
            client,
            shadow_q,
            records,
            sync_options,
            result,
        ):
            # Drop the partial shadow + reset state so finalize_sync() cannot
            # EXCHANGE partial data into the live table. try/finally guarantees
            # state reset even if DROP fails; at worst we leave an orphan
            # shadow (tracked by #433).
            try:
                client.command(tag_query(f"DROP TABLE IF EXISTS {shadow_q}", sync_options))
            finally:
                self._swap_shadow_created = False
                self._swap_table = None

        return result

    def finalize_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """End-of-sync hook: EXCHANGE for swap-replace, ALTER DELETE for mirror.

        - ``mode=replace, replace_strategy=swap``: atomic ``EXCHANGE TABLES``
          (existing behaviour). After the exchange the shadow table holds the
          OLD data, so we drop it. ``EXCHANGE TABLES`` is atomic in
          ClickHouse 21.8+.
        - ``mode=mirror`` (#340 Step 3): ``ALTER TABLE ... DELETE WHERE
          <upsert_key> NOT IN (<observed>)`` mutation that removes
          destination rows whose key was not in the source. Skipped if the
          source produced no batches with records — treats "no observation"
          as "don't delete anything" for safety.
        """
        if sync_options.mode == "mirror":
            try:
                return self._finalize_mirror(config, sync_options)
            finally:
                # Reset mirror state regardless of result — a guard refusal is a
                # finalize failure too — so a re-run starts fresh.
                self._mirror_keys = None
                self._mirror_scopes = None

        if not self._swap_shadow_created or self._swap_table is None:
            return None

        assert isinstance(config, ClickHouseDestinationConfig)
        table = self._swap_table
        shadow = self._swap_shadow
        assert shadow is not None
        table_q = self._quote_ident(table)
        shadow_q = self._quote_ident(shadow)

        client = self._connect_for_sync(config, sync_options)
        try:
            try:
                if delete_guards_enabled(sync_options):
                    self._judge_swap(client, config, sync_options, table_q, shadow_q)
                client.command(tag_query(f"EXCHANGE TABLES {table_q} AND {shadow_q}", sync_options))
                # Shadow now contains the OLD data — drop it.
                client.command(tag_query(f"DROP TABLE {shadow_q}", sync_options))
            except Exception:
                # Refused by a guard, or failed on either side of the exchange:
                # the shadow is not needed, a failed run reloads from the source.
                try:
                    client.command(tag_query(f"DROP TABLE IF EXISTS {shadow_q}", sync_options))
                except Exception as exc:  # noqa: BLE001 — keep the original error
                    logger.warning("Could not drop swap shadow table %s: %s", shadow, exc)
                raise
        finally:
            run_cleanup_preserving_guard(client.close)
            self._swap_shadow_created = False
            self._swap_table = None

        return SyncResult()

    @staticmethod
    def _scope_clause(
        scope_cols: list[str] | None, scopes: list[tuple[Any, ...]] | None
    ) -> tuple[str, dict[str, Any]]:
        """``scope IN {scope_keys} AND `` prefix shared by the mutation and its count."""
        if not (scope_cols and scopes):
            return "", {}
        if len(scope_cols) == 1:
            scope_col_q = f"toString({backtick_quote_ident_part(scope_cols[0])})"
            return (
                f"{scope_col_q} IN {{scope_keys:Array(String)}} AND ",
                {"scope_keys": [str(s[0]) for s in scopes]},
            )
        scope_col_tuple = (
            "(" + ", ".join(f"toString({backtick_quote_ident_part(c)})" for c in scope_cols) + ")"
        )
        scope_tuple_type = "Tuple(" + ", ".join(["String"] * len(scope_cols)) + ")"
        return (
            f"{scope_col_tuple} IN {{scope_keys:Array({scope_tuple_type})}} AND ",
            {"scope_keys": [tuple(str(v) for v in s) for s in scopes]},
        )

    # --- run-time delete guards (#1218 part 2) ----------------------------
    def _count_rows(self, client: Any, sql: str, params: dict[str, Any], opts: SyncOptions) -> int:
        result = client.query(tag_query(sql, opts), parameters=params)
        return int(result.result_rows[0][0])

    def _build_mirror_count(
        self,
        table_q: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        scope_cols: list[str] | None,
        scopes: list[tuple[Any, ...]] | None,
        negate: bool,
    ) -> tuple[str, dict[str, Any]]:
        """``SELECT count()`` over exactly the mutation's WHERE predicate."""
        stmt, params = self._build_mirror_delete(
            table_q, upsert_cols, keys, scope_cols, scopes, negate
        )
        prefix = f"ALTER TABLE {table_q} DELETE WHERE "
        assert stmt.startswith(prefix)
        return f"SELECT count() FROM {table_q} WHERE " + stmt[len(prefix) :], params

    def _guard_mirror_delete(
        self,
        client: Any,
        sync_options: SyncOptions,
        table_q: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        scope_cols: list[str] | None,
        scopes: list[tuple[Any, ...]] | None,
        negate: bool,
        baseline: int | None | Literal["table"],
    ) -> None:
        """Judge the mutation before it runs. ClickHouse mutations report no row count."""
        if not delete_guards_enabled(sync_options):
            return
        sql, params = self._build_mirror_count(
            table_q, upsert_cols, keys, scope_cols, scopes, negate
        )
        deletes = self._count_rows(client, sql, params, sync_options)
        guards = sync_options.guards
        denominator: int | None
        if baseline == "table":
            denominator = None
            if guards is not None and guards.max_delete_pct is not None:
                scope_clause, scope_params = self._scope_clause(scope_cols, scopes)
                where = f" WHERE {scope_clause[: -len(' AND ')]}" if scope_clause else ""
                denominator = self._count_rows(
                    client, f"SELECT count() FROM {table_q}{where}", scope_params, sync_options
                )
        else:
            denominator = baseline
        judge_delete_guards(sync_options, deletes=deletes, baseline=denominator)

    def _judge_swap(
        self,
        client: Any,
        config: ClickHouseDestinationConfig,
        sync_options: SyncOptions,
        table_q: str,
        shadow_q: str,
    ) -> None:
        """Compare the shadow with the live table before EXCHANGE TABLES."""
        live_rows = self._count_rows(client, f"SELECT count() FROM {table_q}", {}, sync_options)
        upsert_cols = list(config.upsert_key or [])
        if upsert_cols:
            # NULL-safe on both sides without a sentinel string: a NULL key and the
            # literal text of any sentinel must never compare equal, or a live NULL
            # row would read as "kept" and the swap would delete it unseen.
            # ifNull keeps the payload non-Nullable: with the default
            # transform_null_in=0 a NULL inside a tuple never matches under IN.
            exprs = ", ".join(
                f"isNull({backtick_quote_ident_part(c)}), "
                f"ifNull(toString({backtick_quote_ident_part(c)}), '')"
                for c in upsert_cols
            )
            lhs = rhs = f"({exprs})"
            deletes = self._count_rows(
                client,
                f"SELECT count() FROM {table_q} WHERE {lhs} NOT IN (SELECT {rhs} FROM {shadow_q})",
                {},
                sync_options,
            )
        else:
            # Keyless replace: the documented cardinality-only fallback.
            shadow_rows = self._count_rows(
                client, f"SELECT count() FROM {shadow_q}", {}, sync_options
            )
            deletes = max(live_rows - shadow_rows, 0)
        judge_delete_guards(sync_options, deletes=deletes, baseline=live_rows)

    def _build_mirror_delete(
        self,
        table_q: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        scope_cols: list[str] | None,
        scopes: list[tuple[Any, ...]] | None,
        negate: bool,
    ) -> tuple[str, dict[str, Any]]:
        """Build an ``ALTER TABLE ... DELETE`` mutation (#340 Step 3 / #687 / #692).

        Uses clickhouse_connect's native ``{name:Type}`` parameter
        substitution with ``Array(String)`` (single column) or
        ``Array(Tuple(String, ...))`` (composite). Both column references
        and parameter values are coerced with ``toString()`` so the
        comparison works regardless of the source column type — at the
        cost of skipping any index on the upsert_key column.

        ``scope_cols``/``scopes`` (#692, mirroring Postgres/MySQL/Snowflake's
        #687 handling) prepend a ``scope IN {scope_keys:...} AND`` clause in
        the same shape. ``negate`` selects destination-strategy (``NOT IN``,
        delete what's absent) vs. tracked-strategy (``IN``, delete exactly
        these keys). Caller runs the returned statement with
        ``settings={"mutations_sync": 1}`` so the call blocks until the
        mutation finishes.
        """
        op = "NOT IN" if negate else "IN"
        keys = [self._managed_mirror_target_key_tuple(upsert_cols, key) for key in keys]
        if scope_cols and scopes:
            scopes = [self._managed_mirror_target_key_tuple(scope_cols, scope) for scope in scopes]
        scope_clause, params = self._scope_clause(scope_cols, scopes)

        if len(upsert_cols) == 1:
            col_q = f"toString({backtick_quote_ident_part(upsert_cols[0])})"
            sql = (
                f"ALTER TABLE {table_q} DELETE "
                f"WHERE {scope_clause}{col_q} {op} {{keys:Array(String)}}"
            )
            params["keys"] = [str(k[0]) for k in keys]
        else:
            col_tuple = (
                "("
                + ", ".join(f"toString({backtick_quote_ident_part(c)})" for c in upsert_cols)
                + ")"
            )
            tuple_type = "Tuple(" + ", ".join(["String"] * len(upsert_cols)) + ")"
            sql = (
                f"ALTER TABLE {table_q} DELETE "
                f"WHERE {scope_clause}{col_tuple} {op} {{keys:Array({tuple_type})}}"
            )
            params["keys"] = [tuple(str(v) for v in k) for k in keys]
        return sql, params

    def _finalize_mirror(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """``sync.mode: mirror`` end-of-sync DELETE pass (#340 Step 3 / #687).

        Deletes destination rows whose ``upsert_key`` tuple is not in the
        set of keys observed across all batches, via
        :meth:`_build_mirror_delete`. Mirror mode is intended for
        small/medium reference tables — the ``toString()`` comparison skips
        any index on the upsert_key column; the temp-table strategy (#340
        follow-up) targets the high-cardinality case.

        ``mirror.strategy: diff`` (#1177) deletes the exact source snapshot
        removals even when no rows were loaded. ``mirror.strategy: tracked``
        (#692) dispatches to :meth:`_finalize_mirror_tracked` instead —
        state-based diff rather than the whole-table diff below. Tracked
        mirror shares the empty-source guard, so a transient empty source
        also keeps a tracked baseline intact.

        Returns ``None`` when ``_mirror_keys`` is empty or ``None`` —
        treats "no batch with records was ever observed" as a signal to
        skip the DELETE entirely, so a transient empty source doesn't
        wipe the destination.
        """
        assert isinstance(config, ClickHouseDestinationConfig)

        # mirror.strategy: diff (#1177) consumes the source snapshot diff's
        # exact removed-key list. It is independent of _mirror_keys: a run
        # with removals only legitimately loads no records but still needs
        # this finalize-time DELETE.
        if sync_options.mirror is not None and sync_options.mirror.strategy == "diff":
            return self._finalize_mirror_diff(config, sync_options)

        if not self._mirror_keys:
            return None

        if sync_options.mirror is not None and sync_options.mirror.strategy == "tracked":
            return self._finalize_mirror_tracked(config, sync_options)

        upsert_cols = config.upsert_key
        assert upsert_cols  # guarded in load()

        # Dedupe to keep the IN list compact when batches overlap.
        keys = list({tuple(k) for k in self._mirror_keys})
        table_q = self._quote_ident(config.table)

        # mirror.scope (#687/#692) — restrict the diff to rows under parents
        # this run actually observed. list(), not sorted() — scope values
        # may include None (unorderable).
        scope_cols = sync_options.mirror.scope if sync_options.mirror is not None else None
        scopes = list(self._mirror_scopes or set()) if scope_cols else None

        client = self._connect_for_sync(config, sync_options)
        try:
            self._guard_mirror_delete(
                client,
                sync_options,
                table_q,
                upsert_cols,
                keys,
                scope_cols,
                scopes,
                True,
                "table",
            )
            sql, params = self._build_mirror_delete(
                table_q, upsert_cols, keys, scope_cols, scopes, negate=True
            )
            client.command(
                tag_query(sql, sync_options), parameters=params, settings={"mutations_sync": 1}
            )
        finally:
            run_cleanup_preserving_guard(client.close)

        # SyncResult has no dedicated `deleted` field; future work tracks
        # this separately. Returning a bare SyncResult signals "finalize
        # ran successfully" to the engine without inflating success/failed.
        return SyncResult()

    def _finalize_mirror_diff(
        self, config: ClickHouseDestinationConfig, sync_options: SyncOptions
    ) -> SyncResult | None:
        """Delete exactly the keys source-side snapshot diff marked removed."""
        removed_keys = sync_options._diff_removed_keys
        if not removed_keys:
            return None

        upsert_cols = config.upsert_key
        assert upsert_cols  # guarded in load()
        keys = [tuple(row[col] for col in upsert_cols) for row in removed_keys]
        table_q = self._quote_ident(config.table)

        client = self._connect_for_sync(config, sync_options)
        try:
            # Diff reports no percentage baseline: max_delete_pct fails closed.
            self._guard_mirror_delete(
                client, sync_options, table_q, upsert_cols, keys, None, None, False, None
            )
            sql, params = self._build_mirror_delete(
                table_q,
                upsert_cols,
                keys,
                None,
                None,
                negate=False,
            )
            client.command(
                tag_query(sql, sync_options),
                parameters=params,
                settings={"mutations_sync": 1},
            )
        finally:
            run_cleanup_preserving_guard(client.close)

        return SyncResult()

    def _finalize_mirror_tracked(self, config: Any, sync_options: SyncOptions) -> SyncResult | None:
        """``mirror.strategy: tracked`` (#692) — delete only rows drt synced.

        Same Census-style algorithm as
        ``BaseSqlDestination._finalize_mirror_tracked`` (Postgres/MySQL,
        #686/#694) and the Snowflake destination's version: reads the
        previously-synced key set for this sync from a drt-managed
        ``_drt_synced_keys`` table, deletes ``previous - current`` from the
        target, and rewrites the state to the current key set. First run
        (or lost state) baselines: record keys, delete nothing, WARN.

        Two real ClickHouse-specific differences from the other three
        dialects:

        - **No table qualification needed** — like the target table
          (``config.table``, unqualified — see ``ClickHouseDestinationConfig``),
          the state table is created and addressed unqualified, resolving
          against the connection's own default database (set at connect
          time via ``database``/``database_env``).
        - **No cross-statement transaction.** Postgres/MySQL/Snowflake commit
          the target DELETE and the state rewrite together; ClickHouse has no
          such thing here — each statement is its own mutation. Ordering is
          chosen so a failure between them degrades safely: the target
          DELETE runs *first*, so if the state rewrite fails afterward, the
          state table is left holding entries for now-deleted target rows —
          harmless (a stale key deleted a second time is a no-op) — or, if
          the state table's own DELETE half succeeds but the INSERT half
          doesn't, ``previous`` reads back empty next run and the algorithm's
          existing "no prior state" baseline path takes over (WARN,
          re-baseline, no deletes) rather than deleting anything wrongly.
          Reversing the order — state first, target DELETE second — would
          fail the other way: a target-DELETE failure would leave already-
          gone-from-state keys still present on the target with nothing to
          ever clean them up.

        ``mirror.scope`` + ``strategy: tracked`` (#694 part 1) prunes both
        the state read and the state rewrite to the observed scope — see
        ``BaseSqlDestination._finalize_mirror_tracked`` for the full
        rationale; the algorithm here is identical, just against
        ClickHouse's own mutation/insert primitives.

        SQL-side diff (#694 part 2): unlike the other three dialects, no
        scratch/temp table is used here — ClickHouse's ``Array(String)``
        named parameters already hold this run's entire key-hash set as a
        *single* bound value (no per-element placeholder, so no marker-count
        limit the way Databricks' native paramstyle has), so both directions
        of the diff are plain ``NOT IN`` / ``arrayJoin`` queries against that
        one parameter instead of a joined-against table. ``previous -
        current`` (the diff, typically small **for unscoped tracked
        mirror**) and ``current - previous`` (genuinely-new keys) both run
        entirely in ClickHouse; only their results reach Python. Scope-
        filtering the diff in Python afterward is mathematically equivalent
        to filtering the full previous set by scope first (same proof as
        the base implementation: scope membership and current-membership
        are independent conditions) — but the diff query itself has no
        scope predicate, so a scoped run touching one of many historically-
        tracked scopes doesn't get the same memory win (#890). The old
        "read every untouched row so it can be reinserted unchanged" step
        for scope-preserved rows is gone — untouched rows are simply never
        selected by either query.

        The failure-mode ordering above still holds with the split state
        rewrite (delete-diffed-hashes, then insert-new-hashes, rather than
        one blanket delete-all-then-insert-current): if the state DELETE
        half succeeds but the INSERT half fails, only the *new* keys this
        run observed go untracked — strictly narrower exposure than the
        original blanket rewrite, where the same failure lost tracking for
        every key in the current run.
        """
        import logging

        from drt.destinations._mirror_state import (
            STATE_TABLE,
            decode_key,
            key_hash,
            key_json,
            scope_key_json,
            scope_spec_json,
        )

        assert isinstance(config, ClickHouseDestinationConfig)
        sync_name = sync_options._sync_name or config.table
        upsert_cols = config.upsert_key
        assert upsert_cols  # guarded in load()
        current = list(
            {
                self._managed_canonical_key_tuple(upsert_cols, tuple(k))
                for k in self._mirror_keys or []
            }
        )
        table_q = self._quote_ident(config.table)
        state_q = self._quote_ident(STATE_TABLE)
        current_by_hash = {key_hash(k): k for k in current}
        current_hashes = list(current_by_hash.keys())

        scope_cols = sync_options.mirror.scope if sync_options.mirror is not None else None
        scope_positions = [upsert_cols.index(c) for c in scope_cols] if scope_cols else None
        observed_scopes = (
            set(self._managed_canonical_key_tuples(scope_cols, list(self._mirror_scopes or set())))
            if scope_positions and scope_cols
            else None
        )
        observed_target_scopes = (
            {
                self._managed_mirror_target_key_tuple(scope_cols, scope)
                for scope in self._mirror_scopes or set()
            }
            if scope_positions and scope_cols
            else None
        )

        client = self._connect_for_sync(config, sync_options)
        try:
            # Pre-provisioning (mirrors #695): only CREATE when the state
            # table is genuinely absent, so a locked-down destination user
            # can run against one an admin created ahead of time.
            exists = client.query(tag_query(f"EXISTS TABLE {state_q}", sync_options))
            fresh_table = not exists.result_rows[0][0]
            if fresh_table:
                client.command(
                    tag_query(
                        f"CREATE TABLE IF NOT EXISTS {state_q} ("
                        "sync_name String, key_hash String, key_json String, "
                        "scope_spec Nullable(String), scope_key Nullable(String)"
                        ") ENGINE = MergeTree ORDER BY (sync_name, key_hash)",
                        sync_options,
                    )
                )

            # #890: scope columns let the diff be narrowed server-side. Probed
            # only for a scoped run — an unscoped sync gains nothing and must
            # not pay a probe, let alone DDL, for it.
            #
            # ``Nullable(String)`` rather than plain ``String``: the predicate
            # below has to tell "written before these columns existed" apart
            # from "written with an empty scope value", and ClickHouse's default
            # String has no NULL to carry that difference.
            #
            # Asked via ``system.columns`` rather than ``information_schema`` —
            # the latter exists on modern ClickHouse but is a compatibility
            # shim, which is also why ``drt/destinations/schema.py`` does not
            # cover this dialect.
            scope_spec = scope_spec_json(list(scope_cols)) if scope_cols else None
            scope_sql = False
            if scope_positions is not None:
                if fresh_table:
                    scope_sql = True  # created with the columns
                else:
                    probe = client.query(
                        tag_query(
                            "SELECT count() FROM system.columns "
                            "WHERE database = currentDatabase() AND table = {tbl:String} "
                            "AND name IN ('scope_spec', 'scope_key')",
                            sync_options,
                        ),
                        parameters={"tbl": STATE_TABLE},
                    )
                    if probe.result_rows and probe.result_rows[0][0] == 2:
                        scope_sql = True
                    else:
                        # No SAVEPOINT, as on the Snowflake leg and unlike
                        # Postgres/MySQL: there is no open transaction here to
                        # poison, so a refused ALTER fails on its own. A refusal
                        # keeps the run on the Python-only filter, permanently
                        # and without an error (#695 family).
                        try:
                            client.command(
                                tag_query(
                                    f"ALTER TABLE {state_q} "
                                    "ADD COLUMN scope_spec Nullable(String), "
                                    "ADD COLUMN scope_key Nullable(String)",
                                    sync_options,
                                )
                            )
                        except Exception:  # noqa: BLE001 — a supported state
                            pass
                        else:
                            scope_sql = True

            # Baseline check: a cheap existence probe, never a full read.
            baseline_probe = client.query(
                tag_query(
                    f"SELECT 1 FROM {state_q} WHERE sync_name = {{sync_name:String}} LIMIT 1",
                    sync_options,
                ),
                parameters={"sync_name": sync_name},
            )
            previous_exists = bool(baseline_probe.result_rows)

            # #890, mirroring the other legs. The first two branches are what
            # keep this a purely *coarse* filter — every row they let through is
            # re-checked exactly by the Python filter below, so it can only ever
            # return too many rows, never too few:
            #   scope_key IS NULL → written before the columns existed
            #   scope_spec != ... → written under a different mirror.scope, so
            #                       its frozen scope_key means nothing here
            #
            # Unlike Postgres/MySQL/Snowflake, the first bucket is never healed
            # here. Those dialects backfill scope_key lazily from the diff —
            # cheap, since the rows are already fetched and decoded, and the
            # write is a plain UPDATE. On ClickHouse the equivalent is ALTER
            # TABLE ... UPDATE, a mutation that rewrites parts rather than a
            # cheap per-row write, so "already in hand" doesn't make it cheap
            # here too. Deliberate (#906): keys tracked before this upgrade
            # keep falling through to the Python filter, permanently, unless
            # an operator rebaselines. Keys added after the upgrade get the
            # full SQL-side narrowing.
            diff_sql = (
                f"SELECT key_hash, key_json FROM {state_q} "
                "WHERE sync_name = {sync_name:String} "
                "AND key_hash NOT IN {current_hashes:Array(String)}"
            )
            diff_params: dict[str, Any] = {
                "sync_name": sync_name,
                "current_hashes": current_hashes,
            }
            if scope_sql and observed_scopes:
                diff_sql += (
                    " AND (scope_key IS NULL OR scope_spec != {scope_spec:String} "
                    "OR scope_key IN {scope_keys:Array(String)})"
                )
                diff_params["scope_spec"] = scope_spec
                diff_params["scope_keys"] = sorted(key_json(sc) for sc in observed_scopes)
            diff_result = client.query(tag_query(diff_sql, sync_options), parameters=diff_params)
            raw_diff = diff_result.result_rows

            if (
                scope_positions is not None
                and observed_scopes is not None
                and observed_target_scopes is not None
            ):
                state_to_delete = [
                    decode_key(kj)
                    for _h, kj in raw_diff
                    if tuple(
                        self._managed_mirror_target_key_tuple(
                            scope_cols or [],
                            tuple(decode_key(kj)[p] for p in scope_positions),
                        )
                    )
                    in observed_target_scopes
                ]
            else:
                state_to_delete = [decode_key(kj) for _h, kj in raw_diff]

            # State written before managed String-key canonicalisation can
            # contain a different JSON type for the same destination value
            # (for example, ``[1]`` versus ``["1"]``).  The old state row
            # still needs removing, but its decoded value must not be allowed
            # to delete the current row after conversion to the destination's
            # canonical representation.
            current_key_set = {
                self._managed_mirror_target_key_tuple(upsert_cols, key) for key in current
            }
            target_to_delete = list(
                dict.fromkeys(
                    canonical
                    for key in state_to_delete
                    if (canonical := self._managed_mirror_target_key_tuple(upsert_cols, key))
                    not in current_key_set
                )
            )

            if target_to_delete:
                tracked_baseline: int | None = None
                limits = sync_options.guards
                if (
                    scope_positions is None
                    and limits is not None
                    and limits.max_delete_pct is not None
                ):
                    # Unscoped: every tracked key of this sync is in the denominator.
                    # A scoped run leaves it unavailable, so a percentage fails closed.
                    tracked_baseline = self._count_rows(
                        client,
                        f"SELECT count() FROM {state_q} WHERE sync_name = {{sync_name:String}}",
                        {"sync_name": sync_name},
                        sync_options,
                    )
                self._guard_mirror_delete(
                    client,
                    sync_options,
                    table_q,
                    upsert_cols,
                    target_to_delete,
                    None,
                    None,
                    False,
                    tracked_baseline,
                )
                sql, params = self._build_mirror_delete(
                    table_q, upsert_cols, target_to_delete, None, None, negate=False
                )
                client.command(
                    tag_query(sql, sync_options),
                    parameters=params,
                    settings={"mutations_sync": 1},
                )
            elif not previous_exists:
                logging.getLogger(__name__).warning(
                    "tracked mirror: no prior state for sync %r in %s — "
                    "baselining this run's %d key(s); no deletes this run.",
                    sync_name,
                    STATE_TABLE,
                    len(current),
                )

            if state_to_delete:
                client.command(
                    tag_query(
                        f"ALTER TABLE {state_q} DELETE WHERE sync_name = {{sync_name:String}} "
                        "AND key_hash IN {hashes:Array(String)}",
                        sync_options,
                    ),
                    parameters={
                        "sync_name": sync_name,
                        "hashes": [key_hash(k) for k in state_to_delete],
                    },
                    settings={"mutations_sync": 1},
                )

            new_hashes_result = client.query(
                tag_query(
                    "SELECT arrayJoin({current_hashes:Array(String)}) AS key_hash "
                    f"WHERE key_hash NOT IN (SELECT key_hash FROM {state_q} "
                    "WHERE sync_name = {sync_name:String})",
                    sync_options,
                ),
                parameters={"sync_name": sync_name, "current_hashes": current_hashes},
            )
            new_hashes = [row[0] for row in new_hashes_result.result_rows]
            if new_hashes:
                if scope_sql and scope_positions is not None:
                    state_rows = [
                        [
                            sync_name,
                            h,
                            key_json(current_by_hash[h]),
                            scope_spec,
                            scope_key_json(current_by_hash[h], scope_positions),
                        ]
                        for h in new_hashes
                    ]
                    columns = ["sync_name", "key_hash", "key_json", "scope_spec", "scope_key"]
                else:
                    # Unscoped, or the columns are unavailable — they stay NULL,
                    # which the predicate above always lets through.
                    state_rows = [[sync_name, h, key_json(current_by_hash[h])] for h in new_hashes]
                    columns = ["sync_name", "key_hash", "key_json"]
                client.insert(state_q, state_rows, column_names=columns)
        finally:
            run_cleanup_preserving_guard(client.close)

        return SyncResult()

    @staticmethod
    def _quote_ident(table: str) -> str:
        """Backtick-quote a (possibly database-qualified) identifier.

        ``mydb.scores`` -> ``\\`mydb\\`.\\`scores\\``` ; ``scores`` -> ``\\`scores\\```.
        """
        from drt.destinations.sql_utils import backtick_quote_ident

        return backtick_quote_ident(table)

    def get_row_count(self, config: DestinationConfig) -> int:
        """Get the current row count from the destination table.

        Args:
            config: Destination configuration (must be ClickHouseDestinationConfig).

        Returns:
            Row count as integer.

        Raises:
            Exception: If connection or query fails.
        """
        assert isinstance(config, ClickHouseDestinationConfig)
        client = self._connect(config)
        try:
            result = client.query(f"SELECT COUNT(*) FROM {self._quote_ident(config.table)}")
            # clickhouse_connect returns a QueryResult object
            # result.result_rows is a list of tuples
            if result.result_rows:
                return int(result.result_rows[0][0])
            return 0
        finally:
            client.close()

    def get_table_name(self, config: DestinationConfig) -> str:
        """Implements ``QueryableDestination`` (#469)."""
        assert isinstance(config, ClickHouseDestinationConfig)
        return config.table

    def execute_test_query(self, config: DestinationConfig, query: str) -> int:
        """Implements ``QueryableDestination`` (#469).

        Raises:
            Exception: If connection or query fails.
        """
        assert isinstance(config, ClickHouseDestinationConfig)
        client = self._connect(config)
        try:
            result = client.query(query)
            val: Any = result.result_rows[0][0]
            return int(val)
        finally:
            client.close()

    def test_connection(self, config: DestinationConfig) -> None:
        """Test connectivity by establishing a connection and running SELECT 1."""
        assert isinstance(config, ClickHouseDestinationConfig)
        client = self._connect(config)
        try:
            client.command("SELECT 1")
        finally:
            client.close()

    def _connect_for_sync(
        self, config: ClickHouseDestinationConfig, sync_options: SyncOptions
    ) -> Any:
        query_tags = getattr(sync_options, "_query_tags", None)
        if query_tags is None:
            return self._connect(config)
        return self._connect(config, query_tags=query_tags)

    @classmethod
    def _connect(
        cls,
        config: ClickHouseDestinationConfig,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Any:
        try:
            import clickhouse_connect  # type: ignore[import-untyped]
        except ImportError as e:
            raise ImportError(
                "ClickHouse destination requires: pip install drt-core[clickhouse]"
            ) from e

        # Connection string takes precedence
        conn_str = (
            resolve_env(None, config.connection_string_env)
            if config.connection_string_env
            else None
        )
        if conn_str:
            dsn_kwargs: dict[str, Any] = {"dsn": conn_str}
            return clickhouse_connect.get_client(**dsn_kwargs)

        # Fall back to individual parameters
        host = resolve_env(config.host, config.host_env)
        database = resolve_env(config.database, config.database_env)
        user = resolve_env(config.user, config.user_env)
        password = resolve_env(config.password, config.password_env) or ""

        if not host:
            raise ValueError("ClickHouse destination: host could not be resolved.")
        if not database:
            raise ValueError("ClickHouse destination: database could not be resolved.")

        kwargs: dict[str, Any] = {
            "host": host,
            "port": config.port,
            "database": database,
            "username": user or "default",
            "password": password,
            "secure": config.secure,
        }
        return clickhouse_connect.get_client(**kwargs)
