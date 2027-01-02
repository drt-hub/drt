"""Local-file DuckDB destination (ADR 0026, PRs 1-5).

This local-file slice deliberately keeps the contract small: append-only INSERT,
keyed INSERT ... ON CONFLICT DO UPDATE, staged replacement, a
destination-strategy mirror pass, managed tables, and read-only target queries
for validation and planning. Tracked/diff mirror, hooks, backfill, and remote
URIs remain unsupported.
"""

from __future__ import annotations

import json
import math
import threading
import uuid
from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any, NoReturn

from drt.config.hooks import HookSqlValidationError, validate_duckdb_hook_sql_shape
from drt.config.models import DestinationConfig, DuckDBDestinationConfig, SyncOptions
from drt.destinations.base import SyncResult, TablePreparation
from drt.destinations.duckdb_types import (
    decimal_parts,
    decimal_quantize,
    infer_managed_duckdb_type,
    json_bind,
    managed_duckdb_type,
    value_fits,
)
from drt.destinations.row_errors import RowError, record_preview
from drt.destinations.sql_utils import (
    MIRROR_UPSERT_KEY_MSG,
    double_quote_ident,
    double_quote_ident_part,
    tag_query,
)
from drt.engine.guards import delete_guards_enabled, judge_delete_guards
from drt.sources.base import HookExecutionStatement, HookStatementOutcome, SqlHookExecutionError
from drt.sources.hooks import execute_hook_statements

_LOCKS: dict[str, threading.Lock] = {}
_LOCKS_GUARD = threading.Lock()
_DUCKDB_BACKFILL_INTEGER_TYPES = frozenset(
    {
        "TINYINT",
        "SMALLINT",
        "INTEGER",
        "BIGINT",
        "HUGEINT",
        "UTINYINT",
        "USMALLINT",
        "UINTEGER",
        "UBIGINT",
        "UHUGEINT",
    }
)
_DUCKDB_BACKFILL_STRING_TYPES = frozenset({"VARCHAR"})


class DuckDBDestinationError(RuntimeError):
    """A stable, actionable local DuckDB destination error."""


class DuckDBFileLockedError(DuckDBDestinationError):
    """The local DuckDB file is already locked by another writer."""


class _ContentFreeRowError(ValueError):
    """A row validation error whose preview may contain column names only."""

    def __init__(self, message: str, column_names: list[str]) -> None:
        super().__init__(message)
        self.column_names = column_names


class _DuckDBHookTimeout(RuntimeError):
    """A DuckDB transaction operation exceeded its local watchdog."""


class _DuckDBHookDeliveryUnknown(RuntimeError):
    """DuckDB may have applied a commit before reporting an error."""


def _run_duckdb_hook_operation(
    operation: Callable[[], None],
    connection: Any,
    timeout_seconds: float,
    *,
    delivery_unknown_on_timeout: bool,
) -> None:
    """Run a DuckDB transaction operation with its connection interrupt watchdog."""
    timed_out = threading.Event()
    callback_finished = threading.Event()
    watchdog_lock = threading.Lock()
    watchdog_active = True
    callback_running = False

    def interrupt() -> None:
        nonlocal callback_running
        with watchdog_lock:
            if not watchdog_active:
                return
            callback_running = True
            timed_out.set()
        try:
            connection.interrupt()
        finally:
            with watchdog_lock:
                callback_running = False
            callback_finished.set()

    timer = threading.Timer(timeout_seconds, interrupt)
    timer.daemon = True
    timer.start()

    def stop_watchdog() -> None:
        nonlocal watchdog_active
        with watchdog_lock:
            watchdog_active = False
            timer.cancel()
            wait_for_callback = callback_running
        if wait_for_callback:
            callback_finished.wait()

    try:
        operation()
    except Exception:
        stop_watchdog()
        if timed_out.is_set():
            error = (
                _DuckDBHookDeliveryUnknown if delivery_unknown_on_timeout else _DuckDBHookTimeout
            )
            raise error() from None
        raise
    except BaseException:
        stop_watchdog()
        raise
    else:
        stop_watchdog()
        if timed_out.is_set():
            error = (
                _DuckDBHookDeliveryUnknown if delivery_unknown_on_timeout else _DuckDBHookTimeout
            )
            raise error() from None


def _duckdb_hook_rejection(phase: str) -> SqlHookExecutionError:
    return SqlHookExecutionError(
        HookStatementOutcome(
            phase=phase,
            index=1,
            status="failed",
            duration_seconds=0.0,
            error_code="hook_statement_not_allowed",
        )
    )


def _database_key(database: str) -> str:
    if database == ":memory:":
        return database
    return str(Path(database).expanduser().resolve(strict=False))


def _lock_for(database: str) -> threading.Lock:
    with _LOCKS_GUARD:
        return _LOCKS.setdefault(database, threading.Lock())


def _looks_locked(exc: Exception) -> bool:
    message = str(exc).casefold()
    return "lock" in message and (
        "conflict" in message
        or "could not set" in message
        or "being used" in message
        or "another process" in message
    )


def _json_bind(value: Any) -> Any:
    """Compatibility wrapper for the exact JSON serializer."""
    return json_bind(value)


def _table_parts(table: str) -> tuple[str, str]:
    parts = table.split(".")
    if len(parts) == 1:
        return "main", parts[0]
    return parts[-2], parts[-1]


def _require_matching_merge_constraint(
    configured_key: list[str] | None,
    resolved_key: list[str],
    table: str,
    constraints: list[tuple[Any, Any]],
) -> None:
    """Require a PRIMARY KEY or UNIQUE constraint covering the merge key."""
    normalized_key = set(resolved_key)
    usable = any(
        str(constraint_type).upper() in {"PRIMARY KEY", "UNIQUE"}
        and {str(column) for column in constraint_columns} == normalized_key
        for constraint_type, constraint_columns in constraints
    )
    if not usable:
        raise ValueError(
            f"DuckDB destination upsert_key {configured_key!r} must match a PRIMARY KEY "
            f"or UNIQUE constraint on table {table!r}."
        )


class DuckDBDestination:
    """Write rows to, and read back rows from, a local DuckDB table."""

    identifiers_case_insensitive = True
    _MIRROR_UNSUPPORTED_STRATEGIES = frozenset({"tracked", "diff"})

    def supported_match_policies(self) -> frozenset[str]:
        """DuckDB honours all match policies on its keyed merge path."""
        return frozenset({"upsert", "update_only", "create_only"})

    def supported_write_policies(self) -> frozenset[str]:
        """DuckDB can preserve non-empty values in keyed merge updates."""
        return frozenset({"overwrite", "fill_empty"})

    @classmethod
    def backfill_unsupported_reason(cls, config: DestinationConfig) -> str | None:
        """Only keyed DuckDB ``ON CONFLICT`` writes are replay-safe."""
        if not isinstance(config, DuckDBDestinationConfig):
            return "the destination config is not a DuckDB config"
        if config.mode != "merge":
            return "destination.mode must be 'merge'; 'insert' is append-only"
        if not config.upsert_key:
            return "destination.upsert_key must contain at least one column"
        return None

    def __init__(self) -> None:
        self._connection: Any | None = None
        self._database: str | None = None
        self._path_lock: threading.Lock | None = None
        self._table_columns: list[str] | None = None
        self._table_types: dict[str, Any] | None = None
        self._upsert_key: list[str] | None = None
        self._managed_table_checked = False
        self._managed_known_columns: dict[str, str] = {}
        self._managed_known_types: dict[str, str] = {}
        self._managed_allowed_columns: set[str] | None = None
        self._managed_dry_run_created = False
        self._replace_stage_table: str | None = None
        self._replace_presence_column: str | None = None
        self._replace_aborted = False
        self._mirror_keys: list[tuple[Any, ...]] | None = None
        self._mirror_load_failed = False

    @staticmethod
    def _driver() -> Any:
        try:
            import duckdb
        except ImportError as exc:  # pragma: no cover - depends on installation extras
            raise ImportError(
                "DuckDB destination support requires: pip install drt-core[duckdb]"
            ) from exc
        return duckdb

    @staticmethod
    def _locked_message(database: str, *, process_local: bool = False) -> str:
        where = "another drt operation in this process" if process_local else "another process"
        return (
            f"DuckDB destination database {database!r} is locked by {where}; "
            "serialize writers or use a separate file. Automatic write retry is disabled."
        )

    @staticmethod
    def _require_database_file(database: str) -> None:
        if not Path(database).exists():
            raise FileNotFoundError(
                f"DuckDB destination database file {database!r} does not exist; "
                "create it before using this destination."
            )

    @classmethod
    def _connect_read_only(cls, config: DuckDBDestinationConfig) -> Any:
        """Open an existing local database without acquiring the writer lock.

        DuckDB creates a file when connecting to a missing path. Read-back is
        used by validation, dry-run diff, and planning, so checking the path
        before opening it is part of the read-only contract rather than just a
        nicer error message.
        """
        database = _database_key(config.database)
        cls._require_database_file(database)
        return cls._driver().connect(database, read_only=True)

    def get_table_name(self, config: DestinationConfig) -> str:
        """Return the safely quoted target relation for query construction."""
        assert isinstance(config, DuckDBDestinationConfig)
        return double_quote_ident(config.table)

    def execute_test_query(self, config: DestinationConfig, query: str) -> int:
        """Execute a scalar validation query against a read-only connection."""
        assert isinstance(config, DuckDBDestinationConfig)
        conn = self._connect_read_only(config)
        try:
            row = conn.execute(query).fetchone()
            return int(row[0]) if row else 0
        finally:
            conn.close()

    def execute_hook(
        self,
        statements: Sequence[HookExecutionStatement],
        config: DestinationConfig,
        context: Mapping[str, Any],
        query_tags: dict[str, str] | None,
    ) -> list[HookStatementOutcome]:
        """Execute one tagged, transactional DuckDB post_load statement.

        DuckDB has no server-side statement timeout, but its Python connection
        exposes ``interrupt()``. The shared hook executor runs that callback
        from a daemon watchdog thread, then rolls back the dedicated phase
        transaction before closing the fresh connection. A timeout therefore
        remains bounded and is never reported as success.
        """
        assert isinstance(config, DuckDBDestinationConfig)
        phase = str(context["phase"])
        if len(statements) != 1:
            raise _duckdb_hook_rejection(phase)
        try:
            validate_duckdb_hook_sql_shape(statements[0].sql)
        except HookSqlValidationError:
            raise _duckdb_hook_rejection(phase) from None

        database = _database_key(config.database)
        self._require_database_file(database)
        driver = self._driver()
        commit_started = False

        def begin(connection: Any) -> None:
            _run_duckdb_hook_operation(
                lambda: connection.execute("BEGIN TRANSACTION"),
                connection,
                statements[0].timeout_seconds,
                delivery_unknown_on_timeout=False,
            )

        def commit(connection: Any) -> None:
            nonlocal commit_started
            commit_started = True
            _run_duckdb_hook_operation(
                connection.commit,
                connection,
                statements[0].timeout_seconds,
                delivery_unknown_on_timeout=True,
            )

        try:
            return execute_hook_statements(
                statements,
                context,
                query_tags,
                connect=lambda: driver.connect(database),
                begin=begin,
                execute=lambda connection, sql, _timeout: connection.execute(sql),
                close=lambda connection: connection.close(),
                commit=commit,
                rollback=lambda connection: connection.rollback(),
                cancel=lambda connection: connection.interrupt(),
                is_timeout=lambda exc: isinstance(exc, _DuckDBHookTimeout),
                is_unknown=lambda exc: isinstance(exc, _DuckDBHookDeliveryUnknown),
            )
        except SqlHookExecutionError as exc:
            if commit_started and exc.outcome.status == "failed":
                raise SqlHookExecutionError(
                    HookStatementOutcome(
                        phase=exc.outcome.phase,
                        index=exc.outcome.index,
                        status="unknown",
                        duration_seconds=exc.outcome.duration_seconds,
                        error_code="hook_delivery_unknown",
                    )
                ) from None
            raise

    def _connect_for_write(self, config: DuckDBDestinationConfig) -> Any:
        database = _database_key(config.database)
        self._require_database_file(database)
        if self._connection is not None:
            if self._database != database:
                raise DuckDBDestinationError(
                    "DuckDBDestination instances cannot switch database paths without "
                    "reset_write_state()."
                )
            return self._connection

        path_lock = _lock_for(database)
        if not path_lock.acquire(blocking=False):
            raise DuckDBFileLockedError(self._locked_message(database, process_local=True))

        try:
            connection = self._driver().connect(database)
        except Exception as exc:
            path_lock.release()
            if _looks_locked(exc):
                raise DuckDBFileLockedError(self._locked_message(database)) from None
            raise

        self._connection = connection
        self._database = database
        self._path_lock = path_lock
        return connection

    @staticmethod
    def _execute(cur: Any, query: str, sync_options: SyncOptions, params: Any = None) -> Any:
        tagged = tag_query(query, sync_options)
        if params is None:
            return cur.execute(tagged)
        return cur.execute(tagged, params)

    @staticmethod
    def _executemany(
        cur: Any, query: str, params: list[list[Any]], sync_options: SyncOptions
    ) -> Any:
        return cur.executemany(tag_query(query, sync_options), params)

    def _introspect_column_types(
        self,
        cur: Any,
        config: DuckDBDestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Cache target column types when the table is available.

        Insert mode historically let DuckDB validate the target only when the
        write ran. It still keeps that behavior for a missing table, while
        reading the catalog for existing tables so values can be bound using
        their actual destination types.
        """
        if self._table_types is not None:
            return
        resolved = self._resolve_catalog_table(cur, config, sync_options)
        if resolved is None:
            return
        actual_schema, actual_table = resolved
        info = self._catalog_column_info(cur, actual_schema, actual_table, sync_options)
        catalog_types = {str(name): str(column_type).upper() for name, column_type in info}
        self._execute(
            cur,
            f"SELECT * FROM {self._quoted_relation(actual_schema, actual_table)} LIMIT 0",
            sync_options,
        )
        description = cur.description or []
        self._table_types = {
            str(item[0]): item[1] for item in description if len(item) > 1
        } or catalog_types

    def _bind_value(self, column: str, value: Any) -> Any:
        """Validate scalar fidelity and serialize only DuckDB JSON."""
        column_type = None
        if self._table_types is not None:
            column_type = self._table_types.get(column)
            if column_type is None:
                matches = [
                    type_name
                    for name, type_name in self._table_types.items()
                    if name.lower() == column.lower()
                ]
                if len(matches) == 1:
                    column_type = matches[0]
        if column_type is not None:
            type_text = str(column_type).upper()
            reason = value_fits(column_type, value)
            if reason is not None:
                raise ValueError(
                    f"DuckDB destination column {column!r} has type {type_text}; {reason}; "
                    "cast the value in the model SQL"
                )
        else:
            type_text = ""
        if type_text.split("(", 1)[0].strip() == "JSON":
            return _json_bind(value)
        is_decimal = column_type is not None and decimal_parts(column_type) is not None
        if type(value) is not Decimal or not is_decimal:
            return value
        return decimal_quantize(value, column_type)

    @staticmethod
    def _managed_normalize_identifier(identifier: str) -> str:
        """DuckDB resolves ordinary quoted identifiers case-insensitively."""
        return identifier.casefold()

    @classmethod
    def _managed_source_columns(cls, records: list[dict[str, Any]]) -> list[str]:
        columns: list[str] = []
        collisions: dict[str, list[str]] = {}
        names: dict[str, str] = {}
        for record in records:
            for column in record:
                normalized = cls._managed_normalize_identifier(column)
                previous = names.get(normalized)
                if previous is None:
                    names[normalized] = column
                    columns.append(column)
                elif previous != column:
                    collisions.setdefault(normalized, [previous]).append(column)
        if collisions:
            values = sorted({name for group in collisions.values() for name in group})
            raise ValueError(
                f"Source column names {values!r} collide under DuckDB's case-insensitive "
                "identifier rules. Rename them before loading."
            )
        return columns

    @classmethod
    def _managed_key_columns(cls, keys: list[str], columns: list[str]) -> list[str]:
        resolved: list[str] = []
        for key in keys:
            matches = [
                column
                for column in columns
                if cls._managed_normalize_identifier(column)
                == cls._managed_normalize_identifier(key)
            ]
            if not matches:
                raise ValueError(
                    f"DuckDB destination upsert_key column {key!r} is absent from the source "
                    "batch; refusing managed-table DDL before any write."
                )
            if len(matches) > 1:
                raise ValueError(
                    f"DuckDB destination upsert_key column {key!r} is ambiguous in the source "
                    f"batch: {matches!r}."
                )
            resolved.append(matches[0])
        if len({cls._managed_normalize_identifier(column) for column in resolved}) != len(resolved):
            raise ValueError(f"DuckDB destination upsert_key {keys!r} contains duplicate columns.")
        return resolved

    @staticmethod
    def _managed_column_values(records: list[dict[str, Any]], column: str) -> list[Any]:
        normalized = column.casefold()
        return [
            next((value for name, value in record.items() if name.casefold() == normalized), None)
            for record in records
        ]

    @classmethod
    def _managed_type_map(
        cls,
        records: list[dict[str, Any]],
        columns: list[str],
        source_types: dict[str, str] | None = None,
    ) -> dict[str, str]:
        inferred: dict[str, str] = {}
        for column in columns:
            values = cls._managed_column_values(records, column)
            source_type: str | None = None
            if source_types:
                source_type = source_types.get(column)
                if source_type is None:
                    matches = [
                        data_type
                        for name, data_type in source_types.items()
                        if name.casefold() == column.casefold()
                    ]
                    if len(matches) == 1:
                        source_type = matches[0]
            # sync.columns types are validated by the config and always map. A name
            # drt does not know can only be another database's metadata, which must
            # not block a load that inference can handle.
            mapped_type = managed_duckdb_type(source_type) if source_type is not None else None
            if mapped_type == "DOUBLE" and any(isinstance(value, Decimal) for value in values):
                # A portable ``number`` may arrive as Decimal, which DOUBLE would round.
                mapped_type = None
            data_type = mapped_type or infer_managed_duckdb_type(values, column)
            reason = next(
                (
                    value_reason
                    for value in values
                    if (value_reason := value_fits(data_type, value))
                ),
                None,
            )
            if reason is not None:
                raise ValueError(
                    f"DuckDB managed column {column!r} inferred unsupported type {data_type}; "
                    f"{reason}. Cast the model output to a supported type."
                )
            inferred[column] = data_type
        return inferred

    @classmethod
    def _managed_create_sql(
        cls,
        config: DuckDBDestinationConfig,
        columns: list[str],
        types: dict[str, str],
        keys: list[str],
    ) -> str:
        key_names = {cls._managed_normalize_identifier(column) for column in keys}
        definitions = [
            f"{double_quote_ident_part(column)} {types[column]}"
            f"{' NOT NULL' if cls._managed_normalize_identifier(column) in key_names else ''}"
            for column in columns
        ]
        if keys:
            definitions.append(
                "PRIMARY KEY ("
                + ", ".join(double_quote_ident_part(column) for column in keys)
                + ")"
            )
        return (
            f"CREATE TABLE IF NOT EXISTS {double_quote_ident(config.table)} "
            f"({', '.join(definitions)})"
        )

    @staticmethod
    def _managed_add_column_sql(
        config: DuckDBDestinationConfig, column: str, data_type: str
    ) -> str:
        return (
            f"ALTER TABLE {double_quote_ident(config.table)} ADD COLUMN "
            f"{double_quote_ident_part(column)} {data_type}"
        )

    def _managed_table_info(
        self, cur: Any, config: DuckDBDestinationConfig, sync_options: SyncOptions
    ) -> list[tuple[str, str]]:
        resolved = self._resolve_catalog_table(cur, config, sync_options)
        if resolved is None:
            return []
        return self._catalog_column_info(cur, *resolved, sync_options)

    @staticmethod
    def _quoted_relation(schema: str, table: str) -> str:
        return f"{double_quote_ident_part(schema)}.{double_quote_ident_part(table)}"

    def _resolve_catalog_table(
        self,
        cur: Any,
        config: DuckDBDestinationConfig,
        sync_options: SyncOptions,
    ) -> tuple[str, str] | None:
        """Resolve a target once, using catalog schema/table values separately.

        Passing the complete ``schema.table`` string to ``pragma_table_info``
        is ambiguous for qualified names and fails for names containing quotes.
        The catalog lookup keeps those concerns separate and returns DuckDB's
        actual spellings for all later introspection and SQL generation.
        """
        schema, table = _table_parts(config.table)
        self._execute(
            cur,
            """SELECT schema_name, table_name
            FROM duckdb_tables()
            WHERE database_name = current_database()
              AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)""",
            sync_options,
            [schema, table],
        )
        matches = cur.fetchall()
        if not matches:
            return None
        if len(matches) != 1:
            raise ValueError(
                f"DuckDB destination table {config.table!r} could not be resolved in the "
                "DuckDB catalog."
            )
        match = matches[0]
        return str(match[0]), str(match[1])

    def _catalog_column_info(
        self,
        cur: Any,
        schema: str,
        table: str,
        sync_options: SyncOptions,
    ) -> list[tuple[str, str]]:
        self._execute(
            cur,
            """SELECT column_name, data_type
            FROM duckdb_columns()
            WHERE database_name = current_database()
              AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)
            ORDER BY column_index""",
            sync_options,
            [schema, table],
        )
        return [(str(name), str(data_type).upper()) for name, data_type in cur.fetchall()]

    def _catalog_required_columns(
        self,
        cur: Any,
        schema: str,
        table: str,
        sync_options: SyncOptions,
    ) -> list[tuple[str, bool, Any]]:
        """Return target columns that require an input value."""
        self._execute(
            cur,
            """SELECT column_name, is_nullable, column_default
            FROM duckdb_columns()
            WHERE database_name = current_database()
              AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)
            ORDER BY column_index""",
            sync_options,
            [schema, table],
        )
        return [
            (str(name), bool(is_nullable), default) for name, is_nullable, default in cur.fetchall()
        ]

    def _managed_filter_columns(self, records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if self._managed_allowed_columns is None:
            return records
        return [
            {
                name: value
                for name, value in record.items()
                if self._managed_normalize_identifier(name) in self._managed_allowed_columns
            }
            for record in records
        ]

    @classmethod
    def _managed_validate_known_values(
        cls,
        records: list[dict[str, Any]],
        info: list[tuple[str, str]],
    ) -> None:
        """Reject lossy values before DuckDB gets a chance to coerce them."""
        for column, data_type in info:
            if not data_type:
                continue
            for value in cls._managed_column_values(records, column):
                reason = value_fits(data_type, value)
                if reason is not None:
                    raise ValueError(
                        f"DuckDB destination column {column!r} has type {data_type}; {reason}; "
                        "cast the value in the model SQL"
                    )

    @classmethod
    def _managed_known_value_errors(
        cls,
        records: list[dict[str, Any]],
        info: list[tuple[str, str]],
    ) -> dict[int, ValueError]:
        """Return known-type preview errors by row, matching the load path."""
        errors: dict[int, ValueError] = {}
        for index, record in enumerate(records):
            for column, data_type in info:
                if not data_type:
                    continue
                value = next(
                    (item for name, item in record.items() if name.casefold() == column.casefold()),
                    None,
                )
                reason = value_fits(data_type, value)
                if reason is not None:
                    errors[index] = ValueError(
                        f"DuckDB destination column {column!r} has type {data_type}; {reason}; "
                        "cast the value in the model SQL"
                    )
                    break
        return errors

    @classmethod
    def _managed_preview_values(
        cls,
        records: list[dict[str, Any]],
        info: list[tuple[str, str]],
        on_error: str,
    ) -> list[dict[str, Any]]:
        errors = cls._managed_known_value_errors(records, info)
        if not errors:
            return records
        if on_error == "fail":
            raise errors[min(errors)]
        return [record for index, record in enumerate(records) if index not in errors]

    @classmethod
    def _managed_validate_required_columns(
        cls,
        records: list[dict[str, Any]],
        required_columns: list[str],
        table: str,
    ) -> None:
        """Require every non-defaulted NOT NULL target column in every row."""
        missing = sorted(
            {
                column
                for record in records
                for column in required_columns
                if cls._managed_normalize_identifier(column)
                not in {cls._managed_normalize_identifier(key) for key in record}
            }
        )
        if missing:
            raise ValueError(
                f"Destination table {table!r} has required column(s) {missing} missing from "
                "one or more source records. Make them nullable, add a default, or include "
                "them in every record; drt will not drop or weaken columns."
            )

    def prepare_table(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
        *,
        dry_run: bool,
    ) -> TablePreparation:
        """Preview or atomically apply managed DuckDB CREATE/ALTER DDL.

        DDL is committed in one transaction before the existing per-batch load
        transaction starts. Therefore a DDL failure rolls back all schema work;
        a later load failure leaves the fully committed schema in place but the
        run is failed and cannot be reported as a successful delivery.
        """
        assert isinstance(config, DuckDBDestinationConfig)
        effective_mode = "merge" if sync_options.mode == "mirror" else config.mode
        configured = set(getattr(config, "model_fields_set", set()))
        if not records or not ("manage_table" in configured or "on_schema_change" in configured):
            return TablePreparation(records)

        columns = self._managed_source_columns(records)
        if self._managed_table_checked:
            if not any(
                self._managed_normalize_identifier(column) not in self._managed_known_columns
                for column in columns
            ):
                self._validate_write_policy_overrides(
                    sync_options, columns=list(self._managed_known_columns.values())
                )
                if dry_run:
                    simulated_info = [
                        (column, self._managed_known_types.get(normalized, ""))
                        for normalized, column in self._managed_known_columns.items()
                    ]
                    records = self._managed_preview_values(
                        records, simulated_info, sync_options.on_error
                    )
                return TablePreparation(self._managed_filter_columns(records))

        database = _database_key(config.database)
        database_exists = Path(database).exists()
        info: list[tuple[str, str]]
        if dry_run and self._managed_dry_run_created:
            # Keep the known types, so a later batch's values are checked here too.
            info = [
                (column, self._managed_known_types.get(normalized, ""))
                for normalized, column in self._managed_known_columns.items()
            ]
        elif dry_run and not database_exists:
            # A dry-run may omit DDL execution, not the destination's file
            # precondition. Opening a missing path normally creates it.
            self._require_database_file(database)
        else:
            connection = (
                self._connect_read_only(config) if dry_run else self._connect_for_write(config)
            )
            cur = connection.cursor()
            try:
                info = self._managed_table_info(cur, config, sync_options)
                if info and effective_mode == "merge" and sync_options.mode != "replace":
                    # Constraint and required-column validation must happen
                    # before any ALTER is prepared or applied. The same
                    # validator runs again from load() when no managed prep is
                    # involved, so merge writes retain one source of truth.
                    self._validate_merge_target(cur, config, sync_options, records=records)
                elif info:
                    resolved = self._resolve_catalog_table(cur, config, sync_options)
                    if resolved is not None:
                        required = self._catalog_required_columns(cur, *resolved, sync_options)
                        self._managed_validate_required_columns(
                            records,
                            [
                                column
                                for column, is_nullable, default in required
                                if not is_nullable and default is None
                            ],
                            config.table,
                        )
            finally:
                cur.close()
                if dry_run:
                    connection.close()

        ddl: list[str] = []
        warnings: list[str] = []
        normalized_columns = {
            self._managed_normalize_identifier(column): column for column in columns
        }
        active_keys = (
            self._managed_key_columns(list(config.upsert_key or []), columns)
            if effective_mode == "merge"
            else []
        )

        if not info:
            sync_options._managed_table_missing = True
            self._validate_write_policy_overrides(sync_options, columns=columns)
            if not config.manage_table:
                message = (
                    f"Destination table {config.table!r} does not exist. Create it first, "
                    "or set destination.manage_table: true to let drt create it."
                )
                if sync_options._planning:
                    sync_options._managed_table_unavailable_reason = message
                    return TablePreparation(records)
                raise ValueError(message)
            inferred = self._managed_type_map(records, columns, sync_options._source_column_types)
            statement = self._managed_create_sql(config, columns, inferred, active_keys)
            ddl.append(statement)
            self._managed_known_columns = normalized_columns
            self._managed_known_types = {
                self._managed_normalize_identifier(column): data_type
                for column, data_type in inferred.items()
            }
            self._managed_dry_run_created = dry_run
            self._managed_table_checked = True
            if not dry_run:
                self._managed_apply_ddl([statement], config, sync_options)
            return TablePreparation(records, ddl=ddl, warnings=warnings)

        catalog = {self._managed_normalize_identifier(name): name for name, _ in info}
        self._managed_known_columns = dict(catalog)
        if any(data_type for _column, data_type in info):
            self._managed_known_types = {
                self._managed_normalize_identifier(column): data_type for column, data_type in info
            }
        if dry_run:
            records = self._managed_preview_values(records, info, sync_options.on_error)
        unseen = [
            column
            for column in columns
            if self._managed_normalize_identifier(column) not in catalog
        ]
        override_columns = list(catalog.values())
        if unseen and config.on_schema_change == "append_new_columns":
            override_columns.extend(unseen)
        self._validate_write_policy_overrides(sync_options, columns=override_columns)
        sync_options._managed_new_columns.update(unseen)
        if unseen and config.on_schema_change == "fail":
            raise ValueError(
                f"Source has new column(s) {sorted(unseen)!r} not present in destination "
                f"table {config.table!r}. Set destination.on_schema_change to ignore or "
                "append_new_columns, or migrate the table manually. drt never drops, renames, "
                "or retypes columns."
            )
        if unseen and config.on_schema_change == "ignore":
            self._managed_allowed_columns = set(catalog)
            warnings.append(
                f"Ignoring new source column(s) {sorted(unseen)!r} for destination table "
                f"{config.table!r}; only columns already shared with the table will be loaded."
            )
        elif unseen:
            # Choose types from the rows that can load, in a preview and a real run
            # alike. The load itself still reports each row it rejects.
            loadable = self._managed_preview_values(records, info, "skip") or records
            inferred = self._managed_type_map(loadable, unseen, sync_options._source_column_types)
            ddl = [
                self._managed_add_column_sql(config, column, inferred[column]) for column in unseen
            ]
            if not dry_run:
                self._managed_apply_ddl(ddl, config, sync_options)
            catalog.update(
                {self._managed_normalize_identifier(column): column for column in unseen}
            )
            if dry_run:
                # The catalog is immutable during a plan/dry-run. Carry the
                # simulated schema forward so a later batch sees this ALTER as
                # already applied and the preview matches the real run.
                self._managed_dry_run_created = True
            self._managed_known_types.update(
                {self._managed_normalize_identifier(column): inferred[column] for column in unseen}
            )
            self._managed_known_columns = catalog
        self._managed_table_checked = True
        return TablePreparation(self._managed_filter_columns(records), ddl=ddl, warnings=warnings)

    def _managed_apply_ddl(
        self, statements: list[str], config: DuckDBDestinationConfig, sync_options: SyncOptions
    ) -> None:
        if not statements:
            return
        connection = self._connect_for_write(config)
        cur = connection.cursor()
        try:
            self._execute(cur, "BEGIN", sync_options)
            for statement in statements:
                self._execute(cur, statement, sync_options)
            try:
                self._execute(cur, "COMMIT", sync_options)
            except Exception as commit_exc:
                # The catalog change may have committed even though the
                # client did not receive the COMMIT result. Preserve the
                # attempted DDL for history and use the same delivery-unknown
                # path as row loads.
                sync_options._executed_ddl.extend(statements)
                self._raise_delivery_unknown(config, sync_options, commit_exc)
        except DuckDBDestinationError:
            raise
        except Exception:
            try:
                self._execute(cur, "ROLLBACK", sync_options)
            except Exception:
                pass
            raise
        finally:
            cur.close()
        # A later batch in the same sync may have added columns. Never let the
        # first batch's catalog cache make that batch fall back to DuckDB's
        # implicit casts or omit the newly created columns.
        self._table_columns = None
        self._table_types = None
        self._upsert_key = None
        sync_options._executed_ddl.extend(statements)

    def _validate_merge_target(
        self,
        cur: Any,
        config: DuckDBDestinationConfig,
        sync_options: SyncOptions,
        *,
        records: list[dict[str, Any]] | None = None,
    ) -> None:
        if self._table_columns is not None:
            return

        resolved = self._resolve_catalog_table(cur, config, sync_options)
        if resolved is None:
            raise ValueError(
                f"DuckDB destination table {config.table!r} does not exist; managed tables "
                "require destination.manage_table: true, so create the table first or enable "
                "managed tables."
            )
        actual_schema, actual_table = resolved
        info = self._catalog_column_info(cur, actual_schema, actual_table, sync_options)
        columns = [str(name) for name, _type in info]
        types = {str(name): str(column_type).upper() for name, column_type in info}

        key_columns: list[str] = []
        for key in config.upsert_key or []:
            actual = self._resolve_catalog_column(key, columns, context="upsert_key")
            if types[actual] == "JSON":
                raise ValueError(
                    f"DuckDB destination upsert_key column {actual!r} has JSON type; "
                    "JSON-typed columns cannot be used as upsert_key or read-back keys."
                )
            key_columns.append(actual)
        if len(set(key_columns)) != len(key_columns):
            raise ValueError(
                f"DuckDB destination upsert_key {config.upsert_key!r} contains duplicate columns."
            )

        self._execute(
            cur,
            f"SELECT * FROM {self._quoted_relation(actual_schema, actual_table)} LIMIT 0",
            sync_options,
        )
        description = cur.description or []
        relation_types = {str(item[0]): item[1] for item in description if len(item) > 1}

        self._execute(
            cur,
            "SELECT constraint_type, constraint_column_names "
            "FROM duckdb_constraints() "
            "WHERE database_name = current_database() "
            "AND schema_name = ? AND table_name = ?",
            sync_options,
            [actual_schema, actual_table],
        )
        constraints = cur.fetchall()
        _require_matching_merge_constraint(
            config.upsert_key, key_columns, config.table, constraints
        )
        if records is not None:
            required = self._catalog_required_columns(
                cur, actual_schema, actual_table, sync_options
            )
            required_columns = [
                column
                for column, is_nullable, default in required
                if not is_nullable and default is None
            ]
            self._managed_validate_required_columns(records, required_columns, config.table)
        self._table_columns = columns
        self._table_types = relation_types or types
        self._upsert_key = key_columns

    def validate_backfill_target(self, config: DestinationConfig) -> None:
        """Prove the pre-existing DuckDB target satisfies ADR 0021's key contract."""
        assert isinstance(config, DuckDBDestinationConfig)
        reason = self.backfill_unsupported_reason(config)
        if reason is not None:
            raise ValueError(f"DuckDB windowed backfill is unsupported: {reason}.")

        connection = self._connect_read_only(config)
        sync_options = SyncOptions(mode="full")
        cur = connection.cursor()
        try:
            resolved = self._resolve_catalog_table(cur, config, sync_options)
            if resolved is None:
                raise ValueError(
                    f"DuckDB destination table {config.table!r} must already exist for "
                    "windowed backfill; managed-table creation is not supported for this "
                    "contract."
                )
            actual_schema, actual_table = resolved
            info = self._catalog_column_info(cur, actual_schema, actual_table, sync_options)
            columns = [str(name) for name, _type in info]
            types = {str(name): str(column_type).upper() for name, column_type in info}
            key_columns = [
                self._resolve_catalog_column(key, columns, context="upsert_key")
                for key in config.upsert_key or []
            ]
            if len(set(key_columns)) != len(key_columns):
                raise ValueError(
                    f"DuckDB destination upsert_key {config.upsert_key!r} contains duplicate "
                    "columns."
                )

            unsupported_types = sorted(
                {
                    f"{column} ({types[column]})"
                    for column in key_columns
                    if types[column]
                    not in _DUCKDB_BACKFILL_INTEGER_TYPES | _DUCKDB_BACKFILL_STRING_TYPES
                }
            )
            if unsupported_types:
                raise ValueError(
                    f"DuckDB destination table {config.table!r} cannot safely run a "
                    "windowed backfill: destination.upsert_key columns "
                    f"{unsupported_types!r} are not integer or VARCHAR columns."
                )

            varchar_keys = [column for column in key_columns if types[column] == "VARCHAR"]
            if varchar_keys:
                from drt.destinations.query import _duckdb_varchar_key_has_binary_collation

                if not _duckdb_varchar_key_has_binary_collation(
                    connection, actual_schema, actual_table
                ):
                    raise ValueError(
                        f"DuckDB destination table {config.table!r} cannot safely run a "
                        "windowed backfill: destination.upsert_key VARCHAR columns "
                        f"{varchar_keys!r} must use the binary collation and the connection "
                        "default_collation must be empty."
                    )

            nullable_keys = [
                column
                for column, nullable, _default in self._catalog_required_columns(
                    cur, actual_schema, actual_table, sync_options
                )
                if column in key_columns and nullable
            ]
            if nullable_keys:
                raise ValueError(
                    f"DuckDB destination table {config.table!r} cannot safely run a "
                    "windowed backfill: destination.upsert_key columns "
                    f"{nullable_keys!r} must be NOT NULL."
                )

            self._execute(
                cur,
                "SELECT constraint_type, constraint_column_names "
                "FROM duckdb_constraints() "
                "WHERE database_name = current_database() "
                "AND schema_name = ? AND table_name = ?",
                sync_options,
                [actual_schema, actual_table],
            )
            _require_matching_merge_constraint(
                config.upsert_key, key_columns, config.table, cur.fetchall()
            )
        finally:
            cur.close()
            connection.close()

    @staticmethod
    def _resolve_catalog_column(name: str, columns: list[str], *, context: str) -> str:
        """Resolve a configured or input name using DuckDB's identifier rules."""
        if name in columns:
            return name

        matches = [column for column in columns if column.lower() == name.lower()]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            raise ValueError(
                f"DuckDB destination {context} column {name!r} is ambiguous; it matches "
                f"catalog columns {matches!r}. Use the exact column name."
            )
        raise ValueError(
            f"DuckDB destination {context} column {name!r} is not present in the target table."
        )

    def _canonical_record(self, record: dict[str, Any]) -> dict[str, Any]:
        if self._table_columns is None:
            return record
        canonical: dict[str, Any] = {}
        source_columns: dict[str, str] = {}
        for column, value in record.items():
            try:
                actual = self._resolve_catalog_column(column, self._table_columns, context="row")
            except ValueError as error:
                raise _ContentFreeRowError(str(error), [column]) from error
            if actual in canonical:
                duplicate_columns = [source_columns[actual], column]
                raise _ContentFreeRowError(
                    f"DuckDB destination row columns {duplicate_columns!r} resolve to the "
                    f"same catalog column {actual!r}.",
                    duplicate_columns,
                )
            source_columns[actual] = column
            canonical[actual] = value
        return canonical

    def _merge_key_error(
        self, record: dict[str, Any], *, windowed_backfill: bool = False
    ) -> ValueError | None:
        assert self._upsert_key is not None
        for column in self._upsert_key:
            if column not in record or record[column] is None:
                return ValueError(f"DuckDB upsert key column {column!r} is NULL or missing.")
            if self._is_nan(record[column]):
                return _ContentFreeRowError(
                    f"DuckDB upsert key column {column!r} cannot be NaN.", [column]
                )
            if windowed_backfill and self._table_types is not None:
                column_type = self._table_types.get(column)
                type_text = str(column_type).upper().split("(", 1)[0].strip()
                value_type = type(record[column])
                compatible = (
                    value_type is int and type_text in _DUCKDB_BACKFILL_INTEGER_TYPES
                ) or (value_type is str and type_text in _DUCKDB_BACKFILL_STRING_TYPES)
                if not compatible:
                    return _ContentFreeRowError(
                        f"DuckDB windowed backfill upsert key column {column!r} has "
                        f"value type {value_type.__name__!r}, which does not match target "
                        f"type {type_text!r}; cast the key in model SQL.",
                        [column],
                    )
        return None

    @staticmethod
    def _is_nan(value: Any) -> bool:
        try:
            return bool(math.isnan(value))
        except (TypeError, ValueError):
            return False

    def _merge_key_type_error(
        self, column: str, expected_type: type[Any], actual_type: type[Any]
    ) -> _ContentFreeRowError:
        return _ContentFreeRowError(
            f"DuckDB upsert key column {column!r} has inconsistent Python types across "
            f"rows: {expected_type.__name__} and {actual_type.__name__}.",
            [column],
        )

    def _normalized_merge_key(self, record: dict[str, Any]) -> tuple[Any, ...]:
        assert self._upsert_key is not None
        return tuple(self._bind_value(column, record[column]) for column in self._upsert_key)

    def _duplicate_merge_key_error(self) -> ValueError:
        assert self._upsert_key is not None
        return _ContentFreeRowError(
            f"DuckDB destination load contains duplicate merge key columns {self._upsert_key!r}.",
            self._upsert_key,
        )

    def _write_sql(
        self,
        table: str,
        columns: list[str],
        mode: str,
        sync_options: SyncOptions | None = None,
    ) -> str:
        table_sql = double_quote_ident(table)
        columns_sql = ", ".join(double_quote_ident_part(column) for column in columns)
        values_sql = ", ".join("?" for _ in columns)
        query = f"INSERT INTO {table_sql} ({columns_sql}) VALUES ({values_sql})"
        if mode != "merge":
            return query

        assert self._upsert_key is not None
        key_sql = ", ".join(double_quote_ident_part(column) for column in self._upsert_key)
        update_columns = [column for column in columns if column not in self._upsert_key]
        if not update_columns:
            return f"{query} ON CONFLICT ({key_sql}) DO NOTHING"
        fill_columns = (
            sync_options.fill_empty_columns(update_columns, case_insensitive=True)
            if sync_options is not None
            else set()
        )
        target = double_quote_ident_part(table.split(".")[-1])
        updates_sql = ", ".join(
            (
                f"{double_quote_ident_part(column)} = CASE WHEN "
                f"{self._fill_empty_condition_for_relation(column, target)} "
                f"THEN EXCLUDED.{double_quote_ident_part(column)} "
                f"ELSE {target}.{double_quote_ident_part(column)} END"
            )
            if column in fill_columns
            else f"{double_quote_ident_part(column)} = EXCLUDED.{double_quote_ident_part(column)}"
            for column in update_columns
        )
        return f"{query} ON CONFLICT ({key_sql}) DO UPDATE SET {updates_sql}"

    def _fill_empty_condition(self, column: str, expression: str) -> str:
        """Return the target predicate for DuckDB's fill-empty contract."""
        column_type = next(
            (
                str(data_type).upper()
                for name, data_type in (self._table_types or {}).items()
                if name.casefold() == column.casefold()
            ),
            "",
        )
        base_type = column_type.split("(", 1)[0].strip()
        if base_type in {"VARCHAR", "CHAR", "BPCHAR", "TEXT", "STRING", "ENUM"}:
            return f"{expression} IS NULL OR trim(CAST({expression} AS VARCHAR)) = ''"
        return f"{expression} IS NULL"

    def _fill_empty_condition_for_relation(self, column: str, relation: str) -> str:
        return self._fill_empty_condition(column, f"{relation}.{double_quote_ident_part(column)}")

    def _match_policy_sql(
        self,
        table: str,
        columns: list[str],
        policy: str,
        sync_options: SyncOptions,
    ) -> tuple[str, list[str]]:
        """Build a narrowed merge statement and its parameter-column order.

        DuckDB's DB-API does not expose a useful rowcount for UPDATE or
        ``ON CONFLICT DO NOTHING``.  ``RETURNING`` gives the load path an exact
        per-row outcome, which is necessary for ``skipped_no_match`` and keeps
        the write result aligned with dry-run diff/plan.
        """
        assert self._upsert_key is not None
        quoted_table = double_quote_ident(table)
        key_sql = ", ".join(double_quote_ident_part(column) for column in self._upsert_key)
        if policy == "create_only":
            columns_sql = ", ".join(double_quote_ident_part(column) for column in columns)
            values_sql = ", ".join("?" for _ in columns)
            return (
                f"INSERT INTO {quoted_table} ({columns_sql}) VALUES ({values_sql}) "
                f"ON CONFLICT ({key_sql}) DO NOTHING RETURNING 1",
                columns,
            )
        if policy != "update_only":
            raise ValueError(f"Unsupported DuckDB match_policy: {policy}")

        update_columns = [column for column in columns if column not in self._upsert_key]
        if not update_columns:
            raise ValueError(
                "sync.match_policy: update_only needs at least one non-key "
                "column to update, but every column is in upsert_key."
            )
        fill_columns = sync_options.fill_empty_columns(update_columns, case_insensitive=True)
        assignments: list[str] = []
        for column in update_columns:
            quoted = double_quote_ident_part(column)
            if column in fill_columns:
                assignments.append(
                    f"{quoted} = CASE WHEN {self._fill_empty_condition(column, quoted)} "
                    f"THEN ? ELSE {quoted} END"
                )
            else:
                assignments.append(f"{quoted} = ?")
        predicate = " AND ".join(
            f"{double_quote_ident_part(column)} = ?" for column in self._upsert_key
        )
        return (
            f"UPDATE {quoted_table} SET {', '.join(assignments)} WHERE {predicate} RETURNING 1",
            [*update_columns, *self._upsert_key],
        )

    def _validate_write_policy_overrides(
        self, sync_options: SyncOptions, *, columns: list[str] | None = None
    ) -> None:
        """Reject an override typo against the real target column list."""
        if not sync_options.write_policy_overrides:
            return
        known_columns = self._table_columns if columns is None else columns
        if known_columns is None:
            return
        known = {column.casefold() for column in known_columns}
        unknown = sorted(
            column
            for column in sync_options.write_policy_overrides
            if column.casefold() not in known
        )
        if unknown:
            raise ValueError(
                f"sync.write_policy_overrides names column(s) {unknown} that are not columns "
                "of the destination table; check the spelling."
            )

    def _write_match_policy_batch(
        self,
        cur: Any,
        runs: list[tuple[str, list[list[Any]], int]],
        records: list[dict[str, Any]],
        record_indexes: list[int],
        sync_options: SyncOptions,
        result: SyncResult,
        config: DuckDBDestinationConfig,
    ) -> None:
        """Execute narrowed merge statements with exact per-row outcomes."""
        no_match: set[int] = set()
        success_positions: list[int] = []
        position = 0

        if sync_options.on_error == "fail":
            failed_position: int | None = None
            commit_failed = False
            self._execute(cur, "BEGIN", sync_options)
            try:
                for query, values, _offset in runs:
                    for row_values in values:
                        failed_position = position
                        returned = self._execute(cur, query, sync_options, row_values).fetchone()
                        if returned is None:
                            no_match.add(position)
                        else:
                            success_positions.append(position)
                        position += 1
                try:
                    self._execute(cur, "COMMIT", sync_options)
                except Exception:
                    commit_failed = True
                    raise
            except Exception as error:
                try:
                    self._execute(cur, "ROLLBACK", sync_options)
                except Exception as rollback_exc:
                    self._raise_delivery_unknown(config, sync_options, rollback_exc)
                if commit_failed:
                    self._raise_delivery_unknown(config, sync_options, error)
                if failed_position is None or failed_position >= len(records):
                    self._raise_delivery_unknown(config, sync_options, error)
                for prior in range(failed_position):
                    if prior not in no_match:
                        self._record_error(
                            result,
                            record_indexes[prior],
                            records[prior],
                            RuntimeError(
                                "batch aborted: transaction rolled back after an earlier failure"
                            ),
                        )
                result.skipped += len(no_match)
                result.skipped_no_match += len(no_match)
                self._record_error(
                    result, record_indexes[failed_position], records[failed_position], error
                )
                result.unattempted.extend(record_indexes[failed_position + 1 :])
                result.skipped += len(records) - failed_position - 1
                return
            result.success = len(success_positions)
            result.skipped += len(no_match)
            result.skipped_no_match += len(no_match)
            return

        for query, values, offset in runs:
            for local_index, row_values in enumerate(values):
                record_index = record_indexes[offset + local_index]
                self._execute(cur, "BEGIN", sync_options)
                try:
                    returned = self._execute(cur, query, sync_options, row_values).fetchone()
                except Exception as error:
                    try:
                        self._execute(cur, "ROLLBACK", sync_options)
                    except Exception as rollback_exc:
                        self._raise_delivery_unknown(config, sync_options, rollback_exc)
                    self._record_error(result, record_index, records[offset + local_index], error)
                    continue
                try:
                    self._execute(cur, "COMMIT", sync_options)
                except Exception as commit_exc:
                    self._raise_delivery_unknown(config, sync_options, commit_exc)
                if returned is None:
                    result.skipped += 1
                    result.skipped_no_match += 1
                else:
                    result.success += 1

    def _require_replaceable_constraints(
        self,
        cur: Any,
        resolved: tuple[str, str],
        config: DuckDBDestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Refuse targets where DuckDB cannot reuse a key inside one transaction.

        Replacement deletes every row and inserts the new ones atomically, and most
        keys come back. DuckDB before 1.3 rejects that for PRIMARY KEY and UNIQUE
        constraints, and current releases still reject it for tables with a separate
        unique index (measured on 0.10 to 1.5). The transaction would roll back, but
        only after the whole source had been read, so say so up front.
        """
        self._execute(
            cur,
            """SELECT index_name FROM duckdb_indexes()
            WHERE database_name = current_database()
              AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)
              AND is_unique ORDER BY index_name LIMIT 1""",
            sync_options,
            list(resolved),
        )
        unique_index = cur.fetchone()
        if unique_index is not None:
            raise ValueError(
                f"DuckDB replacement is not possible for {config.table!r}: unique index "
                f"{unique_index[0]!r} makes DuckDB reject rows that keep their key. Declare a "
                "PRIMARY KEY or UNIQUE constraint on the table instead of the index."
            )
        version = tuple(int(part) for part in self._driver().__version__.split(".")[:2])
        if version >= (1, 3):
            return
        self._execute(
            cur,
            """SELECT COUNT(*) FROM duckdb_constraints()
            WHERE database_name = current_database()
              AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)
              AND constraint_type IN ('PRIMARY KEY', 'UNIQUE')""",
            sync_options,
            list(resolved),
        )
        if int(cur.fetchone()[0]):
            raise ValueError(
                f"DuckDB replacement of {config.table!r}, which has a PRIMARY KEY or UNIQUE "
                "constraint, needs duckdb 1.3 or later; upgrade the duckdb package."
            )

    def _ensure_replace_stage(
        self, cur: Any, config: DuckDBDestinationConfig, sync_options: SyncOptions
    ) -> None:
        """Create an isolated, session-local replacement table once per run.

        DuckDB TEMP tables disappear when this connection closes. That is a
        useful crash guarantee here: an abandoned run cannot leave a persistent
        staging relation that a later run could mistake for its own, and the
        reserved-looking name can never address a user's persistent table.
        """
        resolved = self._resolve_catalog_table(cur, config, sync_options)
        if resolved is None:
            raise ValueError(
                f"DuckDB replacement target table {config.table!r} does not exist; create it "
                "first or set destination.manage_table: true."
            )
        if self._replace_stage_table is not None:
            # append_new_columns may have added a column since the previous batch.
            stage_sql = double_quote_ident_part(self._replace_stage_table)
            self._execute(cur, f"SELECT * FROM {stage_sql} LIMIT 0", sync_options)
            staged = {str(column[0]).lower() for column in cur.description}
            for column, column_type in self._catalog_column_info(cur, *resolved, sync_options):
                if column.lower() not in staged:
                    self._execute(
                        cur,
                        f"ALTER TABLE {stage_sql} ADD COLUMN "
                        f"{double_quote_ident_part(column)} {column_type}",
                        sync_options,
                    )
            return
        self._require_replaceable_constraints(cur, resolved, config, sync_options)
        stage = f"__drt_replace_stage_{uuid.uuid4().hex}"
        presence = f"__drt_replace_present_{uuid.uuid4().hex}"
        target = self._quoted_relation(*resolved)
        self._execute(
            cur,
            f"CREATE TEMP TABLE {double_quote_ident_part(stage)} AS "
            f"SELECT *, NULL::VARCHAR AS {double_quote_ident_part(presence)} "
            f"FROM {target} LIMIT 0",
            sync_options,
        )
        self._replace_stage_table = stage
        self._replace_presence_column = presence

    def _replace_stage_insert_sql(self, columns: list[str]) -> str:
        assert self._replace_stage_table is not None
        assert self._replace_presence_column is not None
        all_columns = [*columns, self._replace_presence_column]
        placeholders = ", ".join("?" for _ in all_columns)
        return (
            f"INSERT INTO {double_quote_ident_part(self._replace_stage_table)} ("
            + ", ".join(double_quote_ident_part(column) for column in all_columns)
            + f") VALUES ({placeholders})"
        )

    def supported_modes(self) -> frozenset[str]:
        """Declare DuckDB's tested advanced sync modes."""
        return frozenset({"replace", "mirror"})

    @staticmethod
    def _mirror_predicate(
        table: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        *,
        negate: bool = True,
    ) -> tuple[str, list[Any]]:
        if not keys:
            raise ValueError("DuckDB mirror finalization requires at least one observed key.")
        operator = "NOT IN" if negate else "IN"
        columns = [double_quote_ident_part(column) for column in upsert_cols]
        if len(columns) == 1:
            placeholders = ", ".join("?" for _ in keys)
            predicate = f"{columns[0]} {operator} ({placeholders})"
            params = [key[0] for key in keys]
        else:
            column_tuple = "(" + ", ".join(columns) + ")"
            row_placeholder = "(" + ", ".join("?" for _ in columns) + ")"
            placeholders = ", ".join(row_placeholder for _ in keys)
            predicate = f"{column_tuple} {operator} ({placeholders})"
            params = [value for key in keys for value in key]
        return predicate, params

    def _build_mirror_delete(
        self,
        table: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        scope_cols: list[str] | None = None,
        scopes: list[tuple[Any, ...]] | None = None,
        negate: bool = True,
    ) -> tuple[str, list[Any]]:
        """Build DuckDB's parameterized destination-strategy mirror DELETE."""
        if scope_cols or scopes:
            raise ValueError("DuckDB mirror scope is not supported yet.")
        predicate, params = self._mirror_predicate(table, upsert_cols, keys, negate=negate)
        return f"DELETE FROM {double_quote_ident(table)} WHERE {predicate}", params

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
        if scope_cols or scopes:
            raise ValueError("DuckDB mirror scope is not supported yet.")
        if baseline:
            return f"SELECT COUNT(*) FROM {double_quote_ident(table)}", []
        predicate, params = self._mirror_predicate(table, upsert_cols, keys, negate=negate)
        return f"SELECT COUNT(*) FROM {double_quote_ident(table)} WHERE {predicate}", params

    def _record_error(
        self, result: SyncResult, index: int, record: dict[str, Any], exc: Exception
    ) -> None:
        result.failed += 1
        preview = (
            json.dumps(exc.column_names, ensure_ascii=False)
            if isinstance(exc, _ContentFreeRowError)
            else record_preview(record)
        )
        result.row_errors.append(
            RowError(
                batch_index=index,
                record_preview=preview,
                http_status=None,
                error_message=str(exc),
            )
        )

    def _preflight_value_errors(self, records: list[dict[str, Any]]) -> dict[int, ValueError]:
        """Reject values DuckDB would silently round or stringify."""
        errors: dict[int, ValueError] = {}
        for index, record in enumerate(records):
            for column, value in record.items():
                try:
                    self._bind_value(column, value)
                except (ArithmeticError, TypeError, ValueError) as error:
                    errors[index] = ValueError(str(error))
                    break
        return errors

    def _remove_invalid_rows(
        self,
        result: SyncResult,
        records: list[dict[str, Any]],
        record_indexes: list[int],
        invalid_rows: dict[int, ValueError],
        on_error: str,
    ) -> tuple[list[dict[str, Any]], list[int]] | None:
        if not invalid_rows:
            return records, record_indexes
        if on_error == "fail":
            first_index = min(invalid_rows)
            for position in range(first_index):
                self._record_error(
                    result,
                    record_indexes[position],
                    records[position],
                    RuntimeError("batch aborted: transaction rolled back after an earlier failure"),
                )
            self._record_error(
                result,
                record_indexes[first_index],
                records[first_index],
                invalid_rows[first_index],
            )
            result.unattempted.extend(record_indexes[first_index + 1 :])
            result.skipped += len(records) - first_index - 1
            return None

        for index, row_error in invalid_rows.items():
            self._record_error(result, record_indexes[index], records[index], row_error)
        invalid_indexes = set(invalid_rows)
        return (
            [record for index, record in enumerate(records) if index not in invalid_indexes],
            [
                index
                for position, index in enumerate(record_indexes)
                if position not in invalid_indexes
            ],
        )

    def _diagnose_failure(
        self,
        cur: Any,
        runs: list[tuple[str, list[list[Any]], int]],
        sync_options: SyncOptions,
        config: DuckDBDestinationConfig,
    ) -> tuple[int, Exception]:
        """Find the first bad row without committing diagnostic writes."""
        self._execute(cur, "BEGIN", sync_options)
        try:
            for query, values, offset in runs:
                for index, row_values in enumerate(values):
                    try:
                        self._executemany(cur, query, [row_values], sync_options)
                    except Exception as exc:
                        try:
                            self._execute(cur, "ROLLBACK", sync_options)
                        except Exception as rollback_exc:
                            self._raise_delivery_unknown(config, sync_options, rollback_exc)
                        return offset + index, exc
        except DuckDBDestinationError:
            raise
        except Exception:
            try:
                self._execute(cur, "ROLLBACK", sync_options)
            except Exception:
                pass
            raise
        self._execute(cur, "ROLLBACK", sync_options)
        raise DuckDBDestinationError("DuckDB rejected a batch but no failing row was identified.")

    def _raise_delivery_unknown(
        self,
        config: DuckDBDestinationConfig,
        sync_options: SyncOptions,
        cause: Exception,
    ) -> NoReturn:
        try:
            self.reset_write_state(config, sync_options)
        except Exception:
            pass
        raise DuckDBDestinationError(
            "DuckDB batch commit failed; delivery is unknown and no automatic write "
            "retry was attempted. Inspect the target before replaying."
        ) from cause

    def _write_batch(
        self,
        cur: Any,
        runs: list[tuple[str, list[list[Any]], int]],
        records: list[dict[str, Any]],
        record_indexes: list[int],
        sync_options: SyncOptions,
        result: SyncResult,
        config: DuckDBDestinationConfig,
    ) -> None:
        self._execute(cur, "BEGIN", sync_options)
        try:
            for query, values, _offset in runs:
                self._executemany(cur, query, values, sync_options)
        except Exception:
            try:
                self._execute(cur, "ROLLBACK", sync_options)
            except Exception as rollback_exc:
                self._raise_delivery_unknown(config, sync_options, rollback_exc)
            failure_index, failure = self._diagnose_failure(cur, runs, sync_options, config)
            if sync_options.on_error == "fail":
                for index in range(failure_index):
                    self._record_error(
                        result,
                        record_indexes[index],
                        records[index],
                        RuntimeError(
                            "batch aborted: transaction rolled back after an earlier failure"
                        ),
                    )
                self._record_error(
                    result, record_indexes[failure_index], records[failure_index], failure
                )
                unattempted_start = failure_index + 1
                result.unattempted.extend(record_indexes[unattempted_start:])
                result.skipped += len(records) - unattempted_start
                return

            for query, values, offset in runs:
                for index, row_values in enumerate(values):
                    try:
                        self._execute(cur, "BEGIN", sync_options)
                    except Exception as begin_exc:
                        self._raise_delivery_unknown(config, sync_options, begin_exc)
                    try:
                        self._executemany(cur, query, [row_values], sync_options)
                    except Exception as row_exc:
                        try:
                            self._execute(cur, "ROLLBACK", sync_options)
                        except Exception as rollback_exc:
                            self._raise_delivery_unknown(config, sync_options, rollback_exc)
                        record_index = record_indexes[offset + index]
                        self._record_error(result, record_index, records[offset + index], row_exc)
                        continue
                    try:
                        self._execute(cur, "COMMIT", sync_options)
                    except Exception as commit_exc:
                        self._raise_delivery_unknown(config, sync_options, commit_exc)
                    result.success += 1
            return
        try:
            self._execute(cur, "COMMIT", sync_options)
        except Exception as commit_exc:
            try:
                self._execute(cur, "ROLLBACK", sync_options)
            except Exception:
                pass
            self._raise_delivery_unknown(config, sync_options, commit_exc)
        result.success += sum(len(values) for _query, values, _offset in runs)

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, DuckDBDestinationConfig)
        self._require_database_file(_database_key(config.database))
        mirror_mode = sync_options.mode == "mirror"
        if sync_options.match_policy != "upsert" and (
            config.mode != "merge" or mirror_mode or sync_options.mode == "replace"
        ):
            raise ValueError(
                f"sync.match_policy: {sync_options.match_policy} needs destination.mode: merge; "
                "destination.mode: insert appends rows and replace/mirror do not use narrowed "
                "upsert writes."
            )
        if sync_options.uses_fill_empty and (
            config.mode != "merge" or sync_options.mode in {"replace", "mirror"}
        ):
            raise ValueError(
                "sync.write_policy: fill_empty needs destination.mode: merge; "
                "destination.mode: insert appends rows and replace/mirror do not support the "
                "policy."
            )
        if not records:
            return SyncResult()

        effective_mode = "merge" if mirror_mode else config.mode
        if mirror_mode and not config.upsert_key:
            raise ValueError(MIRROR_UPSERT_KEY_MSG)

        managed_fields = set(getattr(config, "model_fields_set", set()))
        preparation = TablePreparation(records)
        if {"manage_table", "on_schema_change"} & managed_fields:
            preparation = self.prepare_table(records, config, sync_options, dry_run=False)
            records = preparation.records
        result = SyncResult(ddl=list(preparation.ddl), warnings=list(preparation.warnings))
        if not records:
            return result

        conn = self._connect_for_write(config)
        # DuckDB's cursor() is a separate connection context; TEMP tables are
        # scoped to that context. Keep replacement staging on the persistent
        # writer connection for the whole run.
        cur = conn if sync_options.mode == "replace" else conn.cursor()
        try:
            if sync_options.mode == "replace":
                # Create the stage before row filtering. An all-failed
                # on_error: skip batch is still an empty replacement; an
                # actually empty source never calls load() and remains a no-op.
                self._ensure_replace_stage(cur, config, sync_options)
            record_indexes = list(range(len(records)))
            if effective_mode == "merge" and sync_options.mode != "replace":
                self._validate_merge_target(cur, config, sync_options)
                self._validate_write_policy_overrides(sync_options)
                canonical_records: list[dict[str, Any]] = []
                invalid_rows: dict[int, ValueError] = {}
                for index, record in enumerate(records):
                    try:
                        canonical_records.append(self._canonical_record(record))
                    except ValueError as error:
                        canonical_records.append(record)
                        invalid_rows[index] = error

                for index, record in enumerate(canonical_records):
                    if index not in invalid_rows:
                        key_error = self._merge_key_error(
                            record, windowed_backfill=sync_options.backfill is not None
                        )
                        if key_error is not None:
                            invalid_rows[index] = key_error

                key_types: dict[str, type[Any]] = {}
                for index, record in enumerate(canonical_records):
                    if index in invalid_rows:
                        continue
                    for column in self._upsert_key or []:
                        key_types.setdefault(column, type(record[column]))
                for index, record in enumerate(canonical_records):
                    if index in invalid_rows:
                        continue
                    for column in self._upsert_key or []:
                        actual_type = type(record[column])
                        expected_type = key_types[column]
                        if actual_type is not expected_type:
                            invalid_rows[index] = self._merge_key_type_error(
                                column, expected_type, actual_type
                            )
                            break

                for index, row_error in self._preflight_value_errors(canonical_records).items():
                    invalid_rows.setdefault(index, row_error)

                seen_keys: set[tuple[Any, ...]] = set()
                for index, record in enumerate(canonical_records):
                    if index in invalid_rows:
                        continue
                    key = self._normalized_merge_key(record)
                    if key in seen_keys:
                        invalid_rows[index] = self._duplicate_merge_key_error()
                    else:
                        seen_keys.add(key)

                records = canonical_records
                filtered = self._remove_invalid_rows(
                    result,
                    records,
                    record_indexes,
                    invalid_rows,
                    sync_options.on_error,
                )
                if filtered is None:
                    return result
                records, record_indexes = filtered
            else:
                self._introspect_column_types(cur, config, sync_options)
                invalid_rows = self._preflight_value_errors(records)
                filtered = self._remove_invalid_rows(
                    result,
                    records,
                    record_indexes,
                    invalid_rows,
                    sync_options.on_error,
                )
                if filtered is None:
                    if sync_options.mode == "replace" and sync_options.on_error == "fail":
                        self._replace_aborted = True
                    return result
                records, record_indexes = filtered

            if not records:
                return result

            if sync_options.mode == "replace":
                self._introspect_column_types(cur, config, sync_options)

            if (
                config.mode == "insert" or sync_options.mode == "replace"
            ) and sync_options.on_error == "skip":
                non_empty_records: list[dict[str, Any]] = []
                non_empty_indexes: list[int] = []
                for index, record in zip(record_indexes, records):
                    if record:
                        non_empty_records.append(record)
                        non_empty_indexes.append(index)
                    else:
                        self._record_error(
                            result,
                            index,
                            record,
                            ValueError(f"records at index {index} have no fields to write"),
                        )
                records = non_empty_records
                record_indexes = non_empty_indexes
                if not records:
                    return result

            runs: list[tuple[str, list[list[Any]], int]] = []
            run_start = 0
            while run_start < len(records):
                signature = frozenset(records[run_start])
                run_end = run_start + 1
                while run_end < len(records) and frozenset(records[run_end]) == signature:
                    run_end += 1
                run_records = records[run_start:run_end]
                columns = list(run_records[0])
                if not columns:
                    raise ValueError(f"records at index {run_start} have no fields to write")
                if sync_options.mode == "replace":
                    query = self._replace_stage_insert_sql(columns)
                    value_columns = columns
                    values = [
                        [
                            *[self._bind_value(column, record[column]) for column in columns],
                            json.dumps(columns, ensure_ascii=False),
                        ]
                        for record in run_records
                    ]
                elif sync_options.match_policy != "upsert":
                    query, value_columns = self._match_policy_sql(
                        config.table, columns, sync_options.match_policy, sync_options
                    )
                    values = [
                        [self._bind_value(column, record[column]) for column in value_columns]
                        for record in run_records
                    ]
                else:
                    query = self._write_sql(config.table, columns, effective_mode, sync_options)
                    value_columns = columns
                    values = [
                        [self._bind_value(column, record[column]) for column in value_columns]
                        for record in run_records
                    ]
                runs.append((query, values, run_start))
                run_start = run_end
            if sync_options.mode == "replace" or sync_options.match_policy == "upsert":
                self._write_batch(cur, runs, records, record_indexes, sync_options, result, config)
            else:
                self._write_match_policy_batch(
                    cur, runs, records, record_indexes, sync_options, result, config
                )
            if sync_options.mode == "replace" and sync_options.on_error == "fail":
                self._replace_aborted = self._replace_aborted or result.failed > 0
            if mirror_mode and result.failed == 0:
                assert self._upsert_key is not None
                self._mirror_keys = (self._mirror_keys or []) + [
                    tuple(self._bind_value(column, record[column]) for column in self._upsert_key)
                    for record in records
                ]
            return result
        except BaseException:
            if sync_options.mode == "replace":
                self._replace_aborted = True
            raise
        finally:
            if mirror_mode and result.failed > 0:
                self._mirror_load_failed = True
            if cur is not conn:
                cur.close()

    def _finalize_replace(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """Commit a staged replacement only after the source stream completes.

        The target relation is never dropped or renamed. Its existing defaults,
        constraints, indexes, and dependent views therefore remain attached to
        the same object. Source-column signatures are inserted separately so an
        omitted source column still invokes the target's default.
        """
        assert isinstance(config, DuckDBDestinationConfig)
        if (
            sync_options.mode != "replace"
            or self._replace_stage_table is None
            or self._replace_aborted
        ):
            return None
        connection = self._connection
        if connection is None:  # pragma: no cover - defensive lifecycle guard
            raise DuckDBDestinationError("DuckDB replacement has no active connection to finalize.")
        cur = connection
        result = SyncResult()
        try:
            assert self._replace_presence_column is not None
            self._execute(
                cur,
                f"SELECT DISTINCT {double_quote_ident_part(self._replace_presence_column)} "
                f"FROM {double_quote_ident_part(self._replace_stage_table)} "
                f"ORDER BY {double_quote_ident_part(self._replace_presence_column)}",
                sync_options,
            )
            presences = [str(row[0]) for row in cur.fetchall()]
            if not presences:
                # Every row was rejected under on_error: skip. Like an empty source,
                # that is no reason to empty the table.
                return None

            self._execute(cur, "BEGIN", sync_options)
            if delete_guards_enabled(sync_options):
                self._execute(
                    cur,
                    f"SELECT COUNT(*) FROM {double_quote_ident(config.table)}",
                    sync_options,
                )
                live_rows = int(cur.fetchone()[0])
                judge_delete_guards(sync_options, deletes=live_rows, baseline=live_rows)
            self._execute(cur, f"DELETE FROM {double_quote_ident(config.table)}", sync_options)

            target_columns = self._table_columns
            if target_columns is None:
                resolved = self._resolve_catalog_table(cur, config, sync_options)
                if resolved is None:
                    raise ValueError(
                        f"DuckDB replacement target table {config.table!r} disappeared."
                    )
                target_columns = [
                    column
                    for column, _type in self._catalog_column_info(cur, *resolved, sync_options)
                ]
            for presence in presences:
                parsed = json.loads(presence)
                if not isinstance(parsed, list) or not all(
                    isinstance(item, str) for item in parsed
                ):
                    raise DuckDBDestinationError("DuckDB replacement staging metadata is invalid.")
                columns = [
                    self._resolve_catalog_column(item, target_columns, context="replacement row")
                    for item in parsed
                ]
                if len(set(columns)) != len(columns):
                    raise DuckDBDestinationError(
                        "DuckDB replacement staging columns are ambiguous."
                    )
                if not columns:
                    raise DuckDBDestinationError("DuckDB replacement contains an empty row.")
                column_sql = ", ".join(double_quote_ident_part(column) for column in columns)
                self._execute(
                    cur,
                    f"INSERT INTO {double_quote_ident(config.table)} ({column_sql}) "
                    f"SELECT {column_sql} "
                    f"FROM {double_quote_ident_part(self._replace_stage_table)} "
                    f"WHERE {double_quote_ident_part(self._replace_presence_column)} = ?",
                    sync_options,
                    [presence],
                )
            try:
                self._execute(cur, "COMMIT", sync_options)
            except Exception as commit_exc:
                try:
                    self._execute(cur, "ROLLBACK", sync_options)
                except Exception:
                    pass
                self._raise_delivery_unknown(config, sync_options, commit_exc)
        except BaseException as exc:
            try:
                self._execute(cur, "ROLLBACK", sync_options)
            except Exception:
                pass
            if isinstance(exc, self._driver().ConstraintException):
                raise DuckDBDestinationError(
                    f"DuckDB replacement of {config.table!r} was rolled back and the old rows "
                    "are unchanged: the new rows break a constraint of the table. on_error: "
                    f"skip cannot skip single rows at this point. {exc}"
                ) from exc
            raise
        return result

    def finalize_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """Finalize the active staged mode without sharing mode state."""
        assert isinstance(config, DuckDBDestinationConfig)
        if sync_options.mode == "replace":
            return self._finalize_replace(config, sync_options)
        if sync_options.mode != "mirror":
            return None
        try:
            if (
                not sync_options._mirror_finalize_allowed
                or sync_options._interrupted
                or self._mirror_load_failed
            ):
                return None
            return self._finalize_mirror(config, sync_options)
        finally:
            self._mirror_keys = None
            self._mirror_load_failed = False

    def commit_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """Commit the destructive boundary after the engine proves completion.

        DuckDB replacement and mirror writes already accumulate their work in
        this destination instance.  Returning ``None`` preserves the existing
        load-result accounting while moving the destructive finalization under
        the outcome-aware engine gate.
        """
        assert isinstance(config, DuckDBDestinationConfig)
        if sync_options.mode == "replace":
            self._finalize_replace(config, sync_options)
            return None
        if sync_options.mode == "mirror":
            try:
                self._finalize_mirror(config, sync_options)
                return None
            finally:
                self._mirror_keys = None
                self._mirror_load_failed = False
        return None

    def abort_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Discard incomplete replacement staging without changing the target."""
        assert isinstance(config, DuckDBDestinationConfig)
        if sync_options.mode == "replace":
            connection = self._connection
            stage = self._replace_stage_table
            if connection is not None and stage is not None:
                try:
                    connection.rollback()
                except Exception:
                    # DuckDB may already have auto-committed the last stage
                    # DDL; the TEMP relation is still safe to discard.
                    pass
                self._execute(
                    connection,
                    f"DROP TABLE IF EXISTS {double_quote_ident_part(stage)}",
                    sync_options,
                )
            self._replace_stage_table = None
            self._replace_presence_column = None
            self._replace_aborted = False
        elif sync_options.mode == "mirror":
            # Mirror's keyed upserts are live per-batch writes; there is no
            # physical staging relation to remove.  Clear only the pending
            # finalization state, so an incomplete run cannot issue its delete.
            self._mirror_keys = None
            self._mirror_load_failed = False

    def _finalize_mirror(
        self,
        config: DuckDBDestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        if not self._mirror_keys:
            return None
        if not config.upsert_key:
            raise ValueError(MIRROR_UPSERT_KEY_MSG)

        keys = list({tuple(key) for key in self._mirror_keys})
        delete_sql, delete_params = self._build_mirror_delete(
            config.table,
            config.upsert_key,
            keys,
        )
        conn = self._connection
        if conn is None:
            raise RuntimeError("DuckDB mirror finalization requires a prior load connection.")
        cur = conn.cursor()
        try:
            baseline: int | None = None
            guards_enabled = delete_guards_enabled(sync_options)
            if guards_enabled:
                count_sql, count_params = self._build_mirror_count(
                    config.table,
                    config.upsert_key,
                    keys,
                    baseline=True,
                )
                self._execute(cur, count_sql, sync_options, count_params)
                baseline = int(cur.fetchone()[0])

            self._execute(cur, "BEGIN", sync_options)
            try:
                if guards_enabled:
                    self._execute(cur, f"{delete_sql} RETURNING 1", sync_options, delete_params)
                    deleted = len(cur.fetchall())
                    judge_delete_guards(sync_options, deletes=deleted, baseline=baseline)
                else:
                    self._execute(cur, delete_sql, sync_options, delete_params)
                self._execute(cur, "COMMIT", sync_options)
            except BaseException:
                try:
                    self._execute(cur, "ROLLBACK", sync_options)
                except Exception:
                    pass
                raise
        finally:
            cur.close()
        return SyncResult()

    def reset_write_state(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        del config
        connection = self._connection
        self._connection = None
        self._database = None
        self._table_columns = None
        self._table_types = None
        self._upsert_key = None
        self._managed_table_checked = False
        self._managed_known_columns = {}
        self._managed_known_types = {}
        self._managed_allowed_columns = None
        self._managed_dry_run_created = False
        stage = self._replace_stage_table
        self._replace_stage_table = None
        self._replace_presence_column = None
        self._replace_aborted = False
        self._mirror_keys = None
        self._mirror_load_failed = False
        path_lock = self._path_lock
        self._path_lock = None
        if connection is not None:
            try:
                connection.rollback()
            except Exception:
                pass
            if stage is not None:
                try:
                    self._execute(
                        connection,
                        f"DROP TABLE IF EXISTS {double_quote_ident_part(stage)}",
                        sync_options,
                    )
                except Exception:
                    pass
            try:
                connection.close()
            except Exception:
                pass
        if path_lock is not None:
            path_lock.release()

    def test_connection(self, config: DestinationConfig) -> None:
        assert isinstance(config, DuckDBDestinationConfig)
        database = _database_key(config.database)
        self._require_database_file(database)
        path_lock = _lock_for(database)
        if not path_lock.acquire(blocking=False):
            raise DuckDBFileLockedError(self._locked_message(database, process_local=True))
        try:
            connection = self._driver().connect(database)
            try:
                connection.execute("SELECT 1")
            finally:
                connection.close()
        except Exception as exc:
            if _looks_locked(exc):
                raise DuckDBFileLockedError(self._locked_message(database)) from None
            raise
        finally:
            path_lock.release()
