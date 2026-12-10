"""Local-file DuckDB destination (ADR 0026, PRs 1-5).

This first slice deliberately keeps the contract small: pre-created local DuckDB
tables, append-only INSERT, keyed INSERT ... ON CONFLICT DO UPDATE, and
read-only target queries for validation and planning, and atomic local-file
``sync.mode: replace``. Managed tables, mirror/swap strategies and remote URIs
are later ADR 0026 slices.
"""

from __future__ import annotations

import json
import math
import threading
from pathlib import Path
from typing import Any, NoReturn

from drt.config.models import DestinationConfig, DuckDBDestinationConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.destinations.row_errors import RowError, record_preview
from drt.destinations.sql_utils import double_quote_ident, double_quote_ident_part, tag_query
from drt.engine.guards import delete_guards_enabled, judge_delete_guards

_LOCKS: dict[str, threading.Lock] = {}
_LOCKS_GUARD = threading.Lock()


class DuckDBDestinationError(RuntimeError):
    """A stable, actionable local DuckDB destination error."""


class DuckDBFileLockedError(DuckDBDestinationError):
    """The local DuckDB file is already locked by another writer."""


class _ContentFreeRowError(ValueError):
    """A row validation error whose preview may contain column names only."""

    def __init__(self, message: str, column_names: list[str]) -> None:
        super().__init__(message)
        self.column_names = column_names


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
    """Bind Python JSON-shaped values as the text DuckDB stores.

    Strings are already serialized JSON text in the writer contract; ``None``
    remains SQL NULL.  Numeric and boolean scalars need explicit serialization
    so diff comparisons use the same representation as the writer.
    """
    if isinstance(value, (dict, list, bool, int, float)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return value


def _table_parts(table: str) -> tuple[str, str]:
    parts = table.split(".")
    if len(parts) == 1:
        return "main", parts[0]
    return parts[-2], parts[-1]


class DuckDBDestination:
    """Write rows to, and read back rows from, a pre-created local DuckDB table."""

    identifiers_case_insensitive = True

    def __init__(self) -> None:
        self._connection: Any | None = None
        self._database: str | None = None
        self._path_lock: threading.Lock | None = None
        self._table_columns: list[str] | None = None
        self._upsert_key: list[str] | None = None
        self._replace_transaction_active = False
        self._replace_failed = False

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

    def _validate_merge_target(
        self,
        cur: Any,
        config: DuckDBDestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        if self._table_columns is not None:
            return

        self._execute(
            cur,
            "SELECT name, type FROM pragma_table_info(?) ORDER BY cid",
            sync_options,
            [config.table],
        )
        info = cur.fetchall()
        if not info:
            raise ValueError(
                f"DuckDB destination table {config.table!r} does not exist; managed tables "
                "are not implemented in this slice, so create the table first."
            )
        columns = [str(name) for name, _type in info]
        types = {str(name): str(column_type).upper() for name, column_type in info}

        schema, table = _table_parts(config.table)
        self._execute(
            cur,
            """SELECT schema_name, table_name
            FROM duckdb_tables()
            WHERE lower(schema_name) = lower(?) AND lower(table_name) = lower(?)""",
            sync_options,
            [schema, table],
        )
        table_matches = cur.fetchall()
        if len(table_matches) != 1:
            raise ValueError(
                f"DuckDB destination table {config.table!r} could not be resolved in the "
                "DuckDB catalog."
            )
        actual_schema, actual_table = (str(value) for value in table_matches[0])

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
            "SELECT constraint_type, constraint_column_names "
            "FROM duckdb_constraints() WHERE schema_name = ? AND table_name = ?",
            sync_options,
            [actual_schema, actual_table],
        )
        constraints = cur.fetchall()
        normalized_key = set(key_columns)
        usable = any(
            str(constraint_type).upper() in {"PRIMARY KEY", "UNIQUE"}
            and {str(column) for column in constraint_columns} == normalized_key
            for constraint_type, constraint_columns in constraints
        )
        if not usable:
            raise ValueError(
                f"DuckDB destination upsert_key {config.upsert_key!r} must match a PRIMARY KEY "
                f"or UNIQUE constraint on table {config.table!r}."
            )
        self._table_columns = columns
        self._upsert_key = key_columns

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

    def _merge_key_error(self, record: dict[str, Any]) -> ValueError | None:
        assert self._upsert_key is not None
        for column in self._upsert_key:
            if column not in record or record[column] is None:
                return ValueError(f"DuckDB upsert key column {column!r} is NULL or missing.")
            if self._is_nan(record[column]):
                return _ContentFreeRowError(
                    f"DuckDB upsert key column {column!r} cannot be NaN.", [column]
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
        return tuple(_json_bind(record[column]) for column in self._upsert_key)

    def _duplicate_merge_key_error(self) -> ValueError:
        assert self._upsert_key is not None
        return _ContentFreeRowError(
            f"DuckDB destination load contains duplicate merge key columns {self._upsert_key!r}.",
            self._upsert_key,
        )

    def _write_sql(self, table: str, columns: list[str], mode: str) -> str:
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
        updates_sql = ", ".join(
            f"{double_quote_ident_part(column)} = EXCLUDED.{double_quote_ident_part(column)}"
            for column in update_columns
        )
        return f"{query} ON CONFLICT ({key_sql}) DO UPDATE SET {updates_sql}"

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

    def _diagnose_replace_failure(
        self,
        cur: Any,
        runs: list[tuple[str, list[list[Any]], int]],
        sync_options: SyncOptions,
        config: DuckDBDestinationConfig,
    ) -> tuple[int, Exception]:
        """Find a bad replacement row in a transaction that is always rolled back."""
        self._execute(cur, "BEGIN", sync_options)
        try:
            self._execute(cur, f"DELETE FROM {double_quote_ident(config.table)}", sync_options)
            for query, values, offset in runs:
                for index, row_values in enumerate(values):
                    try:
                        self._executemany(cur, query, [row_values], sync_options)
                    except Exception as exc:
                        self._execute(cur, "ROLLBACK", sync_options)
                        return offset + index, exc
        except Exception:
            try:
                self._execute(cur, "ROLLBACK", sync_options)
            except Exception:
                pass
            raise
        self._execute(cur, "ROLLBACK", sync_options)
        raise DuckDBDestinationError(
            "DuckDB rejected a replacement but no failing row was identified."
        )

    def _begin_replace(
        self, cur: Any, config: DuckDBDestinationConfig, sync_options: SyncOptions
    ) -> None:
        """Start the one transaction that owns an entire replacement sync."""
        self._execute(cur, "BEGIN", sync_options)
        try:
            if delete_guards_enabled(sync_options):
                self._execute(
                    cur,
                    f"SELECT COUNT(*) FROM {double_quote_ident(config.table)}",
                    sync_options,
                )
                live_rows = int(cur.fetchone()[0])
                judge_delete_guards(
                    sync_options,
                    deletes=live_rows,
                    baseline=live_rows,
                )
            self._execute(cur, f"DELETE FROM {double_quote_ident(config.table)}", sync_options)
        except BaseException:
            try:
                self._execute(cur, "ROLLBACK", sync_options)
            except Exception:
                pass
            raise
        self._replace_transaction_active = True

    def _write_replace_batch(
        self,
        cur: Any,
        runs: list[tuple[str, list[list[Any]], int]],
        records: list[dict[str, Any]],
        record_indexes: list[int],
        sync_options: SyncOptions,
        result: SyncResult,
        config: DuckDBDestinationConfig,
    ) -> None:
        """Write one batch while the replacement transaction remains open.

        ``on_error: fail`` rolls back the whole replacement, including earlier
        batches. ``on_error: skip`` uses row savepoints and can commit the
        successfully inserted rows at finalize time; in both cases the table
        is never committed in an intermediate state.
        """
        if self._replace_failed:
            raise DuckDBDestinationError(
                "DuckDB replacement was already rolled back after a batch failure; "
                "the sync must be restarted."
            )
        if not self._replace_transaction_active:
            self._begin_replace(cur, config, sync_options)

        if sync_options.on_error == "skip":
            for query, values, offset in runs:
                for index, row_values in enumerate(values):
                    try:
                        self._execute(cur, "SAVEPOINT drt_replace_row", sync_options)
                        self._executemany(cur, query, [row_values], sync_options)
                        self._execute(cur, "RELEASE SAVEPOINT drt_replace_row", sync_options)
                    except Exception as exc:
                        try:
                            self._execute(
                                cur, "ROLLBACK TO SAVEPOINT drt_replace_row", sync_options
                            )
                            self._execute(cur, "RELEASE SAVEPOINT drt_replace_row", sync_options)
                        except Exception as rollback_exc:
                            self._raise_delivery_unknown(config, sync_options, rollback_exc)
                        self._record_error(
                            result, record_indexes[offset + index], records[offset + index], exc
                        )
                    else:
                        result.success += 1
            return

        try:
            for query, values, _offset in runs:
                self._executemany(cur, query, values, sync_options)
        except Exception:
            try:
                self._execute(cur, "ROLLBACK", sync_options)
            except Exception as rollback_exc:
                self._raise_delivery_unknown(config, sync_options, rollback_exc)
            self._replace_transaction_active = False
            self._replace_failed = True
            failure_index, failure = self._diagnose_replace_failure(cur, runs, sync_options, config)
            for index in range(failure_index):
                self._record_error(
                    result,
                    record_indexes[index],
                    records[index],
                    RuntimeError(
                        "replacement aborted: transaction rolled back after an earlier failure"
                    ),
                )
            self._record_error(
                result, record_indexes[failure_index], records[failure_index], failure
            )
            result.unattempted.extend(record_indexes[failure_index + 1 :])
            result.skipped += len(records) - failure_index - 1
            return
        result.success += sum(len(values) for _query, values, _offset in runs)

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, DuckDBDestinationConfig)
        self._require_database_file(_database_key(config.database))
        result = SyncResult()
        if not records:
            return result

        conn = self._connect_for_write(config)
        # DuckDB commits the transaction owned by a cursor when that cursor is
        # closed. Replace therefore executes on the persistent connection
        # itself; the connection remains open from the first load through
        # finalize_sync(). Insert/merge retain their short-lived cursor path.
        cur = conn if sync_options.mode == "replace" else conn.cursor()
        try:
            record_indexes = list(range(len(records)))
            if config.mode == "merge" and sync_options.mode != "replace":
                self._validate_merge_target(cur, config, sync_options)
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
                        key_error = self._merge_key_error(record)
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
                if invalid_rows:
                    if sync_options.on_error == "fail":
                        first_index = min(invalid_rows)
                        for index in range(first_index):
                            self._record_error(
                                result,
                                index,
                                records[index],
                                RuntimeError(
                                    "batch aborted: transaction rolled back "
                                    "after an earlier failure"
                                ),
                            )
                        self._record_error(
                            result, first_index, records[first_index], invalid_rows[first_index]
                        )
                        result.unattempted.extend(range(first_index + 1, len(records)))
                        result.skipped += len(records) - first_index - 1
                        return result

                    for index, row_error in invalid_rows.items():
                        self._record_error(result, index, records[index], row_error)
                    invalid_indexes = set(invalid_rows)
                    record_indexes = [
                        index for index in record_indexes if index not in invalid_indexes
                    ]
                    records = [
                        record
                        for index, record in enumerate(records)
                        if index not in invalid_indexes
                    ]

            if not records:
                return result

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
                write_mode = "insert" if sync_options.mode == "replace" else config.mode
                query = self._write_sql(config.table, columns, write_mode)
                values = [
                    [_json_bind(record[column]) for column in columns] for record in run_records
                ]
                runs.append((query, values, run_start))
                run_start = run_end
            if sync_options.mode == "replace":
                self._write_replace_batch(
                    cur, runs, records, record_indexes, sync_options, result, config
                )
            else:
                self._write_batch(cur, runs, records, record_indexes, sync_options, result, config)
            return result
        finally:
            if cur is not conn:
                cur.close()

    def reset_write_state(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        del config, sync_options
        connection = self._connection
        self._connection = None
        self._database = None
        self._table_columns = None
        self._upsert_key = None
        self._replace_transaction_active = False
        self._replace_failed = False
        path_lock = self._path_lock
        self._path_lock = None
        if connection is not None:
            try:
                connection.rollback()
            except Exception:
                pass
            try:
                connection.close()
            except Exception:
                pass
        if path_lock is not None:
            path_lock.release()

    def finalize_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """Commit a local-file replacement only after every batch succeeds."""
        assert isinstance(config, DuckDBDestinationConfig)
        if sync_options.mode != "replace" or not self._replace_transaction_active:
            return None
        connection = self._connection
        if connection is None:  # pragma: no cover - defensive lifecycle guard
            raise DuckDBDestinationError("DuckDB replacement has no active connection to finalize.")
        try:
            self._execute(connection, "COMMIT", sync_options)
        except Exception as exc:
            try:
                connection.rollback()
            except Exception:
                pass
            self._replace_transaction_active = False
            self._raise_delivery_unknown(config, sync_options, exc)
        self._replace_transaction_active = False
        return SyncResult()

    def supported_modes(self) -> frozenset[str]:
        """Declare only the atomically verified local replace mode."""
        return frozenset({"replace"})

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
