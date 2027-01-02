"""Redshift destination implementation for ADR 0029 PR slice 3.

Slice 3 adds staged keyed MERGE to the append-only path. It uses the
Redshift-specific connector, quoted identifiers, catalog metadata as the type
contract, bounded parameterized stage loads, explicit transactions, duplicate
preflights, and no automatic replay after an ambiguous commit. Target read-back
and all destructive capabilities remain out of scope.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from drt.config.credentials import resolve_env
from drt.config.models import RedshiftDestinationConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.destinations.retry import DeliveryUnknownError
from drt.destinations.sql_base import BaseSqlDestination
from drt.destinations.sql_utils import redshift_quote_ident, redshift_quote_ident_part

# Short implementation-local names make SQL builders in later slices read
# naturally while keeping the helpers importable for unit tests.
_quote_ident = redshift_quote_ident_part
_quote_qualified_ident = redshift_quote_ident


_MAX_PARAMETERS = 16_000
_MAX_STATEMENT_BYTES = 8 * 1024 * 1024
logger = logging.getLogger(__name__)

_INTEGER_LIMITS = {
    "smallint": (-32768, 32767),
    "int2": (-32768, 32767),
    "integer": (-2147483648, 2147483647),
    "int": (-2147483648, 2147483647),
    "int4": (-2147483648, 2147483647),
    "bigint": (-9223372036854775808, 9223372036854775807),
    "int8": (-9223372036854775808, 9223372036854775807),
}


@dataclass(frozen=True)
class _TargetColumn:
    name: str
    data_type: str
    character_length: int | None = None
    numeric_precision: int | None = None
    numeric_scale: int | None = None

    @property
    def normalized_type(self) -> str:
        return self.data_type.strip().casefold().replace("_", " ")

    @property
    def is_super(self) -> bool:
        return self.normalized_type == "super"


class _CloseSafeCursor:
    """Keep cursor cleanup from replacing the write outcome."""

    def __init__(self, cursor: Any) -> None:
        self._cursor = cursor

    def close(self) -> None:
        try:
            self._cursor.close()
        except Exception as exc:
            logger.warning("Redshift cursor close failed; preserving load outcome: %s", exc)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cursor, name)


class _CloseSafeConnection:
    """Keep connection cleanup from masking success or delivery ambiguity."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    def cursor(self) -> _CloseSafeCursor:
        return _CloseSafeCursor(self._connection.cursor())

    def close(self) -> None:
        try:
            self._connection.close()
        except Exception as exc:
            logger.warning("Redshift connection close failed; preserving load outcome: %s", exc)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connection, name)


class RedshiftDestination(BaseSqlDestination):
    """Write records to an existing Redshift table.

    The class inherits the SQL destination lifecycle so empty batches and
    quoted record validation stay aligned with the other SQL implementations.
    Redshift write failures are batch failures: the transaction is rolled back
    and ``on_error`` does not turn them into row-level skips. Merge staging is
    deliberately parameterized; the final MERGE contains no bound values.
    """

    writes_enabled = True
    PARAMETER_BUDGET = _MAX_PARAMETERS
    STATEMENT_SIZE_BUDGET = _MAX_STATEMENT_BYTES

    def load(
        self,
        records: list[dict[str, Any]],
        config: Any,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Refuse unsupported destination and sync modes before connecting."""
        assert isinstance(config, RedshiftDestinationConfig)
        if config.mode not in {"insert", "merge"}:
            raise ValueError(
                "Redshift destination.mode supports only 'insert' and 'merge'; "
                f"got {config.mode!r}."
            )
        if sync_options.mode not in {"full", "incremental", "upsert"}:
            raise ValueError(
                "Redshift writes: only sync.mode full, incremental, or upsert is supported; "
                f"got {sync_options.mode!r}."
            )
        return super().load(records, config, sync_options)

    def _dialect_connect(self, config: Any, query_tags: dict[str, str] | None = None) -> Any:
        del query_tags
        assert isinstance(config, RedshiftDestinationConfig)
        return _CloseSafeConnection(self._connect(config))

    def _qualify_ident(self, name: str) -> str:
        return _quote_qualified_ident(name)

    def _table_ident(self, config: RedshiftDestinationConfig) -> str:
        table = config.table
        return _quote_qualified_ident(table if "." in table else f"{config.schema_}.{table}")

    @classmethod
    def _build_insert_sql(cls, table: str, columns: list[str], row_count: int = 1) -> str:
        """Build a quoted, parameter-only multi-row INSERT statement."""
        if not columns:
            raise ValueError("Redshift cannot insert a record with no columns.")
        if row_count <= 0:
            raise ValueError("row_count must be positive")
        target = table if table.startswith('"') else _quote_qualified_ident(table)
        quoted_columns = ", ".join(_quote_ident(column) for column in columns)
        row_placeholders = "(" + ", ".join(["%s"] * len(columns)) + ")"
        return f"INSERT INTO {target} ({quoted_columns}) VALUES " + ", ".join(
            [row_placeholders] * row_count
        )

    @classmethod
    def _rows_per_statement(cls, columns: list[str], table: str = "s.t") -> int:
        """Return the safe row count for both Redshift statement limits."""
        parameters_per_row = len(columns)
        if parameters_per_row <= 0:
            raise ValueError("Redshift cannot insert a record with no columns.")
        if parameters_per_row > cls.PARAMETER_BUDGET:
            raise ValueError(
                f"Redshift INSERT has {parameters_per_row} parameters per row, above the "
                f"conservative limit of {cls.PARAMETER_BUDGET}."
            )
        target = table if table.startswith('"') else _quote_qualified_ident(table)
        table_prefix = f"INSERT INTO {target} ("
        quoted_columns = ", ".join(_quote_ident(column) for column in columns)
        prefix_bytes = len((table_prefix + quoted_columns + ") VALUES ").encode("utf-8"))
        row_bytes = len(("(" + ", ".join(["%s"] * parameters_per_row) + ")").encode("utf-8"))
        rows_by_size = (cls.STATEMENT_SIZE_BUDGET - prefix_bytes + 2) // (row_bytes + 2)
        return max(1, min(cls.PARAMETER_BUDGET // parameters_per_row, rows_by_size))

    @staticmethod
    def _flatten_values(records: list[dict[str, Any]], columns: list[str]) -> tuple[Any, ...]:
        return tuple(
            value for record in records for value in (record[column] for column in columns)
        )

    @staticmethod
    def _raise_delivery_unknown(conn: Any, cause: Exception) -> None:
        """Reset best-effort, then make ambiguous commit outcomes terminal."""
        try:
            conn.rollback()
        except Exception:
            pass
        raise DeliveryUnknownError(
            "Redshift transaction delivery is unknown"
            ": the batch may have committed. Verify the destination before "
            "replay; no automatic write retry was attempted.",
            cause=cause,
            attempt=1,
        ) from cause

    @staticmethod
    def _is_delivery_unknown(exc: Exception) -> bool:
        """Return whether a driver failure leaves statement delivery uncertain."""
        if isinstance(exc, (BrokenPipeError, ConnectionError, EOFError, TimeoutError)):
            return True
        message = str(exc).casefold()
        return any(
            marker in message
            for marker in (
                "connection reset",
                "connection closed",
                "connection lost",
                "communication link failure",
                "broken pipe",
                "socket",
                "timed out",
                "timeout",
            )
        )

    @staticmethod
    def _table_parts(config: RedshiftDestinationConfig) -> tuple[str, str]:
        parts = config.table.split(".")
        if len(parts) == 1:
            return config.schema_, parts[0]
        if len(parts) == 2 and all(parts):
            return parts[0], parts[1]
        raise ValueError(
            "Redshift destination.table must be a table or schema.table; "
            "catalog.schema.table and empty components are not supported."
        )

    @staticmethod
    def _metadata_value(row: Any, index: int, name: str) -> Any:
        if isinstance(row, dict):
            return row.get(name)
        return row[index] if len(row) > index else None

    def _describe_target(self, cur: Any, config: RedshiftDestinationConfig) -> list[_TargetColumn]:
        schema, table = self._table_parts(config)
        cur.execute(
            "SELECT column_name, data_type, character_maximum_length, "
            "numeric_precision, numeric_scale "
            "FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s "
            "ORDER BY ordinal_position",
            (schema, table),
        )
        rows = cur.fetchall()
        columns = [
            _TargetColumn(
                name=str(self._metadata_value(row, 0, "column_name")),
                data_type=str(self._metadata_value(row, 1, "data_type")),
                character_length=self._as_int(
                    self._metadata_value(row, 2, "character_maximum_length")
                ),
                numeric_precision=self._as_int(self._metadata_value(row, 3, "numeric_precision")),
                numeric_scale=self._as_int(self._metadata_value(row, 4, "numeric_scale")),
            )
            for row in rows
        ]
        if not columns:
            raise ValueError(
                f"Redshift target table {config.table!r} does not exist or has no visible columns."
            )
        folded: dict[str, str] = {}
        collisions: set[str] = set()
        for column in columns:
            key = column.name.casefold()
            if key in folded and folded[key] != column.name:
                collisions.update((folded[key], column.name))
            else:
                folded[key] = column.name
        if collisions:
            raise ValueError(
                "Redshift target has ambiguous case-colliding columns: "
                f"{sorted(collisions)}. Resolve the catalog before loading."
            )
        return columns

    @staticmethod
    def _as_int(value: Any) -> int | None:
        if value is None:
            return None
        try:
            return int(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"Redshift catalog returned a non-integer dimension: {value!r}"
            ) from exc

    @staticmethod
    def _resolve_column(name: str, columns: list[_TargetColumn]) -> _TargetColumn:
        matches = [column for column in columns if column.name.casefold() == name.casefold()]
        if not matches:
            raise ValueError(f"Redshift target column {name!r} does not exist.")
        if len(matches) != 1:
            raise ValueError(f"Redshift target column {name!r} is ambiguous by case.")
        return matches[0]

    def _normalize_records(
        self, records: list[dict[str, Any]], columns: list[_TargetColumn]
    ) -> list[dict[str, Any]]:
        normalized: list[dict[str, Any]] = []
        for index, record in enumerate(records):
            out: dict[str, Any] = {}
            seen: set[str] = set()
            for source_name, value in record.items():
                target = self._resolve_column(source_name, columns)
                folded = target.name.casefold()
                if folded in seen:
                    raise ValueError(
                        f"Redshift record {index} contains columns that collide by case: "
                        f"{source_name!r}."
                    )
                seen.add(folded)
                out[target.name] = self._bind_value(value, target)
            normalized.append(out)
        return normalized

    @staticmethod
    def _bind_value(value: Any, column: _TargetColumn) -> Any:
        if value is None:
            return None
        kind = column.normalized_type
        if column.is_super:
            if not isinstance(value, (dict, list)):
                raise TypeError(
                    f"Redshift SUPER column {column.name!r} requires a dict or list value."
                )
            try:
                return json.dumps(value, separators=(",", ":"), allow_nan=False)
            except (TypeError, ValueError) as exc:
                raise TypeError(
                    f"Redshift SUPER column {column.name!r} contains non-JSON data."
                ) from exc
        if kind in _INTEGER_LIMITS:
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(f"Redshift integer column {column.name!r} requires an int.")
            low, high = _INTEGER_LIMITS[kind]
            if not low <= value <= high:
                raise OverflowError(f"Redshift integer column {column.name!r} would overflow.")
            return value
        if kind in {"boolean", "bool"}:
            if not isinstance(value, bool):
                raise TypeError(f"Redshift boolean column {column.name!r} requires a bool.")
            return value
        if kind in {"decimal", "numeric", "real", "double precision", "float", "float4", "float8"}:
            if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
                raise TypeError(f"Redshift numeric column {column.name!r} requires a number.")
            if kind in {"decimal", "numeric"}:
                decimal_value = Decimal(str(value)) if isinstance(value, float) else Decimal(value)
                if not decimal_value.is_finite():
                    raise OverflowError(
                        f"Redshift numeric column {column.name!r} requires a finite value."
                    )
            if kind in {"decimal", "numeric"} and column.numeric_precision is not None:
                digits = len(decimal_value.as_tuple().digits)
                exponent = decimal_value.as_tuple().exponent
                scale = max(0, -exponent) if isinstance(exponent, int) else 0
                if digits - scale > column.numeric_precision - (column.numeric_scale or 0):
                    raise OverflowError(f"Redshift numeric column {column.name!r} would overflow.")
                if column.numeric_scale is not None and scale > column.numeric_scale:
                    raise OverflowError(
                        f"Redshift numeric column {column.name!r} would lose scale."
                    )
            return value
        if kind == "date":
            if isinstance(value, dt.datetime) or not isinstance(value, dt.date):
                raise TypeError(f"Redshift DATE column {column.name!r} requires a date.")
            return value
        if kind in {"timestamp", "timestamp without time zone"}:
            if not isinstance(value, dt.datetime):
                raise TypeError(f"Redshift TIMESTAMP column {column.name!r} requires a datetime.")
            if value.tzinfo is not None and value.utcoffset() is not None:
                raise TypeError(
                    f"Redshift TIMESTAMP column {column.name!r} requires a naive datetime "
                    "without timezone information."
                )
            return value
        if kind in {"timestamptz", "timestamp with time zone"}:
            if not isinstance(value, dt.datetime):
                raise TypeError(f"Redshift TIMESTAMPTZ column {column.name!r} requires a datetime.")
            if value.tzinfo is None or value.utcoffset() is None:
                raise TypeError(
                    f"Redshift TIMESTAMPTZ column {column.name!r} requires a timezone-aware "
                    "datetime."
                )
            return value
        if "char" in kind or kind in {"text", "varchar", "character varying"}:
            if not isinstance(value, str):
                raise TypeError(f"Redshift text column {column.name!r} requires a string.")
            if column.character_length is not None and len(value) > column.character_length:
                raise ValueError(f"Redshift text column {column.name!r} would be truncated.")
            return value
        if kind in {"varbyte", "binary", "bytea"}:
            if not isinstance(value, (bytes, bytearray, memoryview)):
                raise TypeError(f"Redshift binary column {column.name!r} requires bytes.")
            if column.character_length is not None and len(value) > column.character_length:
                raise ValueError(f"Redshift binary column {column.name!r} would be truncated.")
            return bytes(value)
        raise TypeError(
            f"Redshift target type {column.data_type!r} for column {column.name!r} "
            "is not in the supported type contract."
        )

    @staticmethod
    def _stage_type(column: _TargetColumn) -> str:
        kind = column.normalized_type
        if kind in {"character varying", "varchar"}:
            return f"VARCHAR({column.character_length or 65535})"
        if kind in {"character", "char"}:
            return f"CHAR({column.character_length or 1})"
        if kind in {"decimal", "numeric"} and column.numeric_precision is not None:
            if column.numeric_scale is not None:
                return f"DECIMAL({column.numeric_precision},{column.numeric_scale})"
            return f"DECIMAL({column.numeric_precision})"
        if kind in {"timestamp", "timestamp without time zone"}:
            return "TIMESTAMP"
        if kind in {"timestamptz", "timestamp with time zone"}:
            return "TIMESTAMPTZ"
        allowed = {
            "smallint": "SMALLINT",
            "integer": "INTEGER",
            "int": "INTEGER",
            "bigint": "BIGINT",
            "real": "REAL",
            "double precision": "DOUBLE PRECISION",
            "boolean": "BOOLEAN",
            "bool": "BOOLEAN",
            "date": "DATE",
            "super": "SUPER",
            "varbyte": "VARBYTE",
        }
        try:
            return allowed[kind]
        except KeyError as exc:
            raise TypeError(
                f"Redshift target type {column.data_type!r} for column {column.name!r} "
                "cannot be staged safely."
            ) from exc

    @classmethod
    def _build_stage_ddl(cls, stage: str, columns: list[_TargetColumn]) -> str:
        if not columns:
            raise ValueError("Redshift merge staging requires at least one column.")
        definitions = ", ".join(
            f"{_quote_ident(column.name)} {cls._stage_type(column)}" for column in columns
        )
        return f"CREATE TEMP TABLE {_quote_ident(stage)} ({definitions}) ON COMMIT DROP"

    @classmethod
    def _build_stage_insert_sql(
        cls, stage: str, columns: list[_TargetColumn], row_count: int
    ) -> str:
        if row_count <= 0:
            raise ValueError("row_count must be positive")
        names = ", ".join(_quote_ident(column.name) for column in columns)
        expressions = ", ".join("JSON_PARSE(%s)" if column.is_super else "%s" for column in columns)
        values = f"({expressions})"
        return f"INSERT INTO {_quote_ident(stage)} ({names}) VALUES " + ", ".join(
            [values] * row_count
        )

    @classmethod
    def _rows_per_stage_statement(cls, columns: list[_TargetColumn], stage: str) -> int:
        parameters_per_row = len(columns)
        if parameters_per_row <= 0:
            raise ValueError("Redshift merge staging requires at least one column.")
        if parameters_per_row > cls.PARAMETER_BUDGET:
            raise ValueError(
                f"Redshift MERGE has {parameters_per_row} parameters per row, above the "
                f"conservative limit of {cls.PARAMETER_BUDGET}."
            )
        one_row = cls._build_stage_insert_sql(stage, columns, 1)
        prefix, row_sql = one_row.rsplit(" VALUES ", 1)
        separator_bytes = len(b" VALUES ")
        rows_by_size = (
            cls.STATEMENT_SIZE_BUDGET - len(prefix.encode("utf-8")) - separator_bytes + 2
        ) // (len(row_sql.encode("utf-8")) + 2)
        return max(1, min(cls.PARAMETER_BUDGET // parameters_per_row, rows_by_size))

    @classmethod
    def _build_merge_sql(
        cls,
        target: str,
        stage: str,
        columns: list[_TargetColumn],
        keys: list[_TargetColumn],
    ) -> str:
        target_name = target if target.startswith('"') else _quote_qualified_ident(target)
        stage_name = _quote_ident(stage)
        key_names = {column.name for column in keys}
        predicate = " AND ".join(
            f"{target_name}.{_quote_ident(column.name)} = source.{_quote_ident(column.name)}"
            for column in keys
        )
        update_columns = [column for column in columns if column.name not in key_names]
        if not update_columns:
            update_columns = keys[:1]
        assignments = ", ".join(
            f"{_quote_ident(column.name)} = source.{_quote_ident(column.name)}"
            for column in update_columns
        )
        names = ", ".join(_quote_ident(column.name) for column in columns)
        source_values = ", ".join(f"source.{_quote_ident(column.name)}" for column in columns)
        return (
            f"MERGE INTO {target_name} USING {stage_name} AS source ON {predicate} "
            f"WHEN MATCHED THEN UPDATE SET {assignments} "
            f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({source_values})"
        )

    @classmethod
    def _build_source_duplicate_sql(cls, stage: str, keys: list[_TargetColumn]) -> str:
        names = ", ".join(_quote_ident(column.name) for column in keys)
        return (
            f"SELECT {names}, COUNT(*) AS {_quote_ident('__drt_count')} FROM {_quote_ident(stage)} "
            f"GROUP BY {names} HAVING COUNT(*) > 1"
        )

    @classmethod
    def _build_target_duplicate_sql(cls, target: str, stage: str, keys: list[_TargetColumn]) -> str:
        target_name = target if target.startswith('"') else _quote_qualified_ident(target)
        names = ", ".join(f"target.{_quote_ident(column.name)}" for column in keys)
        predicate = " AND ".join(
            f"target.{_quote_ident(column.name)} = source.{_quote_ident(column.name)}"
            for column in keys
        )
        return (
            f"SELECT {names}, COUNT(*) AS {_quote_ident('__drt_count')} "
            f"FROM {target_name} AS target "
            f"JOIN {_quote_ident(stage)} AS source ON {predicate} GROUP BY {names} "
            "HAVING COUNT(*) > 1"
        )

    def _load_upsert(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        config: Any,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del columns
        assert isinstance(config, RedshiftDestinationConfig)
        if config.mode == "merge":
            return self._load_merge(conn, cur, records, config, sync_options)
        result = SyncResult()
        table = self._table_ident(config)
        insert_error: Exception | None = None

        try:
            cur.execute("BEGIN")
            offset = 0
            for run_columns, run_records in self._contiguous_signature_runs(records):
                chunk_size = self._rows_per_statement(run_columns, table)
                for chunk_start in range(0, len(run_records), chunk_size):
                    chunk = run_records[chunk_start : chunk_start + chunk_size]
                    statement = self._build_insert_sql(table, run_columns, len(chunk))
                    if len(statement.encode("utf-8")) > self.STATEMENT_SIZE_BUDGET:
                        raise ValueError(
                            "Redshift INSERT statement exceeds the conservative UTF-8 "
                            f"limit of {self.STATEMENT_SIZE_BUDGET} bytes."
                        )
                    try:
                        cur.execute(statement, self._flatten_values(chunk, run_columns))
                    except Exception as exc:
                        insert_error = exc
                        if self._is_delivery_unknown(exc):
                            self._raise_delivery_unknown(conn, exc)
                        raise
                    offset += len(chunk)
            try:
                conn.commit()
            except Exception as exc:
                self._raise_delivery_unknown(conn, exc)
            result.success = offset
            return result
        except DeliveryUnknownError:
            raise
        except Exception as exc:
            try:
                conn.rollback()
            except Exception as rollback_error:
                self._raise_delivery_unknown(conn, rollback_error)
            if insert_error is not None:
                raise RuntimeError(
                    "Redshift INSERT batch failed; the transaction was rolled back and "
                    "on_error does not skip destination write failures."
                ) from exc
            raise

    def _load_merge(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        config: RedshiftDestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Stage one batch and execute parameter-free keyed MERGE statements.

        The catalog query is deliberately outside the write transaction. Once
        ``BEGIN`` succeeds, every stage insert, duplicate preflight, MERGE, and
        commit belongs to one all-or-nothing batch. A transport failure during
        that window is delivery-unknown even when it occurs before COMMIT,
        because statement bytes may have reached the warehouse.
        """
        del sync_options
        result = SyncResult()
        try:
            cur.execute("BEGIN")
            target_columns = self._describe_target(cur, config)
            normalized = self._normalize_records(records, target_columns)
            key_columns = [
                self._resolve_column(name, target_columns) for name in (config.upsert_key or [])
            ]
            if not key_columns:
                raise ValueError("Redshift merge requires a non-empty upsert_key.")
            if len({column.name for column in key_columns}) != len(key_columns):
                raise ValueError("Redshift merge upsert_key must not contain duplicate columns.")
            key_names = [column.name for column in key_columns]
            for index, record in enumerate(normalized):
                missing = [name for name in key_names if name not in record]
                if missing:
                    raise ValueError(
                        f"Redshift record {index} is missing upsert_key column(s): {missing}."
                    )
                if any(record[name] is None for name in key_names):
                    raise ValueError(
                        f"Redshift record {index} has NULL in upsert_key; keyed MERGE requires "
                        "non-NULL source keys."
                    )

            seen_keys: set[tuple[Any, ...]] = set()
            for index, record in enumerate(normalized):
                key = tuple(record[name] for name in key_names)
                try:
                    duplicate = key in seen_keys
                    seen_keys.add(key)
                except TypeError as exc:
                    raise TypeError(
                        f"Redshift record {index} has an unhashable upsert_key value."
                    ) from exc
                if duplicate:
                    raise ValueError(
                        "Redshift merge source contains duplicate upsert_key values; refusing "
                        "to issue a MERGE that could match one target row more than once."
                    )

            table = self._table_ident(config)
            target_locked = False
            for stage_index, (run_names, run_records) in enumerate(
                self._contiguous_signature_runs(normalized)
            ):
                run_columns = [self._resolve_column(name, target_columns) for name in run_names]
                stage = f"__drt_merge_stage_{stage_index}"
                cur.execute(self._build_stage_ddl(stage, run_columns))
                chunk_size = self._rows_per_stage_statement(run_columns, stage)
                for chunk_start in range(0, len(run_records), chunk_size):
                    chunk = run_records[chunk_start : chunk_start + chunk_size]
                    statement = self._build_stage_insert_sql(stage, run_columns, len(chunk))
                    if len(statement.encode("utf-8")) > self.STATEMENT_SIZE_BUDGET:
                        raise ValueError(
                            "Redshift MERGE staging statement exceeds the conservative UTF-8 "
                            f"limit of {self.STATEMENT_SIZE_BUDGET} bytes."
                        )
                    values = tuple(
                        value
                        for row in chunk
                        for value in (row[column.name] for column in run_columns)
                    )
                    cur.execute(statement, values)

                if not target_locked:
                    cur.execute(f"LOCK TABLE {table}")
                    target_locked = True
                cur.execute(self._build_source_duplicate_sql(stage, key_columns))
                if cur.fetchone():
                    raise ValueError(
                        "Redshift merge source contains duplicate upsert_key values; refusing "
                        "to issue MERGE."
                    )
                cur.execute(self._build_target_duplicate_sql(table, stage, key_columns))
                if cur.fetchone():
                    raise ValueError(
                        "Redshift merge target contains duplicate affected upsert_key values; "
                        "constraints are informational and cannot make this safe."
                    )
                cur.execute(self._build_merge_sql(table, stage, run_columns, key_columns))
                result.success += len(run_records)
            try:
                conn.commit()
            except Exception as exc:
                self._raise_delivery_unknown(conn, exc)
            return result
        except DeliveryUnknownError:
            raise
        except Exception as exc:
            if self._is_delivery_unknown(exc):
                self._raise_delivery_unknown(conn, exc)
            try:
                conn.rollback()
            except Exception as rollback_error:
                self._raise_delivery_unknown(conn, rollback_error)
            raise

    # BaseSqlDestination's replace/finalize hooks are deliberately unreachable:
    # SyncConfig rejects those shapes for Redshift in this slice.
    def _load_replace_swap(self, *args: Any, **kwargs: Any) -> SyncResult:
        raise NotImplementedError("Redshift replace is not supported")

    def _load_replace(self, *args: Any, **kwargs: Any) -> SyncResult:
        raise NotImplementedError("Redshift replace is not supported")

    def _shadow_name(self, table: str) -> str:
        raise NotImplementedError(f"Redshift shadow tables are not supported: {table}")

    def _connect(self, config: RedshiftDestinationConfig) -> Any:
        """Create a driver connection, importing the optional driver lazily."""
        try:
            import redshift_connector
        except ImportError as exc:
            raise ImportError(
                "Redshift destination support requires: pip install 'drt-core[redshift]'"
            ) from exc

        connect_kwargs: dict[str, Any] = {
            "host": config.host,
            "port": config.port,
            "database": config.database,
            "user": config.user,
            "ssl": True,
            "sslmode": config.sslmode,
        }
        if config.auth == "password":
            connect_kwargs["password"] = resolve_env(None, config.password_env)
        else:
            connect_kwargs.update(
                {
                    "iam": True,
                    "region": config.region,
                    "db_user": config.user,
                }
            )
            if config.cluster_identifier:
                connect_kwargs["cluster_identifier"] = config.cluster_identifier
            else:
                connect_kwargs.update(
                    {
                        "is_serverless": True,
                        "serverless_work_group": config.workgroup_name,
                    }
                )
        return redshift_connector.connect(**connect_kwargs)


__all__ = [
    "RedshiftDestination",
    "redshift_quote_ident",
    "redshift_quote_ident_part",
]
