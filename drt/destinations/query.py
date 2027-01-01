"""Query destination databases for test validation and lookups."""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Mapping
from decimal import Decimal
from typing import Any, cast

from drt.config.models import (
    BigQueryDestinationConfig,
    ClickHouseDestinationConfig,
    DatabricksDestinationConfig,
    DestinationConfig,
    DuckDBDestinationConfig,
    MySQLDestinationConfig,
    PostgresDestinationConfig,
    SnowflakeDestinationConfig,
    SQLServerDestinationConfig,
)
from drt.connectors.registry import get_destination
from drt.destinations.base import QueryableDestination
from drt.destinations.sql_utils import double_quote_ident, double_quote_ident_part

# ``QueryableDestination`` covers validation queries, not the keyed read-back
# used by ``drt run --dry-run --diff`` and ``drt plan``. Keep this allowlist
# beside the actual ``fetch_rows_by_keys`` dispatch so documentation cannot
# mistake ClickHouse's full-scan fallback for keyed read-back.
_KEYED_READBACK_CONFIG_TYPES = (
    PostgresDestinationConfig,
    MySQLDestinationConfig,
    SnowflakeDestinationConfig,
    DatabricksDestinationConfig,
    DuckDBDestinationConfig,
    SQLServerDestinationConfig,
    BigQueryDestinationConfig,
)

_BIGQUERY_MAX_QUERY_PARAMETERS = 10_000
# Fixed guard for the one BigQuery query used by merge plans. This is a
# documented safety limit, not a user-configurable destination setting.
_BIGQUERY_PLAN_MAX_BYTES_BILLED = 1_073_741_824  # 1 GiB
# A plan must use one target-read query.  This is deliberately below the
# parameter ceiling because a large OR predicate is still a potentially broad
# table scan even when it fits within BigQuery's parameter limit.
_BIGQUERY_MAX_PLAN_KEYS = 1_000
_BIGQUERY_EXACT_KEY_TYPES: dict[str, type[Any] | tuple[type[Any], ...]] = {
    "BOOL": bool,
    "BOOLEAN": bool,
    "BYTES": bytes,
    "DATE": dt.date,
    "DATETIME": dt.datetime,
    "FLOAT64": float,
    "FLOAT": float,
    "INT64": int,
    "INTEGER": int,
    "NUMERIC": Decimal,
    "BIGNUMERIC": Decimal,
    "STRING": str,
    "TIME": dt.time,
    "TIMESTAMP": dt.datetime,
}
_BIGQUERY_CANONICAL_TYPES = {"BOOLEAN": "BOOL", "FLOAT": "FLOAT64", "INTEGER": "INT64"}


def supports_keyed_readback(config: DestinationConfig) -> bool:
    """Return whether the dry-run diff path can fetch rows by key.

    This is deliberately independent of :class:`QueryableDestination`: keyed
    plan reads are bounded, internally constructed SELECTs, while that
    capability also exposes arbitrary validation-query execution to ``drt
    test``.
    """
    return isinstance(config, _KEYED_READBACK_CONFIG_TYPES)


class DuckDBReadBackUnavailable(ValueError):
    """A DuckDB result needs an optional conversion dependency that is absent."""


def _queryable_destination(config: DestinationConfig) -> QueryableDestination | None:
    """Return the destination instance for ``config`` if it implements
    ``QueryableDestination`` (#469), else ``None``.

    Dispatches structurally on the destination class via
    ``QueryableDestination`` — an ``isinstance()`` capability check on a
    Protocol, not a hardcoded config-class tuple. A new SQL destination
    gains ``drt test``'s validation-query capability by implementing
    ``get_table_name`` / ``execute_test_query`` on itself; this file needs
    no edit for that. This does **not** by itself make the destination
    fully "queryable" in every sense the name might suggest — see
    ``QueryableDestination``'s docstring for what it does and doesn't cover
    (``compute_diff()``'s true-diff path and ``--store-failures`` need
    ``fetch_rows``/``fetch_rows_by_keys``/``fetch_failing_rows`` below,
    which are separate, still config-class-dispatched capabilities that
    both already degrade gracefully — not crash — for an unsupported type).
    Instantiation (``get_destination``) is a cheap, side-effect-free no-arg
    constructor for every current destination — no connection is opened
    here.
    """
    dest = get_destination(config)
    return dest if isinstance(dest, QueryableDestination) else None


def is_queryable(config: DestinationConfig) -> bool:
    """Return True if we can run validation queries against this destination."""
    return _queryable_destination(config) is not None


def get_table_name(config: DestinationConfig) -> str:
    """Extract the target table name from a DB destination config."""
    dest = _queryable_destination(config)
    if dest is None:
        raise TypeError(f"Cannot get table name from {type(config).__name__}")
    return dest.get_table_name(config)


def execute_test_query(config: DestinationConfig, query: str) -> int:
    """Execute a query against a DB destination and return a single int."""
    dest = _queryable_destination(config)
    if dest is None:
        raise TypeError(f"Cannot query {type(config).__name__}")
    return dest.execute_test_query(config, query)


def _duckdb_diff_key_type_error(column: str, column_type: str) -> str | None:
    """Return a clear validation error for a key the diff cannot compare exactly."""
    from drt.destinations.duckdb_types import (
        duckdb_diff_kind,
        duckdb_key_type_supported,
        is_nested_container_type,
    )

    normalized = " ".join(column_type.upper().split())
    if is_nested_container_type(normalized):
        return (
            f"DuckDB destination read-back key column {column!r} has unsupported "
            f"{column_type} type; nested container columns are not supported by diff or plan."
        )
    base = normalized.split("(", 1)[0].strip()
    if base == "JSON":
        return None
    if duckdb_key_type_supported(column_type):
        return None
    if duckdb_diff_kind(column_type) == "varchar":
        return (
            f"DuckDB destination read-back key column {column!r} has unsupported "
            f"{column_type} type; VARCHAR key columns are not supported by diff or plan."
        )
    if base in {"VARCHAR", "CHAR", "BPCHAR", "TEXT", "STRING"}:
        return (
            f"DuckDB destination read-back key column {column!r} has unsupported "
            f"{column_type} type; VARCHAR key columns are not supported by diff or plan."
        )
    return (
        f"DuckDB destination read-back key column {column!r} has unsupported {column_type} "
        "type; diff keys support only exact integer, DECIMAL, BOOLEAN, DATE, TIME, UUID, "
        "BLOB, and timestamp columns."
    )


def _duckdb_varchar_key_has_binary_collation(conn: Any, schema: str, table: str) -> bool:
    """Return whether a VARCHAR key is provably using DuckDB's binary collation.

    DuckDB's column metadata exposes the logical VARCHAR type but not its
    collation. The persisted CREATE TABLE SQL does expose explicit COLLATE
    clauses. We fail closed for any such clause (even on a non-key column).
    A non-empty connection default is also refused.
    """
    setting = conn.execute("SELECT current_setting('default_collation')").fetchone()
    if setting and str(setting[0] or "").strip():
        return False

    result = conn.execute(
        """SELECT sql
        FROM duckdb_tables()
        WHERE database_name = current_database()
          AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)""",
        [schema, table],
    ).fetchone()
    return (
        result is not None and result[0] is not None and not _sql_has_collate_clause(str(result[0]))
    )


def _sql_has_collate_clause(sql: str) -> bool:
    """Return whether DuckDB's own tokenizer sees a COLLATE keyword in *sql*."""
    import duckdb

    # Token offsets are byte offsets. Identifiers, literals and comments get
    # their own token types, so only a real keyword can match.
    data = sql.encode()
    return any(
        kind == duckdb.token_type.keyword
        and re.match(rb"collate(?![A-Za-z0-9_$])", data[offset:], re.IGNORECASE) is not None
        for offset, kind in duckdb.tokenize(sql)
    )


def validate_read_back_keys(config: DestinationConfig, key_cols: list[str]) -> list[str]:
    """Validate and resolve columns used to read destination keys.

    DuckDB's JSON values are deliberately not supported as diff keys: their
    Python representation is not a stable key contract, and binding them in
    a keyed read is needlessly dialect-specific.  Return the catalog spelling
    so callers can use the same resolved names for the read.
    """
    if not isinstance(config, DuckDBDestinationConfig):
        return key_cols

    from drt.destinations.duckdb import (
        DuckDBDestination,
        _require_matching_merge_constraint,
        _table_parts,
    )
    from drt.destinations.duckdb_types import duckdb_diff_kind

    conn = DuckDBDestination._connect_read_only(config)
    try:
        schema, table = _table_parts(config.table)
        view_result = conn.execute(
            """SELECT schema_name, view_name
            FROM duckdb_views()
            WHERE NOT internal
              AND lower(schema_name) = lower(?) AND lower(view_name) = lower(?)""",
            [schema, table],
        )
        if view_result.fetchall():
            raise ValueError(
                f"DuckDB destination target {config.table!r} is a view; keyed read-back "
                "diff is not available because views cannot carry PRIMARY KEY or UNIQUE "
                "constraints and merge cannot target a view."
            )
        result = conn.execute(f"SELECT * FROM {get_table_name(config)} LIMIT 0")
        description = result.description
        columns = [str(item[0]) for item in description]
        resolved: list[str] = []
        for key in key_cols:
            if key in columns:
                actual = key
            else:
                matches = [column for column in columns if column.lower() == key.lower()]
                if len(matches) > 1:
                    raise ValueError(
                        f"DuckDB destination read-back key column {key!r} is ambiguous; "
                        f"it matches catalog columns {matches!r}. Use the exact column name."
                    )
                if not matches:
                    raise ValueError(
                        f"DuckDB destination read-back key column {key!r} is not present "
                        "in the target table."
                    )
                actual = matches[0]
            position = columns.index(actual)
            column_type = (
                str(description[position][1]).upper()
                if len(description[position]) > 1
                else "unknown"
            )
            type_error = _duckdb_diff_key_type_error(actual, column_type)
            if type_error:
                raise ValueError(type_error)
            if duckdb_diff_kind(
                column_type
            ) == "varchar" and not _duckdb_varchar_key_has_binary_collation(conn, schema, table):
                raise ValueError(
                    f"DuckDB destination read-back key column {actual!r} has unsupported "
                    f"{column_type} type; VARCHAR key columns are not supported by diff or "
                    "plan when an explicit or non-binary collation is present."
                )
            if column_type.split("(", 1)[0].strip() == "JSON":
                raise ValueError(
                    f"DuckDB destination read-back key column {actual!r} has JSON type; "
                    "JSON-typed columns cannot be used as upsert_key or read-back keys."
                )
            if actual in resolved:
                raise ValueError(
                    f"DuckDB destination read-back upsert_key {key_cols!r} contains duplicate "
                    f"logical column {actual!r}."
                )
            resolved.append(actual)
        table_result = conn.execute(
            """SELECT schema_name, table_name
            FROM duckdb_tables()
            WHERE lower(schema_name) = lower(?) AND lower(table_name) = lower(?)""",
            [schema, table],
        )
        table_matches = table_result.fetchall()
        if len(table_matches) == 1:
            actual_schema, actual_table = (str(value) for value in table_matches[0])
            constraints = conn.execute(
                """SELECT constraint_type, constraint_column_names
                FROM duckdb_constraints() WHERE schema_name = ? AND table_name = ?""",
                [actual_schema, actual_table],
            ).fetchall()
            _require_matching_merge_constraint(key_cols, resolved, config.table, constraints)
        return resolved
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# fetch_failing_rows — capped row sample for `drt test --store-failures` (#779)
# ---------------------------------------------------------------------------


def fetch_failing_rows(config: DestinationConfig, query: str, limit: int) -> list[dict[str, Any]]:
    """Run *query* (the failing-rows SELECT from ``build_failing_rows_query``)
    and return up to *limit* rows as dicts.

    Same ``_connect()`` per connector as :func:`execute_test_query` — no new
    connection/execution path. Unlike :func:`fetch_rows` (used by
    ``destination_lookup``, which already knows its select columns), the
    caller here can't know the columns of arbitrary result rows in advance, so
    columns are introspected from cursor metadata — the same
    ``[desc[0] for desc in cur.description]`` (``result.column_names`` for
    ClickHouse) pattern every source connector already uses in its own
    ``extract()``. The cap is applied in SQL (``LIMIT``, on an internally
    built integer — no injection surface) rather than fetched-then-sliced, so
    a broad failing-rows query never pulls more than *limit* rows over the
    wire.
    """
    capped = (
        f"SELECT TOP {int(limit)} * FROM ({query}) AS _drt_sample"
        if isinstance(config, SQLServerDestinationConfig)
        else f"SELECT * FROM ({query}) AS _drt_sample LIMIT {int(limit)}"
    )
    if isinstance(config, PostgresDestinationConfig):
        return _fetch_failing_rows_postgres(config, capped)
    if isinstance(config, MySQLDestinationConfig):
        return _fetch_failing_rows_mysql(config, capped)
    if isinstance(config, ClickHouseDestinationConfig):
        return _fetch_failing_rows_clickhouse(config, capped)
    if isinstance(config, SnowflakeDestinationConfig):
        return _fetch_failing_rows_snowflake(config, capped)
    if isinstance(config, SQLServerDestinationConfig):
        return _fetch_failing_rows_sqlserver(config, capped)
    raise TypeError(f"Cannot fetch rows from {type(config).__name__}")


def _fetch_failing_rows_postgres(
    config: PostgresDestinationConfig, query: str
) -> list[dict[str, Any]]:
    from drt.destinations.postgres import PostgresDestination

    conn = PostgresDestination._connect(config)
    try:
        cur = conn.cursor()
        cur.execute(query)
        columns = [desc[0] for desc in cur.description]
        return [dict(zip(columns, row)) for row in cur.fetchall()]
    finally:
        conn.close()


def _fetch_failing_rows_mysql(config: MySQLDestinationConfig, query: str) -> list[dict[str, Any]]:
    from drt.destinations.mysql import MySQLDestination

    conn = MySQLDestination._connect(config)
    try:
        cur = conn.cursor()
        cur.execute(query)
        columns = [desc[0] for desc in cur.description]
        rows = cur.fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            if isinstance(row, dict):
                result.append(dict(row))
            else:
                result.append(dict(zip(columns, row)))
        return result
    finally:
        conn.close()


def _fetch_failing_rows_clickhouse(
    config: ClickHouseDestinationConfig, query: str
) -> list[dict[str, Any]]:
    from drt.destinations.clickhouse import ClickHouseDestination

    client = ClickHouseDestination._connect(config)
    try:
        result = client.query(query)
        columns = result.column_names
        return [dict(zip(columns, row)) for row in result.result_rows]
    finally:
        client.close()


def _fetch_failing_rows_snowflake(
    config: SnowflakeDestinationConfig, query: str
) -> list[dict[str, Any]]:
    from drt.destinations.snowflake import SnowflakeDestination

    conn = SnowflakeDestination()._connect(config)
    try:
        with conn.cursor() as cur:
            cur.execute(query)
            columns = [desc[0] for desc in cur.description]
            return [dict(zip(columns, row)) for row in cur.fetchall()]
    finally:
        conn.close()


def _fetch_failing_rows_sqlserver(
    config: SQLServerDestinationConfig, query: str
) -> list[dict[str, Any]]:
    from drt.destinations.sqlserver import SQLServerDestination

    conn = SQLServerDestination._connect(config)
    try:
        cur = conn.cursor()
        cur.execute(query)
        columns = [desc[0] for desc in cur.description]
        return [dict(zip(columns, row)) for row in cur.fetchall()]
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# fetch_rows — multi-row SELECT for destination_lookup
# ---------------------------------------------------------------------------


def fetch_rows(
    config: DestinationConfig,
    query: str,
    columns: list[str],
    field_hint: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Execute a SELECT against a DB destination and return rows as dicts.

    ``field_hint`` (optional, only consulted when ``columns`` is empty) is
    the caller's own expected column-name casing — the *full* source record
    field set, not just ``upsert_key`` (#1064: a non-key column can suffer
    the identical collapse if its casing goes unreconciled too) — used by
    dialects whose driver doesn't round-trip a column's configured case
    (Snowflake folds unquoted identifiers to uppercase; live-verified MySQL
    does not, #1064, so it passes ``columns`` explicitly instead and never
    reaches this path). Reconciled case-insensitively per column rather than
    a blanket transform in either direction, so a sync genuinely configured
    with uppercase field names (e.g. ``upsert_key: ["ID"]``, itself
    Snowflake-native) is not corrupted just as much as an unreconciled
    uppercase would corrupt the common lowercase case (#1062-followup,
    caught in review across two passes).
    """
    if isinstance(config, PostgresDestinationConfig):
        return _fetch_rows_postgres(config, query, columns)
    if isinstance(config, MySQLDestinationConfig):
        return _fetch_rows_mysql(config, query, columns)
    if isinstance(config, ClickHouseDestinationConfig):
        return _fetch_rows_clickhouse(config, query, columns)
    if isinstance(config, SnowflakeDestinationConfig):
        return _fetch_rows_snowflake(config, query, columns, field_hint)
    if isinstance(config, DatabricksDestinationConfig):
        return _fetch_rows_databricks(config, query, columns)
    if isinstance(config, DuckDBDestinationConfig):
        return _fetch_rows_duckdb(config, query, columns, field_hint)
    if isinstance(config, SQLServerDestinationConfig):
        return _fetch_rows_sqlserver(config, query, columns)
    raise TypeError(f"Cannot fetch rows from {type(config).__name__}")


def _reconcile_column_case(metadata_names: list[str], field_hint: list[str] | None) -> list[str]:
    """Map ``metadata_names`` (e.g. Snowflake's uppercase-folded columns)
    onto ``field_hint``'s casing wherever a case-insensitive match exists,
    falling back to lowercase for the rest (the common, non-hinted case)."""
    hint_by_lower = {c.lower(): c for c in field_hint} if field_hint else {}
    resolved = [hint_by_lower.get(name.lower(), name.lower()) for name in metadata_names]
    collisions = sorted({name for name in resolved if resolved.count(name) > 1})
    if collisions:
        raise ValueError(
            f"destination columns are ambiguous after case-insensitive matching: {collisions}"
        )
    return resolved


def _fetch_rows_postgres(
    config: PostgresDestinationConfig,
    query: str,
    columns: list[str],
) -> list[dict[str, Any]]:
    from drt.destinations.postgres import PostgresDestination

    conn = PostgresDestination._connect(config)
    try:
        cur = conn.cursor()
        cur.execute(query)
        cols = columns or [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        conn.close()


def _fetch_rows_mysql(
    config: MySQLDestinationConfig,
    query: str,
    columns: list[str],
) -> list[dict[str, Any]]:
    from drt.destinations.mysql import MySQLDestination

    conn = MySQLDestination._connect(config)
    try:
        cur = conn.cursor()
        cur.execute(query)
        cols = columns or [d[0] for d in cur.description]
        rows = cur.fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            if isinstance(row, dict):
                result.append({c: row[c] for c in cols})
            else:
                result.append(dict(zip(cols, row)))
        return result
    finally:
        conn.close()


def _fetch_rows_clickhouse(
    config: ClickHouseDestinationConfig,
    query: str,
    columns: list[str],
) -> list[dict[str, Any]]:
    from drt.destinations.clickhouse import ClickHouseDestination

    client = ClickHouseDestination._connect(config)
    try:
        result = client.query(query)
        cols = columns or list(result.column_names)
        return [dict(zip(cols, row)) for row in result.result_rows]
    finally:
        client.close()


def _fetch_rows_snowflake(
    config: SnowflakeDestinationConfig,
    query: str,
    columns: list[str],
    field_hint: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Snowflake leg.

    ``columns`` empty means the replace-mode full-table scan (caught in
    review, #1062-followup, then refined across a second pass, then widened
    to non-key fields per #1064): Snowflake's cursor metadata reports
    unquoted columns in their stored UPPERCASE form, but source record
    fields are conventionally lowercase — unreconciled, ``compute_diff()``'s
    key lookups and its ``changed_fields()`` comparison would both see
    ``None`` for every column and either collapse rows into one keyless
    entry (key columns) or misreport every row as changed (non-key columns).
    A blanket lowercase fold fixes the common case but corrupts the opposite
    one (a sync genuinely configured with uppercase field names, itself
    Snowflake-native) — ``field_hint`` (the caller's full set of known
    source record field names, not just ``upsert_key``) lets
    ``_reconcile_column_case`` match case-insensitively and prefer the
    caller's actual casing per column, falling back to lowercase only for
    columns it has no hint for.
    """
    from drt.destinations.snowflake import SnowflakeDestination

    conn = SnowflakeDestination._connect(config)
    try:
        with conn.cursor() as cur:
            cur.execute(query)
            cols = columns or _reconcile_column_case([d[0] for d in cur.description], field_hint)
            return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        conn.close()


def _fetch_rows_databricks(
    config: DatabricksDestinationConfig,
    query: str,
    columns: list[str],
) -> list[dict[str, Any]]:
    """Databricks leg.

    ``columns`` is empty for the replace-mode full-table scan
    (``compute_diff()`` passes ``columns=[]`` there — it doesn't know the
    destination's column set ahead of the query). Falling back to
    ``dict(zip([], row))`` would collapse every row to ``{}`` (caught in
    review, #1060); derive real names from the cursor's own ``description``
    instead. The other SQL dialects apply the same fallback (#1062).
    """
    from drt.destinations.databricks import DatabricksDestination

    conn = DatabricksDestination._connect(config)
    try:
        with conn.cursor() as cur:
            cur.execute(query)
            cols = columns or [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        conn.close()


class _DuckDBRows(list[dict[str, Any]]):
    """Rows plus DuckDB result metadata used by the diff engine."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        column_types: dict[str, str],
        column_type_objects: dict[str, Any],
    ) -> None:
        super().__init__(rows)
        self.column_types = column_types
        self.column_type_objects = column_type_objects


def _fetch_rows_duckdb(
    config: DuckDBDestinationConfig,
    query: str,
    columns: list[str],
    field_hint: list[str] | None = None,
) -> list[dict[str, Any]]:
    """DuckDB leg — read target rows through an existing read-only file handle."""
    from drt.destinations.duckdb import DuckDBDestination

    conn = DuckDBDestination._connect_read_only(config)
    try:
        result = conn.execute(query)
        metadata_columns = [str(description[0]) for description in result.description]
        cols = columns or _reconcile_column_case(metadata_columns, field_hint)
        rows = _normalize_duckdb_rows(_duckdb_fetchall(result), cols, result.description)
        return rows
    finally:
        conn.close()


def _duckdb_fetchall(result: Any) -> list[tuple[Any, ...]]:
    try:
        return cast(list[tuple[Any, ...]], result.fetchall())
    except Exception as exc:
        if "pytz" in str(exc).casefold():
            raise DuckDBReadBackUnavailable(
                "DuckDB TIMESTAMPTZ read-back is unavailable without optional pytz; "
                "install drt-core[duckdb]."
            ) from None
        raise


def _fetch_rows_sqlserver(
    config: SQLServerDestinationConfig,
    query: str,
    columns: list[str],
) -> list[dict[str, Any]]:
    from drt.destinations.sqlserver import SQLServerDestination

    conn = SQLServerDestination._connect(config)
    try:
        cur = conn.cursor()
        cur.execute(query)
        cols = columns or [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        conn.close()


def _normalize_duckdb_rows(
    rows: list[tuple[Any, ...]], columns: list[str], description: Any
) -> _DuckDBRows:
    """Return rows and catalog types from a DuckDB result."""
    column_types = {
        columns[position]: str(description[position][1]).upper()
        for position in range(len(columns))
        if position < len(description) and len(description[position]) > 1
    }
    column_type_objects = {
        columns[position]: description[position][1]
        for position in range(len(columns))
        if position < len(description) and len(description[position]) > 1
    }
    return _DuckDBRows(
        [dict(zip(columns, row)) for row in rows],
        column_types,
        column_type_objects,
    )


# ---------------------------------------------------------------------------
# fetch_rows_by_keys — parameterized keyed batched SELECT (#470)
# ---------------------------------------------------------------------------


def _in_placeholder(n_keys: int, n_cols: int) -> str:
    """Build an explicit ``%s``-placeholder body for an ``IN (…)`` clause.

    Single key column -> ``%s, %s, …`` (one per key).
    Composite key     -> ``(%s, %s), (%s, %s), …`` (one row-tuple per key).
    """
    if n_cols == 1:
        return ", ".join(["%s"] * n_keys)
    row = "(" + ", ".join(["%s"] * n_cols) + ")"
    return ", ".join([row] * n_keys)


def _flatten_key_params(key_tuples: list[tuple[Any, ...]]) -> list[Any]:
    """Flatten key tuples into a flat, positional ``%s`` params list."""
    return [v for key in key_tuples for v in key]


def _chunks(seq: list[tuple[Any, ...]], size: int) -> list[list[tuple[Any, ...]]]:
    if size <= 0:
        raise ValueError("keyed read batch_size must be positive")
    return [seq[i : i + size] for i in range(0, len(seq), size)]


def _bigquery_identifier(kind: str, value: str) -> str:
    """Validate one identifier before putting it in a read-only query."""
    if not value or any(char in {"`", "\\"} or ord(char) < 32 for char in value):
        raise ValueError(f"Invalid BigQuery {kind} identifier: {value!r}")
    return value


def _bigquery_field_type(field: Any, column: str) -> str:
    """Return the exact scalar type usable for a keyed BigQuery parameter."""
    field_type = str(getattr(field, "field_type", "")).upper()
    mode = str(getattr(field, "mode", "NULLABLE")).upper()
    if mode == "REPEATED" or field_type in {"ARRAY", "RECORD", "STRUCT", "JSON", "GEOGRAPHY"}:
        raise ValueError(
            f"BigQuery destination read-back key column {column!r} has unsupported "
            f"{field_type or 'unknown'} type; keyed diff requires an exact scalar type."
        )
    if field_type not in _BIGQUERY_EXACT_KEY_TYPES:
        raise ValueError(
            f"BigQuery destination read-back key column {column!r} has unsupported "
            f"{field_type or 'unknown'} type; keyed diff requires an exact scalar type."
        )
    return _BIGQUERY_CANONICAL_TYPES.get(field_type, field_type)


def _bigquery_value_matches_type(value: Any, field_type: str) -> bool:
    """Reject Python values that BigQuery would coerce before comparison."""
    if field_type in {"DATE"}:
        return type(value) is dt.date
    if field_type == "DATETIME":
        return type(value) is dt.datetime and value.tzinfo is None
    if field_type == "TIMESTAMP":
        return type(value) is dt.datetime and value.tzinfo is not None
    expected = _BIGQUERY_EXACT_KEY_TYPES[field_type]
    return type(value) is expected if isinstance(expected, type) else type(value) in expected


def _bigquery_key_schema(
    client: Any,
    config: BigQueryDestinationConfig,
    key_cols: list[str],
) -> tuple[list[str], list[str]]:
    """Resolve key casing and prove each key has an exact scalar type."""
    table_id = ".".join(
        _bigquery_identifier(kind, value)
        for kind, value in (
            ("project", config.project),
            ("dataset", config.dataset),
            ("table", config.table),
        )
    )
    table = client.get_table(table_id)
    fields = list(table.schema)
    resolved: list[str] = []
    types: list[str] = []
    for key in key_cols:
        matches = [field for field in fields if str(field.name).lower() == key.lower()]
        if len(matches) != 1:
            detail = "not present" if not matches else "ambiguous"
            raise ValueError(
                f"BigQuery destination read-back key column {key!r} is {detail} in "
                f"target table {config.table!r}."
            )
        actual = str(matches[0].name)
        if actual.casefold() in {column.casefold() for column in resolved}:
            raise ValueError(
                f"BigQuery destination read-back upsert_key {key_cols!r} contains duplicate "
                f"logical column {actual!r}."
            )
        resolved.append(actual)
        field_type = _bigquery_field_type(matches[0], actual)
        if field_type == "STRING":
            _bigquery_validate_string_key_collation(table, matches[0], actual)
        types.append(field_type)
    return resolved, types


def _bigquery_validate_string_key_collation(table: Any, field: Any, column: str) -> None:
    """Require a provably binary/default BigQuery STRING key collation.

    BigQuery represents the default collation as an absent/``None`` value and
    the explicit default as an empty string.  The Python client versions in
    use retain these API fields in ``_properties`` but do not all expose public
    getters, so support both forms. A column collation overrides the table
    default, so an explicit empty column collation is safe even when the table
    has a non-default default. Missing metadata is unsafe: without both values
    we cannot know the equality semantics used by the target read.
    """
    missing = object()

    def metadata(obj: Any, public_name: str, api_name: str) -> Any:
        value = getattr(obj, public_name, missing)
        if value is not missing:
            return value
        properties = getattr(obj, "_properties", missing)
        if isinstance(properties, Mapping):
            return properties.get(api_name, missing)
        return missing

    try:
        column_collation = metadata(field, "collation", "collation")
        table_collation = metadata(table, "default_collation", "defaultCollation")
    except Exception as exc:
        raise ValueError(
            f"BigQuery destination read-back could not determine collation metadata "
            f"for STRING key column {column!r}."
        ) from exc
    if column_collation is missing or table_collation is missing:
        raise ValueError(
            f"BigQuery destination read-back could not determine collation metadata "
            f"for STRING key column {column!r}; diff and plan are unavailable."
        )
    effective = table_collation if column_collation is None else column_collation
    if not isinstance(effective, str):
        raise ValueError(
            f"BigQuery destination read-back could not determine collation metadata "
            f"for STRING key column {column!r}; diff and plan are unavailable."
        )
    if effective:
        raise ValueError(
            f"BigQuery destination read-back STRING key column {column!r} uses "
            f"non-default collation {effective!r}; diff and plan are unavailable."
        )


def _bigquery_rows(result: Any, columns: list[str]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for row in result:
        if isinstance(row, Mapping):
            rows.append({column: row[column] for column in columns})
            continue
        items = getattr(row, "items", None)
        if callable(items):
            values = dict(items())
            rows.append({column: values[column] for column in columns})
            continue
        rows.append(dict(zip(columns, row)))
    return rows


def _bigquery_plan_bytes_limit_error(error: Exception) -> ValueError | None:
    """Turn BigQuery's bytes-billed rejection into an unavailable-plan reason."""
    message = str(error).casefold()
    if "bytes billed" not in message or not ("exceed" in message or "limit" in message):
        return None
    return ValueError(
        "BigQuery plan is unavailable because the target read exceeded the fixed "
        "maximum_bytes_billed limit of 1 GiB (1,073,741,824 bytes)."
    )


def _fetch_rows_by_keys_bigquery(
    config: BigQueryDestinationConfig,
    key_cols: list[str],
    key_tuples: list[tuple[Any, ...]],
    columns: list[str],
) -> list[dict[str, Any]]:
    """Read matching BigQuery rows with one bounded, named-parameter query.

    Plans allow at most 1,000 distinct source keys in this one query, with
    BigQuery's 10,000 total-parameter limit additionally bounding composite
    keys. Larger plans are unavailable before a target read is issued. This
    path emits one SELECT job only; it never creates a staging table or issues
    DML.
    """
    from google.cloud import bigquery  # type: ignore[import-untyped]

    from drt.destinations.bigquery import BigQueryDestination

    if not columns:
        raise ValueError("BigQuery keyed read requires at least one projected column")
    if not key_cols:
        raise ValueError("BigQuery keyed read requires at least one key column")
    if any(len(key) != len(key_cols) for key in key_tuples):
        raise ValueError("BigQuery keyed read received a key with the wrong number of columns")
    if len(key_tuples) > _BIGQUERY_MAX_PLAN_KEYS:
        raise ValueError(
            "BigQuery target read-back is unavailable for plans with more than "
            f"{_BIGQUERY_MAX_PLAN_KEYS} distinct keys; refusing to issue multiple target reads."
        )
    if len(key_cols) > _BIGQUERY_MAX_QUERY_PARAMETERS:
        raise ValueError("BigQuery keyed read has too many key columns for query parameters")
    if len(key_tuples) * len(key_cols) > _BIGQUERY_MAX_QUERY_PARAMETERS:
        raise ValueError(
            "BigQuery target read-back is unavailable because the key set exceeds "
            "the single-query parameter limit."
        )

    client = BigQueryDestination()._build_client(config)
    resolved_keys, key_types = _bigquery_key_schema(client, config, key_cols)
    for key in key_tuples:
        for value, field_type, column in zip(key, key_types, resolved_keys):
            if value is None:
                raise ValueError(
                    f"BigQuery destination read-back key column {column!r} is NULL; "
                    "key comparison is ambiguous."
                )
            if not _bigquery_value_matches_type(value, field_type):
                raise ValueError(
                    f"BigQuery destination read-back key column {column!r} received "
                    f"{type(value).__name__}, not an exact {field_type} value."
                )

    quoted_columns = ", ".join(
        f"{BigQueryDestination()._quote_column(column)} AS "
        f"{BigQueryDestination()._quote_column(column)}"
        for column in columns
    )
    table_id = ".".join(
        _bigquery_identifier(kind, value)
        for kind, value in (
            ("project", config.project),
            ("dataset", config.dataset),
            ("table", config.table),
        )
    )
    predicates: list[str] = []
    parameters: list[Any] = []
    for row_index, key in enumerate(key_tuples):
        terms: list[str] = []
        for column_index, (column, field_type, value) in enumerate(
            zip(resolved_keys, key_types, key)
        ):
            name = f"drt_key_{row_index}_{column_index}"
            terms.append(f"{BigQueryDestination()._quote_column(column)} = @{name}")
            parameters.append(bigquery.ScalarQueryParameter(name, field_type, value))
        predicates.append(" AND ".join(terms))
    query = f"SELECT {quoted_columns} FROM `{table_id}` WHERE ({' OR '.join(predicates)})"
    job_config = bigquery.QueryJobConfig(
        query_parameters=parameters,
        maximum_bytes_billed=_BIGQUERY_PLAN_MAX_BYTES_BILLED,
        use_legacy_sql=False,
    )
    try:
        job = client.query(query, job_config=job_config)
        result = _bigquery_rows(job.result(), columns)
    except Exception as error:
        bytes_limit_error = _bigquery_plan_bytes_limit_error(error)
        if bytes_limit_error is not None:
            raise bytes_limit_error from error
        raise

    for row in result:
        for column, field_type in zip(resolved_keys, key_types):
            value = row.get(column)
            if value is None or not _bigquery_value_matches_type(value, field_type):
                raise ValueError(
                    f"BigQuery destination read-back returned an ambiguous key in column "
                    f"{column!r}; NULL and non-exact key values are not comparable."
                )
    seen: set[tuple[Any, ...]] = set()
    for row in result:
        key = tuple(row[column] for column in resolved_keys)
        if key in seen:
            raise ValueError(
                "BigQuery destination read-back returned multiple rows for one key; "
                "merge planning is ambiguous."
            )
        seen.add(key)
    return result


def fetch_rows_by_keys(
    config: DestinationConfig,
    key_cols: list[str],
    key_tuples: list[tuple[Any, ...]],
    columns: list[str],
    batch_size: int = 1000,
) -> list[dict[str, Any]]:
    """Fetch only rows whose key columns match ``key_tuples``.

    Runs ``SELECT <columns> FROM <table> WHERE <key> IN (…)`` in bounded
    batches, executed **parameterized** (``%s`` placeholders + a positional
    params list) so key values are never embedded into the SQL text. Returns
    the same ``list[dict]`` shape as :func:`fetch_rows`, keyed by the explicit
    ``columns``.

    Supported for Postgres / MySQL / Snowflake / Databricks / DuckDB / SQL Server /
    BigQuery.
    ClickHouse uses a
    different paramstyle (``client.query`` in ``_fetch_rows_clickhouse``) and is
    unsupported here — a :class:`NotImplementedError` is raised so the caller
    can fall back to a full scan rather than a silently-wrong query.
    """
    if not key_tuples:
        return []
    if isinstance(config, PostgresDestinationConfig):
        return _fetch_rows_by_keys_postgres(config, key_cols, key_tuples, columns, batch_size)
    if isinstance(config, MySQLDestinationConfig):
        return _fetch_rows_by_keys_mysql(config, key_cols, key_tuples, columns, batch_size)
    if isinstance(config, SnowflakeDestinationConfig):
        return _fetch_rows_by_keys_snowflake(config, key_cols, key_tuples, columns, batch_size)
    if isinstance(config, DatabricksDestinationConfig):
        return _fetch_rows_by_keys_databricks(config, key_cols, key_tuples, columns, batch_size)
    if isinstance(config, DuckDBDestinationConfig):
        return _fetch_rows_by_keys_duckdb(config, key_cols, key_tuples, columns, batch_size)
    if isinstance(config, SQLServerDestinationConfig):
        return _fetch_rows_by_keys_sqlserver(config, key_cols, key_tuples, columns, batch_size)
    if isinstance(config, BigQueryDestinationConfig):
        if batch_size <= 0:
            raise ValueError("keyed read batch_size must be positive")
        return _fetch_rows_by_keys_bigquery(config, key_cols, key_tuples, columns)
    if isinstance(config, ClickHouseDestinationConfig):
        raise NotImplementedError(
            "fetch_rows_by_keys does not support ClickHouse "
            "(different paramstyle); caller should fall back to a full scan."
        )
    raise TypeError(f"Cannot fetch rows by keys from {type(config).__name__}")


def _fetch_rows_by_keys_postgres(
    config: PostgresDestinationConfig,
    key_cols: list[str],
    key_tuples: list[tuple[Any, ...]],
    columns: list[str],
    batch_size: int,
) -> list[dict[str, Any]]:
    from psycopg2 import sql as _pgsql

    from drt.destinations.postgres import PostgresDestination, _qualified_ident

    col_list = _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in columns)
    if len(key_cols) == 1:
        key_expr: Any = _pgsql.Identifier(key_cols[0])
    else:
        key_expr = _pgsql.SQL("({})").format(
            _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in key_cols)
        )

    conn = PostgresDestination._connect(config)
    try:
        cur = conn.cursor()
        result: list[dict[str, Any]] = []
        for batch in _chunks(key_tuples, batch_size):
            placeholders = _pgsql.SQL(_in_placeholder(len(batch), len(key_cols)))
            stmt = _pgsql.SQL("SELECT {cols} FROM {table} WHERE {key} IN ({ph})").format(
                cols=col_list,
                table=_qualified_ident(config.table),
                key=key_expr,
                ph=placeholders,
            )
            cur.execute(stmt, _flatten_key_params(batch))
            result.extend(dict(zip(columns, row)) for row in cur.fetchall())
        return result
    finally:
        conn.close()


def _fetch_rows_by_keys_mysql(
    config: MySQLDestinationConfig,
    key_cols: list[str],
    key_tuples: list[tuple[Any, ...]],
    columns: list[str],
    batch_size: int,
) -> list[dict[str, Any]]:
    from drt.destinations.mysql import MySQLDestination
    from drt.destinations.sql_utils import backtick_quote_ident_part

    quote = backtick_quote_ident_part
    col_list = ", ".join(quote(c) for c in columns)
    if len(key_cols) == 1:
        key_expr = quote(key_cols[0])
    else:
        key_expr = "(" + ", ".join(quote(c) for c in key_cols) + ")"
    table_q = MySQLDestination._quote_ident(config.table)

    conn = MySQLDestination._connect(config)
    try:
        cur = conn.cursor()
        result: list[dict[str, Any]] = []
        for batch in _chunks(key_tuples, batch_size):
            placeholders = _in_placeholder(len(batch), len(key_cols))
            stmt = f"SELECT {col_list} FROM {table_q} WHERE {key_expr} IN ({placeholders})"
            cur.execute(stmt, _flatten_key_params(batch))
            for row in cur.fetchall():
                if isinstance(row, dict):
                    result.append({c: row[c] for c in columns})
                else:
                    result.append(dict(zip(columns, row)))
        return result
    finally:
        conn.close()


def _fetch_rows_by_keys_snowflake(
    config: SnowflakeDestinationConfig,
    key_cols: list[str],
    key_tuples: list[tuple[Any, ...]],
    columns: list[str],
    batch_size: int,
) -> list[dict[str, Any]]:
    from drt.destinations.snowflake import SnowflakeDestination

    table_fq = get_table_name(config)
    col_list = ", ".join(columns)
    if len(key_cols) == 1:
        key_expr = key_cols[0]
    else:
        key_expr = "(" + ", ".join(key_cols) + ")"

    conn = SnowflakeDestination._connect(config)
    try:
        result: list[dict[str, Any]] = []
        with conn.cursor() as cur:
            for batch in _chunks(key_tuples, batch_size):
                placeholders = _in_placeholder(len(batch), len(key_cols))
                stmt = f"SELECT {col_list} FROM {table_fq} WHERE {key_expr} IN ({placeholders})"
                cur.execute(stmt, _flatten_key_params(batch))
                result.extend(dict(zip(columns, row)) for row in cur.fetchall())
        return result
    finally:
        conn.close()


def _fetch_rows_by_keys_databricks(
    config: DatabricksDestinationConfig,
    key_cols: list[str],
    key_tuples: list[tuple[Any, ...]],
    columns: list[str],
    batch_size: int,
) -> list[dict[str, Any]]:
    """Databricks leg.

    ``batch_size`` (default 1000, from :func:`fetch_rows_by_keys`'s generic
    signature) is capped at Databricks' 255-native-parameter-marker limit
    (caught in review, #1060 — a two-column key at 1000 rows/batch binds
    2000 markers and the query fails outright). Reuses the same
    ``_rows_per_chunk`` math every other Databricks write path chunks by;
    a smaller caller-supplied ``batch_size`` still wins.
    """
    from drt.destinations.databricks import DatabricksDestination, _rows_per_chunk

    table_fq = f"{config.catalog}.{config.schema_}.{config.table}"
    col_list = ", ".join(columns)
    effective_batch_size = min(batch_size, _rows_per_chunk(len(key_cols)))
    conn = DatabricksDestination._connect(config)
    try:
        result: list[dict[str, Any]] = []
        with conn.cursor() as cur:
            for batch in _chunks(key_tuples, effective_batch_size):
                if len(key_cols) == 1:
                    placeholders = ", ".join(["?"] * len(batch))
                    predicate = f"{key_cols[0]} IN ({placeholders})"
                else:
                    one = "(" + " AND ".join(f"{col} = ?" for col in key_cols) + ")"
                    predicate = "(" + " OR ".join([one] * len(batch)) + ")"
                stmt = f"SELECT {col_list} FROM {table_fq} WHERE {predicate}"
                cur.execute(stmt, _flatten_key_params(batch))
                result.extend(dict(zip(columns, row)) for row in cur.fetchall())
        return result
    finally:
        conn.close()


def _fetch_rows_by_keys_duckdb(
    config: DuckDBDestinationConfig,
    key_cols: list[str],
    key_tuples: list[tuple[Any, ...]],
    columns: list[str],
    batch_size: int,
) -> list[dict[str, Any]]:
    """DuckDB leg — parameterized ``?`` binds and quoted identifiers."""
    from drt.destinations.duckdb import DuckDBDestination

    table_q = double_quote_ident(config.table)
    col_list = ", ".join(double_quote_ident_part(column) for column in columns)
    if len(key_cols) == 1:
        key_expr = double_quote_ident_part(key_cols[0])
    else:
        key_expr = "(" + ", ".join(double_quote_ident_part(c) for c in key_cols) + ")"

    conn = DuckDBDestination._connect_read_only(config)
    try:
        result: list[dict[str, Any]] = []
        column_types: dict[str, str] = {}
        column_type_objects: dict[str, Any] = {}
        for batch in _chunks(key_tuples, batch_size):
            if len(key_cols) == 1:
                placeholders = ", ".join("?" for _ in batch)
            else:
                row = "(" + ", ".join("?" for _ in key_cols) + ")"
                placeholders = ", ".join(row for _ in batch)
            stmt = f"SELECT {col_list} FROM {table_q} WHERE {key_expr} IN ({placeholders})"
            query_result = conn.execute(stmt, _flatten_key_params(batch))
            rows = _normalize_duckdb_rows(
                _duckdb_fetchall(query_result), columns, query_result.description
            )
            result.extend(rows)
            column_types.update(rows.column_types)
            column_type_objects.update(rows.column_type_objects)
        return _DuckDBRows(result, column_types, column_type_objects)
    finally:
        conn.close()


def _fetch_rows_by_keys_sqlserver(
    config: SQLServerDestinationConfig,
    key_cols: list[str],
    key_tuples: list[tuple[Any, ...]],
    columns: list[str],
    batch_size: int,
) -> list[dict[str, Any]]:
    from drt.destinations.sql_utils import bracket_quote_ident_part
    from drt.destinations.sqlserver import SQLServerDestination

    quote = bracket_quote_ident_part
    col_list = ", ".join(quote(column) for column in columns)
    table_q = SQLServerDestination._table_ident(config)
    conn = SQLServerDestination._connect(config)
    try:
        cur = conn.cursor()
        result: list[dict[str, Any]] = []
        for batch in _chunks(key_tuples, min(batch_size, _rows_per_sqlserver(len(key_cols)))):
            if len(key_cols) == 1:
                predicate = f"{quote(key_cols[0])} IN ({', '.join(['%s'] * len(batch))})"
            else:
                one = " AND ".join(f"{quote(column)} = %s" for column in key_cols)
                predicate = " OR ".join(f"({one})" for _ in batch)
            cur.execute(
                f"SELECT {col_list} FROM {table_q} WHERE {predicate}",
                _flatten_key_params(batch),
            )
            result.extend(dict(zip(columns, row)) for row in cur.fetchall())
        return result
    finally:
        conn.close()


def _rows_per_sqlserver(key_width: int) -> int:
    return max(1, 2000 // max(1, key_width))


# ---------------------------------------------------------------------------
# fetch_tracked_state — read-only tracked-mirror state read (#693)
# ---------------------------------------------------------------------------

_STATE_SELECT = "SELECT key_hash, key_json FROM {} WHERE sync_name = %s"


def fetch_tracked_state(config: DestinationConfig, sync_name: str) -> dict[str, str]:
    """Read the tracked-mirror key state for *sync_name*, **read-only**.

    Returns ``{key_hash: key_json}`` — the same mapping
    ``BaseSqlDestination._finalize_mirror_tracked`` builds — so the pure
    ``_mirror_state.diff_keys`` can compute the would-be mirror DELETE set for
    ``drt run --dry-run --diff`` (#693) without touching the destination.

    Strictly a reader: it issues the dialect's existence probe and, only if the
    ``_drt_synced_keys`` table is already there, one parameterized ``SELECT``.
    It **never** emits DDL, DML, or a ``COMMIT`` — a dry run must not create the
    state table that a real run would lazily create.

    An absent state table yields ``{}``, matching the first-run baseline
    semantics of ``_finalize_mirror_tracked`` (no prior state → no deletes).

    All five SQL mirror destinations use the same Census-style state-table
    columns, but each branch deliberately reuses that dialect's own table
    location, existence probe, parameter style, and connection API. An
    unsupported config raises :class:`TypeError`; callers surface that as
    "preview unavailable", which must remain distinct from an existing state
    table containing zero rows.
    """
    if isinstance(config, PostgresDestinationConfig):
        return _fetch_tracked_state_postgres(config, sync_name)
    if isinstance(config, MySQLDestinationConfig):
        return _fetch_tracked_state_mysql(config, sync_name)
    if isinstance(config, SnowflakeDestinationConfig):
        return _fetch_tracked_state_snowflake(config, sync_name)
    if isinstance(config, ClickHouseDestinationConfig):
        return _fetch_tracked_state_clickhouse(config, sync_name)
    if isinstance(config, DatabricksDestinationConfig):
        return _fetch_tracked_state_databricks(config, sync_name)
    raise TypeError(f"Cannot fetch tracked state from {type(config).__name__}")


def _fetch_tracked_state_postgres(
    config: PostgresDestinationConfig, sync_name: str
) -> dict[str, str]:
    """Postgres leg — mirrors ``PostgresDestination._state_table_ident`` /
    ``_state_table_exists`` (the state table lives in the target table's
    schema; ``to_regclass`` takes the unquoted qualified name)."""
    from psycopg2 import sql as _pgsql

    from drt.destinations._mirror_state import STATE_TABLE
    from drt.destinations.postgres import (
        PostgresDestination,
        _join_qualified,
        _qualified_ident,
        _split_qualified,
    )

    schema, _relation = _split_qualified(config.table)
    qualified = _join_qualified(schema, STATE_TABLE)

    conn = PostgresDestination._connect(config)
    try:
        cur = conn.cursor()
        cur.execute("SELECT to_regclass(%s)", (qualified,))
        row = cur.fetchone()
        if row is None or row[0] is None:
            return {}
        cur.execute(
            _pgsql.SQL(_STATE_SELECT).format(_qualified_ident(qualified)),
            (sync_name,),
        )
        return {r[0]: r[1] for r in cur.fetchall()}
    finally:
        conn.close()


def _fetch_tracked_state_mysql(config: MySQLDestinationConfig, sync_name: str) -> dict[str, str]:
    """MySQL leg — mirrors ``MySQLDestination._state_table_ident`` /
    ``_state_table_exists`` (state table lives in the target's database; the
    probe binds the database name, or falls back to ``DATABASE()``)."""
    from drt.destinations._mirror_state import STATE_TABLE
    from drt.destinations.mysql import MySQLDestination

    if "." in config.table:
        database: str | None = config.table.rsplit(".", 1)[0]
        ident = MySQLDestination._quote_ident(f"{database}.{STATE_TABLE}")
    else:
        database = None
        ident = MySQLDestination._quote_ident(STATE_TABLE)

    conn = MySQLDestination._connect(config)
    try:
        cur = conn.cursor()
        if database is not None:
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_schema = %s AND table_name = %s",
                (database, STATE_TABLE),
            )
        else:
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (STATE_TABLE,),
            )
        probe = cur.fetchone()
        # Same shape tolerance as ``_fetch_rows_mysql``: a DictCursor yields a
        # mapping rather than a tuple.
        count = next(iter(probe.values()), 0) if isinstance(probe, dict) else probe[0]
        if not count:
            return {}
        cur.execute(_STATE_SELECT.format(ident), (sync_name,))
        state: dict[str, str] = {}
        for r in cur.fetchall():
            if isinstance(r, dict):
                state[r["key_hash"]] = r["key_json"]
            else:
                state[r[0]] = r[1]
        return state
    finally:
        conn.close()


def _fetch_tracked_state_snowflake(
    config: SnowflakeDestinationConfig, sync_name: str
) -> dict[str, str]:
    """Snowflake leg — reuse the shared mirror template's Snowflake hooks."""
    from drt.destinations.snowflake import SnowflakeDestination

    destination = SnowflakeDestination()
    ident, scope, raw = destination._state_table_ident(config)
    conn = destination._dialect_connect(config)
    try:
        with conn.cursor() as cur:
            if not destination._state_table_exists(cur, scope, raw):
                return {}
            cur.execute(
                destination._state_sql(_STATE_SELECT, ident),
                destination._state_params(sync_name),
            )
            return {row[0]: row[1] for row in cur.fetchall()}
    finally:
        conn.close()


def _fetch_tracked_state_clickhouse(
    config: ClickHouseDestinationConfig, sync_name: str
) -> dict[str, str]:
    """ClickHouse leg — state is unqualified in the connection's database."""
    from drt.destinations._mirror_state import STATE_TABLE
    from drt.destinations.clickhouse import ClickHouseDestination

    state_q = ClickHouseDestination._quote_ident(STATE_TABLE)
    client = ClickHouseDestination._connect(config)
    try:
        exists = client.query(f"EXISTS TABLE {state_q}")
        if not exists.result_rows or not exists.result_rows[0][0]:
            return {}
        result = client.query(
            f"SELECT key_hash, key_json FROM {state_q} WHERE sync_name = {{sync_name:String}}",
            parameters={"sync_name": sync_name},
        )
        return {row[0]: row[1] for row in result.result_rows}
    finally:
        client.close()


def _fetch_tracked_state_databricks(
    config: DatabricksDestinationConfig, sync_name: str
) -> dict[str, str]:
    """Databricks leg — state lives beside the target in catalog/schema."""
    from drt.destinations._mirror_state import STATE_TABLE
    from drt.destinations.databricks import DatabricksDestination

    state_fq = f"{config.catalog}.{config.schema_}.{STATE_TABLE}"
    conn = DatabricksDestination._connect(config)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SHOW TABLES IN {config.catalog}.{config.schema_} LIKE '{STATE_TABLE}'")
            if not cur.fetchall():
                return {}
            cur.execute(
                f"SELECT key_hash, key_json FROM {state_fq} WHERE sync_name = ?",
                [sync_name],
            )
            return {row[0]: row[1] for row in cur.fetchall()}
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# fetch_all_keys — read-only destination key read for the destination-strategy
# mirror delete preview (#693)
# ---------------------------------------------------------------------------


def _key_tuples_from_rows(rows: Any, key_cols: list[str]) -> list[tuple[Any, ...]]:
    """Normalise fetched rows to key tuples in ``key_cols`` order.

    Tolerates mapping rows the way ``_fetch_rows_mysql`` does — a pymysql
    ``DictCursor`` yields dicts rather than tuples.
    """
    keys: list[tuple[Any, ...]] = []
    for row in rows:
        if isinstance(row, dict):
            keys.append(tuple(row[c] for c in key_cols))
        else:
            keys.append(tuple(row))
    return keys


def fetch_all_keys(
    config: DestinationConfig,
    key_cols: list[str],
    scope_cols: list[str] | None = None,
    scopes: list[tuple[Any, ...]] | None = None,
) -> list[tuple[Any, ...]]:
    """Read the destination's own key set, **read-only** (#693).

    Issues ``SELECT <key_cols> FROM <table> [WHERE <scope> IN (…)]`` and returns
    one tuple per row, in ``key_cols`` order. Only the key columns are selected —
    the preview reports keys, so pulling the full rows would cost bandwidth for
    columns nobody renders.

    This is the read the *destination*-strategy mirror preview needs and #470's
    :func:`fetch_rows_by_keys` structurally cannot provide: the destination
    strategy DELETEs ``dest_keys - source_keys``, and a keyed fetch only ever
    returns rows whose key IS in the source set.

    ``scope_cols`` / ``scopes`` (mirror.scope, #687) narrow the read **in SQL**,
    with the same clause shape each dialect's mirror machinery emits, so the
    preview and the real DELETE consider the same rows. Parameter styles remain
    dialect-native: psycopg2 tuple expansion, explicit ``%s`` lists, ClickHouse
    named arrays, or Databricks ``?`` markers (including its composite-scope
    OR-of-ANDs form).
    As there, the clause is added only when both are non-empty — a scoped mirror
    that observed no scope values deletes nothing, and the caller is expected to
    skip the preview entirely in that case.

    Never writes: one ``SELECT``, no DDL/DML, no ``COMMIT``.
    """
    if isinstance(config, PostgresDestinationConfig):
        return _fetch_all_keys_postgres(config, key_cols, scope_cols, scopes)
    if isinstance(config, MySQLDestinationConfig):
        return _fetch_all_keys_mysql(config, key_cols, scope_cols, scopes)
    if isinstance(config, SnowflakeDestinationConfig):
        return _fetch_all_keys_snowflake(config, key_cols, scope_cols, scopes)
    if isinstance(config, ClickHouseDestinationConfig):
        return _fetch_all_keys_clickhouse(config, key_cols, scope_cols, scopes)
    if isinstance(config, DatabricksDestinationConfig):
        return _fetch_all_keys_databricks(config, key_cols, scope_cols, scopes)
    if isinstance(config, DuckDBDestinationConfig):
        return _fetch_all_keys_duckdb(config, key_cols, scope_cols, scopes)
    if isinstance(config, SQLServerDestinationConfig):
        return _fetch_all_keys_sqlserver(config, key_cols, scope_cols, scopes)
    raise TypeError(f"Cannot fetch keys from {type(config).__name__}")


def _fetch_all_keys_postgres(
    config: PostgresDestinationConfig,
    key_cols: list[str],
    scope_cols: list[str] | None,
    scopes: list[tuple[Any, ...]] | None,
) -> list[tuple[Any, ...]]:
    """Postgres leg — mirrors ``PostgresDestination._build_mirror_delete``'s
    scope clause (``<col> IN %s`` with psycopg2 tuple auto-expansion)."""
    from psycopg2 import sql as _pgsql

    from drt.destinations.postgres import PostgresDestination, _qualified_ident

    col_list = _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in key_cols)
    where = _pgsql.SQL("")
    params: tuple[Any, ...] = ()
    if scope_cols and scopes:
        if len(scope_cols) == 1:
            scope_expr: Any = _pgsql.Identifier(scope_cols[0])
            params = (tuple(s[0] for s in scopes),)
        else:
            scope_expr = _pgsql.SQL("({})").format(
                _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in scope_cols)
            )
            params = (tuple(tuple(s) for s in scopes),)
        where = _pgsql.SQL(" WHERE {} IN %s").format(scope_expr)

    stmt = _pgsql.SQL("SELECT {cols} FROM {table}{where}").format(
        cols=col_list,
        table=_qualified_ident(config.table),
        where=where,
    )

    conn = PostgresDestination._connect(config)
    try:
        cur = conn.cursor()
        if params:
            cur.execute(stmt, params)
        else:
            cur.execute(stmt)
        return _key_tuples_from_rows(cur.fetchall(), key_cols)
    finally:
        conn.close()


def _fetch_all_keys_mysql(
    config: MySQLDestinationConfig,
    key_cols: list[str],
    scope_cols: list[str] | None,
    scopes: list[tuple[Any, ...]] | None,
) -> list[tuple[Any, ...]]:
    """MySQL leg — mirrors ``MySQLDestination._build_mirror_delete``'s scope
    clause (explicit ``%s`` list, flattened params; pymysql has no
    tuple auto-expansion)."""
    from drt.destinations.mysql import MySQLDestination
    from drt.destinations.sql_utils import backtick_quote_ident_part

    col_list = ", ".join(backtick_quote_ident_part(c) for c in key_cols)
    table_q = MySQLDestination._quote_ident(config.table)
    where = ""
    params: list[Any] = []
    if scope_cols and scopes:
        if len(scope_cols) == 1:
            placeholders = ", ".join(["%s"] * len(scopes))
            where = f" WHERE {backtick_quote_ident_part(scope_cols[0])} IN ({placeholders})"
            params = [s[0] for s in scopes]
        else:
            col_tuple = "(" + ", ".join(backtick_quote_ident_part(c) for c in scope_cols) + ")"
            row = "(" + ", ".join(["%s"] * len(scope_cols)) + ")"
            placeholders = ", ".join([row] * len(scopes))
            where = f" WHERE {col_tuple} IN ({placeholders})"
            params = [v for s in scopes for v in s]

    stmt = f"SELECT {col_list} FROM {table_q}{where}"  # noqa: S608 — idents quoted

    conn = MySQLDestination._connect(config)
    try:
        cur = conn.cursor()
        if params:
            cur.execute(stmt, params)
        else:
            cur.execute(stmt)
        return _key_tuples_from_rows(cur.fetchall(), key_cols)
    finally:
        conn.close()


def _explicit_scope_clause(
    scope_cols: list[str] | None,
    scopes: list[tuple[Any, ...]] | None,
    marker: str,
    quote: Any = lambda value: value,
) -> tuple[str, list[Any]]:
    """Build Snowflake-style row-IN scope SQL and flattened parameters."""
    if not scope_cols or not scopes:
        return "", []
    if len(scope_cols) == 1:
        placeholders = ", ".join([marker] * len(scopes))
        return (
            f" WHERE {quote(scope_cols[0])} IN ({placeholders})",
            [scope[0] for scope in scopes],
        )
    col_tuple = "(" + ", ".join(quote(column) for column in scope_cols) + ")"
    row = "(" + ", ".join([marker] * len(scope_cols)) + ")"
    placeholders = ", ".join([row] * len(scopes))
    return (
        f" WHERE {col_tuple} IN ({placeholders})",
        [value for scope in scopes for value in scope],
    )


def _fetch_all_keys_snowflake(
    config: SnowflakeDestinationConfig,
    key_cols: list[str],
    scope_cols: list[str] | None,
    scopes: list[tuple[Any, ...]] | None,
) -> list[tuple[Any, ...]]:
    """Snowflake leg — fully-qualified target and explicit ``%s`` binds."""
    from drt.destinations.snowflake import SnowflakeDestination

    table_fq = f"{config.database}.{config.schema_}.{config.table}"
    where, params = _explicit_scope_clause(scope_cols, scopes, "%s")
    stmt = f"SELECT {', '.join(key_cols)} FROM {table_fq}{where}"

    conn = SnowflakeDestination._connect(config)
    try:
        with conn.cursor() as cur:
            if params:
                cur.execute(stmt, params)
            else:
                cur.execute(stmt)
            return _key_tuples_from_rows(cur.fetchall(), key_cols)
    finally:
        conn.close()


def _fetch_all_keys_clickhouse(
    config: ClickHouseDestinationConfig,
    key_cols: list[str],
    scope_cols: list[str] | None,
    scopes: list[tuple[Any, ...]] | None,
) -> list[tuple[Any, ...]]:
    """ClickHouse leg — named Array parameters match mirror scope filtering.

    Key columns are read through ``toString()`` (caught in review, #1060):
    the real mirror DELETE (``_build_mirror_delete``) compares destination
    keys to source keys as strings for exactly this reason — a typed
    column (e.g. UUID) fetched raw would compare unequal to the source's
    plain-string key and misreport a live row as a preview deletion.
    """
    from drt.destinations.clickhouse import ClickHouseDestination

    col_list = ", ".join(f"toString(`{column}`)" for column in key_cols)
    table_q = ClickHouseDestination._quote_ident(config.table)
    where = ""
    params: dict[str, Any] = {}
    if scope_cols and scopes:
        if len(scope_cols) == 1:
            where = f" WHERE toString(`{scope_cols[0]}`) IN {{scope_keys:Array(String)}}"
            params["scope_keys"] = [str(scope[0]) for scope in scopes]
        else:
            col_tuple = "(" + ", ".join(f"toString(`{column}`)" for column in scope_cols) + ")"
            tuple_type = "Tuple(" + ", ".join(["String"] * len(scope_cols)) + ")"
            where = f" WHERE {col_tuple} IN {{scope_keys:Array({tuple_type})}}"
            params["scope_keys"] = [tuple(str(value) for value in scope) for scope in scopes]

    stmt = f"SELECT {col_list} FROM {table_q}{where}"
    client = ClickHouseDestination._connect(config)
    try:
        result = client.query(stmt, parameters=params) if params else client.query(stmt)
        return _key_tuples_from_rows(result.result_rows, key_cols)
    finally:
        client.close()


def _fetch_all_keys_databricks(
    config: DatabricksDestinationConfig,
    key_cols: list[str],
    scope_cols: list[str] | None,
    scopes: list[tuple[Any, ...]] | None,
) -> list[tuple[Any, ...]]:
    """Databricks leg — native ``?`` binds and Delta-safe composite scope.

    Chunks ``scopes`` at Databricks' 255-native-parameter-marker limit
    (caught in review, #1060 — a single unchunked query with more than 255
    single-column scope values, or 255/len(scope_cols) composite ones, would
    fail outright). Reuses ``_rows_per_chunk`` from ``databricks.py``, the
    same math every other Databricks write path already chunks by.
    """
    from drt.destinations.databricks import DatabricksDestination, _rows_per_chunk

    table_fq = f"{config.catalog}.{config.schema_}.{config.table}"
    conn = DatabricksDestination._connect(config)
    try:
        if not (scope_cols and scopes):
            stmt = f"SELECT {', '.join(key_cols)} FROM {table_fq}"
            with conn.cursor() as cur:
                cur.execute(stmt)
                return _key_tuples_from_rows(cur.fetchall(), key_cols)

        rows_per = _rows_per_chunk(len(scope_cols))
        result: list[tuple[Any, ...]] = []
        with conn.cursor() as cur:
            for batch in _chunks(scopes, rows_per):
                if len(scope_cols) == 1:
                    markers = ", ".join(["?"] * len(batch))
                    where = f" WHERE {scope_cols[0]} IN ({markers})"
                    params: list[Any] = [scope[0] for scope in batch]
                else:
                    one = "(" + " AND ".join(f"{column} = ?" for column in scope_cols) + ")"
                    where = " WHERE (" + " OR ".join([one] * len(batch)) + ")"
                    params = [value for scope in batch for value in scope]
                stmt = f"SELECT {', '.join(key_cols)} FROM {table_fq}{where}"
                cur.execute(stmt, params)
                result.extend(_key_tuples_from_rows(cur.fetchall(), key_cols))
        return result
    finally:
        conn.close()


def _fetch_all_keys_duckdb(
    config: DuckDBDestinationConfig,
    key_cols: list[str],
    scope_cols: list[str] | None,
    scopes: list[tuple[Any, ...]] | None,
) -> list[tuple[Any, ...]]:
    """DuckDB leg — read only the key columns with ``?`` binds."""
    from drt.destinations.duckdb import DuckDBDestination

    key_list = ", ".join(double_quote_ident_part(column) for column in key_cols)
    stmt = f"SELECT {key_list} FROM {double_quote_ident(config.table)}"
    params: list[Any] = []
    if scope_cols and scopes:
        if len(scope_cols) == 1:
            markers = ", ".join("?" for _ in scopes)
            stmt += f" WHERE {double_quote_ident_part(scope_cols[0])} IN ({markers})"
            params = [scope[0] for scope in scopes]
        else:
            scope_tuple = "(" + ", ".join(double_quote_ident_part(c) for c in scope_cols) + ")"
            row = "(" + ", ".join("?" for _ in scope_cols) + ")"
            stmt += f" WHERE {scope_tuple} IN ({', '.join(row for _ in scopes)})"
            params = [value for scope in scopes for value in scope]

    conn = DuckDBDestination._connect_read_only(config)
    try:
        rows = conn.execute(stmt, params).fetchall() if params else conn.execute(stmt).fetchall()
        return _key_tuples_from_rows(rows, key_cols)
    finally:
        conn.close()


def _fetch_all_keys_sqlserver(
    config: SQLServerDestinationConfig,
    key_cols: list[str],
    scope_cols: list[str] | None,
    scopes: list[tuple[Any, ...]] | None,
) -> list[tuple[Any, ...]]:
    from drt.destinations.sql_utils import bracket_quote_ident_part
    from drt.destinations.sqlserver import SQLServerDestination

    quote = bracket_quote_ident_part
    table_q = SQLServerDestination._table_ident(config)
    select_cols = ", ".join(quote(column) for column in key_cols)
    where, params = _explicit_scope_clause(scope_cols, scopes, "%s", quote=quote)
    conn = SQLServerDestination._connect(config)
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT {select_cols} FROM {table_q}{where}", params)
        return [tuple(row) for row in cur.fetchall()]
    finally:
        conn.close()
