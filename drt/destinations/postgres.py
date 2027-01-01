"""PostgreSQL destination — upsert / replace / mirror rows into a PostgreSQL table.

Uses INSERT ... ON CONFLICT (upsert_key) DO UPDATE SET ... for idempotent writes.
Supports ``sync.mode: replace`` (TRUNCATE → INSERT within a single transaction)
and ``sync.mode: mirror`` (upsert all source rows, then DELETE destination
rows whose ``upsert_key`` is not present in the observed source set — #340).
Requires: pip install drt-core[postgres]

Example sync YAML:

    destination:
      type: postgres
      host_env: TARGET_PG_HOST
      dbname_env: TARGET_PG_DBNAME
      user_env: TARGET_PG_USER
      password_env: TARGET_PG_PASSWORD
      table: public.analytics_scores
      upsert_key: [id]
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import Any

from drt.config.credentials import resolve_env
from drt.config.hooks import (
    HookSqlValidationError,
    is_postgres_refresh_materialized_view,
    is_postgres_refresh_materialized_view_concurrently,
    validate_postgres_hook_sql_shape,
)
from drt.config.models import (
    DestinationConfig,
    PostgresDestinationConfig,
    SyncOptions,
)
from drt.config.query_tags import (
    postgres_application_name_is_available,
    render_postgres_application_name,
)
from drt.destinations._serializer import serialize_complex_value
from drt.destinations.base import SyncResult
from drt.destinations.sql_base import (
    _ROW_SAVEPOINT,
    BaseSqlDestination,
    DestinationTableColumn,
    _sql_type_family,
)
from drt.destinations.sql_utils import double_quote_ident_part
from drt.sources.base import HookExecutionStatement, HookStatementOutcome
from drt.sources.hooks import dbapi_hook_executor

try:
    from psycopg2.extras import Json as _Psycopg2Json
except ImportError:  # pragma: no cover — fires only when drt-core[postgres] is not installed
    _Psycopg2Json = None  # type: ignore[assignment,misc]

# Prefer to import sql at module import time if available; fall back to None
try:
    from psycopg2 import sql  # type: ignore
except Exception:  # pragma: no cover — fires only when drt-core[postgres] is not installed
    sql = None  # type: ignore


def _is_postgres_statement_timeout(exc: BaseException) -> bool:
    """Recognize PostgreSQL's server-side statement timeout error."""
    return any(getattr(exc, name, None) == "57014" for name in ("pgcode", "sqlstate"))


_POSTGRES_PREPARE_STATEMENT_TYPES = frozenset(
    {"SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES"}
)
_POSTGRES_SQL_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")


def _postgres_hook_statement_type(sql: str) -> str | None:
    """Return the top-level statement type needed for PREPARE classification.

    This is intentionally a small scanner, not a SQL parser.  Leading SQL
    comments are rejected because they could hide the first keyword; strings,
    quoted identifiers, and nested CTE bodies are skipped only so a ``WITH``
    statement can be classified by its top-level SELECT/DML/VALUES keyword.
    """
    leading = sql.lstrip()
    if leading.startswith("--") or leading.startswith("/*"):
        raise HookSqlValidationError(
            "PostgreSQL hook statements must not start with a SQL comment; "
            "put the statement keyword first."
        )
    match = _POSTGRES_SQL_WORD.match(leading)
    if match is None:
        return None
    keyword = match.group(0).upper()
    if keyword != "WITH":
        return keyword

    depth = 0
    index = match.end()
    quote: str | None = None
    while index < len(leading):
        char = leading[index]
        if quote is not None:
            if char == quote:
                if index + 1 < len(leading) and leading[index + 1] == quote:
                    index += 2
                    continue
                quote = None
            index += 1
            continue
        if char in {"'", '"'}:
            quote = char
            index += 1
            continue
        if char == "-" and index + 1 < len(leading) and leading[index + 1] == "-":
            newline = leading.find("\n", index + 2)
            index = len(leading) if newline < 0 else newline + 1
            continue
        if char == "/" and index + 1 < len(leading) and leading[index + 1] == "*":
            end_comment = leading.find("*/", index + 2)
            index = len(leading) if end_comment < 0 else end_comment + 2
            continue
        if char == "(":
            depth += 1
            index += 1
            continue
        if char == ")":
            depth = max(0, depth - 1)
            index += 1
            continue
        if depth == 0:
            word = _POSTGRES_SQL_WORD.match(leading, index)
            if word is not None:
                candidate = word.group(0).upper()
                if candidate in _POSTGRES_PREPARE_STATEMENT_TYPES:
                    return candidate
                index = word.end()
                continue
        index += 1
    return None


def _postgres_prepare_rejects_statement(exc: BaseException, sql: str) -> bool:
    """Recognize only PostgreSQL errors meaning PREPARE cannot accept the SQL."""
    code = next(
        (
            value
            for name in ("pgcode", "sqlstate")
            if isinstance(value := getattr(exc, name, None), str)
        ),
        None,
    )
    if code != "42601":
        return False
    try:
        statement_type = _postgres_hook_statement_type(sql)
    except HookSqlValidationError:
        return True
    return statement_type not in _POSTGRES_PREPARE_STATEMENT_TYPES


def _validate_postgres_hook_statement(sql: str, *, original_sql: str | None = None) -> None:
    """Apply local checks to the exact tagged SQL sent and its raw statement.

    PostgreSQL query tags are a leading comment, so statement classification
    uses the raw SQL while the semicolon/shape guard also covers the final
    tagged text passed to the driver. Both are checked because the tagged text
    is the actual hook statement sent inside PREPARE.
    """
    statement_sql = sql if original_sql is None else original_sql
    try:
        _postgres_hook_statement_type(statement_sql)
        validate_postgres_hook_sql_shape(sql)
        if original_sql is not None:
            validate_postgres_hook_sql_shape(original_sql)
    except HookSqlValidationError:
        if statement_sql.lstrip().startswith(("--", "/*")):
            raise _PostgresHookLeadingCommentNotAllowed from None
        raise _PostgresHookStatementNotAllowed from None


class _PostgresHookStatementNotAllowed(Exception):
    """Marker for a PostgreSQL PREPARE rejection of hook SQL."""


class _PostgresHookLeadingCommentNotAllowed(Exception):
    """Marker for a hook whose first keyword is hidden by a SQL comment."""


class _PostgresRefreshConcurrentlyNotAllowed(Exception):
    """Marker for the unsupported transactional concurrent-refresh hook form."""


class _SwapShadowOwnershipError(ValueError):
    """The fixed-name swap shadow is no longer the one this run created."""


def _postgres_hook_error_code(exc: BaseException) -> str:
    if isinstance(exc, _PostgresHookLeadingCommentNotAllowed):
        return "hook_leading_comment_not_allowed"
    if isinstance(exc, _PostgresRefreshConcurrentlyNotAllowed):
        return "hook_refresh_concurrently_not_allowed"
    if isinstance(exc, _PostgresHookStatementNotAllowed):
        return "hook_statement_not_allowed"
    from drt.sources.hooks import safe_error_code

    return safe_error_code(exc)


def _pg_dict_encoder(value: dict[str, Any]) -> Any:
    """Wire-format a dict for PostgreSQL JSONB.

    Prefer psycopg2's native ``Json`` adapter; fall back to ``json.dumps``
    so the destination keeps working when psycopg2.extras is unavailable
    (e.g. behind an import-shim during tests).
    """
    if _Psycopg2Json is not None:
        return _Psycopg2Json(value)
    return json.dumps(value, ensure_ascii=False)


def _serialize_value(
    value: Any,
    column: str | None = None,
    json_columns: list[str] | None = None,
    schema: dict[str, str] | None = None,
) -> Any:
    """Wrap dict values with psycopg2.extras.Json for JSONB columns.

    psycopg2 has no default adapter for ``dict``, so any dict value bound
    for a JSONB column (e.g. from a BigQuery JSON source) would otherwise
    raise ``ProgrammingError: can't adapt type 'dict'``. Wrapping with
    ``Json`` produces the correct wire format for PostgreSQL JSONB.

    Lists pass through to psycopg2's ARRAY adapter unchanged — the driver
    handles them when the destination column is a typed ARRAY. Lists
    routed to a JSON column should be listed in ``json_columns`` so this
    function knows to allow them; unlisted complex values raise early.

    Delegates the decision logic to
    :func:`drt.destinations._serializer.serialize_complex_value`; only the
    Postgres-specific dict encoder lives here.

    Raises:
        ValueError: If *json_columns* is set and an unlisted column receives
            a dict or list value.
    """
    return serialize_complex_value(
        value,
        column,
        json_columns,
        dict_encoder=_pg_dict_encoder,
        list_encoder=None,  # pass-through — psycopg2's ARRAY adapter takes over
        schema=schema,
    )


def _split_qualified(table: str) -> tuple[str | None, str]:
    """Split an optional ``schema.table`` name into schema and relation parts."""
    if "." not in table:
        return None, table
    schema, relation = table.split(".", 1)
    return schema or None, relation


def _join_qualified(schema: str | None, relation: str) -> str:
    if schema is None:
        return relation
    return f"{schema}.{relation}"


def _qualified_ident(table: str) -> Any:
    """Return a psycopg2 Identifier that quotes each qualified-name part."""
    from psycopg2 import sql as _pgsql

    schema, relation = _split_qualified(table)
    if schema is None:
        return _pgsql.Identifier(relation)
    return _pgsql.Identifier(schema, relation)


def _quote_qualified(table: str) -> str:
    """Quote a relation using the same schema split as introspection and writes."""
    schema, relation = _split_qualified(table)
    quoted_relation = double_quote_ident_part(relation)
    if schema is None:
        return quoted_relation
    return f"{double_quote_ident_part(schema)}.{quoted_relation}"


def _relation_name(table: str) -> str:
    return _split_qualified(table)[1]


def _with_relation_suffix(table: str, suffix: str) -> str:
    schema, relation = _split_qualified(table)
    return _join_qualified(schema, f"{relation}{suffix}")


_POSTGRES_TABLE_PRIVILEGES = frozenset(
    {"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN"}
)
_POSTGRES_COLUMN_PRIVILEGES = frozenset({"SELECT", "INSERT", "UPDATE", "REFERENCES"})


def _postgres_grantee(grantee_oid: int, grantee_name: str) -> Any:
    """Render an ACL grantee returned by PostgreSQL's ``aclexplode``."""
    from psycopg2 import sql as _pgsql

    return _pgsql.SQL("PUBLIC") if grantee_oid == 0 else _pgsql.Identifier(grantee_name)


class PostgresDestination(BaseSqlDestination):
    """Upsert or replace records into a PostgreSQL table.

    Implements ConnectionTestable via test_connection(). Per-sync state, schema
    resolution, and mirror bookkeeping come from ``BaseSqlDestination``.
    """

    def __init__(self) -> None:
        super().__init__()
        self._swap_shadow_oid: int | None = None

    def _reset_swap_state(self) -> None:
        super()._reset_swap_state()
        self._swap_shadow_oid = None

    @classmethod
    def backfill_unsupported_reason(cls, config: DestinationConfig) -> str | None:
        """PostgreSQL ON CONFLICT writes are replay-safe with a real key."""
        if not isinstance(config, PostgresDestinationConfig):
            return "the destination config is not a PostgreSQL config"
        if not config.upsert_key:
            return "destination.upsert_key must contain at least one column"
        return None

    def get_row_count(self, config: DestinationConfig) -> int:
        """Get the current row count from the destination table.

        Args:
            config: Destination configuration (must be PostgresDestinationConfig).

        Returns:
            Row count as integer.

        Raises:
            Exception: If connection or query fails.
        """
        from psycopg2 import sql

        assert isinstance(config, PostgresDestinationConfig)
        conn = self._connect(config)
        try:
            cur = conn.cursor()
            query = sql.SQL("SELECT COUNT(*) FROM {}").format(_qualified_ident(config.table))
            cur.execute(query)
            row = cur.fetchone()
            return row[0] if row else 0
        finally:
            conn.close()

    def _managed_describe_table(
        self, cur: Any, config: PostgresDestinationConfig
    ) -> list[DestinationTableColumn]:
        schema, table = _split_qualified(config.table)
        query = (
            "SELECT column_name, data_type, is_nullable, column_default, is_identity, "
            "is_generated, identity_generation "
            "FROM information_schema.columns WHERE table_name = %s"
        )
        params: list[Any] = [table]
        if schema is None:
            query += " AND table_schema = current_schema()"
        else:
            query += " AND table_schema = %s"
            params.append(schema)
        query += " ORDER BY ordinal_position"
        cur.execute(query, params)
        return [
            DestinationTableColumn(
                name=str(row[0]),
                data_type=str(row[1]),
                nullable=str(row[2]).upper() == "YES",
                has_default=(
                    row[3] is not None
                    or str(row[4]).upper() == "YES"
                    or (len(row) > 5 and str(row[5]).upper() == "ALWAYS")
                    or (len(row) > 6 and str(row[6]).upper() == "ALWAYS")
                ),
            )
            for row in cur.fetchall()
        ]

    @staticmethod
    def _managed_postgres_type(source_type: str | None) -> str:
        family = _sql_type_family(source_type or "")
        return {
            "integer": "BIGINT",
            "number": "NUMERIC",
            "boolean": "BOOLEAN",
            "timestamp": "TIMESTAMPTZ",
            "date": "DATE",
            "json": "JSONB",
            "binary": "BYTEA",
            "array": "JSONB",
            "text": "TEXT",
        }.get(family, "TEXT")

    def _managed_build_create_table(
        self,
        config: PostgresDestinationConfig,
        columns: list[str],
        source_types: dict[str, str],
        upsert_keys: list[str],
    ) -> str:
        keys = set(upsert_keys)
        definitions = []
        for column in columns:
            data_type = self._managed_postgres_type(source_types.get(column))
            nullability = " NOT NULL" if column in keys else ""
            definitions.append(f"{double_quote_ident_part(column)} {data_type}{nullability}")
        if upsert_keys:
            primary_key = ", ".join(double_quote_ident_part(column) for column in upsert_keys)
            definitions.append(f"PRIMARY KEY ({primary_key})")
        return (
            f"CREATE TABLE IF NOT EXISTS {_quote_qualified(config.table)} "
            f"({', '.join(definitions)})"
        )

    def _managed_build_add_column(
        self,
        config: PostgresDestinationConfig,
        column: str,
        source_type: str | None,
    ) -> str:
        data_type = self._managed_postgres_type(source_type)
        return (
            f"ALTER TABLE {_quote_qualified(config.table)} ADD COLUMN IF NOT EXISTS "
            f"{double_quote_ident_part(column)} {data_type} NULL"
        )

    def get_table_name(self, config: DestinationConfig) -> str:
        """Implements ``QueryableDestination`` (#469)."""
        assert isinstance(config, PostgresDestinationConfig)
        return config.table

    def execute_test_query(self, config: DestinationConfig, query: str) -> int:
        """Implements ``QueryableDestination`` (#469).

        Raises:
            Exception: If connection or query fails.
        """
        assert isinstance(config, PostgresDestinationConfig)
        conn = self._connect(config)
        try:
            cur = conn.cursor()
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
        """Execute one transactional destination hook phase."""
        assert isinstance(config, PostgresDestinationConfig)

        def configure_timeout(_conn: Any, cur: Any, timeout: float) -> None:
            cur.execute("SET LOCAL statement_timeout = %s", (int(timeout * 1000),))

        statement_counter = 1

        def execute_statement(
            _conn: Any,
            cur: Any,
            statement: HookExecutionStatement,
            tagged_sql: str,
            _timeout: float,
        ) -> None:
            nonlocal statement_counter
            statement_name = f"drt_hook_{statement_counter}"
            statement_counter += 1
            if is_postgres_refresh_materialized_view_concurrently(statement.sql):
                raise _PostgresRefreshConcurrentlyNotAllowed
            _validate_postgres_hook_statement(tagged_sql, original_sql=statement.sql)
            if is_postgres_refresh_materialized_view(statement.sql):
                cur.execute(tagged_sql)
                return
            try:
                cur.execute(f"PREPARE {statement_name} AS {tagged_sql}")
            except Exception as exc:
                if _is_postgres_statement_timeout(exc):
                    raise
                if _postgres_prepare_rejects_statement(exc, statement.sql):
                    raise _PostgresHookStatementNotAllowed from None
                raise

            try:
                cur.execute(f"EXECUTE {statement_name}")
            except Exception:
                # EXECUTE aborts the transaction on PostgreSQL.  Attempt the
                # cleanup for drivers/backends that still permit it, but keep
                # the original failure when the aborted transaction rejects it.
                try:
                    cur.execute(f"DEALLOCATE {statement_name}")
                except Exception:
                    pass
                raise
            cur.execute(f"DEALLOCATE {statement_name}")

        def validate_statement(statement: HookExecutionStatement) -> None:
            if is_postgres_refresh_materialized_view_concurrently(statement.sql):
                raise _PostgresRefreshConcurrentlyNotAllowed
            _validate_postgres_hook_statement(statement.sql)

        return dbapi_hook_executor(
            statements,
            context,
            query_tags,
            connect=lambda: self._connect_for_hook(config, query_tags),
            cursor=lambda conn: conn.cursor(),
            configure_timeout=configure_timeout,
            validate_statement=validate_statement,
            execute_statement=execute_statement,
            client_watchdog=False,
            is_timeout=_is_postgres_statement_timeout,
            map_error_code=_postgres_hook_error_code,
        )

    def _connect_for_hook(
        self, config: PostgresDestinationConfig, query_tags: dict[str, str] | None
    ) -> Any:
        """Keep destination hook connection doubles compatible with the old seam."""
        if query_tags is None:
            return self._connect(config)
        try:
            return self._connect(config, query_tags=query_tags)
        except TypeError as exc:
            if "query_tags" not in str(exc):
                raise
            return self._connect(config)

    def _load_replace(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: PostgresDestinationConfig,
    ) -> SyncResult:
        """TRUNCATE (once) → INSERT within a transaction.

        Builds the INSERT per contiguous key-signature run (#1091), not
        once for the whole batch: a column entirely absent from a run is
        omitted from that run's INSERT, letting the destination table's own
        ``DEFAULT``/nullability apply — widening to the batch-wide union
        would instead bind an explicit ``NULL`` for every record lacking
        that column, silently overriding a ``DEFAULT`` (or failing a
        ``NOT NULL`` column outright), caught in Codex review on #1135.

        Each row's ``INSERT`` runs inside its own ``SAVEPOINT`` under
        ``on_error: skip`` (#1136): a failed statement aborts the whole
        Postgres transaction, so recovering the connection for the next
        row previously meant a full ``conn.rollback()`` — which also
        discarded every *earlier* successful row in this same call that
        hadn't been committed yet, even though ``result.success`` had
        already counted them. ``ROLLBACK TO SAVEPOINT`` recovers from just
        this row's failure without touching prior work. Skipped entirely
        under ``on_error: fail`` (Codex review on #1139): any failure
        there rolls back the whole call regardless, so the ``SAVEPOINT``/
        ``RELEASE`` pair would only add two no-benefit statements to every
        successful row on the default error-free path.

        Postgres's ``TRUNCATE`` is itself transactional (unlike MySQL's,
        which implicitly commits) — if *this* call is the one that issued
        it, a savepoint-recovery-failure fallback's ``conn.rollback()``
        undoes it too, but a naive ``self._replace_truncated`` would still
        read ``True`` (Codex review on #1139): the next batch would then
        skip re-truncating and insert into the never-actually-truncated
        table, silently merging with the old data it was supposed to
        replace. ``truncated_this_call`` tracks that distinction.
        """
        from psycopg2 import sql as _pgsql

        result = SyncResult()

        truncated_this_call = False
        if not self._replace_truncated:
            cur.execute(_pgsql.SQL("TRUNCATE TABLE {}").format(_qualified_ident(table)))
            self._replace_truncated = True
            truncated_this_call = True

        schema_map = self._resolve_schema(config)
        use_savepoint = sync_options.on_error == "skip"

        base_index = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            query = self._build_insert_sql(table, run_columns)
            for local_i, record in enumerate(run_records):
                i = base_index + local_i
                try:
                    if use_savepoint:
                        cur.execute(f"SAVEPOINT {_ROW_SAVEPOINT}")
                    values = [
                        _serialize_value(record.get(c), c, config.json_columns, schema_map)
                        for c in run_columns
                    ]
                    cur.execute(query, values)
                    if use_savepoint:
                        # Codex review round 6 on #1139: count the row as
                        # successful only after RELEASE SAVEPOINT itself
                        # succeeds. If RELEASE raises (rare, but possible),
                        # the row falls into the except block below and
                        # _recover_row_savepoint's ROLLBACK TO SAVEPOINT
                        # actually undoes this row's INSERT -- counting it
                        # as success beforehand would leave it recorded as
                        # both successful and failed, disagreeing with what
                        # the database actually retained.
                        cur.execute(f"RELEASE SAVEPOINT {_ROW_SAVEPOINT}")
                    result.success += 1
                except Exception as e:
                    self._record_row_error(result, i, record, e)
                    if sync_options.on_error == "fail":
                        conn.rollback()
                        self._mark_batch_aborted(result, records, i)
                        return result
                    if not self._recover_row_savepoint(conn, cur):
                        # The row-level savepoint rollback itself failed
                        # (e.g. a deadlock already forced MySQL/Postgres
                        # to roll back the *whole* transaction) -- every
                        # row this call counted so far, including earlier
                        # successes, was discarded with it (#1139).
                        self._mark_batch_aborted(result, records, i)
                        if truncated_this_call:
                            # The rollback undid this call's own TRUNCATE
                            # too (Postgres TRUNCATE is transactional) --
                            # the next batch must reissue it, not assume
                            # the table is already empty.
                            self._replace_truncated = False
                        return result
                    continue
            base_index += len(run_records)

        conn.commit()
        return result

    def _load_replace_swap(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: PostgresDestinationConfig,
    ) -> SyncResult:
        try:
            return self._load_replace_swap_inner(
                conn, cur, records, columns, table, sync_options, config
            )
        except Exception:
            # The engine calls finalize_sync after a failed batch. Never let
            # it mistake an unverified or partially staged shadow for data
            # this run may promote. The shadow itself is left for the next
            # run's fixed-name orphan cleanup.
            self._reset_swap_state()
            raise

    def _relation_oid(self, cur: Any, relation: str) -> int | None:
        schema, name = _split_qualified(relation)
        cur.execute(
            "SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = "
            + ("current_schema()" if schema is None else "%s")
            + " AND c.relname = %s",
            (name,) if schema is None else (schema, name),
        )
        row = cur.fetchone()
        return None if row is None else int(row[0])

    def _lock_and_verify_swap_shadow(self, cur: Any, shadow: str) -> None:
        """Lock the shadow before checking that its catalog identity is ours."""
        from psycopg2 import sql as _pgsql

        cur.execute(
            _pgsql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(_qualified_ident(shadow))
        )
        actual_oid = self._relation_oid(cur, shadow)
        if actual_oid is None or (
            self._swap_shadow_oid is not None and actual_oid != self._swap_shadow_oid
        ):
            expected = self._swap_shadow_oid
            raise _SwapShadowOwnershipError(
                f"replace_strategy: swap shadow {shadow!r} is not owned by this run "
                f"(expected OID {expected}, found {actual_oid}); the live table was not changed"
            )
        if self._swap_shadow_oid is None:
            self._swap_shadow_oid = actual_oid

    def _drop_owned_swap_shadow(self, cur: Any, shadow: str) -> None:
        """Drop only a shadow whose locked OID still belongs to this run."""
        from psycopg2 import sql as _pgsql

        if self._relation_oid(cur, shadow) is None:
            return
        self._lock_and_verify_swap_shadow(cur, shadow)
        cur.execute(_pgsql.SQL("DROP TABLE {}").format(_qualified_ident(shadow)))

    def _ensure_swap_compatible(self, cur: Any, table: str) -> None:
        """Reject table metadata that ``CREATE TABLE LIKE`` cannot reproduce."""
        schema, relation = _split_qualified(table)
        schema_predicate = "current_schema()" if schema is None else "%s"
        query = (
            "SELECT c.relkind, c.relispartition, c.relpersistence, c.relreplident, "
            "EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhparent = c.oid), "
            "EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid), "
            "EXISTS (SELECT 1 FROM pg_publication_rel pr WHERE pr.prrelid = c.oid), "
            "EXISTS (SELECT 1 FROM pg_trigger tg WHERE tg.tgrelid = c.oid "
            "AND NOT tg.tgisinternal), "
            "EXISTS (SELECT 1 FROM pg_rewrite rw WHERE rw.ev_class = c.oid), "
            "EXISTS (SELECT 1 FROM pg_seclabel sl WHERE sl.objoid = c.oid "
            "AND sl.classoid = 'pg_class'::regclass) "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = {schema_predicate} AND c.relname = %s"
        )
        params: tuple[Any, ...] = (relation,) if schema is None else (schema, relation)
        cur.execute(query, params)
        row = cur.fetchone()
        if row is None:
            raise ValueError(f"PostgreSQL table {table!r} disappeared during swap")

        (
            relkind,
            is_partition,
            persistence,
            replica_identity,
            has_children,
            has_parent,
            explicit_pub,
            has_triggers,
            has_rules,
            has_seclabel,
        ) = row
        reasons: list[str] = []
        if str(relkind) != "r":
            reasons.append("the target is not an ordinary table")
        if bool(is_partition):
            reasons.append("the target is a partition")
        if str(relkind) == "p":
            reasons.append("the target is partitioned")
        if bool(has_parent) or bool(has_children):
            reasons.append("the target participates in table inheritance")
        if bool(explicit_pub):
            reasons.append("the target has explicit publication membership")
        if bool(has_triggers):
            reasons.append("the target has triggers")
        if bool(has_rules):
            reasons.append("the target has rules")
        if bool(has_seclabel):
            reasons.append("the target has security labels")
        if str(persistence) != "p":
            reasons.append("the target is unlogged or temporary")
        if str(replica_identity) != "d":
            reasons.append("the target has non-default replica identity")
        if reasons:
            raise ValueError(
                f"replace_strategy: swap is not supported for PostgreSQL table {table!r}: "
                + "; ".join(reasons)
                + "; use replace_strategy: truncate"
            )

    def _ensure_swap_owner_transfer_permitted(self, cur: Any, table: str) -> None:
        """Check ownership transfer before creating any staged rows."""
        schema, relation = _split_qualified(table)
        schema_predicate = "current_schema()" if schema is None else "%s"
        query = (
            "SELECT pg_get_userbyid(c.relowner), current_user::text, "
            "(SELECT rolsuper FROM pg_roles WHERE rolname = current_user), "
            "pg_has_role(current_user, c.relowner, 'MEMBER'), "
            "has_schema_privilege(pg_get_userbyid(c.relowner), n.oid, 'CREATE') "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = {schema_predicate} AND c.relname = %s"
        )
        params: tuple[Any, ...] = (relation,) if schema is None else (schema, relation)
        cur.execute(query, params)
        row = cur.fetchone()
        if row is None:
            raise ValueError(f"PostgreSQL table {table!r} disappeared during swap")
        owner_name, current_user, is_superuser, can_set_role, owner_can_create = row
        if str(owner_name) == str(current_user) or bool(is_superuser):
            return
        if not bool(can_set_role) or not bool(owner_can_create):
            raise ValueError(
                f"replace_strategy: swap cannot transfer PostgreSQL table {table!r} "
                f"ownership from {current_user!r} to {owner_name!r}: the current user must "
                "be able to SET ROLE to the owner and the owner must have CREATE on the "
                "target schema; use replace_strategy: truncate"
            )

    def _load_replace_swap_inner(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: PostgresDestinationConfig,
    ) -> SyncResult:
        """Build a shadow table per sync; atomic rename happens in finalize_sync.

        Each row's INSERT runs inside its own SAVEPOINT under ``on_error:
        skip`` (#1136) — this method's skip path previously had **no**
        recovery at all after a row failure (unlike its
        ``_load_upsert``/``_load_replace`` siblings), so every row *after*
        the first failure raised ``InFailedSqlTransaction`` (Postgres
        aborts the whole transaction on any failed statement) instead of
        just skipping the one bad row. Skipped entirely under ``on_error:
        fail`` (Codex review on #1139) — see ``_load_replace``'s docstring.

        The shadow persists across the multiple ``load()`` calls one
        sync's batches make. ``on_error: fail`` always drops it on any
        failure, regardless of which batch: the engine calls
        ``finalize_sync()`` unconditionally after breaking out of its
        batch loop, and ``finalize_sync``'s only signal for "is there a
        shadow to swap in" is ``self._swap_shadow_created``/``_swap_table``
        — leaving them set would make it promote an incomplete shadow into
        the live table (Codex review round 5 on #1139). ``on_error:
        skip``'s savepoint-recovery-failure fallback is different: its
        engine loop keeps sending further batches after this one, so it
        only drops the shadow when *this* call is the one that created it
        (``shadow_preexisted`` False, round 4) — dropping an
        already-populated shadow there would silently discard every
        earlier, already-committed batch's rows.
        """
        from psycopg2 import sql as _pgsql

        result = SyncResult()
        shadow = _with_relation_suffix(table, "__drt_swap")
        use_savepoint = sync_options.on_error == "skip"
        shadow_preexisted = self._swap_shadow_created

        if shadow_preexisted:
            # This is the first statement touching the fixed-name shadow in a
            # later batch transaction. A changed OID means another actor
            # replaced it; do not write, drop, or promote that relation.
            self._lock_and_verify_swap_shadow(cur, shadow)

        # RLS policies and swap do not compose: CREATE TABLE ... LIKE does not
        # carry them over, and promoting the shadow would silently change the
        # security boundary. Check before creating or populating the shadow so
        # this path never reads/writes rows from an RLS-protected target.
        self._ensure_swap_has_no_rls(cur, table)
        self._ensure_swap_compatible(cur, table)
        self._ensure_swap_owner_transfer_permitted(cur, table)

        if not self._swap_shadow_created:
            cur.execute(_pgsql.SQL("DROP TABLE IF EXISTS {}").format(_qualified_ident(shadow)))
            cur.execute(
                _pgsql.SQL("CREATE TABLE {} (LIKE {} INCLUDING ALL)").format(
                    _qualified_ident(shadow),
                    _qualified_ident(table),
                )
            )
            self._swap_shadow_created = True
            self._swap_table = table
            self._swap_shadow_oid = self._relation_oid(cur, shadow)
            self._lock_and_verify_swap_shadow(cur, shadow)

        schema_map = self._resolve_schema(config)

        # Built per contiguous key-signature run (#1091), not once for the
        # whole batch — see _load_replace's docstring for why (an absent
        # column should be omitted from the INSERT, not bound as an
        # explicit NULL that overrides the shadow table's own DEFAULT).
        base_index = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            sql = self._build_insert_sql(shadow, run_columns)
            for local_i, record in enumerate(run_records):
                i = base_index + local_i
                try:
                    if use_savepoint:
                        cur.execute(f"SAVEPOINT {_ROW_SAVEPOINT}")
                    values = [
                        _serialize_value(record.get(c), c, config.json_columns, schema_map)
                        for c in run_columns
                    ]
                    cur.execute(sql, values)
                    if use_savepoint:
                        # See _load_replace's docstring/comment (#1139
                        # round 6): count success only after RELEASE
                        # SAVEPOINT itself succeeds.
                        cur.execute(f"RELEASE SAVEPOINT {_ROW_SAVEPOINT}")
                    result.success += 1
                except Exception as e:
                    self._record_row_error(result, i, record, e)
                    if sync_options.on_error == "fail":
                        conn.rollback()
                        self._mark_batch_aborted(result, records, i)
                        # Always drop the shadow here, regardless of
                        # shadow_preexisted (Codex review round 5 on
                        # #1139): the engine calls finalize_sync()
                        # unconditionally after breaking out of the batch
                        # loop on on_error: fail, and finalize_sync's ONLY
                        # signal for "is there a shadow to swap in" is
                        # self._swap_shadow_created/_swap_table -- leaving
                        # those set here (as the on_error: skip fallback
                        # below correctly does, since ITS engine loop keeps
                        # sending batches) would make finalize_sync promote
                        # an incomplete, multi-batch shadow into the live
                        # table instead of leaving it untouched.
                        cur = conn.cursor()
                        self._drop_owned_swap_shadow(cur, shadow)
                        conn.commit()
                        self._reset_swap_state()
                        return result
                    if not self._recover_row_savepoint(conn, cur):
                        # conn.rollback() already ran inside
                        # _recover_row_savepoint's own fallback -- e.g. a
                        # deadlock already forced the whole transaction to
                        # roll back (#1139).
                        self._mark_batch_aborted(result, records, i)
                        if not shadow_preexisted:
                            # The shadow's own CREATE happened in that same
                            # transaction on this first-batch call, so it's
                            # gone too; drop it defensively and reset state
                            # so finalize_sync doesn't try to swap in a
                            # partial/nonexistent shadow. If the shadow
                            # already held earlier batches' committed rows,
                            # leave it -- only this batch's own rows were
                            # rolled back, not theirs.
                            cur = conn.cursor()
                            self._drop_owned_swap_shadow(cur, shadow)
                            conn.commit()
                            self._reset_swap_state()
                        return result
            base_index += len(run_records)

        conn.commit()
        return result

    def supported_modes(self) -> frozenset[str]:
        """Declare the advanced sync modes implemented by Postgres (#1042)."""
        return frozenset({"replace", "mirror"})

    def _shadow_name(self, table: str) -> str:
        return _with_relation_suffix(table, "__drt_swap")

    def _old_name(self, table: str) -> str:
        return _with_relation_suffix(table, "__drt_old")

    def _complete_swap(self, conn: Any, cur: Any, table: str, shadow: str) -> None:
        """PG swap: two ``ALTER TABLE ... RENAME TO`` and the ``DROP`` of the old
        table under one commit.

        Views, materialized views and foreign keys follow the renamed table, not
        the name, so the drop fails when any exist. In one transaction that leaves
        the live table as it was. With a separate commit the new table was already
        live, those objects kept reading the old one, and every later run failed
        because the old name was still taken.
        """
        from psycopg2 import sql as _pgsql

        old = self._old_name(table)
        # The shadow is the first relation locked in the cutover transaction.
        # Its OID is the run's ownership proof; a same-name replacement is
        # never promoted or cleaned up by this run.
        self._lock_and_verify_swap_shadow(cur, shadow)
        # Block concurrent DDL, so that nothing changes between the checks and
        # metadata snapshots below and the renames.
        cur.execute(
            _pgsql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(_qualified_ident(table))
        )
        self._ensure_swap_compatible(cur, table)
        self._ensure_swap_owner_transfer_permitted(cur, table)
        # The target may have acquired RLS after the last load batch. Recheck
        # immediately before any rename; all later cutover work is in this
        # same transaction, so a refusal leaves the live table untouched.
        self._ensure_swap_has_no_rls(cur, table)
        owner_name, table_acl, column_acl = self._snapshot_table_privileges(cur, table)
        owned_sequences = self._owned_sequences(cur, table)
        # Read the definitions before renaming, so that a self-referencing
        # key still names the live table and resolves to the promoted one.
        foreign_keys = self._outgoing_foreign_keys(cur, table)

        # Single transaction: original->old, shadow->original.
        # ALTER TABLE ... RENAME TO takes a bare relation name on the RHS;
        # the schema is preserved automatically.
        cur.execute(
            _pgsql.SQL("ALTER TABLE {} RENAME TO {}").format(
                _qualified_ident(table),
                _pgsql.Identifier(_relation_name(old)),
            )
        )
        cur.execute(
            _pgsql.SQL("ALTER TABLE {} RENAME TO {}").format(
                _qualified_ident(shadow),
                _pgsql.Identifier(_relation_name(table)),
            )
        )

        self._carry_identity_positions(cur, old=old, new=table)

        # CREATE TABLE ... LIKE can pick up the current role's default ACLs.
        # Clear those ACLs from the promoted table, then reproduce the live
        # table's table- and column-level grants exactly, including PUBLIC and
        # grant options. Do this before changing ownership so the swap role
        # still has the authority it had when it created the shadow.
        self._restore_table_privileges(
            cur,
            table,
            owner_name=owner_name,
            table_acl=table_acl,
            column_acl=column_acl,
        )

        # A SERIAL default in the shadow still points at the original
        # sequence. Re-own it before dropping the old table, without CASCADE,
        # so PostgreSQL does not remove the sequence with the old relation.
        for sequence, column in owned_sequences:
            cur.execute(
                _pgsql.SQL("ALTER SEQUENCE {} OWNED BY {}.{}").format(
                    _qualified_ident(sequence),
                    _qualified_ident(table),
                    _pgsql.Identifier(column),
                )
            )

        cur.execute(_pgsql.SQL("DROP TABLE {}").format(_qualified_ident(old)))
        # LIKE does not copy foreign keys. Adding them validates the new rows;
        # a violation rolls the whole cutover back.
        for name, definition in foreign_keys:
            cur.execute(
                _pgsql.SQL("ALTER TABLE {} ADD CONSTRAINT {} {}").format(
                    _qualified_ident(table),
                    _pgsql.Identifier(name),
                    _pgsql.SQL(definition),
                )
            )
        conn.commit()

    def _outgoing_foreign_keys(self, cur: Any, table: str) -> list[tuple[str, str]]:
        """Return ``(name, definition)`` for the foreign keys declared on *table*."""
        schema, relation = _split_qualified(table)
        schema_predicate = "current_schema()" if schema is None else "%s"
        query = (
            "SELECT con.conname, pg_get_constraintdef(con.oid) "
            "FROM pg_constraint con JOIN pg_class c ON c.oid = con.conrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE con.contype = 'f' AND con.conparentid = 0 "
            f"AND n.nspname = {schema_predicate} AND c.relname = %s ORDER BY con.conname"
        )
        params: tuple[Any, ...] = (relation,) if schema is None else (schema, relation)
        cur.execute(query, params)
        return [(str(row[0]), str(row[1])) for row in cur.fetchall()]

    def _carry_identity_positions(self, cur: Any, *, old: str, new: str) -> None:
        """Keep identity columns from handing out values already in use.

        The promoted table's identity sequences start over, so move each one
        past the old sequence's position and past the loaded values.
        """
        from psycopg2 import sql as _pgsql

        promoted = self._identity_sequences(cur, new)
        for column, (sequence, increment) in self._identity_sequences(cur, old).items():
            positions: list[tuple[int, bool]] = []
            for name in (sequence, promoted[column][0]):
                cur.execute(f"SELECT last_value, is_called FROM {name}")
                last_value, is_called = cur.fetchone()
                positions.append((int(last_value), bool(is_called)))
            (old_value, old_called), (new_value, new_called) = positions
            ahead = (old_value - new_value) * increment
            if ahead > 0 or (ahead == 0 and old_called and not new_called):
                new_value, new_called = old_value, old_called
                cur.execute(
                    "SELECT setval(%s, %s, %s)", (promoted[column][0], old_value, old_called)
                )
            # Rows may carry explicit ids, which do not advance the sequence.
            extreme = "max" if increment > 0 else "min"
            cur.execute(
                _pgsql.SQL("SELECT {}({}) FROM {}").format(
                    _pgsql.SQL(extreme), _pgsql.Identifier(column), _qualified_ident(new)
                )
            )
            row = cur.fetchone()
            if row is None or row[0] is None:
                continue
            beyond = (int(row[0]) - new_value) * increment
            if beyond > 0 or (beyond == 0 and not new_called):
                cur.execute("SELECT setval(%s, %s, true)", (promoted[column][0], int(row[0])))

    def _identity_sequences(self, cur: Any, table: str) -> dict[str, tuple[str, int]]:
        """Return ``column -> (quoted sequence name, increment)`` for identity columns."""
        schema, relation = _split_qualified(table)
        schema_predicate = "current_schema()" if schema is None else "%s"
        query = (
            "SELECT a.attname, format('%%I.%%I', seq_n.nspname, seq.relname), s.seqincrement "
            "FROM pg_attribute a "
            "JOIN pg_class c ON c.oid = a.attrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_depend d ON d.refobjid = c.oid AND d.refobjsubid = a.attnum "
            "AND d.deptype = 'i' "
            "JOIN pg_class seq ON seq.oid = d.objid "
            "JOIN pg_namespace seq_n ON seq_n.oid = seq.relnamespace "
            "JOIN pg_sequence s ON s.seqrelid = seq.oid "
            f"WHERE a.attidentity <> '' AND n.nspname = {schema_predicate} "
            "AND c.relname = %s"
        )
        params: tuple[Any, ...] = (relation,) if schema is None else (schema, relation)
        cur.execute(query, params)
        return {str(row[0]): (str(row[1]), int(row[2])) for row in cur.fetchall()}

    def _ensure_swap_has_no_rls(self, cur: Any, table: str) -> None:
        """Refuse swap for a table with any row-level security metadata."""
        schema, relation = _split_qualified(table)
        query = (
            "SELECT c.relrowsecurity, c.relforcerowsecurity, "
            "EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid) "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = "
            + ("current_schema()" if schema is None else "%s")
            + " AND c.relname = %s"
        )
        params: tuple[Any, ...] = (relation,) if schema is None else (schema, relation)
        cur.execute(query, params)
        row = cur.fetchone()
        if row is not None and any(bool(value) for value in row):
            raise ValueError(
                f"replace_strategy: swap is not supported for PostgreSQL table {table!r} "
                "with row-level security enabled, forced, or policies present; "
                "use replace_strategy: truncate"
            )

    def _snapshot_table_privileges(
        self, cur: Any, table: str
    ) -> tuple[
        str,
        list[tuple[int, str, str, bool]],
        dict[str, list[tuple[int, str, str, bool]]],
    ]:
        """Read effective table/column ACLs, including implicit owner ACLs."""
        schema, relation = _split_qualified(table)
        schema_predicate = "current_schema()" if schema is None else "%s"
        table_query = (
            "SELECT c.relowner, pg_get_userbyid(c.relowner), acl.grantee, "
            "pg_get_userbyid(acl.grantee), acl.privilege_type, acl.is_grantable "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "CROSS JOIN LATERAL aclexplode(COALESCE(c.relacl, acldefault('r', c.relowner))) acl "
            f"WHERE n.nspname = {schema_predicate} AND c.relname = %s"
        )
        params: tuple[Any, ...] = (relation,) if schema is None else (schema, relation)
        cur.execute(table_query, params)
        rows = cur.fetchall()
        if not rows:
            raise ValueError(f"PostgreSQL table {table!r} disappeared during swap")

        owner_name = str(rows[0][1])
        table_acl = [(int(row[2]), str(row[3]), str(row[4]).upper(), bool(row[5])) for row in rows]

        column_query = (
            "SELECT a.attname, acl.grantee, pg_get_userbyid(acl.grantee), "
            "acl.privilege_type, acl.is_grantable "
            "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 "
            "AND NOT a.attisdropped "
            # A NULL attacl means no explicit column grants; table ACLs still
            # provide the owner's and any table-level privileges.
            "CROSS JOIN LATERAL aclexplode(a.attacl) acl "
            f"WHERE n.nspname = {schema_predicate} AND c.relname = %s"
        )
        cur.execute(column_query, params)
        column_acl: dict[str, list[tuple[int, str, str, bool]]] = {}
        for row in cur.fetchall():
            column_acl.setdefault(str(row[0]), []).append(
                (int(row[1]), str(row[2]), str(row[3]).upper(), bool(row[4]))
            )
        return owner_name, table_acl, column_acl

    def _owned_sequences(self, cur: Any, table: str) -> list[tuple[str, str]]:
        """Return ``(sequence, column)`` pairs owned by columns of *table*."""
        schema, relation = _split_qualified(table)
        schema_predicate = "current_schema()" if schema is None else "%s"
        query = (
            "SELECT seq_n.nspname, seq.relname, a.attname "
            "FROM pg_class t JOIN pg_namespace t_n ON t_n.oid = t.relnamespace "
            "JOIN pg_depend d ON d.refobjid = t.oid AND d.refobjsubid > 0 "
            "AND d.deptype = 'a' "
            "JOIN pg_class seq ON seq.oid = d.objid AND seq.relkind = 'S' "
            "JOIN pg_namespace seq_n ON seq_n.oid = seq.relnamespace "
            "JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = d.refobjsubid "
            f"WHERE t_n.nspname = {schema_predicate} AND t.relname = %s"
        )
        params: tuple[Any, ...] = (relation,) if schema is None else (schema, relation)
        cur.execute(query, params)
        return [(_join_qualified(str(row[0]), str(row[1])), str(row[2])) for row in cur.fetchall()]

    def _restore_table_privileges(
        self,
        cur: Any,
        table: str,
        *,
        owner_name: str,
        table_acl: list[tuple[int, str, str, bool]],
        column_acl: dict[str, list[tuple[int, str, str, bool]]],
    ) -> None:
        """Replace the promoted table's ACLs and owner with the live ones."""
        from psycopg2 import sql as _pgsql

        (
            _current_owner_name,
            current_table_acl,
            current_column_acl,
        ) = self._snapshot_table_privileges(cur, table)
        # The owner changes first: a SERIAL sequence can only be attached to a
        # table with the same owner, and ALTER OWNER is transactional.
        # Avoid the transfer entirely when CREATE TABLE LIKE already gave the
        # promoted shadow the live table's owner.
        if _current_owner_name != owner_name:
            cur.execute(
                _pgsql.SQL("ALTER TABLE {} OWNER TO {}").format(
                    _qualified_ident(table), _pgsql.Identifier(owner_name)
                )
            )
            # Read the ACL again: the transfer renames the owner's entries.
            _, current_table_acl, current_column_acl = self._snapshot_table_privileges(cur, table)
        cur.execute(
            _pgsql.SQL("REVOKE ALL PRIVILEGES ON TABLE {} FROM PUBLIC").format(
                _qualified_ident(table)
            )
        )
        for grantee_oid, grantee_name, privilege, _grantable in {
            (row[0], row[1], row[2], row[3]) for row in current_table_acl
        }:
            if privilege not in _POSTGRES_TABLE_PRIVILEGES:
                raise ValueError(f"unsupported PostgreSQL table privilege {privilege!r}")
            cur.execute(
                _pgsql.SQL("REVOKE {} ON TABLE {} FROM {}").format(
                    _pgsql.SQL(privilege),
                    _qualified_ident(table),
                    _postgres_grantee(grantee_oid, grantee_name),
                )
            )

        for column, entries in current_column_acl.items():
            for grantee_oid, grantee_name, privilege, _grantable in {
                (row[0], row[1], row[2], row[3]) for row in entries
            }:
                if privilege not in _POSTGRES_COLUMN_PRIVILEGES:
                    raise ValueError(f"unsupported PostgreSQL column privilege {privilege!r}")
                cur.execute(
                    _pgsql.SQL("REVOKE {} ({}) ON TABLE {} FROM {}").format(
                        _pgsql.SQL(privilege),
                        _pgsql.Identifier(column),
                        _qualified_ident(table),
                        _postgres_grantee(grantee_oid, grantee_name),
                    )
                )

        for grantee_oid, grantee_name, privilege, grantable in table_acl:
            if privilege not in _POSTGRES_TABLE_PRIVILEGES:
                raise ValueError(f"unsupported PostgreSQL table privilege {privilege!r}")
            grant_option = _pgsql.SQL(" WITH GRANT OPTION") if grantable else _pgsql.SQL("")
            cur.execute(
                _pgsql.SQL("GRANT {} ON TABLE {} TO {}{}").format(
                    _pgsql.SQL(privilege),
                    _qualified_ident(table),
                    _postgres_grantee(grantee_oid, grantee_name),
                    grant_option,
                )
            )

        for column, entries in column_acl.items():
            for grantee_oid, grantee_name, privilege, grantable in entries:
                if privilege not in _POSTGRES_COLUMN_PRIVILEGES:
                    raise ValueError(f"unsupported PostgreSQL column privilege {privilege!r}")
                grant_option = _pgsql.SQL(" WITH GRANT OPTION") if grantable else _pgsql.SQL("")
                cur.execute(
                    _pgsql.SQL("GRANT {} ({}) ON TABLE {} TO {}{}").format(
                        _pgsql.SQL(privilege),
                        _pgsql.Identifier(column),
                        _qualified_ident(table),
                        _postgres_grantee(grantee_oid, grantee_name),
                        grant_option,
                    )
                )

    def _build_mirror_delete(
        self,
        table: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        scope_cols: list[str] | None = None,
        scopes: list[tuple[Any, ...]] | None = None,
        negate: bool = True,
    ) -> tuple[Any, Any]:
        """Postgres mirror ``DELETE`` builder (#719 phase 2b) — returns a
        ``(psycopg2.sql.Composed, tuple)`` pair.

        Strategy: composite ``[NOT] IN`` with a *single* server-side
        parameter per clause — psycopg2 expands a ``tuple`` (single-column
        key) or a ``tuple of tuples`` (composite key) into the right SQL, so
        no placeholder list is built here. ``negate=True`` gives the
        destination-strategy ``NOT IN`` form, ``negate=False`` the
        tracked-strategy ``IN`` form (#686). ``scope_cols``/``scopes``
        prepend the mirror.scope restriction (#687).
        """
        from psycopg2 import sql as _pgsql

        op = "NOT IN" if negate else "IN"
        scope_clause = _pgsql.SQL("")
        scope_params: tuple[Any, ...] = ()
        if scope_cols and scopes:
            if len(scope_cols) == 1:
                scope_clause = _pgsql.SQL("{} IN %s AND ").format(_pgsql.Identifier(scope_cols[0]))
                scope_params = (tuple(s[0] for s in scopes),)
            else:
                scope_tuple = _pgsql.SQL("({})").format(
                    _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in scope_cols)
                )
                scope_clause = _pgsql.SQL("{} IN %s AND ").format(scope_tuple)
                scope_params = (tuple(tuple(s) for s in scopes),)
        if len(upsert_cols) == 1:
            # Single-column form: DELETE WHERE [scope IN %s AND] col [NOT] IN %s
            stmt = _pgsql.SQL("DELETE FROM {} WHERE {}{} " + op + " %s").format(
                _qualified_ident(table),
                scope_clause,
                _pgsql.Identifier(upsert_cols[0]),
            )
            params: tuple[Any, ...] = (
                *scope_params,
                tuple(k[0] for k in keys),
            )
        else:
            # Composite form: DELETE WHERE [scope IN %s AND] (c1, c2) [NOT] IN %s
            col_tuple = _pgsql.SQL("({})").format(
                _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in upsert_cols)
            )
            stmt = _pgsql.SQL("DELETE FROM {} WHERE {}{} " + op + " %s").format(
                _qualified_ident(table),
                scope_clause,
                col_tuple,
            )
            params = (*scope_params, tuple(keys))
        return stmt, params

    def _supports_runtime_delete_guards(self) -> bool:
        return True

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
    ) -> tuple[Any, Any]:
        """Count the exact Postgres mirror predicate (or scoped baseline)."""
        from psycopg2 import sql as _pgsql

        scope_predicate = _pgsql.SQL("")
        scope_params: tuple[Any, ...] = ()
        if scope_cols and scopes:
            if len(scope_cols) == 1:
                scope_predicate = _pgsql.SQL("{} IN %s").format(_pgsql.Identifier(scope_cols[0]))
                scope_params = (tuple(scope[0] for scope in scopes),)
            else:
                scope_tuple = _pgsql.SQL("({})").format(
                    _pgsql.SQL(", ").join(_pgsql.Identifier(col) for col in scope_cols)
                )
                scope_predicate = _pgsql.SQL("{} IN %s").format(scope_tuple)
                scope_params = (tuple(tuple(scope) for scope in scopes),)

        if baseline:
            if scope_cols and scopes:
                return (
                    _pgsql.SQL("SELECT COUNT(*) FROM {} WHERE {}").format(
                        _qualified_ident(table), scope_predicate
                    ),
                    scope_params,
                )
            return (
                _pgsql.SQL("SELECT COUNT(*) FROM {}").format(_qualified_ident(table)),
                (),
            )

        op = "NOT IN" if negate else "IN"
        if len(upsert_cols) == 1:
            key_predicate = _pgsql.SQL("{} " + op + " %s").format(_pgsql.Identifier(upsert_cols[0]))
            key_params: tuple[Any, ...] = (tuple(key[0] for key in keys),)
        else:
            key_tuple = _pgsql.SQL("({})").format(
                _pgsql.SQL(", ").join(_pgsql.Identifier(col) for col in upsert_cols)
            )
            key_predicate = _pgsql.SQL("{} " + op + " %s").format(key_tuple)
            key_params = (tuple(keys),)
        predicate = key_predicate
        if scope_cols and scopes:
            predicate = _pgsql.SQL("{} AND {}").format(scope_predicate, key_predicate)
        return (
            _pgsql.SQL("SELECT COUNT(*) FROM {} WHERE {}").format(
                _qualified_ident(table), predicate
            ),
            (*scope_params, *key_params),
        )

    def _build_table_count(self, table: str) -> Any:
        from psycopg2 import sql as _pgsql

        return _pgsql.SQL("SELECT COUNT(*) FROM {}").format(_qualified_ident(table))

    def _build_swap_delete_count(self, table: str, shadow: str, upsert_cols: list[str]) -> Any:
        """Count live keys absent from the shadow using PG's NULL-safe equality."""
        from psycopg2 import sql as _pgsql

        equality = _pgsql.SQL(" AND ").join(
            _pgsql.SQL("l.{} IS NOT DISTINCT FROM s.{}").format(
                _pgsql.Identifier(column), _pgsql.Identifier(column)
            )
            for column in upsert_cols
        )
        return _pgsql.SQL(
            "SELECT COUNT(*) FROM {} AS l WHERE NOT EXISTS (SELECT 1 FROM {} AS s WHERE {})"
        ).format(_qualified_ident(table), _qualified_ident(shadow), equality)

    def _lock_swap_tables(self, cur: Any, table: str, shadow: str) -> None:
        """Hold the live and shadow tables stable from guard count through rename commit."""
        from psycopg2 import sql as _pgsql

        self._lock_and_verify_swap_shadow(cur, shadow)
        cur.execute(
            _pgsql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(_qualified_ident(table))
        )

    def _build_drop_table(self, table: str) -> Any:
        from psycopg2 import sql as _pgsql

        return _pgsql.SQL("DROP TABLE IF EXISTS {}").format(_qualified_ident(table))

    # --- tracked-mirror state hooks (#686 / #695, #719 phase 2b) -----------
    def _state_table_ident(self, config: Any) -> tuple[Any, Any, Any]:
        """State table lives in the target table's schema; ``to_regclass``
        takes the *unquoted* qualified name as a bound parameter."""
        from drt.destinations._mirror_state import STATE_TABLE

        schema, _relation = _split_qualified(config.table)
        qualified = _join_qualified(schema, STATE_TABLE)
        return _qualified_ident(qualified), schema, qualified

    def _state_table_exists(self, cur: Any, scope: Any, raw: str) -> bool:
        cur.execute("SELECT to_regclass(%s)", (raw,))
        return cur.fetchone()[0] is not None

    def _create_state_table(self, cur: Any, ident: Any) -> None:
        from psycopg2 import sql as _pgsql

        cur.execute(
            _pgsql.SQL(
                "CREATE TABLE IF NOT EXISTS {} ("
                "sync_name VARCHAR(255) NOT NULL, "
                "key_hash CHAR(64) NOT NULL, "
                "key_json TEXT NOT NULL, "
                "scope_spec TEXT, "
                "scope_key TEXT, "
                "PRIMARY KEY (sync_name, key_hash))"
            ).format(ident)
        )

    def _state_scope_columns_exist(self, cur: Any, scope: Any, raw: str) -> bool:
        cur.execute(
            "SELECT COUNT(*) FROM pg_attribute "
            "WHERE attrelid = to_regclass(%s) "
            "AND attname IN ('scope_spec', 'scope_key') "
            "AND NOT attisdropped",
            (raw,),
        )
        row = cur.fetchone()
        return bool(row is not None and row[0] == 2)

    def _add_state_scope_columns(self, cur: Any, ident: Any) -> None:
        from psycopg2 import sql as _pgsql

        cur.execute(
            _pgsql.SQL(
                "ALTER TABLE {} ADD COLUMN IF NOT EXISTS scope_spec TEXT, "
                "ADD COLUMN IF NOT EXISTS scope_key TEXT"
            ).format(ident)
        )

    def _state_sql(self, template: str, ident: Any) -> Any:
        from psycopg2 import sql as _pgsql

        return _pgsql.SQL(template).format(ident)

    def list_orphan_swap_tables(
        self,
        config: DestinationConfig,
        base_table: str,
        older_than: timedelta | None = None,
    ) -> list[str]:
        """Detect orphan swap tables for the current sync's base table.

        PostgreSQL does not expose a reliable creation timestamp for tables in
        standard catalogs, so *older_than* is best-effort and currently only
        affects logging. The lookup is scoped to the current sync's base table
        so one sync never sees another sync's shadow tables.

        Args:
            config: Postgres destination configuration.
            base_table: The current sync's base table name. May be schema-
                qualified (e.g. ``public.users``); only the table component is
                used to derive the shadow name.
            older_than: Optional age filter in hours.

        Returns:
            Fully qualified ``schema.table`` names for orphan swap tables.

        Raises:
            Exception: If the catalog query fails.
        """
        assert isinstance(config, PostgresDestinationConfig)

        shadow_name = f"{base_table.rsplit('.', 1)[-1]}__drt_swap"
        schema_name = config.table.rsplit(".", 1)[0] if "." in config.table else None

        if older_than is not None:
            # Best-effort: PostgreSQL doesn't store table creation timestamp
            logging.getLogger(__name__).info(
                "older_than filter requested but not supported for Postgres; returning all matches"
            )

        conn = self._connect(config)
        try:
            cur = conn.cursor()
            query = [
                "SELECT table_schema, table_name",
                "FROM information_schema.tables",
                "WHERE table_type = 'BASE TABLE'",
                "  AND table_name = %s",
                "  AND table_schema NOT IN ('pg_catalog', 'information_schema')",
            ]
            params: list[Any] = [shadow_name]
            if schema_name:
                query.append("  AND table_schema = %s")
                params.append(schema_name)
            cur.execute("\n".join(query), tuple(params))
            rows = cur.fetchall()
            result: list[str] = []
            for schema, name in rows:
                # Defensive: ensure exact shadow name matches the current sync.
                if name == shadow_name:
                    result.append(f"{schema}.{name}")
            return result
        finally:
            conn.close()

    def drop_orphan_swap_tables(
        self, config: DestinationConfig, tables: list[str]
    ) -> tuple[list[str], list[str]]:
        """Drop the given orphan swap tables and return (dropped, failed).

        This enforces safety checks (only drop tables ending with
        ``__drt_swap``) and performs the DROP using the destination's
        connection. Returns two lists: successfully dropped tables and
        tables that failed to drop.

        Each table drop is independently committed to ensure that failure
        of one table does not rollback successful drops of others.
        """
        assert isinstance(config, PostgresDestinationConfig)

        dropped: list[str] = []
        failed: list[str] = []

        conn = self._connect(config)
        try:
            for full_name in tables:
                # Validate format: must be exactly schema.table
                if not full_name or full_name.count(".") != 1:
                    failed.append(full_name)
                    continue

                schema, table = full_name.split(".", 1)
                if not schema or not table:
                    failed.append(full_name)
                    continue

                # Validate suffix: must end with __drt_swap
                if not table.endswith("__drt_swap"):
                    failed.append(full_name)
                    continue

                try:
                    cur = conn.cursor()
                    # Ensure we have psycopg2.sql available; import lazily if needed
                    _sql = sql
                    if _sql is None:
                        from psycopg2 import sql as _sql  # type: ignore

                    cur.execute(
                        _sql.SQL("DROP TABLE IF EXISTS {}.{}").format(
                            _sql.Identifier(schema), _sql.Identifier(table)
                        )
                    )
                    conn.commit()
                    dropped.append(full_name)
                except Exception:
                    # Try to rollback this attempt and record failure
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    failed.append(full_name)
        finally:
            conn.close()

        return dropped, failed

    def _load_upsert(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        config: PostgresDestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """One transaction/commit for the whole batch (unchanged by #1091 —
        see that issue for why the write statement is now built per
        contiguous key-signature run instead of once for the whole batch:
        a heterogeneous batch's run boundaries never span more than one
        ``_load_upsert`` call, so ``on_error: fail``'s existing
        stop-and-roll-back-the-whole-call semantics are untouched).

        Each row's statement runs inside its own ``SAVEPOINT`` under
        ``on_error: skip`` (#1136): a failed statement aborts the whole
        Postgres transaction, so recovering the connection for the next
        row previously meant a full ``conn.rollback()`` that also
        discarded every earlier successful row in this same call that
        hadn't been committed yet, even though ``result.success`` had
        already counted them. ``ROLLBACK TO SAVEPOINT`` recovers from just
        this row's failure instead. Skipped entirely under ``on_error:
        fail`` (Codex review on #1139) — see ``_load_replace``'s docstring.
        """
        result = SyncResult()
        policy = sync_options.match_policy
        schema_map = self._resolve_schema(config)
        use_savepoint = sync_options.on_error == "skip"
        no_match_indices: set[int] = set()

        self._validate_write_policy_overrides(sync_options, schema_map)

        base_index = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            update_cols = [c for c in run_columns if c not in config.upsert_key]
            # write_policy: fill_empty (#1238): these columns keep a non-empty destination value.
            fill_cols = sync_options.fill_empty_columns(update_cols)

            # match_policy (#757) picks the write shape and, for the narrowed
            # policies, the parameter order. Postgres has clean rowcount
            # semantics: ON CONFLICT DO NOTHING reports rows *inserted* (0 ==
            # already existed), and UPDATE reports rows *matched* (0 == no
            # such row) regardless of whether any value actually changed —
            # so cur.rowcount == 0 is an exact "skipped, no match" signal for
            # both narrowed policies.
            if policy == "create_only":
                query = PostgresDestination._build_create_only_sql(
                    config.table, run_columns, config.upsert_key
                )
                value_cols = run_columns
            elif policy == "update_only":
                if not update_cols:
                    raise ValueError(
                        "sync.match_policy: update_only needs at least one non-key "
                        "column to update, but every column is in upsert_key."
                    )
                query = PostgresDestination._build_update_only_sql(
                    config.table, update_cols, config.upsert_key, fill_cols
                )
                # UPDATE ... SET <update_cols> WHERE <upsert_key>: SET params
                # first, then the WHERE key params.
                value_cols = update_cols + config.upsert_key
            else:
                query = PostgresDestination._build_upsert_sql(
                    config.table,
                    run_columns,
                    config.upsert_key,
                    update_cols,
                    fill_cols,
                )
                value_cols = run_columns

            for local_i, record in enumerate(run_records):
                i = base_index + local_i
                try:
                    if use_savepoint:
                        cur.execute(f"SAVEPOINT {_ROW_SAVEPOINT}")
                    values = [
                        _serialize_value(record.get(c), c, config.json_columns, schema_map)
                        for c in value_cols
                    ]
                    cur.execute(query, values)
                    # cur.rowcount must be captured now, before RELEASE
                    # SAVEPOINT below overwrites it with that statement's
                    # own rowcount.
                    no_match = policy in ("create_only", "update_only") and cur.rowcount == 0
                    if use_savepoint:
                        # #1139 round 6: apply the accounting only after
                        # RELEASE SAVEPOINT itself succeeds -- see
                        # _load_replace's comment for why.
                        cur.execute(f"RELEASE SAVEPOINT {_ROW_SAVEPOINT}")
                    if no_match:
                        result.skipped += 1
                        result.skipped_no_match += 1  # #757 — no create/update target
                        no_match_indices.add(i)
                    else:
                        result.success += 1
                except Exception as e:
                    self._record_row_error(result, i, record, e)
                    if sync_options.on_error == "fail":
                        conn.rollback()
                        self._mark_batch_aborted(
                            result, records, i, exclude_indices=frozenset(no_match_indices)
                        )
                        return result
                    if not self._recover_row_savepoint(conn, cur):
                        # The row-level savepoint rollback itself failed
                        # (e.g. a deadlock already forced the whole
                        # transaction to roll back) -- every row this call
                        # counted so far, including earlier successes, was
                        # discarded with it (#1139). no_match_indices are
                        # excluded from the resulting failures: a
                        # match_policy row already resolved to "no
                        # create/update target" wrote nothing either way,
                        # so the rollback doesn't change that outcome, and
                        # it must not be double-counted as both skipped
                        # and failed (Codex review round 4).
                        self._mark_batch_aborted(
                            result, records, i, exclude_indices=frozenset(no_match_indices)
                        )
                        return result
                    continue
            base_index += len(run_records)

        conn.commit()
        return result

    @staticmethod
    def _build_insert_sql(table: str, columns: list[str]) -> Any:
        from psycopg2 import sql as _pgsql

        if not columns:
            # A run of genuinely empty records (#1091, caught in Codex
            # review on #1135): replace mode skips upsert_key validation
            # (its write never references upsert_key at all), so a batch
            # can legitimately contain a record with no populated fields
            # at all. ``INSERT INTO t () VALUES ()`` is invalid Postgres
            # syntax -- an empty column/value list needs ``DEFAULT VALUES``.
            return _pgsql.SQL("INSERT INTO {} DEFAULT VALUES").format(_qualified_ident(table))
        return _pgsql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
            _qualified_ident(table),
            _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in columns),
            _pgsql.SQL(", ").join(_pgsql.Placeholder() for _ in columns),
        )

    @staticmethod
    def _build_upsert_sql(
        table: str,
        columns: list[str],
        upsert_key: list[str],
        update_cols: list[str],
        fill_cols: set[str] | frozenset[str] = frozenset(),
    ) -> Any:
        from psycopg2 import sql as _pgsql

        # fill_empty (#1238): in ON CONFLICT ... DO UPDATE an unqualified column name is
        # ambiguous between the target row and EXCLUDED, so the target gets an alias.
        alias = _pgsql.Identifier("_drt_target")
        if update_cols:
            set_clause = _pgsql.SQL(", ").join(
                # Keep the stored value unless it is NULL, '' or only spaces. The ::text cast
                # is for the comparison only, so it is valid for every column type (a
                # number or boolean is "empty" only when NULL); btrim also makes a CHAR(n)
                # column's padding irrelevant, matching how the diff reads the value.
                _pgsql.SQL(
                    "{col} = CASE WHEN {t}.{col} IS NULL OR btrim({t}.{col}::text) = '' "
                    "THEN EXCLUDED.{col} ELSE {t}.{col} END"
                ).format(col=_pgsql.Identifier(c), t=alias)
                if c in fill_cols
                else _pgsql.SQL("{} = EXCLUDED.{}").format(
                    _pgsql.Identifier(c), _pgsql.Identifier(c)
                )
                for c in update_cols
            )
            conflict_action = _pgsql.SQL("DO UPDATE SET ") + set_clause
        else:
            conflict_action = _pgsql.SQL("DO NOTHING")

        target = _qualified_ident(table)
        if fill_cols and update_cols:
            target = _pgsql.SQL("{} AS {}").format(target, alias)
        return _pgsql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) {}").format(
            target,
            _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in columns),
            _pgsql.SQL(", ").join(_pgsql.Placeholder() for _ in columns),
            _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in upsert_key),
            conflict_action,
        )

    @staticmethod
    def _build_create_only_sql(table: str, columns: list[str], upsert_key: list[str]) -> Any:
        """``match_policy: create_only`` (#757) — insert only rows not yet present.

        ``ON CONFLICT (key) DO NOTHING`` so existing rows are left untouched;
        ``cur.rowcount`` is then the inserted count (0 == the row already
        existed → skipped).
        """
        from psycopg2 import sql as _pgsql

        return _pgsql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING").format(
            _qualified_ident(table),
            _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in columns),
            _pgsql.SQL(", ").join(_pgsql.Placeholder() for _ in columns),
            _pgsql.SQL(", ").join(_pgsql.Identifier(c) for c in upsert_key),
        )

    @staticmethod
    def _build_update_only_sql(
        table: str,
        update_cols: list[str],
        upsert_key: list[str],
        fill_cols: set[str] | frozenset[str] = frozenset(),
    ) -> Any:
        """``match_policy: update_only`` (#757) — update only rows that exist.

        A plain ``UPDATE ... SET <cols> WHERE <key>`` never inserts, so rows
        with no destination match are left alone; ``cur.rowcount`` is the
        matched-row count (0 == no such row → skipped). Params bind SET columns
        first, then the WHERE key columns.
        """
        from psycopg2 import sql as _pgsql

        set_clause = _pgsql.SQL(", ").join(
            _pgsql.SQL(
                "{col} = CASE WHEN {col} IS NULL OR btrim({col}::text) = '' "
                "THEN {ph} ELSE {col} END"
            ).format(col=_pgsql.Identifier(c), ph=_pgsql.Placeholder())
            if c in fill_cols
            else _pgsql.SQL("{} = {}").format(_pgsql.Identifier(c), _pgsql.Placeholder())
            for c in update_cols
        )
        where_clause = _pgsql.SQL(" AND ").join(
            _pgsql.SQL("{} = {}").format(_pgsql.Identifier(c), _pgsql.Placeholder())
            for c in upsert_key
        )
        return _pgsql.SQL("UPDATE {} SET {} WHERE {}").format(
            _qualified_ident(table), set_clause, where_clause
        )

    def supported_match_policies(self) -> frozenset[str]:
        """Postgres honours all three ``match_policy`` values (#757)."""
        return frozenset({"upsert", "update_only", "create_only"})

    def supported_write_policies(self) -> frozenset[str]:
        """Postgres honours ``write_policy: fill_empty`` in the upsert update clause (#1238)."""
        return frozenset({"overwrite", "fill_empty"})

    # --- dialect hooks (#719) ---------------------------------------------
    def _dialect_connect(self, config: Any, query_tags: dict[str, str] | None = None) -> Any:
        if query_tags is None:
            return self._connect(config)  # _connect is @classmethod(config) — #723
        return self._connect(config, query_tags=query_tags)

    def _qualify_ident(self, name: str) -> Any:
        return _qualified_ident(name)  # module-level fn

    @classmethod
    def _connect(
        cls,
        config: PostgresDestinationConfig,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Any:
        try:
            import psycopg2
        except ImportError as e:
            raise ImportError(
                "PostgreSQL destination requires: pip install drt-core[postgres]"
            ) from e

        # Connection string takes precedence
        conn_str = (
            resolve_env(None, config.connection_string_env)
            if config.connection_string_env
            else None
        )
        if conn_str:
            dsn_kwargs: dict[str, Any] = {}
            if query_tags is not None and postgres_application_name_is_available(conn_str):
                dsn_kwargs["application_name"] = render_postgres_application_name(query_tags)
            return psycopg2.connect(conn_str, **dsn_kwargs)

        # Fall back to individual parameters
        host = resolve_env(config.host, config.host_env)
        dbname = resolve_env(config.dbname, config.dbname_env)
        user = resolve_env(config.user, config.user_env)
        password = resolve_env(config.password, config.password_env)

        if not host:
            raise ValueError("PostgreSQL destination: host could not be resolved.")
        if not dbname:
            raise ValueError("PostgreSQL destination: dbname could not be resolved.")

        kwargs: dict[str, Any] = {
            "host": host,
            "port": config.port,
            "dbname": dbname,
            "user": user,
            "password": password,
        }
        if query_tags is not None and postgres_application_name_is_available(None):
            kwargs["application_name"] = render_postgres_application_name(query_tags)

        if config.ssl and config.ssl.enabled:
            kwargs["sslmode"] = "require"
            ca = resolve_env(None, config.ssl.ca_env)
            if ca:
                kwargs["sslrootcert"] = ca
            cert = resolve_env(None, config.ssl.cert_env)
            if cert:
                kwargs["sslcert"] = cert
            key = resolve_env(None, config.ssl.key_env)
            if key:
                kwargs["sslkey"] = key

        return psycopg2.connect(**kwargs)
