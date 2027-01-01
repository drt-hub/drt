"""MySQL destination — upsert / replace / mirror rows into a MySQL table.

Uses INSERT ... ON DUPLICATE KEY UPDATE for idempotent writes.
Supports ``sync.mode: replace`` (TRUNCATE → INSERT within a single transaction)
and ``sync.mode: mirror`` (upsert all source rows, then DELETE destination
rows whose ``upsert_key`` was not observed across the run — application-side
diff strategy, see #340).
Requires: pip install drt-core[mysql]

Example sync YAML:

    destination:
      type: mysql
      host_env: TARGET_MYSQL_HOST
      dbname_env: TARGET_MYSQL_DBNAME
      user_env: TARGET_MYSQL_USER
      password_env: TARGET_MYSQL_PASSWORD
      table: interviewer_learning_profiles
      upsert_key: [user_id, company_id]
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import Any

from drt.config.credentials import resolve_env
from drt.config.hooks import HookSqlValidationError, validate_mysql_hook_sql_shape
from drt.config.models import DestinationConfig, MySQLDestinationConfig, SyncOptions
from drt.config.query_tags import (
    mysql_program_name_from_connection_string,
    render_mysql_program_name,
)
from drt.destinations._serializer import serialize_complex_value
from drt.destinations.base import SyncResult
from drt.destinations.sql_base import (
    _ROW_SAVEPOINT,
    BaseSqlDestination,
    DestinationTableColumn,
    _sql_type_family,
)
from drt.destinations.sql_utils import backtick_quote_ident_part
from drt.sources.base import HookExecutionStatement, HookStatementOutcome
from drt.sources.hooks import dbapi_hook_executor, safe_error_code

_MYSQL_DUPLICATE_ENTRY = 1062
_MYSQL_DUPLICATE_COLUMN = 1060
_BACKFILL_KEY_TYPES = {
    "bigint",
    "int",
    "integer",
    "mediumint",
    "smallint",
    "tinyint",
}
_MYSQL_MAX_WAIT_TIMEOUT = 31_536_000
_SERVER_TIMEOUT_GRACE_SECONDS = 2.0
_KILL_CONNECTION_TIMEOUT_SECONDS = 5.0
_MYSQL_QUERY_INTERRUPTED = 1317
_MYSQL_MAX_EXECUTION_TIME_EXCEEDED = 3024
_MYSQL_CONNECTION_LOST = {2006, 2013, 2055}


class _MySQLHookStatementNotAllowed(Exception):
    """Marker for a hook statement outside MySQL's transactional subset."""


def _is_mysql_statement_timeout(exc: BaseException) -> bool:
    """Recognize MySQL interruption and MAX_EXECUTION_TIME errors."""
    errno = getattr(exc, "errno", None)
    if errno in {_MYSQL_QUERY_INTERRUPTED, _MYSQL_MAX_EXECUTION_TIME_EXCEEDED}:
        return True
    args: Any = getattr(exc, "args", ())
    return bool(args) and args[0] in {
        _MYSQL_QUERY_INTERRUPTED,
        _MYSQL_MAX_EXECUTION_TIME_EXCEEDED,
    }


def _is_mysql_hook_timeout(exc: BaseException) -> bool:
    """Recognize a server or client timeout from a hook connection."""
    return _is_mysql_statement_timeout(exc) or _is_mysql_read_timeout(exc)


def _is_mysql_read_timeout(exc: BaseException) -> bool:
    """Recognize a read timeout or lost connection from a hook connection."""
    if isinstance(exc, (ConnectionError, TimeoutError)):
        return True
    errno = getattr(exc, "errno", None)
    args: Any = getattr(exc, "args", ())
    return errno in _MYSQL_CONNECTION_LOST or bool(args) and args[0] in _MYSQL_CONNECTION_LOST


def _mysql_hook_error_code(exc: BaseException) -> str:
    if isinstance(exc, _MySQLHookStatementNotAllowed):
        return "hook_statement_not_allowed"
    return safe_error_code(exc)


def _is_duplicate_entry(exc: Exception) -> bool:
    """Return whether pymysql reported a duplicate UNIQUE/PRIMARY key."""
    return bool(exc.args) and exc.args[0] == _MYSQL_DUPLICATE_ENTRY


def _mysql_json_encoder(value: Any) -> str:
    """Wire-format a dict/list as a JSON string for pymysql.

    pymysql has no native JSON adapter, so both dicts and lists get
    serialized the same way and the column type (``JSON``, ``TEXT``,
    etc.) determines the storage.
    """
    return json.dumps(value, ensure_ascii=False)


def _serialize_value(
    value: Any,
    column: str | None = None,
    json_columns: list[str] | None = None,
    schema: dict[str, str] | None = None,
) -> Any:
    """Serialize dict/list values to JSON strings for pymysql.

    If json_columns is specified, only columns in that list are
    JSON-serialized — other complex values raise early so the user gets
    a pointing error instead of a deep driver failure. When json_columns
    is ``None`` (back-compat with pre-#316), all dict/list values are
    serialized.

    Delegates the decision logic to
    :func:`drt.destinations._serializer.serialize_complex_value`; only
    the MySQL-specific JSON encoder lives here.

    Raises:
        ValueError: If *json_columns* is set and an unlisted column receives
            a dict or list value.
    """
    return serialize_complex_value(
        value,
        column,
        json_columns,
        dict_encoder=_mysql_json_encoder,
        list_encoder=_mysql_json_encoder,  # MySQL encodes both dicts and lists
        schema=schema,
    )


class MySQLDestination(BaseSqlDestination):
    """Upsert or replace records into a MySQL table.

    Implements ConnectionTestable via test_connection(). Per-sync state, schema
    resolution, and mirror bookkeeping come from ``BaseSqlDestination``.
    """

    def __init__(self) -> None:
        super().__init__()
        self._swap_lock_conn: Any | None = None
        self._swap_lock_table: str | None = None
        self._swap_lock_name: str | None = None

    def reset_write_state(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        super().reset_write_state(config, sync_options)
        self._reset_swap_state()

    def _reset_swap_state(self) -> None:
        super()._reset_swap_state()
        self._swap_lock_table = None
        self._swap_lock_name = None
        lock_conn = self._swap_lock_conn
        self._swap_lock_conn = None
        if lock_conn is not None:
            try:
                lock_conn.close()  # closing the session releases the lock
            except Exception:  # pragma: no cover - best-effort lock cleanup
                pass

    def _acquire_swap_lock(self, config: MySQLDestinationConfig, table: str) -> None:
        """Keep two runs from sharing the fixed-name shadow of one table."""
        if self._swap_lock_conn is not None:
            if self._swap_lock_table == table:
                # Another run may own the shadow if this session died.
                self._verify_swap_lock(table)
                return
            self._reset_swap_state()

        schema, name = self._mysql_table_parts(table)
        lock_conn = self._connect(config)
        try:
            cur = lock_conn.cursor()
            # The named-lock session is otherwise idle while batches write on
            # another connection. Keep MySQL from expiring it between batches;
            # losing this session releases the lock and could let orphan
            # cleanup drop the live shadow before the next verification.
            cur.execute(f"SET SESSION wait_timeout = {_MYSQL_MAX_WAIT_TIMEOUT}")
            # DATABASE() covers dbname_env and connection strings.
            cur.execute(
                "SELECT CONCAT('drt_swap:', SHA1(LOWER(CONCAT("
                "COALESCE(%s, DATABASE()), '.', %s))))",
                (schema, name),
            )
            lock_name = str(self._first_value(cur.fetchone()))
            cur.execute("SELECT GET_LOCK(%s, 0)", (lock_name,))
            if self._first_value(cur.fetchone()) == 0:
                raise ValueError(
                    f"MySQL replace_strategy: swap is already running for {table!r}; "
                    "wait for the other run to finish"
                )
            lock_conn.commit()
        except Exception:
            lock_conn.close()
            raise
        self._swap_lock_conn = lock_conn
        self._swap_lock_table = table
        self._swap_lock_name = lock_name

    @staticmethod
    def _first_value(row: Any) -> Any:
        if isinstance(row, dict):
            return next(iter(row.values()), None)
        return None if row is None else row[0]

    def _verify_swap_lock(self, table: str) -> None:
        """The lock session idles for the whole sync; make sure it survived."""
        if self._swap_lock_conn is None:
            return
        held = False
        try:
            cur = self._swap_lock_conn.cursor()
            cur.execute("SELECT IS_USED_LOCK(%s) = CONNECTION_ID()", (self._swap_lock_name,))
            held = bool(self._first_value(cur.fetchone()))
        except Exception:  # noqa: BLE001 — a dead session no longer holds it
            pass
        if not held:
            raise RuntimeError(
                f"MySQL replace_strategy: swap refused for {table!r}: the swap lock was "
                "lost during the sync, so another run may have changed the shadow. "
                "The live table was not changed; run the sync again."
            )

    def _verify_shadow_columns(self, cur: Any, table: str, shadow: str) -> None:
        """Refuse to publish a shadow whose columns or indexes no longer match."""
        queries = (
            "SELECT column_name, column_type, is_nullable, column_default, extra, "
            "collation_name FROM information_schema.columns "
            "WHERE table_schema = COALESCE(%s, DATABASE()) AND table_name = %s "
            "ORDER BY ordinal_position",
            "SELECT index_name, non_unique, seq_in_index, column_name, sub_part, index_type "
            "FROM information_schema.statistics "
            "WHERE table_schema = COALESCE(%s, DATABASE()) AND table_name = %s "
            "ORDER BY index_name, seq_in_index",
        )
        for query in queries:
            definitions = []
            for relation in (table, shadow):
                cur.execute(query, self._mysql_table_parts(relation))
                definitions.append(
                    [tuple(r.values()) if isinstance(r, dict) else tuple(r) for r in cur.fetchall()]
                )
            if definitions[0] != definitions[1]:
                raise RuntimeError(
                    f"MySQL replace_strategy: swap refused for {table!r}: its columns or "
                    "indexes changed during the sync. The live table was not changed; "
                    "run the sync again."
                )

    def backfill_unsupported_reason(cls, config: DestinationConfig) -> str | None:
        """MySQL keyed upserts are replay-safe when the key is configured."""
        if not isinstance(config, MySQLDestinationConfig):
            return "the destination config is not a MySQL config"
        if not config.upsert_key:
            return "destination.upsert_key must contain at least one column"
        return None

    def validate_backfill_target(self, config: DestinationConfig) -> None:
        """Require an enforced key with engine-exact equality before extraction."""
        assert isinstance(config, MySQLDestinationConfig)
        conn = self._connect(config)
        try:
            self._managed_validate_upsert_constraint(
                conn.cursor(), config, config.upsert_key, require_exact_comparison=True
            )
        finally:
            conn.close()

    def get_row_count(self, config: DestinationConfig) -> int:
        """Get the current row count from the destination table.

        Args:
            config: Destination configuration (must be MySQLDestinationConfig).

        Returns:
            Row count as integer.

        Raises:
            Exception: If connection or query fails.
        """
        assert isinstance(config, MySQLDestinationConfig)
        conn = self._connect(config)
        try:
            cur = conn.cursor()
            cur.execute(f"SELECT COUNT(*) FROM {self._quote_ident(config.table)}")
            row = cur.fetchone()
            return row[0] if row else 0
        finally:
            conn.close()

    def _managed_describe_table(
        self, cur: Any, config: MySQLDestinationConfig
    ) -> list[DestinationTableColumn]:
        if "." in config.table:
            schema, table = config.table.rsplit(".", 1)
            schema_predicate = "%s"
            params: list[Any] = [table, schema]
        else:
            table = config.table
            schema_predicate = "DATABASE()"
            params = [table]
        cur.execute(
            "SELECT column_name, column_type, is_nullable, column_default, extra "
            "FROM information_schema.columns WHERE table_name = %s "
            f"AND table_schema = {schema_predicate} ORDER BY ordinal_position",
            params,
        )
        rows = cur.fetchall()
        result: list[DestinationTableColumn] = []
        for row in rows:
            values = list(row.values()) if isinstance(row, dict) else list(row)
            result.append(
                DestinationTableColumn(
                    name=str(values[0]),
                    data_type=str(values[1]),
                    nullable=str(values[2]).upper() == "YES",
                    has_default=(
                        values[3] is not None
                        or "auto_increment" in str(values[4]).lower()
                        or "generated" in str(values[4]).lower()
                    ),
                )
            )
        return result

    def _managed_validate_upsert_constraint(
        self,
        cur: Any,
        config: MySQLDestinationConfig,
        upsert_keys: list[str],
        *,
        effective_mode: str | None = None,
        require_exact_comparison: bool = False,
    ) -> None:
        """Require an exact PRIMARY/UNIQUE key for MySQL's upsert semantics."""
        if not upsert_keys:
            return
        if "." in config.table:
            schema, table = config.table.rsplit(".", 1)
            schema_predicate = "%s"
            params: list[Any] = [table, schema]
        else:
            table = config.table
            schema_predicate = "DATABASE()"
            params = [table]
        cur.execute(
            "SELECT s.index_name, s.column_name, s.seq_in_index, s.sub_part, c.is_nullable, "
            "c.data_type "
            "FROM information_schema.statistics AS s "
            "JOIN information_schema.columns AS c "
            "ON c.table_schema = s.table_schema AND c.table_name = s.table_name "
            "AND c.column_name = s.column_name WHERE s.table_name = %s "
            f"AND s.table_schema = {schema_predicate} AND s.non_unique = 0 "
            "ORDER BY s.index_name, s.seq_in_index",
            params,
        )
        indexes: dict[str, list[tuple[int, str, int | None, bool, str]]] = {}
        for row in cur.fetchall():
            values = list(row.values()) if isinstance(row, dict) else list(row)
            sub_part = None if values[3] is None else int(values[3])
            indexes.setdefault(str(values[0]), []).append(
                (
                    int(values[2]),
                    str(values[1]).lower(),
                    sub_part,
                    str(values[4]).upper() == "YES",
                    str(values[5]).lower() if len(values) > 5 else "",
                )
            )
        expected = sorted(column.lower() for column in upsert_keys)
        matching = [
            (index_name, columns)
            for index_name, columns in indexes.items()
            if sorted(column for _, column, _, _, _ in columns) == expected
            and all(sub_part is None for _, _, sub_part, _, _ in columns)
            and (
                index_name.upper() == "PRIMARY"
                or all(not nullable for _, _, _, nullable, _ in columns)
            )
        ]
        if matching and not require_exact_comparison:
            return
        if matching and any(
            all(data_type in _BACKFILL_KEY_TYPES for _, _, _, _, data_type in columns)
            for _, columns in matching
        ):
            return
        if matching:
            unsafe = sorted(
                {
                    column
                    for _, columns in matching
                    for _, column, _, _, data_type in columns
                    if data_type not in _BACKFILL_KEY_TYPES
                }
            )
            raise ValueError(
                f"Destination table {config.table!r} cannot safely run a windowed "
                f"backfill: destination.upsert_key columns {unsafe} are not integer "
                "columns. Use an integer surrogate key for MySQL backfill in v1, or "
                "choose another destination."
            )
        raise ValueError(
            f"Destination table {config.table!r} must have a full-column PRIMARY or UNIQUE "
            f"index exactly covering destination.upsert_key {upsert_keys}, with every UNIQUE "
            "key column declared NOT NULL, before MySQL can upsert. Prefix indexes and nullable "
            "UNIQUE keys are not valid upsert keys. Add the index or NOT NULL constraints "
            "manually; drt never changes constraints on an existing table."
        )

    @staticmethod
    def _managed_is_duplicate_column_error(exc: Exception) -> bool:
        return bool(exc.args) and exc.args[0] == _MYSQL_DUPLICATE_COLUMN

    @staticmethod
    def _managed_normalize_identifier(identifier: str) -> str:
        return identifier.lower()

    @staticmethod
    def _managed_types_compatible(source_type: str, destination_type: str) -> bool:
        if _sql_type_family(source_type) == "boolean" and destination_type.lower().startswith(
            "tinyint(1)"
        ):
            return True
        return BaseSqlDestination._managed_types_compatible(source_type, destination_type)

    @staticmethod
    def _managed_mysql_type(source_type: str | None, *, key: bool = False) -> str:
        family = _sql_type_family(source_type or "")
        if key and family in {"", "text"}:
            # MySQL cannot index TEXT without a prefix length; a bounded
            # string keeps a fallback-typed upsert key usable.
            return "VARCHAR(255)"
        return {
            "integer": "BIGINT",
            "number": "DECIMAL(65, 30)",
            "boolean": "BOOLEAN",
            "timestamp": "DATETIME(6)",
            "date": "DATE",
            "json": "JSON",
            "binary": "LONGBLOB",
            "array": "JSON",
            "text": "TEXT",
        }.get(family, "VARCHAR(255)" if key else "TEXT")

    def _managed_build_create_table(
        self,
        config: MySQLDestinationConfig,
        columns: list[str],
        source_types: dict[str, str],
        upsert_keys: list[str],
    ) -> str:
        keys = {column.lower() for column in upsert_keys}
        definitions = []
        for column in columns:
            is_key = column.lower() in keys
            data_type = self._managed_mysql_type(source_types.get(column), key=is_key)
            nullability = " NOT NULL" if is_key else " NULL"
            definitions.append(f"{backtick_quote_ident_part(column)} {data_type}{nullability}")
        if upsert_keys:
            primary_key = ", ".join(backtick_quote_ident_part(column) for column in upsert_keys)
            definitions.append(f"PRIMARY KEY ({primary_key})")
        return (
            f"CREATE TABLE IF NOT EXISTS {self._quote_ident(config.table)} "
            f"({', '.join(definitions)})"
        )

    def _managed_build_add_column(
        self,
        config: MySQLDestinationConfig,
        column: str,
        source_type: str | None,
    ) -> str:
        data_type = self._managed_mysql_type(source_type)
        return (
            f"ALTER TABLE {self._quote_ident(config.table)} ADD COLUMN "
            f"{backtick_quote_ident_part(column)} {data_type} NULL"
        )

    def get_table_name(self, config: DestinationConfig) -> str:
        """Implements ``QueryableDestination`` (#469)."""
        assert isinstance(config, MySQLDestinationConfig)
        return config.table

    def execute_test_query(self, config: DestinationConfig, query: str) -> int:
        """Implements ``QueryableDestination`` (#469).

        Raises:
            Exception: If connection or query fails.
        """
        assert isinstance(config, MySQLDestinationConfig)
        conn = self._connect(config)
        try:
            cur = conn.cursor()
            cur.execute(query)
            row = cur.fetchone()
            val: Any = row[0] if isinstance(row, tuple) else list(row.values())[0]
            return int(val)
        finally:
            conn.close()

    def execute_hook(
        self,
        statements: Sequence[HookExecutionStatement],
        config: DestinationConfig,
        context: Mapping[str, Any],
        query_tags: dict[str, str] | None,
    ) -> list[HookStatementOutcome]:
        """Execute transactional MySQL hooks with a bounded KILL watchdog.

        MySQL's ``max_execution_time`` applies only to read-only SELECTs.  A
        second, short-lived connection therefore issues ``KILL QUERY`` against
        the hook session when the local deadline expires.  If that cancellation
        path cannot connect or execute, the active connection is closed and the
        executor reports an unknown outcome; the statement may still be
        running.
        """
        assert isinstance(config, MySQLDestinationConfig)
        hook_read_timeout = (
            max((statement.timeout_seconds for statement in statements), default=0.0)
            + _SERVER_TIMEOUT_GRACE_SECONDS
        )

        def configure_timeout(_conn: Any, cur: Any, timeout: float) -> None:
            # Keep the native SELECT timeout behind the watchdog.  The grace
            # prevents a SELECT from being reported as successful when MySQL's
            # own timeout and KILL QUERY race at the same instant.  DML is
            # bounded by the watchdog because this variable does not cover it.
            cur.execute(
                "SET SESSION MAX_EXECUTION_TIME = %s",
                (int((timeout + _SERVER_TIMEOUT_GRACE_SECONDS) * 1000),),
            )

        def validate_statement(statement: HookExecutionStatement) -> None:
            try:
                validate_mysql_hook_sql_shape(statement.sql)
            except HookSqlValidationError:
                raise _MySQLHookStatementNotAllowed from None

        def cancel(conn: Any) -> None:
            # PyMySQL has no safe cross-thread cancel on the active connection.
            # KILL QUERY leaves the session alive, so the executor can roll
            # back the hook transaction and close it normally.  Every network
            # operation on the killer session has a finite timeout.
            killer = None
            killer_cursor = None
            try:
                connection_id = int(conn.thread_id())
                killer = self._connect(
                    config,
                    connect_timeout=_KILL_CONNECTION_TIMEOUT_SECONDS,
                    read_timeout=_KILL_CONNECTION_TIMEOUT_SECONDS,
                    write_timeout=_KILL_CONNECTION_TIMEOUT_SECONDS,
                )
                killer_cursor = killer.cursor()
                killer_cursor.execute(f"KILL QUERY {connection_id}")
            except Exception:
                # Closing the active socket is the bounded local fallback.  It
                # is deliberately still reported as failed cancellation: a
                # dropped client connection is not proof that the server has
                # finished terminating the statement.
                try:
                    conn.close()
                except Exception:
                    pass
                raise
            finally:
                if killer_cursor is not None:
                    try:
                        killer_cursor.close()
                    except Exception:
                        pass
                if killer is not None:
                    try:
                        killer.close()
                    except Exception:
                        pass

        return dbapi_hook_executor(
            statements,
            context,
            query_tags,
            connect=lambda: self._connect_for_hook(config, hook_read_timeout, query_tags),
            cursor=lambda conn: conn.cursor(),
            configure_timeout=configure_timeout,
            validate_statement=validate_statement,
            cancel=cancel,
            is_timeout=_is_mysql_hook_timeout,
            is_unknown_timeout=_is_mysql_read_timeout,
            map_error_code=_mysql_hook_error_code,
        )

    def _connect_for_hook(
        self,
        config: MySQLDestinationConfig,
        read_timeout: float | None,
        query_tags: dict[str, str] | None,
    ) -> Any:
        """Keep destination hook connection doubles compatible with the old seam."""
        kwargs: dict[str, Any] = {}
        if read_timeout is not None:
            kwargs["read_timeout"] = read_timeout
        if query_tags is not None:
            kwargs["query_tags"] = query_tags
        try:
            return self._connect(config, **kwargs)
        except TypeError as exc:
            if "query_tags" not in str(exc) or query_tags is None:
                raise
            kwargs.pop("query_tags")
            return self._connect(config, **kwargs)

    @staticmethod
    def _quote_ident(table: str) -> str:
        """Backtick-quote a (possibly schema-qualified) identifier.

        ``mydb.scores`` -> ``\\`mydb\\`.\\`scores\\``` ; ``scores`` -> ``\\`scores\\```.
        """
        from drt.destinations.sql_utils import backtick_quote_ident

        return backtick_quote_ident(table)

    # --- dialect hooks (#719) ---------------------------------------------
    def _dialect_connect(self, config: Any, query_tags: dict[str, str] | None = None) -> Any:
        if query_tags is None:
            return self._connect(config)  # _connect is @classmethod(config) — #723
        return self._connect(config, query_tags=query_tags)

    def _qualify_ident(self, name: str) -> Any:
        return self._quote_ident(name)  # _quote_ident is @staticmethod

    def _load_replace(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: MySQLDestinationConfig,
    ) -> SyncResult:
        """TRUNCATE (once) → INSERT within a transaction.

        Builds the INSERT per contiguous key-signature run (#1091), not
        once for the whole batch — an absent column is omitted from that
        run's INSERT, letting the destination table's own
        ``DEFAULT``/nullability apply, rather than binding an explicit
        ``NULL`` that would override it (caught in Codex review on #1135).

        Each row's INSERT runs inside its own ``SAVEPOINT`` under
        ``on_error: skip`` (#1136): the previous ``conn.rollback()`` on a
        per-row failure discarded every earlier successful row in this
        same call that hadn't been committed yet, even though
        ``result.success`` had already counted them -- and, on MySQL
        specifically, that ``conn.rollback()`` was never even necessary
        for recovery (InnoDB doesn't abort the whole transaction on an
        ordinary statement error, verified empirically), so it was pure
        data loss with no compensating benefit. A plain "skip and keep
        going" (no rollback of any kind) would fix that common case, but a
        genuine deadlock *does* force MySQL to roll back the whole
        transaction -- using the same ``SAVEPOINT`` mechanism as Postgres
        here keeps the recovery code identical across both dialects rather
        than relying on which specific errors happen to leave the
        transaction usable. Skipped entirely under ``on_error: fail``
        (Codex review on #1139) -- any failure there rolls back the whole
        call regardless, so the ``SAVEPOINT``/``RELEASE`` pair would only
        add two no-benefit statements to every successful row on the
        default error-free path.
        """
        result = SyncResult()

        if not self._replace_truncated:
            cur.execute(f"TRUNCATE TABLE {self._quote_ident(table)}")
            self._replace_truncated = True

        schema_map = self._resolve_schema(config)
        use_savepoint = sync_options.on_error == "skip"

        base_index = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            sql = self._build_insert_sql(table, run_columns)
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
                        # Codex review round 6 on #1139: count the row as
                        # successful only after RELEASE SAVEPOINT itself
                        # succeeds -- if RELEASE raises, this row falls
                        # into the except block below and
                        # _recover_row_savepoint's ROLLBACK TO SAVEPOINT
                        # actually undoes this row's INSERT, so counting
                        # it as success beforehand would leave it recorded
                        # as both successful and failed.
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
                        # (e.g. a deadlock already forced InnoDB to roll
                        # back the *whole* transaction, not just this
                        # row's savepoint) -- every row this call counted
                        # so far, including earlier successes, was
                        # discarded with it (#1139).
                        self._mark_batch_aborted(result, records, i)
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
        config: MySQLDestinationConfig,
    ) -> SyncResult:
        """Run one swap batch while holding the per-table swap lock."""
        try:
            self._acquire_swap_lock(config, table)
            return self._load_swap_batch(conn, cur, records, columns, table, sync_options, config)
        except Exception:
            # finalize_sync must not promote a partly staged shadow, and the
            # lock must not outlive the run.
            self._reset_swap_state()
            raise

    def _load_swap_batch(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: MySQLDestinationConfig,
    ) -> SyncResult:
        """Build a shadow table per sync; atomic rename happens in finalize_sync.

        Each row's INSERT runs inside its own SAVEPOINT under ``on_error:
        skip`` (#1136) — this method's skip path previously had **no**
        recovery at all after a row failure (unlike its
        ``_load_upsert``/``_load_replace`` siblings' ``conn.rollback()``),
        leaving the connection in whatever state MySQL left it in after
        the failed statement. Skipped entirely under ``on_error: fail``
        (Codex review on #1139) — see ``_load_replace``'s docstring.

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
        result = SyncResult()
        shadow = f"{table}__drt_swap"
        shadow_q = self._quote_ident(shadow)
        table_q = self._quote_ident(table)
        use_savepoint = sync_options.on_error == "skip"
        shadow_preexisted = self._swap_shadow_created

        if not self._swap_shadow_created:
            # CREATE TABLE ... LIKE deliberately omits foreign keys and
            # triggers.  Refuse before creating anything so a later RENAME
            # cannot publish a table with silently different semantics.
            self._validate_swap_target(cur, table)
            cur.execute(f"DROP TABLE IF EXISTS {shadow_q}")
            # MySQL: CREATE TABLE ... LIKE ... copies columns + indexes
            # + the AUTO_INCREMENT attribute, but not its current counter.
            cur.execute(f"CREATE TABLE {shadow_q} LIKE {table_q}")
            self._swap_shadow_created = True
            self._swap_table = table

        schema_map = self._resolve_schema(config)

        # Built per contiguous key-signature run (#1091) — see
        # _load_replace's docstring for why.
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
                        # See _load_replace's comment (#1139 round 6):
                        # count success only after RELEASE SAVEPOINT
                        # itself succeeds.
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
                        cur.execute(f"DROP TABLE IF EXISTS {shadow_q}")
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
                            # The shadow's own CREATE happened on this
                            # first-batch call, so it's the only content
                            # gone with the rollback; drop it defensively
                            # and reset state so finalize_sync doesn't try
                            # to swap in a partial/nonexistent shadow. If
                            # the shadow already held earlier batches'
                            # committed rows, leave it -- only this
                            # batch's own rows were rolled back, not
                            # theirs.
                            cur = conn.cursor()
                            cur.execute(f"DROP TABLE IF EXISTS {shadow_q}")
                            conn.commit()
                            self._reset_swap_state()
                        return result
            base_index += len(run_records)

        conn.commit()
        return result

    def supported_modes(self) -> frozenset[str]:
        """Declare the advanced sync modes implemented by MySQL (#1042)."""
        return frozenset({"replace", "mirror"})

    def supported_match_policies(self) -> frozenset[str]:
        """MySQL honours all three ``match_policy`` values (#757)."""
        return frozenset({"upsert", "update_only", "create_only"})

    def supported_write_policies(self) -> frozenset[str]:
        """MySQL honours ``write_policy: fill_empty`` in the upsert update clause (#1238)."""
        return frozenset({"overwrite", "fill_empty"})

    def _shadow_name(self, table: str) -> str:
        return f"{table}__drt_swap"

    def _old_name(self, table: str) -> str:
        return f"{table}__drt_old"

    def list_orphan_swap_tables(
        self,
        config: DestinationConfig,
        base_table: str,
        older_than: timedelta | None = None,
    ) -> list[str]:
        """List only the fixed shadow belonging to the configured MySQL table.

        ``__drt_old`` is deliberately not part of this result. After a
        cutover it can contain the only recoverable copy of the pre-swap data
        when cleanup or recovery was interrupted.
        """
        assert isinstance(config, MySQLDestinationConfig)
        schema, configured_name = self._mysql_table_parts(config.table)
        if base_table.rsplit(".", 1)[-1] != configured_name:
            return []
        shadow_name = f"{configured_name}__drt_swap"
        conn = self._connect(config)
        try:
            cur = conn.cursor()
            query = [
                "SELECT table_schema, table_name",
                "FROM information_schema.tables",
                "WHERE table_type = 'BASE TABLE'",
                "  AND table_name = %s",
                "  AND table_schema = COALESCE(%s, DATABASE())",
            ]
            params: list[Any] = [shadow_name, schema]
            if older_than is not None:
                query.append(
                    "  AND (create_time IS NULL OR create_time < "
                    "DATE_SUB(NOW(), INTERVAL %s SECOND))"
                )
                params.append(int(max(0.0, older_than.total_seconds())))
            cur.execute("\n".join(query), tuple(params))
            rows = cur.fetchall()
            result: list[str] = []
            for row in rows:
                row_schema, name = row.values() if isinstance(row, dict) else row
                if name == shadow_name and (schema is None or row_schema == schema):
                    result.append(f"{row_schema}.{name}")
            return result
        finally:
            conn.close()

    def drop_orphan_swap_tables(
        self, config: DestinationConfig, tables: list[str]
    ) -> tuple[list[str], list[str]]:
        """Drop exact MySQL shadows, never ``__drt_old`` recovery tables.

        The fixed shadow is protected by the same named lock used by a live
        swap. A cleanup connection therefore refuses to drop it while a sync
        still owns that lock.
        """
        assert isinstance(config, MySQLDestinationConfig)
        schema, configured_name = self._mysql_table_parts(config.table)
        shadow_name = f"{configured_name}__drt_swap"
        old_name = f"{configured_name}__drt_old"
        dropped: list[str] = []
        failed: list[str] = []
        conn = self._connect(config)
        try:
            cur = conn.cursor()
            cur.execute("SELECT DATABASE()")
            current_schema = self._first_value(cur.fetchone())
            expected_schema = schema or str(current_schema or "")
            lock_name: str | None = None
            if expected_schema:
                cur.execute(
                    "SELECT CONCAT('drt_swap:', SHA1(LOWER(CONCAT(%s, '.', %s))))",
                    (expected_schema, configured_name),
                )
                lock_name = str(self._first_value(cur.fetchone()))

            for full_name in tables:
                if not full_name or full_name.count(".") != 1:
                    failed.append(full_name)
                    continue
                table_schema, table_name = full_name.split(".", 1)
                if (
                    table_schema != expected_schema
                    or table_name != shadow_name
                    or table_name == old_name
                ):
                    failed.append(full_name)
                    continue
                try:
                    assert lock_name is not None
                    cur.execute("SELECT GET_LOCK(%s, 0)", (lock_name,))
                    if self._first_value(cur.fetchone()) != 1:
                        logging.getLogger(__name__).warning(
                            "refusing to drop active MySQL swap shadow %s", full_name
                        )
                        failed.append(full_name)
                        continue
                    try:
                        cur.execute(f"DROP TABLE IF EXISTS {self._quote_ident(full_name)}")
                        conn.commit()
                        dropped.append(full_name)
                    finally:
                        cur.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    failed.append(full_name)
            return dropped, failed
        finally:
            conn.close()

    @staticmethod
    def _mysql_table_parts(table: str) -> tuple[str | None, str]:
        if "." in table:
            schema, name = table.rsplit(".", 1)
            return schema, name
        return None, table

    def _validate_swap_target(self, cur: Any, table: str) -> None:
        """Fail closed when a MySQL swap would lose or strand dependencies.

        ``CREATE TABLE ... LIKE`` does not copy foreign keys or triggers.  An
        incoming foreign key is also dangerous after ``RENAME TABLE``: MySQL
        follows the child constraint to ``__drt_old``, making the old table
        impossible to drop.  These are deliberately fresh catalog reads on
        every call; they are not part of the per-sync schema cache.
        """
        schema, name = self._mysql_table_parts(table)
        if schema is None:
            fk_where = (
                "((table_schema = DATABASE() AND table_name = %s) OR "
                "(referenced_table_schema = DATABASE() AND referenced_table_name = %s))"
            )
            fk_params: tuple[Any, ...] = (name, name)
            table_where = "event_object_schema = DATABASE() AND event_object_table = %s"
            table_params: tuple[Any, ...] = (name,)
        else:
            fk_where = (
                "((table_schema = %s AND table_name = %s) OR "
                "(referenced_table_schema = %s AND referenced_table_name = %s))"
            )
            fk_params = (schema, name, schema, name)
            table_where = "event_object_schema = %s AND event_object_table = %s"
            table_params = (schema, name)

        try:
            cur.execute(
                "SELECT constraint_name, table_schema, table_name, "
                "referenced_table_schema, referenced_table_name "
                "FROM information_schema.key_column_usage "
                f"WHERE referenced_table_name IS NOT NULL AND {fk_where} "
                "GROUP BY constraint_name, table_schema, table_name, "
                "referenced_table_schema, referenced_table_name",
                fk_params,
            )
            foreign_keys = cur.fetchall()
            if not isinstance(foreign_keys, (tuple, list)):
                raise RuntimeError("foreign-key metadata returned an unsupported result shape")
            cur.execute(
                "SELECT trigger_name FROM information_schema.triggers "
                f"WHERE {table_where} ORDER BY trigger_name",
                table_params,
            )
            triggers = cur.fetchall()
            if not isinstance(triggers, (tuple, list)):
                raise RuntimeError("trigger metadata returned an unsupported result shape")
            old = self._old_name(table)
            old_schema, old_name = self._mysql_table_parts(old)
            if old_schema is None:
                cur.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = DATABASE() AND table_name = %s",
                    (old_name,),
                )
            else:
                cur.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = %s AND table_name = %s",
                    (old_schema, old_name),
                )
            old_rows = cur.fetchall()
            if not isinstance(old_rows, (tuple, list)):
                raise RuntimeError("prior-swap metadata returned an unsupported result shape")
            old_exists = bool(old_rows)
        except Exception as exc:  # noqa: BLE001 — safety checks must fail closed
            raise RuntimeError(
                f"MySQL replace_strategy: swap refused for {table!r}: could not verify "
                "foreign keys, triggers, and prior swap state. Grant the destination "
                "user read access to the relevant information_schema metadata, or use "
                "replace_strategy: truncate / sync.mode: upsert as appropriate."
            ) from exc

        target_schema = (schema or "").casefold()
        target_name = name.casefold()
        incoming: list[str] = []
        outgoing: list[str] = []
        for row in foreign_keys:
            values = list(row.values()) if isinstance(row, dict) else list(row)
            constraint_name = str(values[0])
            child_schema = str(values[1]).casefold()
            child_name = str(values[2]).casefold()
            parent_schema = str(values[3]).casefold()
            parent_name = str(values[4]).casefold()
            child_is_target = child_name == target_name and (
                not target_schema or child_schema == target_schema
            )
            parent_is_target = parent_name == target_name and (
                not target_schema or parent_schema == target_schema
            )
            if child_is_target:
                outgoing.append(constraint_name)
            if parent_is_target:
                incoming.append(constraint_name)

        trigger_names = [
            str(row.get("trigger_name") if isinstance(row, dict) else row[0]) for row in triggers
        ]
        if old_exists:
            raise RuntimeError(
                f"MySQL replace_strategy: swap refused for {table!r}: "
                f"{self._old_name(table)!r} already exists from an incomplete prior swap. "
                "Stop concurrent runs and recover the old table before retrying; see the "
                "MySQL connector guide's 'Recovering a stuck swap' section."
            )
        if incoming or outgoing or trigger_names:
            details: list[str] = []
            if incoming:
                details.append(f"incoming foreign key(s) {sorted(set(incoming))}")
            if outgoing:
                details.append(f"outgoing foreign key(s) {sorted(set(outgoing))}")
            if trigger_names:
                details.append(f"trigger(s) {sorted(trigger_names)}")
            if incoming:
                action = (
                    "Use sync.mode: upsert/full or remove/change the incoming foreign keys; "
                    "TRUNCATE is not safe while another table references "
                    "this table."
                )
            else:
                action = (
                    "Use replace_strategy: truncate (it preserves outgoing foreign keys and "
                    "triggers), or remove/change those objects before using swap."
                )
            raise ValueError(
                f"MySQL replace_strategy: swap refused for {table!r}: "
                + ", ".join(details)
                + ". "
                + action
            )

    def _fresh_auto_increment(self, cur: Any, table: str) -> int | None:
        """Read the target's current next AUTO_INCREMENT value at cutover."""
        schema, name = self._mysql_table_parts(table)
        # MySQL can cache INFORMATION_SCHEMA table statistics for the session.
        # This is a metadata handoff, not a best-effort statistic: make this
        # one read fresh without requiring any additional privilege.
        try:
            cur.execute("SET SESSION information_schema_stats_expiry = 0")
        except Exception as exc:  # noqa: BLE001
            # 1193: MySQL 5.7 and MariaDB have no such variable and no cache.
            if not exc.args or exc.args[0] != 1193:
                raise
        if schema is None:
            cur.execute(
                "SELECT AUTO_INCREMENT FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (name,),
            )
        else:
            cur.execute(
                "SELECT AUTO_INCREMENT FROM information_schema.tables "
                "WHERE table_schema = %s AND table_name = %s",
                (schema, name),
            )
        row = cur.fetchone()
        if isinstance(row, dict):
            value = row.get("AUTO_INCREMENT")
            if value is None:
                value = row.get("auto_increment")
        elif isinstance(row, (tuple, list)) and row:
            value = row[0]
        else:
            value = None
        return int(value) if value is not None else None

    def _drop_shadow_after_refusal(self, conn: Any, cur: Any, shadow: str) -> None:
        try:
            cur.execute(f"DROP TABLE IF EXISTS {self._quote_ident(shadow)}")
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass

    def _complete_swap(self, conn: Any, cur: Any, table: str, shadow: str) -> None:
        """MySQL swap rename: one atomic multi-table ``RENAME TABLE`` + commit,
        then a separate DROP+commit for the old table.

        The old-table DROP is not assumed infallible.  If it fails after the
        rename, put the original table name back and remove the shadow so a
        transient lock or privilege issue does not strand the next run.
        """
        old = self._old_name(table)
        table_q = self._quote_ident(table)
        shadow_q = self._quote_ident(shadow)
        old_q = self._quote_ident(old)

        # Outside the cleanup below: without the lock the shadow may belong
        # to another run and must not be dropped.
        self._verify_swap_lock(table)
        try:
            # This is intentionally repeated immediately before RENAME: a
            # dependency can be added while a multi-batch sync is staging.
            self._validate_swap_target(cur, table)
            self._verify_shadow_columns(cur, table, shadow)
            auto_increment = self._fresh_auto_increment(cur, table)
            if auto_increment is not None:
                cur.execute(f"ALTER TABLE {shadow_q} AUTO_INCREMENT = {auto_increment}")

            self._verify_swap_lock(table)
            # MySQL's multi-table RENAME is atomic in a single statement.
            cur.execute(f"RENAME TABLE {table_q} TO {old_q}, {shadow_q} TO {table_q}")
            conn.commit()
        except Exception:
            self._drop_shadow_after_refusal(conn, cur, shadow)
            raise

        try:
            cur.execute(f"DROP TABLE {old_q}")
            conn.commit()
        except Exception as drop_error:
            rollback_error: Exception | None = None
            try:
                conn.rollback()
                cur.execute(f"RENAME TABLE {table_q} TO {shadow_q}, {old_q} TO {table_q}")
                conn.commit()
                cur.execute(f"DROP TABLE {shadow_q}")
                conn.commit()
            except Exception as exc:  # noqa: BLE001 — preserve both failure causes
                rollback_error = exc
                try:
                    conn.rollback()
                except Exception:
                    pass
            if rollback_error is not None:
                raise RuntimeError(
                    f"MySQL replace-swap dropped neither {old!r} nor its replacement. "
                    f"Original DROP failed: {drop_error}. Recovery rename failed: "
                    f"{rollback_error}. Inspect {table!r} and {old!r} before retrying."
                ) from drop_error
            raise RuntimeError(
                f"MySQL replace-swap could not drop {old!r} after cutover; the cutover "
                f"was rolled back and {table!r} was restored. Original error: {drop_error}"
            ) from drop_error

    def _build_mirror_delete(
        self,
        table: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        scope_cols: list[str] | None = None,
        scopes: list[tuple[Any, ...]] | None = None,
        negate: bool = True,
    ) -> tuple[Any, Any]:
        """MySQL mirror ``DELETE`` builder (#719 phase 2b) — returns a
        ``(str, list)`` pair.

        pymysql does not auto-expand tuple-of-tuples like psycopg2 does, so
        the ``IN`` placeholder list is built explicitly and the params are
        flattened:

        - single-column form: ``DELETE FROM `t` WHERE `c` NOT IN (%s, %s, ...)``
        - composite form:     ``DELETE FROM `t` WHERE (`c1`,`c2`) NOT IN ((%s,%s),(%s,%s),...)``

        ``negate=True`` gives the destination-strategy ``NOT IN`` form,
        ``negate=False`` the tracked-strategy ``IN`` form (#686).
        ``scope_cols``/``scopes`` prepend the mirror.scope restriction (#687).
        """
        op = "NOT IN" if negate else "IN"
        table_q = self._quote_ident(table)
        scope_clause = ""
        scope_params: list[Any] = []
        if scope_cols and scopes:
            if len(scope_cols) == 1:
                s_placeholders = ", ".join(["%s"] * len(scopes))
                scope_clause = (
                    f"{backtick_quote_ident_part(scope_cols[0])} IN ({s_placeholders}) AND "
                )
                scope_params = [sc[0] for sc in scopes]
            else:
                s_col_tuple = (
                    "(" + ", ".join(backtick_quote_ident_part(c) for c in scope_cols) + ")"
                )
                s_row = "(" + ", ".join(["%s"] * len(scope_cols)) + ")"
                s_placeholders = ", ".join([s_row] * len(scopes))
                scope_clause = f"{s_col_tuple} IN ({s_placeholders}) AND "
                scope_params = [v for sc in scopes for v in sc]
        if len(upsert_cols) == 1:
            placeholders = ", ".join(["%s"] * len(keys))
            col_q = backtick_quote_ident_part(upsert_cols[0])
            stmt = f"DELETE FROM {table_q} WHERE {scope_clause}{col_q} {op} ({placeholders})"
            params: list[Any] = scope_params + [k[0] for k in keys]
        else:
            col_tuple = "(" + ", ".join(backtick_quote_ident_part(c) for c in upsert_cols) + ")"
            row_placeholder = "(" + ", ".join(["%s"] * len(upsert_cols)) + ")"
            placeholders = ", ".join([row_placeholder] * len(keys))
            stmt = f"DELETE FROM {table_q} WHERE {scope_clause}{col_tuple} {op} ({placeholders})"
            params = scope_params + [v for key in keys for v in key]
        return stmt, params

    def _supports_runtime_delete_guards(self) -> bool:
        return True

    def _ensure_runtime_guard_transactionality(
        self,
        cur: Any,
        tables: list[tuple[str, str]],
    ) -> None:
        """Require InnoDB wherever a guard refusal depends on rollback."""
        for table, role in tables:
            params: tuple[str, ...]
            if "." in table:
                database, relation = table.rsplit(".", 1)
                schema_clause = "table_schema = %s"
                params = (database, relation)
            else:
                relation = table
                schema_clause = "table_schema = DATABASE()"
                params = (relation,)
            try:
                cur.execute(
                    "SELECT engine FROM information_schema.tables "
                    f"WHERE {schema_clause} AND table_name = %s",
                    params,
                )
                row = cur.fetchone()
            except Exception as error:
                raise RuntimeError(
                    "MySQL run-time change guards could not verify the storage engine for "
                    f"{role} {table!r}; refusing destructive finalization because rollback "
                    "safety is unknown."
                ) from error
            engine = str(row[0]) if row and row[0] is not None else None
            if engine is None or engine.casefold() != "innodb":
                found = engine or "unknown/missing"
                raise RuntimeError(
                    "MySQL run-time change guards require InnoDB for "
                    f"{role} {table!r}; found {found}. Refusing destructive finalization "
                    "because a guard-triggered DELETE must be rollback-safe."
                )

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
        """Count the exact MySQL mirror predicate (or scoped baseline)."""
        table_q = self._quote_ident(table)
        scope_predicate = ""
        scope_params: list[Any] = []
        if scope_cols and scopes:
            if len(scope_cols) == 1:
                placeholders = ", ".join(["%s"] * len(scopes))
                scope_predicate = f"{backtick_quote_ident_part(scope_cols[0])} IN ({placeholders})"
                scope_params = [scope[0] for scope in scopes]
            else:
                scope_tuple = (
                    "(" + ", ".join(backtick_quote_ident_part(col) for col in scope_cols) + ")"
                )
                row = "(" + ", ".join(["%s"] * len(scope_cols)) + ")"
                placeholders = ", ".join([row] * len(scopes))
                scope_predicate = f"{scope_tuple} IN ({placeholders})"
                scope_params = [value for scope in scopes for value in scope]

        if baseline:
            where = f" WHERE {scope_predicate}" if scope_predicate else ""
            return f"SELECT COUNT(*) FROM {table_q}{where}", scope_params

        op = "NOT IN" if negate else "IN"
        if len(upsert_cols) == 1:
            placeholders = ", ".join(["%s"] * len(keys))
            key_predicate = f"{backtick_quote_ident_part(upsert_cols[0])} {op} ({placeholders})"
            key_params = [key[0] for key in keys]
        else:
            key_tuple = "(" + ", ".join(backtick_quote_ident_part(col) for col in upsert_cols) + ")"
            row = "(" + ", ".join(["%s"] * len(upsert_cols)) + ")"
            placeholders = ", ".join([row] * len(keys))
            key_predicate = f"{key_tuple} {op} ({placeholders})"
            key_params = [value for key in keys for value in key]
        predicate = f"{scope_predicate} AND {key_predicate}" if scope_predicate else key_predicate
        return (
            f"SELECT COUNT(*) FROM {table_q} WHERE {predicate}",
            scope_params + key_params,
        )

    def _build_table_count(self, table: str) -> Any:
        return f"SELECT COUNT(*) FROM {self._quote_ident(table)}"

    def _build_swap_delete_count(self, table: str, shadow: str, upsert_cols: list[str]) -> Any:
        """Count live keys absent from the shadow using MySQL's ``<=>``."""
        equality = " AND ".join(
            f"l.{backtick_quote_ident_part(col)} <=> s.{backtick_quote_ident_part(col)}"
            for col in upsert_cols
        )
        return (
            f"SELECT COUNT(*) FROM {self._quote_ident(table)} AS l WHERE NOT EXISTS "
            f"(SELECT 1 FROM {self._quote_ident(shadow)} AS s WHERE {equality})"
        )

    def _lock_swap_tables(self, cur: Any, table: str, shadow: str) -> None:
        """Take MySQL's strongest table locks around guarded count + rename.

        MySQL DDL is not transactional. ``LOCK TABLES`` closes the ordinary
        writer window before the count, but metadata-lock/DDL failure behavior
        still cannot provide PostgreSQL's rollback guarantee; the operator
        guide documents that residual explicitly.
        """
        cur.execute(
            f"LOCK TABLES {self._quote_ident(table)} WRITE, {self._quote_ident(shadow)} WRITE"
        )

    def _unlock_swap_tables(self, conn: Any) -> None:
        try:
            conn.cursor().execute("UNLOCK TABLES")
        except Exception as error:  # noqa: BLE001 — preserve swap/guard outcome
            import logging

            logging.getLogger(__name__).warning(
                "failed to release MySQL replace-swap table locks: %s", error
            )

    def _build_drop_table(self, table: str) -> Any:
        return f"DROP TABLE IF EXISTS {self._quote_ident(table)}"

    # --- tracked-mirror state hooks (#686 / #695, #719 phase 2b) -----------
    def _state_table_ident(self, config: Any) -> tuple[Any, Any, Any]:
        """State table lives in the target's database; the existence probe
        binds the database name (or falls back to ``DATABASE()``)."""
        from drt.destinations._mirror_state import STATE_TABLE

        if "." in config.table:
            database = config.table.rsplit(".", 1)[0]
            return (
                self._quote_ident(f"{database}.{STATE_TABLE}"),
                database,
                f"{database}.{STATE_TABLE}",
            )
        return self._quote_ident(STATE_TABLE), None, STATE_TABLE

    def _state_table_exists(self, cur: Any, scope: Any, raw: str) -> bool:
        """MySQL checks the CREATE privilege *before* the ``IF NOT EXISTS``
        existence check, so a pre-created table alone is not enough (#695) —
        the statement must not be emitted at all when the table exists."""
        from drt.destinations._mirror_state import STATE_TABLE

        if scope is not None:
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_schema = %s AND table_name = %s",
                (scope, STATE_TABLE),
            )
        else:
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = %s",
                (STATE_TABLE,),
            )
        return bool(cur.fetchone()[0] != 0)

    def _create_state_table(self, cur: Any, ident: Any) -> None:
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {ident} ("
            "sync_name VARCHAR(255) NOT NULL, "
            "key_hash CHAR(64) NOT NULL, "
            "key_json TEXT NOT NULL, "
            "scope_spec TEXT, "
            "scope_key TEXT, "
            "PRIMARY KEY (sync_name, key_hash)) ENGINE=InnoDB"
        )

    def _state_scope_columns_exist(self, cur: Any, scope: Any, raw: str) -> bool:
        from drt.destinations._mirror_state import STATE_TABLE

        schema_clause = "table_schema = %s" if scope is not None else "table_schema = DATABASE()"
        params = (scope, STATE_TABLE) if scope is not None else (STATE_TABLE,)
        cur.execute(
            "SELECT COUNT(*) FROM information_schema.columns "
            f"WHERE {schema_clause} AND table_name = %s "
            "AND column_name IN ('scope_spec', 'scope_key')",
            params,
        )
        return bool(cur.fetchone()[0] == 2)

    def _add_state_scope_columns(self, cur: Any, ident: Any) -> None:
        # MySQL has no ADD COLUMN IF NOT EXISTS; the caller only reaches this
        # after the probe reported both columns absent.
        cur.execute(f"ALTER TABLE {ident} ADD COLUMN scope_spec TEXT, ADD COLUMN scope_key TEXT")

    def _state_sql(self, template: str, ident: Any) -> Any:
        return template.format(ident)

    def _load_upsert(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        config: MySQLDestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Built per contiguous key-signature run (#1091), not once for the
        whole batch — see ``PostgresDestination._load_upsert``'s docstring
        for the shared rationale (a heterogeneous batch's run boundaries
        never span more than one ``_load_upsert`` call, so this keeps the
        existing one-transaction-per-call semantics untouched).

        Each row's statement runs inside its own ``SAVEPOINT`` under
        ``on_error: skip`` (#1136) — see ``PostgresDestination._load_upsert``'s
        docstring for why a per-row ``conn.rollback()`` there silently
        discarded earlier successful rows in the same call. Skipped
        entirely under ``on_error: fail`` (Codex review on #1139).
        """
        result = SyncResult()
        policy = sync_options.match_policy
        if policy != "upsert" and not config.upsert_key:
            raise ValueError(
                f"sync.match_policy: {policy} needs at least one destination.upsert_key column."
            )
        schema_map = self._resolve_schema(config)
        use_savepoint = sync_options.on_error == "skip"
        no_match_indices: set[int] = set()

        self._validate_write_policy_overrides(sync_options, schema_map)

        base_index = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            update_cols = [c for c in run_columns if c not in config.upsert_key]
            # write_policy: fill_empty (#1238): these columns keep a non-empty destination value.
            fill_cols = sync_options.fill_empty_columns(update_cols)
            exists_sql: str | None = None
            if policy == "create_only":
                # A plain INSERT is intentional. INSERT IGNORE would also
                # suppress/coerce non-duplicate data errors, while a no-op
                # ON DUPLICATE KEY UPDATE would fire UPDATE triggers even
                # though create_only promises to leave existing rows alone.
                sql = MySQLDestination._build_insert_sql(config.table, run_columns)
                exists_sql = MySQLDestination._build_match_exists_sql(
                    config.table, config.upsert_key
                )
                value_cols = run_columns
            elif policy == "update_only":
                if not update_cols:
                    raise ValueError(
                        "sync.match_policy: update_only needs at least one non-key "
                        "column to update, but every column is in upsert_key."
                    )
                sql = MySQLDestination._build_update_only_sql(
                    config.table, update_cols, config.upsert_key, fill_cols
                )
                exists_sql = MySQLDestination._build_match_exists_sql(
                    config.table, config.upsert_key
                )
                value_cols = update_cols + config.upsert_key
            else:
                sql = MySQLDestination._build_upsert_sql(
                    config.table, run_columns, update_cols, fill_cols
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
                    cur.execute(sql, values)

                    no_match = False
                    if policy == "update_only" and cur.rowcount == 0:
                        # MySQL reports rows *changed*, not rows matched. An
                        # existing row assigned its current values therefore
                        # also reports zero. Probe only that ambiguous case so
                        # unchanged matches remain successes and truly absent
                        # keys become skipped_no_match.
                        assert exists_sql is not None
                        key_values = values[-len(config.upsert_key) :]
                        cur.execute(exists_sql, key_values)
                        no_match = cur.fetchone() is None

                    if use_savepoint:
                        # See _load_replace's comment (#1139 round 6):
                        # count success only after RELEASE SAVEPOINT
                        # itself succeeds.
                        cur.execute(f"RELEASE SAVEPOINT {_ROW_SAVEPOINT}")
                    if no_match:
                        result.skipped += 1
                        result.skipped_no_match += 1
                        no_match_indices.add(i)
                    else:
                        result.success += 1
                except Exception as e:
                    if policy == "create_only" and _is_duplicate_entry(e):
                        # MySQL reports the same 1062 code for *every* UNIQUE
                        # constraint. Only a collision on this sync's
                        # upsert_key is the expected create_only no-match;
                        # an unrelated unique-key collision remains a real
                        # row error, matching Postgres' targeted ON CONFLICT.
                        assert exists_sql is not None
                        try:
                            key_values = [
                                _serialize_value(record.get(c), c, config.json_columns, schema_map)
                                for c in config.upsert_key
                            ]
                            cur.execute(exists_sql, key_values)
                            duplicate_matches = cur.fetchone() is not None
                        except Exception as probe_error:
                            duplicate_matches = False
                            e = RuntimeError(
                                "create_only could not verify a duplicate against "
                                f"destination.upsert_key: {probe_error}"
                            )

                        if duplicate_matches:
                            # A normal MySQL statement error rolls back that
                            # statement only; under on_error:skip, also pop the
                            # row savepoint so it does not accumulate across
                            # the rest of the batch.
                            result.skipped += 1
                            result.skipped_no_match += 1
                            no_match_indices.add(i)
                            if use_savepoint and not self._recover_row_savepoint(conn, cur):
                                self._mark_batch_aborted(
                                    result,
                                    records,
                                    i,
                                    exclude_indices=frozenset(no_match_indices),
                                )
                                return result
                            continue

                    self._record_row_error(result, i, record, e)
                    if sync_options.on_error == "fail":
                        conn.rollback()
                        self._mark_batch_aborted(
                            result,
                            records,
                            i,
                            exclude_indices=frozenset(no_match_indices),
                        )
                        return result
                    if not self._recover_row_savepoint(conn, cur):
                        # The row-level savepoint rollback itself failed
                        # (e.g. a deadlock already forced InnoDB to roll
                        # back the *whole* transaction) -- every row this
                        # call counted so far, including earlier
                        # successes, was discarded with it (#1139).
                        self._mark_batch_aborted(
                            result,
                            records,
                            i,
                            exclude_indices=frozenset(no_match_indices),
                        )
                        return result
                    continue
            base_index += len(run_records)

        conn.commit()
        return result

    @staticmethod
    def _build_insert_sql(table: str, columns: list[str]) -> str:
        """Build plain INSERT SQL (no conflict handling)."""
        cols_str = ", ".join(backtick_quote_ident_part(c) for c in columns)
        placeholders = ", ".join(["%s"] * len(columns))
        table_q = MySQLDestination._quote_ident(table)
        return f"INSERT INTO {table_q} ({cols_str}) VALUES ({placeholders})"

    @staticmethod
    def _build_upsert_sql(
        table: str,
        columns: list[str],
        update_cols: list[str],
        fill_cols: set[str] | frozenset[str] = frozenset(),
    ) -> str:
        """Build INSERT ... ON DUPLICATE KEY UPDATE SQL.

        ``fill_cols`` (``write_policy: fill_empty``, #1238) keep the stored value unless it
        is NULL, ``''`` or only spaces; the CHAR cast is for the comparison only, so it is valid for
        any column type.
        """
        cols_str = ", ".join(backtick_quote_ident_part(c) for c in columns)
        placeholders = ", ".join(["%s"] * len(columns))
        table_q = MySQLDestination._quote_ident(table)

        if update_cols:
            set_clause = ", ".join(
                f"{backtick_quote_ident_part(c)} = IF({backtick_quote_ident_part(c)} IS NULL OR "
                f"TRIM(CAST({backtick_quote_ident_part(c)} AS CHAR)) = '', "
                f"VALUES({backtick_quote_ident_part(c)}), {backtick_quote_ident_part(c)})"
                if c in fill_cols
                else f"{backtick_quote_ident_part(c)} = VALUES({backtick_quote_ident_part(c)})"
                for c in update_cols
            )
            return (
                f"INSERT INTO {table_q} ({cols_str}) VALUES ({placeholders}) "
                f"ON DUPLICATE KEY UPDATE {set_clause}"
            )
        # All columns are part of the key — just ignore duplicates
        return f"INSERT IGNORE INTO {table_q} ({cols_str}) VALUES ({placeholders})"

    @staticmethod
    def _build_update_only_sql(
        table: str,
        update_cols: list[str],
        upsert_key: list[str],
        fill_cols: set[str] | frozenset[str] = frozenset(),
    ) -> str:
        """Build an UPDATE that cannot create a missing destination row."""
        table_q = MySQLDestination._quote_ident(table)
        set_clause = ", ".join(
            f"{backtick_quote_ident_part(column)} = "
            f"IF({backtick_quote_ident_part(column)} IS NULL OR "
            f"TRIM(CAST({backtick_quote_ident_part(column)} AS CHAR)) = '', %s, "
            f"{backtick_quote_ident_part(column)})"
            if column in fill_cols
            else f"{backtick_quote_ident_part(column)} = %s"
            for column in update_cols
        )
        where_clause = " AND ".join(
            f"{backtick_quote_ident_part(column)} = %s" for column in upsert_key
        )
        return f"UPDATE {table_q} SET {set_clause} WHERE {where_clause}"

    @staticmethod
    def _build_match_exists_sql(table: str, upsert_key: list[str]) -> str:
        """Build the zero-row UPDATE disambiguation probe.

        The predicate deliberately uses normal SQL equality. MySQL UNIQUE
        indexes permit multiple NULLs, so treating NULLs as equal here could
        update several rows even though they are not duplicates to MySQL.
        """
        table_q = MySQLDestination._quote_ident(table)
        where_clause = " AND ".join(
            f"{backtick_quote_ident_part(column)} = %s" for column in upsert_key
        )
        return f"SELECT 1 FROM {table_q} WHERE {where_clause} LIMIT 1"

    @classmethod
    def _connect(
        cls,
        config: MySQLDestinationConfig,
        *,
        connect_timeout: float | None = None,
        read_timeout: float | None = None,
        write_timeout: float | None = None,
        query_tags: dict[str, str] | None = None,
    ) -> Any:
        try:
            import pymysql
        except ImportError as e:
            raise ImportError("MySQL destination requires: pip install drt-core[mysql]") from e

        # Connection string takes precedence
        conn_str = (
            resolve_env(None, config.connection_string_env)
            if config.connection_string_env
            else None
        )
        if conn_str:
            from urllib.parse import urlparse

            parsed = urlparse(conn_str)
            kwargs: dict[str, Any] = {
                "host": parsed.hostname,
                "port": parsed.port or config.port,
                "database": parsed.path.lstrip("/"),
                "charset": "utf8mb4",
                "autocommit": False,
            }
            if parsed.username:
                kwargs["user"] = parsed.username
            if parsed.password:
                kwargs["password"] = parsed.password
            if connect_timeout is not None:
                kwargs["connect_timeout"] = connect_timeout
            if read_timeout is not None:
                kwargs["read_timeout"] = read_timeout
            if write_timeout is not None:
                kwargs["write_timeout"] = write_timeout
            user_program_name = mysql_program_name_from_connection_string(conn_str)
            if user_program_name is not None:
                kwargs["program_name"] = user_program_name
            elif query_tags is not None:
                kwargs["program_name"] = render_mysql_program_name(query_tags)
            return pymysql.connect(**kwargs)

        # Fall back to individual parameters
        host = resolve_env(config.host, config.host_env)
        dbname = resolve_env(config.dbname, config.dbname_env)
        user = resolve_env(config.user, config.user_env)
        password = resolve_env(config.password, config.password_env)

        if not host:
            raise ValueError("MySQL destination: host could not be resolved.")
        if not dbname:
            raise ValueError("MySQL destination: dbname could not be resolved.")

        kwargs_individual: dict[str, Any] = {
            "host": host,
            "port": config.port,
            "database": dbname,
            "charset": "utf8mb4",
            "autocommit": False,
        }
        if user:
            kwargs_individual["user"] = user
        if password:
            kwargs_individual["password"] = password
        if connect_timeout is not None:
            kwargs_individual["connect_timeout"] = connect_timeout
        if read_timeout is not None:
            kwargs_individual["read_timeout"] = read_timeout
        if write_timeout is not None:
            kwargs_individual["write_timeout"] = write_timeout
        if query_tags is not None:
            kwargs_individual["program_name"] = render_mysql_program_name(query_tags)

        if config.ssl and config.ssl.enabled:
            ssl_dict: dict[str, Any] = {}
            ca = resolve_env(None, config.ssl.ca_env)
            if ca:
                ssl_dict["ca"] = ca
            cert = resolve_env(None, config.ssl.cert_env)
            if cert:
                ssl_dict["cert"] = cert
            key = resolve_env(None, config.ssl.key_env)
            if key:
                ssl_dict["key"] = key
            kwargs_individual["ssl"] = ssl_dict

        return pymysql.connect(**kwargs_individual)
