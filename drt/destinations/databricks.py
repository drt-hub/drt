"""Databricks Delta Lake destination — write data back to Databricks tables.

Supports:

- INSERT (append, ``config.mode: insert``)
- MERGE (upsert via Delta Lake's native ``MERGE INTO``, ``config.mode: merge``)
- ``sync.mode: replace`` (#643) — full table replace, two strategies:
  - ``replace_strategy: truncate`` (default) — ``TRUNCATE`` (once) then INSERT.
  - ``replace_strategy: swap`` — stage into a per-run shadow
    ``<table>__drt_swap_<16 hex>``
    (``CREATE TABLE ... AS SELECT * ... WHERE 1=0``), then an
    atomic ``INSERT OVERWRITE <target> SELECT * FROM <shadow>`` in
    :meth:`finalize_sync`. Delta has no ``ALTER TABLE ... SWAP WITH``;
    ``INSERT OVERWRITE`` is atomic via snapshot isolation and preserves the
    target table object (grants / properties / clustering). First run
    (target absent) falls through to a direct write.
- ``sync.mode: mirror`` (#340 family — Databricks leg) — MERGE upsert,
  then end-of-sync ``DELETE FROM ... WHERE upsert_key NOT IN (observed)``
  from :meth:`finalize_sync`. Mirror mode forces the MERGE write path
  regardless of ``config.mode``, so users only need to set
  ``destination.upsert_key`` and ``sync.mode: mirror``.

Naming: Unity Catalog three-part name ``catalog.schema.table``. For
workspaces still on Hive Metastore, set ``catalog: hive_metastore``.

Auth: Databricks SQL Connector — ``host_env`` / ``http_path_env`` /
``token_env`` resolved at runtime. The token-bearing principal needs
USAGE on the catalog and schema plus ``MODIFY`` on the target table
(plus ``CREATE`` on the schema for the merge-path Delta scratch table).

Install: ``pip install drt-core[databricks]`` (depends on
``databricks-sql-connector>=3.0``). The target table MUST be a Delta
Lake table for MERGE / mirror to work — non-Delta tables will fail at
``MERGE INTO`` time with a Databricks error.

Example sync YAML:

    destination:
      type: databricks
      host_env: DATABRICKS_HOST
      http_path_env: DATABRICKS_HTTP_PATH
      token_env: DATABRICKS_TOKEN
      catalog: main
      schema: default
      table: user_scores
      mode: merge
      upsert_key: [user_id]
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import uuid
from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import Any, Literal

from drt.config.credentials import resolve_env
from drt.config.hooks import (
    HookSqlValidationError,
    validate_databricks_hook_sql_shape,
    validate_hook_sql_shape,
)
from drt.config.models import DatabricksDestinationConfig, DestinationConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.destinations.row_errors import record_row_error
from drt.destinations.sql_base import BaseSqlDestination, _union_columns
from drt.destinations.sql_utils import check_mirror_supported, tagged_cursor
from drt.engine.guards import GuardTripped, run_cleanup_preserving_guard, verify_committed_delete
from drt.sources.base import HookExecutionStatement, HookStatementOutcome, SqlHookExecutionError
from drt.sources.hooks import dbapi_hook_executor, safe_error_code

_SWAP_SUFFIX = "__drt_swap"
_SWAP_RUN_SUFFIX = "__drt_swap_"
_SWAP_TOKEN_LENGTH = 16
_MAX_IDENTIFIER_LENGTH = 255
MAX_SWAP_SHADOWS = 3
logger = logging.getLogger(__name__)
_ALLOW_COLUMN_DEFAULTS = "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')"


def _is_databricks_statement_timeout(exc: BaseException) -> bool:
    """Recognize Databricks SQL's server-side statement timeout outcome."""
    values = {getattr(exc, name, None) for name in ("error_code", "sqlstate", "sql_state")}
    context = getattr(exc, "context", None)
    if isinstance(context, Mapping):
        values.update(context.get(name) for name in ("error-code", "error_code", "sqlstate"))
    return (
        any(value in {"QUERY_EXECUTION_TIMEOUT_EXCEEDED", "HYT00", "57014"} for value in values)
        or "timeout" in type(exc).__name__.casefold()
    )


def _is_databricks_connection_loss(exc: BaseException) -> bool:
    """Recognize transport/service failures whose DML delivery is ambiguous."""
    if _is_databricks_statement_timeout(exc):
        return False
    dbsql_exc: Any = None
    try:
        from databricks.sql import exc as dbsql_exc  # type: ignore[import-untyped]
    except ImportError:
        pass
    driver_classes = tuple(
        cls
        for cls in (
            getattr(dbsql_exc, "OperationalError", None) if dbsql_exc else None,
            getattr(dbsql_exc, "RequestError", None) if dbsql_exc else None,
            getattr(dbsql_exc, "InterfaceError", None) if dbsql_exc else None,
        )
        if isinstance(cls, type)
    )
    if driver_classes and isinstance(exc, driver_classes):
        return True
    if type(exc).__name__.casefold() in {
        "operationalerror",
        "requesterror",
        "interfaceerror",
        "connectionerror",
    }:
        return True
    sqlstate = getattr(exc, "sqlstate", None) or getattr(exc, "sql_state", None)
    return isinstance(sqlstate, str) and sqlstate.startswith("08")


class _DatabricksHookStatementNotAllowed(Exception):
    """Marker for a hook outside Databricks' single-DML safety contract."""


def _value_expressions(
    columns: list[str],
    category_map: dict[str, str] | None,
    ddls: dict[str, str] | None,
) -> tuple[list[str], list[str]]:
    """Return parameterised expressions and the JSON-backed columns.

    Kept separate from :func:`_value_clause` because merge staging appends SQL
    boolean literals to these expressions. Those literals deliberately do not
    consume a native Databricks parameter marker.
    """
    exprs: list[str] = []
    json_columns: list[str] = []
    # information_schema reports column names lower-cased; source record keys may
    # differ in case — fold both sides so wrapping fires for the common pipeline.
    cats = (
        {str(k).lower(): v for k, v in category_map.items()} if category_map is not None else None
    )
    ddl_map = {str(k).lower(): v for k, v in ddls.items()} if ddls is not None else None
    for col in columns:
        key = str(col).lower()
        if cats is not None and cats.get(key) == "json":
            json_columns.append(col)
            ddl = ddl_map.get(key) if ddl_map is not None else None
            if ddl:
                # STRUCT / ARRAY / MAP — reconstruct via the target DDL.
                # Escape single quotes so a pathological column DDL can't break
                # out of the string literal (defence-in-depth — the DDL already
                # comes verbatim from information_schema).
                safe_ddl = ddl.replace("'", "''")
                exprs.append(f"from_json(?, '{safe_ddl}')")
            else:
                # VARIANT — no DDL form.
                exprs.append("parse_json(?)")
        else:
            exprs.append("?")
    return exprs, json_columns


def _value_clause(
    columns: list[str],
    category_map: dict[str, str] | None,
    ddls: dict[str, str] | None,
) -> tuple[str, list[str]]:
    """Build the per-row value clause for an INSERT and the JSON column list.

    Layer 3 (#317): json-category columns are wrapped so Databricks reconstructs
    the complex value from a JSON string —

    - STRUCT / ARRAY / MAP -> ``from_json(?, '<ddl>')`` (DDL from ``information_schema``)
    - VARIANT -> ``parse_json(?)`` (no DDL form)

    Scalars pass straight through (``?``). Databricks — like Snowflake — won't
    accept these functions in a ``VALUES`` clause, so any wrapping switches the
    statement to the ``SELECT`` form (``INSERT INTO t (cols) SELECT ?,
    from_json(?, '<ddl>')``). With no json columns the clause is the unchanged
    ``VALUES (?, ?, ...)``.

    Markers are native ``?`` placeholders (databricks-sql-connector's default,
    server-side binding — #707). The DDL is interpolated as a literal (it comes
    verbatim from ``information_schema``, so there is no injection surface); the
    value itself stays a ``?`` bind. Returns ``(clause, json_columns)`` where
    ``clause`` already includes the ``VALUES (...)`` / ``SELECT ...`` keyword.
    """
    exprs, json_columns = _value_expressions(columns, category_map, ddls)
    if json_columns:
        return "SELECT " + ", ".join(exprs), json_columns
    return "VALUES (" + ", ".join(exprs) + ")", json_columns


def _bind_row(row: dict[str, Any], columns: list[str], json_columns: list[str]) -> list[Any]:
    """Order a row's values to ``columns``; ``json.dumps`` the json columns so the
    ``from_json`` / ``parse_json`` bind receives a JSON string."""
    js = set(json_columns)
    return [json.dumps(row.get(c), default=str) if c in js else row.get(c) for c in columns]


# databricks-sql-connector's native paramstyle allows at most 255 parameter
# markers per statement — multi-row INSERT chunks must stay under it (#734).
_NATIVE_PARAM_LIMIT = 255


def _target_default_expression(default: Any) -> str | None:
    """Return a declared target DEFAULT expression, or ``None`` when absent.

    The expression comes directly from Databricks' table metadata, not the
    incoming record. Re-emitting it in the MERGE lets sparse rows preserve both
    literal defaults and supported expressions such as ``current_timestamp()``.
    """
    if default is None:
        return None
    value = str(default).strip()
    return value or None


def _presence_flags(columns: list[str], target_columns: set[str]) -> dict[str, str]:
    """Create collision-free presence-flag names for the staging relation.

    Delta identifiers are case-insensitive.  A target can legitimately contain
    a user-defined ``__drt_has_<column>`` column, so reserve all target and
    payload names and suffix an internal flag until it is unique.
    """
    reserved = {column.lower() for column in target_columns}
    reserved.update(column.lower() for column in columns)
    flags: dict[str, str] = {}
    for column in columns:
        base = f"__drt_has_{column}"
        candidate = base
        suffix = 1
        while candidate.lower() in reserved:
            candidate = f"{base}_{suffix}"
            suffix += 1
        flags[column] = candidate
        reserved.add(candidate.lower())
    return flags


def _rows_per_chunk(n_cols: int) -> int:
    """How many rows fit in one multi-row INSERT under the native marker limit."""
    if n_cols > _NATIVE_PARAM_LIMIT:
        raise ValueError(
            "Databricks supports at most "
            f"{_NATIVE_PARAM_LIMIT} bound values per statement; received {n_cols}"
        )
    return max(1, _NATIVE_PARAM_LIMIT // max(1, n_cols))


class DatabricksDestination(BaseSqlDestination):
    """Write records into Databricks Delta Lake tables."""

    @classmethod
    def backfill_unsupported_reason(cls, config: DestinationConfig) -> str | None:
        """Only keyed Delta MERGE is replay-safe; INSERT is append-only."""
        if not isinstance(config, DatabricksDestinationConfig):
            return "the destination config is not a Databricks config"
        if config.mode != "merge":
            return "destination.mode must be 'merge'; 'insert' is append-only"
        if not config.upsert_key:
            return "destination.upsert_key must contain at least one column"
        return None

    identifiers_case_insensitive = True

    def __init__(self) -> None:
        super().__init__()
        # Databricks-only first-run fall-through: target table doesn't exist
        # yet, so replace-swap writes straight to it and skips the swap.
        self._swap_direct_write: bool = False
        self._swap_shadow: str | None = None
        self._swap_delivery_unknown: bool = False
        self._swap_shadow_for_reset: str | None = None

        # Databricks-only STRUCT/ARRAY/MAP column -> full type DDL cache.
        self._ddl_cache: dict[str, dict[str, str] | None] = {}

        # Target column name -> declared DEFAULT expression, cached for the
        # destination instance.  MERGE needs this even when Layer 3 schema
        # introspection is disabled: CTAS staging deliberately does not retain
        # target DEFAULT metadata.
        self._column_default_cache: dict[str, dict[str, Any]] = {}

    def _target_column_defaults(
        self, cur: Any, config: DatabricksDestinationConfig
    ) -> dict[str, Any]:
        """Read target columns and their declared defaults once for MERGE.

        The staging CTAS can inherit target ``DEFAULT`` metadata, but every
        union column is explicitly inserted into staging (with ``NULL`` for an
        omitted value).  We therefore still read the target metadata and use
        its declared DEFAULT expressions in the final, single MERGE.
        """
        if config.table not in self._column_default_cache:
            # INFORMATION_SCHEMA.COLUMNS.COLUMN_DEFAULT is permanently NULL
            # on Databricks. DESCRIBE ... AS JSON is the documented,
            # programmatic representation and carries each column's actual
            # ``default`` field for both Unity Catalog and Hive Metastore.
            table_fq = f"{config.catalog}.{config.schema_}.{config.table}"
            cur.execute(f"DESCRIBE TABLE EXTENDED {table_fq} AS JSON")
            rows = cur.fetchall()
            raw_metadata = rows[0][0] if rows else None
            if not isinstance(raw_metadata, str):
                self._column_default_cache[config.table] = {}
                return self._column_default_cache[config.table]
            metadata = json.loads(raw_metadata)
            self._column_default_cache[config.table] = {
                str(column["name"]).lower(): column.get("default")
                for column in metadata.get("columns", [])
                if "name" in column
            }
        return self._column_default_cache[config.table]

    def _insert_merge_staging_rows(
        self,
        cur: Any,
        staging_table: str,
        records: list[dict[str, Any]],
        columns: list[str],
        flags: dict[str, str],
        category_map: dict[str, str] | None,
        ddls: dict[str, str] | None,
        sync_options: SyncOptions,
        result: SyncResult,
    ) -> None:
        """Stage one heterogeneous batch without binding presence flags.

        Every payload column remains a native ``?`` bind.  Per-row presence is
        instead rendered as the SQL literals ``TRUE`` and ``FALSE``.  Thus a
        200-column payload with 199 flags still binds 200 values, not 399, and
        keeps every statement at or below Databricks' 255-marker ceiling.
        """
        rows_per = _rows_per_chunk(len(columns))
        value_exprs, json_cols = _value_expressions(columns, category_map, ddls)
        staging_columns = [*columns, *flags.values()]
        prefix = f"INSERT INTO {staging_table} ({', '.join(staging_columns)})"

        def flag_literals(row: dict[str, Any]) -> list[str]:
            return ["TRUE" if column in row else "FALSE" for column in flags]

        def record_error(index: int, row: dict[str, Any], exc: Exception) -> None:
            record_row_error(result, index, str(row)[:200], exc)
            if sync_options.on_error == "fail":
                raise exc

        if json_cols:
            # from_json()/parse_json() require SELECT-form INSERTs.  This is
            # already a one-row-at-a-time path; append flags as literals.
            for index, row in enumerate(records):
                sql = f"{prefix} SELECT {', '.join([*value_exprs, *flag_literals(row)])}"
                try:
                    cur.execute(sql, _bind_row(row, columns, json_cols))
                except Exception as exc:
                    record_error(index, row, exc)
            return

        # Scalar rows can still batch.  Each row marker has payload binds only;
        # flags are SQL literals and therefore add no native markers.
        for start in range(0, len(records), rows_per):
            chunk = records[start : start + rows_per]
            row_sql = [
                "(" + ", ".join([*("?" for _ in columns), *flag_literals(row)]) + ")"
                for row in chunk
            ]
            sql = f"{prefix} VALUES {', '.join(row_sql)}"
            params = [value for row in chunk for value in _bind_row(row, columns, json_cols)]
            try:
                cur.execute(sql, params)
            except Exception:
                # A failed multi-row staging INSERT is atomic.  Replay it one
                # record at a time to retain the project's exact RowError and
                # on_error semantics.
                for offset, row in enumerate(chunk):
                    one_sql = f"{prefix} VALUES {row_sql[offset]}"
                    try:
                        cur.execute(one_sql, _bind_row(row, columns, json_cols))
                    except Exception as exc:
                        record_error(start + offset, row, exc)

    def _resolve_schema(self, config: DatabricksDestinationConfig) -> dict[str, str] | None:
        """Column -> type-category map for the target table, cached per sync.

        Returns ``None`` (Layer 3 inactive) when ``introspect_schema`` is off or
        introspection is unavailable.
        """
        if not config.introspect_schema:
            return None
        if config.table not in self._schema_cache:
            from drt.destinations.schema import describe_columns

            self._schema_cache[config.table] = describe_columns(config)
        return self._schema_cache[config.table]

    def _resolve_ddls(self, config: DatabricksDestinationConfig) -> dict[str, str] | None:
        """STRUCT/ARRAY/MAP column -> full type DDL, cached per sync.

        Used to build ``from_json(?, '<ddl>')``. VARIANT columns are absent (they
        load via ``parse_json``). ``None`` when introspection is off/unavailable.
        """
        if not config.introspect_schema:
            return None
        if config.table not in self._ddl_cache:
            from drt.destinations.schema import describe_databricks_ddls

            self._ddl_cache[config.table] = describe_databricks_ddls(config)
        return self._ddl_cache[config.table]

    def _validate_mirror_scope(
        self,
        records: list[dict[str, Any]],
        config: Any,
        sync_options: SyncOptions,
    ) -> None:
        assert isinstance(config, DatabricksDestinationConfig)
        check_mirror_supported(
            config,
            sync_options,
            "databricks",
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
        config: DatabricksDestinationConfig,
    ) -> SyncResult:
        """``replace_strategy: truncate`` — TRUNCATE once, then INSERT rows.

        Built per contiguous key-signature run (#1091), not once for the
        whole batch — a column absent from a run is omitted from that
        run's INSERT, letting the destination's own DEFAULT apply, rather
        than binding an explicit NULL that would override it (caught in
        Codex review on #1135).
        """
        del conn
        assert isinstance(config, DatabricksDestinationConfig)
        result = SyncResult()
        table_fq = f"{config.catalog}.{config.schema_}.{table}"
        category_map = self._resolve_schema(config)
        ddls = self._resolve_ddls(config)

        if not self._replace_truncated:
            cur.execute(f"TRUNCATE TABLE {table_fq}")
            self._replace_truncated = True

        base_index = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            run_col_list = ", ".join(run_columns)
            run_value_clause, run_json_cols = _value_clause(run_columns, category_map, ddls)
            sql = f"INSERT INTO {table_fq} ({run_col_list}) {run_value_clause}"
            self._insert_rows(
                cur,
                sql,
                run_records,
                sync_options,
                result,
                run_columns,
                run_json_cols,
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
        config: DatabricksDestinationConfig,
    ) -> SyncResult:
        """``replace_strategy: swap`` — stage to a shadow; INSERT OVERWRITE in finalize.

        First batch: if the target table doesn't exist yet, fall through to a
        direct write (no shadow, no swap). Otherwise build the shadow by cloning
        the target's schema into an empty Delta table.
        """
        del conn
        assert isinstance(config, DatabricksDestinationConfig)
        result = SyncResult()
        table_fq = f"{config.catalog}.{config.schema_}.{table}"
        category_map = self._resolve_schema(config)
        ddls = self._resolve_ddls(config)
        if not self._swap_shadow_created and not self._swap_direct_write:
            self._swap_shadow = self._new_swap_shadow_name(table_fq)
        shadow_fq = self._swap_shadow

        if not self._swap_shadow_created and not self._swap_direct_write:
            if self._target_exists(cur, config):
                assert shadow_fq is not None
                self._refuse_leftover_shadows(cur, config, table)
                try:
                    cur.execute(
                        f"CREATE TABLE {shadow_fq} {_ALLOW_COLUMN_DEFAULTS} "
                        f"AS SELECT * FROM {table_fq} WHERE 1=0"
                    )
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
                run_col_list = ", ".join(run_columns)
                run_value_clause, run_json_cols = _value_clause(run_columns, category_map, ddls)
                sql = f"INSERT INTO {write_fq} ({run_col_list}) {run_value_clause}"
                self._insert_rows(
                    cur,
                    sql,
                    run_records,
                    sync_options,
                    result,
                    run_columns,
                    run_json_cols,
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
        config: DatabricksDestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del conn
        assert isinstance(config, DatabricksDestinationConfig)
        result = SyncResult()
        table_fq = f"{config.catalog}.{config.schema_}.{config.table}"
        category_map = self._resolve_schema(config)
        ddls = self._resolve_ddls(config)
        effective_mode = "merge" if sync_options.mode == "mirror" else config.mode

        if effective_mode == "insert" and sync_options.uses_fill_empty:
            raise ValueError(
                "sync.write_policy: fill_empty needs destination.mode: merge (or sync.mode: "
                "mirror); mode: insert appends rows and would ignore the policy."
            )
        self._validate_write_policy_overrides(sync_options, category_map)

        if effective_mode == "insert":
            # Built per contiguous key-signature run (#1091), not once for
            # the whole batch — a column absent from a run is omitted from
            # that run's INSERT, letting the destination's own DEFAULT
            # apply, rather than binding an explicit NULL that would
            # override it (caught in Codex review on #1135).
            base_index = 0
            for run_columns, run_records in self._contiguous_signature_runs(records):
                run_col_list = ", ".join(run_columns)
                run_value_clause, run_json_cols = _value_clause(run_columns, category_map, ddls)
                sql = f"INSERT INTO {table_fq} ({run_col_list}) {run_value_clause}"
                self._insert_rows(
                    cur,
                    sql,
                    run_records,
                    sync_options,
                    result,
                    run_columns,
                    run_json_cols,
                    base_index=base_index,
                )
                base_index += len(run_records)

        elif effective_mode == "merge":
            if not config.upsert_key:
                raise ValueError("upsert_key is required for merge mode")

            key_clause = " AND ".join([f"target.{k} = source.{k}" for k in config.upsert_key])
            update_cols = [c for c in columns if c not in config.upsert_key]
            # Delta identifiers are case-insensitive, so use the shared policy
            # resolver that diff/plan also calls.
            fill_cols = sync_options.fill_empty_columns(
                update_cols, case_insensitive=self.identifiers_case_insensitive
            )
            target_defaults = self._target_column_defaults(cur, config)
            # Reserve all payload names as well as every target name. A target
            # may already have a legitimate user column called
            # ``__drt_has_<column>``; use a deterministic suffix in that case
            # instead of letting ALTER TABLE fail or overwrite user data.
            flags = _presence_flags(update_cols, set(target_defaults) | set(columns))

            # Delta has no multi-statement transaction. One shared staging
            # relation and one final MERGE keep the target write atomic even
            # when signatures alternate row-by-row; presence flags make that
            # final MERGE preserve fields a particular source row omitted.
            staging_table = f"{config.catalog}.{config.schema_}.__drt_staging_{config.table}"
            cur.execute(
                f"CREATE OR REPLACE TABLE {staging_table} {_ALLOW_COLUMN_DEFAULTS} "
                f"AS SELECT * FROM {table_fq} WHERE 1=0"
            )
            if flags:
                flag_ddl = ", ".join(f"{flag} BOOLEAN" for flag in flags.values())
                cur.execute(f"ALTER TABLE {staging_table} ADD COLUMNS ({flag_ddl})")

            self._insert_merge_staging_rows(
                cur,
                staging_table,
                records,
                columns,
                flags,
                category_map,
                ddls,
                sync_options,
                result,
            )

            def sparse_source_expression(column: str) -> str:
                return (
                    f"CASE WHEN source.{flags[column]} "
                    f"THEN source.{column} ELSE target.{column} END"
                )

            def update_assignment(column: str) -> str:
                sparse_source = sparse_source_expression(column)
                if column not in fill_cols:
                    # Keep the default-policy SQL byte-identical to #1137.
                    return f"{column} = {sparse_source}"
                # Decide text-emptiness from the target expression's own SQL
                # type, independent of optional schema introspection. Every
                # non-text value (including BINARY and semi-structured values)
                # is empty only when SQL NULL.
                target = f"target.{column}"
                empty_condition = (
                    f"{target} IS NULL OR ((typeof({target}) LIKE 'string%' OR "
                    f"typeof({target}) LIKE 'varchar%' OR typeof({target}) LIKE 'char%') "
                    f"AND TRIM(CAST({target} AS STRING)) = '')"
                )
                return (
                    f"{column} = CASE WHEN {empty_condition} "
                    f"THEN {sparse_source} ELSE target.{column} END"
                )

            update_clause = ", ".join(update_assignment(column) for column in update_cols)
            insert_cols = ", ".join(columns)
            insert_defaults = {
                column: _target_default_expression(target_defaults.get(column.lower())) or "NULL"
                for column in update_cols
            }
            insert_vals = ", ".join(
                (
                    f"CASE WHEN source.{flags[column]} THEN source.{column} "
                    f"ELSE {insert_defaults[column]} END"
                )
                if column in flags
                else f"source.{column}"
                for column in columns
            )
            matched_clause = f"WHEN MATCHED THEN UPDATE SET {update_clause}" if update_cols else ""
            merge_sql = (
                f"MERGE INTO {table_fq} target "
                f"USING {staging_table} source "
                f"ON {key_clause} "
                f"{matched_clause} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) "
                f"VALUES ({insert_vals})"
            )
            cur.execute(merge_sql)
            result.success += len(records) - len(result.row_errors)
            cur.execute(f"DROP TABLE IF EXISTS {staging_table}")

        else:
            raise ValueError(f"Unsupported mode: {config.mode}")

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
        count_success: bool = True,
    ) -> None:
        """Execute a parameterised INSERT for ``records``, honouring ``on_error``.

        Values are ordered to ``columns`` and json columns (``json_cols``) are
        ``json.dumps``'d so the ``from_json`` / ``parse_json`` bind receives a
        JSON string (Layer 3, #317). Ordering by ``columns`` (via ``row.get`` in
        ``_bind_row``) keeps binds correct even when a source yields rows with a
        varying key order/set — so ``columns``/``json_cols`` are required, not an
        optional ``list(row.values())`` fallback (#699).

        Scalar-only loads (no json columns) are batched into multi-row
        ``VALUES (…), (…)`` statements sized to the native 255-marker limit —
        one warehouse round trip per chunk instead of per row (#734). A failed
        chunk lands nothing (a multi-row INSERT is atomic), so it is replayed
        row by row to keep exact per-row ``RowError`` attribution and
        ``on_error`` semantics. The ``SELECT``-form json inserts don't compose
        into multi-row ``VALUES`` and stay one statement per row.

        ``count_success=False`` skips ``result.success`` accounting — the MERGE
        staging path computes success after the merge instead.

        ``base_index`` offsets ``RowError.batch_index`` when the caller
        dispatches this per contiguous key-signature run (#1091) rather
        than for the whole batch at once — error indices still need to land
        on the record's position in the original full batch.
        """
        if json_cols:
            self._insert_rows_one_by_one(
                cur,
                sql,
                records,
                sync_options,
                result,
                columns,
                json_cols,
                base_index=base_index,
                count_success=count_success,
            )
            return

        row_marker = "(" + ", ".join(["?"] * len(columns)) + ")"
        rows_per = _rows_per_chunk(len(columns))
        for start in range(0, len(records), rows_per):
            chunk = records[start : start + rows_per]
            if len(chunk) == 1:
                self._insert_rows_one_by_one(
                    cur,
                    sql,
                    chunk,
                    sync_options,
                    result,
                    columns,
                    json_cols,
                    base_index=base_index + start,
                    count_success=count_success,
                )
                continue
            # The single-row statement ends in ``VALUES {row_marker}`` — extend
            # it with one marker group per additional row in the chunk.
            chunk_sql = sql + ", " + ", ".join([row_marker] * (len(chunk) - 1))
            params: list[Any] = []
            for row in chunk:
                params.extend(_bind_row(row, columns, json_cols))
            try:
                cur.execute(chunk_sql, params)
                if count_success:
                    result.success += len(chunk)
            except Exception:
                self._insert_rows_one_by_one(
                    cur,
                    sql,
                    chunk,
                    sync_options,
                    result,
                    columns,
                    json_cols,
                    base_index=base_index + start,
                    count_success=count_success,
                )

    def _insert_rows_one_by_one(
        self,
        cur: Any,
        sql: str,
        records: list[dict[str, Any]],
        sync_options: SyncOptions,
        result: SyncResult,
        columns: list[str],
        json_cols: list[str],
        *,
        base_index: int,
        count_success: bool,
    ) -> None:
        """One INSERT per row — json ``SELECT``-form loads and chunk replay (#734)."""
        for i, row in enumerate(records):
            try:
                cur.execute(sql, _bind_row(row, columns, json_cols))
                if count_success:
                    result.success += 1
            except Exception as e:
                record_row_error(
                    result,
                    base_index + i,
                    str(row)[:200],
                    e,
                )
                if sync_options.on_error == "fail":
                    raise

    def _target_exists(self, cur: Any, config: DatabricksDestinationConfig) -> bool:
        """Return True if the target table exists (``SHOW TABLES ... LIKE``)."""
        cur.execute(f"SHOW TABLES IN {config.catalog}.{config.schema_} LIKE '{config.table}'")
        return bool(cur.fetchall())

    def supported_modes(self) -> frozenset[str]:
        """Declare the advanced sync modes implemented by Databricks (#1042)."""
        return frozenset({"replace", "mirror"})

    def supported_write_policies(self) -> frozenset[str]:
        """Databricks honours ``fill_empty`` in the MERGE update clause (#1238)."""
        return frozenset({"overwrite", "fill_empty"})

    @staticmethod
    def _new_swap_shadow_name(table: str) -> str:
        qualifier, _, name = table.rpartition(".")
        suffix = f"{_SWAP_RUN_SUFFIX}{uuid.uuid4().hex[:_SWAP_TOKEN_LENGTH]}"
        max_name_length = _MAX_IDENTIFIER_LENGTH - len(suffix)
        if max_name_length <= 0:
            raise ValueError("Databricks swap shadow suffix exceeds the identifier length limit")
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
        return name.casefold() == legacy.casefold() or bool(
            re.fullmatch(run_pattern, name, re.IGNORECASE)
        )

    @classmethod
    def _shadow_names_from_rows(cls, rows: list[Any], base_table: str) -> list[str]:
        names: list[str] = []
        for row in rows:
            # SHOW TABLES returns tableName in column 2; one-column fake
            # cursors are used by the unit tests and older drivers.
            name = str(row[1] if len(row) > 1 else row[0])
            if cls._matches_swap_shadow(name, base_table):
                names.append(name)
        return names

    def _show_swap_shadows(
        self, cur: Any, config: DatabricksDestinationConfig, table: str
    ) -> list[str]:
        base = table.rsplit(".", 1)[-1]
        # Databricks SHOW TABLES takes "*" as its wildcard; "%" is a literal.
        pattern = f"{base}{_SWAP_SUFFIX}*".replace("'", "''")
        cur.execute(f"SHOW TABLES IN {config.catalog}.{config.schema_} LIKE '{pattern}'")
        return self._shadow_names_from_rows(cur.fetchall(), base)

    def _refuse_leftover_shadows(
        self, cur: Any, config: DatabricksDestinationConfig, table: str
    ) -> None:
        found = self._show_swap_shadows(cur, config, table)
        if len(found) >= MAX_SWAP_SHADOWS:
            raise RuntimeError(
                f"{len(found)} swap shadow tables already exist for {table!r}: "
                f"{', '.join(found)}. Drop the ones no running sync is using, then run again."
            )

    def _drop_abandoned_shadow(self, config: DestinationConfig, shadow: str) -> None:
        """Best-effort cleanup for a shadow whose cutover has not started."""
        assert isinstance(config, DatabricksDestinationConfig)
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
        shadow = self._swap_shadow if self._swap_shadow_created else self._swap_shadow_for_reset
        try:
            if shadow is not None and self._swap_shadow_for_reset is None:
                self._drop_abandoned_shadow(config, shadow)
        finally:
            self._reset_swap_state()
            self._swap_shadow_for_reset = None
            self._replace_truncated = False
            self._mirror_keys = None
            self._mirror_scopes = None
            self._ddl_cache = {}
            super().reset_write_state(config, sync_options)

    def _swap_cursor_context(self, conn: Any, sync_options: SyncOptions) -> Any:
        return tagged_cursor(conn.cursor(), sync_options)

    def _complete_swap(self, conn: Any, cur: Any, table: str, shadow: str) -> None:
        """Atomically overwrite target data, then drop the staging shadow."""
        # Atomic data overwrite — Delta snapshot isolation; the target
        # table object (grants / properties / clustering) is preserved.
        try:
            cur.execute(f"INSERT OVERWRITE {table} SELECT * FROM {shadow}")
        except Exception:
            # Delta's overwrite may have committed even if the client lost the
            # response. Keep the shadow recoverable; reset_write_state must not
            # guess that it is safe to drop it.
            self._swap_delivery_unknown = True
            self._swap_shadow_for_reset = shadow
            raise
        cur.execute(f"DROP TABLE IF EXISTS {shadow}")

    def _reset_swap_state(self) -> None:
        if self._swap_delivery_unknown and self._swap_shadow is not None:
            self._swap_shadow_for_reset = self._swap_shadow
        super()._reset_swap_state()
        self._swap_direct_write = False
        self._swap_shadow = None
        self._swap_delivery_unknown = False

    def _reset_swap_state_after_noop(self) -> None:
        self._swap_direct_write = False

    def _delete_via_staged_keys(
        self,
        cur: Any,
        table_fq: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        keys_table: str,
        scope_cols: list[str] | None,
        scopes: list[tuple[Any, ...]] | None,
        negate: bool,
        *,
        guard_options: SyncOptions | None = None,
        guard_baseline: int | None | Literal["table"] = None,
    ) -> None:
        """Stage ``keys`` into a scratch Delta table, then DELETE from
        ``table_fq`` by set membership against it (#340 family / #687 / #692).

        Under native ``?`` binding (#707) the per-statement parameter limit
        rules out inlining every observed key into a single ``NOT IN (?, ?,
        ...)``/``IN (?, ?, ...)``, so the keys are staged (chunked multi-row
        INSERTs sized to the marker limit, #734) and removed via a subquery —
        ``DELETE ... WHERE key [NOT] IN (SELECT key FROM staging)`` binds
        *no* key parameters in the DELETE itself, so it scales past the limit
        regardless of how many keys were observed. Delta has no session-local
        temp tables, so the scratch table lives in the target's own
        catalog/schema (the principal needs ``CREATE`` there in addition to
        ``MODIFY`` on the target) and is dropped at the end.

        ``scope_cols``/``scopes`` (#692, mirroring the other three dialects'
        #687 handling) are inlined directly as an ``IN (?, ...)`` clause
        rather than staged — scope cardinality (distinct parents) is
        expected to stay well under the marker limit even when the key
        cardinality it restricts does not.
        """
        key_cols = ", ".join(upsert_cols)
        where_cols = upsert_cols[0] if len(upsert_cols) == 1 else f"({key_cols})"
        row_marker = "(" + ", ".join(["?"] * len(upsert_cols)) + ")"

        cur.execute(
            f"CREATE OR REPLACE TABLE {keys_table} {_ALLOW_COLUMN_DEFAULTS} "
            f"AS SELECT {key_cols} FROM {table_fq} WHERE 1=0"
        )
        insert_key_prefix = f"INSERT INTO {keys_table} ({key_cols}) VALUES "
        rows_per = _rows_per_chunk(len(upsert_cols))
        for start in range(0, len(keys), rows_per):
            chunk = keys[start : start + rows_per]
            cur.execute(
                insert_key_prefix + ", ".join([row_marker] * len(chunk)),
                [v for key in chunk for v in key],
            )

        op = "NOT IN" if negate else "IN"

        # Scope restriction (#692). A *composite* scope cannot be written as
        # `(a, b) IN ((?, ?), ...)` on Delta — the same multi-column `IN`
        # restriction that breaks the key predicate below (#908) — so it is
        # expanded to OR-of-ANDs, which every dialect accepts. The
        # single-column form is left byte-identical: it works, it ships, and a
        # patch release is the wrong place to rewrite a working path.
        def _scope_cond(prefix: str) -> str:
            """The scope restriction, optionally column-qualified for MERGE."""
            if len(scope_cols or []) == 1:
                markers = ", ".join(["?"] * len(scopes or []))
                return f"{prefix}{(scope_cols or [''])[0]} IN ({markers})"
            one = "(" + " AND ".join(f"{prefix}{c} = ?" for c in scope_cols or []) + ")"
            return "(" + " OR ".join([one] * len(scopes or [])) + ")"

        scope_clause = ""
        scope_params: list[Any] = []
        if scope_cols and scopes:
            scope_params = (
                [s[0] for s in scopes] if len(scope_cols) == 1 else [v for s in scopes for v in s]
            )
            scope_clause = f"{_scope_cond('')} AND "

        if len(upsert_cols) == 1:
            delete_sql = (
                f"DELETE FROM {table_fq} WHERE {scope_clause}{where_cols} "
                f"{op} (SELECT {key_cols} FROM {keys_table})"
            )
        else:
            # #908: Delta rejects `(a, b) IN (SELECT a, b FROM …)` with
            # DELTA_UNSUPPORTED_MULTI_COL_IN_PREDICATE, so every mirror with a
            # composite upsert_key failed at the DELETE — including *every*
            # tracked+scoped run, since `scope` must be a subset of
            # `upsert_key` and a scope covering the whole key is degenerate.
            # MERGE is Delta's supported way to express a multi-column
            # anti-join delete: WHEN MATCHED for "delete exactly these keys"
            # (tracked), WHEN NOT MATCHED BY SOURCE for "delete what this run
            # did not observe" (plain/scoped mirror).
            #
            # Only the composite branch moves. The single-column path above is
            # the one that has been running in production since #707 and its
            # tests assert it binds no key parameters at all; leaving it
            # untouched keeps this fix to the shape that is actually broken.
            on_clause = " AND ".join(f"t.{c} = s.{c}" for c in upsert_cols)
            clause = "WHEN NOT MATCHED BY SOURCE" if negate else "WHEN MATCHED"
            extra = f" AND {_scope_cond('t.')}" if scope_cols and scopes else ""
            delete_sql = (
                f"MERGE INTO {table_fq} AS t USING {keys_table} AS s "
                f"ON {on_clause} {clause}{extra} THEN DELETE"
            )
        guarded = guard_options is not None and self._delete_guards_enabled(guard_options)
        try:
            counted = 0
            baseline: int | None = None
            if guarded:
                assert guard_options is not None
                limits = guard_options.guards
                if guard_baseline == "table" and (limits is None or limits.max_delete_pct is None):
                    guard_baseline = None  # only a percentage needs the denominator
                counted, baseline = self._count_guarded_delete(
                    cur,
                    table_fq,
                    upsert_cols,
                    keys_table,
                    scope_cols,
                    scopes,
                    scope_params,
                    _scope_cond,
                    negate,
                    guard_baseline,
                )
                # Nothing has been deleted yet: a refusal here is a clean stop.
                self._enforce_delete_guards(guard_options, deletes=counted, baseline=baseline)
            # No params arg at all when unscoped — byte-identical to the
            # pre-#692 call shape (existing tests assert the anti-join binds no
            # parameters), not just an empty list.
            if scope_params:
                cur.execute(delete_sql, scope_params)
            else:
                cur.execute(delete_sql)
            if guarded:
                assert guard_options is not None
                self._verify_deleted_rows(cur, guard_options, counted, baseline)
        except BaseException:
            # Best effort: cleanup must never replace the guard refusal.
            try:
                cur.execute(f"DROP TABLE IF EXISTS {keys_table}")
            except Exception:  # noqa: BLE001
                pass
            raise
        cur.execute(f"DROP TABLE IF EXISTS {keys_table}")

    # --- run-time delete guards (#1218 part 2) ----------------------------
    def _supports_runtime_delete_guards(self) -> bool:
        return True

    def _count_guarded_delete(
        self,
        cur: Any,
        table_fq: str,
        upsert_cols: list[str],
        keys_table: str,
        scope_cols: list[str] | None,
        scopes: list[tuple[Any, ...]] | None,
        scope_params: list[Any],
        scope_cond: Any,
        negate: bool,
        guard_baseline: int | None | Literal["table"],
    ) -> tuple[int, int | None]:
        """Count the rows the staged DELETE/MERGE is about to remove.

        Delta cannot roll a DELETE back, so the decision is made on this
        ``COUNT(*)`` over the *same* predicate (and re-checked against the
        statement's own result afterwards, see :meth:`_verify_deleted_rows`).
        """
        key_cols = ", ".join(upsert_cols)
        scoped = bool(scope_cols and scopes)
        if len(upsert_cols) == 1:
            op = "NOT IN" if negate else "IN"
            scope_sql = f"{scope_cond('')} AND " if scoped else ""
            count_sql = (
                f"SELECT COUNT(*) FROM {table_fq} WHERE {scope_sql}{upsert_cols[0]} "
                f"{op} (SELECT {key_cols} FROM {keys_table})"
            )
        else:
            join = " AND ".join(f"t.{c} = s.{c}" for c in upsert_cols)
            exists = "NOT EXISTS" if negate else "EXISTS"
            scope_sql = f"{scope_cond('t.')} AND " if scoped else ""
            count_sql = (
                f"SELECT COUNT(*) FROM {table_fq} AS t WHERE {scope_sql}"
                f"{exists} (SELECT 1 FROM {keys_table} AS s WHERE {join})"
            )
        cur.execute(count_sql, scope_params) if scope_params else cur.execute(count_sql)
        counted = int(cur.fetchone()[0])

        baseline: int | None
        if guard_baseline == "table":
            if scoped:
                cur.execute(f"SELECT COUNT(*) FROM {table_fq} WHERE {scope_cond('')}", scope_params)
            else:
                cur.execute(f"SELECT COUNT(*) FROM {table_fq}")
            baseline = int(cur.fetchone()[0])
        else:
            baseline = guard_baseline
        return counted, baseline

    def _verify_deleted_rows(
        self,
        cur: Any,
        sync_options: SyncOptions,
        counted: int,
        baseline: int | None,
    ) -> None:
        """Re-judge the statement's own row count; the DELETE already committed."""
        verify_committed_delete(
            sync_options, counted=counted, actual=self._deleted_rows(cur), baseline=baseline
        )

    @staticmethod
    def _deleted_rows(cur: Any) -> int | None:
        """Rows removed, from Delta's DML result row; ``None`` when unreadable."""
        try:
            row = cur.fetchone()
            description = cur.description
        except Exception:  # noqa: BLE001 — unreadable means unverified, handled by the caller
            return None
        if row is None or not description:
            return None
        names = [str(d[0]).lower() for d in description]
        for name in ("num_deleted_rows", "num_affected_rows"):
            if name in names:
                value = row[names.index(name)]
                if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                    return value
        return None

    def _build_table_count(self, table: str) -> str:
        return f"SELECT COUNT(*) FROM {table}"

    def _build_swap_delete_count(self, table: str, shadow: str, upsert_cols: list[str]) -> str:
        equality = " AND ".join(f"l.{c} <=> s.{c}" for c in upsert_cols)
        return (
            f"SELECT COUNT(*) FROM {table} AS l "
            f"WHERE NOT EXISTS (SELECT 1 FROM {shadow} AS s WHERE {equality})"
        )

    def _build_drop_table(self, table: str) -> str:
        return f"DROP TABLE IF EXISTS {table}"

    def _finalize_mirror(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """``sync.mode: mirror`` end-of-sync DELETE pass (#687 scope added #692).

        Deletes rows whose ``upsert_key`` was not observed in the source, via
        :meth:`_delete_via_staged_keys`.

        ``mirror.strategy: diff`` (#1177) deletes the exact source snapshot
        removals even when no rows were loaded. ``mirror.strategy: tracked``
        (#692) dispatches to :meth:`_finalize_mirror_tracked` instead —
        state-based diff rather than the whole-table diff below. Tracked
        mirror shares the empty-source guard, so a transient empty source
        also keeps a tracked baseline intact.

        Returns ``None`` when ``_mirror_keys`` is empty or ``None`` — treats "no
        batch with records was ever observed" as a signal to skip the DELETE
        entirely, so a transient empty source doesn't wipe the destination.
        """
        assert isinstance(config, DatabricksDestinationConfig)

        # mirror.strategy: diff (#1177) consumes the source snapshot diff's
        # exact removed-key list. It must dispatch before the _mirror_keys
        # guard because a removal-only run does not load any records.
        if sync_options.mirror is not None and sync_options.mirror.strategy == "diff":
            return self._finalize_mirror_diff(config, sync_options)

        if not self._mirror_keys:
            return None

        if sync_options.mirror is not None and sync_options.mirror.strategy == "tracked":
            return self._finalize_mirror_tracked(config, sync_options)

        upsert_cols = config.upsert_key
        assert upsert_cols  # guarded in load()

        # Dedupe the observed keys.
        keys = list({tuple(k) for k in self._mirror_keys})
        table_fq = f"{config.catalog}.{config.schema_}.{config.table}"
        keys_table = f"{config.catalog}.{config.schema_}.__drt_mirror_keys_{config.table}"

        # mirror.scope (#687/#692) — restrict the diff to rows under parents
        # this run actually observed. list(), not sorted() — scope values
        # may include None (unorderable).
        scope_cols = sync_options.mirror.scope if sync_options.mirror is not None else None
        scopes = list(self._mirror_scopes or set()) if scope_cols else None

        conn = self._connect(config, query_tags=sync_options._query_tags)
        try:
            with tagged_cursor(conn.cursor(), sync_options) as cur:
                self._delete_via_staged_keys(
                    cur,
                    table_fq,
                    upsert_cols,
                    keys,
                    keys_table,
                    scope_cols,
                    scopes,
                    negate=True,
                    guard_options=sync_options,
                    guard_baseline="table",
                )
        finally:
            run_cleanup_preserving_guard(conn.close)

        return SyncResult()

    def _finalize_mirror_diff(
        self, config: DatabricksDestinationConfig, sync_options: SyncOptions
    ) -> SyncResult | None:
        """Delete exactly the keys source-side snapshot diff marked removed."""
        removed_keys = sync_options._diff_removed_keys
        if not removed_keys:
            return None

        upsert_cols = config.upsert_key
        assert upsert_cols  # guarded in load()
        keys = [tuple(row[col] for col in upsert_cols) for row in removed_keys]
        table_fq = f"{config.catalog}.{config.schema_}.{config.table}"
        # Per-sync staging name: two diff syncs writing the same table (e.g.
        # ``drt run --threads``) must not share one scratch table. Stable per
        # sync, so a crashed run's leftover is replaced by CREATE OR REPLACE.
        sync_name = getattr(sync_options, "_sync_name", None) or ""
        digest = hashlib.sha1(sync_name.encode()).hexdigest()[:8]
        readable = re.sub(r"[^A-Za-z0-9_]", "_", sync_name)[:60]
        keys_table = (
            f"{config.catalog}.{config.schema_}.__drt_mirror_keys_{config.table}_diff_"
            f"{readable}_{digest}"
        )

        conn = self._connect(config, query_tags=sync_options._query_tags)
        try:
            with tagged_cursor(conn.cursor(), sync_options) as cur:
                # negate=False means exact membership deletion. Composite
                # keys use the helper's Delta-safe MERGE ... WHEN MATCHED
                # THEN DELETE path rather than unsupported tuple IN (#908).
                self._delete_via_staged_keys(
                    cur,
                    table_fq,
                    upsert_cols,
                    keys,
                    keys_table,
                    None,
                    None,
                    negate=False,
                    guard_options=sync_options,
                    guard_baseline=None,
                )
        finally:
            run_cleanup_preserving_guard(conn.close)

        return SyncResult()

    def _finalize_mirror_tracked(self, config: Any, sync_options: SyncOptions) -> SyncResult | None:
        """``mirror.strategy: tracked`` (#692) — delete only rows drt synced.

        Same Census-style algorithm as ``BaseSqlDestination._finalize_mirror_tracked``
        (Postgres/MySQL, #686/#694) and the Snowflake/ClickHouse destinations'
        versions: reads the previously-synced key set for this sync from a
        drt-managed ``_drt_synced_keys`` table, deletes ``previous - current``
        from the target, and rewrites the state to the current key set.
        First run (or lost state) baselines: record keys, delete nothing, WARN.

        The target DELETE reuses :meth:`_delete_via_staged_keys` with
        ``negate=False`` — the same 255-marker-limit reasoning that already
        forced the destination-strategy path onto a staged anti-join applies
        identically here; a tracked table's stale-key list can just as
        easily exceed the limit.

        No cross-statement transaction — this is a Delta Lake platform
        limitation (each DML statement is its own Delta commit; nothing in
        this codebase wraps multiple statements into one transaction for
        Databricks), not an oversight this method could fix on its own.
        Unlike ClickHouse's version of this method (single, non-chunked
        state DELETE/INSERT statements, so a mid-sequence failure has one
        clean boundary), the state rewrite here is chunked (255-marker
        limit) into several independently-committed ``cur.execute()``
        calls. A failure partway through the state DELETE loop is harmless
        (a stale key deleted from state a second time next run is a
        no-op); a failure partway through the state INSERT loop silently
        and permanently loses tracking for whichever keys were in
        not-yet-executed chunks — the next run's "no prior state" baseline
        safety net does not catch this, since ``previous`` still reads back
        non-empty. Caught in review; not fixed here (would need Databricks
        to support genuine multi-statement transactions, which Delta
        doesn't).

        ``mirror.scope`` + ``strategy: tracked`` (#694 part 1) prunes both
        the state read and the state rewrite to the observed scope — see
        ``BaseSqlDestination._finalize_mirror_tracked`` for the full
        rationale; the algorithm here is identical, just against
        Databricks' own cursor and staged-delete primitives.

        SQL-side diff (#694 part 2, same rationale/proof as the other three
        dialects): this run's keys are staged into a second scratch table
        (``_mirror_state.DIFF_STAGING_TABLE``, distinct from
        :meth:`_delete_via_staged_keys`'s ``keys_table`` — that one's schema
        matches ``upsert_cols``' types for the target-table anti-join,
        this one is always ``(key_hash, key_json)`` for the state-table
        diff) and ``previous - current`` is computed with a ``NOT EXISTS``
        join against ``_drt_synced_keys`` in SQL, so a state table with
        millions of rows never gets read into Python just to compute a
        typically-small diff — **for unscoped tracked mirror**. Chunked
        inserts reuse ``_rows_per_chunk`` — the native ``?`` paramstyle's
        255-marker limit applies here exactly as it does to
        ``_delete_via_staged_keys``'s own staging inserts. Scope-filtering
        the diff in Python afterward is mathematically equivalent to
        filtering the full previous set by scope first (same proof as the
        base implementation) — but the diff query itself has no scope
        predicate, so a scoped run touching one of many historically-
        tracked scopes doesn't get the same memory win (#890). The old
        "read every untouched row so it can be reinserted unchanged" step
        is gone: untouched rows are simply never selected by either the
        diff query or the new-keys query.
        """
        import logging

        from drt.destinations._mirror_state import (
            DIFF_STAGING_TABLE,
            SCOPE_BACKFILL_PER_RUN,
            STATE_TABLE,
            decode_key,
            key_hash,
            key_json,
            scope_key_json,
            scope_spec_json,
        )

        assert isinstance(config, DatabricksDestinationConfig)
        sync_name = sync_options._sync_name or config.table
        current = list({tuple(k) for k in self._mirror_keys or []})
        upsert_cols = config.upsert_key
        assert upsert_cols  # guarded in load()
        table_fq = f"{config.catalog}.{config.schema_}.{config.table}"
        state_fq = f"{config.catalog}.{config.schema_}.{STATE_TABLE}"
        keys_table = f"{config.catalog}.{config.schema_}.__drt_mirror_keys_{config.table}"
        # Suffixed by config.table, same as keys_table above — Databricks has
        # no session-local temp tables (see _delete_via_staged_keys), so this
        # is a real, shared, persistent object per catalog.schema. Without
        # the suffix, two tracked-mirror syncs targeting different tables in
        # the same catalog.schema running concurrently (`drt run --threads
        # N>1`) would share one scratch table and race on it — one thread's
        # CREATE OR REPLACE/INSERT could be clobbered mid-flight by another's,
        # corrupting raw_diff/to_insert for both (caught in review, #890
        # follow-up territory but fixed directly since it's a one-line fix).
        diff_table = f"{config.catalog}.{config.schema_}.{DIFF_STAGING_TABLE}_{config.table}"

        scope_cols = sync_options.mirror.scope if sync_options.mirror is not None else None
        scope_positions = [upsert_cols.index(c) for c in scope_cols] if scope_cols else None
        observed_scopes = set(self._mirror_scopes or set()) if scope_positions else None

        conn = self._connect(config, query_tags=sync_options._query_tags)
        try:
            with tagged_cursor(conn.cursor(), sync_options) as cur:
                # Pre-provisioning (mirrors #695): only CREATE when the state
                # table is genuinely absent, so a locked-down destination
                # user can run against one an admin created ahead of time.
                cur.execute(
                    f"SHOW TABLES IN {config.catalog}.{config.schema_} LIKE '{STATE_TABLE}'"
                )
                fresh_table = not cur.fetchall()
                if fresh_table:
                    cur.execute(
                        f"CREATE TABLE IF NOT EXISTS {state_fq} ("
                        "sync_name STRING, key_hash STRING, key_json STRING, "
                        "scope_spec STRING, scope_key STRING"
                        ") USING DELTA"
                    )

                # #890: scope columns let the diff be narrowed server-side.
                # Probed only for a scoped run — an unscoped sync gains nothing
                # and must not pay a probe, let alone DDL, for it.
                scope_spec = scope_spec_json(list(scope_cols)) if scope_cols else None
                scope_sql = False
                if scope_positions is not None:
                    if fresh_table:
                        scope_sql = True  # created with the columns
                    else:
                        # Unity Catalog exposes information_schema per catalog,
                        # the same shape drt/destinations/schema.py already uses
                        # for this dialect.
                        cur.execute(
                            f"SELECT COUNT(*) FROM {config.catalog}.information_schema.columns "
                            "WHERE table_schema = ? AND table_name = ? "
                            "AND column_name IN ('scope_spec', 'scope_key')",
                            [config.schema_, STATE_TABLE],
                        )
                        row = cur.fetchone()
                        if row is not None and row[0] == 2:
                            scope_sql = True
                        else:
                            # No SAVEPOINT, as on Snowflake/ClickHouse and
                            # unlike Postgres/MySQL — nothing here to poison.
                            # Delta spells this ADD COLUMNS (...), plural and
                            # parenthesised, unlike every other leg's ADD COLUMN.
                            try:
                                cur.execute(
                                    f"ALTER TABLE {state_fq} "
                                    "ADD COLUMNS (scope_spec STRING, scope_key STRING)"
                                )
                            except Exception:  # noqa: BLE001 — a supported state (#695)
                                pass
                            else:
                                scope_sql = True

                # Baseline check: a cheap existence probe, never a full read.
                cur.execute(f"SELECT 1 FROM {state_fq} WHERE sync_name = ? LIMIT 1", [sync_name])
                previous_exists = cur.fetchone() is not None

                cur.execute(
                    f"CREATE OR REPLACE TABLE {diff_table} "
                    "(key_hash STRING, key_json STRING) USING DELTA"
                )
                if current:
                    insert_prefix = f"INSERT INTO {diff_table} (key_hash, key_json) VALUES "
                    rows_per = _rows_per_chunk(2)
                    diff_rows = [[key_hash(k), key_json(k)] for k in current]
                    for start in range(0, len(diff_rows), rows_per):
                        chunk = diff_rows[start : start + rows_per]
                        cur.execute(
                            insert_prefix + ", ".join(["(?, ?)"] * len(chunk)),
                            [v for row in chunk for v in row],
                        )

                # #890, mirroring the other legs. The first two branches keep
                # this a purely *coarse* filter — every row they let through is
                # re-checked exactly by the Python filter below, so it can only
                # ever return too many rows, never too few:
                #   scope_key IS NULL → written before the columns existed
                #   scope_spec <> ... → written under a different mirror.scope
                projection = (
                    "s.key_hash, s.key_json, s.scope_key" if scope_sql else "s.key_hash, s.key_json"
                )
                diff_sql = (
                    f"SELECT {projection} FROM {state_fq} s WHERE s.sync_name = ? "
                    f"AND NOT EXISTS (SELECT 1 FROM {diff_table} c WHERE c.key_hash = s.key_hash)"
                )
                diff_params: list[Any] = [sync_name]
                if scope_sql and observed_scopes:
                    observed_json = sorted(key_json(sc) for sc in observed_scopes)
                    placeholders = ", ".join(["?"] * len(observed_json))
                    diff_sql += (
                        " AND (s.scope_key IS NULL OR s.scope_spec <> ? "
                        f"OR s.scope_key IN ({placeholders}))"
                    )
                    diff_params = [sync_name, scope_spec, *observed_json]
                cur.execute(diff_sql, diff_params)
                fetched = cur.fetchall()
                stale_scope = [(h, kj) for h, kj, sk in fetched if sk is None] if scope_sql else []
                raw_diff = [tuple(row)[:2] for row in fetched]

                if scope_positions is not None and observed_scopes is not None:
                    to_delete = [
                        decode_key(kj)
                        for _h, kj in raw_diff
                        if tuple(decode_key(kj)[p] for p in scope_positions) in observed_scopes
                    ]
                else:
                    to_delete = [decode_key(kj) for _h, kj in raw_diff]

                tracked_baseline: int | None = None
                if (
                    self._delete_guards_enabled(sync_options)
                    and to_delete
                    and sync_options.guards is not None
                    and sync_options.guards.max_delete_pct is not None
                ):
                    # Exact only when no legacy (scope-unknown) rows inflate it
                    # and the scope columns exist; otherwise a percentage guard
                    # fails closed rather than dividing by a wrong denominator.
                    if scope_positions is None or (scope_sql and not stale_scope):
                        baseline_sql = f"SELECT COUNT(*) FROM {state_fq} s WHERE s.sync_name = ?"
                        baseline_params: list[Any] = [sync_name]
                        if scope_sql and observed_scopes:
                            baseline_sql += (
                                " AND (s.scope_key IS NULL OR s.scope_spec <> ? "
                                f"OR s.scope_key IN ({placeholders}))"
                            )
                            baseline_params = [sync_name, scope_spec, *observed_json]
                        cur.execute(baseline_sql, baseline_params)
                        tracked_baseline = int(cur.fetchone()[0])

                if to_delete:
                    try:
                        self._delete_via_staged_keys(
                            cur,
                            table_fq,
                            upsert_cols,
                            to_delete,
                            keys_table,
                            None,
                            None,
                            negate=False,
                            guard_options=sync_options,
                            guard_baseline=tracked_baseline,
                        )
                    except GuardTripped:
                        try:
                            cur.execute(f"DROP TABLE IF EXISTS {diff_table}")
                        except Exception:  # noqa: BLE001 — never mask the refusal
                            pass
                        raise
                elif not previous_exists:
                    logging.getLogger(__name__).warning(
                        "tracked mirror: no prior state for sync %r in %s — "
                        "baselining this run's %d key(s); no deletes this run.",
                        sync_name,
                        STATE_TABLE,
                        len(current),
                    )

                # The backfill runs only after the delete guard has passed: a refused
                # run must leave the tracked state exactly as it found it.
                # #890 backfill — see the Postgres/MySQL leg for why. Delta takes
                # a plain UPDATE, so the "rows are already in hand" cost argument
                # holds here as it does on Postgres/MySQL/Snowflake (unlike
                # ClickHouse, where it would be a part-rewriting mutation).
                # Capped per run; rows about to be deleted are skipped.
                if stale_scope and scope_positions is not None:
                    doomed = {key_hash(k) for k in to_delete}
                    heal = [(h, kj) for h, kj in stale_scope if h not in doomed][
                        :SCOPE_BACKFILL_PER_RUN
                    ]
                    for h, kj in heal:
                        cur.execute(
                            f"UPDATE {state_fq} SET scope_spec = ?, scope_key = ? "
                            "WHERE sync_name = ? AND key_hash = ?",
                            [
                                scope_spec,
                                scope_key_json(decode_key(kj), scope_positions),
                                sync_name,
                                h,
                            ],
                        )

                if to_delete:
                    delete_prefix = f"DELETE FROM {state_fq} WHERE sync_name = ? AND key_hash IN ("
                    # -1 reserves the marker `sync_name` itself binds, on top
                    # of the chunk's hash markers, under the 255 limit.
                    rows_per = _rows_per_chunk(1) - 1
                    to_delete_hashes = [key_hash(k) for k in to_delete]
                    for start in range(0, len(to_delete_hashes), rows_per):
                        hash_chunk = to_delete_hashes[start : start + rows_per]
                        cur.execute(
                            delete_prefix + ", ".join(["?"] * len(hash_chunk)) + ")",
                            [sync_name, *hash_chunk],
                        )

                cur.execute(
                    f"SELECT c.key_hash, c.key_json FROM {diff_table} c "
                    f"WHERE NOT EXISTS (SELECT 1 FROM {state_fq} s "
                    "WHERE s.sync_name = ? AND s.key_hash = c.key_hash)",
                    [sync_name],
                )
                to_insert = cur.fetchall()
                if to_insert:
                    # Scoped runs record the scope alongside the key; unscoped
                    # ones (or a state table without the columns) leave them
                    # NULL, which the predicate above always lets through.
                    state_rows: list[list[Any]]
                    if scope_sql and scope_positions is not None:
                        cols, width = "sync_name, key_hash, key_json, scope_spec, scope_key", 5
                        state_rows = [
                            [
                                sync_name,
                                h,
                                kj,
                                scope_spec,
                                scope_key_json(decode_key(kj), scope_positions),
                            ]
                            for h, kj in to_insert
                        ]
                    else:
                        cols, width = "sync_name, key_hash, key_json", 3
                        state_rows = [[sync_name, h, kj] for h, kj in to_insert]
                    insert_prefix = f"INSERT INTO {state_fq} ({cols}) VALUES "
                    placeholder = "(" + ", ".join(["?"] * width) + ")"
                    rows_per = _rows_per_chunk(width)
                    for start in range(0, len(state_rows), rows_per):
                        chunk = state_rows[start : start + rows_per]
                        cur.execute(
                            insert_prefix + ", ".join([placeholder] * len(chunk)),
                            [v for row in chunk for v in row],
                        )

                cur.execute(f"DROP TABLE IF EXISTS {diff_table}")
        finally:
            run_cleanup_preserving_guard(conn.close)

        return SyncResult()

    def test_connection(self, config: DestinationConfig) -> None:
        """Test connectivity by establishing a connection and running ``SELECT 1``."""
        assert isinstance(config, DatabricksDestinationConfig)
        conn = self._connect(config)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        finally:
            conn.close()

    def get_table_name(self, config: DestinationConfig) -> str:
        """Implements ``QueryableDestination`` for tests and dry-run diffs."""
        assert isinstance(config, DatabricksDestinationConfig)
        return f"{config.catalog}.{config.schema_}.{config.table}"

    def execute_test_query(self, config: DestinationConfig, query: str) -> int:
        """Implements ``QueryableDestination`` with a read-only query."""
        assert isinstance(config, DatabricksDestinationConfig)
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
        """Execute exactly one tagged DML statement on a fresh Databricks session.

        Databricks' connector defaults to autocommit, where each statement is
        its own transaction. The timeout SET is session configuration and the
        hook DML is deliberately not wrapped in explicit transaction control:
        a single Delta/managed-Iceberg DML statement is the atomic unit we can
        prove here. A lost response is unknown because the statement may have
        committed; this path never retries it.
        """
        assert isinstance(config, DatabricksDestinationConfig)
        phase = str(context["phase"])
        if len(statements) != 1:
            raise SqlHookExecutionError(
                HookStatementOutcome(
                    phase=phase,
                    index=1,
                    status="failed",
                    duration_seconds=0.0,
                    error_code="hook_statement_not_allowed",
                )
            )

        native_tags = dict(query_tags or {})
        if query_tags is not None:
            native_tags["hook_phase"] = phase

        def configure_timeout(_conn: Any, cur: Any, timeout: float) -> None:
            seconds = max(1, int(timeout))
            cur.execute(f"SET STATEMENT_TIMEOUT = {seconds}")

        def execute_statement(
            _conn: Any,
            cur: Any,
            statement: HookExecutionStatement,
            tagged_sql: str,
            _timeout: float,
        ) -> None:
            try:
                validate_databricks_hook_sql_shape(statement.sql)
                validate_hook_sql_shape(tagged_sql)
                stripped = tagged_sql.rstrip()
                semicolon = stripped.find(";")
                if semicolon >= 0 and semicolon != len(stripped) - 1:
                    raise HookSqlValidationError("multiple statements")
            except HookSqlValidationError:
                raise _DatabricksHookStatementNotAllowed from None
            cur.execute(tagged_sql)

        def map_error(exc: BaseException) -> str:
            if isinstance(exc, _DatabricksHookStatementNotAllowed):
                return "hook_statement_not_allowed"
            if _is_databricks_connection_loss(exc):
                return "hook_delivery_unknown"
            if _is_databricks_statement_timeout(exc):
                return "hook_timed_out"
            return safe_error_code(exc)

        return dbapi_hook_executor(
            statements,
            context,
            query_tags,
            connect=lambda: self._connect(config, query_tags=native_tags),
            cursor=lambda conn: conn.cursor(),
            configure_timeout=configure_timeout,
            execute_statement=execute_statement,
            autocommit=True,
            client_watchdog=False,
            is_timeout=_is_databricks_statement_timeout,
            is_unknown=_is_databricks_connection_loss,
            map_error_code=map_error,
        )

    # --- dialect hooks (#720 phase 1) -------------------------------------
    def _dialect_connect(self, config: Any, query_tags: dict[str, str] | None = None) -> Any:
        assert isinstance(config, DatabricksDestinationConfig)
        return self._connect(config, query_tags=query_tags)

    def _qualify_ident(self, name: str) -> str:
        # Databricks' existing path uses unquoted, fully-qualified strings.
        return name

    def list_orphan_swap_tables(
        self,
        config: DestinationConfig,
        base_table: str,
        older_than: timedelta | None = None,
    ) -> list[str]:
        """List legacy and per-run shadow tables for ``base_table``.

        Used by ``drt clean --orphans``. ``older_than`` is accepted for Protocol
        compatibility but not applied. Scoped to the current sync's table so one
        sync never sees another sync's shadow. The catalog LIKE result is
        filtered again by exact legacy/per-run patterns before it is returned.
        """
        assert isinstance(config, DatabricksDestinationConfig)
        base_name = base_table.rsplit(".", 1)[-1]
        conn = self._connect(config)
        try:
            with conn.cursor() as cur:
                names = self._show_swap_shadows(cur, config, base_name)
        finally:
            conn.close()
        return [f"{config.catalog}.{config.schema_}.{name}" for name in names]

    def drop_orphan_swap_tables(
        self, config: DestinationConfig, tables: list[str]
    ) -> tuple[list[str], list[str]]:
        """Drop the given orphan swap tables; returns ``(dropped, failed)``.

        Safety: only exact legacy or 16-hex per-run shadow names in this
        destination's configured catalog and schema are dropped.
        """
        assert isinstance(config, DatabricksDestinationConfig)
        dropped: list[str] = []
        failed: list[str] = []
        conn = self._connect(config)
        try:
            with conn.cursor() as cur:
                for name in tables:
                    parts = name.split(".") if name else []
                    if (
                        len(parts) != 3
                        or parts[0].casefold() != config.catalog.casefold()
                        or parts[1].casefold() != config.schema_.casefold()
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
        cls, config: DatabricksDestinationConfig, *, query_tags: dict[str, str] | None = None
    ) -> Any:
        """Establish a connection to Databricks via SQL Connector.

        ``query_tags`` (#768) passes straight through to the driver's native
        ``query_tags`` connect kwarg (serialized into a ``QUERY_TAGS`` session
        config, applied to every query the session runs). Same approach as
        the Databricks source's ``_connect``.
        """
        try:
            from databricks import sql  # type: ignore[import-untyped]
        except ImportError as e:
            raise ImportError(
                "Databricks destination requires: pip install drt-core[databricks]"
            ) from e

        host = resolve_env(None, config.host_env)
        http_path = resolve_env(None, config.http_path_env)
        token = resolve_env(None, config.token_env)

        if not host or not http_path or not token:
            raise ValueError(
                "Missing Databricks credentials. Check environment variables "
                f"({config.host_env}, {config.http_path_env}, {config.token_env})."
            )

        # This destination binds with native `?` placeholders (#707) —
        # databricks-sql-connector >=3.0's default paramstyle (server-side
        # binding). No `use_inline_params` opt-in: its client-side inline
        # rendering is deprecated upstream and carries an escaping-based
        # injection surface that native binding removes.
        connect_args: dict[str, Any] = {
            "server_hostname": host,
            "http_path": http_path,
            "access_token": token,
        }
        if query_tags:
            connect_args["query_tags"] = query_tags

        return sql.connect(**connect_args)
