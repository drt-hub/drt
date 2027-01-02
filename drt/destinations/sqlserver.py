"""SQL Server destination using ``pymssql``.

The keyed write path is deliberately ``UPDATE`` then ``INSERT`` inside one
transaction.  SQL Server ``MERGE`` is not used: its concurrency and duplicate
source-row semantics are a poor fit for drt's row attribution and retry
contract (ADR 0027).

Requires: ``pip install drt-core[sqlserver]``
"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from typing import Any

from drt.config.credentials import resolve_env
from drt.config.models import DestinationConfig, SQLServerDestinationConfig, SyncOptions
from drt.destinations._serializer import serialize_complex_value
from drt.destinations.base import SyncResult
from drt.destinations.retry import DeliveryUnknownError
from drt.destinations.sql_base import (
    BaseSqlDestination,
    DestinationTableColumn,
    _rollback_after_guard,
    _sql_type_family,
)
from drt.destinations.sql_utils import (
    bracket_quote_ident,
    bracket_quote_ident_part,
    tagged_cursor,
)

_PARAMETER_BUDGET = 2000
# These are the SQL Server errors that can be attributed to one input row.
# pymssql exposes the server error number as ``exc.args[0]``.  Keep this
# deliberately small: an unknown number may describe the statement, object,
# session, or permissions rather than the row that happened to trigger it.
_ROW_ERROR_NUMBERS = frozenset({245, 515, 547, 8152, 2601, 2627, 2628, 8115})
_DELIVERY_UNKNOWN_NUMBERS = frozenset({20003, 20006, 20047})


class SQLServerBatchError(RuntimeError):
    """A non-row SQL Server failure that must abort the whole batch."""


def _split_table(table: str, schema: str) -> tuple[str, str]:
    parts = table.split(".")
    if len(parts) == 1:
        return schema, parts[0]
    if len(parts) == 2 and all(parts):
        return parts[0], parts[1]
    raise ValueError(
        "SQL Server destination.table must be a one- or two-part name; "
        "three- and four-part names are not supported."
    )


def _serialize_value(
    value: Any,
    column: str | None = None,
    json_columns: list[str] | None = None,
    schema: dict[str, str] | None = None,
) -> Any:
    """Use a deterministic text representation for SQL Server JSON values."""
    return serialize_complex_value(
        value,
        column,
        json_columns,
        dict_encoder=lambda item: json.dumps(
            item, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ),
        list_encoder=lambda item: json.dumps(
            item, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ),
        schema=schema,
    )


def _serialize_config_value(
    value: Any,
    column: str,
    config: SQLServerDestinationConfig,
    schema: dict[str, str] | None,
) -> Any:
    """Serialize a value using SQL Server's JSON allowlist/introspection rules."""
    return _serialize_value(value, column, config.json_columns, schema)


logger = logging.getLogger(__name__)

# Under the per-table lock, more leftovers than this are not normal operation.
MAX_SWAP_LEFTOVERS = 3


class SQLServerDestination(BaseSqlDestination):
    """Insert or keyed-upsert records into a schema-qualified SQL Server table."""

    PARAMETER_BUDGET = _PARAMETER_BUDGET

    def __init__(self) -> None:
        super().__init__()
        self._managed_generated_columns: set[str] = set()
        self._managed_generated_column_reasons: dict[str, str] = {}
        self._managed_database_case_insensitive: bool | None = None
        self._swap_shadow_name: str | None = None
        self._swap_suffix: str | None = None
        self._swap_cutover_locked = False
        self._swap_cutover_attempted = False
        self._swap_schema_fingerprint: tuple[tuple[Any, ...], ...] | None = None
        self._mirror_stage_table: str | None = None
        self._mirror_aborted = False

    def reset_write_state(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        # The engine calls this duck-typed hook from its outer finally block,
        # including when source extraction or a delivery-unknown write skips
        # the normal mirror abort/finalize path. Drop the physical staging
        # table before clearing the name. Cleanup is deliberately best effort:
        # a failed cleanup must never replace the exception that caused the
        # sync to exit, and the next run must not reuse this run's state.
        assert isinstance(config, SQLServerDestinationConfig)
        stage = self._mirror_stage_table
        if stage is not None:
            try:
                self._cleanup_mirror_stage(config)
            except Exception as exc:  # noqa: BLE001 — never mask the sync outcome
                logging.getLogger(__name__).warning(
                    "SQL Server mirror staging cleanup failed for %s: %s", stage, exc
                )
                self._mirror_stage_table = None
                self._mirror_aborted = False
        super().reset_write_state(config, sync_options)
        self._managed_generated_columns.clear()
        self._managed_generated_column_reasons.clear()
        self._managed_database_case_insensitive = None
        self._replace_truncated = False
        # A run that failed before the cutover still owns a shadow. Once a
        # cutover was attempted, its own handling decides what may be dropped.
        if (
            self._swap_shadow_created
            and self._swap_shadow_name is not None
            and not self._swap_cutover_attempted
        ):
            assert isinstance(config, SQLServerDestinationConfig)
            self._drop_abandoned_shadow(config, self._swap_shadow_name)
        self._reset_swap_state()
        self._mirror_stage_table = None
        self._mirror_aborted = False

    def commit_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """Commit a complete staged mirror or swap replacement.

        ``replace_strategy: truncate`` writes the live table during ``load``;
        its finalization is intentionally a no-op, so this preserves that
        shipped behavior while the staged modes use the outcome-aware gate.
        """
        self.finalize_sync(config, sync_options)
        return None

    def abort_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Discard incomplete mirror keys or an uncut-over swap shadow."""
        assert isinstance(config, SQLServerDestinationConfig)
        if sync_options.mode == "mirror":
            self.abort_mirror(config, sync_options)
            return
        if (
            sync_options.mode == "replace"
            and sync_options.replace_strategy == "swap"
            and self._swap_shadow_created
            and self._swap_shadow_name is not None
            and not self._swap_cutover_attempted
        ):
            self._drop_abandoned_shadow(config, self._swap_shadow_name)

    def _drop_abandoned_shadow(self, config: SQLServerDestinationConfig, shadow: str) -> None:
        """Best effort: the run has already failed, so never raise from here."""
        try:
            conn = self._connect(config)
            try:
                conn.cursor().execute(self._build_drop_table(shadow))
                conn.commit()
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not drop swap shadow table %s: %s", shadow, exc)

    def _refuse_leftover_swap_tables(self, cur: Any, config: SQLServerDestinationConfig) -> None:
        """Stop before copies of the table pile up (failed DROPs, killed runs)."""
        schema, relation = _split_table(config.table, config.schema_)
        prefixes = [f"{relation}__drt_swap_", f"{relation}__drt_old_"]
        clause = " OR ".join("(LEFT(t.name, %s) = %s AND LEN(t.name) = %s)" for _ in prefixes)
        parameters: list[Any] = [schema]
        for prefix in prefixes:
            parameters += [len(prefix), prefix, len(prefix) + 8]
        cur.execute(
            "SELECT t.name FROM sys.tables AS t "
            "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            f"WHERE s.name = %s AND ({clause}) ORDER BY t.name",
            tuple(parameters),
        )
        found = list(cur.fetchall())
        if len(found) >= MAX_SWAP_LEFTOVERS:
            names = ", ".join(str(row[0]) for row in found)
            raise ValueError(
                f"{len(found)} leftover swap tables exist for {self._table_name(config)!r}: "
                f"{names}. Inspect and drop them, then run again."
            )

    def _reset_swap_state(self) -> None:
        super()._reset_swap_state()
        self._swap_cutover_attempted = False
        self._swap_shadow_name = None
        self._swap_suffix = None
        self._swap_cutover_locked = False
        self._swap_schema_fingerprint = None
        lock_conn = getattr(self, "_swap_lock_conn", None)
        self._swap_lock_conn = None
        if lock_conn is not None:
            try:
                lock_conn.close()  # closing the session releases the lock
            except Exception:  # pragma: no cover - best-effort lock cleanup
                pass

    def _acquire_swap_lock(self, config: SQLServerDestinationConfig) -> None:
        """Keep a stale concurrent run from replacing a newer successful swap."""
        schema, table = _split_table(config.table, config.schema_)
        database = resolve_env(config.database, config.database_env)
        if not database:
            raise ValueError("SQL Server destination: database could not be resolved.")
        key = f"{database}.{schema}.{table}".casefold()
        resource = "drt_swap:" + hashlib.sha256(key.encode()).hexdigest()
        lock_conn = self._connect(config)
        try:
            cur = lock_conn.cursor()
            cur.execute(
                "DECLARE @result INT; EXEC @result = sp_getapplock @Resource = %s, "
                "@LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 0; "
                "SELECT @result",
                (resource,),
            )
            row = cur.fetchone()
            if row is not None and row[0] < 0:
                raise ValueError(
                    f"SQL Server replace_strategy: swap is already running for "
                    f"{self._table_name(config)!r}; wait for the other run to finish"
                )
            lock_conn.commit()
        except Exception:
            lock_conn.close()
            raise
        self._swap_lock_conn = lock_conn

    def supported_modes(self) -> frozenset[str]:
        """SQL Server supports truncate-replace and staged mirror."""
        return frozenset({"replace", "mirror"})

    def supported_match_policies(self) -> frozenset[str]:
        """SQL Server honours all three keyed ``match_policy`` values (#757)."""
        return frozenset({"upsert", "update_only", "create_only"})

    def supported_write_policies(self) -> frozenset[str]:
        """SQL Server applies ``fill_empty`` in its keyed UPDATE leg (#1238)."""
        return frozenset({"overwrite", "fill_empty"})

    def get_table_name(self, config: DestinationConfig) -> str:
        assert isinstance(config, SQLServerDestinationConfig)
        return self._table_name(config)

    def execute_test_query(self, config: DestinationConfig, query: str) -> int:
        assert isinstance(config, SQLServerDestinationConfig)
        conn = self._connect(config)
        try:
            cur = conn.cursor()
            cur.execute(query)
            row = cur.fetchone()
            return int(row[0]) if row else 0
        finally:
            conn.close()

    def get_row_count(self, config: DestinationConfig) -> int:
        assert isinstance(config, SQLServerDestinationConfig)
        conn = self._connect(config)
        try:
            cur = conn.cursor()
            cur.execute(f"SELECT COUNT(*) FROM {self._table_ident(config)}")
            row = cur.fetchone()
            return int(row[0]) if row else 0
        finally:
            conn.close()

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, SQLServerDestinationConfig)
        self._managed_validate_source_column_names(records)
        mode = str(sync_options.mode)
        if mode == "mirror":
            if not config.upsert_key:
                raise ValueError("sync.mode: mirror requires destination.upsert_key.")
            mirror = sync_options.mirror
            if mirror is not None and mirror.strategy != "destination":
                raise ValueError(
                    "SQL Server sync.mode: mirror supports only sync.mirror.strategy: destination."
                )
            if mirror is not None and mirror.scope:
                raise ValueError(
                    "SQL Server sync.mode: mirror does not support sync.mirror.scope yet."
                )
            for index, record in enumerate(records):
                if any(
                    self._managed_record_value(record, column) is None
                    for column in config.upsert_key
                ):
                    raise ValueError(
                        f"SQL Server mirror upsert_key values must be non-NULL (record {index})."
                    )
        if mode == "replace" and sync_options.replace_strategy == "swap":
            # ``SyncOptions`` rejects policy combinations with replace, but keep
            # the destination guard explicit for callers that construct options
            # without normal validation. Swap replaces the table object and has
            # no meaningful keyed-write or fill-empty semantics.
            if sync_options.match_policy != "upsert" or sync_options.uses_fill_empty:
                raise ValueError(
                    "SQL Server replace_strategy: swap cannot be combined with "
                    "sync.match_policy or sync.write_policy: fill_empty."
                )
        if mode == "mirror" and sync_options.match_policy != "upsert":
            raise ValueError(
                "SQL Server sync.match_policy is not supported with sync.mode: mirror yet."
            )
        if mode == "mirror" and sync_options.uses_fill_empty:
            raise ValueError(
                "SQL Server sync.write_policy: fill_empty is not supported with "
                "sync.mode: mirror yet."
            )
        if sync_options.match_policy != "upsert" and config.mode != "merge":
            raise ValueError(
                f"SQL Server sync.match_policy: {sync_options.match_policy} requires "
                "destination.mode: merge; mode: insert cannot narrow keyed writes."
            )
        if sync_options.uses_fill_empty and config.mode != "merge":
            raise ValueError(
                "SQL Server sync.write_policy: fill_empty needs destination.mode: merge; "
                "mode: insert appends rows and would ignore the policy."
            )
        if mode not in {"full", "incremental", "upsert", "replace", "mirror"}:
            raise ValueError(
                f"SQL Server sync.mode: {mode} is not supported yet; use full, "
                "incremental, upsert, replace, or mirror."
            )
        if mode != "replace" and config.mode == "merge":
            assert config.upsert_key
            seen: set[tuple[Any, ...]] = set()
            for index, record in enumerate(records):
                key = tuple(
                    record.get(self._managed_record_column(record, column) or column)
                    for column in config.upsert_key
                )
                if any(value is None for value in key):
                    raise ValueError(
                        f"SQL Server upsert_key values must be non-NULL (record {index})."
                    )
                if key in seen:
                    raise ValueError(
                        f"SQL Server upsert_key values must be unique within a batch "
                        f"(duplicate at record {index})."
                    )
                seen.add(key)
        return super().load(records, config, sync_options)

    @staticmethod
    def _key_collation_query(key_columns: list[str]) -> str:
        placeholders = ", ".join(["%s"] * len(key_columns))
        return (
            "SELECT column_name, COLLATION_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE table_schema = %s AND table_name = %s "
            f"AND column_name IN ({placeholders})"
        )

    def _validate_sqlserver_key_equality(
        self,
        cur: Any,
        records: list[dict[str, Any]],
        config: SQLServerDestinationConfig,
    ) -> None:
        """Reject source duplicates using the destination's string equality."""
        assert config.upsert_key
        schema, table = _split_table(config.table, config.schema_)
        try:
            cur.execute(
                self._key_collation_query(config.upsert_key),
                (schema, table, *config.upsert_key),
            )
            rows = cur.fetchall()
            collations = {
                str(row[0]).casefold(): None if row[1] is None else str(row[1]).upper()
                for row in rows
            }
        except Exception as exc:
            raise ValueError(
                f"SQL Server merge could not read collation metadata for "
                f"{self._table_name(config)!r}; refusing to write."
            ) from exc

        missing = [column for column in config.upsert_key if column.casefold() not in collations]
        if missing:
            raise ValueError(
                f"SQL Server merge could not read collation metadata for key column(s) "
                f"{missing!r} on {self._table_name(config)!r}; refusing to write."
            )

        def normalize(value: Any, column: str) -> Any:
            collation = collations.get(column.casefold())
            if not isinstance(value, str):
                return value
            value = value.rstrip(" ")
            if collation is not None and "_BIN" not in collation:
                if any(ord(character) > 127 for character in value):
                    raise ValueError(
                        "SQL Server string upsert_key column "
                        f"{column!r} uses non-binary collation {collation!r}; "
                        "non-ASCII key values are not supported conservatively."
                    )
            if collation is not None and "_CI_" in collation:
                return value.casefold()
            return value

        seen: set[tuple[Any, ...]] = set()
        for index, record in enumerate(records):
            key = tuple(
                normalize(self._managed_record_value(record, column), column)
                for column in config.upsert_key
            )
            if key in seen:
                raise ValueError(
                    "SQL Server upsert_key values must be unique within a batch "
                    f"(duplicate at record {index})."
                )
            seen.add(key)

    @staticmethod
    def _merge_constraint_query() -> str:
        return (
            "SELECT i.name, c.name "
            "FROM sys.indexes AS i "
            "JOIN sys.tables AS t ON t.object_id = i.object_id "
            "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            "JOIN sys.index_columns AS ic ON ic.object_id = i.object_id "
            "AND ic.index_id = i.index_id AND ic.key_ordinal > 0 "
            "JOIN sys.columns AS c ON c.object_id = i.object_id "
            "AND c.column_id = ic.column_id "
            "WHERE s.name = %s AND t.name = %s "
            "AND i.is_unique = 1 "
            "AND i.is_disabled = 0 AND i.has_filter = 0 "
            "ORDER BY i.name, ic.key_ordinal"
        )

    def _validate_merge_upsert_constraint(
        self,
        cur: Any,
        config: SQLServerDestinationConfig,
    ) -> None:
        """Require an exact, unfiltered primary/unique key for UPDATE-then-INSERT."""
        assert config.upsert_key
        schema, table = _split_table(config.table, config.schema_)
        try:
            cur.execute(self._merge_constraint_query(), (schema, table))
            rows = cur.fetchall()
        except Exception as exc:
            raise ValueError(
                f"SQL Server merge cannot verify a PRIMARY KEY or UNIQUE constraint "
                f"exactly covering destination.upsert_key {config.upsert_key} on "
                f"{self._table_name(config)!r}."
            ) from exc

        indexes: dict[str, list[str]] = {}
        try:
            for row in rows:
                indexes.setdefault(str(row[0]), []).append(str(row[1]))
        except Exception as exc:
            raise ValueError(
                f"SQL Server merge could not read key metadata for {self._table_name(config)!r}; "
                "refusing to write."
            ) from exc

        wanted = {column.casefold() for column in config.upsert_key}
        if not any(
            len(columns) == len(wanted) and {column.casefold() for column in columns} == wanted
            for columns in indexes.values()
        ):
            raise ValueError(
                f"SQL Server merge requires a PRIMARY KEY or UNIQUE constraint exactly "
                f"covering destination.upsert_key {config.upsert_key} on "
                f"{self._table_name(config)!r}; refusing to write."
            )

    @staticmethod
    def _generated_always_type_support_query() -> str:
        return (
            "SELECT CASE WHEN COL_LENGTH('sys.columns', 'generated_always_type') "
            "IS NULL THEN 0 ELSE 1 END"
        )

    @staticmethod
    def _writable_columns_query(*, include_generated_always_type: bool = True) -> str:
        generated_always_type = ", c.generated_always_type" if include_generated_always_type else ""
        return (
            "SELECT c.name, ty.name, c.is_identity, c.is_computed"
            f"{generated_always_type} "
            "FROM sys.columns AS c "
            "JOIN sys.tables AS t ON t.object_id = c.object_id "
            "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            "JOIN sys.types AS ty ON ty.user_type_id = c.user_type_id "
            "WHERE s.name = %s AND t.name = %s "
            "ORDER BY c.column_id"
        )

    @staticmethod
    def _is_missing_generated_always_type_error(exc: Exception) -> bool:
        """Recognize only SQL Server's missing-column error for the legacy fallback."""
        if len(exc.args) == 1 and isinstance(exc.args[0], tuple):
            error_details = exc.args[0]
        else:
            error_details = exc.args
        if len(error_details) < 2:
            return False
        number, message = error_details[:2]
        if number != 207:
            return False
        if isinstance(message, bytes):
            message = message.decode(errors="replace")
        return "invalid column name" in str(message).casefold()

    def _generated_always_type_supported(self, cur: Any, *, context: str) -> bool:
        """Reuse the write path's version probe and legacy catalog fallback."""
        try:
            cur.execute(self._generated_always_type_support_query())
            support_row = cur.fetchone()
            support_value = support_row[0] if support_row else None
            if support_value not in (0, 1):
                raise RuntimeError("SQL Server generated-always support probe was inconclusive")
            return bool(support_value)
        except Exception as exc:
            if not self._is_missing_generated_always_type_error(exc):
                raise ValueError(
                    f"SQL Server cannot verify {context} for the target table; refusing to write."
                ) from exc
            return False

    def _validate_writable_columns(
        self,
        cur: Any,
        records: list[dict[str, Any]],
        config: SQLServerDestinationConfig,
    ) -> None:
        """Reject source fields SQL Server generates instead of accepting writes."""
        schema, table = _split_table(config.table, config.schema_)
        include_generated_always_type = self._generated_always_type_supported(
            cur, context=f"writable columns for {self._table_name(config)!r}"
        )

        try:
            cur.execute(
                self._writable_columns_query(
                    include_generated_always_type=include_generated_always_type
                ),
                (schema, table),
            )
            rows = cur.fetchall()
        except Exception as exc:
            raise ValueError(
                f"SQL Server cannot verify writable columns for {self._table_name(config)!r}; "
                "refusing to write."
            ) from exc

        generated: dict[str, str] = {}
        try:
            for row in rows:
                column = str(row[0])
                data_type = str(row[1]).casefold()
                if bool(row[2]):
                    reason = "identity"
                elif bool(row[3]):
                    reason = "computed"
                elif include_generated_always_type and bool(row[4]):
                    reason = "generated always"
                elif data_type in {"timestamp", "rowversion"}:
                    reason = "rowversion/timestamp"
                else:
                    continue
                generated[column.casefold()] = reason
        except Exception as exc:
            raise ValueError(
                f"SQL Server could not read writable-column metadata for "
                f"{self._table_name(config)!r}; refusing to write."
            ) from exc

        supplied = {key.casefold(): key for record in records for key in record}
        blocked = [
            (supplied[column], reason) for column, reason in generated.items() if column in supplied
        ]
        if blocked:
            details = ", ".join(f"{column!r} ({reason})" for column, reason in blocked)
            raise ValueError(
                f"SQL Server destination table {self._table_name(config)!r} has non-writable "
                f"column(s) in the model output: {details}. Omit computed and "
                "generated always and rowversion/timestamp columns; identity writes require "
                "IDENTITY_INSERT, "
                "which drt does not enable."
            )

    @staticmethod
    def _reset_connection(conn: Any, *, rollback: bool = True) -> None:
        """Leave a failed write connection unusable and close it."""
        if rollback:
            try:
                conn.rollback()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass

    @classmethod
    def _raise_delivery_unknown(
        cls,
        conn: Any,
        cause: Exception,
        *,
        rollback: bool = True,
        message: str | None = None,
    ) -> None:
        """Raise the standard ambiguous-write error after resetting the connection."""
        if rollback:
            try:
                conn.rollback()
            except Exception:
                pass
        cls._reset_connection(conn, rollback=False)
        raise DeliveryUnknownError(
            message
            or "SQL Server transaction commit delivery is unknown: the transaction "
            "may have committed. Verify the destination before replay.",
            cause=cause,
            attempt=1,
        ) from cause

    @classmethod
    def _commit_or_raise_delivery_unknown(cls, conn: Any) -> None:
        try:
            conn.commit()
        except Exception as exc:
            cls._raise_delivery_unknown(conn, exc)

    @staticmethod
    def _error_number(exc: Exception) -> int | None:
        """Return pymssql's numeric server error code, when present."""
        first = exc.args[0] if exc.args else None
        if isinstance(first, tuple) and first:  # some drivers nest: ((245, b"msg"),)
            first = first[0]
        if isinstance(first, int) and not isinstance(first, bool):
            return first
        return None

    @classmethod
    def _is_delivery_unknown(cls, exc: Exception) -> bool:
        """Recognize write/connection failures whose delivery cannot be proven."""
        if isinstance(exc, (BrokenPipeError, ConnectionError, EOFError)):
            return True
        if isinstance(exc, TimeoutError):
            return True
        number = cls._error_number(exc)
        if number is not None:
            # pymssql raises OperationalError for SERVER errors too (verified on a real
            # SQL Server 2022: a conversion failure, Msg 245, arrives as OperationalError), so
            # the exception type says nothing about delivery. The number does: 20000-20999 are
            # DB-Lib CLIENT errors (timeouts, write/read failures, dead DBPROCESS: the request
            # may or may not have reached the server); every other number is a server message
            # that was received, so the statement was answered and delivery is known.
            if number in _DELIVERY_UNKNOWN_NUMBERS or 20000 <= number < 21000:
                return True
            if number in _ROW_ERROR_NUMBERS:
                return False
        else:
            error_names = {base.__name__.casefold() for base in type(exc).__mro__}
            if error_names & {"operationalerror", "interfaceerror", "mssqldriverexception"}:
                return True
        sqlstate_values = [
            value
            for name in ("sqlstate", "sql_state")
            if isinstance((value := getattr(exc, name, None)), str)
        ]
        sqlstate_values.extend(value for value in exc.args if isinstance(value, str))
        if any("08S01" in value.upper() for value in sqlstate_values):
            return True
        message = str(exc).casefold()
        return any(
            marker in message
            for marker in (
                "connection reset",
                "connection lost",
                "connection closed",
                "connection is broken",
                "communication link failure",
                "dbprocess is dead",
                "server has gone away",
                "socket",
                "transport-level error",
                "broken pipe",
                "timed out",
                "timeout",
            )
        )

    @classmethod
    def _is_skippable_row_error(cls, exc: Exception) -> bool:
        """Return whether a write failure is safe to attribute to one row.

        Driver errors are fail-closed: only the explicit SQL Server number
        allowlist is row-scoped.  Exceptions raised while serializing one
        Python value are not pymssql errors and remain row-local.
        """
        if isinstance(exc, SQLServerBatchError):
            return False
        if cls._is_delivery_unknown(exc):
            return False
        number = cls._error_number(exc)
        if number is not None:
            return number in _ROW_ERROR_NUMBERS
        error_names = {base.__name__.casefold() for base in type(exc).__mro__}
        if error_names & {
            "dataerror",
            "integrityerror",
            "programmingerror",
            "databaseerror",
            "mssqldriverexception",
        }:
            return False
        module = type(exc).__module__.casefold()
        return not module.startswith("pymssql")

    @classmethod
    def _raise_batch_error(cls, conn: Any, cause: Exception) -> None:
        """Abort without copying a batch/session error onto every input row."""
        del cause
        try:
            conn.rollback()
        except Exception as exc:
            if not cls._transaction_already_gone(exc):
                cls._raise_delivery_unknown(conn, exc, rollback=False)
        raise SQLServerBatchError(
            "SQL Server batch write failed; no individual row was attributed."
        ) from None

    @classmethod
    def _raise_replay_batch_error(cls, conn: Any, cause: Exception, committed: int) -> None:
        """A non-row error during row-by-row replay.

        Earlier replay rows are already durable, so a plain batch error would invite a
        blind re-send of the whole batch (duplicate inserts / repeated side effects).
        """
        if committed:
            cls._raise_delivery_unknown(conn, cause)
        cls._raise_batch_error(conn, cause)

    @classmethod
    def _rollback_replay_row_or_raise(cls, conn: Any) -> None:
        try:
            conn.rollback()
        except Exception as exc:
            if cls._transaction_already_gone(exc):
                return
            cls._raise_delivery_unknown(conn, exc, rollback=False)

    @classmethod
    def _transaction_already_gone(cls, exc: BaseException) -> bool:
        """True for 'ROLLBACK has no corresponding BEGIN' (Msg 3903).

        Verified on a real SQL Server 2022: a data error such as a conversion failure
        (Msg 245) rolls the whole transaction back on the server, so the driver's own
        ROLLBACK afterwards fails with 3903. The transaction is gone, which is exactly
        what the rollback was meant to achieve, so it is not a delivery-unknown signal.
        pymssql wraps the server error, so look at the whole exception chain.
        """
        seen: set[int] = set()
        current: BaseException | None = exc
        while current is not None and id(current) not in seen:
            seen.add(id(current))
            if cls._error_number(current) == 3903:  # type: ignore[arg-type]
                return True
            text = " ".join(str(arg) for arg in current.args)
            if "(3903," in text or "no corresponding BEGIN TRANSACTION" in text:
                return "ROLLBACK" in text.upper()
            current = current.__cause__ or current.__context__
        return False

    @staticmethod
    def _table_name(config: SQLServerDestinationConfig) -> str:
        schema, table = _split_table(config.table, config.schema_)
        return f"{schema}.{table}"

    @classmethod
    def _table_ident(cls, config: SQLServerDestinationConfig) -> str:
        return bracket_quote_ident(cls._table_name(config))

    @staticmethod
    def _rows_per_statement(parameters_per_row: int) -> int:
        if parameters_per_row <= 0:
            raise ValueError("parameters_per_row must be positive")
        return max(1, _PARAMETER_BUDGET // parameters_per_row)

    @staticmethod
    def _build_insert_sql(table: str, columns: list[str]) -> str:
        if not columns:
            raise ValueError("SQL Server cannot insert a record with no columns.")
        if len(columns) > _PARAMETER_BUDGET:
            raise ValueError(
                "SQL Server INSERT exceeds the conservative 2000-parameter budget; "
                "reduce the record width."
            )
        quoted = ", ".join(bracket_quote_ident_part(column) for column in columns)
        placeholders = ", ".join(["%s"] * len(columns))
        return f"INSERT INTO {bracket_quote_ident(table)} ({quoted}) VALUES ({placeholders})"

    @staticmethod
    def _build_update_sql(
        table: str,
        update_columns: list[str],
        upsert_key: list[str],
        fill_cols: set[str] | frozenset[str] = frozenset(),
        string_fill_cols: set[str] | frozenset[str] = frozenset(),
    ) -> str:
        if not upsert_key:
            raise ValueError("SQL Server keyed writes require upsert_key.")
        if len(update_columns) + len(upsert_key) > _PARAMETER_BUDGET:
            raise ValueError(
                "SQL Server UPDATE exceeds the conservative 2000-parameter budget; "
                "reduce the record width or key width."
            )
        target = bracket_quote_ident(table)
        if update_columns:
            assignments = ", ".join(
                (
                    f"{bracket_quote_ident_part(column)} = CASE WHEN "
                    f"{bracket_quote_ident_part(column)} IS NULL OR "
                    f"LTRIM(RTRIM(CONVERT(NVARCHAR(MAX), "
                    f"{bracket_quote_ident_part(column)}))) = N'' THEN %s ELSE "
                    f"{bracket_quote_ident_part(column)} END"
                    if column in string_fill_cols
                    else (
                        f"{bracket_quote_ident_part(column)} = CASE WHEN "
                        f"{bracket_quote_ident_part(column)} IS NULL THEN %s ELSE "
                        f"{bracket_quote_ident_part(column)} END"
                        if column in fill_cols
                        else f"{bracket_quote_ident_part(column)} = %s"
                    )
                )
                for column in update_columns
            )
        else:
            # A key-only merge still needs the update leg to make the
            # missing-row decision under the same key-range lock.
            key = bracket_quote_ident_part(upsert_key[0])
            assignments = f"{key} = {key}"
        predicate = " AND ".join(
            f"{bracket_quote_ident_part(column)} = %s" for column in upsert_key
        )
        return f"UPDATE {target} WITH (UPDLOCK, HOLDLOCK) SET {assignments} WHERE {predicate}"

    @staticmethod
    def _build_match_exists_sql(table: str, upsert_key: list[str]) -> str:
        """Build a collation-aware existence probe for ``create_only``.

        SQL Server's normal equality is intentional here: it is the same
        equality used by the unique key and by the keyed UPDATE, including
        case-insensitive and trailing-space collation rules.
        """
        if not upsert_key:
            raise ValueError("SQL Server keyed writes require upsert_key.")
        if len(upsert_key) > _PARAMETER_BUDGET:
            raise ValueError(
                "SQL Server key probe exceeds the conservative 2000-parameter budget; "
                "reduce the key width."
            )
        target = bracket_quote_ident(table)
        predicate = " AND ".join(
            f"{bracket_quote_ident_part(column)} = %s" for column in upsert_key
        )
        return f"SELECT 1 FROM {target} WITH (UPDLOCK, HOLDLOCK) WHERE {predicate}"

    @staticmethod
    def _fill_empty_type_query() -> str:
        return (
            "SELECT c.name, ty.name FROM sys.columns AS c "
            "JOIN sys.tables AS t ON t.object_id = c.object_id "
            "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            "JOIN sys.types AS ty ON ty.user_type_id = c.system_type_id "
            "WHERE s.name = %s AND t.name = %s"
        )

    def _fill_empty_columns(
        self,
        cur: Any,
        config: SQLServerDestinationConfig,
        sync_options: SyncOptions,
        update_columns: list[str],
    ) -> tuple[set[str], set[str]]:
        """Resolve ``fill_empty`` against verified SQL Server column types.

        For character columns, SQL Server treats NULL and blank/space-only
        values as empty. Other types can only be empty when NULL; their
        non-NULL values (including numeric zero) are always preserved. Failing
        closed when catalog metadata is unavailable prevents a policy from
        silently degrading into an unverified write shape.
        """
        fill_cols = sync_options.fill_empty_columns(update_columns, case_insensitive=True)
        if not fill_cols:
            return set(), set()
        schema, table = _split_table(config.table, config.schema_)
        try:
            cur.execute(self._fill_empty_type_query(), (schema, table))
            rows = cur.fetchall()
            types = {str(row[0]).casefold(): str(row[1]).casefold() for row in rows}
        except Exception as exc:
            raise ValueError(
                f"SQL Server cannot verify fill_empty column types for "
                f"{self._table_name(config)!r}; refusing to write."
            ) from exc
        missing = sorted(column for column in fill_cols if column.casefold() not in types)
        if missing:
            raise ValueError(
                f"SQL Server fill_empty column(s) {missing!r} are not present on "
                f"{self._table_name(config)!r}; check the spelling."
            )
        character_types = {
            "char",
            "nchar",
            "varchar",
            "nvarchar",
            "text",
            "ntext",
        }
        string_fill_cols = {
            column for column in fill_cols if types[column.casefold()] in character_types
        }
        return fill_cols, string_fill_cols

    def _dialect_connect(self, config: Any, query_tags: dict[str, str] | None = None) -> Any:
        del query_tags
        assert isinstance(config, SQLServerDestinationConfig)
        return self._connect(config)

    def _qualify_ident(self, name: str) -> str:
        return bracket_quote_ident(name)

    def _mirror_table_ident(self, config: Any) -> str:
        assert isinstance(config, SQLServerDestinationConfig)
        return self._table_name(config)

    @staticmethod
    def _connect(config: SQLServerDestinationConfig) -> Any:
        host = resolve_env(config.host, config.host_env)
        database = resolve_env(config.database, config.database_env)
        user = resolve_env(config.user, config.user_env) or ""
        password = resolve_env(config.password, config.password_env) or ""
        if not host:
            raise ValueError("SQL Server destination: host could not be resolved.")
        if not database:
            raise ValueError("SQL Server destination: database could not be resolved.")
        try:
            import pymssql  # type: ignore[import-untyped]
        except ImportError as exc:
            raise ImportError(
                "SQL Server support requires: pip install drt-core[sqlserver]"
            ) from exc
        return pymssql.connect(
            server=host,
            port=str(config.port),
            user=user,
            password=password,
            database=database,
        )

    def _load_upsert(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        config: SQLServerDestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del columns
        self._validate_writable_columns(cur, records, config)
        if config.mode == "merge" or sync_options.mode == "mirror":
            assert config.upsert_key
            missing = [
                key
                for key in config.upsert_key
                if not all(
                    self._managed_record_column(record, key) is not None for record in records
                )
            ]
            if missing:
                raise ValueError(f"upsert_key columns missing from the model output: {missing}")
            self._validate_merge_upsert_constraint(cur, config)
            self._validate_sqlserver_key_equality(cur, records, config)
        schema = self._resolve_schema(config)
        result = SyncResult()
        if config.mode == "merge" or sync_options.mode == "mirror":
            # The update-or-insert decision reads cursor.rowcount, which is -1
            # when the server defaults to NOCOUNT ON.
            cur.execute("SET NOCOUNT OFF")
        if config.mode == "merge":
            if sync_options.write_policy_overrides:
                # A misspelled override would leave the intended column on the
                # default policy, which may overwrite. Check against the catalog
                # itself, so this also holds with introspect_schema: false.
                cur.execute(
                    self._fill_empty_type_query(), _split_table(config.table, config.schema_)
                )
                self._validate_write_policy_overrides(
                    sync_options, {str(row[0]): str(row[1]) for row in cur.fetchall()}
                )
            key_names = {
                self._managed_normalize_identifier(column) for column in config.upsert_key or []
            }
            for run_columns, _run_records in self._contiguous_signature_runs(records):
                update_columns = [
                    column
                    for column in run_columns
                    if self._managed_normalize_identifier(column) not in key_names
                ]
                if sync_options.match_policy == "update_only" and not update_columns:
                    raise ValueError(
                        "sync.match_policy: update_only needs at least one non-key "
                        "column to update, but every column is in upsert_key."
                    )
                if sync_options.uses_fill_empty:
                    self._fill_empty_columns(cur, config, sync_options, update_columns)
        if sync_options.on_error == "skip":
            if config.mode == "insert" and sync_options.mode != "mirror":
                self._write_insert_batch_skip(
                    conn, cur, records, sync_options, result, config, schema
                )
            else:
                self._write_merge_batch_skip(
                    conn, cur, records, sync_options, result, config, schema
                )
            if sync_options.mode == "mirror":
                if result.failed:
                    self._mirror_aborted = True
                else:
                    self._stage_mirror_source_keys(cur, records, config, schema)
                    self._commit_or_raise_delivery_unknown(conn)
            return result

        skipped_indices: set[int] = set()
        offset = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            if config.mode == "insert" and sync_options.mode != "mirror":
                completed = self._write_rows(
                    conn,
                    cur,
                    run_records,
                    run_columns,
                    self._build_insert_sql(self._table_name(config), run_columns),
                    run_columns,
                    result,
                    base_index=offset,
                    schema=schema,
                    config=config,
                    batch_records=records,
                )
            else:
                assert config.upsert_key
                run_column_names = {
                    self._managed_normalize_identifier(column) for column in run_columns
                }
                missing = [
                    key
                    for key in config.upsert_key
                    if self._managed_normalize_identifier(key) not in run_column_names
                ]
                if missing:
                    raise ValueError(f"upsert_key columns missing from the model output: {missing}")
                completed = self._write_merge_rows(
                    conn,
                    cur,
                    run_records,
                    run_columns,
                    config,
                    result,
                    offset,
                    schema,
                    records,
                    sync_options,
                    skipped_indices,
                )
            if not completed:
                if sync_options.mode == "mirror":
                    self._mirror_aborted = True
                return result
            offset += len(run_records)
        if sync_options.mode == "mirror":
            self._stage_mirror_source_keys(cur, records, config, schema)
        self._commit_or_raise_delivery_unknown(conn)
        return result

    def _finalize_mirror(
        self,
        config: Any,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        assert isinstance(config, SQLServerDestinationConfig)
        if sync_options._interrupted or self._mirror_aborted:
            self._cleanup_mirror_stage(config)
            return None
        stage = self._mirror_stage_table
        if stage is None:
            return None

        target = self._table_name(config)
        conn = self._connect(config)
        active_error: BaseException | None = None
        try:
            cur = tagged_cursor(conn.cursor(), sync_options)
            guards_enabled = self._delete_guards_enabled(sync_options)
            if guards_enabled:
                self._ensure_runtime_guard_transactionality(cur, [(target, "target table")])
                cur.execute(self._build_table_count(target))
                baseline = int(cur.fetchone()[0])
            else:
                baseline = None

            statement = self._build_staged_mirror_delete(target, stage, config.upsert_key)
            if guards_enabled:
                try:
                    # The guard needs the DELETE count, hidden by NOCOUNT ON.
                    cur.execute("SET NOCOUNT OFF")
                    self._begin_guarded_delete(cur)
                    cur.execute(statement)
                    self._enforce_delete_guards(
                        sync_options,
                        deletes=self._affected_rows(cur),
                        baseline=baseline,
                    )
                except BaseException as delete_error:  # noqa: BLE001 — rollback then re-raise
                    self._end_guarded_delete()
                    _rollback_after_guard(conn, delete_error)
            else:
                cur.execute(statement)

            cur.execute(f"DROP TABLE IF EXISTS {bracket_quote_ident(stage)}")
            conn.commit()
        except BaseException as exc:  # noqa: BLE001 — cleanup must preserve the outcome
            active_error = exc
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001 — preserve the original failure
                pass
            try:
                cleanup_cur = conn.cursor()
                cleanup_cur.execute(f"DROP TABLE IF EXISTS {bracket_quote_ident(stage)}")
                conn.commit()
            except Exception:  # noqa: BLE001 — an orphan is safer than masking the outcome
                try:
                    conn.rollback()
                except Exception:  # noqa: BLE001
                    pass
            raise
        finally:
            try:
                conn.close()
            except Exception:
                if active_error is None:
                    raise
            self._mirror_stage_table = None
            self._mirror_aborted = False

        return SyncResult()

    def _stage_mirror_source_keys(
        self,
        cur: Any,
        records: list[dict[str, Any]],
        config: SQLServerDestinationConfig,
        schema: dict[str, str] | None,
    ) -> None:
        """Persist observed keys in a per-run table, below SQL Server's limit."""
        assert config.upsert_key
        if self._mirror_stage_table is None:
            schema_name, table_name = _split_table(config.table, config.schema_)
            suffix = f"__drt_mirror_keys_{uuid.uuid4().hex}"
            relation = f"{table_name[: max(1, 128 - len(suffix))]}{suffix}"
            self._mirror_stage_table = f"{schema_name}.{relation}"
            columns = ", ".join(bracket_quote_ident_part(column) for column in config.upsert_key)
            cur.execute(
                f"SELECT TOP (0) {columns} INTO "
                f"{bracket_quote_ident(self._mirror_stage_table)} FROM {self._table_ident(config)}"
            )

        statement = (
            f"INSERT INTO {bracket_quote_ident(self._mirror_stage_table)} "
            f"({', '.join(bracket_quote_ident_part(column) for column in config.upsert_key)}) "
            f"VALUES ({', '.join(['%s'] * len(config.upsert_key))})"
        )
        values = [
            tuple(
                _serialize_config_value(
                    self._managed_record_value(record, column), column, config, schema
                )
                for column in config.upsert_key
            )
            for record in records
        ]
        chunk_size = self._rows_per_statement(len(config.upsert_key))
        for offset in range(0, len(values), chunk_size):
            cur.executemany(statement, values[offset : offset + chunk_size])

    def _build_staged_mirror_delete(
        self, target: str, stage: str, upsert_cols: list[str] | None
    ) -> str:
        if not upsert_cols:
            raise ValueError("SQL Server mirror delete requires at least one source key.")
        equality = " AND ".join(
            f"source.{bracket_quote_ident_part(column)} = target.{bracket_quote_ident_part(column)}"
            for column in upsert_cols
        )
        return (
            f"DELETE target FROM {bracket_quote_ident(target)} AS target "
            "WHERE NOT EXISTS (SELECT 1 FROM "
            f"{bracket_quote_ident(stage)} AS source WHERE {equality})"
        )

    def _cleanup_mirror_stage(self, config: SQLServerDestinationConfig) -> None:
        stage = self._mirror_stage_table
        if stage is None:
            self._mirror_aborted = False
            return
        conn = self._connect(config)
        try:
            cur = conn.cursor()
            cur.execute(f"DROP TABLE IF EXISTS {bracket_quote_ident(stage)}")
            conn.commit()
        finally:
            conn.close()
            self._mirror_stage_table = None
            self._mirror_aborted = False

    def abort_mirror(self, config: DestinationConfig, sync_options: SyncOptions) -> None:
        """Clean staged keys when the engine cannot safely finalize a mirror."""
        del sync_options
        assert isinstance(config, SQLServerDestinationConfig)
        if self._mirror_stage_table is None:
            return
        try:
            self._cleanup_mirror_stage(config)
        except Exception as exc:  # noqa: BLE001 — never mask the incomplete run
            logging.getLogger(__name__).warning(
                "SQL Server mirror staging cleanup failed for %s: %s",
                self._mirror_stage_table,
                exc,
            )

    def _accumulate_mirror_state(
        self,
        records: list[dict[str, Any]],
        result: SyncResult,
        config: Any,
        sync_options: SyncOptions,
    ) -> None:
        """SQL Server uses the staging table instead of an in-memory key list."""
        del records, config, sync_options
        if result.failed:
            self._mirror_aborted = True

    @staticmethod
    def _reset_batch_result(
        result: SyncResult,
        success: int,
        failed: int,
        row_error_count: int,
        skipped: int | None = None,
        skipped_no_match: int | None = None,
    ) -> None:
        result.success = success
        result.failed = failed
        del result.row_errors[row_error_count:]
        if skipped is not None:
            result.skipped = skipped
        if skipped_no_match is not None:
            result.skipped_no_match = skipped_no_match

    def _execute_merge_row(
        self,
        cur: Any,
        record: dict[str, Any],
        columns: list[str],
        config: SQLServerDestinationConfig,
        schema: dict[str, str] | None,
        update_sql: str,
        insert_sql: str,
        update_columns: list[str],
        match_exists_sql: str,
        match_policy: str,
    ) -> bool:
        assert config.upsert_key
        key_values = tuple(
            _serialize_config_value(
                self._managed_record_value(record, column), column, config, schema
            )
            for column in config.upsert_key
        )
        update_values = tuple(
            _serialize_config_value(
                self._managed_record_value(record, column), column, config, schema
            )
            for column in update_columns
        )
        if match_policy == "create_only":
            cur.execute(match_exists_sql, key_values)
            if cur.fetchone() is not None:
                return True
            cur.execute(
                insert_sql,
                tuple(
                    _serialize_config_value(
                        self._managed_record_value(record, column), column, config, schema
                    )
                    for column in columns
                ),
            )
            return False
        cur.execute(update_sql, update_values + key_values)
        rowcount = getattr(cur, "rowcount", None)
        if not isinstance(rowcount, int) or isinstance(rowcount, bool) or rowcount < 0:
            raise SQLServerBatchError(
                "SQL Server did not report how many rows the update matched; "
                "keyed writes cannot continue with row counts suppressed."
            )
        if rowcount == 0:
            if match_policy == "update_only":
                return True
            cur.execute(
                insert_sql,
                tuple(
                    _serialize_config_value(
                        self._managed_record_value(record, column), column, config, schema
                    )
                    for column in columns
                ),
            )
            return False
        return False

    def _replay_insert_rows(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        result: SyncResult,
        base_index: int,
        config: SQLServerDestinationConfig,
        schema: dict[str, str] | None,
        table: str | None = None,
    ) -> None:
        """Replay an insert batch as one transaction per row after batch rollback."""
        committed = 0
        target = table or self._table_name(config)
        for index, record in enumerate(records):
            columns = list(record)
            statement = self._build_insert_sql(target, columns)
            try:
                values = tuple(
                    _serialize_config_value(
                        self._managed_record_value(record, column), column, config, schema
                    )
                    for column in columns
                )
                cur.execute(statement, values)
            except Exception as exc:
                if self._is_delivery_unknown(exc):
                    self._raise_delivery_unknown(conn, exc)
                if not self._is_skippable_row_error(exc):
                    self._raise_replay_batch_error(conn, exc, committed)
                self._rollback_replay_row_or_raise(conn)
                self._record_row_error(result, base_index + index, record, exc)
                continue
            self._commit_or_raise_delivery_unknown(conn)
            committed += 1
            result.success += 1

    def _write_replace_batch_skip(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        result: SyncResult,
        config: SQLServerDestinationConfig,
        schema: dict[str, str] | None,
        table: str,
        restore_after_rollback: Any,
    ) -> None:
        """Batch-first replace writes with SQL Server's row-replay fallback.

        SQL Server can roll back the whole transaction after one statement
        failure, so replace cannot use the Postgres/MySQL SAVEPOINT loop. The
        restore callback re-establishes the destructive first step (TRUNCATE or
        the shadow table) before replaying rows one transaction at a time.
        """
        success_before = result.success
        failed_before = result.failed
        row_errors_before = len(result.row_errors)
        try:
            for run_columns, run_records in self._contiguous_signature_runs(records):
                statement = self._build_insert_sql(table, run_columns)
                for record in run_records:
                    values = tuple(
                        _serialize_config_value(
                            self._managed_record_value(record, column), column, config, schema
                        )
                        for column in run_columns
                    )
                    cur.execute(statement, values)
                    result.success += 1
        except Exception as exc:
            if self._is_delivery_unknown(exc):
                self._raise_delivery_unknown(conn, exc)
            if not self._is_skippable_row_error(exc):
                self._raise_batch_error(conn, exc)
            self._rollback_replay_row_or_raise(conn)
            restore_after_rollback()
            self._reset_batch_result(result, success_before, failed_before, row_errors_before)
            self._replay_insert_rows(conn, cur, records, result, 0, config, schema, table)
            return
        self._commit_or_raise_delivery_unknown(conn)

    def _replay_merge_rows(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        result: SyncResult,
        base_index: int,
        config: SQLServerDestinationConfig,
        schema: dict[str, str] | None,
        sync_options: SyncOptions,
    ) -> None:
        """Replay a merge batch as one transaction per row after batch rollback."""
        assert config.upsert_key
        committed = 0
        for index, record in enumerate(records):
            columns = list(record)
            key_names = {self._managed_normalize_identifier(column) for column in config.upsert_key}
            update_columns = [
                column
                for column in columns
                if self._managed_normalize_identifier(column) not in key_names
            ]
            fill_cols, string_fill_cols = self._fill_empty_columns(
                cur, config, sync_options, update_columns
            )
            update_sql = self._build_update_sql(
                self._table_name(config),
                update_columns,
                config.upsert_key,
                fill_cols,
                string_fill_cols,
            )
            insert_sql = self._build_insert_sql(self._table_name(config), columns)
            match_exists_sql = self._build_match_exists_sql(
                self._table_name(config), config.upsert_key
            )
            try:
                no_match = self._execute_merge_row(
                    cur,
                    record,
                    columns,
                    config,
                    schema,
                    update_sql,
                    insert_sql,
                    update_columns,
                    match_exists_sql,
                    sync_options.match_policy,
                )
            except Exception as exc:
                if self._is_delivery_unknown(exc):
                    self._raise_delivery_unknown(conn, exc)
                if not self._is_skippable_row_error(exc):
                    self._raise_replay_batch_error(conn, exc, committed)
                self._rollback_replay_row_or_raise(conn)
                self._record_row_error(result, base_index + index, record, exc)
                continue
            self._commit_or_raise_delivery_unknown(conn)
            committed += 1
            if no_match:
                result.skipped += 1
                result.skipped_no_match += 1
            else:
                result.success += 1

    def _write_insert_batch_skip(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        sync_options: SyncOptions,
        result: SyncResult,
        config: SQLServerDestinationConfig,
        schema: dict[str, str] | None,
    ) -> None:
        del sync_options
        success_before = result.success
        failed_before = result.failed
        row_errors_before = len(result.row_errors)
        try:
            for run_columns, run_records in self._contiguous_signature_runs(records):
                statement = self._build_insert_sql(self._table_name(config), run_columns)
                for record in run_records:
                    values = tuple(
                        _serialize_config_value(
                            self._managed_record_value(record, column), column, config, schema
                        )
                        for column in run_columns
                    )
                    cur.execute(statement, values)
                    result.success += 1
        except Exception as exc:
            if self._is_delivery_unknown(exc):
                self._raise_delivery_unknown(conn, exc)
            if not self._is_skippable_row_error(exc):
                self._raise_batch_error(conn, exc)
            self._rollback_replay_row_or_raise(conn)
            self._reset_batch_result(result, success_before, failed_before, row_errors_before)
            self._replay_insert_rows(conn, cur, records, result, 0, config, schema)
            return
        self._commit_or_raise_delivery_unknown(conn)

    def _write_merge_batch_skip(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        sync_options: SyncOptions,
        result: SyncResult,
        config: SQLServerDestinationConfig,
        schema: dict[str, str] | None,
    ) -> None:
        assert config.upsert_key
        success_before = result.success
        failed_before = result.failed
        row_errors_before = len(result.row_errors)
        skipped_before = result.skipped
        skipped_no_match_before = result.skipped_no_match
        try:
            for run_columns, run_records in self._contiguous_signature_runs(records):
                key_names = {
                    self._managed_normalize_identifier(column) for column in config.upsert_key
                }
                update_columns = [
                    column
                    for column in run_columns
                    if self._managed_normalize_identifier(column) not in key_names
                ]
                fill_cols, string_fill_cols = self._fill_empty_columns(
                    cur, config, sync_options, update_columns
                )
                update_sql = self._build_update_sql(
                    self._table_name(config),
                    update_columns,
                    config.upsert_key,
                    fill_cols,
                    string_fill_cols,
                )
                insert_sql = self._build_insert_sql(self._table_name(config), run_columns)
                match_exists_sql = self._build_match_exists_sql(
                    self._table_name(config), config.upsert_key
                )
                for record in run_records:
                    no_match = self._execute_merge_row(
                        cur,
                        record,
                        run_columns,
                        config,
                        schema,
                        update_sql,
                        insert_sql,
                        update_columns,
                        match_exists_sql,
                        sync_options.match_policy,
                    )
                    if no_match:
                        result.skipped += 1
                        result.skipped_no_match += 1
                    else:
                        result.success += 1
        except Exception as exc:
            if self._is_delivery_unknown(exc):
                self._raise_delivery_unknown(conn, exc)
            if not self._is_skippable_row_error(exc):
                self._raise_batch_error(conn, exc)
            self._rollback_replay_row_or_raise(conn)
            self._reset_batch_result(
                result,
                success_before,
                failed_before,
                row_errors_before,
                skipped_before,
                skipped_no_match_before,
            )
            self._replay_merge_rows(conn, cur, records, result, 0, config, schema, sync_options)
            return
        self._commit_or_raise_delivery_unknown(conn)

    def _write_rows(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        statement: str,
        value_columns: list[str],
        result: SyncResult,
        base_index: int,
        *,
        schema: dict[str, str] | None,
        config: SQLServerDestinationConfig,
        batch_records: list[dict[str, Any]],
    ) -> bool:
        for index, record in enumerate(records):
            try:
                values = tuple(
                    _serialize_config_value(
                        self._managed_record_value(record, column), column, config, schema
                    )
                    for column in value_columns
                )
                cur.execute(statement, values)
                result.success += 1
            except Exception as exc:
                if self._is_delivery_unknown(exc):
                    self._raise_delivery_unknown(conn, exc)
                self._record_row_error(result, base_index + index, record, exc)
                self._rollback_replay_row_or_raise(conn)
                self._mark_batch_aborted(result, batch_records, base_index + index)
                return False
        return True

    def _write_merge_rows(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        config: SQLServerDestinationConfig,
        result: SyncResult,
        base_index: int,
        schema: dict[str, str] | None,
        batch_records: list[dict[str, Any]],
        sync_options: SyncOptions,
        skipped_indices: set[int],
    ) -> bool:
        assert config.upsert_key
        key_names = {self._managed_normalize_identifier(column) for column in config.upsert_key}
        update_columns = [
            column
            for column in columns
            if self._managed_normalize_identifier(column) not in key_names
        ]
        fill_cols, string_fill_cols = self._fill_empty_columns(
            cur, config, sync_options, update_columns
        )
        update_sql = self._build_update_sql(
            self._table_name(config),
            update_columns,
            config.upsert_key,
            fill_cols,
            string_fill_cols,
        )
        insert_sql = self._build_insert_sql(self._table_name(config), columns)
        match_exists_sql = self._build_match_exists_sql(self._table_name(config), config.upsert_key)
        for index, record in enumerate(records):
            try:
                no_match = self._execute_merge_row(
                    cur,
                    record,
                    columns,
                    config,
                    schema,
                    update_sql,
                    insert_sql,
                    update_columns,
                    match_exists_sql,
                    sync_options.match_policy,
                )
                if no_match:
                    result.skipped += 1
                    result.skipped_no_match += 1
                    skipped_indices.add(base_index + index)
                else:
                    result.success += 1
            except Exception as exc:
                if self._is_delivery_unknown(exc):
                    self._raise_delivery_unknown(conn, exc)
                self._record_row_error(result, base_index + index, record, exc)
                self._rollback_replay_row_or_raise(conn)
                self._mark_batch_aborted(
                    result,
                    batch_records,
                    base_index + index,
                    exclude_indices=frozenset(skipped_indices),
                )
                return False
        return True

    def _load_replace(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: SQLServerDestinationConfig,
    ) -> SyncResult:
        del columns, table
        target = self._table_name(config)
        self._validate_writable_columns(cur, records, config)
        truncated_this_call = False
        if not self._replace_truncated:
            self._validate_replace_truncate(cur, config)
            cur.execute(f"TRUNCATE TABLE {bracket_quote_ident(target)}")
            self._replace_truncated = True
            truncated_this_call = True

        result = SyncResult()
        schema = self._resolve_schema(config)
        if sync_options.on_error == "skip":

            def restore_after_rollback() -> None:
                if truncated_this_call:
                    # SQL Server rolls the TRUNCATE back with the failed batch.
                    # Re-issue it before the row-by-row replay, otherwise the
                    # replay would append to the old generation. Commit it on its
                    # own: each replayed row is a transaction, and a failing first
                    # row would otherwise roll the TRUNCATE back again.
                    self._validate_replace_truncate(cur, config)
                    cur.execute(f"TRUNCATE TABLE {bracket_quote_ident(target)}")
                    self._commit_or_raise_delivery_unknown(conn)

            self._write_replace_batch_skip(
                conn,
                cur,
                records,
                result,
                config,
                schema,
                target,
                restore_after_rollback,
            )
            return result

        offset = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            completed = self._write_rows(
                conn,
                cur,
                run_records,
                run_columns,
                self._build_insert_sql(target, run_columns),
                run_columns,
                result,
                offset,
                schema=schema,
                config=config,
                batch_records=records,
            )
            if not completed:
                if truncated_this_call:
                    self._replace_truncated = False
                return result
            offset += len(run_records)
        self._commit_or_raise_delivery_unknown(conn)
        return result

    def _load_insert_records(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        config: SQLServerDestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        result = SyncResult()
        schema = self._resolve_schema(config)
        if sync_options.on_error == "skip":
            self._write_insert_batch_skip(conn, cur, records, sync_options, result, config, schema)
            return result

        offset = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            completed = self._write_rows(
                conn,
                cur,
                run_records,
                run_columns,
                self._build_insert_sql(self._table_name(config), run_columns),
                run_columns,
                result,
                offset,
                schema=schema,
                config=config,
                batch_records=records,
            )
            if not completed:
                return result
            offset += len(run_records)
        self._commit_or_raise_delivery_unknown(conn)
        return result

    @staticmethod
    def _replace_swap_metadata_query() -> str:
        """Return metadata that ``SELECT INTO`` plus our clone cannot preserve."""
        return (
            "SELECT t.object_id, "
            "CASE WHEN EXISTS ("
            "SELECT 1 FROM sys.key_constraints AS kc "
            "WHERE kc.parent_object_id = t.object_id "
            "UNION ALL SELECT 1 FROM sys.check_constraints AS cc "
            "WHERE cc.parent_object_id = t.object_id "
            "UNION ALL SELECT 1 FROM sys.foreign_keys AS fk "
            "WHERE fk.parent_object_id = t.object_id OR fk.referenced_object_id = t.object_id"
            ") THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.indexes AS i "
            "WHERE i.object_id = t.object_id AND i.index_id > 0) THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.default_constraints AS dc "
            "WHERE dc.parent_object_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.columns AS c "
            "WHERE c.object_id = t.object_id AND c.is_identity = 1) THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.database_permissions AS dp "
            "WHERE dp.major_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.triggers AS tr "
            "WHERE tr.parent_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.columns AS c "
            "JOIN sys.types AS ty ON ty.user_type_id = c.user_type_id "
            "WHERE c.object_id = t.object_id AND (c.is_computed = 1 "
            "OR c.is_sparse = 1 OR c.is_column_set = 1 "
            "OR ty.name IN ('timestamp', 'rowversion'))) THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.security_predicates AS sp "
            "WHERE sp.target_object_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN t.temporal_type <> 0 OR t.history_table_id IS NOT NULL "
            "OR EXISTS (SELECT 1 FROM sys.tables AS ht "
            "WHERE ht.history_table_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN t.is_memory_optimized = 1 THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.change_tracking_tables AS ct "
            "WHERE ct.object_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN t.is_tracked_by_cdc = 1 THEN 1 ELSE 0 END, "
            "CASE WHEN t.is_replicated = 1 OR t.is_merge_published = 1 "
            "OR t.is_sync_tran_subscribed = 1 THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.indexes AS pi "
            "JOIN sys.partition_schemes AS ps ON ps.data_space_id = pi.data_space_id "
            "WHERE pi.object_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN t.is_node = 1 OR t.is_edge = 1 THEN 1 ELSE 0 END, "
            "CASE WHEN t.ledger_type <> 0 OR t.ledger_view_id IS NOT NULL "
            "THEN 1 ELSE 0 END, "
            "CASE WHEN t.is_external = 1 OR t.is_filetable = 1 "
            "OR t.filestream_data_space_id IS NOT NULL "
            "OR t.is_remote_data_archive_enabled = 1 "
            "OR EXISTS (SELECT 1 FROM sys.external_tables AS et "
            "WHERE et.object_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.masked_columns AS mc "
            "WHERE mc.object_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.columns AS ec "
            "WHERE ec.object_id = t.object_id AND ec.encryption_type IS NOT NULL "
            "AND ec.encryption_type <> 0) THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.extended_properties AS ep "
            "WHERE ep.class = 1 AND ep.major_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.partitions AS p "
            "WHERE p.object_id = t.object_id AND p.data_compression <> 0) "
            "THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.fulltext_indexes AS fi "
            "WHERE fi.object_id = t.object_id) THEN 1 ELSE 0 END, "
            # SELECT INTO creates the table on the default filegroup with
            # default options and no individual owner.
            "CASE WHEN EXISTS (SELECT 1 FROM sys.indexes AS hi "
            "JOIN sys.data_spaces AS ds ON ds.data_space_id = hi.data_space_id "
            "WHERE hi.object_id = t.object_id AND hi.index_id IN (0, 1) "
            "AND ds.is_default = 0) "
            "OR EXISTS (SELECT 1 FROM sys.data_spaces AS lob "
            "WHERE lob.data_space_id = t.lob_data_space_id AND lob.is_default = 0) "
            "OR t.uses_ansi_nulls = 0 OR t.lock_on_bulk_load = 1 "
            "OR t.text_in_row_limit <> 0 OR t.large_value_types_out_of_row = 1 "
            "THEN 1 ELSE 0 END, "
            "CASE WHEN t.principal_id IS NOT NULL THEN 1 ELSE 0 END "
            "FROM sys.tables AS t JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            # Without VIEW DEFINITION, dependent views and security policies the
            # login cannot see would look like they do not exist.
            "WHERE s.name = %s AND t.name = %s "
            "AND HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'VIEW DEFINITION') = 1"
        )

    def _validate_replace_swap_metadata(self, cur: Any, config: SQLServerDestinationConfig) -> None:
        schema, table = _split_table(config.table, config.schema_)
        self._validate_replace_swap_metadata_by_name(cur, schema, table, self._table_name(config))

    def _validate_replace_swap_metadata_by_name(
        self, cur: Any, schema: str, table: str, display_name: str
    ) -> None:
        try:
            cur.execute(self._replace_swap_metadata_query(), (schema, table))
            row = cur.fetchone()
        except Exception as exc:
            raise ValueError(
                f"SQL Server replace_strategy: swap cannot verify metadata for "
                f"{display_name!r}; use replace_strategy: truncate or fix catalog "
                "permissions/version support before retrying."
            ) from exc
        if not row or row[0] is None:
            raise ValueError(
                f"SQL Server replace_strategy: swap requires an existing target table "
                f"{display_name!r} and the database VIEW DEFINITION permission."
            )
        labels = (
            "constraints",
            "indexes",
            "defaults",
            "identity",
            "table permissions",
            "triggers",
            "computed/rowversion/sparse columns",
            "security predicates/policies",
            "temporal current/history tables",
            "memory-optimized tables",
            "change tracking",
            "CDC",
            "replication",
            "partitioning",
            "graph tables",
            "ledger tables",
            "external/FileTables/FILESTREAM",
            "data masking",
            "column encryption",
            "extended properties",
            "non-default compression",
            "full-text indexes",
            "a non-default filegroup or table options",
            "an individual table owner",
        )
        if len(row) != len(labels) + 1:
            raise ValueError(
                f"SQL Server replace_strategy: swap metadata for {display_name!r} was "
                "incomplete; use replace_strategy: truncate or retry with a supported "
                "SQL Server catalog."
            )
        lost = [label for label, present in zip(labels, row[1:], strict=True) if bool(present)]
        if lost:
            joined = ", ".join(lost)
            raise ValueError(
                f"SQL Server replace_strategy: swap would lose {joined} on "
                f"{display_name!r}; use replace_strategy: truncate. drt does not recreate "
                "these table features."
            )

    @staticmethod
    def _replace_swap_dependency_query() -> str:
        """Return objects that would keep referring to the renamed old table."""
        return (
            "SELECT DISTINCT rs.name, ro.name, ro.type_desc "
            "FROM sys.sql_expression_dependencies AS d "
            "JOIN sys.objects AS ro ON ro.object_id = d.referencing_id "
            "JOIN sys.schemas AS rs ON rs.schema_id = ro.schema_id "
            "WHERE (d.referenced_id = (SELECT t.object_id FROM sys.tables AS t "
            "JOIN sys.schemas AS ts ON ts.schema_id = t.schema_id "
            "WHERE ts.name = %s AND t.name = %s) "
            "OR (d.referenced_id IS NULL AND d.referenced_entity_name = %s "
            "AND (d.referenced_schema_name = %s OR d.referenced_schema_name IS NULL))) "
            "UNION "
            "SELECT s.name, sy.name, N'SYNONYM' "
            "FROM sys.synonyms AS sy "
            "JOIN sys.schemas AS s ON s.schema_id = sy.schema_id "
            "WHERE PARSENAME(sy.base_object_name, 1) = %s "
            "AND (PARSENAME(sy.base_object_name, 2) = %s "
            "OR PARSENAME(sy.base_object_name, 2) IS NULL)"
        )

    def _validate_replace_swap_dependencies(
        self, cur: Any, config: SQLServerDestinationConfig
    ) -> None:
        """Keep name-bound objects attached to the live table through a swap."""
        schema, table = _split_table(config.table, config.schema_)
        self._validate_replace_swap_dependencies_by_name(
            cur, schema, table, self._table_name(config)
        )

    def _validate_replace_swap_dependencies_by_name(
        self, cur: Any, schema: str, table: str, display_name: str
    ) -> None:
        try:
            cur.execute(
                self._replace_swap_dependency_query(),
                (schema, table, table, schema, table, schema),
            )
            rows = cur.fetchall()
        except Exception as exc:
            raise ValueError(
                f"SQL Server replace_strategy: swap cannot verify objects referencing "
                f"{display_name!r}; use replace_strategy: truncate or fix "
                "catalog permissions before retrying."
            ) from exc
        if rows:
            objects = ", ".join(f"{row[0]}.{row[1]} ({row[2]})" for row in rows if len(row) >= 3)
            raise ValueError(
                f"SQL Server replace_strategy: swap refuses {display_name!r} "
                f"because it is referenced by {objects or 'another database object'}; "
                "use replace_strategy: truncate to preserve the table object, or remove "
                "the dependency before swapping."
            )

    def _load_replace_swap(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: SQLServerDestinationConfig,
    ) -> SyncResult:
        del columns, table
        target = self._table_name(config)
        shadow = self._shadow_name(target)
        shadow_created_before_call = self._swap_shadow_created
        self._validate_writable_columns(cur, records, config)
        if not self._swap_shadow_created:
            self._acquire_swap_lock(config)
            try:
                self._validate_replace_swap_metadata(cur, config)
                self._validate_replace_swap_dependencies(cur, config)
                schema_fingerprint = self._read_replace_swap_schema_fingerprint(cur, config)
                self._refuse_leftover_swap_tables(cur, config)
                cur.execute(
                    f"SELECT TOP (0) * INTO {bracket_quote_ident(shadow)} "
                    f"FROM {bracket_quote_ident(target)}"
                )
            except Exception:
                self._reset_swap_state()
                raise
            self._swap_schema_fingerprint = schema_fingerprint
            self._swap_shadow_created = True
            self._swap_table = target
            self._swap_shadow_name = shadow

        result = SyncResult()
        schema = self._resolve_schema(config)
        if sync_options.on_error == "skip":

            def restore_after_rollback() -> None:
                if not shadow_created_before_call:
                    cur.execute(f"DROP TABLE IF EXISTS {bracket_quote_ident(shadow)}")
                    cur.execute(
                        f"SELECT TOP (0) * INTO {bracket_quote_ident(shadow)} "
                        f"FROM {bracket_quote_ident(target)}"
                    )
                    # Each replayed row is a transaction: a failing first row
                    # would otherwise roll the new shadow back with it.
                    self._commit_or_raise_delivery_unknown(conn)

            self._write_replace_batch_skip(
                conn,
                cur,
                records,
                result,
                config,
                schema,
                shadow,
                restore_after_rollback,
            )
            return result

        offset = 0
        for run_columns, run_records in self._contiguous_signature_runs(records):
            completed = self._write_rows(
                conn,
                cur,
                run_records,
                run_columns,
                self._build_insert_sql(shadow, run_columns),
                run_columns,
                result,
                offset,
                schema=schema,
                config=config,
                batch_records=records,
            )
            if not completed:
                cleanup_cur = conn.cursor()
                try:
                    cleanup_cur.execute(f"DROP TABLE IF EXISTS {bracket_quote_ident(shadow)}")
                    self._commit_or_raise_delivery_unknown(conn)
                finally:
                    cleanup_cur.close()
                self._reset_swap_state()
                return result
            offset += len(run_records)
        self._commit_or_raise_delivery_unknown(conn)
        return result

    def _shadow_name(self, table: str) -> str:
        schema, relation = _split_table(table, "dbo") if "." in table else (None, table)
        if self._swap_shadow_name is not None and self._swap_table == table:
            return self._swap_shadow_name
        suffix = self._swap_suffix or uuid.uuid4().hex[:8]
        shadow_relation = f"{relation}__drt_swap_{suffix}"
        if len(shadow_relation) > 128:
            raise ValueError("SQL Server replace-swap shadow table name exceeds 128 characters.")
        self._swap_suffix = suffix
        return f"{schema}.{shadow_relation}" if schema else shadow_relation

    @staticmethod
    def _replace_swap_schema_fingerprint_query() -> str:
        """Return stable target metadata captured for the lifetime of a shadow."""
        return (
            "SELECT t.object_id, t.lock_escalation, t.lock_on_bulk_load, t.uses_ansi_nulls, "
            "c.column_id, c.name, ty.name, c.max_length, c.precision, c.scale, "
            "c.is_nullable, c.collation_name "
            "FROM sys.tables AS t "
            "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            "JOIN sys.columns AS c ON c.object_id = t.object_id "
            "JOIN sys.types AS ty ON ty.user_type_id = c.user_type_id "
            "WHERE s.name = %s AND t.name = %s "
            "ORDER BY c.column_id"
        )

    def _read_replace_swap_schema_fingerprint_by_name(
        self, cur: Any, schema: str, table: str, display_name: str
    ) -> tuple[tuple[Any, ...], ...]:
        try:
            cur.execute(self._replace_swap_schema_fingerprint_query(), (schema, table))
            rows = cur.fetchall()
        except Exception as exc:
            raise ValueError(
                f"SQL Server replace_strategy: swap cannot verify the schema of "
                f"{display_name!r}; refusing the swap."
            ) from exc
        if not rows:
            raise ValueError(
                f"SQL Server replace_strategy: swap cannot verify the schema of "
                f"{display_name!r}; the target is missing or has no visible columns."
            )
        if any(len(row) != 12 for row in rows):
            raise ValueError(
                f"SQL Server replace_strategy: swap schema metadata for "
                f"{display_name!r} was incomplete; refusing the swap."
            )
        return tuple(tuple(row) for row in rows)

    def _read_replace_swap_schema_fingerprint(
        self, cur: Any, config: SQLServerDestinationConfig
    ) -> tuple[tuple[Any, ...], ...]:
        schema, table = _split_table(config.table, config.schema_)
        return self._read_replace_swap_schema_fingerprint_by_name(
            cur, schema, table, self._table_name(config)
        )

    def _validate_replace_swap_schema_fingerprint_by_name(
        self, cur: Any, schema: str, table: str, display_name: str
    ) -> None:
        if self._swap_schema_fingerprint is None:
            raise ValueError(
                f"SQL Server replace_strategy: swap has no recorded schema fingerprint for "
                f"{display_name!r}; refusing cutover."
            )
        current = self._read_replace_swap_schema_fingerprint_by_name(
            cur, schema, table, display_name
        )
        if current != self._swap_schema_fingerprint:
            raise ValueError(
                f"SQL Server replace_strategy: swap refuses cutover because the schema or "
                f"table options of {display_name!r} changed after staging."
            )

    @staticmethod
    def _replace_truncate_preflight_query() -> str:
        """Return the metadata needed before SQL Server TRUNCATE TABLE."""
        return (
            "SELECT t.object_id, "
            "CASE WHEN EXISTS ("
            "SELECT 1 FROM sys.foreign_keys AS fk "
            "WHERE fk.referenced_object_id = t.object_id"
            ") THEN 1 ELSE 0 END, "
            "CASE WHEN EXISTS (SELECT 1 FROM sys.security_predicates AS sp "
            "WHERE sp.target_object_id = t.object_id) THEN 1 ELSE 0 END, "
            "CASE WHEN t.temporal_type <> 0 THEN 1 ELSE 0 END, "
            "HAS_PERMS_BY_NAME(QUOTENAME(s.name) + N'.' + QUOTENAME(t.name), 'OBJECT', 'ALTER') "
            "FROM sys.tables AS t JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            "WHERE s.name = %s AND t.name = %s"
        )

    def _validate_replace_truncate(self, cur: Any, config: SQLServerDestinationConfig) -> None:
        """Refuse a destructive replace unless TRUNCATE is safe and authorized."""
        schema, table = _split_table(config.table, config.schema_)
        try:
            cur.execute(self._replace_truncate_preflight_query(), (schema, table))
            row = cur.fetchone()
        except Exception as exc:
            raise ValueError(
                f"SQL Server cannot verify whether TRUNCATE TABLE is safe and permitted "
                f"for {self._table_name(config)!r}; refusing before deleting anything."
            ) from exc

        if not row or row[0] is None:
            raise ValueError(
                f"SQL Server TRUNCATE TABLE refused: target table {self._table_name(config)!r} "
                "does not exist; refusing before deleting anything."
            )
        if len(row) < 5:
            raise ValueError(
                f"SQL Server cannot verify TRUNCATE TABLE safety metadata for "
                f"{self._table_name(config)!r}; refusing before deleting anything."
            )
        reasons = (
            (row[1], "the table is referenced by a foreign key"),
            (row[2], "the table has a security policy"),
            (row[3], "the table is system-versioned/temporal"),
        )
        for present, reason in reasons:
            if bool(present):
                raise ValueError(
                    f"SQL Server TRUNCATE TABLE refused for {self._table_name(config)!r}: "
                    f"{reason}; refusing before deleting anything."
                )
        permission = row[4]
        if permission != 1:
            reason = (
                "missing ALTER permission required by TRUNCATE TABLE"
                if permission == 0
                else "could not verify ALTER permission required by TRUNCATE TABLE"
            )
            raise ValueError(
                f"SQL Server TRUNCATE TABLE refused for {self._table_name(config)!r}: "
                f"{reason}; refusing before deleting anything."
            )

    def _build_mirror_delete(
        self,
        table: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        scope_cols: list[str] | None = None,
        scopes: list[tuple[Any, ...]] | None = None,
        negate: bool = True,
    ) -> tuple[str, tuple[Any, ...]]:
        if not keys:
            raise ValueError("SQL Server mirror delete requires at least one source key.")
        scope_parameter_count = len(scopes or []) * len(scope_cols or [])
        if len(keys) * len(upsert_cols) + scope_parameter_count > _PARAMETER_BUDGET:
            raise ValueError(
                "SQL Server mirror delete exceeds the conservative 2000-parameter budget; "
                "use a smaller source batch or a future staging implementation."
            )
        table_q = bracket_quote_ident(table)
        key_alias = ", ".join(bracket_quote_ident_part(column) for column in upsert_cols)
        key_rows = ", ".join("(" + ", ".join(["%s"] * len(upsert_cols)) + ")" for _ in keys)
        comparison = " AND ".join(
            f"source.{bracket_quote_ident_part(column)} = target.{bracket_quote_ident_part(column)}"
            for column in upsert_cols
        )
        clauses: list[str] = []
        params: list[Any] = []
        if scope_cols and scopes:
            scope_rows = ", ".join("(" + ", ".join(["%s"] * len(scope_cols)) + ")" for _ in scopes)
            scope_alias = ", ".join(bracket_quote_ident_part(column) for column in scope_cols)
            scope_match = " AND ".join(
                f"scope.{bracket_quote_ident_part(column)} = "
                f"target.{bracket_quote_ident_part(column)}"
                for column in scope_cols
            )
            clauses.append(
                f"EXISTS (SELECT 1 FROM (VALUES {scope_rows}) AS scope ({scope_alias}) "
                f"WHERE {scope_match})"
            )
            params.extend(value for scope in scopes for value in scope)
        key_exists = (
            f"EXISTS (SELECT 1 FROM (VALUES {key_rows}) AS source ({key_alias}) WHERE {comparison})"
        )
        clauses.append(key_exists if not negate else f"NOT {key_exists}")
        params.extend(value for key in keys for value in key)
        return (
            f"DELETE target FROM {table_q} AS target WHERE " + " AND ".join(clauses),
            tuple(params),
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
    ) -> tuple[str, tuple[Any, ...]]:
        del baseline
        statement, params = self._build_mirror_delete(
            table, upsert_cols, keys, scope_cols, scopes, negate
        )
        return statement.replace("DELETE target FROM", "SELECT COUNT(*) FROM", 1), params

    def _build_table_count(self, table: str) -> str:
        return f"SELECT COUNT(*) FROM {bracket_quote_ident(table)}"

    def _supports_runtime_delete_guards(self) -> bool:
        return True

    @staticmethod
    def _managed_database_collation_query() -> str:
        return "SELECT CASE WHEN N'a' = N'A' COLLATE DATABASE_DEFAULT THEN 1 ELSE 0 END"

    def _managed_validate_database_collation(self, cur: Any) -> None:
        """Managed identifier matching is supported only on CI databases."""
        if self._managed_database_case_insensitive is None:
            try:
                cur.execute(self._managed_database_collation_query())
                row = cur.fetchone()
                value = row[0] if row else None
            except Exception as exc:
                raise ValueError(
                    "SQL Server cannot determine the target database collation for managed "
                    "tables; refusing schema reconciliation."
                ) from exc
            if value not in (0, 1):
                raise ValueError(
                    "SQL Server could not determine whether the target database collation is "
                    "case-insensitive; refusing schema reconciliation."
                )
            self._managed_database_case_insensitive = bool(value)
        if not self._managed_database_case_insensitive:
            raise ValueError(
                "SQL Server managed tables require a case-insensitive database collation; "
                "the target database is case-sensitive. Pre-create/use a case-insensitive "
                "database before enabling manage_table or on_schema_change."
            )

    @staticmethod
    def _managed_describe_query(*, include_generated_always_type: bool = True) -> str:
        generated_always_type = ", c.generated_always_type" if include_generated_always_type else ""
        generated_always_predicate = (
            " OR c.generated_always_type <> 0" if include_generated_always_type else ""
        )
        return (
            "SELECT c.name, ty.name, c.is_nullable, "
            "CASE WHEN dc.object_id IS NOT NULL OR c.is_identity = 1 "
            f"OR c.is_computed = 1{generated_always_predicate} "
            "OR ty.name IN ('timestamp', 'rowversion') THEN 1 ELSE 0 END, "
            f"c.is_identity, c.is_computed{generated_always_type} "
            "FROM sys.columns AS c "
            "JOIN sys.tables AS t ON t.object_id = c.object_id "
            "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            "JOIN sys.types AS ty ON ty.user_type_id = c.user_type_id "
            "LEFT JOIN sys.default_constraints AS dc "
            "ON dc.parent_object_id = c.object_id AND dc.parent_column_id = c.column_id "
            "WHERE s.name = %s AND t.name = %s ORDER BY c.column_id"
        )

    def _managed_describe_table(
        self, cur: Any, config: SQLServerDestinationConfig
    ) -> list[DestinationTableColumn]:
        self._managed_validate_database_collation(cur)
        schema, table = _split_table(config.table, config.schema_)
        include_generated_always_type = self._generated_always_type_supported(
            cur, context="managed column metadata"
        )
        cur.execute(
            self._managed_describe_query(
                include_generated_always_type=include_generated_always_type
            ),
            (schema, table),
        )
        result: list[DestinationTableColumn] = []
        generated_columns: set[str] = set()
        generated_column_reasons: dict[str, str] = {}
        for row in cur.fetchall():
            data_type = str(row[1]).lower()
            reason: str | None = None
            if len(row) > 4 and bool(row[4]):
                reason = "identity"
            elif len(row) > 5 and bool(row[5]):
                reason = "computed"
            elif include_generated_always_type and len(row) > 6 and bool(row[6]):
                reason = "generated always"
            elif data_type in {"timestamp", "rowversion"}:
                reason = "rowversion/timestamp"
            generated = reason is not None
            if reason is not None:
                normalized = str(row[0]).casefold()
                generated_columns.add(normalized)
                generated_column_reasons[normalized] = reason
            result.append(
                DestinationTableColumn(
                    name=str(row[0]),
                    data_type=str(row[1]),
                    nullable=(
                        bool(row[2])
                        if isinstance(row[2], (bool, int))
                        else str(row[2]).upper() == "YES"
                    ),
                    has_default=bool(row[3]) or generated,
                )
            )
        self._managed_generated_columns = generated_columns
        self._managed_generated_column_reasons = generated_column_reasons
        return result

    def _filter_managed_columns(self, records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        supplied = {key.casefold(): key for record in records for key in record}
        blocked = [
            (supplied[column], self._managed_generated_column_reasons.get(column, "non-writable"))
            for column in self._managed_generated_columns
            if column in supplied
        ]
        if blocked:
            details = ", ".join(f"{column!r} ({reason})" for column, reason in blocked)
            raise ValueError(
                f"SQL Server managed destination table has non-writable column(s) in the "
                f"model output: {details}. Omit these columns from the record; drt does not "
                "enable identity writes or write computed/generated columns."
            )
        records = super()._filter_managed_columns(records)
        if not self._managed_generated_columns:
            return records
        return [
            {
                key: value
                for key, value in record.items()
                if key.casefold() not in self._managed_generated_columns
            }
            for record in records
        ]

    def _managed_check_shared_types_on_ignore(self) -> bool:
        """Reject coercion of shared source columns under ``ignore``."""
        return True

    def _managed_validate_upsert_constraint(
        self,
        cur: Any,
        config: SQLServerDestinationConfig,
        upsert_keys: list[str],
        *,
        effective_mode: str | None = None,
    ) -> None:
        if effective_mode != "merge" or not upsert_keys:
            return
        schema, table = _split_table(config.table, config.schema_)
        cur.execute(self._merge_constraint_query(), (schema, table))
        indexes: dict[str, list[str]] = {}
        for row in cur.fetchall():
            indexes.setdefault(str(row[0]), []).append(str(row[1]))
        wanted = {key.casefold() for key in upsert_keys}
        if not any(
            len(values) == len(wanted) and {column.casefold() for column in values} == wanted
            for values in indexes.values()
        ):
            raise ValueError(
                f"Destination table {self._table_name(config)!r} must have a PRIMARY KEY or "
                f"UNIQUE index exactly covering destination.upsert_key {upsert_keys}; drt "
                "never adds or changes constraints on an existing table."
            )

    @staticmethod
    def _managed_normalize_identifier(identifier: str) -> str:
        return identifier.casefold()

    @staticmethod
    def _managed_types_compatible(source_type: str, destination_type: str) -> bool:
        source_family = _sql_type_family(source_type)
        normalized_destination = destination_type.strip().lower().replace("_", " ")
        destination_base = normalized_destination.split("(", 1)[0].split()[0]
        # SQL Server has standard conversion targets whose catalog names are
        # more specific than drt's portable families. Keep those conversions
        # authoritative to the write itself instead of rejecting them during
        # reconciliation.
        if destination_base in {"money", "smallmoney"}:
            destination_family = "number"
        elif destination_base in {
            "datetime",
            "datetime2",
            "smalldatetime",
            "datetimeoffset",
        }:
            destination_family = "timestamp"
        elif destination_base == "time":
            # A timestamp written here would silently lose its date.
            return source_family == "time"
        elif destination_base == "uniqueidentifier":
            return source_family == "text"
        else:
            destination_family = _sql_type_family(destination_type)
        if source_family in {"json", "array"} and destination_family == "text":
            return True
        return (
            source_family == destination_family
            or (source_family == "integer" and destination_family == "number")
            or (source_family == "date" and destination_family == "timestamp")
            or (source_family == "array" and destination_family == "json")
        )

    @staticmethod
    def _managed_sqlserver_key_width(source_type: str | None) -> int:
        """Return the declared clustered-key width for a generated column."""
        family = _sql_type_family(source_type or "")
        return {
            "integer": 8,  # BIGINT
            "number": 17,  # DECIMAL(38, 18)
            "boolean": 1,  # BIT
            "timestamp": 8,  # DATETIME2(7)
            "date": 3,  # DATE
            # NVARCHAR(450) is the bounded text/key fallback.  MAX types are
            # not valid clustered-key columns, so make them fail the same
            # actionable width check rather than relying on CREATE's warning.
            "text": 900,
            "json": 900,
            "array": 900,
            "binary": 901,
        }.get(family, 900)

    def _managed_validate_generated_key_width(
        self,
        config: SQLServerDestinationConfig,
        columns: list[str],
        source_types: dict[str, str],
        upsert_keys: list[str],
    ) -> None:
        if not upsert_keys:
            return
        names_by_case = {column.casefold(): column for column in columns}
        widths = [
            self._managed_sqlserver_key_width(
                self._managed_source_type(names_by_case.get(key.casefold(), key), source_types)
            )
            for key in upsert_keys
        ]
        total_width = sum(widths)
        if total_width > 900:
            raise ValueError(
                f"Generated SQL Server PRIMARY KEY for {self._table_name(config)!r} has a "
                f"declared width of {total_width} bytes, exceeding SQL Server's 900-byte "
                "clustered-key limit. Pre-create the table with a suitable key definition; "
                "drt does not create a nonclustered alternative."
            )

    @staticmethod
    def _managed_sqlserver_type(source_type: str | None, *, key: bool = False) -> str:
        family = _sql_type_family(source_type or "")
        if key and family in {"", "text", "json", "array"}:
            return "NVARCHAR(450)"
        return {
            "integer": "BIGINT",
            "number": "DECIMAL(38, 18)",
            "boolean": "BIT",
            "timestamp": "DATETIME2(7)",
            "date": "DATE",
            "json": "NVARCHAR(MAX)",
            "binary": "VARBINARY(MAX)",
            "array": "NVARCHAR(MAX)",
            "text": "NVARCHAR(MAX)",
        }.get(family, "NVARCHAR(450)" if key else "NVARCHAR(MAX)")

    def _managed_build_create_table(
        self,
        config: SQLServerDestinationConfig,
        columns: list[str],
        source_types: dict[str, str],
        upsert_keys: list[str],
    ) -> str:
        self._managed_validate_generated_key_width(config, columns, source_types, upsert_keys)
        key_names = {key.casefold() for key in upsert_keys}
        definitions: list[str] = []
        for column in columns:
            data_type = self._managed_sqlserver_type(
                self._managed_source_type(column, source_types), key=column.casefold() in key_names
            )
            nullability = " NOT NULL" if column.casefold() in key_names else " NULL"
            definitions.append(f"{bracket_quote_ident_part(column)} {data_type}{nullability}")
        if upsert_keys:
            names_by_case = {column.casefold(): column for column in columns}
            keys = ", ".join(
                bracket_quote_ident_part(names_by_case.get(key.casefold(), key))
                for key in upsert_keys
            )
            definitions.append(f"PRIMARY KEY ({keys})")
        qualified_literal = self._table_name(config).replace("'", "''")
        return (
            f"IF OBJECT_ID(N'{qualified_literal}', N'U') IS NULL BEGIN "
            f"CREATE TABLE {self._table_ident(config)} ({', '.join(definitions)}) END"
        )

    def _managed_build_add_column(
        self, config: SQLServerDestinationConfig, column: str, source_type: str | None
    ) -> str:
        return (
            f"ALTER TABLE {self._table_ident(config)} ADD "
            f"{bracket_quote_ident_part(column)} {self._managed_sqlserver_type(source_type)} NULL"
        )

    @staticmethod
    def _managed_is_duplicate_column_error(exc: Exception) -> bool:
        return SQLServerDestination._error_number(exc) == 2705

    @staticmethod
    def _managed_is_permission_error(exc: Exception) -> bool:
        return isinstance(exc, PermissionError) or SQLServerDestination._error_number(exc) in {
            229,
            262,
            15151,
            15247,
            2760,
        }

    def _managed_ddl_transactional(self) -> bool:
        # pymssql already holds an open transaction when autocommit is off. An
        # explicit BEGIN would nest it, and one commit() would then leave the DDL
        # uncommitted.
        return True

    def _build_swap_delete_count(self, table: str, shadow: str, upsert_cols: list[str]) -> Any:
        del shadow, upsert_cols
        # Replace mode deliberately does not require a unique or non-NULL key.
        # An anti-join can therefore count one shadow row as a match for several
        # live rows and undercount the rows that the table replacement removes.
        # Count every live row instead: it is an upper bound for the destructive
        # operation and makes the change guard fail closed.
        return f"SELECT COUNT(*) FROM {bracket_quote_ident(table)}"

    @staticmethod
    def _sql_nliteral(value: str) -> str:
        return "N'" + value.replace("'", "''") + "'"

    def _old_name(self, table: str, shadow: str | None = None) -> str:
        schema, relation = _split_table(table, "dbo") if "." in table else (None, table)
        suffix = self._swap_suffix
        if shadow is not None and "__drt_swap_" in shadow.rsplit(".", 1)[-1]:
            suffix = shadow.rsplit("__drt_swap_", 1)[1]
        suffix = suffix or uuid.uuid4().hex[:8]
        self._swap_suffix = suffix
        old_relation = f"{relation}__drt_old_{suffix}"
        if len(old_relation) > 128:
            raise ValueError("SQL Server replace-swap old table name exceeds 128 characters.")
        return f"{schema}.{old_relation}" if schema else old_relation

    def _complete_swap(self, conn: Any, cur: Any, table: str, shadow: str) -> None:
        """Atomically rename the live and shadow tables with ``sp_rename``.

        ``@newname`` is the unqualified relation name by SQL Server contract;
        the source object is still bracket-quoted inside the string literal so
        schema qualification and hostile identifier characters are preserved.
        """
        self._swap_cutover_attempted = True
        old_schema, old_relation = _split_table(table, "dbo")
        old = self._old_name(table, shadow)
        try:
            # This is an actual schema-modification lock, acquired before any
            # cutover catalog read.  It prevents a concurrent CREATE VIEW (or
            # other DDL taking a schema-stability lock on the target) from
            # changing the dependency picture between the check and rename.
            if not self._swap_cutover_locked:
                self._lock_swap_tables(cur, table, shadow)
            if self._swap_schema_fingerprint is not None:
                self._validate_replace_swap_schema_fingerprint_by_name(
                    cur, old_schema, old_relation, table
                )
            self._validate_replace_swap_metadata_by_name(cur, old_schema, old_relation, table)
            self._validate_replace_swap_dependencies_by_name(cur, old_schema, old_relation, table)

            old_schema, old_relation = _split_table(old, "dbo")
            cur.execute(
                "SELECT t.object_id FROM sys.tables AS t "
                "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
                "WHERE s.name = %s AND t.name = %s",
                (old_schema, old_relation),
            )
            row = cur.fetchone()
            if row and row[0] is not None:
                raise ValueError(
                    "SQL Server replace-swap cannot proceed because old table "
                    f"{old!r} already exists."
                )

            table_q = bracket_quote_ident(table)
            shadow_q = bracket_quote_ident(shadow)
            old_relation = old.rsplit(".", 1)[-1]
            table_relation = table.rsplit(".", 1)[-1]
            cur.execute(
                f"EXEC sys.sp_rename @objname = {self._sql_nliteral(table_q)}, "
                f"@newname = {self._sql_nliteral(old_relation)}, @objtype = N'OBJECT'"
            )
            cur.execute(
                f"EXEC sys.sp_rename @objname = {self._sql_nliteral(shadow_q)}, "
                f"@newname = {self._sql_nliteral(table_relation)}, @objtype = N'OBJECT'"
            )
            # Keep the old-table drop in the same transaction as both renames.
            # A failed drop therefore rolls the cutover back to the original
            # table and leaves no transient name that can block a later run.
            cur.execute(self._build_drop_table(old))
            # pymssql already has an open transaction with autocommit off.
            # Do not issue BEGIN TRANSACTION here: a nested BEGIN would leave
            # one transaction level open after this commit.
            try:
                conn.commit()
            except Exception as exc:
                self._raise_delivery_unknown(
                    conn,
                    exc,
                    rollback=False,
                    message=(
                        "SQL Server replace-swap cutover commit delivery is unknown; "
                        f"the target {table!r}, shadow {shadow!r}, and old table {old!r} "
                        "may have changed. Do not drop anything; inspect these exact "
                        "table names before retrying."
                    ),
                )
        except DeliveryUnknownError:
            raise
        except Exception as exc:
            try:
                conn.rollback()
            except Exception as rollback_error:
                raise DeliveryUnknownError(
                    "SQL Server replace-swap rollback delivery is unknown; do not drop "
                    f"anything. Inspect target {table!r}, shadow {shadow!r}, and old "
                    f"table {old!r}.",
                    cause=rollback_error,
                    attempt=1,
                ) from exc
            try:
                self._drop_swap_shadow_after_confirmed_rollback(conn, table, shadow, old)
            except DeliveryUnknownError:
                raise
            except Exception as cleanup_error:
                raise RuntimeError(
                    "SQL Server replace-swap cutover rolled back, but cleanup of this "
                    f"run's shadow {shadow!r} failed; target {table!r} and old table "
                    f"{old!r} were not dropped."
                ) from cleanup_error
            raise

    def _lock_swap_tables(self, cur: Any, table: str, shadow: str) -> None:
        if self._swap_cutover_locked:
            return
        schema, relation = _split_table(table, "dbo")
        cur.execute(
            "SELECT t.lock_escalation FROM sys.tables AS t "
            "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            "WHERE s.name = %s AND t.name = %s",
            (schema, relation),
        )
        row = cur.fetchone()
        escalation = row[0] if row else None
        escalation_name = (
            {0: "TABLE", 1: "DISABLE", 2: "AUTO"}.get(escalation)
            if isinstance(escalation, int) and not isinstance(escalation, bool)
            else None
        )
        if escalation_name is None:
            raise ValueError(
                f"SQL Server replace_strategy: swap cannot verify lock escalation for "
                f"{table!r}; use replace_strategy: truncate."
            )
        cur.execute(
            f"ALTER TABLE {bracket_quote_ident(table)} SET (LOCK_ESCALATION = {escalation_name})"
        )
        cur.execute(
            f"ALTER TABLE {bracket_quote_ident(shadow)} SET (LOCK_ESCALATION = {escalation_name})"
        )
        self._swap_cutover_locked = True

    def _drop_swap_shadow_after_confirmed_rollback(
        self, conn: Any, table: str, shadow: str, old: str
    ) -> None:
        """Drop only this run's shadow after the cutover rollback succeeded.

        The rollback ended the cutover transaction.  The drop and its commit are
        deliberately a second transaction, so a failed cutover never relies on
        cleanup DDL inside the transaction being rolled back.
        """
        if not self._swap_shadow_created or self._swap_shadow_name != shadow:
            return
        cleanup_cur = conn.cursor()
        try:
            cleanup_cur.execute(self._build_drop_table(shadow))
            try:
                conn.commit()
            except Exception as exc:
                self._raise_delivery_unknown(
                    conn,
                    exc,
                    rollback=False,
                    message=(
                        "SQL Server replace-swap shadow cleanup commit delivery is "
                        f"unknown for target {table!r}, shadow {shadow!r}, and old "
                        f"table {old!r}; inspect all three names before retrying."
                    ),
                )
        finally:
            cleanup_cur.close()

    def _cleanup_swap_shadow_after_guard(self, conn: Any, cur: Any, shadow: str) -> None:
        """Rollback guard reads before dropping this run's shadow separately."""
        del cur
        if not self._swap_shadow_created or self._swap_shadow_name != shadow:
            return
        conn.rollback()
        cleanup_cur = conn.cursor()
        try:
            cleanup_cur.execute(self._build_drop_table(shadow))
            conn.commit()
        finally:
            cleanup_cur.close()

    def _build_drop_table(self, table: str) -> str:
        return f"DROP TABLE IF EXISTS {bracket_quote_ident(table)}"
