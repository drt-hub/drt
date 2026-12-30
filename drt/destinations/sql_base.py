"""Shared base for SQL destinations.

Holds the *dialect-agnostic* orchestration shared by the concrete SQL
destinations: per-sync mutable state, the Layer-3 schema-cache resolution
(#317), ``sync.mode: mirror`` bookkeeping (#340 / #687), and the
``finalize_sync`` dispatch/connection template (#1030).

Dialect-specific SQL construction — identifier quoting, INSERT / UPSERT / MERGE
builders, ``_connect`` — stays on the subclasses, because Postgres composes
``psycopg2.sql`` objects while MySQL builds backtick-quoted strings. Unifying
that layer is tracked separately; this base only lifts the parts that are
byte-identical and carry no dialect.

``config`` is typed ``Any`` in the helpers below on purpose: the fields they
read (``table`` / ``upsert_key`` / ``json_columns``) live on the concrete
subclass configs, not on ``BaseSqlDestinationConfig``, and each caller has
already narrowed the type via ``assert isinstance(config, ...)`` at ``load``
entry.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from typing import Any, NoReturn

from drt._redaction import redact_error_text
from drt.config.models import DestinationConfig, SyncOptions
from drt.destinations.base import SyncResult, TablePreparation
from drt.destinations.row_errors import RowError
from drt.destinations.sql_utils import tagged_cursor as _tagged_cursor
from drt.engine.guards import GuardTripped

# #1136: per-row SAVEPOINT name, shared by Postgres and MySQL (identical
# SQL on both dialects) — see BaseSqlDestination._recover_row_savepoint.
# A fixed name reused per row, released on success / rolled back to on
# failure; verified against a real Postgres that reuse after RELEASE
# doesn't grow the savepoint stack across a large batch.
_ROW_SAVEPOINT = "drt_row_sp"


@dataclass(frozen=True)
class DestinationTableColumn:
    """One target-column definition needed by ADR 0016 reconciliation."""

    name: str
    data_type: str
    nullable: bool
    has_default: bool


def _sql_type_family(type_name: str) -> str:
    """Small, conservative compatibility vocabulary for cursor metadata."""
    normalized = type_name.strip().lower().replace("_", " ")
    if not normalized:
        return ""
    if "array" in normalized or normalized.endswith("[]"):
        return "array"
    if any(token in normalized for token in ("char", "text", "string", "uuid")):
        return "text"
    base_type = normalized.split("(", 1)[0].split()[0]
    if base_type in {
        "smallint",
        "int2",
        "integer",
        "int",
        "int4",
        "bigint",
        "int8",
        "tinyint",
        "mediumint",
        "smallserial",
        "serial",
        "bigserial",
    }:
        return "integer"
    if normalized.startswith(("numeric", "decimal", "real", "double", "float")):
        return "number"
    if "bool" in normalized or normalized == "bit":
        return "boolean"
    if "timestamp" in normalized or "datetime" in normalized:
        return "timestamp"
    if normalized == "date":
        return "date"
    if "json" in normalized or "variant" in normalized or "object" in normalized:
        return "json"
    if any(token in normalized for token in ("binary", "bytea", "blob")):
        return "binary"
    return normalized


def _attach_exception_detail(error: BaseException, detail: str) -> None:
    """Attach best-effort cleanup context without depending on Python 3.11 notes."""
    notes = list(getattr(error, "_drt_notes", []))
    notes.append(detail)
    error._drt_notes = notes  # type: ignore[attr-defined]


def _rollback_after_guard(conn: Any, guard_error: BaseException) -> NoReturn:
    """Roll back a refused (or unjudgeable) DELETE; an explicitly uncertain outcome on failure."""
    from drt.engine.guards import GuardOutcomeUncertain

    try:
        conn.rollback()
    except BaseException as rollback_error:  # noqa: BLE001 — an interrupt here is uncertain too
        raise GuardOutcomeUncertain(guard_error, rollback_error) from rollback_error
    raise guard_error


def _union_columns(records: list[dict[str, Any]]) -> list[str]:
    """Column list covering every key across ``records``, in first-seen order.

    Used only for ``_validate_mirror_scope``'s read-only availability check
    (#1091) — a scope column that first appears in a later record is still
    available to ``_accumulate_mirror_state``'s own per-record
    ``record.get()`` read, so checking membership across the whole batch
    here is correct and has no write-side implications.

    **Not** used for building a write statement's column list: an earlier
    version of this fix used it there too, on the theory that a record
    missing a column just contributes ``None`` via ``record.get(c)`` and
    that's "safe" wherever there's no pre-existing row to clobber. Codex
    review on #1135 (#1091) found that reasoning incomplete — an explicit
    ``NULL`` bind for an omitted column also overrides that column's
    ``DEFAULT`` on a plain ``INSERT``, not just on an ``UPDATE``/``MERGE``
    match. See ``BaseSqlDestination._contiguous_signature_runs()`` for the
    write-side fix.
    """
    columns: list[str] = []
    seen: set[str] = set()
    for record in records:
        for key in record:
            if key not in seen:
                seen.add(key)
                columns.append(key)
    return columns


class BaseSqlDestination:
    """Dialect-agnostic state + mirror/schema helpers for SQL destinations."""

    def __init__(self) -> None:
        self._replace_truncated: bool = False
        self._swap_shadow_created: bool = False
        self._swap_table: str | None = None
        # sync.mode: mirror (#340) — accumulates upsert_key tuples seen across
        # batches so finalize_sync can DELETE missing rows. ``None`` means
        # mirror mode hasn't engaged yet (no batch with records); finalize_sync
        # treats that as "skip DELETE" — safety against deleting everything
        # when the source produced no data.
        self._mirror_keys: list[tuple[Any, ...]] | None = None
        # mirror.scope (#687) — distinct scope-column value tuples observed
        # across batches; the destination-strategy DELETE is restricted to
        # rows whose scope values are in this set.
        self._mirror_scopes: set[tuple[Any, ...]] | None = None
        # Layer 3 (#317): INFORMATION_SCHEMA map, fetched once per table per
        # sync. ``None`` value = introspection ran but is unavailable; the key
        # being absent = not yet fetched.
        self._schema_cache: dict[str, dict[str, str] | None] = {}
        # Managed destination tables (#760): retain every source column seen
        # across batches. A genuinely new key triggers another reconciliation
        # before that batch is written; stable batches stay on the fast path.
        self._managed_table_checked = False
        self._managed_known_columns: dict[str, str] = {}
        self._managed_required_columns: dict[str, str] = {}
        self._managed_allowed_columns: set[str] | None = None
        self._managed_dry_run_created = False

    def prepare_table(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
        *,
        dry_run: bool,
    ) -> TablePreparation:
        """Reconcile a Postgres/MySQL table before each new batch shape (#760).

        The method is also the read-only engine capability used by ``--dry-run``
        and ``drt plan``. Other SQL destinations inherit this base but have no
        managed-table config fields yet, so they return unchanged records and
        never reach a dialect DDL hook.
        """
        configured_fields: set[str] = set(getattr(config, "model_fields_set", set()))
        managed_keys_present = bool({"manage_table", "on_schema_change"} & set(configured_fields))
        if not records or not hasattr(config, "manage_table") or not managed_keys_present:
            return TablePreparation(records)
        cfg: Any = config
        batch_columns = _union_columns(records)
        normalized_batch: dict[str, str] = {}
        collisions: dict[str, list[str]] = {}
        for column in batch_columns:
            normalized = self._managed_normalize_identifier(column)
            previous = normalized_batch.get(normalized)
            if previous is not None and previous != column:
                collisions.setdefault(normalized, [previous]).append(column)
            else:
                normalized_batch[normalized] = column
        if collisions:
            names = sorted({name for values in collisions.values() for name in values})
            raise ValueError(
                f"Source column names {names} collide under the destination's "
                "case-insensitive identifier rules. Rename them before loading."
            )

        # Keep the first-seen source/batch order.  A set here makes a dry-run's
        # follow-up ALTER list depend on PYTHONHASHSEED, which in turn makes an
        # otherwise unchanged plan fail exact apply.
        unseen = [name for name in normalized_batch if name not in self._managed_known_columns]
        if self._managed_table_checked:
            self._managed_validate_required_columns(
                records, self._managed_required_columns, cfg.table
            )
            if not unseen:
                return TablePreparation(self._filter_managed_columns(records))

        source_by_name = dict(self._managed_known_columns)
        source_by_name.update(normalized_batch)
        source_columns = list(source_by_name.values())
        active_upsert_keys = list(cfg.upsert_key or []) if sync_options.mode != "replace" else []
        effective_mode = "merge" if sync_options.mode == "mirror" else getattr(cfg, "mode", None)
        missing_keys = [
            column
            for column in active_upsert_keys
            if self._managed_normalize_identifier(column) not in source_by_name
        ]
        if missing_keys:
            raise ValueError(
                f"destination.upsert_key column(s) {missing_keys} are absent from the "
                "source batch; refusing schema reconciliation before any DDL or write."
            )

        conn = self._dialect_connect(config, getattr(sync_options, "_query_tags", None))
        cur = None
        ddl: list[str] = []
        warnings: list[str] = []
        ddl_transaction_started = False
        executed_ddl_start = len(sync_options._executed_ddl)
        try:
            cur = _tagged_cursor(conn.cursor(), sync_options)
            destination_columns = self._managed_describe_table(cur, cfg)
            if not destination_columns and self._managed_dry_run_created:
                # Earlier dry-run DDL is intentionally not visible through
                # information_schema. Simulate that approved CREATE and plan
                # the same policy for this later batch shape.
                new_columns = [normalized_batch[name] for name in unseen]
                sync_options._managed_new_columns.update(new_columns)
                if cfg.on_schema_change == "fail":
                    raise ValueError(
                        f"Source has new column(s) {sorted(new_columns)} not present in the "
                        f"planned destination table {cfg.table!r}. Set "
                        "destination.on_schema_change to ignore or append_new_columns, or "
                        "declare/migrate the complete schema before planning."
                    )
                if cfg.on_schema_change == "ignore":
                    self._managed_allowed_columns = set(self._managed_known_columns)
                    warnings.append(
                        f"Ignoring new source column(s) {sorted(new_columns)} for destination "
                        f"table {cfg.table!r}; only columns in the planned table will be loaded."
                    )
                else:
                    for column in new_columns:
                        ddl.append(
                            self._managed_build_add_column(
                                cfg,
                                column,
                                self._managed_source_type(
                                    column, sync_options._source_column_types
                                ),
                            )
                        )
                self._managed_known_columns.update(normalized_batch)
                self._managed_table_checked = True
                return TablePreparation(
                    self._filter_managed_columns(records), ddl=ddl, warnings=warnings
                )

            if not destination_columns:
                sync_options._managed_table_missing = True
                if not cfg.manage_table:
                    message = (
                        f"Destination table {cfg.table!r} does not exist. Create it first, "
                        "or set destination.manage_table: true to let drt create it."
                    )
                    if sync_options._planning:
                        sync_options._managed_table_unavailable_reason = message
                        self._managed_known_columns.update(normalized_batch)
                        self._managed_table_checked = True
                        return TablePreparation(records)
                    raise ValueError(message)
                statement = self._managed_build_create_table(
                    cfg,
                    source_columns,
                    sync_options._source_column_types,
                    active_upsert_keys,
                )
                ddl.append(statement)
                if dry_run:
                    self._managed_dry_run_created = True
                    self._managed_required_columns = {
                        self._managed_normalize_identifier(column): column
                        for column in active_upsert_keys
                    }
                    self._managed_validate_required_columns(
                        records, self._managed_required_columns, cfg.table
                    )
                    self._managed_known_columns.update(normalized_batch)
                    self._managed_table_checked = True
                    return TablePreparation(records, ddl=ddl)

                if (
                    not dry_run
                    and self._managed_ddl_transactional()
                    and not ddl_transaction_started
                ):
                    ddl_transaction_started = True
                if self._execute_managed_ddl(conn, cur, statement, "CREATE", cfg.table):
                    sync_options._executed_ddl.append(statement)
                # CREATE IF NOT EXISTS may have lost a race to a differently
                # shaped table. Never trust the attempted definition: inspect
                # the table that now exists and reconcile it below.
                destination_columns = self._managed_describe_table(cur, cfg)
                if not destination_columns:
                    raise RuntimeError(
                        f"Destination table {cfg.table!r} is still unavailable after CREATE."
                    )
                self._schema_cache.pop(cfg.table, None)

            by_name = {
                self._managed_normalize_identifier(column.name): column
                for column in destination_columns
            }
            self._managed_required_columns = {
                key: column.name
                for key, column in by_name.items()
                if not column.nullable and not column.has_default
            }
            missing_upsert_columns = [
                column
                for column in active_upsert_keys
                if self._managed_normalize_identifier(column) not in by_name
            ]
            if missing_upsert_columns:
                raise ValueError(
                    f"Destination table {cfg.table!r} is missing upsert_key column(s) "
                    f"{missing_upsert_columns}. Add the columns and the required primary/unique "
                    "constraint manually; drt never adds constraints to an existing table."
                )
            self._managed_validate_upsert_constraint(
                cur, cfg, active_upsert_keys, effective_mode=effective_mode
            )
            self._managed_validate_required_columns(
                records, self._managed_required_columns, cfg.table
            )

            new_columns = [
                column
                for column in source_columns
                if self._managed_normalize_identifier(column) not in by_name
            ]
            sync_options._managed_new_columns.update(new_columns)
            if new_columns and cfg.on_schema_change == "fail":
                raise ValueError(
                    f"Source has new column(s) {sorted(new_columns)} not present in destination "
                    f"table {cfg.table!r}. Set destination.on_schema_change to ignore or "
                    "append_new_columns, or migrate the table manually. drt never drops, "
                    "renames, or retypes columns."
                )

            if cfg.on_schema_change != "ignore" or self._managed_check_shared_types_on_ignore():
                incompatible = self._managed_incompatible_columns(
                    source_columns,
                    source_by_name,
                    by_name,
                    sync_options._source_column_types,
                )
                if incompatible:
                    raise ValueError(
                        f"Source and destination types are incompatible for column(s) "
                        f"{incompatible} in {cfg.table!r}. Migrate the table or cast/rename the "
                        "model output; drt never retypes destination columns."
                    )

            if new_columns and cfg.on_schema_change == "ignore":
                self._managed_allowed_columns = set(by_name)
                warning = (
                    f"Ignoring new source column(s) {sorted(new_columns)} for destination table "
                    f"{cfg.table!r}; only columns already shared with the table will be loaded."
                )
                warnings.append(warning)
            elif new_columns:
                for column in new_columns:
                    statement = self._managed_build_add_column(
                        cfg,
                        column,
                        self._managed_source_type(column, sync_options._source_column_types),
                    )
                    executed = False
                    if dry_run:
                        ddl.append(statement)
                    else:
                        if self._managed_ddl_transactional() and not ddl_transaction_started:
                            ddl_transaction_started = True
                        executed = self._execute_managed_ddl(
                            conn, cur, statement, "ALTER", cfg.table, column=column, config=cfg
                        )
                    if not dry_run and executed:
                        ddl.append(statement)
                        sync_options._executed_ddl.append(statement)
                if not dry_run:
                    destination_columns = self._managed_describe_table(cur, cfg)
                    by_name = {
                        self._managed_normalize_identifier(existing.name): existing
                        for existing in destination_columns
                    }
                    self._managed_required_columns = {
                        key: existing.name
                        for key, existing in by_name.items()
                        if not existing.nullable and not existing.has_default
                    }
                    self._managed_validate_required_columns(
                        records, self._managed_required_columns, cfg.table
                    )
                    missing_after_add = sorted(
                        column
                        for column in new_columns
                        if self._managed_normalize_identifier(column) not in by_name
                    )
                    if missing_after_add:
                        raise RuntimeError(
                            f"Destination table {cfg.table!r} is still missing column(s) "
                            f"{missing_after_add} after ALTER."
                        )
                    incompatible = self._managed_incompatible_columns(
                        source_columns,
                        source_by_name,
                        by_name,
                        sync_options._source_column_types,
                    )
                    if incompatible:
                        raise ValueError(
                            f"Source and destination types are incompatible for column(s) "
                            f"{incompatible} in {cfg.table!r}. Migrate the table or cast/rename "
                            "the model output; drt never retypes destination columns."
                        )
                self._schema_cache.pop(cfg.table, None)

            if ddl_transaction_started:
                # Once commit is attempted the server may have applied the DDL even
                # if the call fails, so keep it in the run's DDL record.
                ddl_transaction_started = False
                self._managed_commit_ddl(conn)
            self._managed_known_columns.update(normalized_batch)
            self._managed_table_checked = True
            return TablePreparation(
                self._filter_managed_columns(records),
                ddl=ddl,
                warnings=warnings,
            )
        except BaseException:
            if ddl_transaction_started:
                try:
                    conn.rollback()
                except Exception:  # noqa: BLE001 — preserve the original reconciliation error
                    pass
                del sync_options._executed_ddl[executed_ddl_start:]
            raise
        finally:
            if cur is not None:
                cur.close()
            conn.close()

    def _execute_managed_ddl(
        self,
        conn: Any,
        cur: Any,
        statement: str,
        privilege: str,
        table: str,
        *,
        column: str | None = None,
        config: Any = None,
    ) -> bool:
        """Execute and commit one DDL statement with actionable privilege context."""
        message: str
        try:
            cur.execute(statement)
            if not self._managed_ddl_transactional():
                # Intentionally commit each compatible DDL before loading. This
                # gives Postgres and MySQL the same documented non-atomic contract.
                conn.commit()
            return True
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001 — preserve the original DDL failure
                pass
            if column is not None and self._managed_is_duplicate_column_error(exc):
                return False
            if self._managed_is_permission_error(exc):
                message = (
                    f"Could not {privilege} destination table {table!r} before loading. "
                    f"Grant {privilege} on the target schema/table or pre-provision the change."
                )
            else:
                detail = redact_error_text(f"{type(exc).__name__}: {exc}")
                message = (
                    f"Could not {privilege} destination table {table!r} before loading: {detail}"
                )
        raise RuntimeError(message) from None

    def _managed_ddl_transactional(self) -> bool:
        """Whether one reconciliation batch owns one DDL transaction."""
        return False

    def _managed_commit_ddl(self, conn: Any) -> None:
        """Commit a completed reconciliation transaction."""
        conn.commit()

    def _managed_validate_required_columns(
        self,
        records: list[dict[str, Any]],
        required_columns: dict[str, str],
        table: str,
    ) -> None:
        missing = sorted(
            {
                name
                for record in records
                for normalized, name in required_columns.items()
                if self._managed_record_column(record, normalized) is None
            }
        )
        if missing:
            raise ValueError(
                f"Destination table {table!r} has required column(s) {missing} missing from one "
                "or more source records. Make them nullable, add a default, or include them in "
                "every record; drt will not drop or weaken columns."
            )

    def _filter_managed_columns(self, records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if self._managed_allowed_columns is None:
            return records
        normalize = self._managed_normalize_identifier
        allowed = self._managed_allowed_columns
        return [
            {key: value for key, value in record.items() if normalize(key) in allowed}
            for record in records
        ]

    def _managed_incompatible_columns(
        self,
        source_columns: list[str],
        source_by_name: dict[str, str],
        destination_by_name: dict[str, DestinationTableColumn],
        source_types: dict[str, str],
    ) -> list[str]:
        del source_columns
        incompatible: list[str] = []
        for normalized, source_name in source_by_name.items():
            destination = destination_by_name.get(normalized)
            source_type = self._managed_source_type(source_name, source_types)
            if (
                destination is not None
                and source_type is not None
                and not self._managed_types_compatible(source_type, destination.data_type)
            ):
                incompatible.append(f"{source_name} ({source_type} -> {destination.data_type})")
        return sorted(incompatible)

    def _managed_check_shared_types_on_ignore(self) -> bool:
        """Whether ``ignore`` still validates types of shared columns.

        The original shared SQL managed-table contract deliberately leaves
        ``ignore`` unchanged for the destinations that already rely on it.
        Dialects with a stricter existing-table write contract can opt in.
        """
        return False

    @staticmethod
    def _managed_normalize_identifier(identifier: str) -> str:
        """Postgres quoted identifiers are case-sensitive; dialects may override."""
        return identifier

    def _managed_source_type(self, column: str, source_types: dict[str, str]) -> str | None:
        """Resolve source metadata using the destination's identifier rules."""
        normalized = self._managed_normalize_identifier(column)
        # The engine puts declared types after source metadata, so on a name that
        # differs only by case the last match is the declaration, which wins.
        for source_name, source_type in reversed(list(source_types.items())):
            if self._managed_normalize_identifier(source_name) == normalized:
                return source_type
        return None

    def _managed_record_column(self, record: dict[str, Any], column: str) -> str | None:
        """Return the record key matching ``column`` under the dialect's rules."""
        normalized = self._managed_normalize_identifier(column)
        for record_column in record:
            if self._managed_normalize_identifier(record_column) == normalized:
                return record_column
        return None

    def _managed_record_value(self, record: dict[str, Any], column: str) -> Any:
        """Read a record value through the destination's column-name rules."""
        record_column = self._managed_record_column(record, column)
        return record[column] if record_column is None else record[record_column]

    def _managed_validate_source_column_names(self, records: list[dict[str, Any]]) -> None:
        """Reject source columns that collapse under the destination's name rules."""
        seen: dict[str, str] = {}
        collisions: set[str] = set()
        for column in _union_columns(records):
            normalized = self._managed_normalize_identifier(column)
            previous = seen.get(normalized)
            if previous is not None and previous != column:
                collisions.update((previous, column))
            else:
                seen[normalized] = column
        if collisions:
            names = sorted(collisions)
            raise ValueError(
                f"Source column names {names} collide under the destination's "
                "identifier rules. Rename them before loading."
            )

    @staticmethod
    def _managed_types_compatible(source_type: str, destination_type: str) -> bool:
        source_family = _sql_type_family(source_type)
        destination_family = _sql_type_family(destination_type)
        # Integers are safely writable to a wider numeric destination; the
        # reverse can truncate and is rejected.
        return (
            source_family == destination_family
            or (source_family == "integer" and destination_family == "number")
            or (
                # Cursor metadata may describe structured arrays even though the
                # first-release portable destination representation is JSON.
                source_family == "array" and destination_family == "json"
            )
        )

    def _managed_describe_table(self, cur: Any, config: Any) -> list[DestinationTableColumn]:
        raise NotImplementedError

    def _managed_validate_upsert_constraint(
        self,
        cur: Any,
        config: Any,
        upsert_keys: list[str],
        *,
        effective_mode: str | None = None,
    ) -> None:
        del cur, config, upsert_keys, effective_mode

    @staticmethod
    def _managed_is_duplicate_column_error(exc: Exception) -> bool:
        del exc
        return False

    @staticmethod
    def _managed_is_permission_error(exc: Exception) -> bool:
        if isinstance(exc, PermissionError):
            return True
        errno = exc.args[0] if exc.args and isinstance(exc.args[0], int) else None
        sqlstate = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
        return errno in {1044, 1045, 1142, 1143, 1227} or sqlstate == "42501"

    def _managed_build_create_table(
        self,
        config: Any,
        columns: list[str],
        source_types: dict[str, str],
        upsert_keys: list[str],
    ) -> str:
        raise NotImplementedError

    def _managed_build_add_column(
        self,
        config: Any,
        column: str,
        source_type: str | None,
    ) -> str:
        raise NotImplementedError

    def reset_write_state(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Clear per-run schema state, including after a failed first write."""
        del config, sync_options
        self._managed_table_checked = False
        self._managed_known_columns = {}
        self._managed_required_columns = {}
        self._managed_allowed_columns = None
        self._managed_dry_run_created = False
        self._schema_cache.clear()

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Dialect-agnostic write template (#719 phase 2a).

        Validates mirror.scope, opens a dialect connection, dispatches to the
        replace-swap / replace / upsert write path, and — for ``mode: mirror``
        — accumulates the observed ``upsert_key`` (and scope) tuples for the
        ``finalize_sync`` DELETE. The concrete SQL construction lives in the
        subclass ``_load_replace_swap`` / ``_load_replace`` / ``_load_upsert``
        hooks, which each narrow the config type internally.
        """
        if not records:
            return SyncResult()

        preparation = self.prepare_table(
            records,
            config,
            sync_options,
            dry_run=False,
        )
        records = preparation.records
        for warning in preparation.warnings:
            logging.getLogger(__name__).warning(warning)
        if not records:
            return SyncResult(ddl=preparation.ddl)

        # ``config`` is the ``DestinationConfig`` union (the Protocol signature);
        # the fields read below (``table``) live on the concrete SQL subclass
        # configs, so narrow via ``Any`` — the same convention the other base
        # helpers use. The ``_dialect_connect`` / ``_load_*`` hooks each assert
        # the concrete config type internally.
        cfg: Any = config
        self._validate_records_not_empty(records)
        self._validate_mirror_scope(records, cfg, sync_options)
        self._validate_upsert_keys_present(records, cfg, sync_options)

        conn = self._dialect_connect(config, getattr(sync_options, "_query_tags", None))
        result = SyncResult()
        cur = None

        try:
            cur = _tagged_cursor(conn.cursor(), sync_options)
            # ``columns`` stays the batch-wide union for backward-compatible
            # bookkeeping (e.g. dialect code that logs/inspects it), but the
            # actual write statement(s) each ``_load_*`` hook builds use
            # ``self._contiguous_signature_runs(records)`` internally for the
            # real per-run column list (#1091) — see that method's docstring.
            columns = _union_columns(records)

            if sync_options.mode == "replace":
                if sync_options.replace_strategy == "swap":
                    result = self._load_replace_swap(
                        conn,
                        cur,
                        records,
                        columns,
                        cfg.table,
                        sync_options,
                        config,
                    )
                else:
                    result = self._load_replace(
                        conn,
                        cur,
                        records,
                        columns,
                        cfg.table,
                        sync_options,
                        config,
                    )
            else:
                result = self._load_upsert(conn, cur, records, columns, config, sync_options)
                # sync.mode: mirror (#340 / #687) — record the observed
                # upsert_key (and scope) tuples for the finalize_sync DELETE.
                if sync_options.mode == "mirror":
                    self._accumulate_mirror_state(records, result, config, sync_options)
        finally:
            if cur is not None:
                cur.close()
            conn.close()

        result.ddl.extend(preparation.ddl)
        return result

    def _contiguous_signature_runs(
        self, records: list[dict[str, Any]]
    ) -> list[tuple[list[str], list[dict[str, Any]]]]:
        """Partition ``records`` into runs of *contiguous* records sharing the
        same exact key set (#1091), preserving original order. Returns one
        ``(columns, run_records)`` tuple per run, in first-seen-per-run
        column order.

        Each dialect's ``_load_upsert``/``_load_replace``/``_load_replace_swap``
        uses this — instead of the batch-wide column union — to build its
        write statement(s), so a record is never asked to write (an
        upsert-style write, clobbering a pre-existing destination value) or
        null out (any write, overriding a column's ``DEFAULT``) a column it
        never sent. A homogeneous batch (every record has the same keys, the
        common case) is exactly one run covering the whole batch — identical
        to this method not existing at all.

        Splits only at a signature **change** rather than grouping by
        signature globally (an earlier version of this fix did, and Codex
        review on #1135 caught why that's wrong): the same upsert key can
        legitimately appear more than once in one batch under different
        signatures, and global grouping could dispatch those out of their
        original relative order, changing which write ends up "last" for
        upsert's implicit last-write-wins semantics. Splitting only at a
        change preserves every record's original position.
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

    def finalize_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """End-of-sync hook: swap-finalize for replace, DELETE-missing for mirror.

        - ``mode=mirror`` (#340): delegate to ``_finalize_mirror`` and reset
          mirror state so a re-run starts fresh.
        - ``mode=replace, replace_strategy=swap``: complete the staged replace
          through ``_complete_swap``. PostgreSQL/MySQL/SQL Server rename tables,
          Snowflake uses ``SWAP WITH``, and Databricks uses ``INSERT
          OVERWRITE``.

        The swap guard, shadow-name computation, connection/cursor lifecycle,
        and dispatch live here. ``_complete_swap`` and
        ``_reset_swap_state_after_completion`` jointly preserve the exact
        state-reset timing because recovery differs by dialect:
        PostgreSQL/MySQL/Databricks clear state after connection close even
        when completion raises; Snowflake keeps it after a failed ``SWAP`` but
        clears it before the post-swap cleanup ``DROP``.
        ``_reset_swap_state_after_noop`` preserves dialect-only state such as
        the first-run direct-write flag without adding that flag to dialects
        that do not use it.
        """
        if sync_options.mode == "mirror":
            try:
                return self._finalize_mirror(config, sync_options)
            finally:
                # A guard refusal is a finalize failure too. Never carry this
                # run's observed keys into a reused destination instance.
                self._mirror_keys = None
                self._mirror_scopes = None

        if not self._swap_shadow_created or self._swap_table is None:
            self._reset_swap_state_after_noop()
            return None

        table = self._swap_table
        shadow = self._shadow_name(table)

        conn = self._dialect_connect(config, getattr(sync_options, "_query_tags", None))
        swap_locked = False
        active_guard: GuardTripped | None = None
        try:
            with self._swap_cursor_context(conn, sync_options) as cur:
                if self._delete_guards_enabled(sync_options):
                    self._ensure_runtime_guard_transactionality(cur, [(table, "target table")])
                    try:
                        self._lock_swap_tables(cur, table, shadow)
                    except Exception as lock_error:
                        # A dialect may acquire a lock with DDL. If that fails
                        # before _complete_swap gets control, still give the
                        # dialect its confirmed-rollback cleanup opportunity.
                        try:
                            self._cleanup_swap_shadow_after_guard(conn, cur, shadow)
                        except Exception as cleanup_error:  # noqa: BLE001
                            try:
                                conn.rollback()
                            except Exception:  # noqa: BLE001 — preserve lock failure
                                pass
                            _attach_exception_detail(
                                lock_error,
                                "replace-swap shadow cleanup failed after cutover lock "
                                f"failure: {type(cleanup_error).__name__}: {cleanup_error}",
                            )
                        self._reset_swap_state()
                        raise
                    swap_locked = True
                    cur.execute(self._build_table_count(table))
                    live_rows = int(cur.fetchone()[0])
                    upsert_cols = list(getattr(config, "upsert_key", None) or [])
                    if upsert_cols:
                        cur.execute(self._build_swap_delete_count(table, shadow, upsert_cols))
                        deletes = int(cur.fetchone()[0])
                    else:
                        # A keyless replace cannot distinguish replacement rows
                        # from deleted rows. This deliberately remains the
                        # documented cardinality-only fallback.
                        cur.execute(self._build_table_count(shadow))
                        shadow_rows = int(cur.fetchone()[0])
                        deletes = max(live_rows - shadow_rows, 0)
                    try:
                        self._enforce_delete_guards(
                            sync_options,
                            deletes=deletes,
                            baseline=live_rows,
                        )
                    except GuardTripped as guard_error:
                        # A refused replace must not leave a stale shadow for a
                        # later run to mistake for reviewed data. Cleanup is
                        # best-effort: its failure must never mask the structured
                        # guard refusal that caused it.
                        try:
                            self._cleanup_swap_shadow_after_guard(conn, cur, shadow)
                        except Exception as cleanup_error:  # noqa: BLE001
                            try:
                                conn.rollback()
                            except Exception:  # noqa: BLE001 — preserve GuardTripped
                                pass
                            detail = (
                                f"replace-swap shadow cleanup failed after guard refusal: "
                                f"{type(cleanup_error).__name__}: {cleanup_error}"
                            )
                            logging.getLogger(__name__).warning(detail)
                            _attach_exception_detail(guard_error, detail)
                        self._reset_swap_state()
                        raise
                self._complete_swap(conn, cur, table, shadow)
        except GuardTripped as guard_error:
            active_guard = guard_error
            raise
        finally:
            try:
                if swap_locked:
                    self._unlock_swap_tables(conn)
            finally:
                self._close_finalize_connection(conn, active_guard)
                self._reset_swap_state_after_completion()

        return SyncResult()

    def _finalize_mirror(
        self,
        config: Any,
        sync_options: SyncOptions,
    ) -> SyncResult | None:
        """``sync.mode: mirror`` end-of-sync DELETE pass (#340 / #687).

        Deletes destination rows whose ``upsert_key`` tuple is not in the set
        of keys observed across all batches. Memory-bound to the source key
        cardinality; for tables larger than a few million keys, the temp-table
        strategy (#340 follow-up) will be more appropriate.

        Returns ``None`` when ``_mirror_keys`` is empty or ``None`` — treats
        "no batch with records was ever observed" as a signal to skip the
        DELETE entirely, so a transient empty source doesn't wipe the
        destination.

        Dialect-agnostic (#719 phase 2b): the whole DELETE statement — and
        with it the placeholder-expansion strategy, which is irreducibly
        dialect-specific (psycopg2 auto-expands a tuple against one ``%s``;
        pymysql needs an explicit ``%s`` list) — comes from the
        ``_build_mirror_delete`` hook.
        """
        # mirror.strategy: diff (#1110) — exact removed-key list from #755's
        # source-side snapshot diff, independent of self._mirror_keys (a run
        # that added/changed nothing this batch cycle can still have rows to
        # delete, and vice versa) — checked before the empty-keys guard below,
        # which is specific to the destination/tracked anti-join strategies.
        if sync_options.mirror is not None and sync_options.mirror.strategy == "diff":
            return self._finalize_mirror_diff(config, sync_options)

        if not self._mirror_keys:
            return None

        # mirror.strategy: tracked (#686) — state-based diff instead of the
        # destination-table diff below. Shares the empty-source guard above,
        # so a transient empty source also keeps the tracked baseline intact.
        if sync_options.mirror is not None and sync_options.mirror.strategy == "tracked":
            return self._finalize_mirror_tracked(config, sync_options)

        # Dedupe to keep the IN list compact when batches overlap.
        keys = list({tuple(k) for k in self._mirror_keys})
        upsert_cols = config.upsert_key

        # mirror.scope (#687) — prepend "scope IN (observed)" so the diff
        # only touches rows under parents this run actually saw. Rows under
        # unobserved parents (other pipelines / the application) stay put.
        scope_cols = sync_options.mirror.scope if sync_options.mirror is not None else None
        # list(), not sorted() — scope values may include None (unorderable).
        scopes = list(self._mirror_scopes or set()) if scope_cols else None

        conn = self._dialect_connect(config, getattr(sync_options, "_query_tags", None))
        with self._guard_preserving_connection(conn):
            cur = _tagged_cursor(conn.cursor(), sync_options)
            if self._delete_guards_enabled(sync_options):
                self._ensure_runtime_guard_transactionality(cur, [(config.table, "target table")])
            stmt, params = self._build_mirror_delete(
                self._mirror_table_ident(config),
                upsert_cols,
                keys,
                scope_cols,
                scopes,
                negate=True,
            )
            baseline: int | None = None
            if self._delete_guards_enabled(sync_options):
                baseline_stmt, baseline_params = self._build_mirror_count(
                    self._mirror_table_ident(config),
                    upsert_cols,
                    keys,
                    scope_cols,
                    scopes,
                    negate=True,
                    baseline=True,
                )
                cur.execute(baseline_stmt, baseline_params)
                baseline = int(cur.fetchone()[0])
            if self._delete_guards_enabled(sync_options):
                try:
                    self._begin_guarded_delete(cur)
                    cur.execute(stmt, params)
                    self._enforce_delete_guards(
                        sync_options,
                        deletes=self._affected_rows(cur),
                        baseline=baseline,
                    )
                except BaseException as delete_error:  # noqa: BLE001 — roll back, then re-raise
                    self._end_guarded_delete()
                    _rollback_after_guard(conn, delete_error)
            else:
                cur.execute(stmt, params)
            self._commit_mirror(conn)

        # SyncResult has no dedicated `deleted` field; future work tracks
        # this separately. Returning a bare SyncResult signals "finalize
        # ran successfully" to the engine without inflating success/failed.
        return SyncResult()

    def _finalize_mirror_diff(self, config: Any, sync_options: SyncOptions) -> SyncResult | None:
        """``mirror.strategy: diff`` (#1110) — DELETE exactly the keys
        ``sync.incremental_strategy: diff`` (#755) classified as removed.

        Reuses ``_build_mirror_delete`` with ``negate=False`` — the same
        "delete exactly these keys" form ``_finalize_mirror_tracked`` already
        uses, just fed from the engine-smuggled ``_diff_removed_keys``
        (``SyncOptions``, see ``drt/engine/sync.py``) instead of a
        destination-side tracked-key state table. No new dialect code: every
        dialect implementing ``_build_mirror_delete`` gets this strategy for
        free.

        Returns ``None`` (no DELETE issued) when nothing was removed this
        run — covers both "no previous snapshot to diff against" (first
        run) and "diff ran, found no removed rows".
        """
        removed_keys = getattr(sync_options, "_diff_removed_keys", None)
        if not removed_keys:
            return None
        upsert_cols = config.upsert_key
        keys = [tuple(row[col] for col in upsert_cols) for row in removed_keys]

        conn = self._dialect_connect(config, getattr(sync_options, "_query_tags", None))
        with self._guard_preserving_connection(conn):
            cur = _tagged_cursor(conn.cursor(), sync_options)
            if self._delete_guards_enabled(sync_options):
                self._ensure_runtime_guard_transactionality(cur, [(config.table, "target table")])
            stmt, params = self._build_mirror_delete(
                self._mirror_table_ident(config), upsert_cols, keys, negate=False
            )
            if self._delete_guards_enabled(sync_options):
                try:
                    self._begin_guarded_delete(cur)
                    cur.execute(stmt, params)
                    self._enforce_delete_guards(
                        sync_options,
                        deletes=self._affected_rows(cur),
                        baseline=None,
                    )
                except BaseException as delete_error:  # noqa: BLE001 — roll back, then re-raise
                    self._end_guarded_delete()
                    _rollback_after_guard(conn, delete_error)
            else:
                cur.execute(stmt, params)
            self._commit_mirror(conn)

        return SyncResult()

    def _resolve_schema(self, config: Any) -> dict[str, str] | None:
        """Column → type-category map for the target table, cached per sync.

        Returns ``None`` (Layer 3 inactive) when ``introspect_schema`` is off,
        ``json_columns`` is set (Layer 2 wins), or introspection isn't
        available.
        """
        if not config.introspect_schema or config.json_columns is not None:
            return None
        if config.table not in self._schema_cache:
            from drt.destinations.schema import describe_columns

            self._schema_cache[config.table] = describe_columns(config)
        return self._schema_cache[config.table]

    @staticmethod
    def _validate_write_policy_overrides(
        sync_options: Any, schema_map: dict[str, str] | None
    ) -> None:
        """``write_policy_overrides`` must name real columns of the target table (#1238).

        A typo would apply the default policy to the column meant, which overwrites when
        the default is overwrite. This runs against the destination's own column list, so
        it is exact however the source batches its rows, and it needs introspection: with
        ``introspect_schema: false`` (or ``json_columns``) there is no list to check, and
        ``drt plan`` / ``--dry-run --diff`` still check the names against the source.
        """
        if schema_map is None or not sync_options.write_policy_overrides:
            return
        known = {name.lower() for name in schema_map}
        unknown = sorted(c for c in sync_options.write_policy_overrides if c.lower() not in known)
        if unknown:
            raise ValueError(
                f"sync.write_policy_overrides names column(s) {unknown} that are not columns "
                "of the destination table; check the spelling."
            )

    def _validate_records_not_empty(self, records: list[dict[str, Any]]) -> None:
        """A record with zero populated fields carries nothing to write --
        fail fast rather than let it become a signature run with
        ``run_columns=[]`` (round 7/8 of Codex review on #1135).

        Reachable because ``replace`` mode (and any other mode with no
        ``upsert_key`` configured) never requires a record to have a
        particular column, so a genuinely empty record can slip through
        ``_contiguous_signature_runs`` unnoticed. An empty column list then
        forces dialect-specific "no columns" INSERT handling -- invalid
        syntax on some dialects (``INSERT INTO t () VALUES ()``), silently
        different semantics on others -- for a record that has nothing to
        write in the first place. Rejecting it explicitly avoids needing
        dialect-specific "empty insert" syntax at all.
        """
        empty_indices = [i for i, record in enumerate(records) if not record]
        if empty_indices:
            raise ValueError(
                f"records at index {empty_indices} have no fields at all -- nothing to write"
            )

    def _validate_mirror_scope(
        self,
        records: list[dict[str, Any]],
        config: Any,
        sync_options: SyncOptions,
    ) -> None:
        """mirror.scope (#687): a scope column absent from the model output is a
        config error — fail fast before any row is written.

        ``scope`` + ``strategy: tracked`` (#694) has a second constraint,
        checked via the shared ``check_scope_subset_of_upsert_key`` (also
        used by Snowflake's ``check_mirror_supported``, #692): ``scope`` must
        be a subset of ``upsert_key``. Scope values for a tracked key are
        derived positionally from the already-persisted ``key_json`` (see
        ``_finalize_mirror_tracked``) rather than stored in a separate
        state-table column, so a scope column drt never observed as part of
        the tracked key has nothing to derive from.

        Requires **every** record in the batch to have **every** scope
        column (#1091, tightened after Codex review on #1135) — checking
        only ``records[0]`` originally let a scope column present on a
        later record but absent from an earlier one pass validation, but a
        record actually missing the column makes its scope genuinely
        undefined: ``_accumulate_mirror_state``'s ``record.get(c)`` would
        record ``None`` for it, and a delete predicate built from
        ``IN (..., NULL, ...)`` cannot match `NULL` via SQL's three-valued
        logic (silently leaving stale rows undeleted) — worse, ClickHouse
        stringifies a ``None`` scope value into the literal string
        ``"None"``, which could coincide with a real value. A first
        attempted fix here checked only whether a scope column appeared
        *anywhere* in the batch (the cross-record union) rather than on
        every record — Codex review caught that this still let a
        per-record omission through.
        """
        if (
            sync_options.mode == "mirror"
            and sync_options.mirror is not None
            and sync_options.mirror.scope
        ):
            missing = [
                c
                for c in sync_options.mirror.scope
                if not all(self._managed_record_column(record, c) is not None for record in records)
            ]
            if missing:
                raise ValueError(
                    "mirror.scope columns missing from the model output: "
                    f"{missing} (available: {sorted(_union_columns(records))})"
                )
            from drt.destinations.sql_utils import check_scope_subset_of_upsert_key

            check_scope_subset_of_upsert_key(config, sync_options)

    def _validate_upsert_keys_present(
        self,
        records: list[dict[str, Any]],
        config: Any,
        sync_options: SyncOptions,
    ) -> None:
        """A record missing a configured ``upsert_key`` column is a config
        error — fail fast before any row is written (#1091, caught in
        Codex review on #1135).

        ``_contiguous_signature_runs`` partitions purely by which keys a
        record has; it has no notion that some keys are structurally
        special. Without this check, a record missing an upsert_key column
        would land in a run whose write statement omits that column
        entirely — on Postgres/MySQL, ``ON CONFLICT (id)`` referencing a
        column absent from the ``INSERT`` lets the table's own identity/
        default fill in a *new* id instead of matching the intended row
        (silently creating an unintended extra row, where the pre-#1091
        code would have bound an explicit ``NULL`` for a missing key and
        failed loudly on that column's ``NOT NULL``/``PRIMARY KEY``
        constraint instead). In ``mode: mirror``, the same gap lets
        ``_accumulate_mirror_state`` record a ``(None,)`` key tuple, which
        can poison the end-of-sync ``NOT IN`` delete predicate and leave
        stale rows undeleted.

        Skipped for ``sync.mode: replace``: that path never references
        upsert_key in its write statement at all (a plain ``INSERT``, no
        ``ON CONFLICT``/``MERGE``), and doesn't accumulate mirror state
        either.

        Also skipped when the destination's *effective* write mode isn't
        actually an upsert (round 8 of Codex review on #1135): Snowflake
        and Databricks have a further ``config.mode: insert | merge``
        toggle independent of ``sync_options.mode`` — ``upsert_key`` can be
        configured (documentation, or reused by a later ``mode: merge``
        switch) while the *current* write is a plain append that never
        references it, and a sparse record relying on a destination-
        generated/default key would otherwise fail validation before ever
        connecting. Postgres/MySQL have no such toggle — for them, any
        non-``replace`` sync always upserts via ``ON CONFLICT`` whenever
        ``upsert_key`` is set, so the check keeps applying unconditionally.
        """
        if sync_options.mode == "replace":
            return
        upsert_key = getattr(config, "upsert_key", None)
        if not upsert_key:
            return
        dialect_mode = getattr(config, "mode", None)
        if dialect_mode is not None:
            effective_mode = "merge" if sync_options.mode == "mirror" else dialect_mode
            if effective_mode != "merge":
                return
        missing = [
            c
            for c in upsert_key
            if not all(self._managed_record_column(record, c) is not None for record in records)
        ]
        if missing:
            raise ValueError(
                f"upsert_key columns missing from the model output: {missing} "
                "(every record must include every upsert_key column)"
            )

    def _accumulate_mirror_state(
        self,
        records: list[dict[str, Any]],
        result: SyncResult,
        config: Any,
        sync_options: SyncOptions,
    ) -> None:
        """sync.mode: mirror (#340) — accumulate the ``upsert_key`` tuples (and,
        for mirror.scope #687, the scope-value tuples) of successfully-loaded
        records, so ``finalize_sync`` can DELETE the rows the source no longer
        produces. Failed records don't count as observed source state.
        """
        if not config.upsert_key:
            from drt.destinations.sql_utils import MIRROR_UPSERT_KEY_MSG

            raise ValueError(MIRROR_UPSERT_KEY_MSG)
        if self._mirror_keys is None:
            self._mirror_keys = []
        failed_indices = {err.batch_index for err in result.row_errors}
        scope_cols = sync_options.mirror.scope if sync_options.mirror is not None else None
        if scope_cols and self._mirror_scopes is None:
            self._mirror_scopes = set()
        for idx, record in enumerate(records):
            if idx in failed_indices:
                continue
            self._mirror_keys.append(tuple(record.get(k) for k in config.upsert_key))
            if scope_cols:
                assert self._mirror_scopes is not None
                self._mirror_scopes.add(tuple(record.get(c) for c in scope_cols))

    def _record_row_error(
        self, result: SyncResult, i: int, record: dict[str, Any], exc: Exception
    ) -> None:
        """Append the standard per-row ``RowError``. This is the failure-recording
        block that was byte-identical across every SQL ``_load_*`` path (#722 seam).
        Callers keep their own success-count and error-recovery logic — only the
        ``result.failed += 1`` + ``row_errors.append(RowError(...))`` pair moved here.
        """
        result.failed += 1
        result.row_errors.append(
            RowError(
                batch_index=i,
                record_preview=json.dumps(record, default=str)[:200],
                http_status=None,
                error_message=str(exc),
            )
        )

    def _recover_row_savepoint(self, conn: Any, cur: Any) -> bool:
        """``on_error: skip`` recovery after a per-row statement failure
        under Postgres/MySQL's per-``SAVEPOINT``-row write loops (#1136).

        ``ROLLBACK TO SAVEPOINT`` undoes only this row's own work, keeping
        every earlier successful row in the same call intact — unlike a
        full ``conn.rollback()``, which used to discard them even though
        ``result.success`` had already counted them.

        Also releases the savepoint immediately after rolling back to it
        (Codex review on #1139): ``ROLLBACK TO SAVEPOINT`` does not by
        itself destroy the named savepoint — Postgres leaves it on the
        subtransaction stack, so the *next* row's ``SAVEPOINT`` (same
        fixed name) would nest on top of it rather than reusing a clean
        slot, accumulating one unreleased subtransaction per failed row
        for the rest of the batch. ``RELEASE`` pops it immediately so the
        stack never grows past one entry regardless of failure count.

        Returns ``True`` when the row-level rollback succeeded — safe to
        keep processing further rows in this same transaction. Returns
        ``False`` when it failed and a full ``conn.rollback()`` was used
        instead (round 2 of Codex review on #1139): a MySQL deadlock, for
        instance, makes InnoDB roll back the *entire* transaction on its
        own, not just this row's savepoint, so ``ROLLBACK TO SAVEPOINT``
        then fails because that savepoint no longer exists. When that
        happens, every row this call has accumulated so far — including
        ones already counted as successful — has actually been discarded
        along with it, and the caller MUST stop processing and reset
        ``result.success`` accordingly rather than blindly continuing as
        if only this one row was affected.
        """
        try:
            cur.execute(f"ROLLBACK TO SAVEPOINT {_ROW_SAVEPOINT}")
            cur.execute(f"RELEASE SAVEPOINT {_ROW_SAVEPOINT}")
            return True
        except Exception:
            conn.rollback()
            return False

    def _mark_batch_aborted(
        self,
        result: SyncResult,
        records: list[dict[str, Any]],
        failed_index: int,
        exclude_indices: frozenset[int] = frozenset(),
    ) -> None:
        """A per-row write loop is bailing out with the whole call's
        transaction rolled back (#1139) -- either ``on_error: fail``'s
        ordinary path, or ``on_error: skip`` when even the row-level
        ``SAVEPOINT`` recovery itself failed (e.g. a MySQL deadlock already
        rolled back the entire transaction).

        Every record in ``records``, not just the one at ``failed_index``
        whose exception triggered the bail, must be treated as failed:
        earlier records already counted in ``result.success`` were undone by
        the rollback, and later records were never attempted at all. Both
        groups need a ``RowError`` recorded for them (with a generic
        "batch aborted" message, since ``failed_index`` already has its own
        specific one), because ``_accumulate_mirror_state`` (``sync.mode:
        mirror``) trusts ``result.row_errors`` alone to know which records
        were NOT actually persisted -- without this, it would wrongly record
        every other record's key as observed source state even though none
        of them landed. ``result.success`` is reset to 0 for the same
        reason.

        ``exclude_indices`` carves out records that already got a final,
        legitimate ``result.skipped``/``skipped_no_match`` outcome earlier
        in *this same call* (Codex review round 4 on #1139) -- a Postgres
        ``match_policy`` row skipped because ``ON CONFLICT DO NOTHING``/the
        narrowed ``UPDATE`` matched nothing wrote nothing either way, so the
        later rollback doesn't change that outcome. Without this, such a
        row would get double-counted as both ``skipped`` and ``failed`` and
        wrongly routed to the DLQ as if it were a real failure.
        """
        already_recorded = {err.batch_index for err in result.row_errors}
        for idx, record in enumerate(records):
            if idx in already_recorded or idx in exclude_indices:
                continue
            self._record_row_error(
                result,
                idx,
                record,
                RuntimeError("batch aborted: transaction rolled back after an earlier failure"),
            )
        result.success = 0

    def test_connection(self, config: Any) -> None:
        """Connectivity check: open a connection and run ``SELECT 1``.

        Dialect-agnostic — the connection comes from the ``_dialect_connect``
        hook, which each subclass narrows the config type inside.
        """
        conn = self._dialect_connect(config, None)
        try:
            cur = conn.cursor()
            cur.execute("SELECT 1")
        finally:
            conn.close()

    # --- dialect hooks (subclasses implement) -----------------------------
    def _dialect_connect(self, config: Any, query_tags: dict[str, str] | None = None) -> Any:
        """Return a live DB connection (psycopg2 / pymysql) for this config."""
        raise NotImplementedError

    def _qualify_ident(self, name: str) -> Any:
        """Quote/qualify an identifier. Returns a psycopg2 Composable (PG)
        or a backtick-quoted str (MySQL) — both accepted by cursor.execute."""
        raise NotImplementedError

    def _load_replace_swap(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: Any,
    ) -> SyncResult:
        """Zero-downtime replace: build a shadow table this batch; the atomic
        rename happens in ``finalize_sync``. Dialect-specific SQL."""
        raise NotImplementedError

    def _load_replace(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        table: str,
        sync_options: SyncOptions,
        config: Any,
    ) -> SyncResult:
        """TRUNCATE-then-INSERT replace within a single transaction.
        Dialect-specific SQL."""
        raise NotImplementedError

    def _load_upsert(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        config: Any,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Idempotent upsert (INSERT ... ON CONFLICT / ON DUPLICATE KEY).
        Dialect-specific SQL."""
        raise NotImplementedError

    def _shadow_name(self, table: str) -> str:
        """Return the per-sync shadow table name for ``table``.

        PostgreSQL must preserve the schema while suffixing only the relation;
        the other dialects suffix their fully-qualified string. The result is
        passed unchanged to ``_complete_swap``.
        """
        raise NotImplementedError

    def _swap_cursor_context(self, conn: Any, sync_options: SyncOptions) -> Any:
        """Return the context used for swap-completion cursor access.

        PostgreSQL/MySQL historically left finalization cursors to connection
        close, so the default wraps their tagged cursor in ``nullcontext``.
        Snowflake/Databricks override this hook to retain their drivers'
        cursor context-manager entry/exit behavior.
        """
        return nullcontext(_tagged_cursor(conn.cursor(), sync_options))

    def _complete_swap(self, conn: Any, cur: Any, table: str, shadow: str) -> None:
        """Complete a staged replace and reset swap state at the dialect's
        recovery-safe point.

        PostgreSQL/MySQL/SQL Server rename ``table`` to a transient old name and
        ``shadow`` over it; Databricks overwrites ``table`` from ``shadow``;
        Snowflake exchanges the two table objects. Implementations own commit
        boundaries and cleanup DDL. Snowflake additionally resets state inside
        this hook, after ``SWAP WITH`` succeeds but before cleanup; the other
        dialects use ``_reset_swap_state_after_completion`` so they retain
        their unconditional-reset behavior.
        """
        raise NotImplementedError

    def _lock_swap_tables(self, cur: Any, table: str, shadow: str) -> None:
        """Quiesce a guarded swap before counting. Unsupported dialects no-op."""

    def _unlock_swap_tables(self, conn: Any) -> None:
        """Release an explicit swap lock. Transactional locks end at commit."""

    def _cleanup_swap_shadow_after_guard(self, conn: Any, cur: Any, shadow: str) -> None:
        """Best-effort cleanup after a confirmed guard refusal."""
        cur.execute(self._build_drop_table(shadow))
        conn.commit()

    def _reset_swap_state(self) -> None:
        """Clear the common shadow-table state after swap completion.

        Dialects with additional per-sync swap state override this helper,
        call ``super()``, and clear their own fields. The completion/reset
        hooks call it at the recovery-safe point defined by that dialect.
        """
        self._swap_shadow_created = False
        self._swap_table = None

    def _reset_swap_state_after_completion(self) -> None:
        """Clear swap state after the shared template closes its connection.

        This default preserves PostgreSQL/MySQL/Databricks behavior: state is
        cleared whether completion SQL succeeds or raises, but not when
        connection close itself raises. Snowflake overrides this with a no-op
        because its ``_complete_swap`` resets only after a successful exchange.
        """
        self._reset_swap_state()

    def _reset_swap_state_after_noop(self) -> None:
        """Reset dialect-only state when the shared swap guard returns early.

        The base implementation deliberately leaves the common fields alone,
        matching PostgreSQL/MySQL's prior no-op behavior. Snowflake and
        Databricks override this to clear their first-run direct-write flag.
        """

    def _build_mirror_delete(
        self,
        table: str,
        upsert_cols: list[str],
        keys: list[tuple[Any, ...]],
        scope_cols: list[str] | None = None,
        scopes: list[tuple[Any, ...]] | None = None,
        negate: bool = True,
    ) -> tuple[Any, Any]:
        """Build the mirror ``DELETE`` for ``keys`` as an ``(stmt, params)``
        pair ready to hand straight to ``cursor.execute``.

        ``negate=True`` produces the destination-strategy "delete what the
        source no longer has" form (``NOT IN``); ``negate=False`` the
        tracked-strategy "delete exactly these keys" form (``IN``).
        ``scope_cols``/``scopes`` prepend a ``scope IN (...) AND`` restriction
        (#687).

        This is the placeholder-expansion seam and cannot be lifted: Postgres
        returns ``(psycopg2.sql.Composed, tuple)`` and leans on psycopg2
        expanding a tuple (or tuple-of-tuples) against a single ``%s``, while
        MySQL returns ``(str, list)`` with an explicitly built ``%s`` list and
        flattened params. Both shapes are accepted by ``cursor.execute``.
        """
        raise NotImplementedError

    def _supports_runtime_delete_guards(self) -> bool:
        """Whether this dialect implements this PR's count/drop hooks."""
        return False

    def _delete_guards_enabled(self, sync_options: SyncOptions) -> bool:
        guards = getattr(sync_options, "guards", None)
        return bool(
            self._supports_runtime_delete_guards()
            and guards is not None
            and (guards.max_deletes is not None or guards.max_delete_pct is not None)
        )

    def _ensure_runtime_guard_transactionality(
        self,
        cur: Any,
        tables: list[tuple[str, str]],
    ) -> None:
        """Fail closed when a dialect cannot roll back guarded destructive SQL.

        Transactional dialects need no probe. MySQL overrides this hook to
        verify that every table participating in a guarded DELETE uses InnoDB.
        """

    @contextmanager
    def _guard_preserving_connection(self, conn: Any) -> Iterator[None]:
        """Close a finalize connection without replacing an active guard error."""
        active_guard: GuardTripped | None = None
        try:
            yield
        except GuardTripped as guard_error:
            active_guard = guard_error
            raise
        finally:
            self._close_finalize_connection(conn, active_guard)

    @staticmethod
    def _close_finalize_connection(conn: Any, active_guard: BaseException | None) -> None:
        try:
            conn.close()
        except Exception as close_error:
            if not isinstance(active_guard, GuardTripped):
                raise
            detail = (
                "connection close failed while preserving a change-guard refusal: "
                f"{type(close_error).__name__}: {close_error}"
            )
            logging.getLogger(__name__).warning(detail)
            _attach_exception_detail(active_guard, detail)

    def _enforce_delete_guards(
        self,
        sync_options: SyncOptions,
        *,
        deletes: int,
        baseline: int | None,
    ) -> None:
        from drt.engine.guards import enforce_delete_guards

        trips = enforce_delete_guards(
            sync_options.guards,
            deletes=deletes,
            baseline=baseline,
            force=sync_options._force_guards,
            reviewed_deletes=sync_options._reviewed_guard_deletes,
            reviewed_baseline=sync_options._reviewed_guard_baseline,
            reviewed_guards=sync_options._reviewed_forced_guards,
        )
        if trips:
            sync_options._forced_guard_trips.extend(trips)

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
        """Build a count over the DELETE predicate, or its scoped baseline."""
        raise NotImplementedError

    def _build_table_count(self, table: str) -> Any:
        """Build ``SELECT COUNT(*)`` for a swap's live/shadow table."""
        raise NotImplementedError

    def _build_swap_delete_count(self, table: str, shadow: str, upsert_cols: list[str]) -> Any:
        """Count live keys absent from a replace shadow, with NULL-safe equality."""
        raise NotImplementedError

    def _build_drop_table(self, table: str) -> Any:
        """Build the cleanup DROP used when a replace-swap guard refuses."""
        raise NotImplementedError

    def _end_guarded_delete(self) -> None:
        """The guarded DELETE was refused or failed and is being rolled back.

        Dialects that track an open explicit transaction (Snowflake) clear it so a
        reused instance does not issue a stale COMMIT on a later run.
        """

    def _begin_guarded_delete(self, cur: Any) -> None:
        """Open an explicit transaction around a guarded DELETE.

        Dialects whose connection is not already inside an implicit transaction
        (autocommit warehouses) override this so ``rollback()`` really undoes
        the refused DELETE. Transactional-by-default dialects need nothing.
        """

    @staticmethod
    def _affected_rows(cur: Any) -> int:
        """Normalize DB-API rowcount after a DELETE.

        An unknown count must refuse, never read as zero: zero passes every
        guard.
        """
        rowcount = getattr(cur, "rowcount", None)
        if not isinstance(rowcount, int) or isinstance(rowcount, bool) or rowcount < 0:
            raise RuntimeError(
                "Run-time change guards could not determine how many rows the DELETE "
                "affected; refusing to proceed."
            )
        return rowcount

    def _mirror_table_ident(self, config: Any) -> str:
        """Target-table identifier handed to ``_build_mirror_delete``.

        Host-based destinations already carry their complete target name in
        ``config.table``. Cloud warehouses whose config splits catalog/schema
        from table override this hook to preserve their fully-qualified SQL.
        """
        return str(config.table)

    def _commit_mirror(self, conn: Any) -> None:
        """Commit mirror finalization for transactional dialects."""
        conn.commit()

    def _state_table_ident(self, config: Any) -> tuple[Any, Any, Any]:
        """Locate the drt-managed ``_drt_synced_keys`` state table for ``config``.

        Returns ``(ident, scope, raw)`` where ``ident`` is the identifier ready
        to embed in SQL (psycopg2 ``Composed`` on PG, backtick-quoted ``str`` on
        MySQL), ``scope`` is the namespace the existence probe filters on
        (PG schema / MySQL database, ``None`` when the target is unqualified),
        and ``raw`` is the unquoted qualified name the probe binds as a
        parameter. Dialect-specific.
        """
        raise NotImplementedError

    def _state_table_exists(self, cur: Any, scope: Any, raw: str) -> bool:
        """Pre-provisioning probe (#695): does the state table already exist?

        Postgres asks ``to_regclass``; MySQL counts ``information_schema.tables``
        (falling back to ``DATABASE()`` when ``scope`` is ``None``). Kept as a
        hook rather than inlined because a locked-down destination user with no
        CREATE privilege must never see the DDL at all.
        """
        raise NotImplementedError

    def _create_state_table(self, cur: Any, ident: Any) -> None:
        """Issue the ``CREATE TABLE IF NOT EXISTS`` for the state table.
        Body is identical across dialects; only the identifier type differs
        (``Composable`` vs ``str``), which is why this is a hook."""
        raise NotImplementedError

    def _state_scope_columns_exist(self, cur: Any, scope: Any, raw: str) -> bool:
        """Do the #890 ``scope_spec`` / ``scope_key`` columns exist yet?

        Separate probe from ``_state_table_exists`` because a state table
        created before #890 is perfectly valid and must keep working — it just
        cannot be filtered server-side until the columns are added. Dialect
        hook for the same reason the table probe is one: a locked-down user
        must never see DDL it has no privilege for.
        """
        raise NotImplementedError

    def _add_state_scope_columns(self, cur: Any, ident: Any) -> None:
        """``ALTER TABLE ... ADD COLUMN`` for the #890 scope columns.

        Both nullable and without a default, which is a metadata-only change on
        every engine drt targets — no rewrite of an existing state table
        however large. May legitimately fail (no ALTER privilege, the #695
        family); the caller treats that as "stay on the Python-only filter".
        """
        raise NotImplementedError

    def _state_sql(self, template: str, ident: Any) -> Any:
        """Bind ``ident`` into a single-``{}`` SQL ``template``, returning
        something ``cursor.execute`` accepts.

        This is the ``Composed``-vs-``str`` translation seam. The state-table
        SELECT / DELETE / INSERT statements are byte-identical across dialects
        *as text*, but Postgres must compose them through ``psycopg2.sql.SQL(
        ...).format(Composed)`` while MySQL can use plain ``str.format``. Only
        the binding step differs, so only the binding step is dialect code —
        the templates themselves live in ``_finalize_mirror_tracked``.
        """
        raise NotImplementedError

    def _state_params(self, *values: Any) -> Any:
        """Build execute parameters for shared tracked-state statements."""
        return tuple(values)

    def _try_add_state_scope_columns(self, cur: Any, ident: Any) -> bool:
        """Attempt the #890 scope-column migration without poisoning the tx."""
        cur.execute("SAVEPOINT drt_scope_cols")
        try:
            self._add_state_scope_columns(cur, ident)
        except Exception:  # noqa: BLE001 — no ALTER privilege is a supported state
            cur.execute("ROLLBACK TO SAVEPOINT drt_scope_cols")
            return False
        cur.execute("RELEASE SAVEPOINT drt_scope_cols")
        return True

    def _stage_mirror_keys(
        self,
        cur: Any,
        config: Any,
        rows: list[tuple[str, str]],
    ) -> tuple[bool, str]:
        """Stage current tracked keys, returning availability and table name."""
        from drt.destinations._mirror_state import DIFF_STAGING_TABLE

        cur.execute("SAVEPOINT drt_diff_keys")
        try:
            cur.execute(
                f"CREATE TEMPORARY TABLE {DIFF_STAGING_TABLE} (key_hash VARCHAR(64), key_json TEXT)"
            )
            if rows:
                cur.executemany(
                    f"INSERT INTO {DIFF_STAGING_TABLE} (key_hash, key_json) VALUES (%s, %s)",
                    rows,
                )
        except Exception:  # noqa: BLE001 — no temporary-table privilege is supported
            cur.execute("ROLLBACK TO SAVEPOINT drt_diff_keys")
            return False, DIFF_STAGING_TABLE
        cur.execute("RELEASE SAVEPOINT drt_diff_keys")
        return True, DIFF_STAGING_TABLE

    def reset_tracked_state(self, config: Any, sync_name: str) -> int:
        """Clear one sync's rows from ``_drt_synced_keys`` (#776).

        The destination-side half of ``drt state reset --tracked-mirror``.
        Returns the number of rows removed so the CLI can say "nothing to
        reset" rather than implying it cleared something.

        This is the most dangerous of the three reset levels and the only one
        that writes to the destination, so three properties are pinned by
        tests rather than left to review:

        * **Scoped to one sync.** ``sync_name`` is part of the state table's
          primary key, and it is *bound*, never interpolated.
        * **Never touches the target table.** The only DELETE issued names
          ``_drt_synced_keys``. Deleting user data is explicitly out of scope
          for #776 ("destination data deletion: never").
        * **No DDL.** A sync that never ran tracked mirror has no state table,
          and reset must not create one just to empty it — that would also
          fail for the locked-down, no-CREATE-privilege user #695 supports.

        What the *next* run does after this is the part worth understanding:
        it re-baselines. Keys are recorded, nothing is deleted, and a warning
        is emitted — identical to first-run/lost-state semantics. Rows the
        application wrote therefore become part of drt's tracked set, and so
        become deletion candidates on subsequent passes. That is why this is
        opt-in per level and never folded into ``--full-refresh``.
        """
        from drt.destinations._mirror_state import STATE_TABLE  # noqa: F401

        state_ident, state_scope, state_raw = self._state_table_ident(config)

        conn = self._dialect_connect(config, None)
        try:
            cur = conn.cursor()
            if not self._state_table_exists(cur, state_scope, state_raw):
                return 0  # never ran tracked mirror — nothing to clear
            cur.execute(
                self._state_sql("DELETE FROM {} WHERE sync_name = %s", state_ident),
                self._state_params(sync_name),
            )
            removed = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            self._commit_mirror(conn)
            return int(removed)
        finally:
            conn.close()

    def _finalize_mirror_tracked(self, config: Any, sync_options: SyncOptions) -> SyncResult | None:
        """``mirror.strategy: tracked`` (#686) — delete only rows drt synced.

        Reads the previously-synced key set for this sync from the drt-managed
        ``_drt_synced_keys`` table (created lazily next to the target table),
        deletes ``previous - current`` from the target, and rewrites the state
        to the current key set. Transactional dialects commit the target delete
        and state rewrite together; Snowflake preserves its existing autocommit
        behavior through ``_commit_mirror``.

        First run (or lost state) baselines: record keys, delete nothing, WARN
        — matching Census semantics ("the first sync will be an upsert for all
        records; the second and following account for deletions"). Rows the
        application wrote are never candidates for deletion because they were
        never in the tracked set.

        Dialect-agnostic (#719 phase 2b / #720 phase 3). The core dialect seams
        are the state identifier (``_state_table_ident``), the pre-provisioning
        probe (``_state_table_exists``), the DDL (``_create_state_table``), and the
        ``Composed``/``str`` binding of the state statements (``_state_sql``).
        The target DELETE reuses ``_build_mirror_delete`` in its
        ``negate=False`` ("delete exactly these keys") form.

        ``mirror.scope`` + ``strategy: tracked`` (#694 part 1): prunes both
        the state *read* (the diff only ever considers previously-tracked
        keys whose scope is one this run actually observed) and the state
        *rewrite* (a scope this run never touched keeps its previously
        tracked keys untouched). Scope values come from ``key_json``
        positionally — validated as a subset of ``upsert_key`` by
        ``_validate_mirror_scope`` — so no new state-table column and no
        migration story for tables ``CREATE TABLE IF NOT EXISTS`` already
        created before #694.

        SQL-side diff (#694 part 2): the v0.7.10 implementation SELECTed
        every tracked key for this sync into Python and diffed it against
        ``current`` with a Python set — fine at hundreds of keys, but it
        means a state table with millions of rows gets read into memory in
        full just to compute a diff that's typically tiny (most runs only
        change a handful of rows). This version stages ``current`` into a
        scratch table and lets the database compute ``previous - current``
        via ``NOT EXISTS`` — only the (small) diff ever reaches Python **for
        unscoped tracked mirror**. The old "read every untouched row so it
        can be reinserted unchanged" step for the scope-preserved rows is
        gone too: since untouched rows are simply never selected as part of
        the diff, not touching them at all has the same effect as reading
        and reinserting them unchanged, without ever having to.

        Caveat for ``mirror.scope`` + ``strategy: tracked``: the diff query
        below filters only by ``sync_name``, not by scope (scope isn't a
        separate state-table column — see above), so when ``current``
        covers one scope out of many historically-tracked ones, the SQL
        diff's result is close to the *entire* previous state rather than a
        small diff. The final ``to_delete`` set is still correct (scope
        membership and current-run membership are independent, so filtering
        the diff by scope in Python afterward is equivalent to filtering
        the full previous set by scope first) — this is a missed
        performance win for the scoped case, not a correctness bug. Tracked
        as #890.
        """
        import logging

        from drt.destinations._mirror_state import (
            SCOPE_BACKFILL_PER_RUN,
            STATE_TABLE,
            decode_key,
            key_hash,
            key_json,
            scope_key_json,
            scope_spec_json,
        )

        sync_name = sync_options._sync_name or config.table
        current = list({tuple(k) for k in self._mirror_keys or []})
        upsert_cols = config.upsert_key
        state_ident, state_scope, state_raw = self._state_table_ident(config)

        scope_cols = sync_options.mirror.scope if sync_options.mirror is not None else None
        scope_positions = [upsert_cols.index(c) for c in scope_cols] if scope_cols else None
        observed_scopes = set(self._mirror_scopes or set()) if scope_positions else None

        conn = self._dialect_connect(config, getattr(sync_options, "_query_tags", None))
        with self._guard_preserving_connection(conn):
            cur = _tagged_cursor(conn.cursor(), sync_options)
            # Pre-provisioning (#695): check existence before issuing DDL so a
            # locked-down destination user (no CREATE privilege) can run against
            # a state table an admin created ahead of time. Only CREATE when the
            # table is genuinely absent — the IF NOT EXISTS guard stays for the
            # concurrent-first-run race.
            fresh_table = not self._state_table_exists(cur, state_scope, state_raw)
            if fresh_table:
                self._create_state_table(cur, state_ident)
            if self._delete_guards_enabled(sync_options):
                self._ensure_runtime_guard_transactionality(
                    cur,
                    [
                        (config.table, "target table"),
                        (state_raw, "tracked-state table"),
                    ],
                )

            # #890: the scope columns let the diff be filtered server-side.
            # Only ever probed for a scoped run — an unscoped sync has nothing
            # to gain and must not pay a probe, let alone DDL, for it.
            scope_spec = scope_spec_json(list(scope_cols)) if scope_cols else None
            scope_sql = False
            if scope_positions is not None:
                if fresh_table:
                    scope_sql = True  # created with the columns
                elif self._state_scope_columns_exist(cur, state_scope, state_raw):
                    scope_sql = True
                else:
                    # A state table from before #890. Adding the columns is
                    # metadata-only, but the privilege to do it is not
                    # guaranteed (#695) — so the dialect hook handles the
                    # refusal and simply leaves the run on the Python-only
                    # filter, permanently and without an error. Transactional
                    # dialects use a savepoint; Snowflake autocommits.
                    if self._try_add_state_scope_columns(cur, state_ident):
                        scope_sql = True

            # Baseline check (#694 part 2): a cheap existence probe, never a
            # full read — the only thing this needs to know is "has this sync
            # ever tracked anything at all", to tell a genuine first run
            # (WARN) apart from a run that's simply the first to touch this
            # particular scope (silent — see below).
            cur.execute(
                self._state_sql("SELECT 1 FROM {} WHERE sync_name = %s LIMIT 1", state_ident),
                self._state_params(sync_name),
            )
            previous_exists = cur.fetchone() is not None

            # `TEMPORARY` (not `TEMP`) is the one spelling both Postgres and
            # MySQL accept — session-scoped on both, so no manual DROP is
            # strictly required, but one is issued anyway for clarity and to
            # keep the connection reusable if pooling is ever introduced.
            # Unqualified/unquoted: DIFF_STAGING_TABLE is a fixed constant,
            # never user-configured, so it needs no Composable-safe quoting
            # the way `state_ident` (schema-qualified from `config.table`)
            # does.
            existing_key_hashes: set[str] = set()
            staging_available, diff_table = self._stage_mirror_keys(
                cur,
                config,
                [(key_hash(k), key_json(k)) for k in current],
            )
            guard_baseline: int | None = None
            previous: list[Any] = []

            # #890: narrow `previous` to the observed scopes *in SQL* when the
            # columns are available. Three branches, and the first two are what
            # keep this a purely *coarse* filter — every row they let through is
            # re-checked exactly by the Python filter below:
            #   scope_key IS NULL   → written before the columns existed
            #   scope_spec <> ...   → written under a different `mirror.scope`,
            #                         so its frozen scope_key means nothing here
            # Without the second branch, editing `mirror.scope` would strand
            # every previously written row: no observed scope matches its stale
            # scope_key, so it drops out of the diff and stops being a deletion
            # candidate silently and forever.
            if staging_available:
                projection = (
                    "s.key_hash, s.key_json, s.scope_key" if scope_sql else "s.key_hash, s.key_json"
                )
                diff_sql = (
                    f"SELECT {projection} FROM {{}} s WHERE s.sync_name = %s "
                    f"AND NOT EXISTS (SELECT 1 FROM {diff_table} c "
                    "WHERE c.key_hash = s.key_hash)"
                )
                diff_params = self._state_params(sync_name)
                if scope_sql and observed_scopes:
                    observed_json = sorted(key_json(sc) for sc in observed_scopes)
                    placeholders = ", ".join(["%s"] * len(observed_json))
                    diff_sql += (
                        " AND (s.scope_key IS NULL OR s.scope_spec <> %s "
                        f"OR s.scope_key IN ({placeholders}))"
                    )
                    diff_params = self._state_params(sync_name, scope_spec, *observed_json)
                if self._delete_guards_enabled(sync_options):
                    baseline_sql = "SELECT COUNT(*) FROM {} s WHERE s.sync_name = %s"
                    baseline_params = self._state_params(sync_name)
                    if scope_sql and observed_scopes:
                        baseline_sql += (
                            " AND (s.scope_key IS NULL OR s.scope_spec <> %s "
                            f"OR s.scope_key IN ({placeholders}))"
                        )
                        baseline_params = self._state_params(sync_name, scope_spec, *observed_json)
                    cur.execute(self._state_sql(baseline_sql, state_ident), baseline_params)
                    guard_baseline = int(cur.fetchone()[0])
                cur.execute(self._state_sql(diff_sql, state_ident), diff_params)
                fetched = cur.fetchall()
            else:
                projection = "key_hash, key_json, scope_key" if scope_sql else "key_hash, key_json"
                cur.execute(
                    self._state_sql(
                        f"SELECT {projection} FROM {{}} WHERE sync_name = %s",
                        state_ident,
                    ),
                    self._state_params(sync_name),
                )
                previous = cur.fetchall()
                existing_key_hashes = {row[0] for row in previous}
                current_key_hashes = {key_hash(k) for k in current}
                fetched = [row for row in previous if row[0] not in current_key_hashes]
            stale_scope = [(h, kj) for h, kj, sk in fetched if sk is None] if scope_sql else []
            raw_diff = [row[:2] for row in fetched]

            # Scope-filtering the (small) diff after the SQL-side subtraction
            # is equivalent to filtering `previous` by scope *before*
            # diffing (the #694 part 1 approach): scope membership doesn't
            # depend on `current`, and `current`-membership doesn't depend on
            # scope, so `(previous ∩ scope) - current == (previous - current)
            # ∩ scope`. This is what lets the scope check stay in Python
            # without ever materialising `previous` — it now only ever sees
            # the rows that are actually about to be deleted.
            if scope_positions is not None and observed_scopes is not None:
                to_delete = [
                    decode_key(kj)
                    for _h, kj in raw_diff
                    if tuple(decode_key(kj)[p] for p in scope_positions) in observed_scopes
                ]
            else:
                to_delete = [decode_key(kj) for _h, kj in raw_diff]

            guard_baseline_exact = guard_baseline
            if self._delete_guards_enabled(sync_options):
                baseline = guard_baseline_exact
                if stale_scope and scope_positions is not None:
                    # The SQL predicate deliberately admits legacy rows whose
                    # stored scope is unknown. Their delete count is exact
                    # after the Python filter above, but an exact denominator
                    # cannot be recovered without materialising every legacy
                    # row. Leave it unavailable so percentage guards fail
                    # closed instead of dividing by an inflated denominator.
                    baseline = None
                if baseline is None:
                    # Temporary-table privilege fallback already materialises
                    # this sync's prior state for the existing diff path. It
                    # can therefore compute the scoped denominator exactly.
                    if previous:
                        if scope_positions is not None and observed_scopes is not None:
                            baseline = sum(
                                tuple(decode_key(row[1])[p] for p in scope_positions)
                                in observed_scopes
                                for row in previous
                            )
                        else:
                            baseline = len(previous)
                guard_baseline_exact = baseline

            # #890 backfill. Rows tracked before the scope columns existed are
            # never rewritten by the state pass — #694 part 2 deliberately
            # leaves an already-tracked row alone, which is what makes the diff
            # cheap — so without this they would keep their NULL scope forever
            # and keep falling through to the Python filter. On an upgraded
            # state table that means the optimisation never engages at all.
            #
            # The rows are already here: fetched, decoded, and their scope
            # already computed for the filter above. Healing them costs one
            # UPDATE. Capped per run because the expand/contract guidance is to
            # backfill in batches rather than in one pass inside the hot path,
            # and a sync run is the hot path — the table converges over a few
            # runs instead of one run paying for the whole history.
            #
            # Rows about to be deleted are skipped: writing a scope onto a row
            # that goes away two statements later is pure waste.
            heal: list[tuple[str, str]] = []
            if stale_scope and scope_positions is not None:
                doomed = {key_hash(k) for k in to_delete}
                heal = [(h, kj) for h, kj in stale_scope if h not in doomed][
                    :SCOPE_BACKFILL_PER_RUN
                ]

            if to_delete:
                stmt, params = self._build_mirror_delete(
                    self._mirror_table_ident(config),
                    upsert_cols,
                    to_delete,
                    None,
                    None,
                    negate=False,
                )
                if self._delete_guards_enabled(sync_options):
                    try:
                        self._begin_guarded_delete(cur)
                        cur.execute(stmt, params)
                        self._enforce_delete_guards(
                            sync_options,
                            deletes=self._affected_rows(cur),
                            baseline=guard_baseline_exact,
                        )
                    except BaseException as delete_error:  # noqa: BLE001 — roll back, then re-raise
                        self._end_guarded_delete()
                        _rollback_after_guard(conn, delete_error)
                else:
                    cur.execute(stmt, params)
            elif not previous_exists:
                # No prior state at all for this sync (never run, or lost
                # state) — baseline. Prior state existing for *other* scopes
                # only (previous_exists True, to_delete empty) is not a
                # baseline situation — it's simply the first run to touch
                # this particular scope, and needs no warning.
                logging.getLogger(__name__).warning(
                    "tracked mirror: no prior state for sync %r in %s — "
                    "baselining this run's %d key(s); no deletes this run.",
                    sync_name,
                    STATE_TABLE,
                    len(current),
                )

            # State healing and the tracked-state rewrite deliberately begin
            # only after the authoritative affected-row guard has passed. On
            # PostgreSQL and InnoDB they commit atomically with the target
            # DELETE; a refusal rolls the target DELETE back first.
            if heal:
                assert scope_positions is not None
                cur.executemany(
                    self._state_sql(
                        "UPDATE {} SET scope_spec = %s, scope_key = %s "
                        "WHERE sync_name = %s AND key_hash = %s",
                        state_ident,
                    ),
                    [
                        (
                            scope_spec,
                            scope_key_json(decode_key(kj), scope_positions),
                            sync_name,
                            h,
                        )
                        for h, kj in heal
                    ],
                )

            # Rewrite this sync's state: remove exactly the stale rows just
            # identified, add exactly the current keys that weren't already
            # tracked. A row whose key_hash is already present never needs
            # touching — key_hash is a pure function of key_json, so a
            # matching hash guarantees the stored key_json is already
            # correct. Untouched rows (other scopes, other syncs' keys under
            # the same sync_name — there are none, but also rows under
            # scopes this run never observed) are simply never selected by
            # either step, which is the #694 part 2 replacement for
            # `preserved`: not reading and not touching a row is equivalent
            # to reading it and reinserting it unchanged.
            if to_delete:
                cur.executemany(
                    self._state_sql(
                        "DELETE FROM {} WHERE sync_name = %s AND key_hash = %s",
                        state_ident,
                    ),
                    [(sync_name, key_hash(k)) for k in to_delete],
                )
            if staging_available:
                cur.execute(
                    self._state_sql(
                        "SELECT c.key_hash, c.key_json FROM "
                        f"{diff_table} c WHERE NOT EXISTS "
                        "(SELECT 1 FROM {} s WHERE s.sync_name = %s "
                        "AND s.key_hash = c.key_hash)",
                        state_ident,
                    ),
                    self._state_params(sync_name),
                )
                to_insert = cur.fetchall()
            else:
                to_insert = [
                    (key_hash(k), key_json(k))
                    for k in current
                    if key_hash(k) not in existing_key_hashes
                ]
            if to_insert and scope_sql and scope_positions is not None:
                cur.executemany(
                    self._state_sql(
                        "INSERT INTO {} (sync_name, key_hash, key_json, scope_spec, scope_key) "
                        "VALUES (%s, %s, %s, %s, %s)",
                        state_ident,
                    ),
                    [
                        (
                            sync_name,
                            h,
                            kj,
                            scope_spec,
                            scope_key_json(decode_key(kj), scope_positions),
                        )
                        for h, kj in to_insert
                    ],
                )
            elif to_insert:
                # Unscoped sync, or scope columns unavailable — the columns stay
                # NULL, which the predicate above always lets through.
                cur.executemany(
                    self._state_sql(
                        "INSERT INTO {} (sync_name, key_hash, key_json) VALUES (%s, %s, %s)",
                        state_ident,
                    ),
                    [(sync_name, h, kj) for h, kj in to_insert],
                )
            if staging_available:
                cur.execute(f"DROP TABLE {diff_table}")
            self._commit_mirror(conn)

        return SyncResult()
