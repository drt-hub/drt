"""Record-level diff for ``drt run --dry-run --diff`` (#413).

For queryable destinations (Postgres / MySQL / Snowflake / ClickHouse /
Databricks), computes a
true add/update/delete diff between the extracted source records and the
current destination state, keyed on ``upsert_key``.

For non-queryable destinations (REST API, Slack, HubSpot, etc.), falls
back to "sample mode" — shows the first ``limit`` records that would
be sent. Same flag, different depth.

Out of scope (tracked separately):
- API-based diff for upsert-keyed SaaS destinations (#472)
"""

from __future__ import annotations

import datetime as dt
import math
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from drt.config.models import (
    BigQueryDestinationConfig,
    ClickHouseDestinationConfig,
    DestinationConfig,
    DuckDBDestinationConfig,
    PostgresDestinationConfig,
    SQLServerDestinationConfig,
    SyncOptions,
)
from drt.config.sync_options import ApiReadsConfig
from drt.destinations._mirror_state import decode_key, diff_keys
from drt.destinations.duckdb_types import (
    decimal_parts,
    decimal_plain,
    decimal_quantize,
    duckdb_diff_kind,
    nested_type_contains_unsupported_scalar,
    value_fits,
)
from drt.destinations.query import (
    DuckDBReadBackUnavailable,
    fetch_all_keys,
    fetch_rows,
    fetch_rows_by_keys,
    fetch_tracked_state,
    get_table_name,
    is_queryable,
    supports_keyed_readback,
    validate_read_back_keys,
)


class _ResetToDestinationDefault:
    """Sentinel for a replace-mode column whose destination default is unknown.

    A record that omits a column during ``sync.mode: replace`` rebuilds that
    row from the source record. The resulting value is the destination's
    actual default, which the diff engine does not introspect; it is not
    necessarily ``None``.
    """

    def __repr__(self) -> str:
        return "<default>"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _ResetToDestinationDefault)

    def __hash__(self) -> int:
        return hash(_ResetToDestinationDefault)


RESET_TO_DESTINATION_DEFAULT = _ResetToDestinationDefault()


def _values_equal(left: Any, right: Any) -> bool:
    """Compare values as DuckDB does for ordinary scalar diff fields."""
    if isinstance(left, float) and isinstance(right, float):
        if math.isnan(left) and math.isnan(right):
            return True
    return bool(left == right)


def normalize_diff_fields(value: str | list[str] | None) -> list[str] | None:
    """Normalize the positive, comma-separated ``--diff-fields`` list.

    The option is intentionally an invocation-only display setting.  It does
    not alter the row comparison, and there is no negated form: a leading
    ``-`` or ``!`` is rejected rather than being interpreted as a second
    selector language.
    """
    if value is None:
        return None
    raw_fields = value.split(",") if isinstance(value, str) else value
    fields: list[str] = []
    seen: set[str] = set()
    for raw_field in raw_fields:
        field_name = raw_field.strip()
        if not field_name or field_name.startswith(("-", "!")):
            raise ValueError(
                "--diff-fields must be a comma-separated list of positive field names."
            )
        normalized = field_name.casefold()
        if normalized not in seen:
            seen.add(normalized)
            fields.append(field_name)
    if not fields:
        raise ValueError("--diff-fields must contain at least one field name.")
    return fields


def _validate_diff_fields(
    records: list[dict[str, Any]],
    diff_fields: list[str] | None,
    key_columns: list[str] | None,
) -> list[str] | None:
    """Validate display fields without putting row values into the error."""
    if diff_fields is None:
        return None
    available: list[str] = []
    seen: set[str] = set()
    for column in [*(key_columns or []), *(column for row in records for column in row)]:
        normalized = column.casefold()
        if normalized not in seen:
            seen.add(normalized)
            available.append(column)
    by_normalized = {column.casefold(): column for column in available}
    unknown = [field for field in diff_fields if field.casefold() not in by_normalized]
    if unknown:
        available_text = ", ".join(available) if available else "(none)"
        raise ValueError(
            "Unknown --diff-fields field(s): "
            f"{', '.join(unknown)}. Available columns: {available_text}."
        )
    return [by_normalized[field.casefold()] for field in diff_fields]


@dataclass
class DiffResult:
    """Result of a record-level diff between source records and destination state.

    For queryable destinations, ``added`` / ``updated`` / ``replaced`` /
    ``inserted`` / ``deleted`` reflect the real write shape. ``added`` is a
    new key from an upsert-style write; ``inserted`` is an append-only physical
    insert, even when its key already exists. For non-queryable destinations,
    only ``sample`` is populated (with ``supported=False`` and
    ``fallback_reason`` set).

    ``deleted`` rows carry full destination columns in ``replace`` mode; for both
    mirror previews (#693) they carry the ``upsert_key`` columns only, since those
    previews read keys rather than rows.

    ``delete_reason`` names *why* those rows go away, because the cases are not
    equally alarming — nor equally cheap to find out:

    - ``"replace"`` — rows vanish as a side effect of rebuilding the table.
    - ``"mirror"`` — the tracked strategy's explicit DELETEs, computed from
      drt's own state table, from a table the destination otherwise keeps.
    - ``"mirror_scan"`` — the destination strategy's explicit DELETEs. Same
      blast radius as ``"mirror"``, but establishing it required an *extra read
      of the destination's key set*, which the tracked preview never pays for.
      Naming it separately keeps that cost visible in both renderers instead of
      hiding a per-preview round trip behind an identical label.

    It stays ``None`` when nothing would be deleted.

    ``destination_keys_scanned`` records the extra key-only read needed by a
    destination-strategy mirror preview.  This is separate from
    ``total_destination_rows``: append-only writes do not fetch matching target
    rows, but their mirror delete preview can still scan target keys.  It remains
    true when that scan finds no deletion candidates, so the cost is not hidden.

    ``delete_preview_unavailable_reason`` is set when a mirror delete read
    fails. This is deliberately separate from ``deleted=[]``: the latter means
    the read succeeded and found no rows to remove, while the former means the
    add/update diff is still valid but the DELETE set is unknown.

    Lists are bounded by the ``limit`` parameter passed to :func:`compute_diff`;
    ``truncated`` is set when at least one list was capped.
    """

    # True-diff fields (queryable destinations)
    added: list[dict[str, Any]] = field(default_factory=list)
    updated: list[tuple[dict[str, Any], dict[str, Any]]] = field(default_factory=list)
    deleted: list[dict[str, Any]] = field(default_factory=list)
    # Kept after the legacy lists so existing positional constructors retain
    # their original ``added, updated, deleted`` ordering.
    replaced: list[tuple[dict[str, Any], dict[str, Any]]] = field(default_factory=list)
    inserted: list[dict[str, Any]] = field(default_factory=list)

    # Fallback fields (non-queryable destinations)
    sample: list[dict[str, Any]] = field(default_factory=list)

    # Metadata
    total_source_rows: int = 0
    # ``None`` means append-only rows did not need a matching-row read.  Their
    # mirror delete preview may still do a separate key-only scan below.
    total_destination_rows: int | None = 0
    truncated: bool = False
    supported: bool = True
    fallback_reason: str | None = None
    # Provenance of ``deleted``: "replace" | "mirror" | None (#693).
    # Defaults to None so pre-existing callers keep the legacy rendering.
    delete_reason: str | None = None
    delete_preview_unavailable_reason: str | None = None
    # A replace write rebuilds each existing row from its source record.
    # Omitted fields are therefore resets, unlike a partial update.
    writes_full_row: bool = False
    # Kept last so existing positional ``DiffResult`` constructors retain their
    # field ordering.  See the class docstring for why this can be true while
    # ``total_destination_rows`` remains ``None``.
    destination_keys_scanned: bool = False
    # How many rows the delete pass looked at: the denominator for a delete
    # percentage (#1218). ``None`` when the strategy cannot report it.
    delete_baseline: int | None = None
    # Vendor read calls a plan spent reading the destination through
    # ``KeyedReadDestination`` (#472, ADR 0018): ``{"calls": n, "rows": n}``.
    # ``None`` for every destination that is read another way.
    api_reads: dict[str, int] | None = None
    # Values a ``write_policy: fill_empty`` run keeps because the destination already holds
    # one (#1238): counted, never written, and left out of ``updated``.
    kept_values: int = 0
    # Resolved catalog spelling for case-insensitive DuckDB keys. Plan entry
    # keys must use the same spelling as the destination read-back.
    resolved_key_columns: list[str] | None = None
    # Positive display projection requested for this invocation. Comparison
    # always uses the complete source/destination rows above.
    display_fields: list[str] | None = None

    @staticmethod
    def changed_fields(
        old: dict[str, Any], new: dict[str, Any], *, include_removed: bool = False
    ) -> dict[str, tuple[Any, Any]]:
        """Return the columns that differ between *old* and *new* as
        ``{col: (old_value, new_value)}``. Equal columns are omitted.

        Used by the renderer to show ``score: 0.5 → 0.95`` rather than
        every column on every updated row.

        The default compares the source record's own keys only. In a partial
        update, a target column omitted by this record remains untouched even
        when another heterogeneous batch record caused it to be fetched.
        Replace mode passes ``include_removed=True`` because it rebuilds the
        whole row and an omitted target column resets to its destination
        default.
        """
        changed = {
            col: (old.get(col), new[col])
            for col in new
            if not _values_equal(old.get(col), new[col])
        }
        if include_removed:
            for col in old:
                if col not in new:
                    changed[col] = (old[col], RESET_TO_DESTINATION_DEFAULT)
        return changed


def _is_empty(value: Any) -> bool:
    """Empty for ``write_policy: fill_empty``: NULL, ``''`` or only spaces.

    Mirrors the SQL (``IS NULL OR btrim(col::text) = ''`` / ``TRIM(CAST(col AS CHAR)) = ''``):
    spaces only, so a CHAR(n) column's padding is irrelevant and a tab or a newline is a
    value. A non-text value (a number, ``False``) is never empty.
    """
    return value is None or (isinstance(value, str) and value.strip(" ") == "")


def _writes_full_row(config: DestinationConfig, sync_options: SyncOptions) -> bool:
    """Whether a matched record is rebuilt from source fields alone.

    Append-only writes intentionally do not qualify: they create a separate
    physical row (or fail a uniqueness constraint), not reset an existing row.
    """
    del config
    return sync_options.mode == "replace"


def _resolve_key_columns(
    row: dict[str, Any], key_columns: list[str], *, case_insensitive: bool
) -> list[str]:
    """Resolve a row's key names once and reject case-folding collisions."""
    if not case_insensitive:
        return key_columns
    resolved: list[str] = []
    for key in key_columns:
        matches = [name for name in row if name.lower() == key.lower()]
        if len(matches) > 1:
            raise ValueError(
                f"destination.upsert_key column {key!r} is ambiguous after "
                "case-insensitive matching in row columns "
                f"{matches!r}; use one casing only."
            )
        resolved.append(matches[0] if matches else key)
    return resolved


def _normalize_key_names(
    records: list[dict[str, Any]],
    source_key_columns: list[list[str]],
    destination_key_columns: list[str],
) -> list[dict[str, Any]]:
    """Use destination key spelling in records emitted by the diff."""
    normalized: list[dict[str, Any]] = []
    for record, source_columns in zip(records, source_key_columns):
        if source_columns == destination_key_columns:
            normalized.append(record)
            continue
        row = dict(record)
        for source_column, destination_column in zip(source_columns, destination_key_columns):
            if source_column != destination_column and source_column in row:
                row[destination_column] = row.pop(source_column)
        normalized.append(row)
    return normalized


def _dedupe_case_insensitive(columns: list[str]) -> list[str]:
    """Keep one projection column for each case-insensitive identifier."""
    seen: set[str] = set()
    deduped: list[str] = []
    for column in columns:
        normalized = column.lower()
        if normalized not in seen:
            seen.add(normalized)
            deduped.append(column)
    return deduped


def _case_colliding_non_key_columns(
    records: list[dict[str, Any]], key_columns: list[str]
) -> list[tuple[str, ...]]:
    """Find source field spellings that collapse in a case-insensitive target.

    The union is intentionally built across all records. Source batches may
    have heterogeneous optional fields, so ``name`` in one row and ``Name`` in
    another still produce an ambiguous projection and can make the second row
    look updated when its value is unchanged.
    """
    key_names = {column.casefold() for column in key_columns}
    spellings: dict[str, set[str]] = {}
    for record in records:
        for column in record:
            normalized = column.casefold()
            if normalized in key_names:
                continue
            spellings.setdefault(normalized, set()).add(column)
    return sorted(
        (tuple(sorted(names)) for names in spellings.values() if len(names) > 1),
        key=lambda names: tuple(name.casefold() for name in names),
    )


def _align_case_insensitive(old: dict[str, Any], new: dict[str, Any]) -> dict[str, Any]:
    """Align destination field names with source names for comparison."""
    aligned: dict[str, Any] = {}
    used: set[str] = set()
    for column in new:
        matches = [name for name in old if name.lower() == column.lower()]
        if len(matches) > 1:
            raise ValueError(
                f"destination columns are ambiguous after case-insensitive matching: {matches}"
            )
        if matches:
            aligned[column] = old[matches[0]]
            used.add(matches[0])
    aligned.update({column: value for column, value in old.items() if column not in used})
    return aligned


def _changed_fields_for_config(
    config: DestinationConfig,
    old: dict[str, Any],
    new: dict[str, Any],
    *,
    column_types: dict[str, str] | None = None,
    include_removed: bool = False,
) -> dict[str, tuple[Any, Any]]:
    """Compare rows using the destination's exact Python representation."""
    if isinstance(config, DuckDBDestinationConfig):
        old = _align_case_insensitive(old, new)
        column_types = {name.lower(): type_name for name, type_name in (column_types or {}).items()}
        old = {
            column: _duckdb_compare_value(value, column_types[column.lower()])
            if column.lower() in column_types
            else value
            for column, value in old.items()
        }
        new = {
            column: _duckdb_compare_value(value, column_types[column.lower()])
            if column.lower() in column_types
            else value
            for column, value in new.items()
        }
    return DiffResult.changed_fields(old, new, include_removed=include_removed)


def _validate_duckdb_update_only_records(
    config: DestinationConfig,
    records: list[dict[str, Any]],
    match_policy: str,
    upsert_key: list[str] | None,
) -> None:
    """Match DuckDB's update-only write-shape validation before diffing."""
    if not isinstance(config, DuckDBDestinationConfig) or match_policy != "update_only":
        return
    key_names = {column.casefold() for column in upsert_key or []}
    if any(
        record
        and key_names.issubset({column.casefold() for column in record})
        and not any(column.casefold() not in key_names for column in record)
        for record in records
    ):
        raise ValueError(
            "sync.match_policy: update_only needs at least one non-key "
            "column to update, but every column is in upsert_key."
        )


def _duckdb_diff_kind(column_type: str) -> str | None:
    """Return the exact-comparison family for a DuckDB type, if supported."""
    return duckdb_diff_kind(column_type)


_DUCKDB_EXACT_DIFF_MESSAGE = (
    "DuckDB diff is unavailable for this column: exact round-trip comparison supports "
    "integer, DECIMAL, DOUBLE, exact REAL, VARCHAR/ENUM, BOOLEAN, DATE, TIME, UUID, BLOB, "
    "naive TIMESTAMP, and TIMESTAMPTZ instants; "
    "type coercion is not attempted"
)


def _duckdb_type_for(column_types: dict[str, str], column: str) -> str | None:
    """Find a catalog type without changing the destination's column spelling."""
    return next(
        (type_name for name, type_name in column_types.items() if name.lower() == column.lower()),
        None,
    )


def _duckdb_decimal_scale(column_type: str) -> int | None:
    parts = decimal_parts(column_type)
    return parts[1] if parts is not None else None


def _duckdb_compare_value(value: Any, column_type: str) -> Any:
    """Normalize only representations proven by the real DuckDB round-trip tests."""
    kind = _duckdb_diff_kind(column_type)
    if kind == "decimal":
        if _duckdb_decimal_scale(column_type) is not None and type(value) is Decimal:
            return decimal_quantize(value, column_type)
    if kind == "timestamptz" and isinstance(value, dt.datetime) and value.tzinfo is not None:
        return value.astimezone(dt.timezone.utc)
    return value


def _duckdb_source_value_error(
    records: list[dict[str, Any]],
    column_types: dict[str, str],
    column_type_objects: dict[str, Any] | None = None,
) -> str | None:
    """Reject source values that DuckDB would cast instead of round-tripping."""
    for record in records:
        for column, value in record.items():
            column_type = _duckdb_type_for(column_types, column)
            if column_type is None:
                return f"{_DUCKDB_EXACT_DIFF_MESSAGE}; column {column!r} has unknown type"
            type_object = next(
                (
                    type_object
                    for name, type_object in (column_type_objects or {}).items()
                    if name.lower() == column.lower()
                ),
                None,
            )
            reason = value_fits(type_object or column_type, value)
            if reason is not None:
                return (
                    f"{_DUCKDB_EXACT_DIFF_MESSAGE}; source column {column!r} has value type "
                    f"{type(value).__name__}, which is not an exact {column_type} round-trip: "
                    f"{reason}"
                )
    return None


def _duckdb_unsupported_type_error(
    column_types: dict[str, str],
    column_type_objects: dict[str, Any] | None = None,
    records: list[dict[str, Any]] | None = None,
) -> str | None:
    """Return a clear unavailable reason for the first non-exact target type."""
    for column, column_type in column_types.items():
        if records is not None and all(
            next((value for name, value in record.items() if name.lower() == column.lower()), None)
            is None
            for record in records
        ):
            continue
        type_object = (column_type_objects or {}).get(column)
        if type_object is not None and nested_type_contains_unsupported_scalar(type_object):
            return (
                f"{_DUCKDB_EXACT_DIFF_MESSAGE}; column {column!r} has nested type "
                f"{column_type}; nested DECIMAL/temporal values are not supported yet"
            )
        if _duckdb_diff_kind(column_type) is None:
            return f"{_DUCKDB_EXACT_DIFF_MESSAGE}; column {column!r} has type {column_type}"
    return None


def _duckdb_key(
    record: dict[str, Any], key_columns: list[str], column_types: dict[str, str]
) -> tuple[Any, ...]:
    values: list[Any] = []
    for column in key_columns:
        value = record.get(column)
        column_type = _duckdb_type_for(column_types, column)
        if column_type is not None:
            value = _duckdb_compare_value(value, column_type)
        elif type(value) is Decimal:
            # The keyed read happens before DuckDB returns catalog metadata.
            # Expand exponent notation so the adapter cannot bind 1E+2 as 1.
            value = decimal_plain(value)
        values.append(value)
    return tuple(values)


def _full_scan_relation(config: DestinationConfig, table: str) -> str:
    """Render a diff full-scan relation with the destination's write semantics."""
    if isinstance(config, PostgresDestinationConfig):
        from drt.destinations.postgres import _quote_qualified

        return _quote_qualified(table)
    if isinstance(config, SQLServerDestinationConfig):
        from drt.destinations.sql_utils import bracket_quote_ident

        return bracket_quote_ident(table if "." in table else f"{config.schema_}.{table}")
    return table


def _is_append_only(config: DestinationConfig, sync_options: SyncOptions) -> bool:
    """Whether this run physically appends records without matching target rows."""
    if sync_options.mode == "replace":
        return False
    if isinstance(config, ClickHouseDestinationConfig):
        return True
    # Snowflake and Databricks force MERGE for sync.mode: mirror even when
    # their destination config says mode: insert.
    return sync_options.mode != "mirror" and getattr(config, "mode", None) == "insert"


def _is_tracked_mirror(sync_options: SyncOptions) -> bool:
    """True for ``mode: mirror`` with ``mirror.strategy: tracked`` (#686).

    Previewable from drt's own state table, without touching the target rows.
    """
    return (
        sync_options.mode == "mirror"
        and sync_options.mirror is not None
        and sync_options.mirror.strategy == "tracked"
    )


def _is_destination_mirror(sync_options: SyncOptions) -> bool:
    """True for ``mode: mirror`` on the ``destination`` strategy (#340).

    That is the default: an omitted ``mirror:`` block, or an explicit
    ``strategy: destination``. ``mirror.scope`` (#687) is *not* a third strategy —
    it narrows this same path — so it is deliberately not part of the predicate.
    """
    return sync_options.mode == "mirror" and (
        sync_options.mirror is None or sync_options.mirror.strategy == "destination"
    )


def _is_diff_mirror(sync_options: SyncOptions) -> bool:
    """True for ``mode: mirror`` with ``mirror.strategy: diff`` (#1110).

    Previewable directly from ``sync_options._diff_removed_keys`` — no
    destination read needed at all, unlike ``tracked``/``destination``: the
    engine's ``incremental_strategy: diff`` extraction already computed the
    exact removed-key set before this function ever runs (see
    ``drt/engine/sync.py``), for both real and dry runs alike.
    """
    return (
        sync_options.mode == "mirror"
        and sync_options.mirror is not None
        and sync_options.mirror.strategy == "diff"
    )


def _observed_scopes(records: list[dict[str, Any]], scope_cols: list[str]) -> list[tuple[Any, ...]]:
    """The distinct ``mirror.scope`` value tuples these records would produce.

    Recomputed from the source records rather than read from
    ``BaseSqlDestination._mirror_scopes``: that set is accumulated inside
    ``_accumulate_mirror_state`` during ``load()``, and a dry run never calls
    ``load()``, so it would be empty here — which reads as "no scope observed"
    and would silently drop the scope narrowing. The derivation below is the same
    one ``_accumulate_mirror_state`` uses (``record.get(c)`` per scope column, so
    a missing column contributes ``None``); the real run rejects a missing scope
    column earlier via ``_validate_mirror_scope``.

    Deduped like the real path's ``set``, since the values only feed an ``IN``.
    """
    return list({tuple(record.get(c) for c in scope_cols) for record in records})


def _preview_destination_mirror_deletes(
    config: DestinationConfig,
    sync_options: SyncOptions,
    upsert_key: list[str],
    source_keys: set[tuple[Any, ...]],
    records: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], str | None, int | None]:
    """Read-only preview of the rows destination-strategy mirror would DELETE.

    The real pass is ``_build_mirror_delete(..., negate=True)``: "DELETE the rows
    whose key the source did not produce", optionally prefixed with a scope
    clause. So the preview reads the destination's key set (narrowed by the same
    scope clause) and returns ``dest_keys - source_keys`` as key-column dicts.

    This is the one strategy that costs an extra destination round trip — the
    ``NOT IN`` complement is invisible to #470's keyed fetch by construction — and
    that cost is surfaced to the user as ``delete_reason="mirror_scan"``.

    Rows are key-only for the same reason as the tracked preview: only keys are
    read, and re-reading full rows for a preview would cost a second scan.

    Any failure keeps the add/update comparison usable but returns an explicit
    unavailable reason. It must not collapse to a successful zero-delete
    preview: those two outcomes drive different deployment decisions.

    ClickHouse keys are compared as their string forms (caught in review,
    #1060, then narrowed to ClickHouse-only after a second review pass
    caught the first version comparing every dialect this way): the real
    ClickHouse DELETE (``_build_mirror_delete``) does the same on both the
    destination column and the bound source keys, via ``toString()`` — a
    typed column (e.g. UUID) fetched raw would otherwise compare unequal to
    the source's plain value and misreport a live row as a preview
    deletion. Coercing every dialect this way is wrong, not just
    unnecessary: a destination ``Decimal('1.00')`` and a source int ``1``
    are the same row under every other dialect's native comparison, but
    ``"1.00" != "1"`` as strings — that would have created a false
    deletion on a currently-correct path.
    """
    scope_cols = sync_options.mirror.scope if sync_options.mirror else None
    scopes = _observed_scopes(records, scope_cols) if scope_cols else None
    try:
        dest_keys = fetch_all_keys(config, upsert_key, scope_cols, scopes)
    except Exception as error:
        return [], f"{type(error).__name__}: {error}", None
    if isinstance(config, ClickHouseDestinationConfig):
        comparison_keys = {tuple(str(v) for v in key) for key in source_keys}

        def _normalize(key: tuple[Any, ...]) -> tuple[Any, ...]:
            return tuple(str(v) for v in key)
    else:
        comparison_keys = source_keys

        def _normalize(key: tuple[Any, ...]) -> tuple[Any, ...]:
            return key

    # PostgreSQL, MySQL, DuckDB, Snowflake, and Databricks all execute the
    # destination-strategy mirror as a SQL ``NOT IN`` predicate. SQL's
    # three-valued logic leaves a destination row with a NULL in any key
    # component untouched, even though Python's ``key not in source_keys``
    # would classify it as a delete candidate. Keep the preview no broader
    # than the real DELETE. ClickHouse is excluded because its mirror path
    # compares ``toString`` values and has different NULL coercion semantics.
    if not isinstance(config, ClickHouseDestinationConfig):
        delete_candidates = [
            key
            for key in dest_keys
            if not any(value is None for value in key) and _normalize(key) not in comparison_keys
        ]
    else:
        delete_candidates = [key for key in dest_keys if _normalize(key) not in comparison_keys]

    return (
        [dict(zip(upsert_key, key)) for key in delete_candidates],
        None,
        len(dest_keys),
    )


def _preview_tracked_mirror_deletes(
    config: DestinationConfig,
    sync_options: SyncOptions,
    upsert_key: list[str],
    source_keys: set[tuple[Any, ...]],
    records: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], str | None, int | None]:
    """Read-only preview of the rows tracked mirror would DELETE (#693).

    Reads the drt-managed ``_drt_synced_keys`` state for this sync and returns
    ``previous - current`` as key-column dicts. With ``mirror.scope``, previous
    keys are first narrowed to the scope values observed in this run, matching
    ``BaseSqlDestination._finalize_mirror_tracked``: a run touching one scope
    must not preview deletions from another. Rows are key-only: the state table
    stores keys, not full rows, and re-reading the destination for the other
    columns would cost a second scan for a preview.

    No prior state (first run / absent table) means no deletes, matching the
    baseline semantics of ``BaseSqlDestination._finalize_mirror_tracked``. A
    failed state read leaves the add/update diff intact but returns an explicit
    unavailable reason, distinct from the successful first-run/empty-state case.
    """
    # Same derivation as ``_finalize_mirror_tracked``: the injected sync name,
    # falling back to the target table when the options were built standalone.
    sync_name = str(sync_options._sync_name or getattr(config, "table", "") or "")
    try:
        previous = fetch_tracked_state(config, sync_name)
        if not previous:
            return [], None, 0

        # Scope filtering (and the final diff) stay inside this same guard
        # (caught in review, #1061): decode_key()/diff_keys() can raise on
        # malformed or pre-#687 legacy key_json, and a mirror.scope column
        # that isn't actually a upsert_key member raises ValueError from
        # .index() — none of that should crash --dry-run --diff when the
        # add/update comparison is otherwise perfectly usable.
        scope_cols = sync_options.mirror.scope if sync_options.mirror else None
        if scope_cols:
            scope_positions = [upsert_key.index(column) for column in scope_cols]
            observed_scopes = set(_observed_scopes(records, scope_cols))
            previous = {
                key_hash: key_json
                for key_hash, key_json in previous.items()
                if tuple(decode_key(key_json)[position] for position in scope_positions)
                in observed_scopes
            }
        deleted_keys = diff_keys(previous, list(source_keys))
    except Exception as error:
        return [], f"{type(error).__name__}: {error}", None

    return (
        [dict(zip(upsert_key, key)) for key in deleted_keys],
        None,
        len(previous),
    )


def _append_only_diff(
    records: list[dict[str, Any]],
    config: DestinationConfig,
    sync_options: SyncOptions,
    upsert_key: list[str] | None,
    limit: int,
    display_fields: list[str] | None,
) -> DiffResult:
    """Preview append-only writes without comparing source keys to target rows.

    ClickHouse always appends. Snowflake and Databricks append when their
    destination ``mode`` is ``insert``. A duplicate key is still a new physical
    write in each of those cases, not an in-place update. ClickHouse mirror
    writes additionally need their independent DELETE preview, but that key
    read must not turn the appended source rows into matches.
    """
    from drt.connectors import get_destination

    case_insensitive = bool(getattr(get_destination(config), "identifiers_case_insensitive", False))
    source_key_columns = (
        [
            _resolve_key_columns(record, upsert_key, case_insensitive=case_insensitive)
            for record in records
        ]
        if upsert_key
        else []
    )
    resolved_key_columns = list(upsert_key) if upsert_key else None
    if upsert_key:
        records = _normalize_key_names(records, source_key_columns, upsert_key)
        source_key_columns = [list(upsert_key) for _ in records]
    source_keys = (
        {
            tuple(record.get(column) for column in key_columns)
            for record, key_columns in zip(records, source_key_columns)
        }
        if upsert_key
        else set()
    )
    deleted: list[dict[str, Any]] = []
    delete_reason: str | None = None
    delete_preview_unavailable_reason: str | None = None
    destination_keys_scanned = False
    delete_baseline: int | None = None

    if sync_options.mode == "mirror":
        assert upsert_key is not None
        if _is_tracked_mirror(sync_options) and records:
            (
                deleted,
                delete_preview_unavailable_reason,
                delete_baseline,
            ) = _preview_tracked_mirror_deletes(
                config, sync_options, upsert_key, source_keys, records
            )
            delete_reason = "mirror"
        elif _is_destination_mirror(sync_options) and records:
            destination_keys_scanned = True
            (
                deleted,
                delete_preview_unavailable_reason,
                delete_baseline,
            ) = _preview_destination_mirror_deletes(
                config, sync_options, upsert_key, source_keys, records
            )
            delete_reason = "mirror_scan"
        elif _is_diff_mirror(sync_options):
            deleted = list(getattr(sync_options, "_diff_removed_keys", None) or [])
            delete_reason = "mirror"

    truncated = len(records) > limit or len(deleted) > limit
    return DiffResult(
        inserted=list(records[:limit]),
        deleted=deleted[:limit],
        total_source_rows=len(records),
        total_destination_rows=None,
        destination_keys_scanned=destination_keys_scanned,
        truncated=truncated,
        supported=True,
        delete_reason=delete_reason if deleted else None,
        delete_preview_unavailable_reason=delete_preview_unavailable_reason,
        delete_baseline=delete_baseline,
        resolved_key_columns=resolved_key_columns,
        display_fields=display_fields,
    )


def _api_read_diff(
    records: list[dict[str, Any]],
    config: DestinationConfig,
    sync_options: SyncOptions,
    api_reads: ApiReadsConfig,
    limit: int,
    display_fields: list[str] | None,
) -> DiffResult:
    """Plan a SaaS destination through bounded exact-key reads (#472, ADR 0018).

    Every refusal is an *unsupported* result with a reason, never a partial plan: a
    reviewer must not mistake "we could not read" for "nothing changes".
    """
    from drt.connectors import get_destination
    from drt.destinations.base import ApiReadLimitExceeded, KeyedReadDestination

    def unavailable(reason: str) -> DiffResult:
        return DiffResult(
            sample=list(records[:limit]),
            total_source_rows=len(records),
            truncated=len(records) > limit,
            supported=False,
            fallback_reason=reason,
            display_fields=display_fields,
            resolved_key_columns=list(getattr(config, "upsert_key", None) or []),
        )

    destination = get_destination(config)
    if not isinstance(destination, KeyedReadDestination):
        return unavailable(f"destination type '{config.type}' cannot be planned by API reads")
    if sync_options.uses_fill_empty:
        return unavailable("plan.api_reads does not support write_policy: fill_empty yet")

    try:
        rows = destination.plan_rows(records, config)
    except ValueError as exc:
        return unavailable(str(exc))
    key_columns = destination.plan_key_columns(config)

    def normalized_key(row: dict[str, Any]) -> tuple[Any, ...]:
        return tuple(destination.normalize_key_for_compare(c, row.get(c)) for c in key_columns)

    if any(any(value == "" for value in normalized_key(row)) for row in rows):
        return unavailable(f"a source row has no value for the destination key {key_columns}")

    unique_keys: list[tuple[Any, ...]] = []
    seen: set[tuple[Any, ...]] = set()
    for row in rows:
        key = normalized_key(row)
        if key in seen:
            return unavailable(
                f"source rows contain duplicate destination keys {key_columns}; "
                "deduplicate the source query (for example with QUALIFY/ROW_NUMBER)"
            )
        seen.add(key)
        unique_keys.append(tuple(row.get(c) for c in key_columns))
    batch = max(1, destination.max_read_batch(config))
    if not unique_keys:
        return DiffResult(
            total_source_rows=len(records),
            total_destination_rows=0,
            supported=True,
            api_reads={"calls": 0, "rows": 0},
            display_fields=display_fields,
            resolved_key_columns=key_columns,
        )
    minimum_calls = -(-len(unique_keys) // batch)
    if minimum_calls > api_reads.max_calls:
        return unavailable(
            f"reading the destination needs {minimum_calls} API call(s) for "
            f"{len(unique_keys)} key(s); "
            f"plan.api_reads.max_calls is {api_reads.max_calls}"
        )

    columns = sorted({*key_columns, *(column for row in rows for column in row)})
    try:
        current, calls = destination.read_current(
            config, unique_keys, columns, sync_options, api_reads.max_calls
        )
    except ApiReadLimitExceeded:
        return unavailable(
            "reading the destination exhausted "
            f"plan.api_reads.max_calls ({api_reads.max_calls}) during retries"
        )
    except Exception as exc:
        # Class name only: the message can carry a request detail or a token (#778).
        return unavailable(f"Could not read the destination ({type(exc).__name__})")
    current_by_key = {normalized_key(row): row for row in current}

    added: list[dict[str, Any]] = []
    updated: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for row in rows:
        key = normalized_key(row)
        existing = current_by_key.get(key)
        if existing is None:
            added.append(row)
            current_by_key[key] = row
            continue
        # Equal-after-normalisation values are shown as equal, so only a real difference
        # becomes a changed column; anything the normaliser cannot equate is an update.
        comparable = {
            column: row[column]
            if destination.normalize_for_compare(column, row[column])
            == destination.normalize_for_compare(column, existing.get(column))
            else existing.get(column)
            for column in row
        }
        if DiffResult.changed_fields(comparable, row):
            updated.append((comparable, row))

    return DiffResult(
        added=added[:limit],
        updated=updated[:limit],
        total_source_rows=len(records),
        total_destination_rows=len(current),
        truncated=len(added) > limit or len(updated) > limit,
        supported=True,
        api_reads={"calls": calls, "rows": len(unique_keys)},
        display_fields=display_fields,
        resolved_key_columns=key_columns,
    )


def compute_diff(
    records: list[dict[str, Any]],
    config: DestinationConfig,
    sync_options: SyncOptions,
    limit: int = 20,
    api_reads: ApiReadsConfig | None = None,
    diff_fields: str | list[str] | None = None,
) -> DiffResult:
    """Compute a record-level diff for the given source records and destination.

    Args:
        records: Source records about to be written.
        config: Destination configuration.
        sync_options: Sync options (used to read ``mode`` for delete semantics).
        limit: Maximum number of records to include per category. Truncation
            is reported via :attr:`DiffResult.truncated`.
        diff_fields: Optional positive display-only field list. Values are
            compared using all columns regardless of this projection.

    Returns:
        :class:`DiffResult` populated with either a true diff (queryable
        destinations) or a sample of the source records (non-queryable).
    """
    upsert_key: list[str] | None = getattr(config, "upsert_key", None)
    match_policy = getattr(sync_options, "match_policy", "upsert")
    requested_diff_fields = normalize_diff_fields(diff_fields)
    display_fields = _validate_diff_fields(records, requested_diff_fields, upsert_key)
    _validate_duckdb_update_only_records(config, records, match_policy, upsert_key)
    display_key_columns = list(upsert_key) if upsert_key else None
    managed_unavailable = getattr(sync_options, "_managed_table_unavailable_reason", None)
    if managed_unavailable:
        return DiffResult(
            sample=list(records[:limit]),
            total_source_rows=len(records),
            truncated=len(records) > limit,
            supported=False,
            fallback_reason=str(managed_unavailable),
            display_fields=display_fields,
            resolved_key_columns=display_key_columns,
        )
    if getattr(sync_options, "_managed_table_missing", False) and getattr(
        config, "manage_table", False
    ):
        # The real run creates an empty table before loading. Avoid querying a
        # table that intentionally does not exist during a read-only plan; every
        # incoming row is therefore a create against an empty destination.
        return DiffResult(
            added=[] if match_policy == "update_only" else list(records[:limit]),
            total_source_rows=len(records),
            total_destination_rows=0,
            truncated=len(records) > limit,
            supported=True,
            display_fields=display_fields,
            resolved_key_columns=display_key_columns,
        )
    # An append-only destination never looks up a matching target row: the
    # write creates a physical row even if the incoming key already exists.
    # Mirror still requires an upsert key for its separate DELETE preview, so
    # preserve the configuration fallback below when that key is absent.
    if _is_append_only(config, sync_options) and (
        sync_options.mode != "mirror" or upsert_key is not None
    ):
        return _append_only_diff(records, config, sync_options, upsert_key, limit, display_fields)

    # Opt-in API reads (#472): a SaaS destination planned through exact-key vendor reads.
    if api_reads is not None and not is_queryable(config):
        return _api_read_diff(records, config, sync_options, api_reads, limit, display_fields)
    if isinstance(config, BigQueryDestinationConfig) and sync_options.mode in {
        "mirror",
        "replace",
    }:
        return DiffResult(
            sample=list(records[:limit]),
            total_source_rows=len(records),
            truncated=len(records) > limit,
            supported=False,
            fallback_reason=(
                "BigQuery target read-back is available for destination.mode: merge only; "
                f"sync.mode: {sync_options.mode} is not planned."
            ),
            display_fields=display_fields,
            resolved_key_columns=display_key_columns,
        )

    # Non-queryable → sample mode. This deliberately comes after the
    # append-only branch: BigQuery's streaming ``mode: insert`` does not
    # implement target reads, but its write shape is still known exactly.
    # BigQuery has a separate, bounded keyed read-back capability. It must not
    # become QueryableDestination: that protocol also authorizes ``drt test``
    # to execute arbitrary test SQL with destination credentials.
    if not is_queryable(config) and not supports_keyed_readback(config):
        sample = list(records[:limit])
        return DiffResult(
            sample=sample,
            total_source_rows=len(records),
            truncated=len(records) > limit,
            supported=False,
            fallback_reason=(
                f"True diff not available for destination type '{config.type}' "
                f"— showing a sample of records that would be sent."
            ),
            display_fields=display_fields,
            resolved_key_columns=display_key_columns,
        )

    # Target-readable → true diff
    if not upsert_key:
        # Queryable but no upsert_key — can't key the diff. Treat as sample.
        sample = list(records[:limit])
        return DiffResult(
            sample=sample,
            total_source_rows=len(records),
            truncated=len(records) > limit,
            supported=False,
            fallback_reason=(
                f"upsert_key not configured for destination '{config.type}' "
                f"— showing a sample of records that would be written."
            ),
            display_fields=display_fields,
            resolved_key_columns=display_key_columns,
        )

    # Identifier folding is a destination behavior, not a config-model
    # behavior. Resolve the same registered implementation the engine writes
    # through so override validation and application cannot diverge from the
    # live path (Snowflake / Databricks fold unquoted identifiers; PostgreSQL
    # quoted identifiers remain case-sensitive).
    from drt.connectors import get_destination
    from drt.destinations.base import MatchPolicyCapable

    destination = get_destination(config)
    case_insensitive = bool(getattr(destination, "identifiers_case_insensitive", False))
    match_policy = getattr(sync_options, "match_policy", "upsert")
    applies_match_policy = (
        match_policy != "upsert"
        and isinstance(destination, MatchPolicyCapable)
        and match_policy in destination.supported_match_policies()
    )
    if isinstance(config, BigQueryDestinationConfig):
        collisions = _case_colliding_non_key_columns(records, upsert_key)
        if collisions:
            collision_text = ", ".join("/".join(names) for names in collisions)
            return DiffResult(
                sample=list(records[:limit]),
                total_source_rows=len(records),
                truncated=len(records) > limit,
                supported=False,
                fallback_reason=(
                    "BigQuery plan is unavailable because source fields differ only by case: "
                    f"{collision_text}. Use one spelling consistently."
                ),
                display_fields=display_fields,
                resolved_key_columns=display_key_columns,
            )
    resolved_key_columns: list[str] | None = None
    try:
        upsert_key = validate_read_back_keys(config, upsert_key)
        resolved_key_columns = list(upsert_key)
    except ValueError as error:
        if isinstance(
            config, DuckDBDestinationConfig
        ) and "VARCHAR key columns are not supported by diff or plan" in str(error):
            return DiffResult(
                total_source_rows=len(records),
                supported=False,
                fallback_reason=str(error),
                display_fields=display_fields,
                resolved_key_columns=display_key_columns,
            )
        raise
    except Exception:
        # The actual read below preserves the existing unsupported-diff
        # fallback for unavailable databases/tables.
        pass
    source_key_columns = [
        _resolve_key_columns(record, upsert_key, case_insensitive=case_insensitive)
        for record in records
    ]
    unseen = sync_options.unseen_write_policy_overrides(
        {c for r in records for c in r}, case_insensitive=case_insensitive
    )
    if unseen:
        # Judged on every record, so unlike a per-batch write it cannot misfire on a column
        # that is merely absent from one batch; a typo here would apply the default policy.
        return DiffResult(
            sample=list(records[:limit]),
            total_source_rows=len(records),
            truncated=len(records) > limit,
            supported=False,
            fallback_reason=(
                f"sync.write_policy_overrides names column(s) {unseen} that the source does "
                "not produce; check the spelling"
            ),
            display_fields=display_fields,
            resolved_key_columns=resolved_key_columns or display_key_columns,
        )

    records = _normalize_key_names(records, source_key_columns, upsert_key)
    source_key_columns = [list(upsert_key) for _ in records]

    if isinstance(config, DuckDBDestinationConfig):
        for record in records:
            for column in upsert_key:
                if column not in record or record[column] is None:
                    raise ValueError(f"DuckDB upsert key column {column!r} is NULL or missing.")
    if isinstance(config, BigQueryDestinationConfig):
        for index, record in enumerate(records):
            for column in upsert_key:
                if column not in record or record[column] is None:
                    raise ValueError(
                        "BigQuery destination read-back cannot compare a NULL or missing "
                        f"upsert_key value (record {index}, column {column!r})."
                    )
        seen_keys: set[tuple[Any, ...]] = set()
        for record in records:
            key = tuple(record[column] for column in upsert_key)
            try:
                duplicate = key in seen_keys
                seen_keys.add(key)
            except TypeError:
                # Non-scalar keys are rejected by the keyed reader's exact type
                # check below; do not mask that more specific unavailable reason.
                continue
            if duplicate:
                return DiffResult(
                    sample=list(records[:limit]),
                    total_source_rows=len(records),
                    truncated=len(records) > limit,
                    supported=False,
                    fallback_reason=(
                        "BigQuery plan is unavailable because source records contain "
                        "duplicate upsert_key tuples; BigQuery MERGE rejects multiple "
                        "source rows for one target key."
                    ),
                    display_fields=display_fields,
                    resolved_key_columns=resolved_key_columns or display_key_columns,
                )

    if isinstance(config, BigQueryDestinationConfig) and not records:
        # An empty merge source cannot update or delete anything. It is safe to
        # produce an empty plan without reading the target, and avoids turning
        # the no-record case into a request for QueryableDestination metadata.
        return DiffResult(
            total_source_rows=0,
            total_destination_rows=None,
            supported=True,
            display_fields=display_fields,
            resolved_key_columns=resolved_key_columns or display_key_columns,
        )

    # BigQuery merge planning always uses fetch_rows_by_keys(), which builds
    # its own validated table identifier. Do not obtain a QueryableDestination
    # table name here: doing so would couple keyed planning to ``drt test``'s
    # arbitrary-query capability.
    table = get_table_name(config) if not isinstance(config, BigQueryDestinationConfig) else ""

    # Pre-compute the source key set. In non-replace modes this lets us fetch
    # only the destination rows whose key is in the source (#470), avoiding a
    # full-table scan on large destinations. In replace mode we still need the
    # whole table (deleted = dest rows whose key is NOT in the source), which a
    # keyed fetch can never see — so that path keeps the full ``SELECT *`` scan.
    source_keys: set[tuple[Any, ...]] = set()
    for record, key_columns in zip(records, source_key_columns):
        if isinstance(config, DuckDBDestinationConfig):
            source_keys.add(_duckdb_key(record, key_columns, {}))
        else:
            source_keys.add(tuple(record.get(column) for column in key_columns))

    # keyed fetch is sound only when ``deleted`` is not the source-key
    # complement (mode != "replace") and there are records to key on (we read
    # the column set from records[0]).
    use_keyed_fetch = sync_options.mode != "replace" and bool(records)
    # #1064: hint every known source field, not just upsert_key — a
    # non-key column can suffer the identical case-folding collapse as a
    # key column on the dialects fetch_rows() reconciles for (Snowflake).
    # Built from every record's keys, not just records[0] (caught in Codex
    # review): dry_run_records accumulates across the whole run, and source
    # rows can legitimately have heterogeneous optional fields, so an
    # earlier version that only read records[0] missed a field that first
    # appeared in a later row — always includes upsert_key too, so an
    # uppercase-configured key is hinted even if the very first record
    # happened to omit it.
    field_hint = sorted({*upsert_key, *(k for record in records for k in record)})
    planned_new_columns = set(getattr(sync_options, "_managed_new_columns", set()))
    readable_field_hint = [column for column in field_hint if column not in planned_new_columns]
    try:
        if use_keyed_fetch:
            # This is a read-only column projection, so fetch the batch-wide
            # field union. The real write groups heterogeneous records by
            # signature; ``changed_fields()`` below uses only the current
            # record's keys for partial updates, avoiding the rejected
            # union-based *comparison* that would report omitted fields as
            # ``value → None``.
            columns = (
                _dedupe_case_insensitive(readable_field_hint)
                if case_insensitive
                else readable_field_hint
            )
            try:
                dest_rows = fetch_rows_by_keys(
                    config,
                    upsert_key,
                    list(source_keys),
                    columns=columns,
                )
            except NotImplementedError:
                # ClickHouse (different paramstyle) — fall back to full scan.
                # keyed fetch is an optimisation, never a correctness need.
                relation = _full_scan_relation(config, table)
                select_query = f"SELECT * FROM {relation}"  # noqa: S608 — trusted config
                dest_rows = fetch_rows(config, select_query, columns=[], field_hint=field_hint)
        else:
            relation = _full_scan_relation(config, table)
            select_query = f"SELECT * FROM {relation}"  # noqa: S608 — trusted config
            dest_rows = fetch_rows(config, select_query, columns=[], field_hint=field_hint)
    except DuckDBReadBackUnavailable as e:
        return DiffResult(
            total_source_rows=len(records),
            total_destination_rows=None,
            supported=False,
            fallback_reason=str(e),
        )
    except Exception as e:
        if isinstance(config, BigQueryDestinationConfig) and isinstance(e, ValueError):
            return DiffResult(
                total_source_rows=len(records),
                total_destination_rows=None,
                supported=False,
                fallback_reason=str(e),
                display_fields=display_fields,
                resolved_key_columns=resolved_key_columns or display_key_columns,
            )
        if isinstance(config, DuckDBDestinationConfig):
            # DuckDB documents that TIMESTAMPTZ fetches need the optional pytz
            # module; keep this failure content-free and never turn it into
            # the false claim that the destination has no changes.
            return DiffResult(
                total_source_rows=len(records),
                total_destination_rows=None,
                supported=False,
                fallback_reason=(
                    f"could not read the DuckDB destination for the diff: {type(e).__name__}"
                ),
                display_fields=display_fields,
                resolved_key_columns=resolved_key_columns or display_key_columns,
            )
        return DiffResult(
            sample=list(records[:limit]),
            total_source_rows=len(records),
            truncated=len(records) > limit,
            supported=False,
            # Exception class name only, not str(e) -- #778 review: this
            # reaches --dry-run --diff's persisted run_results.json
            # artifact today, and a driver error routinely embeds a DSN,
            # host, or credential in its message.
            fallback_reason=f"Could not query destination ({type(e).__name__})",
            display_fields=display_fields,
            resolved_key_columns=resolved_key_columns or display_key_columns,
        )

    column_types = dict(getattr(dest_rows, "column_types", {}))
    column_type_objects = dict(getattr(dest_rows, "column_type_objects", {}))
    if isinstance(config, DuckDBDestinationConfig):
        unsupported_type = _duckdb_unsupported_type_error(
            column_types, column_type_objects, records
        )
        if unsupported_type:
            return DiffResult(
                total_source_rows=len(records),
                total_destination_rows=len(dest_rows),
                supported=False,
                fallback_reason=unsupported_type,
                display_fields=display_fields,
                resolved_key_columns=resolved_key_columns or display_key_columns,
            )
        source_type_error = _duckdb_source_value_error(records, column_types, column_type_objects)
        if source_type_error:
            return DiffResult(
                total_source_rows=len(records),
                total_destination_rows=len(dest_rows),
                supported=False,
                fallback_reason=source_type_error,
                display_fields=display_fields,
                resolved_key_columns=resolved_key_columns or display_key_columns,
            )
        source_keys = {
            _duckdb_key(record, key_columns, column_types)
            for record, key_columns in zip(records, source_key_columns)
        }

    # Build dest lookup keyed on upsert_key tuple
    dest_by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    dest_key_values: list[tuple[Any, ...]] = []
    for row in dest_rows:
        key_columns = _resolve_key_columns(row, upsert_key, case_insensitive=case_insensitive)
        if isinstance(config, DuckDBDestinationConfig):
            for column in key_columns:
                if column not in row or row[column] is None:
                    raise ValueError(f"DuckDB upsert key column {column!r} is NULL or missing.")
        key = (
            _duckdb_key(row, key_columns, column_types)
            if isinstance(config, DuckDBDestinationConfig)
            else tuple(row.get(column) for column in key_columns)
        )
        dest_key_values.append(key)
        dest_by_key[key] = row

    added: list[dict[str, Any]] = []
    updated: list[tuple[dict[str, Any], dict[str, Any]]] = []
    replaced: list[tuple[dict[str, Any], dict[str, Any]]] = []
    writes_full_row = _writes_full_row(config, sync_options)

    kept_values = 0
    # With fill_empty, or create_only, the writes are order-dependent when a key repeats in
    # the source: the first row changes what the next row sees. Track the destination as the
    # writes would leave it so the diff (and the plan hashes) match the real run.
    track_writes = (
        sync_options.uses_fill_empty or (applies_match_policy and match_policy == "create_only")
    ) and not writes_full_row
    for record, key_columns in zip(records, source_key_columns):
        key = (
            _duckdb_key(record, key_columns, column_types)
            if isinstance(config, DuckDBDestinationConfig)
            else tuple(record.get(column) for column in key_columns)
        )
        existing = dest_by_key.get(key)
        if existing is None:
            if applies_match_policy and match_policy == "update_only":
                continue
            added.append(record)
            if track_writes:
                dest_by_key[key] = record  # a later duplicate sees the inserted row
            continue
        if applies_match_policy and match_policy == "create_only":
            continue
        changed = _changed_fields_for_config(
            config,
            existing,
            record,
            column_types=column_types,
            include_removed=writes_full_row,
        )
        if not changed:
            continue  # row matches destination exactly — no entry
        if writes_full_row:
            replaced.append((existing, record))
            continue
        # write_policy: fill_empty (#1238): a column the destination already holds is not
        # written, so it is kept (and counted) instead of being reported as an update.
        kept = {
            column
            for column in sync_options.fill_empty_columns(
                changed, case_insensitive=case_insensitive
            )
            if not _is_empty(existing.get(column))
        }
        if kept:
            kept_values += len(kept)
            record = {**record, **{column: existing.get(column) for column in kept}}
            if not _changed_fields_for_config(
                config,
                existing,
                record,
                column_types=column_types,
            ):
                continue  # every difference was a kept value: nothing is written
        updated.append((existing, record))
        if track_writes:
            dest_by_key[key] = {**existing, **record}

    # Deleted is meaningful only when the engine would actually drop rows.
    # In replace mode, the destination table is rebuilt; rows that aren't
    # in the source effectively disappear. In full / incremental upsert
    # modes, dest-only rows are preserved, so reporting "deleted" would
    # be misleading.
    #
    # Mirror mode is the exception (#693): the engine *does* drop rows, but the
    # keyed fetch above structurally cannot see them (it only returns dest rows
    # whose key IS in the source), so the delete set comes from a separate read —
    # the drt-managed state table for the ``tracked`` strategy, the destination's
    # own key set for the ``destination`` strategy (incl. ``mirror.scope``).
    deleted: list[dict[str, Any]] = []
    delete_reason: str | None = None
    delete_preview_unavailable_reason: str | None = None
    destination_keys_scanned = False
    delete_baseline = None
    if sync_options.mode == "replace":
        # Physical rows, not distinct keys: replace removes every destination row
        # whose key the source lacks, including duplicates of one key, and a
        # delete guard must not undercount a table without a unique key.
        deleted = [row for row, key in zip(dest_rows, dest_key_values) if key not in source_keys]
        delete_reason = "replace"
        delete_baseline = len(dest_rows)
    # ``and records`` on both mirror legs: ``_finalize_mirror`` returns early
    # when no key was observed (``if not self._mirror_keys: return None``), and
    # that guard sits *above* the tracked dispatch — so a transient empty source
    # deletes nothing, on either strategy. Previewing a full wipe would tell the
    # operator the opposite of what the run would do.
    elif _is_tracked_mirror(sync_options) and records:
        (
            deleted,
            delete_preview_unavailable_reason,
            delete_baseline,
        ) = _preview_tracked_mirror_deletes(config, sync_options, upsert_key, source_keys, records)
        delete_reason = "mirror"
    elif _is_destination_mirror(sync_options) and records:
        destination_keys_scanned = True
        (
            deleted,
            delete_preview_unavailable_reason,
            delete_baseline,
        ) = _preview_destination_mirror_deletes(
            config, sync_options, upsert_key, source_keys, records
        )
        delete_reason = "mirror_scan"
    elif _is_diff_mirror(sync_options):
        # #1110, caught in Codex review: unlike tracked/destination, this
        # never reads the destination at all — sync.incremental_strategy:
        # diff already computed the exact removed-row set during extraction
        # (drt/engine/sync.py smuggles it onto sync_options._diff_removed_keys
        # the same way for both dry and real runs), so the preview is just
        # what's already there, not a separate read.
        deleted = list(getattr(sync_options, "_diff_removed_keys", None) or [])
        delete_reason = "mirror"

    truncated = (
        len(added) > limit or len(updated) > limit or len(replaced) > limit or len(deleted) > limit
    )

    return DiffResult(
        added=added[:limit],
        updated=updated[:limit],
        replaced=replaced[:limit],
        deleted=deleted[:limit],
        total_source_rows=len(records),
        total_destination_rows=len(dest_rows),
        destination_keys_scanned=destination_keys_scanned,
        truncated=truncated,
        supported=True,
        # Only claim a reason when there is something to explain — an empty
        # delete set in replace mode is not a "replace deletion".
        delete_reason=delete_reason if deleted else None,
        delete_preview_unavailable_reason=delete_preview_unavailable_reason,
        writes_full_row=writes_full_row,
        delete_baseline=delete_baseline,
        kept_values=kept_values,
        resolved_key_columns=resolved_key_columns,
        display_fields=display_fields,
    )
