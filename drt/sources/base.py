"""Source Protocol — the interface all sources must implement.

Designed with Rust-compatibility in mind: clear boundaries, no magic.
Future PyO3 bindings will implement this same protocol.
"""

import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from inspect import Parameter, isasyncgenfunction, iscoroutinefunction, signature
from typing import Any, Literal, Protocol, TypeGuard, runtime_checkable

from drt.config.profiles import ProfileConfigLike

WINDOWED_BACKFILL_QUERY_MARKER = "/* drt:windowed-backfill */"


@dataclass(frozen=True)
class HookExecutionStatement:
    """A rendered hook statement passed across the source capability boundary."""

    sql: str
    timeout_seconds: float


@dataclass(frozen=True)
class HookStatementOutcome:
    """Content-free outcome for one hook statement."""

    phase: str
    index: int
    status: Literal["success", "failed", "timeout", "unknown", "skipped"]
    duration_seconds: float
    error_code: str | None = None

    def to_safe_dict(self) -> dict[str, object]:
        """Return the only representation allowed across artifact boundaries."""
        result: dict[str, object] = {
            "phase": self.phase,
            "index": self.index,
            "status": self.status,
            "duration_seconds": self.duration_seconds,
        }
        if self.error_code is not None:
            result["error_code"] = self.error_code
        return result


class SqlHookExecutionError(RuntimeError):
    """A hook failure whose text cannot contain SQL or driver diagnostics."""

    _SAFE_ERROR_CODE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
    _INVALID_ERROR_CODE = "invalid_hook_error_code"

    def __init__(self, outcome: HookStatementOutcome) -> None:
        error_code = outcome.error_code
        if error_code is not None and (
            not isinstance(error_code, str) or not self._SAFE_ERROR_CODE.fullmatch(error_code)
        ):
            error_code = self._INVALID_ERROR_CODE
        self.outcome = HookStatementOutcome(
            phase=outcome.phase,
            index=outcome.index,
            status=outcome.status,
            duration_seconds=outcome.duration_seconds,
            error_code=error_code,
        )
        if self.outcome.error_code == "timeout_cancellation_failed":
            detail = "unknown; timeout not enforceable; the statement may still be running"
        elif self.outcome.error_code == "timeout_unenforceable":
            detail = "timeout not enforceable; the statement may still be running"
        elif self.outcome.error_code == "timeout_cancellation_unconfirmed":
            detail = (
                "unknown; cancellation was requested but not confirmed; "
                "the statement may still be running"
            )
        elif self.outcome.error_code == "hook_timed_out":
            detail = "hook_timed_out; the statement may have committed; do not blindly retry"
        elif self.outcome.error_code == "hook_refresh_concurrently_not_allowed":
            detail = (
                "REFRESH MATERIALIZED VIEW CONCURRENTLY is not supported in hooks because "
                "hooks run inside a transaction block"
            )
        elif self.outcome.error_code == "hook_leading_comment_not_allowed":
            detail = (
                "PostgreSQL hook statements must not start with a SQL comment; "
                "put the statement keyword first"
            )
        else:
            detail = self.outcome.error_code or self.outcome.status
        super().__init__(
            f"{self.outcome.phase} hook statement {self.outcome.index} "
            f"{self.outcome.status} ({detail})."
        )


@runtime_checkable
class SqlHookSource(Protocol):
    """Optional arbitrary-SQL hook capability for SQL-shaped sources.

    This is deliberately separate from the frozen :class:`Source` Protocol.
    Implementations open and close a fresh connection for one phase and never
    retry a hook statement.
    """

    def execute_hook(
        self,
        statements: Sequence[HookExecutionStatement],
        profile: ProfileConfigLike,
        context: Mapping[str, Any],
        query_tags: dict[str, str] | None,
    ) -> list[HookStatementOutcome]:
        """Execute one ordered hook phase and return safe statement outcomes."""


def is_sql_hook_capable(source: object) -> TypeGuard[SqlHookSource]:
    """Reject lookalike async or incompatible hook methods defensively."""
    method = getattr(source, "execute_hook", None)
    if not callable(method):
        return False
    if iscoroutinefunction(method) or isasyncgenfunction(method):
        return False
    try:
        parameters = list(signature(method).parameters.values())
    except (TypeError, ValueError):
        return False
    required = ("statements", "profile", "context", "query_tags")
    if len(parameters) < len(required):
        return False
    for parameter, name in zip(parameters[: len(required)], required):
        if parameter.name != name or parameter.default is not Parameter.empty:
            return False
        if parameter.kind not in {Parameter.POSITIONAL_ONLY, Parameter.POSITIONAL_OR_KEYWORD}:
            return False
    return all(
        parameter.default is not Parameter.empty
        and parameter.kind not in {Parameter.VAR_POSITIONAL, Parameter.VAR_KEYWORD}
        for parameter in parameters[len(required) :]
    )


def is_sql_hook_source_class(source_class: type[Any]) -> bool:
    """Return whether a source class declares the SQL-hook capability.

    Registry validation has the class, not an instantiated connector.  Keep
    this check aligned with :func:`is_sql_hook_capable` without constructing a
    plugin source (constructors may need credentials or other runtime state).
    """
    method = getattr(source_class, "execute_hook", None)
    if not callable(method):
        return False
    try:
        parameters = list(signature(method).parameters.values())
    except (TypeError, ValueError):
        return False
    required = ("self", "statements", "profile", "context", "query_tags")
    if len(parameters) < len(required):
        return False
    for parameter, name in zip(parameters[: len(required)], required):
        if parameter.name != name or parameter.default is not Parameter.empty:
            return False
        if parameter.kind not in {Parameter.POSITIONAL_ONLY, Parameter.POSITIONAL_OR_KEYWORD}:
            return False
    return all(
        parameter.default is not Parameter.empty
        and parameter.kind not in {Parameter.VAR_POSITIONAL, Parameter.VAR_KEYWORD}
        for parameter in parameters[len(required) :]
    )


def is_windowed_backfill_query(query: str) -> bool:
    """Return whether ``query`` is drt's generated bounded extraction query."""
    return WINDOWED_BACKFILL_QUERY_MARKER in query


@runtime_checkable
class Source(Protocol):
    """Extract records from a data warehouse or database.

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).
    """

    def extract(
        self,
        query: str,
        config: ProfileConfigLike,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Yield records one at a time from the source.

        ``query_tags`` (#768) is the cost-attribution payload (``app`` /
        ``sync`` / ``run_id`` / project ``extra``) — ``None`` when
        ``query_tagging.enabled`` is false. The universal SQL-comment
        fallback is already baked into ``query`` by the engine before this
        is called, so implementations with no warehouse-native tagging
        mechanism (BigQuery job labels, Snowflake ``QUERY_TAG``, Databricks
        session tags) can ignore the parameter entirely and still be tagged.
        Keyword-only and default-``None`` so every existing implementation
        and test caller keeps working unchanged.

        Raises:
            Exception: connection or query failure. Not caught by the
                engine (``yield from source.extract(...)``); propagates and
                aborts the sync.
        """
        ...

    def test_connection(self, config: ProfileConfigLike) -> bool:
        """Return True if the source is reachable, False otherwise.

        Deliberately the opposite contract from
        ``destinations.base.ConnectionTestable.test_connection`` (which
        raises rather than returns a bool). The two never meet at a shared
        call site (sources vs. destinations), so this asymmetry is frozen
        as-is rather than unified — see ADR 0007.

        Every implementation catches connection/query failures and returns
        False for them. It is NOT guaranteed to never raise: several
        implementations (MySQL, Databricks, Snowflake, SQL Server) close
        the connection in a ``finally`` block outside the surrounding
        ``except``, so a failure during that cleanup step still propagates.
        Callers (``drt profile test``, the MCP test-profile tool) already
        catch exceptions from this method defensively for that reason.
        """
        ...


@runtime_checkable
class SourceColumnMetadata(Protocol):
    """Optional post-extraction column-type metadata for managed tables.

    Implementations return database-neutral or SQL type names after the first
    row has been yielded. Sources without this additive capability use the
    portable destination fallback type; the frozen :class:`Source` Protocol is
    unchanged.
    """

    def source_column_types(self) -> dict[str, str]:
        """Return source column names mapped to type names for this query."""

        ...


@runtime_checkable
class IncrementalSource(Protocol):
    """Optional source capability — receive the resolved watermark directly (#767).

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).

    SQL sources consume the cursor through the rendered ``WHERE`` clause in
    ``query``; API-shaped sources have no SQL to carry it, so for
    ``mode: incremental`` syncs the engine calls ``extract_incremental``
    with the watermark value instead of ``extract``. ``cursor_value`` is
    ``None`` on a first run with no stored watermark and no
    ``watermark.default_value``. Same optional-Protocol pattern as
    ``ConnectionTestable`` / ``StagedDestination``.
    """

    def extract_incremental(
        self,
        query: str,
        config: ProfileConfigLike,
        cursor_value: str | None,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Yield records, filtering server-side from ``cursor_value`` when possible.

        ``query_tags`` — see :meth:`Source.extract`.

        Raises:
            Exception: see :meth:`Source.extract` — same propagation
                contract.
        """
        ...


@runtime_checkable
class WindowedIncrementalSource(Protocol):
    """Optional source capability for a bounded ``[low, high)`` extract.

    SQL-shaped sources do not implement this Protocol: the engine carries
    their bounds in the centrally rendered SQL query. API-shaped sources have
    no SQL predicate surface, so they opt in here without changing the frozen
    :class:`Source` or :class:`IncrementalSource` signatures (ADR 0007).

    ``runtime_checkable`` verifies attribute presence only; callers must use
    :func:`is_window_capable` to reject lookalikes with an incompatible
    ``extract_window`` signature.

    Stability: New in ADR 0021 — not yet frozen.
    """

    def extract_window(
        self,
        query: str,
        profile: ProfileConfigLike,
        low: str | int,
        high: str | int,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Yield records whose cursor belongs to the half-open window.

        Implementations must filter server-side with an inclusive lower bound
        and exclusive upper bound. The engine independently validates every
        returned cursor before loading, so a source that violates this
        contract fails closed.
        """

        ...


def is_window_capable(source: object) -> TypeGuard[WindowedIncrementalSource]:
    """Return whether ``source`` has the exact callable window capability.

    The bound method must accept the four required positional parameters
    ``query``, ``profile``, ``low`` and ``high``. Any additional parameter
    must have a default, keeping engine calls compatible with optional
    keyword-only extensions such as ``query_tags``.
    """
    if not isinstance(source, WindowedIncrementalSource):
        return False
    if iscoroutinefunction(source.extract_window) or isasyncgenfunction(source.extract_window):
        return False
    try:
        parameters = list(signature(source.extract_window).parameters.values())
    except (TypeError, ValueError):
        return False
    required_names = ("query", "profile", "low", "high")
    if len(parameters) < len(required_names):
        return False
    for parameter, name in zip(parameters, required_names):
        if parameter.name != name or parameter.kind not in {
            Parameter.POSITIONAL_ONLY,
            Parameter.POSITIONAL_OR_KEYWORD,
        }:
            return False
        if parameter.default is not Parameter.empty:
            return False
    return all(
        parameter.default is not Parameter.empty
        and parameter.kind not in {Parameter.VAR_POSITIONAL, Parameter.VAR_KEYWORD}
        for parameter in parameters[len(required_names) :]
    )


@runtime_checkable
class ManagedTableCapable(Protocol):
    """Optional source capability: create-if-absent drt-owned bookkeeping
    tables in the source warehouse (#960, ADR 0005 step 3).

    A new, separate Protocol rather than an addition to ``Source`` itself —
    per ADR 0007, adding a required method to an already-shipped Protocol
    breaks every existing implementer, so new capability goes here instead
    (same pattern as ``IncrementalSource`` above and
    ``destinations.base.QueryableDestination``).

    Stability: New in #960 — not yet frozen. Will be reviewed for stability
    at the same time as the rest of the Protocol surface (ADR 0007's
    two-minor deprecation window applies once this is declared stable).

    **Scope note, deliberately narrow.** This Protocol owns only the
    namespace-and-table *existence* half — locating drt's managed schema,
    checking whether a specific table already exists in it, and dropping one
    cleanly. It does **not** own DDL bodies (column definitions, types,
    indexes): each consumer (#755, #920, #1099, #1100) creates its own
    table's exact schema when it lands, using ``ensure_managed_schema``'s
    result. Caller-supplied column definitions were deliberately rejected —
    interpolating caller-controlled column names into DDL text is exactly
    the unquoted-identifier surface #1064/#1090 found and fixed on the
    diff-preview read path; keeping DDL bodies hardcoded per dialect (the
    same choice tracked mirror's ``_create_state_table`` hook already makes,
    ``destinations/sql_base.py``) keeps that fix's guarantee intact here too.

    A destination-side equivalent is intentionally out of scope: #760
    (managed *destination* tables) is a different feature with a different
    audience (user data tables, not drt's own bookkeeping) and depends only
    on the already-shipped ``introspect_schema()`` (#317), not on this
    Protocol.

    **Naming convention across dialects**, documented once here so a future
    Snowflake/Databricks/BigQuery implementation doesn't drift: each source
    profile's own field for the managed-schema name is called
    ``managed_schema`` (``PostgresProfile.managed_schema``,
    ``drt/config/profiles.py``) — never reused from an existing
    ``schema``-named field (Snowflake/Databricks already have one, meaning
    their query-execution default schema, a different concept this
    deliberately avoids colliding with). The default value is never
    ``public`` (or a dialect's equivalent catch-all default) — every
    reverse-ETL vendor researched for ADR 0005's 2026-09 amendment
    (RudderStack's ``_rudderstack``, Segment's ``__segment_reverse_etl``,
    Hightouch's ``hightouch_planner``) isolates its bookkeeping tables from
    user data for exactly this blast-radius reason.
    """

    def ensure_managed_schema(self, config: ProfileConfigLike) -> None:
        """Create drt's managed schema if it does not already exist.

        A no-op when the schema is already present — including when an
        operator pre-provisioned it by hand and granted the sync user no
        CREATE privilege at all (the escape hatch tracked mirror's own
        ``docs/connectors/postgres.md`` documents; #960 follows the same
        probe-before-DDL discipline, never skipping the existence check).

        Raises:
            Exception: connection failure, or a CREATE attempt that fails
                for a reason other than "already exists" (e.g. genuinely no
                CREATE privilege and no pre-provisioned schema either) —
                propagates so the caller can degrade or fail loudly rather
                than silently proceeding without the schema it needs.
        """
        ...

    def managed_table_exists(self, config: ProfileConfigLike, table_name: str) -> bool:
        """Does ``table_name`` already exist in the managed schema?

        Pure probe, no side effect — mirrors tracked mirror's
        ``_state_table_exists`` hook. Callers use this before issuing their
        own ``CREATE TABLE IF NOT EXISTS`` for whichever table they own.
        """
        ...

    def drop_managed_table(self, config: ProfileConfigLike, table_name: str) -> None:
        """Drop ``table_name`` from the managed schema if present.

        A no-op if the table does not exist. This is the reversibility half
        of ADR 0005 Decision 4 — turning a warehouse-backed feature back off
        must be a clean, symmetric undo of whatever ``ensure_managed_schema``
        plus a consumer's own ``CREATE TABLE`` did, not a one-way migration.
        Does **not** drop the managed schema itself, even if this was the
        last table in it — multiple #960 consumers can share one schema, and
        dropping it out from under another feature's table would silently
        break that feature. Schema-level cleanup, if ever wanted, is a
        separate, explicit operation.
        """
        ...


@dataclass
class SnapshotDiffResult:
    """Classification of one run's rows against the previous snapshot (#755).

    ``snapshot_sample`` contains at most the first row of the newly extracted
    full snapshot. ``snapshot_columns`` carries the same snapshot's column
    names even when it has no rows. The engine uses both to enforce a
    source-column contract before processing the diff or any removal.
    ``added``/``changed`` are
    iterators of full records (streamed, not
    materialized — same discipline as :meth:`Source.extract`), meant to be
    chained into the engine's normal upsert write path unchanged.
    ``removed_keys`` is an iterator of ``{column: value}`` dicts containing
    only ``key_columns`` — everything a mirror-delete pass needs and nothing
    more; bounded by the size of the removed set, not the table.

    ``removed_keys`` is exposed as ``SyncResult.diff_removed_keys`` and feeds
    ``mirror.strategy: diff`` plus its ``--dry-run --diff`` preview. The key-
    only shape lets those paths delete or display the exact removed rows
    without a destination-side scan.
    """

    snapshot_sample: Iterator[dict[str, Any]]
    added: Iterator[dict[str, Any]]
    changed: Iterator[dict[str, Any]]
    removed_keys: Iterator[dict[str, Any]]
    is_first_run: bool
    snapshot_columns: list[str] | None = None


@runtime_checkable
class SnapshotDiffSource(Protocol):
    """Optional source capability: warehouse-side snapshot diff (#755, ADR 0005 step 5).

    An alternative to cursor-based incremental extraction for models with no
    reliable cursor column (curated marts, aggregations) and no way for a
    cursor to ever signal a delete. Each run snapshots the full model result
    into a #960-managed table and diffs it against the previous run's
    snapshot via a server-side SQL JOIN, classifying every row as added /
    changed / removed — see :class:`SnapshotDiffResult`.

    A new, separate Protocol per ADR 0007 (same reasoning as
    ``IncrementalSource``/``ManagedTableCapable`` above) — builds on
    ``ManagedTableCapable`` (#960) for the managed-schema/table plumbing but
    owns its own snapshot table's DDL, same scope split #960's docstring
    describes.

    Stability: New in #755 — not yet frozen (ADR 0007).
    """

    def extract_snapshot_diff(
        self,
        query: str,
        config: ProfileConfigLike,
        *,
        sync_name: str,
        key_columns: list[str],
        hash_columns: Literal["all"] | list[str],
        query_tags: dict[str, str] | None = None,
    ) -> SnapshotDiffResult:
        """Snapshot ``query``'s result and diff it against the prior snapshot.

        ``key_columns`` is the destination's ``upsert_key`` — the join key
        between this run's snapshot and the previous one, and the columns
        returned in ``removed_keys``. ``hash_columns`` selects which non-key
        columns determine "changed" (``"all"`` — every other column returned
        by ``query``, introspected at run time; an explicit list is
        validated against the query's actual output columns and raises
        loudly on a typo, since a name that doesn't exist would otherwise
        silently narrow the hash and hide real changes as unchanged rows).

        No previous snapshot (first run, or after ``drop_managed_table``) —
        every row is classified ``added``, ``changed``/``removed_keys`` are
        both empty, and ``is_first_run`` is ``True``.

        Does **not** promote this run's snapshot to be the new baseline —
        that only happens once the caller confirms delivery, via
        :meth:`commit_snapshot_diff`. Until that call, the previous
        snapshot is untouched and a second call to this method (e.g. a
        retried run) re-diffs against the same unchanged baseline.

        Raises:
            Exception: connection/query failure, or an explicit
                ``hash_columns`` entry not present in the query's output
                columns.
        """
        ...

    def commit_snapshot_diff(self, config: ProfileConfigLike, sync_name: str) -> None:
        """Promote this run's snapshot to be the baseline for the next diff.

        Called by the engine only after a run completes with zero row
        failures and is not a dry run — see ``drt/engine/sync.py``. On
        partial failure the baseline is deliberately left unchanged: the
        same rows are reclassified as added/changed again next run against
        the still-stale baseline, rather than risking a row that failed to
        reach the destination being silently treated as delivered. Same
        conservative "reconcile against a fresh read next time" posture as
        #920's and #955's fixes.

        A no-op if :meth:`extract_snapshot_diff` was never called this run.
        """
        ...
