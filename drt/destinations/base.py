"""Destination Protocol — the interface all destinations must implement.

Designed with Rust-compatibility in mind: clear boundaries, no magic.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from inspect import Parameter, isasyncgenfunction, iscoroutinefunction, signature
from typing import TYPE_CHECKING, Any, Protocol, TypeGuard, runtime_checkable

from drt.config.models import DestinationConfig, SyncOptions
from drt.sources.base import HookExecutionStatement, HookStatementOutcome

if TYPE_CHECKING:
    from drt.destinations.row_errors import RowError
    from drt.engine.diff import DiffResult
    from drt.state.audit_trail import AuditEntry


@dataclass
class SyncResult:
    """Result of a single sync batch."""

    rows_extracted: int = 0
    success: int = 0
    failed: int = 0
    skipped: int = 0
    # Subset of ``skipped``: rows a destination declined because ``match_policy``
    # (#757) had no create/update target — ``update_only`` with no matching row,
    # ``create_only`` on an existing row. Always ``<= skipped`` (these rows are
    # counted in ``skipped`` too, so ``total`` is unaffected); it just names
    # *why* they were skipped, distinct from lookup / mask / ``--limit`` skips.
    skipped_no_match: int = 0
    errors: list[str] = field(default_factory=list)
    row_errors: list[RowError] = field(default_factory=list)
    # Populated by run_sync(); covers full sync, not individual batches.
    duration_seconds: float | None = None
    # Watermark observability (#390 / #391)
    watermark_source: str | None = None  # "cli_override" | "storage" | "default_value"
    cursor_value_used: str | None = None
    # Overlap window (#759) — the watermark.lag that widened this run's read
    # window (e.g. "1 hour"), or None when no lag was applied.
    watermark_lag: str | None = None
    # Sampling (#774) — the --limit N that capped this run's extraction,
    # or None for a full run. Sampled runs never advance the watermark.
    limit_applied: int | None = None
    # Graceful shutdown (#279) — True if the sync stopped early due to a
    # cooperative cancellation signal (SIGTERM/SIGINT) between batches.
    interrupted: bool = False
    # Record-level diff (#413) — populated by run_sync when dry_run + diff
    # are both requested. Always None outside that path.
    diff: DiffResult | None = None
    # Correlation IDs (#762). sync_run_id is always set by run_sync() — every
    # execution gets one, including library callers that pass no run_id at
    # all. run_id is the invocation-level id the CLI generates once per
    # `drt run` process and threads through every sync in it; None for a
    # library caller that never supplied one. See drt._identifiers.
    run_id: str | None = None
    sync_run_id: str | None = None
    # True when this run extracted but never called destination.load() (#978).
    # Populated by run_sync() so a persisting SyncObserver can tell "rows
    # were seen" (rows_extracted/success still reflect the preview) apart
    # from "rows were sent" without a SyncObserver Protocol signature change
    # — every existing/custom SyncObserver implementation keeps working
    # unmodified; only observers that read this field need to care.
    # Appended after every pre-existing field (not inserted earlier) so a
    # positional SyncResult(...) construction reaching sync_run_id keeps
    # every existing positional slot's meaning unchanged (Codex review).
    dry_run: bool = False
    # Populated by run_sync() when sync.incremental_strategy == "diff" (#755)
    # and a previous snapshot existed to diff against — the key columns
    # (only) of rows present in the previous snapshot but absent from this
    # run's. Not consumed by any destination write path yet (mode: mirror
    # integration is a follow-up); exposed for observability today, e.g. a
    # persisting SyncObserver or --output json consumer noticing rows
    # disappeared from a source with no delete mechanism of its own. Always
    # None outside the diff strategy, and on a diff run's first-ever
    # execution (nothing to compare against yet).
    diff_removed_keys: list[dict[str, Any]] | None = None
    # Subset of ``skipped`` (same accounting shape as ``skipped_no_match``):
    # rows the engine filtered out *before* calling destination.load() at all
    # because the warehouse-backed idempotency ledger (#1099) already had a
    # `mark_delivered` row for their computed key. Set by run_sync(), not by
    # any Destination implementation — unlike skipped_no_match, this
    # decision never reaches the destination.
    skipped_duplicate: int = 0
    # Properties/columns a ``write_policy: fill_empty`` destination deliberately
    # left unchanged because the destination already held a non-empty value.
    # Appended for positional-constructor compatibility. SQL destinations cannot
    # observe this from their single MERGE/upsert statement; read-before-write
    # destinations such as HubSpot can report the exact count.
    kept_values: int = 0
    # Run-time delete guards (#1218 part 2). Present only when a guard tripped
    # and was explicitly forced; refusal raises before a SyncResult returns.
    # Dict-shaped to keep this protocol result independent of engine types.
    guards: dict[str, Any] | None = None
    # Destination DDL executed by this run, or (for a dry run / plan) the DDL
    # that would execute. Additive and empty by default so existing result
    # serialization remains unchanged unless managed tables are involved.
    ddl: list[str] = field(default_factory=list)
    # ADR 0021 windowed-backfill bookkeeping.  Both are absent/empty for
    # ordinary runs so existing result serialization remains unchanged.
    backfill: dict[str, Any] | None = None
    windows: list[dict[str, Any]] = field(default_factory=list)
    # Batch-local indices of rows counted in ``skipped`` that the destination
    # did not attempt because ``on_error: fail`` stopped processing early.
    # Empty by default for backwards compatibility; destinations that can
    # attribute these skips let DLQ replay distinguish them from confirmed
    # successes without changing the frozen Destination Protocol (ADR 0007).
    unattempted: list[int] = field(default_factory=list)
    # Safe SQL-hook outcomes for ADR 0022. SQL, rendered values and driver
    # messages never cross into the result object. Appended for positional
    # constructor compatibility.
    hook_outcomes: list[dict[str, Any]] = field(default_factory=list)
    # A staged destination may use row_errors.batch_index to identify failures
    # in one accumulated record set.  Most staged destinations do not promise
    # whether those indices are local to a stage() call or global, so retry
    # treats them conservatively.  Salesforce Bulk sets this only when every
    # failed-results CSV row mapped to exactly one submitted record; the
    # engine and retry can then safely use the corresponding record indices
    # even across chunks. When false, row_errors remain diagnostics only: the
    # engine must not use their best-effort indices to select an individual
    # record for the DLQ. False is the backwards-compatible, fail-closed
    # default.
    row_error_indices_trustworthy: bool = False
    # AI dry-run accounting (#1406). Prompt text is retained only when the
    # caller explicitly requests a local verbose preview, and is bounded and
    # redacted by the adapter helper.
    ai_rows: int = 0
    ai_input_tokens_estimate: int = 0
    ai_prompt_previews: list[str] = field(default_factory=list)
    # Safe prompt-source metadata for dry-run / JSON output. Never contains
    # prompt text or rendered rows.
    ai_prompt_source: dict[str, object] | None = None
    # AI model calls avoided by a matching durable sidecar entry (#1406).
    ai_rows_skipped_unchanged: int = 0
    # Non-fatal run warnings that must travel with the result. Appended after
    # all pre-existing fields so positional SyncResult construction remains
    # compatible.
    warnings: list[str] = field(default_factory=list)
    # Safe, provider-free metadata for the ADR 0032 snapshot/plan slice. Raw
    # post-mask rows are process-local and never stored here. Appended after
    # warnings so positional SyncResult construction remains compatible.
    ai_narrative: dict[str, Any] | None = None
    # Content-safe metadata for a non-fatal project ``on_run_end`` failure in
    # realtime entry points. Appended for positional-constructor compatibility.
    run_hook_failure: dict[str, object] | None = None
    # Rows accepted by the destination after their model output failed. This
    # is additive and intentionally separate from normal destination failures.
    # Kept after all pre-existing fields so positional SyncResult construction
    # retains the meaning of every existing slot.
    ai_rows_delivered_without_ai: int = 0
    # Subset of ``skipped``: rows whose schema-validated AI output did not
    # satisfy ``sync.ai.deliver_if``. These rows never reach a destination,
    # DLQ, or idempotency ledger. Appended for positional-constructor
    # compatibility.
    skipped_ai_filter: int = 0
    # Internal signal used by the sequential window driver.  It distinguishes
    # a fully consumed stream from an on_error=fail/contract/interruption break.
    _stream_consumed: bool = field(default=True, init=False, repr=False, compare=False)
    # PendingFlushCapable destinations have not durably accepted a successful
    # backfill batch until the window-boundary flush returns.  The engine keeps
    # ledger/audit mutations here until that acknowledgement succeeds; ordinary
    # destinations continue writing those records per batch.
    _deferred_ledger_keys: list[str] = field(
        default_factory=list, init=False, repr=False, compare=False
    )
    _deferred_audit_entries: list[AuditEntry] = field(
        default_factory=list, init=False, repr=False, compare=False
    )

    @property
    def total(self) -> int:
        return self.success + self.failed + self.skipped


@runtime_checkable
class Destination(Protocol):
    """Load records into an external service.

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).
    """

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Send a batch of records to the destination.

        Row-level failures are recorded in ``SyncResult.errors`` /
        ``row_errors`` — implementations MUST populate these rather than
        raise per-row, or the engine loses per-row error attribution
        entirely.

        Raises:
            Exception: an unrecoverable, batch-level failure (connection
                lost, auth rejected, API outage) — never caught by the
                engine; propagates and aborts the sync. Also raised, by
                convention (26 of the current SQL/API destinations do this;
                see ``bigquery.py``'s ``_insert`` for the reference shape),
                when ``sync_options.on_error == "fail"`` and at least one
                row failed: the batch's ``row_errors`` are still populated
                first, then the destination raises to abort the sync rather
                than silently continuing past a failure the operator asked
                to be fatal.
        """
        ...


def writes_disabled_reason(destination: object, destination_type: str) -> str | None:
    """Return the fail-closed reason for a destination that cannot write."""
    if getattr(destination, "writes_enabled", True) is False:
        return f"Destination {destination_type!r} does not support writes yet."
    return None


@runtime_checkable
class PendingFlushCapable(Protocol):
    """Optional acknowledgement hook for destinations with asynchronous sends.

    For windowed backfill, ``SyncResult.success`` means durably accepted by the
    target before ``load()``/``finalize()`` returns. A destination that buffers
    or asynchronously acknowledges writes implements this additive capability;
    the engine calls it before every window checkpoint. This stays separate
    from the frozen :class:`Destination` Protocol per ADR 0007.
    """

    def flush_pending(self) -> None:
        """Wait for pending target acknowledgements, raising on any failure."""
        ...


@runtime_checkable
class WindowedBackfillCapable(Protocol):
    """Destination whose replay behavior is safe for windowed backfill.

    This is an additive capability rather than a change to the frozen
    :class:`Destination` Protocol (ADR 0007). Destinations are unsupported by
    default: built-ins and plugins must explicitly declare the capability and
    may reject unsafe configuration modes with a specific reason.
    """

    @classmethod
    def backfill_unsupported_reason(cls, config: DestinationConfig) -> str | None:
        """Return ``None`` when ``config`` is replay-safe, otherwise why not."""

        ...


def windowed_backfill_unsupported_reason(
    destination: object, config: DestinationConfig
) -> str | None:
    """Return a fail-closed windowed-backfill support decision."""
    if not isinstance(destination, WindowedBackfillCapable):
        return (
            "the destination does not declare the WindowedBackfillCapable safety "
            "capability; built-ins and plugins default to unsupported"
        )
    reason = destination.backfill_unsupported_reason(config)
    if reason is not None and not isinstance(reason, str):
        return "the destination returned an invalid windowed-backfill capability decision"
    return reason


def ensure_windowed_backfill_destination(destination: object, config: DestinationConfig) -> None:
    """Raise with the destination type, reason, and declared support list."""
    reason = windowed_backfill_unsupported_reason(destination, config)
    if reason is None:
        return

    from drt.connectors.registry import windowed_backfill_destination_types

    supported = ", ".join(windowed_backfill_destination_types()) or "none"
    raise ValueError(
        f"Windowed backfill does not support destination type {config.type!r}: "
        f"{reason}. Supported destination types: {supported}."
    )


@dataclass
class TablePreparation:
    """Result of a read-only or executing managed-table pre-load check."""

    records: list[dict[str, Any]]
    ddl: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


@runtime_checkable
class ManagedDestinationTableCapable(Protocol):
    """Additive #760 capability for schema checks before the first write.

    This deliberately does not widen the frozen :class:`Destination` Protocol
    (ADR 0007). The engine discovers it structurally, just like the existing
    mode/write-policy capabilities.
    """

    def prepare_table(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
        *,
        dry_run: bool,
    ) -> TablePreparation:
        """Check/reconcile the table and return the records safe to write."""

        ...

    def reset_write_state(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Clear schema-preparation state after any real or preview run."""

        ...


@runtime_checkable
class ConnectionTestable(Protocol):
    """Optional destination capability for validating external connectivity.

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).
    """

    def test_connection(self, config: DestinationConfig) -> None:
        """Raise an exception if the destination cannot be reached."""
        ...


@runtime_checkable
class MatchPolicyCapable(Protocol):
    """Destination that honours ``sync.match_policy`` (#757).

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).

    ``match_policy: update_only | create_only`` narrows the per-row upsert to
    only-existing / only-new rows. Not every destination can express that
    (a bare append-only API, say), so support is an opt-in capability the
    engine checks structurally — ``isinstance(dest, MatchPolicyCapable)`` —
    before running a non-default policy. Destinations that don't implement it
    fail fast with a clear error instead of silently ignoring the policy
    (the same fail-fast philosophy as unsupported ``mirror`` configs).

    Implementations return the set of policies they honour so the engine can
    reject an unsupported *value* on an otherwise-capable destination.
    """

    def supported_match_policies(self) -> frozenset[str]:
        """Return the ``match_policy`` values this destination honours."""
        ...


@runtime_checkable
class WritePolicyCapable(Protocol):
    """Destination that honours ``sync.write_policy: fill_empty`` (#1238).

    Stability: Evolving (added after the v1.0 freeze as an additive capability, ADR 0007).

    ``fill_empty`` writes a column only when the destination's current value is NULL
    or an empty string. That needs either a read-before-write or a conditional update
    expression, so it is an opt-in capability the engine checks structurally; a
    destination that does not implement it fails fast rather than silently
    overwriting values the policy exists to protect.
    """

    def supported_write_policies(self) -> frozenset[str]:
        """Return the ``write_policy`` values this destination honours."""
        ...


@runtime_checkable
class ModeCapable(Protocol):
    """Destination that honours advanced ``sync.mode`` values (#1042).

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).

    ``sync.mode: replace | mirror`` requires destination-side machinery beyond
    the normal per-record load path. Not every destination provides that
    machinery (a SaaS API, say), so support is an opt-in capability the engine
    checks structurally — ``isinstance(dest, ModeCapable)`` — before running
    one of those modes. Destinations that don't implement it fail fast with a
    clear error instead of silently treating the requested mode as a normal
    load.

    Implementations return the subset of ``replace`` / ``mirror`` they honour
    so the engine can reject an unsupported *value* on an otherwise-capable
    destination. The always-safe ``full`` / ``incremental`` / ``upsert`` modes
    do not need to be declared.
    """

    def supported_modes(self) -> frozenset[str]:
        """Return the advanced ``sync.mode`` values this destination honours."""
        ...


@runtime_checkable
class StagedDestination(Protocol):
    """Destination that accumulates records, then uploads as a batch job.

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).

    Used for APIs that require file upload → job trigger → poll for completion
    (e.g. Salesforce Bulk API, Amazon Marketing Cloud).

    Engine calls stage() per batch, then finalize() once after all batches.
    """

    def stage(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Accumulate records for later upload.

        Raises:
            Exception: staging itself failed (e.g. local buffer/disk error).
                Row-level outcomes aren't known yet at this point — they
                surface later from ``finalize()``.
        """
        ...

    def finalize(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Upload staged file, trigger job, poll for completion.

        Job-level failure handling is not uniform across shipped
        implementations, and this Protocol does not mandate one — check
        the concrete destination's own docs/tests before assuming either
        shape:

        - The generic ``type: staged_upload`` destination
          (``staged_upload.py``) catches any exception raised during
          upload/trigger/poll and returns it as a failed ``SyncResult``
          (``failed=<count>``, ``errors=[...]``) rather than raising.
        - ``SalesforceBulkDestination`` (``salesforce_bulk.py``) raises
          ``RuntimeError`` directly on auth failure, job-creation failure,
          upload failure, or job-close failure — none of those become a
          ``SyncResult``.

        Raises:
            Exception: see above — some implementations raise on
                job-level failure, others convert it to a failed
                ``SyncResult`` instead.
        """
        ...


@runtime_checkable
class OrphanCleanup(Protocol):
    """Optional protocol for destinations that support orphan swap cleanup.

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).

    Kept separate from `Destination` so existing destination connectors
    remain valid without implementing cleanup methods.
    """

    def list_orphan_swap_tables(
        self,
        config: DestinationConfig,
        base_table: str,
        older_than: timedelta | None = None,
    ) -> list[str]:
        """List orphan shadow tables created by swap replace strategy.

        Returns fully qualified table names for connector-specific shadow swap
        tables for the given *base_table*. Implementations must match their
        exact shadow naming grammar rather than a broad suffix or prefix.

        Args:
            config: Destination configuration used to connect to the database.
            base_table: The current sync's base table name.
            older_than: Optional age filter in hours, if supported.

        Returns:
            List of fully qualified table names (schema.table) that are orphans.

        Raises:
            Exception: If the destination cannot query its catalog.

        Implementations MAY ignore *older_than* if the underlying DB
        cannot filter by age; callers should treat this as best-effort.
        """
        ...

    def drop_orphan_swap_tables(
        self, config: DestinationConfig, tables: list[str]
    ) -> tuple[list[str], list[str]]:
        """Drop the provided orphan swap tables.

        Returns a tuple of `(dropped, failed)` where each is a list of
        schema-qualified table names. Implementations MUST only drop
        tables that are known safe (e.g. end with "__drt_swap"). A single
        table's drop failure goes into `failed`, not raised — like
        `list_orphan_swap_tables`, only a catalog/connection-level failure
        that prevents attempting any drop at all should raise.

        Raises:
            Exception: If the destination cannot connect to attempt the
                drops at all.
        """
        ...


@runtime_checkable
class QueryableDestination(Protocol):
    """Optional destination capability backing ``drt test``'s per-sync
    validation queries (#469). A new, separate Protocol rather than an
    addition to ``Destination`` itself — per ADR 0007, adding a required
    method to an already-shipped Protocol breaks every existing
    implementer, so new capability goes here instead.

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).

    Replaces the old ``_QUERYABLE_TYPES`` config-class isinstance tuple that
    ``drt/destinations/query.py``'s ``is_queryable``/``get_table_name``/
    ``execute_test_query`` used to dispatch on: a new SQL destination gains
    ``drt test`` support by implementing these two methods, with no edit to
    ``query.py`` needed.

    **Scope note:** this covers ``drt test`` only. ``drt run --dry-run
    --diff``'s true-diff path (``drt/engine/diff.py``) and ``drt test
    --store-failures`` need more than this Protocol provides — they also
    call ``query.py``'s ``fetch_rows``/``fetch_rows_by_keys``/
    ``fetch_failing_rows``, which remain separately, config-class-dispatched
    (deliberately: their per-dialect coverage genuinely differs, e.g.
    ClickHouse has no keyed fetch). A destination implementing only this
    Protocol gets full ``drt test`` support but degrades gracefully — a
    sample-mode diff / a "could not store failure sample" warning, neither
    a crash — for those other two features, exactly as it did for any
    destination outside the original four before this Protocol existed.
    """

    def get_table_name(self, config: DestinationConfig) -> str:
        """Return the fully-qualified table name to run tests/diffs against.

        Pure formatting of ``config`` — no I/O, never raises.
        """
        ...

    def execute_test_query(self, config: DestinationConfig, query: str) -> int:
        """Run ``query`` against the destination and return a single int.

        Raises:
            Exception: connection or query failure.
        """
        ...


@runtime_checkable
class SqlHookDestination(Protocol):
    """Optional arbitrary-SQL hook capability for destinations.

    This is deliberately separate from the frozen :class:`Destination` and
    :class:`QueryableDestination` protocols.  A hook phase needs ordered
    statement execution, transaction handling, timeout and cancellation
    semantics; a scalar validation query is not that capability.
    """

    def execute_hook(
        self,
        statements: Sequence[HookExecutionStatement],
        config: DestinationConfig,
        context: Mapping[str, Any],
        query_tags: dict[str, str] | None,
    ) -> list[HookStatementOutcome]:
        """Execute one ordered hook phase and return safe statement outcomes."""


def is_sql_hook_destination(destination: object) -> TypeGuard[SqlHookDestination]:
    """Reject async or incompatible destination hook lookalikes defensively."""
    method = getattr(destination, "execute_hook", None)
    if not callable(method) or iscoroutinefunction(method) or isasyncgenfunction(method):
        return False
    try:
        parameters = list(signature(method).parameters.values())
    except (TypeError, ValueError):
        return False
    required = ("statements", "config", "context", "query_tags")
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


def is_sql_hook_destination_class(destination_class: type[Any]) -> bool:
    """Return whether a destination class declares the SQL-hook capability.

    The connector registry has the plugin class before it has an instance, so
    this mirrors :func:`is_sql_hook_destination` without constructing a
    destination (which may require credentials or network configuration).
    """
    method = getattr(destination_class, "execute_hook", None)
    if not callable(method) or iscoroutinefunction(method) or isasyncgenfunction(method):
        return False
    try:
        parameters = list(signature(method).parameters.values())
    except (TypeError, ValueError):
        return False
    required = ("self", "statements", "config", "context", "query_tags")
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


@runtime_checkable
class NativeIdempotencyCapable(Protocol):
    """Destination that wires ``destination.native_idempotency_key`` into its
    own ``load()`` for retry-safety against drt's per-destination retry (#277,
    #897).

    Stability: Public, **not yet frozen** (see ADR 0007's freeze-scope
    table — same status as ``ManagedTableCapable`` when it shipped: no
    destination implements this yet, so its method set hasn't been
    exercised against a real caller. The config field ships on every
    SaaS/SMTP/ads destination before any wiring lands, so ``drt validate``
    can warn when it's set on a type that still ignores it; see
    ``drt/cli/commands/validate.py``'s ``_find_ineffective_native_idempotency_keys``).

    Support is an opt-in capability the CLI checks structurally —
    ``isinstance(dest, NativeIdempotencyCapable)`` — rather than a
    hardcoded core-only type allowlist, so a plugin destination (registered
    via the #297 entry-point system) can wire this field into its own
    ``load()`` and correctly stop triggering the no-op warning without any
    change to drt-core, per AGENTS.md's registry-driven connector extension
    rule.
    """

    def supports_native_idempotency_key(self, config: DestinationConfig) -> bool:
        """Return whether ``native_idempotency_key`` is actually wired for
        *this* destination config.

        Takes the config (not just ``self``) so a destination whose wiring
        is conditional on a config value (e.g. ``rest_api``'s ``record``
        vs. ``body_mode: batch`` -- a per-record template is inapplicable
        in batch mode, see ``rest_api.py``) can answer precisely for the
        specific sync being validated, rather than being all-or-nothing at
        the type level.
        """
        ...


@runtime_checkable
class KeyedReadDestination(Protocol):
    """Optional capability: read the current state of rows by exact key, for ``drt plan``.

    A new, separate Protocol (ADR 0007: the frozen ``Destination`` is untouched) for
    SaaS destinations whose vendor API can answer "what exists today" for a list of
    keys (#472, ADR 0018). Only strongly consistent, exact-key reads qualify: a search
    endpoint is eventually consistent and would plan a *create* for a row that exists.
    Anything ambiguous or incomplete must raise, so the plan is unavailable rather than
    guessed.

    Stability: Provisional (introduced in v1.3).
    """

    def plan_key_columns(self, config: DestinationConfig) -> list[str]:
        """Columns of a planned row that identify it at the destination."""
        ...

    def plan_rows(
        self, records: list[dict[str, Any]], config: DestinationConfig
    ) -> list[dict[str, Any]]:
        """The rows as they would be written (after any destination-side mapping).

        Raises ``ValueError`` when a record cannot be mapped.
        """
        ...

    def max_read_batch(self, config: DestinationConfig) -> int:
        """How many keys one read call covers."""
        ...

    def read_current(
        self,
        config: DestinationConfig,
        keys: list[tuple[Any, ...]],
        columns: list[str],
        sync_options: SyncOptions,
        max_calls: int,
    ) -> tuple[list[dict[str, Any]], int]:
        """Existing rows and the number of physical vendor calls spent reading them."""
        ...

    def normalize_for_compare(self, column: str, value: Any) -> Any:
        """Reduce a value to the form the vendor stores, so equal data compares equal."""
        ...

    def normalize_key_for_compare(self, column: str, value: Any) -> Any:
        """Normalize a destination key solely for locating its current row."""
        ...


class ApiReadLimitExceeded(RuntimeError):
    """A destination refused a physical read attempt beyond the configured budget."""
