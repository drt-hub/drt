"""Shared invocation preparation and run-level lifecycle.

This is the narrow seam shared by the supported realtime entry points.  The
engine remains the single-sync primitive; this module owns the preparation
that used to live only in ``drt.cli.commands.run._run_one`` so callers cannot
silently diverge on permissions, observers, state backends, hooks, or AI.

The caller still owns selection and presentation.  ``InvocationHookService``
owns the once-per-invocation ``on_run_start``/``on_run_end`` barrier so the
realtime entry points cannot accidentally give project hooks different
lifecycle semantics.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from drt._identifiers import new_run_id

if TYPE_CHECKING:
    from drt.config.base import QueryTaggingConfig
    from drt.config.models import SyncConfig
    from drt.config.profiles import ProfileConfigLike
    from drt.destinations.base import Destination, StagedDestination, SyncResult
    from drt.sources.base import Source
    from drt.state.ai import AiCacheStore
    from drt.state.ai_batch import AiBatchStore
    from drt.state.audit_trail import ComplianceAuditTrail
    from drt.state.dlq import DlqBackend
    from drt.state.history import HistoryStore
    from drt.state.idempotency import IdempotencyLedger
    from drt.state.manager import StateStore


@dataclass
class SyncInvocationContext:
    """Preparation and execution options for one sync invocation.

    The presentation fields are retained because the CLI's existing
    ``_run_one`` handles output around this shared seam.  Non-CLI callers can
    use the same context with quiet/default values and receive the same engine
    ordering and safety gates.
    """

    source: Source
    state_mgr: StateStore
    history_mgr: HistoryStore | None
    dlq_store: DlqBackend
    history_retention_days: int
    json_mode: bool
    dry_run: bool
    verbose: bool
    quiet: bool
    log_json: bool
    cursor_value: str | None
    backfill_start: str | None = None
    backfill_end: str | None = None
    stop_event: threading.Event | None = None
    full_refresh: bool = False
    compute_diff: bool = False
    diff_limit: int = 20
    diff_fields: list[str] | None = None
    extract_limit: int | None = None
    vars: dict[str, Any] | None = None
    project_vars: dict[str, Any] | None = None
    query_tagging: QueryTaggingConfig | None = None
    run_id: str = ""
    sync_run_id: str | None = None
    idempotency_ledger: IdempotencyLedger | None = None
    ai_cache: AiCacheStore | None = None
    ai_batch: AiBatchStore | None = None
    audit_trail: ComplianceAuditTrail | None = None
    audit_fields: list[str] | None = None
    audit_retain_days: int = 30
    force_guards: bool = False
    reviewed_forced_guards: set[str] | None = None
    reviewed_guard_deletes: int | None = None
    reviewed_guard_baseline: int | None = None
    plan_id: str | None = None
    approved_by: str | None = None
    exact: bool | None = None
    project_dir: Path = Path(".")
    allow_backfill_execution: bool = False
    allow_hooks: bool = False
    hook_entry_point: str = "library"
    allow_project_run_hooks: bool = False
    # Apply may execute a source pre_extract hook after claiming a plan. Keep
    # the result here so the real sync can report it without executing twice.
    pre_extract_hook_already_run: bool = False
    pre_extract_hook_outcomes: list[Any] | None = None
    project: Any | None = None
    # This is a server-side setting.  It is never populated from MCP or HTTP
    # request arguments.  CLI `drt run` sets it true; MCP/serve default false.
    allow_ai_execution: bool = False
    # Keep fail-closed diagnostics for legacy integrations while allowing the
    # supported MCP/serve dry-run path to use the same non-spending AI gate as
    # the CLI when their server setting is enabled.
    ai_entry_point: str = "library"
    ai_client: Any | None = None


def invocation_failure_metadata(error: BaseException) -> dict[str, Any] | None:
    """Merge the bounded counts attached to a failed engine invocation.

    The CLI projects both metadata surfaces into its failure entry.  Keep the
    same order here: the generic sync metadata is applied first and the
    post-load metadata can add/override its fields when both are present.
    """
    from drt.engine import sync as sync_engine

    metadata: dict[str, Any] = {}
    for getter_name in ("sync_failure_metadata", "hook_failure_metadata"):
        getter = getattr(sync_engine, getter_name, None)
        if not callable(getter):
            continue
        attached = getter(error)
        if attached is not None:
            metadata.update(attached)
    return metadata or None


class InvocationHookService:
    """Run project hooks once around one realtime invocation.

    This service deliberately knows nothing about selection or destination
    dispatch.  Callers provide their own operation and, for the convenience of
    single-sync callers, may use :meth:`execute` to get the same start/end
    ordering and exception preservation as the CLI.  A dry-run still calls
    the service, but the underlying hook executor skips both phases.
    """

    def __init__(
        self,
        *,
        source: Source,
        profile: ProfileConfigLike,
        project: Any,
        run_id: str,
        project_variables: Mapping[str, Any] | None,
        query_tags: dict[str, str] | None,
        dry_run: bool,
        hook_executor: Callable[..., list[Any]] | None = None,
    ) -> None:
        self._source = source
        self._profile = profile
        self._project = project
        self._run_id = run_id
        self._project_variables = project_variables
        self._query_tags = query_tags
        self._dry_run = dry_run
        self._hook_executor = hook_executor
        self._started = False
        self._end_error: BaseException | None = None

    @property
    def started(self) -> bool:
        """Whether the start barrier completed and the end phase is eligible."""
        return self._started

    @property
    def end_error(self) -> BaseException | None:
        """The end-hook failure, if one occurred after a successful operation."""
        return self._end_error

    def start(self) -> list[Any]:
        """Run ``on_run_start`` and mark the invocation eligible for ``end``."""
        if self._dry_run:
            self._started = True
            return []
        from drt.engine.run_hooks import run_project_hook

        executor = self._hook_executor or run_project_hook
        outcomes = executor(
            self._source,
            self._profile,
            self._project.on_run_start,
            phase="on_run_start",
            run_id=self._run_id,
            rows_synced=0,
            status="running",
            project_variables=self._project_variables,
            query_tags=self._query_tags,
            dry_run=self._dry_run,
        )
        self._started = True
        return outcomes

    def end(
        self,
        results: Sequence[Mapping[str, object]],
        *,
        failed: int,
        skipped: int,
        interrupted: bool,
        invocation_completed: bool = True,
    ) -> list[Any]:
        """Run ``on_run_end`` after all submitted work has settled."""
        if not self._started:
            return []
        if self._dry_run:
            return []
        from drt.engine.run_hooks import aggregate_run_hook_context, run_project_hook

        rows_synced, status = aggregate_run_hook_context(
            results,
            failed=failed if invocation_completed else failed + 1,
            skipped=skipped,
            interrupted=interrupted,
        )
        if not invocation_completed and not interrupted:
            # The operation raised even if it had already delivered rows. The
            # counts are useful observability, but the invocation itself stays
            # failed rather than becoming a successful/partial completion.
            status = "failed"
        executor = self._hook_executor or run_project_hook
        return executor(
            self._source,
            self._profile,
            self._project.on_run_end,
            phase="on_run_end",
            run_id=self._run_id,
            rows_synced=rows_synced,
            status=status,
            project_variables=self._project_variables,
            query_tags=self._query_tags,
            dry_run=self._dry_run,
        )

    def execute(
        self,
        operation: Callable[[], Any],
        *,
        summarize: Callable[[Any], tuple[Sequence[Mapping[str, object]], int, int, bool]],
    ) -> Any:
        """Execute a single operation inside the run-hook lifecycle.

        A failure from the operation is re-raised after ``on_run_end`` has had
        its chance to run.  If the operation succeeds but the end hook fails,
        the value is returned and :attr:`end_error` exposes the invocation
        failure so the caller can report it alongside the completed work.
        """
        self.start()
        operation_error: BaseException | None = None
        operation_traceback: Any = None
        value: Any = None
        results: Sequence[Mapping[str, object]] = ()
        failed = 1
        skipped = 0
        interrupted = False
        completed = False
        try:
            value = operation()
            results, failed, skipped, interrupted = summarize(value)
            completed = True
        except BaseException as exc:
            operation_error = exc
            operation_traceback = exc.__traceback__
            failure_metadata = invocation_failure_metadata(exc)
            if failure_metadata is not None:
                results = [failure_metadata]
            if not isinstance(exc, Exception):
                failed = 0
                interrupted = True
        try:
            self.end(
                results,
                failed=failed,
                skipped=skipped,
                interrupted=interrupted,
                invocation_completed=completed,
            )
        except BaseException as exc:
            self._end_error = exc
            if operation_error is None:
                return value
        if operation_error is not None:
            raise operation_error.with_traceback(operation_traceback)
        return value


def run_query_tags(query_tagging: Any, run_id: str) -> dict[str, str] | None:
    """Build the invocation-level query tags used by project run hooks."""
    if not query_tagging.enabled:
        return None
    return {"app": "drt", **query_tagging.extra, "run_id": run_id}


def run_hook_failure_metadata(phase: str, error: BaseException) -> dict[str, object]:
    """Return bounded metadata for a failed project-level hook."""
    outcome = getattr(error, "outcome", None)
    outcome_phase = getattr(outcome, "phase", None)
    outcome_status = getattr(outcome, "status", None)
    outcome_error_code = getattr(outcome, "error_code", None)
    return {
        "phase": outcome_phase if isinstance(outcome_phase, str) else phase,
        "status": (
            outcome_status
            if outcome_status in {"failed", "timeout", "unknown", "skipped"}
            else "failed"
        ),
        "error_code": (
            outcome_error_code
            if isinstance(outcome_error_code, str) and outcome_error_code
            else type(error).__name__
        ),
    }


def record_run_hook_failure(result: SyncResult, error: BaseException) -> dict[str, object]:
    """Attach safe metadata for a non-fatal realtime end-hook failure.

    The sync has already delivered its rows when this is called.  Retrying the
    whole operation would therefore risk delivering them again, so realtime
    callers return the completed result and expose only bounded metadata.
    """
    metadata = run_hook_failure_metadata("on_run_end", error)
    result.run_hook_failure = metadata
    warning = "on_run_end hook failed after sync completion; details omitted."
    if warning not in result.warnings:
        result.warnings.append(warning)
    logging.getLogger(__name__).warning(
        "on_run_end hook failed after sync completion; returning the completed "
        "sync result (phase=%s, error_code=%s)",
        metadata["phase"],
        metadata["error_code"],
    )
    return metadata


def _get_destination(sync: SyncConfig) -> Destination | StagedDestination:
    from drt.connectors import get_destination

    return get_destination(sync.destination)


def get_watermark_storage(sync: SyncConfig, project_dir: Path) -> Any:
    """Build the configured watermark storage without importing CLI code."""
    from drt.state.watermark import (
        BigQueryWatermarkStorage,
        GCSWatermarkStorage,
        LocalWatermarkStorage,
    )

    watermark = sync.sync.watermark
    if watermark is None:
        return None
    if watermark.storage == "local":
        return LocalWatermarkStorage(project_dir)
    if watermark.storage == "gcs":
        assert watermark.bucket is not None
        assert watermark.key is not None
        return GCSWatermarkStorage(bucket=watermark.bucket, key=watermark.key)
    if watermark.storage == "bigquery":
        assert watermark.project is not None
        assert watermark.dataset is not None
        return BigQueryWatermarkStorage(project=watermark.project, dataset=watermark.dataset)
    return None


def build_observer(sync: SyncConfig, ctx: SyncInvocationContext, wm_storage: Any) -> Any:
    """Compose the default observer surface used by realtime callers."""
    from drt.engine.observer import (
        CompositeObserver,
        DlqObserver,
        LoggingObserver,
        StatePersistingObserver,
        registered_extra_observers,
    )

    checkpoint_observer = StatePersistingObserver(ctx.state_mgr, wm_storage)
    observers: list[Any] = [LoggingObserver(), checkpoint_observer]
    if not ctx.dry_run and not ctx.exact and sync.sync.dlq is not None and sync.sync.dlq.enabled:
        observers.append(DlqObserver(ctx.dlq_store, max_records=sync.sync.dlq.max_records))
    observers.extend(registered_extra_observers())
    return CompositeObserver(observers, checkpoint_observer=checkpoint_observer)


def run_sync_once(
    sync: SyncConfig,
    ctx: SyncInvocationContext,
    profile: ProfileConfigLike,
    *,
    destination_factory: Callable[[SyncConfig], Destination | StagedDestination] | None = None,
    watermark_factory: Callable[[SyncConfig, Path], Any] | None = None,
) -> SyncResult:
    """Prepare and execute one sync with the shared realtime contract.

    Factories are injectable so the CLI keeps its established monkeypatch and
    extension seams; the default path is registry-backed and CLI-independent.
    """
    from drt.ai import ensure_ai_execution_allowed
    from drt.engine.group_summary_artifact import write_group_summary_artifact
    from drt.engine.narrative_artifact import write_narrative_artifact
    from drt.engine.sync import run_sync
    from drt.security import PermissionAction, get_permission_checker

    # `drt run` and server-owned MCP/serve opt-ins use the same AI gate.  A
    # dry-run is allowed to inspect/preview AI configuration but never enables
    # provider execution, matching the CLI's `allow_ai_execution=not dry_run`.
    ai_entry_point = "run" if ctx.allow_ai_execution else ctx.ai_entry_point
    ensure_ai_execution_allowed(
        sync,
        dry_run=ctx.dry_run,
        entrypoint=ai_entry_point,
        execution_enabled=ctx.allow_ai_execution and not ctx.dry_run,
    )
    if sync.sync.ai is not None and sync.sync.ai.mode == "batch" and ctx.ai_entry_point != "run":
        raise ValueError(
            "sync.ai mode: batch is supported only by `drt run`; MCP, serve, "
            "library/orchestrator, plan/apply, and retry do not submit batches."
        )
    get_permission_checker().check(PermissionAction.RUN, sync.name)

    destination = (destination_factory or _get_destination)(sync)
    watermark_storage = (watermark_factory or get_watermark_storage)(sync, ctx.project_dir)
    observer = build_observer(sync, ctx, watermark_storage)
    if not ctx.run_id:
        ctx.run_id = new_run_id()

    return run_sync(
        sync,
        ctx.source,
        destination,
        profile,
        ctx.project_dir,
        ctx.dry_run,
        ctx.state_mgr,
        watermark_storage=watermark_storage,
        cursor_value_override=(ctx.cursor_value if sync.sync.mode == "incremental" else None),
        history_manager=ctx.history_mgr,
        history_retention_days=ctx.history_retention_days,
        stop_event=ctx.stop_event,
        compute_diff=ctx.compute_diff,
        diff_limit=ctx.diff_limit,
        diff_fields=ctx.diff_fields,
        observer=observer,
        extract_limit=ctx.extract_limit,
        vars=ctx.vars,
        project_vars=ctx.project_vars,
        project=ctx.project,
        query_tagging=ctx.query_tagging,
        run_id=ctx.run_id,
        sync_run_id=ctx.sync_run_id,
        idempotency_ledger=ctx.idempotency_ledger,
        ai_client=ctx.ai_client,
        ai_cache=ctx.ai_cache,
        ai_batch=ctx.ai_batch,
        group_summary_artifact_writer=write_group_summary_artifact,
        narrative_artifact_writer=write_narrative_artifact,
        audit_trail=ctx.audit_trail,
        audit_fields=ctx.audit_fields,
        audit_retain_days=ctx.audit_retain_days,
        force_guards=ctx.force_guards,
        reviewed_forced_guards=ctx.reviewed_forced_guards,
        reviewed_guard_deletes=ctx.reviewed_guard_deletes,
        reviewed_guard_baseline=ctx.reviewed_guard_baseline,
        plan_id=ctx.plan_id,
        approved_by=ctx.approved_by,
        exact=ctx.exact,
        full_refresh=ctx.full_refresh,
        allow_hooks=ctx.allow_hooks,
        hook_entry_point=ctx.hook_entry_point,
        allow_project_run_hooks=ctx.allow_project_run_hooks,
        pre_extract_hook_already_run=ctx.pre_extract_hook_already_run,
        pre_extract_hook_outcomes=ctx.pre_extract_hook_outcomes,
        allow_backfill_execution=ctx.allow_backfill_execution,
        backfill_start=ctx.backfill_start if sync.sync.backfill is not None else None,
        backfill_end=ctx.backfill_end if sync.sync.backfill is not None else None,
        ai_preview=ctx.verbose,
        allow_ai_execution=ctx.allow_ai_execution and not ctx.dry_run,
        ai_entry_point=ctx.ai_entry_point,
    )
