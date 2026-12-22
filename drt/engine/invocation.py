"""Shared per-sync invocation preparation.

This is the narrow seam shared by the supported realtime entry points.  The
engine remains the single-sync primitive; this module owns the preparation
that used to live only in ``drt.cli.commands.run._run_one`` so callers cannot
silently diverge on permissions, observers, state backends, hooks, or AI.

The caller still owns invocation-level concerns such as selection, output and
run-level hooks.  In particular, project ``on_run_start``/``on_run_end`` are
deliberately not implemented here (ADR 0022 PR 4 first slice).
"""

from __future__ import annotations

import threading
import types
from collections.abc import Callable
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
    idempotency_ledger: IdempotencyLedger | None = None
    ai_cache: AiCacheStore | None = None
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
    project: Any | None = None
    # This is a server-side setting.  It is never populated from MCP or HTTP
    # request arguments.  CLI `drt run` sets it true; MCP/serve default false.
    allow_ai_execution: bool = False
    # Keep fail-closed diagnostics for legacy integrations while allowing the
    # supported MCP/serve dry-run path to use the same non-spending AI gate as
    # the CLI when their server setting is enabled.
    ai_entry_point: str = "library"
    ai_client: Any | None = None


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


def _without_invocation_frames(exc: BaseException) -> types.TracebackType | None:
    """Keep shared-service frames out of CLI's legacy stage heuristic."""
    frames: list[types.TracebackType] = []
    current = exc.__traceback__
    while current is not None:
        if not current.tb_frame.f_code.co_filename.endswith("engine/invocation.py"):
            frames.append(current)
        current = current.tb_next
    rebuilt: types.TracebackType | None = None
    has_pipeline_frame = any(
        "/drt/" in frame.tb_frame.f_code.co_filename
        and not frame.tb_frame.f_code.co_filename.endswith("engine/invocation.py")
        for frame in frames
    )
    if not has_pipeline_frame:
        try:
            setattr(exc, "_drt_invocation_no_stage", True)
        except Exception:
            pass
    for frame in reversed(frames):
        rebuilt = types.TracebackType(rebuilt, frame.tb_frame, frame.tb_lasti, frame.tb_lineno)
    return rebuilt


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
    get_permission_checker().check(PermissionAction.RUN, sync.name)

    destination = (destination_factory or _get_destination)(sync)
    watermark_storage = (watermark_factory or get_watermark_storage)(sync, ctx.project_dir)
    observer = build_observer(sync, ctx, watermark_storage)
    if not ctx.run_id:
        ctx.run_id = new_run_id()

    try:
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
            idempotency_ledger=ctx.idempotency_ledger,
            ai_client=ctx.ai_client,
            ai_cache=ctx.ai_cache,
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
            allow_backfill_execution=ctx.allow_backfill_execution,
            backfill_start=ctx.backfill_start if sync.sync.backfill is not None else None,
            backfill_end=ctx.backfill_end if sync.sync.backfill is not None else None,
            ai_preview=ctx.verbose,
            allow_ai_execution=ctx.allow_ai_execution and not ctx.dry_run,
        )
    except BaseException as exc:
        raise exc.with_traceback(_without_invocation_frames(exc)) from None
