"""Shared sync runner for orchestrator integrations (Airflow, Prefect, etc.).

Provides the pure `run_drt_sync()` helper used by framework-specific wrappers.
Keep this free of any orchestrator dependency.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from drt._identifiers import new_run_id
from drt.engine.invocation import SyncInvocationContext, get_watermark_storage, run_sync_once

if TYPE_CHECKING:
    from drt.config.sync_options import SyncConfig
    from drt.state.manager import StateStore


def _watermark_storage(sync: SyncConfig, project_dir: Path) -> Any:
    """Resolve a sync's configured watermark backend, or ``None``.

    Mirrors ``drt.cli._helpers.get_watermark_storage`` — duplicated rather
    than imported so this module stays free of the CLI's ``typer`` import
    graph, per the module docstring.
    """
    return get_watermark_storage(sync, project_dir)


def run_drt_sync(
    sync_name: str,
    project_dir: str = ".",
    dry_run: bool = False,
    profile: str | None = None,
    state_manager: StateStore | None = None,
    hook_entry_point: str = "Airflow/Prefect",
) -> dict[str, Any]:
    """Run a drt sync and return the result as a dict.

    Designed to be called from orchestrator tasks (Airflow PythonOperator,
    Prefect @task, etc.). Returns a dict suitable for result passing. SQL hooks
    and the ``ai`` step are always refused here: these callers have no
    server-owner setting that could approve them.

    Args:
        sync_name: Name of the sync to run.
        project_dir: Path to the drt project directory.
        dry_run: If True, extract but don't write to destination.
        profile: Override profile name (default: from drt_project.yml).
        state_manager: Share a state store across calls. Typed as the
            ``StateStore`` Protocol (#756) so a remote backend substitutes for
            the local one; ``LocalStateManager``'s thread-safety is an instance
            lock, so callers running syncs concurrently in one process
            (``drt serve``) must pass a shared instance. The default per-call
            instance is fine for one-run-per-process callers (Airflow, Prefect).

    Returns:
        Dict with sync_name, status, rows_synced, rows_failed,
        duration_seconds, dry_run, errors.

    Raises:
        ValueError: If sync_name is not found.
    """
    return _run_in_project(
        sync_name,
        project_dir,
        dry_run,
        profile,
        state_manager,
        hook_entry_point,
        allow_hooks=False,
        allow_ai_execution=False,
    )


def run_served_sync(
    sync_name: str,
    project_dir: str,
    dry_run: bool,
    profile: str | None,
    state_manager: StateStore | None,
    *,
    allow_hooks: bool,
    allow_ai_execution: bool,
) -> dict[str, Any]:
    """Run one sync for ``drt serve`` with the flags its owner started it with.

    Not part of the orchestrator API, and not re-exported by the wrappers.
    """
    return _run_in_project(
        sync_name,
        project_dir,
        dry_run,
        profile,
        state_manager,
        "drt serve",
        allow_hooks=allow_hooks,
        allow_ai_execution=allow_ai_execution,
    )


def _run_in_project(
    sync_name: str,
    project_dir: str,
    dry_run: bool,
    profile: str | None,
    state_manager: StateStore | None,
    hook_entry_point: str,
    *,
    allow_hooks: bool,
    allow_ai_execution: bool,
) -> dict[str, Any]:
    from drt.config.credentials import secrets_project_dir

    pdir = Path(project_dir).resolve()
    with secrets_project_dir(pdir):
        return _run_drt_sync_scoped(
            sync_name,
            pdir,
            dry_run,
            profile,
            state_manager,
            hook_entry_point,
            allow_hooks,
            allow_ai_execution,
        )


def _run_drt_sync_scoped(
    sync_name: str,
    pdir: Path,
    dry_run: bool,
    profile: str | None,
    state_manager: StateStore | None,
    hook_entry_point: str,
    allow_hooks: bool,
    allow_ai_execution: bool,
) -> dict[str, Any]:
    from pydantic import ValidationError

    from drt.cli.main import _get_source, _resolve_profile_name
    from drt.config.credentials import load_profile
    from drt.config.parser import format_validation_error, load_project, load_syncs
    from drt.engine.sync import ensure_sync_hooks_allowed
    from drt.state.factory import build_state_bundle

    try:
        project = load_project(pdir)
        resolved_profile = _resolve_profile_name(profile, project.profile)
        prof = load_profile(resolved_profile)
        syncs = load_syncs(pdir)
    except ValidationError as exc:
        raise ValueError(format_validation_error(exc)) from None

    matched = [s for s in syncs if s.name == sync_name]
    if not matched:
        raise ValueError(f"No sync named '{sync_name}' found in {pdir}")

    sync = matched[0]
    from drt.ai import ensure_ai_execution_allowed, ensure_ai_provider_allowed_on_server

    ensure_ai_execution_allowed(
        sync,
        dry_run=dry_run,
        entrypoint="run" if allow_ai_execution else "serve",
        execution_enabled=allow_ai_execution and not dry_run,
    )
    ensure_ai_provider_allowed_on_server(sync, entrypoint=hook_entry_point)
    from drt.config.hooks import ensure_hook_configuration

    ensure_hook_configuration(project, [sync], source_type=prof.type)
    ensure_sync_hooks_allowed(
        sync,
        allow_hooks=allow_hooks,
        entry_point=hook_entry_point,
        project=project,
        source_type=prof.type,
    )
    source = _get_source(prof)
    # Always build the bundle — even when the caller supplies their own
    # state_manager (shared-instance case, see the docstring) — so the DLQ
    # store below is available either way; only .state is overridden.
    bundle = build_state_bundle(project, pdir)
    state_mgr = state_manager if state_manager is not None else bundle.state
    invocation_context = SyncInvocationContext(
        source=source,
        state_mgr=state_mgr,
        history_mgr=bundle.history if project.history.enabled else None,
        dlq_store=bundle.dlq,
        history_retention_days=project.history.retention_days,
        json_mode=True,
        dry_run=dry_run,
        verbose=False,
        quiet=True,
        log_json=False,
        cursor_value=None,
        project_vars=project.vars,
        query_tagging=project.query_tagging,
        run_id=new_run_id(),
        idempotency_ledger=bundle.ledger,
        ai_cache=bundle.ai_cache,
        audit_trail=bundle.audit_trail,
        audit_fields=project.state.audit_trail.fields,
        audit_retain_days=project.state.audit_trail.retain_days or 30,
        project_dir=pdir,
        allow_hooks=allow_hooks,
        hook_entry_point=hook_entry_point,
        allow_ai_execution=allow_ai_execution,
        ai_entry_point="run" if allow_ai_execution else "serve",
        project=project,
    )
    result = run_sync_once(sync, invocation_context, prof, watermark_factory=_watermark_storage)

    status = "success" if result.failed == 0 else "partial" if result.success > 0 else "failed"

    response: dict[str, Any] = {
        "sync_name": sync_name,
        "status": status,
        "rows_synced": result.success,
        "rows_failed": result.failed,
        "duration_seconds": result.duration_seconds,
        "dry_run": dry_run,
        "errors": result.errors[:10],
    }
    if result.hook_outcomes:
        response["hook_outcomes"] = [dict(outcome) for outcome in result.hook_outcomes]
    if sync.sync.ai is not None:
        response["ai_rows"] = result.ai_rows
        response["ai_input_tokens_estimate"] = result.ai_input_tokens_estimate
    return response
