"""Shared sync runner for orchestrator integrations (Airflow, Prefect, Dagster).

Provides the pure `run_drt_sync()` helper and a framework-result variant used
by framework-specific wrappers.
Keep this free of any orchestrator dependency.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from drt._identifiers import new_run_id
from drt.destinations.base import SyncResult
from drt.engine.invocation import (
    InvocationHookService,
    SyncInvocationContext,
    get_watermark_storage,
    record_run_hook_failure,
    run_query_tags,
    run_sync_once,
)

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
    *,
    allow_hooks: bool = False,
    allow_ai_execution: bool = False,
) -> dict[str, Any]:
    """Run a drt sync and return the result as a dict.

    Designed to be called from orchestrator tasks (Airflow PythonOperator,
    Prefect @task, etc.). Returns a dict suitable for result passing. Hooks and
    the ``ai`` step remain refused by default; an integration owner may opt in
    explicitly in code with the two keyword-only flags below.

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
        allow_hooks: Explicit owner opt-in for SQL hook execution. This is an
            integration argument, never read from sync YAML; defaults to False.
        allow_ai_execution: Explicit owner opt-in for realtime AI execution.
            This is an integration argument, never read from sync YAML; defaults
            to False. ``claude_code`` remains refused outside ``drt run``.
            Set both approvals in your own code; do not forward run parameters
            or templated values into them.

    Returns:
        Dict with sync_name, status, rows_synced, rows_failed,
        duration_seconds, dry_run, errors.

    Raises:
        ValueError: If sync_name is not found.
    """
    result = _run_in_project_result(
        sync_name,
        project_dir,
        dry_run,
        profile,
        state_manager,
        hook_entry_point,
        allow_hooks=allow_hooks,
        allow_ai_execution=allow_ai_execution,
    )
    return _result_to_dict(sync_name, dry_run, result)


def run_drt_sync_result(
    sync_name: str,
    project_dir: str = ".",
    dry_run: bool = False,
    profile: str | None = None,
    state_manager: StateStore | None = None,
    hook_entry_point: str = "Airflow/Prefect",
    *,
    allow_hooks: bool = False,
    allow_ai_execution: bool = False,
    profile_config: Any | None = None,
    source: Any | None = None,
    sync_config: Any | None = None,
    execute_project_run_hooks: bool = True,
) -> SyncResult:
    """Run a sync for an integration that needs the internal result object.

    Framework integrations must project this result to their own safe
    observability surface. Prompt text, model output, and rendered hook SQL
    are intentionally not part of that surface.
    """
    return _run_in_project_result(
        sync_name,
        project_dir,
        dry_run,
        profile,
        state_manager,
        hook_entry_point,
        allow_hooks=allow_hooks,
        allow_ai_execution=allow_ai_execution,
        profile_config=profile_config,
        source=source,
        sync_config=sync_config,
        execute_project_run_hooks=execute_project_run_hooks,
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
    result = _run_in_project_result(
        sync_name,
        project_dir,
        dry_run,
        profile,
        state_manager,
        hook_entry_point,
        allow_hooks=allow_hooks,
        allow_ai_execution=allow_ai_execution,
    )
    return _result_to_dict(sync_name, dry_run, result)


def _run_in_project_result(
    sync_name: str,
    project_dir: str,
    dry_run: bool,
    profile: str | None,
    state_manager: StateStore | None,
    hook_entry_point: str,
    *,
    allow_hooks: bool,
    allow_ai_execution: bool,
    profile_config: Any | None = None,
    source: Any | None = None,
    sync_config: Any | None = None,
    execute_project_run_hooks: bool = True,
) -> SyncResult:
    from drt.config.credentials import secrets_project_dir

    # The gates downstream test truthiness, so a templated or configured
    # "false" would open them. Only a real bool counts as the owner's answer.
    for name, value in (("allow_hooks", allow_hooks), ("allow_ai_execution", allow_ai_execution)):
        if type(value) is not bool:
            raise TypeError(f"{name} must be True or False, got {type(value).__name__}.")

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
            profile_config,
            source,
            sync_config,
            execute_project_run_hooks,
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
    profile_config: Any | None = None,
    source_override: Any | None = None,
    sync_config: Any | None = None,
    execute_project_run_hooks: bool = True,
) -> SyncResult:
    from pydantic import ValidationError

    from drt.cli.main import _get_destination, _get_source, _resolve_profile_name
    from drt.config.base import ProjectConfig
    from drt.config.credentials import load_profile
    from drt.config.parser import format_validation_error, load_project, load_syncs
    from drt.config.sync_options import SyncConfig
    from drt.engine.sync import ensure_sync_hooks_allowed
    from drt.state.factory import build_state_bundle

    try:
        project = load_project(pdir)
        resolved_profile = _resolve_profile_name(profile, project.profile)
        prof = profile_config if profile_config is not None else load_profile(resolved_profile)
        syncs = load_syncs(pdir)
    except ValidationError as exc:
        raise ValueError(format_validation_error(exc)) from None

    matched = [s for s in syncs if s.name == sync_name]
    if not matched:
        raise ValueError(f"No sync named '{sync_name}' found in {pdir}")

    sync = sync_config if sync_config is not None else matched[0]
    from drt.ai import ensure_ai_execution_allowed, ensure_ai_provider_allowed_on_server

    ensure_ai_execution_allowed(
        sync,
        dry_run=dry_run,
        entrypoint="run" if allow_ai_execution else "serve",
        execution_enabled=allow_ai_execution and not dry_run,
    )
    ensure_ai_provider_allowed_on_server(sync, entrypoint=hook_entry_point)
    from drt.config.hooks import ensure_hook_configuration

    # The parser always returns ProjectConfig and SyncConfig. Keep the checks
    # defensive for alternate parser implementations without weakening the
    # validation path for real parsed integrations.
    if isinstance(project, ProjectConfig) and isinstance(sync, SyncConfig):
        ensure_hook_configuration(
            project,
            [sync],
            source_type=prof.type,
            allow_project_run_hooks=allow_hooks,
        )
    if isinstance(sync, SyncConfig):
        ensure_sync_hooks_allowed(
            sync,
            allow_hooks=allow_hooks,
            entry_point=hook_entry_point,
            project=project if isinstance(project, ProjectConfig) else None,
            source_type=prof.type,
            allow_project_run_hooks=allow_hooks,
        )
    source = source_override if source_override is not None else _get_source(prof)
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
        allow_project_run_hooks=allow_hooks,
        allow_ai_execution=allow_ai_execution,
        ai_entry_point="run" if allow_ai_execution else "serve",
        project=project,
    )

    def operation() -> SyncResult:
        return run_sync_once(
            sync,
            invocation_context,
            prof,
            destination_factory=_get_destination,
            watermark_factory=_watermark_storage,
        )

    if execute_project_run_hooks and allow_hooks:
        hook_service = InvocationHookService(
            source=source,
            profile=prof,
            project=project,
            run_id=invocation_context.run_id,
            project_variables=project.vars,
            query_tags=run_query_tags(project.query_tagging, invocation_context.run_id),
            dry_run=dry_run,
        )
        result = cast(
            SyncResult,
            hook_service.execute(
                operation,
                summarize=lambda value: (
                    [{"rows_synced": value.success}],
                    int(value.failed > 0),
                    value.skipped,
                    bool(getattr(value, "interrupted", False)),
                ),
            ),
        )
        if hook_service.end_error is not None:
            record_run_hook_failure(result, hook_service.end_error)
    else:
        result = operation()
    setattr(result, "_drt_ai_enabled", sync.sync.ai is not None)

    return result


def _result_to_dict(sync_name: str, dry_run: bool, result: SyncResult) -> dict[str, Any]:
    """Project a SyncResult to the content-safe orchestrator response shape."""
    response: dict[str, Any] = {
        "sync_name": sync_name,
        "status": (
            "success" if result.failed == 0 else "partial" if result.success > 0 else "failed"
        ),
        "rows_synced": result.success,
        "rows_failed": result.failed,
        "duration_seconds": result.duration_seconds,
        "dry_run": dry_run,
        "errors": result.errors[:10],
    }
    if result.hook_outcomes:
        response["hook_outcomes"] = [dict(outcome) for outcome in result.hook_outcomes]
    if getattr(result, "skipped_ai_filter", 0):
        response["rows_skipped_ai_filter"] = result.skipped_ai_filter
    if result.warnings:
        response["warnings"] = list(result.warnings)
    if result.run_hook_failure is not None:
        response["run_hook_failure"] = dict(result.run_hook_failure)
    if getattr(result, "_drt_ai_enabled", False):
        response["ai_rows"] = result.ai_rows
        response["ai_input_tokens_estimate"] = result.ai_input_tokens_estimate
    return response
