"""Invocation-level project hook execution for the supported CLI run path."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Literal

from drt.config.hooks import HookPhase, HookStatement, HookStatus, render_hook_sql
from drt.config.profiles import ProfileConfigLike
from drt.observability import get_tracer
from drt.observability.otel import safe_start_as_current_span
from drt.sources.base import (
    HookExecutionStatement,
    HookStatementOutcome,
    Source,
    SqlHookExecutionError,
    is_sql_hook_capable,
)


def run_project_hook(
    source: Source,
    profile: ProfileConfigLike,
    statements: Sequence[HookStatement] | None,
    *,
    phase: Literal["on_run_start", "on_run_end"],
    run_id: str,
    rows_synced: int,
    status: HookStatus,
    project_variables: Mapping[str, Any] | None,
    query_tags: dict[str, str] | None,
    dry_run: bool,
) -> list[HookStatementOutcome]:
    """Execute one project hook phase, or return no outcomes for dry-run.

    Run hooks use the same source capability and safe error boundary as
    per-sync source hooks. They are deliberately kept outside ``run_sync`` so
    the engine remains a single-sync primitive and every non-CLI entry point
    continues to reject project run hooks.
    """
    if not statements or dry_run:
        return []

    if not is_sql_hook_capable(source):
        outcome = HookStatementOutcome(phase, 1, "failed", 0.0, "unsupported_source_capability")
        _record_hook_span(outcome)
        raise SqlHookExecutionError(outcome) from None

    rendered: list[HookExecutionStatement] = []
    for index, statement in enumerate(statements, start=1):
        try:
            sql = render_hook_sql(
                statement,
                phase,
                run_id=run_id,
                rows_synced=rows_synced,
                status=status,
                project_variables=project_variables,
            )
        except Exception as exc:
            outcome = HookStatementOutcome(
                phase, index, "failed", 0.0, f"render:{type(exc).__name__}"
            )
            _record_hook_span(outcome)
            raise SqlHookExecutionError(outcome) from None
        rendered.append(HookExecutionStatement(sql, statement.timeout_seconds))

    try:
        outcomes = source.execute_hook(rendered, profile, {"phase": phase}, query_tags)
    except SqlHookExecutionError as exc:
        outcome = _safe_outcome(exc, phase=phase, index=1)
        _record_hook_span(outcome)
        raise SqlHookExecutionError(outcome) from None
    except Exception as exc:
        outcome = HookStatementOutcome(phase, 1, "failed", 0.0, type(exc).__name__)
        _record_hook_span(outcome)
        raise SqlHookExecutionError(outcome) from None
    except BaseException:
        raise

    if not _valid_outcomes(outcomes, len(rendered), phase):
        outcome = HookStatementOutcome(phase, 1, "failed", 0.0, "hook_outcome_invalid")
        _record_hook_span(outcome)
        raise SqlHookExecutionError(outcome) from None
    for outcome in outcomes:
        _record_hook_span(outcome)
    return outcomes


def _record_hook_span(outcome: HookStatementOutcome) -> None:
    """Emit only bounded hook metadata; tracing must never affect execution."""
    with safe_start_as_current_span(get_tracer(), "drt.sync.hook") as span:
        span.set_attribute("hook.phase", outcome.phase)
        span.set_attribute("hook.statement_index", outcome.index)
        span.set_attribute("hook.status", outcome.status)
        span.set_attribute("hook.duration_seconds", outcome.duration_seconds)
        if outcome.error_code is not None:
            span.set_attribute("hook.error_code", outcome.error_code)


def _valid_outcomes(outcomes: object, statement_count: int, phase: HookPhase) -> bool:
    if not isinstance(outcomes, list) or len(outcomes) != statement_count:
        return False
    for expected_index, outcome in enumerate(outcomes, start=1):
        if not isinstance(outcome, HookStatementOutcome):
            return False
        if (
            outcome.phase != phase
            or outcome.index != expected_index
            or outcome.status != "success"
            or outcome.error_code is not None
        ):
            return False
    return True


def _safe_outcome(
    exc: SqlHookExecutionError, *, phase: HookPhase, index: int
) -> HookStatementOutcome:
    raw = getattr(exc, "outcome", None)
    if not isinstance(raw, HookStatementOutcome):
        return HookStatementOutcome(phase, index, "failed", 0.0, "hook_execution_failed")
    status = raw.status if raw.status in {"failed", "timeout"} else "failed"
    safe_index = raw.index if isinstance(raw.index, int) and raw.index > 0 else index
    return HookStatementOutcome(phase, safe_index, status, raw.duration_seconds, raw.error_code)


def aggregate_run_hook_context(
    results: Sequence[Mapping[str, object]],
    *,
    failed: int,
    skipped: int,
    interrupted: bool,
) -> tuple[int, Literal["success", "partial", "failed", "interrupted"]]:
    """Return the ADR 0022 aggregate rows/status for ``on_run_end``."""
    rows_synced = sum(
        value for result in results if isinstance(value := result.get("rows_synced", 0), int)
    )
    if interrupted:
        status: Literal["success", "partial", "failed", "interrupted"] = "interrupted"
    elif failed == 0 and skipped == 0:
        status = "success"
    elif rows_synced > 0:
        status = "partial"
    else:
        status = "failed"
    return rows_synced, status
