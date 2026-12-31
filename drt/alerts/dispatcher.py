"""Routes AlertItems to per-type senders. Best-effort: never raises."""

from __future__ import annotations

import logging
from typing import Any

from drt.alerts.slack import send_slack_alert
from drt.alerts.webhook import send_webhook_alert
from drt.config.models import (
    AlertItem,
    AlertsConfig,
    SlackAlertConfig,
    WebhookAlertConfig,
)
from drt.destinations.base import SyncResult
from drt.sources.base import SqlHookExecutionError

logger = logging.getLogger(__name__)


def _backfill_alert_fields(result: SyncResult) -> dict[str, Any]:
    """Bounds-only aggregate context for one failed/degraded backfill alert."""
    summary = result.backfill
    if summary is None:
        return {}
    fields: dict[str, Any] = {
        "last_completed_checkpoint": summary.get("final_checkpoint"),
    }
    failed = summary.get("failed_window")
    if failed is not None:
        fields["failed_window_index"] = failed
    bounds = summary.get("failed_window_bounds")
    if isinstance(bounds, dict):
        fields["failed_window_low"] = bounds.get("low")
        fields["failed_window_high"] = bounds.get("high")
    return fields


def _backfill_alert_suffix(fields: dict[str, Any]) -> str:
    if "failed_window_low" not in fields or "failed_window_high" not in fields:
        return ""
    checkpoint = fields.get("last_completed_checkpoint")
    return (
        f"; backfill window [{fields['failed_window_low']}, "
        f"{fields['failed_window_high']}) failed; last checkpoint {checkpoint}"
    )


def build_context(
    sync_name: str,
    result: SyncResult,
    duration_s: float,
    started_at: str,
    exception: BaseException | None = None,
) -> dict[str, Any]:
    if isinstance(exception, SqlHookExecutionError):
        outcome = exception.outcome
        error = (
            f"hook {outcome.phase} statement {outcome.index} {outcome.status}"
            f" ({outcome.error_code or outcome.status}); details omitted"
        )
    elif exception is not None:
        error = f"{type(exception).__name__}: {exception}"
    elif result.errors:
        error = result.errors[0]
    else:
        error = "<no error message>"
    backfill_fields = _backfill_alert_fields(result)
    context = {
        "sync_name": sync_name,
        "error": error + _backfill_alert_suffix(backfill_fields),
        "rows_processed": result.success + result.failed,
        "duration_s": duration_s,
        "started_at": started_at,
        "run_id": result.run_id,
        "sync_run_id": result.sync_run_id,
        **backfill_fields,
    }
    if result.hook_outcomes:
        context["hook_outcomes"] = [dict(outcome) for outcome in result.hook_outcomes]
    return context


def build_degraded_context(
    sync_name: str,
    result: SyncResult,
    duration_s: float,
    started_at: str,
    tripped: list[Any],
) -> dict[str, Any]:
    """Context for an ``on_degraded`` alert (#784) — the tripped conditions.

    ``error`` reuses the existing message templates' field so a channel's
    default message renders a readable summary; ``conditions_tripped`` carries
    the structured detail for webhook JSON bodies.
    """
    summary = ", ".join(f"{t.metric} {t.actual} ({t.operator} {t.threshold})" for t in tripped)
    backfill_fields = _backfill_alert_fields(result)
    return {
        "sync_name": sync_name,
        "status": "degraded",
        "error": f"degraded — {summary}" + _backfill_alert_suffix(backfill_fields),
        "conditions_tripped": [
            {
                "metric": t.metric,
                "operator": t.operator,
                "threshold": t.threshold,
                "actual": t.actual,
            }
            for t in tripped
        ],
        "rows_processed": result.success + result.failed,
        "duration_s": duration_s,
        "started_at": started_at,
        "run_id": result.run_id,
        "sync_run_id": result.sync_run_id,
        **backfill_fields,
    }


def dispatch_targets(targets: list[AlertItem], context: dict[str, Any]) -> None:
    """Send *context* to each configured channel. Best-effort — never raises.

    Shared by ``on_failure`` and ``on_degraded`` (#784) so both events run
    through identical per-channel sending.
    """
    for target in targets:
        try:
            if isinstance(target, SlackAlertConfig):
                send_slack_alert(target, context)
            elif isinstance(target, WebhookAlertConfig):
                send_webhook_alert(target, context)
            else:
                logger.warning("Unknown alert type: %r", type(target).__name__)
        except Exception as exc:  # noqa: BLE001  — dispatch is best-effort
            logger.warning("Alert dispatch failed (%s): %s", type(target).__name__, exc)


def dispatch_alerts(
    alerts: AlertsConfig | None,
    event: str,
    context: dict[str, Any],
) -> None:
    if alerts is None:
        return
    dispatch_targets(getattr(alerts, event, []) or [], context)
