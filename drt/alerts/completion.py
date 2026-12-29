"""Shared post-run alert completion for CLI and MCP execution paths."""

from __future__ import annotations

import logging
from typing import Any

from drt.alerts.conditions import evaluate_conditions
from drt.alerts.dispatcher import build_degraded_context, dispatch_targets
from drt.config.models import AlertsConfig
from drt.destinations.base import SyncResult
from drt.state.dlq import DlqBackend

logger = logging.getLogger(__name__)


def complete_degraded_alerts(
    *,
    sync_name: str,
    alerts: AlertsConfig | None,
    result: SyncResult,
    dlq_store: DlqBackend,
    duration_s: float,
    started_at: str,
    dry_run: bool,
) -> list[dict[str, Any]]:
    """Evaluate and dispatch one aggregate ``on_degraded`` event.

    Callers invoke this exactly once after the engine returns its aggregate
    result.  Keeping the DLQ read and dispatch here gives CLI and MCP identical
    behavior without moving I/O into the engine boundary.  Monitoring remains
    best-effort and can never turn a completed sync into a failed one.
    """
    if dry_run or alerts is None or alerts.on_degraded is None:
        return []

    try:
        tripped = evaluate_conditions(
            result,
            dlq_store.depth(sync_name),
            alerts.on_degraded.conditions,
        )
        if not tripped:
            return []
        serialized = [
            {
                "metric": condition.metric,
                "operator": condition.operator,
                "threshold": condition.threshold,
                "actual": condition.actual,
            }
            for condition in tripped
        ]
        dispatch_targets(
            alerts.on_degraded.channels,
            build_degraded_context(
                sync_name=sync_name,
                result=result,
                duration_s=duration_s,
                started_at=started_at,
                tripped=tripped,
            ),
        )
        return serialized
    except Exception as exc:  # noqa: BLE001 — monitoring must never fail the run
        logger.warning("Degraded-condition evaluation failed for %r: %s", sync_name, exc)
        return []
