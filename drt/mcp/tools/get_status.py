"""Implementation for the ``drt_get_status`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from drt.mcp.tools._retry_safety import is_delivery_unknown

if TYPE_CHECKING:
    from drt.mcp._context import McpContext


def get_status(
    ctx: McpContext,
    sync_name: str | None = None,
    check: bool = False,
    allow_empty: bool = False,
) -> dict[str, Any]:
    from drt.state.factory import build_state_bundle

    if allow_empty and not check:
        return {"error": "allow_empty only applies together with check=True."}

    bundle = build_state_bundle(ctx.load_project_for_state(), ctx.project_dir)
    # Status is still useful when one unrelated sync is malformed. The safe
    # loader keeps valid configs available and lets us omit only the details
    # that require parsing the invalid sync.
    sync_configs = {sync.name: sync for sync in ctx.load_syncs_safe().syncs}

    def state_payload(name: str, state: Any) -> dict[str, Any]:
        sync = sync_configs.get(name)
        payload: dict[str, Any] = {
            "last_run_at": state.last_run_at,
            "records_synced": state.records_synced,
            "status": state.status,
            "last_cursor_value": state.last_cursor_value,
            "error": state.error,
        }
        if sync is not None:
            payload["retry_creates"] = bool(getattr(sync.destination, "retry_creates", False))
            if sync.sync.dlq is not None and sync.sync.dlq.enabled:
                try:
                    count_delivery_unknown = getattr(bundle.dlq, "count_delivery_unknown", None)
                    if callable(count_delivery_unknown):
                        payload["delivery_unknown_count"] = count_delivery_unknown(name)
                    else:
                        # Preserve compatibility with third-party frozen DlqBackend
                        # implementations until they add the optional capability.
                        payload["delivery_unknown_count"] = sum(
                            is_delivery_unknown(entry.error_message)
                            for entry in bundle.dlq.read(name)
                        )
                except Exception:
                    # One broken backend read must not hide status for other syncs.
                    payload["delivery_unknown_count"] = None
        return payload

    if check:
        # Same verdict as `drt status --check` (#1224): freshness against
        # alerts.on_stale, read-only, from run history.
        from drt.engine.freshness import evaluate_freshness, has_failure
        from drt.state._integrity import collect_unreadable as collect_unreadable_evidence

        syncs = ctx.load_syncs_safe().syncs
        if sync_name:
            syncs = [s for s in syncs if s.name == sync_name]
            if not syncs:
                return {"error": f"No sync named '{sync_name}'."}
        with collect_unreadable_evidence() as unreadable:
            verdicts = evaluate_freshness(syncs, bundle.history, bundle.state.get_all())
        monitored = {v.sync_name for v in verdicts}
        return {
            # Fails closed: a check that monitored nothing is not "ok".
            "ok": (bool(verdicts) or allow_empty) and not has_failure(verdicts) and not unreadable,
            "unreadable_evidence": len(unreadable),
            "checked": len(verdicts),
            "unmonitored": sorted(s.name for s in syncs if s.name not in monitored),
            "syncs": [v.to_dict() for v in verdicts],
        }

    states = bundle.state.get_all()

    if sync_name:
        if sync_name not in states:
            return {"error": f"No state found for sync '{sync_name}'."}
        s = states[sync_name]
        return {sync_name: state_payload(sync_name, s)}

    return {name: state_payload(name, s) for name, s in states.items()}
