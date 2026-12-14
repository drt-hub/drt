"""Implementation for the ``drt_get_status`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from drt.mcp.tools._retry_safety import error_summary, is_delivery_unknown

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

    try:
        bundle = build_state_bundle(ctx.load_project_for_state(), ctx.project_dir)
    except Exception as exc:
        return error_summary(exc)
    # Status is still useful when one unrelated sync is malformed. The safe
    # loader keeps valid configs available and lets us omit only the details
    # that require parsing the invalid sync.
    try:
        loaded = ctx.load_syncs_safe()
    except Exception as exc:
        return error_summary(exc)
    sync_configs = {sync.name: sync for sync in loaded.syncs}
    unparseable = set(getattr(loaded, "errors", {}))
    error_sync_names = getattr(loaded, "error_sync_names", {})
    unparseable.difference_update(error_sync_names)
    unparseable.update(error_sync_names.values())
    try:
        all_depths: dict[str, int] = cast(
            dict[str, int], getattr(bundle.dlq, "all_depths", lambda: {})()
        )
    except Exception as exc:
        # An unavailable DLQ is not an empty DLQ. Returning an explicit error
        # avoids reporting a misleading healthy/empty status.
        return {"error": "DLQ unavailable", **error_summary(exc)}

    def delivery_unknown_payload(name: str) -> int | None:
        try:
            count_delivery_unknown = getattr(bundle.dlq, "count_delivery_unknown", None)
            if callable(count_delivery_unknown):
                return int(count_delivery_unknown(name))
            return int(
                sum(is_delivery_unknown(entry.error_message) for entry in bundle.dlq.read(name))
            )
        except Exception:
            # One broken backend read must not hide status for other syncs.
            return None

    def state_payload(name: str, state: Any) -> dict[str, Any]:
        sync = sync_configs.get(name)
        payload: dict[str, Any] = {
            "last_run_at": state.last_run_at,
            "records_synced": state.records_synced,
            "status": state.status,
            "last_cursor_value": state.last_cursor_value,
        }
        if state.error:
            payload.update(error_summary(state.error))
        if name in unparseable:
            payload["status"] = "unparseable"
            payload["unparseable"] = True
        if sync is not None:
            payload["retry_creates"] = bool(getattr(sync.destination, "retry_creates", False))
        if name in all_depths or (
            sync is not None and sync.sync.dlq is not None and sync.sync.dlq.enabled
        ):
            payload["delivery_unknown_count"] = delivery_unknown_payload(name)
        return payload

    if check:
        # Same verdict as `drt status --check` (#1224): freshness against
        # alerts.on_stale, read-only, from run history.
        from drt.engine.freshness import evaluate_freshness, has_failure
        from drt.state._integrity import collect_unreadable as collect_unreadable_evidence

        syncs = loaded.syncs
        if sync_name:
            if sync_name in unparseable:
                syncs = []
            else:
                syncs = [s for s in syncs if s.name == sync_name]
            if not syncs and sync_name not in unparseable:
                return {"error": f"No sync named '{sync_name}'."}
        with collect_unreadable_evidence() as unreadable:
            try:
                states = bundle.state.get_all()
            except Exception as exc:
                return error_summary(exc)
            verdicts = evaluate_freshness(syncs, bundle.history, states)
        monitored = {v.sync_name for v in verdicts}
        unparseable_syncs = [
            {
                "sync": name,
                "state": "unparseable",
                "severity": "error",
                "unparseable": True,
                **error_summary(ValueError()),
            }
            for name in sorted(unparseable)
            if sync_name is None or name == sync_name
        ]
        verdict_dicts = [v.to_dict() for v in verdicts] + unparseable_syncs
        return {
            # Fails closed: a check that monitored nothing is not "ok".
            "ok": (
                (bool(verdict_dicts) or allow_empty)
                and not has_failure(verdicts)
                and not unparseable_syncs
                and not unreadable
            ),
            "unreadable_evidence": len(unreadable),
            "checked": len(verdict_dicts),
            "unmonitored": sorted(s.name for s in syncs if s.name not in monitored),
            "syncs": verdict_dicts,
        }

    try:
        states = bundle.state.get_all()
    except Exception as exc:
        return error_summary(exc)

    if sync_name:
        if sync_name not in states:
            if sync_name in unparseable:
                return {
                    sync_name: {
                        "status": "unparseable",
                        "unparseable": True,
                        **error_summary(ValueError()),
                    }
                }
            if sync_name in all_depths:
                return {
                    sync_name: {
                        "status": "unknown",
                        "delivery_unknown_count": delivery_unknown_payload(sync_name),
                    }
                }
            return {"error": f"No state found for sync '{sync_name}'."}
        s = states[sync_name]
        return {sync_name: state_payload(sync_name, s)}

    result = {name: state_payload(name, s) for name, s in states.items()}
    for name in sorted(set(all_depths) - states.keys()):
        result[name] = {
            "status": "unknown",
            "delivery_unknown_count": delivery_unknown_payload(name),
        }
    for name in sorted(unparseable - states.keys()):
        result[name] = {"status": "unparseable", "unparseable": True, **error_summary(ValueError())}
    return result
