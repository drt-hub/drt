"""Implementation for the ``drt_dlq`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from drt.mcp.tools._retry_safety import error_summary, safe_dead_letter

if TYPE_CHECKING:
    from drt.mcp._context import McpContext


def dlq(ctx: McpContext, sync_name: str | None = None, limit: int = 20) -> dict[str, Any]:
    from drt.state.factory import build_state_bundle

    try:
        store = build_state_bundle(ctx.load_project_for_state(), ctx.project_dir).dlq
        if sync_name is None:
            return {"depths": store.all_depths()}

        depth = store.depth(sync_name)
        records = [safe_dead_letter(entry) for entry in store.read(sync_name)[:limit]]
    except Exception as exc:
        return error_summary(exc)
    return {
        "sync_name": sync_name,
        "depth": depth,
        "records": records,
        "truncated": depth > len(records),
    }
