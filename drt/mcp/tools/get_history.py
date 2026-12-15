"""Implementation for the ``drt_get_history`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from drt.mcp._context import McpContext


def _history_entry_to_mcp_dict(entry: Any) -> dict[str, Any]:
    """Keep history metadata while replacing runtime text with categories."""
    result: dict[str, Any] = entry.to_json_dict()
    errors = result.get("errors", [])
    if isinstance(errors, list):
        result["errors"] = ["runtime" for _ in errors]
    else:
        result["errors"] = []
    result["cursor_value_used"] = None
    return result


def get_history(ctx: McpContext, sync_name: str | None = None, limit: int = 20) -> dict[str, Any]:
    from drt.state.factory import build_state_bundle

    entries = build_state_bundle(ctx.load_project_for_state(), ctx.project_dir).history.read(
        sync_name=sync_name, limit=limit
    )
    return {"entries": [_history_entry_to_mcp_dict(e) for e in entries]}
