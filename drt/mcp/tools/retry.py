"""Implementation for the ``drt_retry`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from drt.mcp.tools._retry_safety import error_summary

if TYPE_CHECKING:
    from drt.mcp._context import McpContext


def retry(
    ctx: McpContext,
    sync_name: str,
    limit: int | None = None,
    dry_run: bool = False,
    clear: bool = False,
) -> dict[str, Any]:
    from drt.cli.commands.retry import replay_dead_letters

    if limit is not None and limit < 0:
        return {"error": "limit must be >= 0."}

    try:
        sync = ctx.find_sync(sync_name)
    except Exception as exc:
        return error_summary(exc)
    if sync is None:
        return {"error": f"No sync named '{sync_name}' found."}

    try:
        result = replay_dead_letters(
            sync,
            project=ctx.load_project_for_state(),
            limit=limit,
            dry_run=dry_run,
            clear=clear,
            project_dir=ctx.project_dir,
            hook_entry_point="MCP retry",
        )
    except Exception as exc:
        result = error_summary(exc)
    if isinstance(result.get("error"), str):
        # The staged retry path includes the destination's exception text in
        # its CLI-facing summary. MCP responses expose only stable categories
        # and counts; destination details must not cross this boundary.
        result = dict(result)
        error = result.get("error")
        result.pop("error", None)
        result.update(error_summary(error))
    result["retry_creates"] = bool(getattr(sync.destination, "retry_creates", False))
    return result
