"""Implementation for the ``drt_get_history`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from drt.mcp._context import McpContext


_RUNTIME_CURSOR_KEYS = frozenset(
    {
        "cursor",
        "cursor_value",
        "cursor_value_used",
        "last_cursor",
        "last_cursor_value",
        "checkpoint",
        "final_checkpoint",
        "watermark",
        "watermark_value",
        "last_watermark",
        "last_watermark_value",
        "start",
        "end",
        "ceiling",
        "low",
        "high",
        "lower",
        "upper",
        "from",
        "to",
        "bounds",
    }
)


def _is_runtime_cursor_key(key: object) -> bool:
    if not isinstance(key, str):
        return False
    normalized = key.casefold().replace("-", "_").replace(" ", "_")
    return (
        normalized in _RUNTIME_CURSOR_KEYS
        or normalized.endswith(("_cursor", "_watermark", "_checkpoint", "_bound", "_bounds"))
        or normalized.endswith(("_start", "_end", "_low", "_high"))
    )


def _redact_runtime_cursor_values(value: Any) -> Any:
    """Null cursor/watermark values without dropping safe history metadata."""
    if isinstance(value, dict):
        return {
            key: (
                _redact_runtime_cursor_values(item)
                if not _is_runtime_cursor_key(key) or isinstance(item, (dict, list))
                else None
            )
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_redact_runtime_cursor_values(item) for item in value]
    return value


def _history_entry_to_mcp_dict(entry: Any) -> dict[str, Any]:
    """Keep history metadata while replacing runtime text with categories."""
    result: dict[str, Any] = _redact_runtime_cursor_values(entry.to_json_dict())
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
