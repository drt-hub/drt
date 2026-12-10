"""Implementation for the ``drt_get_manifest`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from drt.mcp.tools._retry_safety import error_summary, safe_mcp_output

if TYPE_CHECKING:
    from drt.mcp._context import McpContext


def get_manifest(
    ctx: McpContext,
    include_state: bool = False,
    full_labels: bool = False,
    history_depth: int = 10,
    manifest_path: str | None = None,
) -> dict[str, Any]:
    from drt.docs.builder import build_manifest

    try:
        return cast(
            dict[str, Any],
            safe_mcp_output(
                build_manifest(
                    ctx.project_dir,
                    include_state=include_state,
                    full_labels=full_labels,
                    history_depth=history_depth,
                    manifest_path=Path(manifest_path) if manifest_path is not None else None,
                ).to_dict()
            ),
        )
    except Exception as exc:
        return error_summary(exc)
