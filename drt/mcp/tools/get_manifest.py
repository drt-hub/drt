"""Implementation for the ``drt_get_manifest`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from drt.mcp._context import McpContext


def _drop_embedded_runtime_errors(manifest: dict[str, Any]) -> dict[str, Any]:
    """Drop persisted exception text from the untrusted MCP manifest view.

    The docs builder still owns the CLI's established best-effort redaction.
    MCP needs a stronger, tool-local boundary because arbitrary record values
    and exception text are not reliably identifiable by a string sanitizer.
    """
    for sync in manifest.get("syncs", []):
        if not isinstance(sync, dict):
            continue
        state = sync.get("state")
        if isinstance(state, dict):
            state["last_error"] = None
        for run in sync.get("runs", []):
            if isinstance(run, dict):
                run["errors"] = []
    return manifest


def get_manifest(
    ctx: McpContext,
    include_state: bool = False,
    full_labels: bool = False,
    history_depth: int = 10,
    manifest_path: str | None = None,
) -> dict[str, Any]:
    from drt.docs.builder import build_manifest

    manifest = build_manifest(
        ctx.project_dir,
        include_state=include_state,
        full_labels=full_labels,
        history_depth=history_depth,
        manifest_path=Path(manifest_path) if manifest_path is not None else None,
    ).to_dict()
    return manifest if full_labels else _drop_embedded_runtime_errors(manifest)
