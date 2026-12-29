"""Implementation for the ``drt_get_manifest`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from drt.mcp._context import McpContext


def _drop_embedded_runtime_values(manifest: dict[str, Any]) -> dict[str, Any]:
    """Drop persisted exception and cursor values from the MCP manifest view.

    The docs builder still owns the CLI's established best-effort redaction.
    MCP needs a stronger, tool-local boundary because arbitrary record values
    and exception text are not reliably identifiable by a string sanitizer.
    ``full_labels`` controls labels only; runtime fields stay redacted.
    """
    for sync in manifest.get("syncs", []):
        if not isinstance(sync, dict):
            continue
        state = sync.get("state")
        if isinstance(state, dict):
            state["last_error"] = None
            if "last_cursor_value" in state:
                state["last_cursor_value"] = None
        for run in sync.get("runs", []):
            if isinstance(run, dict):
                run["errors"] = []
                if "cursor_value_used" in run:
                    run["cursor_value_used"] = None
    return manifest


def get_manifest(
    ctx: McpContext,
    include_state: bool = False,
    full_labels: bool = False,
    history_depth: int = 10,
    manifest_path: str | None = None,
) -> dict[str, Any]:
    from drt.docs.builder import build_manifest
    from drt.mcp._context import ManifestPathError, resolve_manifest_path_for_context

    try:
        safe_manifest_path = resolve_manifest_path_for_context(ctx, manifest_path)
    except ManifestPathError as exc:
        return {"error": str(exc), "code": "invalid_manifest_path"}

    try:
        manifest = build_manifest(
            ctx.project_dir,
            include_state=include_state,
            full_labels=full_labels,
            history_depth=history_depth,
            manifest_path=safe_manifest_path,
        ).to_dict()
    finally:
        safe_manifest_path.close()
    return _drop_embedded_runtime_values(manifest)
