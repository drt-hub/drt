"""Implementation for the ``drt_test_profile`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``. Relative SQLite/DuckDB database paths are resolved against the
server's ``project_dir`` before connecting (#1243).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from drt.mcp.tools._retry_safety import error_summary, safe_error_text


def test_profile(name: str, project_dir: Path | None = None) -> dict[str, Any]:
    from drt.config.credentials import load_profile, resolve_profile_paths
    from drt.connectors.registry import get_source

    try:
        profile = resolve_profile_paths(load_profile(name), project_dir)
    except (FileNotFoundError, KeyError, ValueError) as e:
        return {"name": name, "ok": False, "error": safe_error_text(e), **error_summary(e)}

    try:
        source = get_source(profile)
        ok = source.test_connection(profile)
    except Exception as e:
        return {
            "name": name,
            "type": profile.type,
            "ok": False,
            "error": safe_error_text(e),
            **error_summary(e),
        }

    return {"name": name, "type": profile.type, "ok": bool(ok)}
