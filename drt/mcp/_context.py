"""Shared context-loading helper for MCP tools (#723 part 1).

Extracted from ``drt/mcp/server.py``, where the same project-config /
sync-config setup was re-loaded inline by nearly every ``@mcp.tool()``
closure. ``McpContext`` centralizes that loading; each tool implementation
in ``drt/mcp/tools/`` takes a context instance and pulls only what it
already used to load — nothing is loaded eagerly, so a tool that never
touched sync config before this refactor still won't.

Lives at the same level as ``server.py`` and the ``tools/`` package —
mirrors ``drt/cli/_helpers.py`` sitting beside ``drt/cli/commands/``.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from drt.config.models import ProjectConfig, SyncConfig
    from drt.config.parser import SyncLoadResult


class ManifestPathError(ValueError):
    """A caller-supplied MCP manifest path is not project-contained."""


def resolve_manifest_path(project_dir: Path, manifest_path: str | Path | None = None) -> Path:
    """Resolve an MCP manifest path without permitting filesystem escapes.

    MCP clients may select an alternate dbt manifest, but the server must not
    let that selection read outside its project.  Keep diagnostics fixed and
    content-free: a filesystem exception can contain an untrusted path or
    other host details, so it must never be returned to the client.
    """
    candidate = Path("target/manifest.json") if manifest_path is None else Path(manifest_path)
    if candidate.is_absolute():
        raise ManifestPathError("manifest_path must be relative to the project directory.")

    try:
        base = project_dir.resolve()
        resolved = (base / candidate).resolve()
    except (OSError, RuntimeError):
        raise ManifestPathError("manifest_path could not be resolved safely.") from None

    if resolved == base or not resolved.is_relative_to(base):
        raise ManifestPathError("manifest_path must resolve inside the project directory.")
    return resolved


@dataclass
class McpContext:
    """Bundles a resolved ``project_dir`` with on-demand project/sync
    loaders. Each method mirrors an inline call an MCP tool used to make
    directly — same function, same arguments, just centralized.
    """

    project_dir: Path

    def load_project(self) -> ProjectConfig:
        from drt.config.parser import load_project

        return load_project(self.project_dir)

    def load_project_for_state(self) -> ProjectConfig:
        """Load backend config without making state reads require a project.

        State/history/DLQ tools historically worked against a standalone
        ``.drt`` directory. A missing project file therefore selects today's
        local default; a present file still goes through normal validation.
        """
        from drt.config.models import ProjectConfig

        if (self.project_dir / "drt_project.yml").exists():
            return self.load_project()
        return ProjectConfig(name="drt")

    def load_syncs(
        self,
        vars: dict[str, Any] | None = None,
        manifest_path: str | Path | None = None,
    ) -> list[SyncConfig]:
        from drt.config.parser import load_syncs

        if manifest_path is None:
            return load_syncs(self.project_dir, vars=vars)
        return load_syncs(self.project_dir, vars=vars, manifest_path=Path(manifest_path))

    def load_syncs_safe(self, manifest_path: str | Path | None = None) -> SyncLoadResult:
        from drt.config.parser import load_syncs_safe

        if manifest_path is None:
            return load_syncs_safe(self.project_dir)
        return load_syncs_safe(self.project_dir, manifest_path=Path(manifest_path))

    def find_sync(
        self,
        sync_name: str,
        vars: dict[str, Any] | None = None,
        manifest_path: str | Path | None = None,
    ) -> SyncConfig | None:
        """First sync named *sync_name* among ``load_syncs(vars=vars)``, or None."""
        return next(
            (
                s
                for s in self.load_syncs(vars=vars, manifest_path=manifest_path)
                if s.name == sync_name
            ),
            None,
        )


def _load_ctx(project_dir: Path) -> McpContext:
    """Build the shared context for one ``create_server()`` instance."""
    return McpContext(project_dir)
