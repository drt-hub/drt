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

import errno
import os
import stat
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from drt.config.models import ProjectConfig, SyncConfig
    from drt.config.parser import SyncLoadResult


class ManifestPathError(ValueError):
    """A caller-supplied MCP manifest path is not project-contained."""


_OPEN_SUPPORTS_DIR_FD = os.open in os.supports_dir_fd


def _close_fd(fd: int) -> None:
    try:
        os.close(fd)
    except OSError:
        pass


@dataclass(eq=False)
class DescriptorSafeManifestPath:
    """A path-like name paired with an already-open manifest descriptor.

    This deliberately is not a ``pathlib.Path`` subclass.  Path subclasses
    have version-specific construction hooks on the supported Python
    versions, while this object only needs the small path/read API used by
    the dbt manifest loader.
    """

    path: Path
    _manifest_fd: int | None

    @property
    def name(self) -> str:
        return self.path.name

    def __str__(self) -> str:
        return str(self.path)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.path!r})"

    def __fspath__(self) -> str:
        return os.fspath(self.path)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, DescriptorSafeManifestPath):
            return self.path == other.path
        if isinstance(other, Path):
            return self.path == other
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.path)

    def is_absolute(self) -> bool:
        return self.path.is_absolute()

    def close(self) -> None:
        fd = self._manifest_fd
        if fd is not None:
            self._manifest_fd = None
            try:
                os.close(fd)
            except OSError:
                pass

    def __del__(self) -> None:
        self.close()

    def _duplicate_fd(self) -> int:
        fd = self._manifest_fd
        if fd is None:
            raise FileNotFoundError(str(self))
        return os.dup(fd)

    def read_bytes(self) -> bytes:
        with os.fdopen(self._duplicate_fd(), "rb") as stream:
            return stream.read()

    def read_text(
        self,
        encoding: str | None = None,
        errors: str | None = None,
    ) -> str:
        return self.read_bytes().decode(encoding or "utf-8", errors or "strict")

    def exists(self) -> bool:
        fd = self._manifest_fd
        if fd is None:
            return False
        try:
            os.fstat(fd)
        except (OSError, ValueError):
            return False
        return True

    def is_file(self) -> bool:
        fd = self._manifest_fd
        if fd is None:
            return False
        try:
            result = stat.S_ISREG(os.fstat(fd).st_mode)
        except (OSError, ValueError):
            return False
        return result

    def resolve(self, strict: bool = False) -> DescriptorSafeManifestPath:
        """Keep cache keys descriptor-backed; never resolve the path again."""
        del strict
        return self


def _require_descriptor_safe_open_support() -> tuple[int, int, int]:
    nofollow = getattr(os, "O_NOFOLLOW", None)
    cloexec = getattr(os, "O_CLOEXEC", None)
    directory = getattr(os, "O_DIRECTORY", None)
    if nofollow is None or cloexec is None or directory is None or not _OPEN_SUPPORTS_DIR_FD:
        raise ManifestPathError("manifest_path is unsupported on this platform.")
    return nofollow, cloexec, directory


def _pin_project_root(project_dir: Path) -> tuple[Path, int]:
    nofollow, cloexec, directory = _require_descriptor_safe_open_support()
    try:
        base = project_dir.resolve()
        root_fd = os.open(base, os.O_RDONLY | directory | nofollow | cloexec)
    except (OSError, RuntimeError, ValueError):
        raise ManifestPathError("manifest_path could not be resolved safely.") from None
    return base, root_fd


def _open_manifest_path(
    project_dir: Path,
    candidate: Path,
    *,
    allow_missing: bool,
    project_root_fd: int | None = None,
) -> DescriptorSafeManifestPath:
    nofollow, cloexec, directory = _require_descriptor_safe_open_support()
    # Normalize lexical `.` and `..` components before walking from the root
    # descriptor. Walking a `..` component directly could escape that root.
    parts: list[str] = []
    for part in candidate.parts:
        if part == "..":
            if not parts:
                raise ManifestPathError("manifest_path must resolve inside the project directory.")
            parts.pop()
        else:
            parts.append(part)
    if not parts:
        raise ManifestPathError("manifest_path must point to a file inside the project directory.")

    if project_root_fd is None:
        base, root_fd = _pin_project_root(project_dir)
    else:
        base = project_dir
        try:
            root_fd = os.dup(project_root_fd)
        except (OSError, ValueError):
            raise ManifestPathError("manifest_path could not be resolved safely.") from None

    current_fd: int | None = root_fd
    try:
        for index, part in enumerate(parts):
            flags = os.O_RDONLY | nofollow | cloexec
            if index < len(parts) - 1:
                flags |= directory
            next_fd = os.open(part, flags, dir_fd=current_fd)
            if current_fd is not None:
                _close_fd(current_fd)
            current_fd = next_fd

        assert current_fd is not None
        file_stat = os.fstat(current_fd)
        if not stat.S_ISREG(file_stat.st_mode):
            raise ManifestPathError("manifest_path must point to a regular file.")
        # Hard links make a file reachable from outside the project while it
        # still looks like a regular project-relative path. The MCP client
        # controls only ``manifest_path``; concurrent host filesystem writers
        # are outside the threat model, but this boundary closes that case too.
        if file_stat.st_nlink > 1:
            raise ManifestPathError("manifest_path must not be hard-linked.")
        result = DescriptorSafeManifestPath(base.joinpath(*parts), current_fd)
        current_fd = None
        return result
    except ManifestPathError:
        raise
    except OSError as exc:
        if allow_missing and exc.errno == errno.ENOENT:
            return DescriptorSafeManifestPath(base.joinpath(*parts), None)
        raise ManifestPathError("manifest_path could not be resolved safely.") from None
    except ValueError:
        raise ManifestPathError("manifest_path could not be resolved safely.") from None
    finally:
        if current_fd is not None:
            _close_fd(current_fd)


def resolve_manifest_path(
    project_dir: Path, manifest_path: str | Path | None = None
) -> DescriptorSafeManifestPath:
    """Resolve an MCP manifest path without permitting filesystem escapes.

    MCP clients may select an alternate dbt manifest, but the server must not
    let that selection read outside its project.  Keep diagnostics fixed and
    content-free: a filesystem exception can contain an untrusted path or
    other host details, so it must never be returned to the client.
    """
    candidate = Path("target/manifest.json") if manifest_path is None else Path(manifest_path)
    if candidate.is_absolute():
        raise ManifestPathError("manifest_path must be relative to the project directory.")

    return _open_manifest_path(project_dir, candidate, allow_missing=manifest_path is None)


@dataclass
class McpContext:
    """Bundles a resolved ``project_dir`` with on-demand project/sync
    loaders. Each method mirrors an inline call an MCP tool used to make
    directly — same function, same arguments, just centralized.
    """

    project_dir: Path
    _project_root_fd: int = field(init=False, repr=False)

    def __post_init__(self) -> None:
        # Resolve and pin the trusted project root once. Manifest calls below
        # duplicate this descriptor; they never re-resolve its pathname.
        self.project_dir, self._project_root_fd = _pin_project_root(self.project_dir)

    def close(self) -> None:
        fd = getattr(self, "_project_root_fd", None)
        if fd is not None:
            self._project_root_fd = -1
            try:
                os.close(fd)
            except OSError:
                pass

    def __del__(self) -> None:
        self.close()

    def resolve_manifest_path(
        self, manifest_path: str | Path | None = None
    ) -> DescriptorSafeManifestPath:
        candidate = Path("target/manifest.json") if manifest_path is None else Path(manifest_path)
        if candidate.is_absolute():
            raise ManifestPathError("manifest_path must be relative to the project directory.")
        return _open_manifest_path(
            self.project_dir,
            candidate,
            allow_missing=manifest_path is None,
            project_root_fd=self._project_root_fd,
        )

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
        manifest_path: str | Path | DescriptorSafeManifestPath | None = None,
    ) -> list[SyncConfig]:
        from drt.config.parser import load_syncs

        if manifest_path is None:
            safe_manifest_path = self.resolve_manifest_path()
            try:
                return load_syncs(self.project_dir, vars=vars, manifest_path=safe_manifest_path)
            finally:
                safe_manifest_path.close()
        if isinstance(manifest_path, DescriptorSafeManifestPath):
            return load_syncs(self.project_dir, vars=vars, manifest_path=manifest_path)
        safe_manifest_path = self.resolve_manifest_path(manifest_path)
        try:
            return load_syncs(self.project_dir, vars=vars, manifest_path=safe_manifest_path)
        finally:
            safe_manifest_path.close()

    def load_syncs_safe(
        self, manifest_path: str | Path | DescriptorSafeManifestPath | None = None
    ) -> SyncLoadResult:
        from drt.config.parser import load_syncs_safe

        if manifest_path is None:
            safe_manifest_path = self.resolve_manifest_path()
            try:
                return load_syncs_safe(self.project_dir, manifest_path=safe_manifest_path)
            finally:
                safe_manifest_path.close()
        if isinstance(manifest_path, DescriptorSafeManifestPath):
            return load_syncs_safe(self.project_dir, manifest_path=manifest_path)
        safe_manifest_path = self.resolve_manifest_path(manifest_path)
        try:
            return load_syncs_safe(self.project_dir, manifest_path=safe_manifest_path)
        finally:
            safe_manifest_path.close()

    def find_sync(
        self,
        sync_name: str,
        vars: dict[str, Any] | None = None,
        manifest_path: str | Path | DescriptorSafeManifestPath | None = None,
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


def resolve_manifest_path_for_context(
    ctx: McpContext, manifest_path: str | Path | None = None
) -> DescriptorSafeManifestPath:
    """Resolve through a pinned context, retaining compatibility with test doubles."""
    if isinstance(ctx, McpContext):
        return ctx.resolve_manifest_path(manifest_path)
    return resolve_manifest_path(ctx.project_dir, manifest_path)
