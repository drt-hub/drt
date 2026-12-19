"""Safe, repository-local loading for ``sync.ai.prompt_file``."""

from __future__ import annotations

import errno
import hashlib
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from drt.templates.renderer import validate_sandboxed_template_syntax

MAX_PROMPT_FILE_BYTES = 1024 * 1024


@dataclass(frozen=True)
class PromptFileInfo:
    """Validated prompt-file metadata and text held only for the current run."""

    path: str
    byte_size: int
    sha256: str
    text: str

    @property
    def descriptor(self) -> dict[str, str]:
        return {"kind": "file", "path": self.path, "sha256": self.sha256}

    @property
    def metadata(self) -> dict[str, object]:
        return {**self.descriptor, "byte_size": self.byte_size}


def _path_error(message: str) -> ValueError:
    return ValueError(f"sync.ai.prompt_file: {message}")


def _normalise_relative_path(value: str) -> tuple[Path, str]:
    if not value or not value.strip():
        raise _path_error("path must not be empty.")
    if "\x00" in value:
        raise _path_error("path contains an invalid character.")
    if "\\" in value:
        raise _path_error("path must use project-relative '/' separators.")
    if "${" in value or "{{" in value or "}}" in value:
        raise _path_error("path must not contain environment-variable or Jinja expressions.")
    try:
        parsed = urlsplit(value)
    except ValueError:
        raise _path_error("path is not a valid project-relative path.") from None
    if parsed.scheme or value.startswith("//"):
        raise _path_error("path must be a project-relative file, not a URI.")
    if Path(value).is_absolute() or (len(value) >= 3 and value[1] == ":" and value[2] in "/\\"):
        raise _path_error("absolute paths are not allowed.")
    relative = Path(value)
    if any(part == ".." for part in relative.parts):
        raise _path_error("path traversal ('..') is not allowed.")
    if not relative.parts or relative == Path("."):
        raise _path_error("path must name a file below the project root.")
    return relative, relative.as_posix()


def _open_prompt_file(root: Path, relative: Path) -> tuple[int, list[int]]:
    """Open a path by directory descriptors without following symlinks."""
    no_follow = getattr(os, "O_NOFOLLOW", None)
    directory = getattr(os, "O_DIRECTORY", None)
    if no_follow is None or directory is None:
        raise _path_error("safe no-symlink reads are unsupported on this platform.")

    descriptors: list[int] = []
    try:
        root_fd = os.open(root, os.O_RDONLY | directory | no_follow)
        descriptors.append(root_fd)
        parent_fd = root_fd
        parts = list(relative.parts)
        for part in parts[:-1]:
            part_stat = os.stat(part, dir_fd=parent_fd, follow_symlinks=False)
            if stat.S_ISLNK(part_stat.st_mode):
                raise _path_error("symlinked files and directories are not allowed.")
            fd = os.open(part, os.O_RDONLY | directory | no_follow, dir_fd=parent_fd)
            descriptors.append(fd)
            parent_fd = fd
        final_stat = os.stat(parts[-1], dir_fd=parent_fd, follow_symlinks=False)
        if stat.S_ISLNK(final_stat.st_mode):
            raise _path_error("symlinked files and directories are not allowed.")
        if not stat.S_ISREG(final_stat.st_mode):
            raise _path_error("path is not a regular file.")
        file_fd = os.open(parts[-1], os.O_RDONLY | no_follow, dir_fd=parent_fd)
        return file_fd, descriptors
    except (FileNotFoundError, NotADirectoryError):
        _close_all(descriptors)
        raise _path_error("file does not exist.") from None
    except PermissionError:
        _close_all(descriptors)
        raise _path_error("file is not readable.") from None
    except ValueError:
        _close_all(descriptors)
        raise
    except OSError as exc:
        _close_all(descriptors)
        if exc.errno in {errno.ELOOP, errno.EMLINK}:
            raise _path_error("symlinked files and directories are not allowed.") from None
        raise _path_error("file could not be opened safely.") from None


def _close_all(descriptors: list[int]) -> None:
    for descriptor in reversed(descriptors):
        try:
            os.close(descriptor)
        except OSError:
            pass


def load_prompt_file(
    project_dir: Path,
    prompt_file: str,
    *,
    expected: PromptFileInfo | None = None,
) -> PromptFileInfo:
    """Read and validate one project-relative prompt file without symlink traversal."""
    relative, display_path = _normalise_relative_path(prompt_file)
    root = project_dir.resolve()
    file_fd: int | None = None
    parent_descriptors: list[int] = []
    try:
        file_fd, parent_descriptors = _open_prompt_file(root, relative)
        before = os.fstat(file_fd)
        if before.st_size > MAX_PROMPT_FILE_BYTES:
            raise _path_error(f"file exceeds the {MAX_PROMPT_FILE_BYTES}-byte limit.")
        data = b""
        while len(data) <= MAX_PROMPT_FILE_BYTES:
            chunk = os.read(file_fd, min(64 * 1024, MAX_PROMPT_FILE_BYTES + 1 - len(data)))
            if not chunk:
                break
            data += chunk
        after = os.fstat(file_fd)
        if (
            before.st_dev != after.st_dev
            or before.st_ino != after.st_ino
            or before.st_size != after.st_size
            or before.st_mtime_ns != after.st_mtime_ns
            or before.st_ctime_ns != after.st_ctime_ns
            or len(data) != after.st_size
        ):
            raise _path_error("file changed while it was being read.")
        if not data:
            raise _path_error("file must not be empty.")
        if b"\x00" in data:
            raise _path_error("file must contain UTF-8 text, not binary content.")
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            raise _path_error("file is not valid UTF-8.") from None
        try:
            validate_sandboxed_template_syntax(text)
        except ValueError as exc:
            raise _path_error(f"file contains invalid Jinja syntax: {exc}") from None
    except ValueError:
        raise
    except (OSError, UnicodeError):
        raise _path_error("file could not be read safely.") from None
    finally:
        if file_fd is not None:
            try:
                os.close(file_fd)
            except OSError:
                pass
        _close_all(parent_descriptors)

    info = PromptFileInfo(
        path=display_path,
        byte_size=len(data),
        sha256=hashlib.sha256(data).hexdigest(),
        text=text,
    )
    if expected is not None and info.descriptor != expected.descriptor:
        raise _path_error("file changed since configuration validation; reload the configuration.")
    return info
