"""MCP manifest-path containment checks (#1386)."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("fastmcp", reason="requires drt-core[mcp]")

from drt.mcp._context import (  # noqa: E402
    DescriptorSafeManifestPath,
    ManifestPathError,
    McpContext,
    resolve_manifest_path,
)
from drt.mcp.server import create_server  # noqa: E402


async def _call(server: Any, tool_name: str, **kwargs: Any) -> Any:
    result = await server.call_tool(tool_name, kwargs)
    structured = result.structured_content
    if isinstance(structured, dict) and list(structured) == ["result"]:
        return structured["result"]
    return structured


def _write_project(project_dir: Path) -> None:
    (project_dir / "drt_project.yml").write_text("name: test-project\nprofile: default\n")
    (project_dir / "syncs").mkdir()
    (project_dir / "syncs" / "notify.yml").write_text(
        "name: notify\n"
        "model: ref('users')\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/hook\n"
    )


@pytest.mark.parametrize(
    "manifest_path",
    ["/tmp/manifest.json", "../outside.json"],
)
def test_resolve_manifest_path_rejects_absolute_and_parent_escape(
    tmp_path: Path, manifest_path: str
) -> None:
    with pytest.raises(ManifestPathError, match="manifest_path"):
        resolve_manifest_path(tmp_path, manifest_path)


def test_resolve_manifest_path_rejects_absolute_path_inside_project(tmp_path: Path) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")

    with pytest.raises(ManifestPathError, match="relative"):
        resolve_manifest_path(tmp_path, manifest)


def test_resolve_manifest_path_rejects_file_symlink_escape(tmp_path: Path) -> None:
    outside = tmp_path.parent / "outside-manifest.json"
    outside.write_text("{}")
    link = tmp_path / "manifest.json"
    try:
        link.symlink_to(outside)
    except OSError as exc:
        if getattr(exc, "winerror", None) == 1314:
            pytest.skip("symlink creation requires developer mode or admin on Windows")
        raise

    with pytest.raises(ManifestPathError, match="manifest_path"):
        resolve_manifest_path(tmp_path, "manifest.json")


def test_resolve_manifest_path_rejects_directory_symlink_escape(tmp_path: Path) -> None:
    outside = tmp_path.parent / "outside-manifest-dir"
    outside.mkdir()
    (outside / "manifest.json").write_text("{}")
    link = tmp_path / "artifacts"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError as exc:
        if getattr(exc, "winerror", None) == 1314:
            pytest.skip("symlink creation requires developer mode or admin on Windows")
        raise

    with pytest.raises(ManifestPathError, match="manifest_path"):
        resolve_manifest_path(tmp_path, "artifacts/manifest.json")


def test_resolve_manifest_path_rejects_hard_linked_manifest(tmp_path: Path) -> None:
    outside = tmp_path.parent / "outside-hard-linked-manifest.json"
    outside.write_text('{"secret": "must not be exposed"}')
    manifest = tmp_path / "manifest.json"
    try:
        os.link(outside, manifest)
    except OSError as exc:
        if getattr(exc, "winerror", None) in {1314, 17}:
            pytest.skip("hard-link creation is unavailable on this platform")
        raise

    with pytest.raises(ManifestPathError, match="hard-linked"):
        resolve_manifest_path(tmp_path, "manifest.json")


@pytest.mark.skipif(sys.platform == "win32", reason="symlink creation needs privileges on Windows")
def test_resolve_manifest_path_handles_symlink_loop_without_host_error(tmp_path: Path) -> None:
    os.symlink("loop-b", tmp_path / "loop-a")
    os.symlink("loop-a", tmp_path / "loop-b")

    try:
        resolved = resolve_manifest_path(tmp_path, "loop-a/manifest.json")
    except ManifestPathError as exc:
        assert "could not be resolved safely" in str(exc)
    else:
        assert resolved.is_relative_to(tmp_path.resolve())


def test_resolve_manifest_path_accepts_nested_project_file(tmp_path: Path) -> None:
    manifest = tmp_path / "artifacts" / "manifest.json"
    manifest.parent.mkdir()
    manifest.write_text("{}")

    assert resolve_manifest_path(tmp_path, "artifacts/manifest.json") == manifest.resolve()


def test_resolve_manifest_path_rejects_symlink_swap_before_descriptor_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"safe": true}')
    outside = tmp_path.parent / "outside-after-validation.json"
    outside.write_text('{"secret": "must not be read"}')
    real_open = os.open
    swapped = False

    def open_with_swap(
        path: object,
        flags: int,
        mode: int = 0o600,
        *,
        dir_fd: int | None = None,
    ) -> int:
        nonlocal swapped
        if path == "manifest.json" and dir_fd is not None and not swapped:
            manifest.unlink()
            manifest.symlink_to(outside)
            swapped = True
        return real_open(path, flags, mode, dir_fd=dir_fd)

    monkeypatch.setattr(os, "open", open_with_swap)

    with pytest.raises(ManifestPathError, match="manifest_path"):
        resolve_manifest_path(tmp_path, "manifest.json")
    assert swapped


def test_resolve_manifest_path_reads_open_inode_after_path_swap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"safe": true}')
    outside = tmp_path.parent / "outside-after-open.json"
    outside.write_text('{"secret": "must not be read"}')
    real_open = os.open
    swapped = False

    def open_then_swap(
        path: object,
        flags: int,
        mode: int = 0o600,
        *,
        dir_fd: int | None = None,
    ) -> int:
        nonlocal swapped
        fd = real_open(path, flags, mode, dir_fd=dir_fd)
        if path == "manifest.json" and dir_fd is not None and not swapped:
            manifest.unlink()
            manifest.symlink_to(outside)
            swapped = True
        return fd

    monkeypatch.setattr(os, "open", open_then_swap)

    safe_manifest_path = resolve_manifest_path(tmp_path, "manifest.json")
    try:
        assert safe_manifest_path.read_bytes() == b'{"safe": true}'
    finally:
        safe_manifest_path.close()
    assert swapped


def test_descriptor_safe_manifest_path_lifecycle(tmp_path: Path) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"safe": true}')

    safe_manifest_path = resolve_manifest_path(tmp_path, "manifest.json")
    assert isinstance(safe_manifest_path, DescriptorSafeManifestPath)
    assert not isinstance(safe_manifest_path, Path)
    assert safe_manifest_path.read_text() == '{"safe": true}'
    assert safe_manifest_path.exists()
    assert safe_manifest_path.is_file()
    assert safe_manifest_path.resolve() is safe_manifest_path
    safe_manifest_path.close()

    with pytest.raises(FileNotFoundError):
        safe_manifest_path.read_bytes()
    assert not safe_manifest_path.exists()
    assert not safe_manifest_path.is_file()


def test_descriptor_safe_manifest_path_is_path_like_without_path_subclassing(
    tmp_path: Path,
) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")
    safe_manifest_path = resolve_manifest_path(tmp_path, "manifest.json")
    try:
        same_path = DescriptorSafeManifestPath(safe_manifest_path.path, None)
        assert safe_manifest_path.name == "manifest.json"
        assert str(safe_manifest_path) == str(manifest)
        assert repr(safe_manifest_path).startswith("DescriptorSafeManifestPath(")
        assert os.fspath(safe_manifest_path) == str(manifest)
        assert safe_manifest_path == same_path
        assert safe_manifest_path == manifest
        assert safe_manifest_path != object()
        assert hash(safe_manifest_path) == hash(manifest)
    finally:
        safe_manifest_path.close()


def test_resolve_manifest_path_returns_closed_handle_for_missing_default(
    tmp_path: Path,
) -> None:
    safe_manifest_path = resolve_manifest_path(tmp_path)
    assert not safe_manifest_path.exists()
    assert not safe_manifest_path.is_file()
    safe_manifest_path.close()


def test_resolve_manifest_path_rejects_unsupported_descriptor_platform(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")
    monkeypatch.setattr("drt.mcp._context._OPEN_SUPPORTS_DIR_FD", False)

    with pytest.raises(ManifestPathError, match="unsupported"):
        resolve_manifest_path(tmp_path, "manifest.json")


def test_resolve_manifest_path_rejects_directory_and_empty_paths(tmp_path: Path) -> None:
    (tmp_path / "directory").mkdir()

    with pytest.raises(ManifestPathError, match="regular file"):
        resolve_manifest_path(tmp_path, "directory")
    with pytest.raises(ManifestPathError, match="file inside"):
        resolve_manifest_path(tmp_path, ".")


def test_resolve_manifest_path_normalizes_safe_parent_component(tmp_path: Path) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")

    safe_manifest_path = resolve_manifest_path(tmp_path, "nested/../manifest.json")
    safe_manifest_path.close()
    assert safe_manifest_path == manifest.resolve()


def test_context_manifest_path_stays_on_pinned_root_after_path_swap(tmp_path: Path) -> None:
    project_dir = tmp_path / "project"
    project_dir.mkdir()
    (project_dir / "manifest.json").write_text('{"safe": true}')
    ctx = McpContext(project_dir)

    moved_root = tmp_path / "moved-project"
    project_dir.rename(moved_root)
    project_dir.mkdir()
    (project_dir / "manifest.json").write_text('{"secret": "must not be read"}')

    safe_manifest_path = ctx.resolve_manifest_path("manifest.json")
    try:
        assert safe_manifest_path.read_bytes() == b'{"safe": true}'
    finally:
        safe_manifest_path.close()
        ctx.close()


def test_descriptor_safe_manifest_path_handles_fstat_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")
    safe_manifest_path = resolve_manifest_path(tmp_path, "manifest.json")

    real_fstat = os.fstat
    manifest_fd = safe_manifest_path._manifest_fd

    def fail_fstat(fd: int) -> os.stat_result:
        # Only the manifest descriptor fails: a global os.fstat failure also
        # breaks pytest's own capture/teardown on some Python versions (3.11).
        if fd == manifest_fd:
            raise OSError("gone")
        return real_fstat(fd)

    monkeypatch.setattr(os, "fstat", fail_fstat)
    try:
        assert not safe_manifest_path.exists()
        assert not safe_manifest_path.is_file()
    finally:
        safe_manifest_path.close()


def test_resolve_manifest_path_maps_open_value_error_to_safe_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_open(*args: Any, **kwargs: Any) -> int:
        raise ValueError("unsupported")

    monkeypatch.setattr(os, "open", fail_open)

    with pytest.raises(ManifestPathError, match="could not be resolved safely"):
        resolve_manifest_path(tmp_path, "manifest.json")


def test_resolve_manifest_path_maps_project_resolution_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_resolve(_self: Path) -> Path:
        raise OSError("unavailable")

    monkeypatch.setattr(Path, "resolve", fail_resolve)

    with pytest.raises(ManifestPathError, match="could not be resolved safely"):
        resolve_manifest_path(tmp_path, "manifest.json")


def test_resolve_manifest_path_handles_close_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")

    def fail_close(_fd: int) -> None:
        raise OSError("already closed")

    monkeypatch.setattr(os, "close", fail_close)
    safe_manifest_path = resolve_manifest_path(tmp_path, "manifest.json")
    safe_manifest_path.close()


def test_context_closes_explicit_manifest_handles(tmp_path: Path) -> None:
    _write_project(tmp_path)
    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}")
    ctx = McpContext(tmp_path)

    assert [sync.name for sync in ctx.load_syncs(manifest_path="manifest.json")] == ["notify"]
    assert ctx.load_syncs_safe(manifest_path="manifest.json").errors == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("tool_name", ["drt_validate", "drt_get_manifest"])
@pytest.mark.parametrize(
    "manifest_path",
    ["/tmp/manifest.json", "../outside.json"],
)
async def test_mcp_manifest_tools_return_structured_content_free_path_errors(
    tmp_path: Path, tool_name: str, manifest_path: str
) -> None:
    _write_project(tmp_path)
    sentinel = "manifest_contents_must_not_cross_mcp_boundary"
    outside = tmp_path.parent / "outside.json"
    outside.write_text(json.dumps({"secret": sentinel}))

    result = await _call(create_server(tmp_path), tool_name, manifest_path=manifest_path)

    assert "manifest_path" in str(result)
    assert sentinel not in str(result)
    if tool_name == "drt_validate":
        assert "manifest_path" in result["errors"]
    else:
        assert result["code"] == "invalid_manifest_path"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tool_name", "kwargs"),
    [
        ("drt_run_sync", {"sync_name": "notify"}),
        ("drt_plan", {"sync_name": "notify"}),
        ("drt_apply", {"plan_id": "plan-0000000000000000", "approved_by": "reviewer"}),
    ],
)
async def test_other_mcp_manifest_callers_reject_path_before_work(
    tmp_path: Path, tool_name: str, kwargs: dict[str, str]
) -> None:
    _write_project(tmp_path)

    result = await _call(
        create_server(tmp_path), tool_name, manifest_path="/tmp/manifest.json", **kwargs
    )

    assert result["code"] == "invalid_manifest_path"
    assert "manifest_path" in result["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize("tool_name", ["drt_validate", "drt_get_manifest"])
async def test_mcp_manifest_tools_reject_file_and_directory_symlink_escapes(
    tmp_path: Path, tool_name: str
) -> None:
    _write_project(tmp_path)
    sentinel = "symlink_manifest_contents_must_not_cross_mcp_boundary"
    outside_file = tmp_path.parent / f"outside-file-{tool_name}.json"
    outside_file.write_text(json.dumps({"secret": sentinel}))
    outside_dir = tmp_path.parent / f"outside-dir-{tool_name}"
    outside_dir.mkdir()
    (outside_dir / "manifest.json").write_text(json.dumps({"secret": sentinel}))

    try:
        (tmp_path / "file-link.json").symlink_to(outside_file)
        (tmp_path / "dir-link").symlink_to(outside_dir, target_is_directory=True)
    except OSError as exc:
        if getattr(exc, "winerror", None) == 1314:
            pytest.skip("symlink creation requires developer mode or admin on Windows")
        raise

    for manifest_path in ("file-link.json", "dir-link/manifest.json"):
        result = await _call(create_server(tmp_path), tool_name, manifest_path=manifest_path)
        assert "manifest_path" in str(result)
        assert sentinel not in str(result)


@pytest.mark.asyncio
@pytest.mark.parametrize("tool_name", ["drt_validate", "drt_get_manifest"])
async def test_mcp_manifest_tools_accept_real_project_relative_manifest(
    tmp_path: Path, tool_name: str
) -> None:
    _write_project(tmp_path)
    (tmp_path / "syncs" / "notify.yml").write_text(
        "name: notify\n"
        "model: ref('users')\n"
        "contract:\n"
        "  source: dbt\n"
        "  enforced: true\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/hook\n"
    )
    manifest = tmp_path / "artifacts" / "dbt-manifest.json"
    manifest.parent.mkdir()
    manifest.write_text(
        json.dumps(
            {
                "metadata": {"dbt_schema_version": "v12"},
                "nodes": {
                    "model.analytics.users": {
                        "resource_type": "model",
                        "name": "users",
                        "package_name": "analytics",
                        "relation_name": '"warehouse"."users"',
                        "config": {"contract": {"enforced": True}},
                        "columns": {
                            "id": {"name": "id", "data_type": "bigint"},
                        },
                    }
                },
            }
        )
    )

    result = await _call(
        create_server(tmp_path), tool_name, manifest_path="artifacts/dbt-manifest.json"
    )

    if tool_name == "drt_validate":
        assert result["valid"] == ["notify"]
        assert result["errors"] == {}
    else:
        assert [sync["name"] for sync in result["syncs"]] == ["notify"]
