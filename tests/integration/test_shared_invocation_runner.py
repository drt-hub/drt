"""ADR 0022 PR 4 first-slice parity across realtime entry points."""

from __future__ import annotations

import logging
import sqlite3
from pathlib import Path
from typing import Any

import pytest
import yaml

from drt.ai import AiOutcome, FakeAiClient
from drt.config.credentials import load_profile
from drt.config.parser import load_project, load_syncs
from drt.integrations._runner import run_drt_sync, run_served_sync
from drt.mcp._context import McpContext
from drt.mcp.tools.run_sync import run_sync as mcp_run_sync
from drt.state.factory import build_state_bundle


def _serve(
    project_dir: Path, *, dry_run: bool = False, hooks: bool = False, ai: bool = False
) -> dict[str, Any]:
    """Call the path `drt serve` uses, with the owner flags off unless given."""
    return run_served_sync(
        "users",
        str(project_dir),
        dry_run,
        None,
        None,
        allow_hooks=hooks,
        allow_ai_execution=ai,
    )


def _write_project(
    tmp_path: Path,
    *,
    with_ai: bool = True,
    with_hooks: bool = True,
    with_project_hooks: bool = False,
    deliver_if: bool = False,
) -> tuple[Path, Path]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    database = tmp_path / "source.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE users (id INTEGER, name TEXT)")
        connection.execute("INSERT INTO users VALUES (1, 'Ada')")

    (tmp_path / "profiles.yml").write_text(
        yaml.safe_dump({"default": {"type": "sqlite", "database": str(database)}})
    )
    project_config: dict[str, Any] = {"name": "parity", "version": "1", "profile": "default"}
    if with_project_hooks:
        project_config.update(
            {
                "on_run_start": [
                    {"sql": "CREATE TABLE run_hook_log (marker TEXT)"},
                    {"sql": "INSERT INTO run_hook_log VALUES ('start')"},
                ],
                "on_run_end": [{"sql": "INSERT INTO run_hook_log VALUES ('end-{{ status }}')"}],
            }
        )
    (tmp_path / "drt_project.yml").write_text(yaml.safe_dump(project_config))
    sync = {
        "name": "users",
        "model": "SELECT id, name FROM users ORDER BY id",
        "destination": {
            "type": "file",
            "path": str(tmp_path / "output.jsonl"),
            "format": "jsonl",
        },
        "sync": {
            "batch_size": 10,
        },
    }
    if with_hooks:
        sync["sync"]["hooks"] = {
            "pre_extract": [
                {"sql": "CREATE TABLE hook_log (marker TEXT)"},
                {"sql": "INSERT INTO hook_log VALUES ('pre_extract')"},
            ]
        }
    if with_ai:
        sync["sync"]["ai"] = {
            "provider": "anthropic",
            "mode": "realtime",
            "model": "test-model",
            "prompt": "Classify {{ row.name }}",
            "output_schema": {
                "type": "object",
                "properties": {"label": {"type": "string"}},
                "required": ["label"],
            },
        }
        if deliver_if:
            sync["sync"]["ai"]["deliver_if"] = {"path": "label", "equals": "keep"}
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(yaml.safe_dump(sync))
    return tmp_path, database


def _fake_client() -> FakeAiClient:
    return FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))


class _ExplodingAiClient(FakeAiClient):
    def estimate_tokens(self, request: Any) -> int:
        del request
        raise AssertionError("token counting must be gated")

    def generate(self, request: Any) -> AiOutcome:
        del request
        raise AssertionError("generation must be gated")


def _source_hook_log(database: Path) -> list[str]:
    with sqlite3.connect(database) as connection:
        try:
            return [row[0] for row in connection.execute("SELECT marker FROM hook_log")]
        except sqlite3.OperationalError:
            return []


def _project_hook_log(database: Path) -> list[str]:
    with sqlite3.connect(database) as connection:
        try:
            return [row[0] for row in connection.execute("SELECT marker FROM run_hook_log")]
        except sqlite3.OperationalError:
            return []


def _run_cli(project_dir: Path, client: FakeAiClient) -> dict[str, Any]:
    from drt.cli.commands.run import _run_one, _RunContext

    project = load_project(project_dir)
    sync = load_syncs(project_dir)[0]
    profile = load_profile("default", config_dir=project_dir)
    bundle = build_state_bundle(project, project_dir)
    context = _RunContext(
        source=__import__("drt.sources.sqlite", fromlist=["SQLiteSource"]).SQLiteSource(),
        state_mgr=bundle.state,
        history_mgr=bundle.history,
        dlq_store=bundle.dlq,
        history_retention_days=project.history.retention_days,
        json_mode=True,
        dry_run=False,
        verbose=False,
        quiet=True,
        log_json=False,
        cursor_value=None,
        project_dir=project_dir,
        project_vars=project.vars,
        query_tagging=project.query_tagging,
        run_id="cli-parity",
        ai_cache=bundle.ai_cache,
        ai_client=client,
        allow_hooks=True,
        hook_entry_point="drt run",
        allow_ai_execution=True,
        ai_entry_point="run",
        project=project,
    )
    _name, entry, had_error = _run_one(sync, context, profile)
    assert not had_error
    return entry


def _run_mcp(
    project_dir: Path, client: FakeAiClient, monkeypatch: pytest.MonkeyPatch
) -> dict[str, Any]:
    # The client is injected at the shared engine seam; it is not an MCP tool
    # argument and therefore cannot be supplied by a remote caller.
    from drt.engine import sync as sync_module

    monkeypatch.setattr(sync_module, "get_ai_client", lambda _config: client)
    return mcp_run_sync(
        McpContext(project_dir),
        "users",
        allow_hooks=True,
        allow_ai_execution=True,
    )


def _run_serve(
    project_dir: Path, client: FakeAiClient, monkeypatch: pytest.MonkeyPatch
) -> dict[str, Any]:
    from drt.engine import sync as sync_module

    monkeypatch.setattr(sync_module, "get_ai_client", lambda _config: client)
    return _serve(project_dir, hooks=True, ai=True)


def test_cli_mcp_serve_share_hook_ai_order_and_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    results: list[dict[str, Any]] = []
    logs: list[list[str]] = []
    states: list[str | None] = []

    for name in ("cli", "mcp", "serve"):
        project_dir, database = _write_project(tmp_path / name)
        monkeypatch.setattr(
            "drt.config.credentials._config_dir",
            lambda override=None, project_dir=project_dir: project_dir,
        )
        client = _fake_client()
        # CLI receives the client directly; MCP/serve use the same server-side
        # fake at the engine factory seam.
        result = (
            _run_cli(project_dir, client)
            if name == "cli"
            else _run_mcp(project_dir, client, monkeypatch)
            if name == "mcp"
            else _run_serve(project_dir, client, monkeypatch)
        )
        results.append(result)
        logs.append(_source_hook_log(database))
        from drt.state.manager import StateManager

        state = StateManager(project_dir).get_last_sync("users")
        states.append(state.status if state is not None else None)
        assert client.generated == 1

    for result in results:
        assert result.get("success", result.get("rows_synced")) == 1
        assert result.get("failed", result.get("rows_failed")) == 0
        assert [
            (outcome["phase"], outcome["index"], outcome["status"])
            for outcome in result["hook_outcomes"]
        ] == [("pre_extract", 1, "success"), ("pre_extract", 2, "success")]
        assert all("duration_seconds" in outcome for outcome in result["hook_outcomes"])
    assert logs == [["pre_extract"], ["pre_extract"], ["pre_extract"]]
    assert [result["ai_rows"] for result in results] == [1, 1, 1]
    assert states == ["success", "success", "success"]


@pytest.mark.parametrize("entrypoint", ["cli", "mcp", "serve"])
def test_shared_entrypoints_report_ai_deliver_if_skips(
    tmp_path: Path, entrypoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_dir, _database = _write_project(
        tmp_path / entrypoint,
        with_hooks=False,
        deliver_if=True,
    )
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )
    client = _fake_client()

    if entrypoint == "cli":
        result = _run_cli(project_dir, client)
    elif entrypoint == "mcp":
        result = _run_mcp(project_dir, client, monkeypatch)
    else:
        result = _run_serve(project_dir, client, monkeypatch)

    assert client.generated == 1
    assert result["rows_skipped_ai_filter"] == 1
    assert result.get("rows_synced", result.get("success")) == 0


@pytest.mark.parametrize("entrypoint", ["mcp", "serve", "airflow", "prefect"])
def test_owner_opt_in_runs_project_hooks_once_for_shared_entrypoints(
    tmp_path: Path, entrypoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_dir, database = _write_project(
        tmp_path / entrypoint,
        with_ai=False,
        with_hooks=False,
        with_project_hooks=True,
    )
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )

    if entrypoint == "mcp":
        result = mcp_run_sync(McpContext(project_dir), "users", allow_hooks=True)
    elif entrypoint == "serve":
        result = _serve(project_dir, hooks=True)
    else:
        result = run_drt_sync("users", project_dir=str(project_dir), allow_hooks=True)

    assert result.get("status", "success") == "success"
    assert _project_hook_log(database) == ["start", "end-success"]


@pytest.mark.parametrize("entrypoint", ["mcp", "serve", "airflow", "prefect"])
def test_realtime_project_end_hook_status_includes_skipped_rows(
    tmp_path: Path, entrypoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_dir, database = _write_project(
        tmp_path / entrypoint,
        with_ai=False,
        with_hooks=False,
        with_project_hooks=True,
    )
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )

    from drt.destinations.base import SyncResult

    class SkippingDestination:
        def load(self, records: list[dict[str, Any]], _config: Any, _options: Any) -> SyncResult:
            return SyncResult(skipped=len(records))

    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: SkippingDestination())

    if entrypoint == "mcp":
        mcp_run_sync(McpContext(project_dir), "users", allow_hooks=True)
    elif entrypoint == "serve":
        _serve(project_dir, hooks=True)
    else:
        run_drt_sync("users", project_dir=str(project_dir), allow_hooks=True)

    assert _project_hook_log(database) == ["start", "end-failed"]


@pytest.mark.parametrize("entrypoint", ["mcp", "serve", "airflow", "prefect"])
def test_realtime_end_hook_failure_returns_completed_result(
    tmp_path: Path,
    entrypoint: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    project_dir, _database = _write_project(
        tmp_path / entrypoint,
        with_ai=False,
        with_hooks=False,
        with_project_hooks=True,
    )
    project = yaml.safe_load((project_dir / "drt_project.yml").read_text())
    project["on_run_end"] = [{"sql": "INSERT INTO missing_table VALUES (1)"}]
    (project_dir / "drt_project.yml").write_text(yaml.safe_dump(project))
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )
    caplog.set_level(logging.WARNING)

    if entrypoint == "mcp":
        result = mcp_run_sync(McpContext(project_dir), "users", allow_hooks=True)
    elif entrypoint == "serve":
        result = _serve(project_dir, hooks=True)
    else:
        result = run_drt_sync("users", project_dir=str(project_dir), allow_hooks=True)

    assert result.get("success", result.get("rows_synced")) == 1
    assert result.get("failed", result.get("rows_failed")) == 0
    assert result["run_hook_failure"] == {
        "phase": "on_run_end",
        "status": "failed",
        "error_code": "OperationalError",
    }
    assert "missing_table" not in repr(result)
    assert any(
        "on_run_end hook failed after sync completion" in record.message
        for record in caplog.records
    )


@pytest.mark.parametrize("entrypoint", ["mcp", "serve", "airflow", "prefect"])
def test_project_hooks_remain_fail_closed_without_owner_opt_in(
    tmp_path: Path, entrypoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_dir, database = _write_project(
        tmp_path / entrypoint,
        with_ai=False,
        with_hooks=False,
        with_project_hooks=True,
    )
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )

    if entrypoint == "mcp":
        result = mcp_run_sync(McpContext(project_dir), "users")
        assert "not executed yet" in result["error"]
    else:
        with pytest.raises(ValueError, match="not executed yet"):
            run_drt_sync("users", project_dir=str(project_dir))
    assert _project_hook_log(database) == []


@pytest.mark.parametrize("entrypoint", ["mcp", "serve"])
def test_server_entry_points_default_off_for_hooks_and_ai(
    tmp_path: Path, entrypoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_dir, database = _write_project(tmp_path / entrypoint, with_ai=False)
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )
    if entrypoint == "mcp":
        result = mcp_run_sync(McpContext(project_dir), "users")
    else:
        with pytest.raises(ValueError, match="sync\\.hooks are not supported"):
            _serve(project_dir)
        result = {"error": "sync.hooks are not supported"}
    assert "error" in result
    assert "not executed" in result["error"] or "not supported" in result["error"]
    assert _source_hook_log(database) == []


@pytest.mark.parametrize("entrypoint", ["mcp", "serve"])
def test_server_entry_points_default_off_for_ai(
    tmp_path: Path, entrypoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_dir, _database = _write_project(tmp_path / entrypoint, with_hooks=False)
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )
    if entrypoint == "mcp":
        result = mcp_run_sync(McpContext(project_dir), "users")
        assert "sync.ai is not executed" in result["error"]
    else:
        with pytest.raises(ValueError, match=r"sync\.ai is not executed"):
            _serve(project_dir)


@pytest.mark.parametrize("entrypoint", ["mcp", "serve"])
def test_enabled_server_dry_run_skips_hooks_and_provider(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entrypoint: str
) -> None:
    project_dir, database = _write_project(tmp_path / entrypoint)
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )
    client = _fake_client()
    from drt.engine import sync as sync_module

    monkeypatch.setattr(sync_module, "get_ai_client", lambda _config: client)
    if entrypoint == "mcp":
        result = mcp_run_sync(
            McpContext(project_dir),
            "users",
            dry_run=True,
            allow_hooks=True,
            allow_ai_execution=True,
        )
    else:
        result = _serve(project_dir, dry_run=True, hooks=True, ai=True)
    assert result["dry_run"] is True
    assert [
        (outcome["phase"], outcome["index"], outcome["status"])
        for outcome in result["hook_outcomes"]
    ] == [("pre_extract", 1, "skipped"), ("pre_extract", 2, "skipped")]
    assert client.generated == 0
    assert _source_hook_log(database) == []


@pytest.mark.parametrize("entrypoint", ["mcp", "serve"])
def test_server_dry_run_ai_is_rejected_before_provider_without_owner_opt_in(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entrypoint: str
) -> None:
    project_dir, _database = _write_project(tmp_path / entrypoint, with_hooks=False)
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )
    client = _ExplodingAiClient()
    from drt.engine import sync as sync_module

    monkeypatch.setattr(sync_module, "get_ai_client", lambda _config: client)
    if entrypoint == "mcp":
        result = mcp_run_sync(McpContext(project_dir), "users", dry_run=True)
        assert "sync.ai is not executed" in result["error"]
    else:
        with pytest.raises(ValueError, match=r"sync\.ai is not executed"):
            _serve(project_dir, dry_run=True)
    assert client.requests == []
    assert client.generated == 0


@pytest.mark.parametrize("entrypoint", ["mcp", "serve"])
def test_server_owner_enabled_dry_run_counts_tokens_without_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entrypoint: str
) -> None:
    project_dir, _database = _write_project(tmp_path / entrypoint, with_hooks=False)
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )
    client = _fake_client()
    from drt.engine import sync as sync_module

    monkeypatch.setattr(sync_module, "get_ai_client", lambda _config: client)
    if entrypoint == "mcp":
        result = mcp_run_sync(
            McpContext(project_dir), "users", dry_run=True, allow_ai_execution=True
        )
    else:
        result = _serve(project_dir, dry_run=True, ai=True)
    assert result["dry_run"] is True
    assert result["ai_input_tokens_estimate"] == 7
    assert client.generated == 0


def test_orchestrator_defaults_still_refuse_hooks_and_ai(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_dir, database = _write_project(tmp_path, with_ai=False)
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )

    with pytest.raises(ValueError, match=r"sync\.hooks are not supported"):
        run_drt_sync("users", project_dir=str(project_dir))
    assert _source_hook_log(database) == []
    assert not (project_dir / "output.jsonl").exists()


def test_orchestrator_default_ai_is_refused_before_provider(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_dir, _database = _write_project(tmp_path, with_hooks=False)
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )
    from drt.engine import sync as sync_module

    client = _ExplodingAiClient()
    monkeypatch.setattr(sync_module, "get_ai_client", lambda _config: client)
    with pytest.raises(ValueError, match=r"sync\.ai is not executed"):
        run_drt_sync("users", project_dir=str(project_dir))
    assert client.requests == []


def test_orchestrator_owner_opt_in_executes_with_safe_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_dir, database = _write_project(tmp_path)
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )
    from drt.engine import sync as sync_module

    monkeypatch.setattr(sync_module, "get_ai_client", lambda _config: _fake_client())
    result = run_drt_sync(
        "users",
        project_dir=str(project_dir),
        allow_hooks=True,
        allow_ai_execution=True,
    )

    assert result["status"] == "success"
    assert [
        (outcome["phase"], outcome["index"], outcome["status"])
        for outcome in result["hook_outcomes"]
    ] == [("pre_extract", 1, "success"), ("pre_extract", 2, "success")]
    assert result["ai_rows"] == 1
    assert "Classify" not in repr(result)
    assert "safe" not in repr(result)
    assert "CREATE TABLE hook_log" not in repr(result)
    assert "INSERT INTO hook_log" not in repr(result)
    assert _source_hook_log(database) == ["pre_extract"]


def test_orchestrator_owner_opt_in_still_refuses_claude_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project_dir, database = _write_project(tmp_path, with_hooks=False)
    sync_path = project_dir / "syncs" / "users.yml"
    sync = yaml.safe_load(sync_path.read_text())
    sync["sync"]["ai"].update(
        provider="claude_code", enabled=True, acknowledge_experimental=True, binary="/bin/false"
    )
    sync_path.write_text(yaml.safe_dump(sync))
    monkeypatch.setattr(
        "drt.config.credentials._config_dir",
        lambda override=None, project_dir=project_dir: project_dir,
    )

    with pytest.raises(ValueError, match="'claude_code' runs only through `drt run`"):
        run_drt_sync(
            "users",
            project_dir=str(project_dir),
            allow_ai_execution=True,
        )
    assert _source_hook_log(database) == []
    assert not (project_dir / "output.jsonl").exists()


@pytest.mark.parametrize("entrypoint", ["mcp", "serve"])
@pytest.mark.parametrize("dry_run", [False, True])
def test_servers_refuse_claude_code_even_with_owner_opt_in(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, entrypoint: str, dry_run: bool
) -> None:
    from drt.engine import sync as sync_module

    project_dir, database = _write_project(tmp_path)
    sync_path = project_dir / "syncs" / "users.yml"
    sync = yaml.safe_load(sync_path.read_text())
    sync["sync"]["ai"].update(
        provider="claude_code", enabled=True, acknowledge_experimental=True, binary="/bin/false"
    )
    sync_path.write_text(yaml.safe_dump(sync))
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: project_dir)
    monkeypatch.setattr(sync_module, "get_ai_client", lambda _config: _ExplodingAiClient())

    if entrypoint == "mcp":
        error = mcp_run_sync(
            McpContext(project_dir),
            "users",
            dry_run=dry_run,
            allow_hooks=True,
            allow_ai_execution=True,
        )["error"]
    else:
        with pytest.raises(ValueError) as raised:
            _serve(project_dir, dry_run=dry_run, hooks=True, ai=True)
        error = str(raised.value)

    assert "'claude_code' runs only through `drt run`" in error
    assert _source_hook_log(database) == []
    assert not (project_dir / "output.jsonl").exists()
