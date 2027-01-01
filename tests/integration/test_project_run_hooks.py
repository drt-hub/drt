"""Real SQLite coverage for project-level ADR 0022 run hooks."""

from __future__ import annotations

import json
import signal
import sqlite3
from pathlib import Path
from typing import Any

import pytest
import yaml
from typer.testing import CliRunner

from drt.cli.commands import run as run_commands
from drt.cli.main import app

runner = CliRunner()


def _write_project(
    tmp_path: Path,
    *,
    on_run_start: list[dict[str, str]],
    on_run_end: list[dict[str, str]],
    sync_hooks: dict[str, list[dict[str, str]]] | None = None,
    sync_count: int = 1,
    batch_size: int | None = None,
) -> Path:
    database = tmp_path / "source.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE source_data (id INTEGER)")
        connection.executemany("INSERT INTO source_data VALUES (?)", [(1,), (2,)])
        connection.execute(
            "CREATE TABLE hook_events (event TEXT, rows_synced INTEGER, status TEXT)"
        )

    home = tmp_path / "drt-home"
    home.mkdir()
    (home / "profiles.yml").write_text(
        yaml.safe_dump({"profiles": {"default": {"type": "sqlite", "database": str(database)}}})
    )
    (tmp_path / "drt_project.yml").write_text(
        yaml.safe_dump(
            {
                "name": "run-hooks",
                "profile": "default",
                "on_run_start": on_run_start,
                "on_run_end": on_run_end,
            }
        )
    )
    sync_dir = tmp_path / "syncs"
    sync_dir.mkdir()
    for index in range(sync_count):
        sync: dict[str, Any] = {
            "name": f"users_{index}",
            "model": "SELECT id FROM source_data ORDER BY id",
            "destination": {
                "type": "file",
                "path": str(tmp_path / f"users_{index}.csv"),
                "format": "csv",
            },
        }
        sync_options: dict[str, Any] = {}
        if sync_hooks is not None:
            sync_options["hooks"] = sync_hooks
        if batch_size is not None:
            sync_options["batch_size"] = batch_size
        if sync_options:
            sync["sync"] = sync_options
        (sync_dir / f"users_{index}.yml").write_text(yaml.safe_dump(sync))
    return home


def _events(database: Path) -> list[tuple[str, int, str]]:
    with sqlite3.connect(database) as connection:
        return list(connection.execute("SELECT event, rows_synced, status FROM hook_events"))


def test_run_hooks_bracket_sync_and_render_run_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = _write_project(
        tmp_path,
        on_run_start=[
            {
                "sql": (
                    "INSERT INTO hook_events VALUES ('start_1', {{ rows_synced }}, '{{ status }}')"
                )
            },
            {
                "sql": (
                    "INSERT INTO hook_events VALUES ('start_2', {{ rows_synced }}, '{{ status }}')"
                )
            },
        ],
        on_run_end=[
            {"sql": "INSERT INTO hook_events VALUES ('end', {{ rows_synced }}, '{{ status }}')"}
        ],
        sync_hooks={
            "pre_extract": [
                {
                    "sql": (
                        "INSERT INTO hook_events VALUES ('sync', {{ rows_synced }}, '{{ status }}')"
                    )
                }
            ]
        },
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    result = runner.invoke(app, ["run", "--select", "users_0"])

    assert result.exit_code == 0, result.output
    assert _events(tmp_path / "source.sqlite") == [
        ("start_1", 0, "running"),
        ("start_2", 0, "running"),
        ("sync", 0, "running"),
        ("end", 2, "success"),
    ]
    artifact = json.loads((tmp_path / "target" / "drt" / "run_results.json").read_text())
    assert [
        (outcome["phase"], outcome["status"])
        for outcome in artifact["invocation"]["hooks"]["on_run_start"]
    ] == [("on_run_start", "success"), ("on_run_start", "success")]
    assert artifact["invocation"]["hooks"]["on_run_end"][0]["status"] == "success"
    assert "SELECT" not in json.dumps(artifact)


def test_failed_sync_runs_end_hook_with_non_success_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = _write_project(
        tmp_path,
        on_run_start=[
            {"sql": "INSERT INTO hook_events VALUES ('start', {{ rows_synced }}, '{{ status }}')"}
        ],
        on_run_end=[
            {"sql": "INSERT INTO hook_events VALUES ('end', {{ rows_synced }}, '{{ status }}')"}
        ],
        sync_hooks={"pre_extract": [{"sql": "INSERT INTO missing_table VALUES (1)"}]},
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    result = runner.invoke(app, ["run", "--select", "users_0"])

    assert result.exit_code == 1
    assert _events(tmp_path / "source.sqlite") == [
        ("start", 0, "running"),
        ("end", 0, "failed"),
    ]
    assert not (tmp_path / "users_0.csv").exists()


def test_rejected_cursor_value_runs_no_project_hooks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = _write_project(
        tmp_path,
        on_run_start=[
            {"sql": "INSERT INTO hook_events VALUES ('start', {{ rows_synced }}, '{{ status }}')"}
        ],
        on_run_end=[
            {"sql": "INSERT INTO hook_events VALUES ('end', {{ rows_synced }}, '{{ status }}')"}
        ],
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    result = runner.invoke(app, ["run", "--select", "users_0", "--cursor-value", "10"])

    assert result.exit_code == 1
    assert "only valid for incremental syncs" in result.output
    assert _events(tmp_path / "source.sqlite") == []


def test_partial_destination_failure_reaches_run_end_as_partial(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.destinations.base import SyncResult

    home = _write_project(
        tmp_path,
        on_run_start=[
            {"sql": "INSERT INTO hook_events VALUES ('start', {{ rows_synced }}, '{{ status }}')"}
        ],
        on_run_end=[
            {"sql": "INSERT INTO hook_events VALUES ('end', {{ rows_synced }}, '{{ status }}')"}
        ],
        batch_size=1,
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    class FailingDestination:
        calls = 0

        def load(self, records: list[dict[str, Any]], _config: Any, _options: Any) -> SyncResult:
            self.calls += 1
            if self.calls == 2:
                raise RuntimeError("destination unavailable")
            return SyncResult(success=len(records))

    destination = FailingDestination()
    monkeypatch.setattr(run_commands, "get_destination", lambda _sync: destination)

    result = runner.invoke(app, ["run", "--select", "users_0", "--output", "json"])

    assert result.exit_code == 1, result.output
    assert _events(tmp_path / "source.sqlite") == [
        ("start", 0, "running"),
        ("end", 1, "partial"),
    ]
    entry = json.loads(result.output)["syncs"][0]
    assert entry["rows_synced"] == 1
    assert entry["status"] == "partial"


def test_failed_run_start_submits_no_sync_and_skips_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = _write_project(
        tmp_path,
        on_run_start=[{"sql": "INSERT INTO missing_table VALUES (1)"}],
        on_run_end=[
            {"sql": "INSERT INTO hook_events VALUES ('end', {{ rows_synced }}, '{{ status }}')"}
        ],
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    result = runner.invoke(app, ["run", "--select", "users_0", "--output", "json"])

    assert result.exit_code == 1, result.output
    output = json.loads(result.output)
    assert output["syncs"] == []
    assert output["run_hook_failure"] == {
        "phase": "on_run_start",
        "status": "failed",
        "error_code": "OperationalError",
    }
    artifact = json.loads((tmp_path / "target" / "drt" / "run_results.json").read_text())
    assert artifact["invocation"]["run_hook_failure"] == output["run_hook_failure"]
    assert _events(tmp_path / "source.sqlite") == []
    assert not (tmp_path / "users_0.csv").exists()


def test_run_end_runs_if_sync_execution_raises_after_run_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = _write_project(
        tmp_path,
        on_run_start=[{"sql": "INSERT INTO hook_events VALUES ('start', 0, 'running')"}],
        on_run_end=[{"sql": "INSERT INTO hook_events VALUES ('end', 0, '{{ status }}')"}],
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    def raise_during_sync(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("sync execution failed")

    monkeypatch.setattr(run_commands, "_run_one", raise_during_sync)

    result = runner.invoke(app, ["run", "--select", "users_0"])

    assert result.exit_code == 1
    assert _events(tmp_path / "source.sqlite") == [
        ("start", 0, "running"),
        ("end", 0, "failed"),
    ]


def test_failed_run_end_changes_exit_without_rewriting_completed_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = _write_project(
        tmp_path,
        on_run_start=[{"sql": "INSERT INTO hook_events VALUES ('start', 0, 'running')"}],
        on_run_end=[{"sql": "INSERT INTO missing_table VALUES (1)"}],
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    result = runner.invoke(app, ["run", "--select", "users_0"])

    assert result.exit_code == 1
    assert _events(tmp_path / "source.sqlite") == [("start", 0, "running")]
    assert (tmp_path / "users_0.csv").exists()


def test_failed_run_end_preserves_json_reporting_and_artifact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = _write_project(
        tmp_path,
        on_run_start=[{"sql": "INSERT INTO hook_events VALUES ('start', 0, 'running')"}],
        on_run_end=[{"sql": "INSERT INTO missing_table VALUES (1)"}],
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    result = runner.invoke(app, ["run", "--select", "users_0", "--output", "json"])

    assert result.exit_code == 1, result.output
    output = json.loads(result.output)
    assert output["succeeded"] == 1
    assert output["failed"] == 0
    assert output["syncs"][0]["status"] == "success"
    assert output["run_hook_failure"] == {
        "phase": "on_run_end",
        "status": "failed",
        "error_code": "OperationalError",
    }

    artifact = json.loads((tmp_path / "target" / "drt" / "run_results.json").read_text())
    assert artifact["results"] == output["syncs"]
    assert artifact["invocation"]["run_hook_failure"] == output["run_hook_failure"]
    assert artifact["invocation"]["exit_code"] == 1
    assert (tmp_path / "users_0.csv").exists()


def test_failed_run_end_cancels_graceful_shutdown_watchdog(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = _write_project(
        tmp_path,
        on_run_start=[{"sql": "INSERT INTO hook_events VALUES ('start', 0, 'running')"}],
        on_run_end=[{"sql": "INSERT INTO missing_table VALUES (1)"}],
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    handlers: dict[int, Any] = {}
    timers: list[Any] = []

    class FakeTimer:
        def __init__(self, interval: float, function: Any, args: tuple[Any, ...] = ()) -> None:
            self.interval = interval
            self.function = function
            self.args = args
            self.daemon = False
            self.cancelled = False
            timers.append(self)

        def start(self) -> None:
            return None

        def cancel(self) -> None:
            self.cancelled = True

    def capture_signal(signum: int, handler: Any) -> Any:
        if signum == signal.SIGINT:
            handlers[signum] = handler
        return signal.SIG_DFL

    original_run_project_hook = run_commands.run_project_hook

    def run_hook_and_interrupt(*args: Any, **kwargs: Any) -> Any:
        if kwargs.get("phase") == "on_run_end":
            handlers[signal.SIGINT](signal.SIGINT, None)
        return original_run_project_hook(*args, **kwargs)

    monkeypatch.setattr(run_commands.signal, "signal", capture_signal)
    monkeypatch.setattr(run_commands.threading, "Timer", FakeTimer)
    monkeypatch.setattr(run_commands, "run_project_hook", run_hook_and_interrupt)

    result = runner.invoke(app, ["run", "--select", "users_0"])

    assert result.exit_code == 130
    assert timers and timers[0].cancelled


def test_dry_run_skips_both_project_hooks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home = _write_project(
        tmp_path,
        on_run_start=[{"sql": "INSERT INTO hook_events VALUES ('start', 0, 'running')"}],
        on_run_end=[{"sql": "INSERT INTO hook_events VALUES ('end', 0, 'success')"}],
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    result = runner.invoke(app, ["run", "--select", "users_0", "--dry-run"])

    assert result.exit_code == 0, result.output
    assert _events(tmp_path / "source.sqlite") == []


def test_threads_join_before_run_end(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home = _write_project(
        tmp_path,
        on_run_start=[{"sql": "INSERT INTO hook_events VALUES ('start', 0, 'running')"}],
        on_run_end=[
            {
                "sql": (
                    "INSERT INTO hook_events VALUES ('end', "
                    "(SELECT count(*) FROM hook_events WHERE event = 'sync'), '{{ status }}')"
                )
            }
        ],
        sync_hooks={
            "pre_extract": [{"sql": "INSERT INTO hook_events VALUES ('sync', 0, 'running')"}]
        },
        sync_count=2,
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: home)

    result = runner.invoke(app, ["run", "--threads", "2"])

    assert result.exit_code == 0, result.output
    assert _events(tmp_path / "source.sqlite")[-1] == ("end", 2, "success")


@pytest.mark.parametrize("interrupt", [KeyboardInterrupt, SystemExit])
def test_interrupt_while_rendering_is_not_a_hook_failure(
    monkeypatch: pytest.MonkeyPatch, interrupt: type[BaseException]
) -> None:
    from drt.engine import run_hooks

    def stop(*args: Any, **kwargs: Any) -> str:
        raise interrupt

    monkeypatch.setattr(run_hooks, "render_hook_sql", stop)
    monkeypatch.setattr(run_hooks, "is_sql_hook_capable", lambda source: True)

    with pytest.raises(interrupt):
        run_hooks.run_project_hook(
            object(),  # type: ignore[arg-type]
            object(),  # type: ignore[arg-type]
            [object()],  # type: ignore[list-item]
            phase="on_run_start",
            run_id="run",
            rows_synced=0,
            status="running",
            project_variables=None,
            query_tags=None,
            dry_run=False,
        )
