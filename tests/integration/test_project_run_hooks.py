"""Real SQLite coverage for project-level ADR 0022 run hooks."""

from __future__ import annotations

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
        if sync_hooks is not None:
            sync["sync"] = {"hooks": sync_hooks}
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

    result = runner.invoke(app, ["run", "--select", "users_0"])

    assert result.exit_code == 1
    assert _events(tmp_path / "source.sqlite") == []
    assert not (tmp_path / "users_0.csv").exists()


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

    assert result.exit_code == 1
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
