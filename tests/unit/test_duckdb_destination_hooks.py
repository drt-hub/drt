"""Unit coverage for DuckDB destination post_load hooks."""

from __future__ import annotations

import threading
from collections.abc import Callable

import pytest

from drt.config.models import DuckDBDestinationConfig
from drt.destinations.duckdb import DuckDBDestination, _run_duckdb_hook_operation
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError


class _Connection:
    def __init__(
        self,
        *,
        fail_execute: bool = False,
        block_execute: bool = False,
        fail_commit: bool = False,
        block_commit: bool = False,
    ) -> None:
        self.calls: list[str] = []
        self.fail_execute = fail_execute
        self.block_execute = block_execute
        self.fail_commit = fail_commit
        self.block_commit = block_commit
        self.interrupted = threading.Event()
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def execute(self, sql: str) -> None:
        self.calls.append(sql)
        if sql == "BEGIN TRANSACTION":
            return
        if self.block_execute:
            assert self.interrupted.wait(1.0)
            raise RuntimeError("driver detail contains secret")
        if self.fail_execute:
            raise RuntimeError("driver detail contains secret")

    def interrupt(self) -> None:
        self.interrupted.set()

    def commit(self) -> None:
        if self.block_commit:
            assert self.interrupted.is_set()
            raise RuntimeError("driver detail contains secret")
        if self.fail_commit:
            raise RuntimeError("driver detail contains secret")
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True


class _Driver:
    def __init__(self, connection: _Connection) -> None:
        self.connection = connection

    def connect(self, _database: str) -> _Connection:
        return self.connection


def _config(tmp_path) -> DuckDBDestinationConfig:
    return DuckDBDestinationConfig(
        type="duckdb",
        database=str(tmp_path / "hooks.duckdb"),
        table="users",
    )


def test_duckdb_hook_commits_one_tagged_statement_and_closes_fresh_connection(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    connection = _Connection()
    driver = _Driver(connection)
    monkeypatch.setattr(DuckDBDestination, "_driver", staticmethod(lambda: driver))
    database = tmp_path / "hooks.duckdb"
    database.touch()

    outcomes = DuckDBDestination().execute_hook(
        [HookExecutionStatement("INSERT INTO audit VALUES (1)", 5.0)],
        _config(tmp_path),
        {"phase": "post_load"},
        {"sync": "users", "run_id": "run-1", "sync_run_id": "sync-1"},
    )

    assert [outcome.status for outcome in outcomes] == ["success"]
    assert connection.calls == [
        "BEGIN TRANSACTION",
        "/* drt sync=users run_id=run-1 sync_run_id=sync-1 hook_phase=post_load */\n"
        "INSERT INTO audit VALUES (1)",
    ]
    assert connection.committed is True
    assert connection.rolled_back is False
    assert connection.closed is True


@pytest.mark.parametrize(
    "statements",
    [
        [HookExecutionStatement("SELECT 1; SELECT 2", 5.0)],
        [
            HookExecutionStatement("INSERT INTO audit VALUES (1)", 5.0),
            HookExecutionStatement("DELETE FROM audit", 5.0),
        ],
    ],
)
def test_duckdb_hook_rejects_non_single_statement_before_connect(
    monkeypatch: pytest.MonkeyPatch, tmp_path, statements: list[HookExecutionStatement]
) -> None:
    connection = _Connection()
    driver = _Driver(connection)
    monkeypatch.setattr(DuckDBDestination, "_driver", staticmethod(lambda: driver))
    database = tmp_path / "hooks.duckdb"
    database.touch()

    with pytest.raises(SqlHookExecutionError) as raised:
        DuckDBDestination().execute_hook(
            statements, _config(tmp_path), {"phase": "post_load"}, None
        )

    assert raised.value.outcome.error_code == "hook_statement_not_allowed"
    assert connection.calls == []
    assert connection.closed is False


def test_duckdb_hook_rolls_back_driver_failure_without_leaking_error_text(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    connection = _Connection(fail_execute=True)
    driver = _Driver(connection)
    monkeypatch.setattr(DuckDBDestination, "_driver", staticmethod(lambda: driver))
    database = tmp_path / "hooks.duckdb"
    database.touch()

    with pytest.raises(SqlHookExecutionError) as raised:
        DuckDBDestination().execute_hook(
            [HookExecutionStatement("UPDATE audit SET value = 1", 5.0)],
            _config(tmp_path),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "failed"
    assert raised.value.outcome.error_code == "RuntimeError"
    assert "secret" not in repr(raised.value)
    assert connection.committed is False
    assert connection.rolled_back is True
    assert connection.closed is True


def test_duckdb_hook_commit_failure_is_delivery_unknown_without_rollback_claim(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    connection = _Connection(fail_commit=True)
    driver = _Driver(connection)
    monkeypatch.setattr(DuckDBDestination, "_driver", staticmethod(lambda: driver))
    database = tmp_path / "hooks.duckdb"
    database.touch()

    with pytest.raises(SqlHookExecutionError) as raised:
        DuckDBDestination().execute_hook(
            [HookExecutionStatement("INSERT INTO audit VALUES (1)", 5.0)],
            _config(tmp_path),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "unknown"
    assert raised.value.outcome.error_code == "hook_delivery_unknown"
    assert connection.rolled_back is True
    assert connection.closed is True
    assert "rollback" not in str(raised.value).lower()


def test_duckdb_hook_watchdog_covers_begin_through_commit(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    timers: list[object] = []

    class ControlledTimer:
        def __init__(self, _seconds: float, callback: Callable[[], None]) -> None:
            self.callback = callback
            timers.append(self)

        def start(self) -> None:
            if len(timers) == 3:
                self.callback()

        def cancel(self) -> None:
            pass

    connection = _Connection(block_commit=True)
    driver = _Driver(connection)
    monkeypatch.setattr(DuckDBDestination, "_driver", staticmethod(lambda: driver))
    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ControlledTimer)
    database = tmp_path / "hooks.duckdb"
    database.touch()

    with pytest.raises(SqlHookExecutionError) as raised:
        DuckDBDestination().execute_hook(
            [HookExecutionStatement("INSERT INTO audit VALUES (1)", 5.0)],
            _config(tmp_path),
            {"phase": "post_load"},
            None,
        )

    assert len(timers) == 3
    assert raised.value.outcome.status == "unknown"
    assert raised.value.outcome.error_code == "hook_delivery_unknown"
    assert connection.interrupted.is_set()
    assert connection.rolled_back is True
    assert connection.closed is True


def test_duckdb_hook_watchdog_interrupt_is_a_timeout(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    connection = _Connection(block_execute=True)
    driver = _Driver(connection)
    monkeypatch.setattr(DuckDBDestination, "_driver", staticmethod(lambda: driver))
    database = tmp_path / "hooks.duckdb"
    database.touch()

    with pytest.raises(SqlHookExecutionError) as raised:
        DuckDBDestination().execute_hook(
            [HookExecutionStatement("SELECT expensive_work()", 0.01)],
            _config(tmp_path),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "timeout"
    assert raised.value.outcome.error_code == "hook_timed_out"
    assert connection.interrupted.is_set()
    assert connection.rolled_back is True
    assert connection.closed is True


def test_duckdb_hook_watchdog_ignores_callback_queued_after_operation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers: list[Callable[[], None]] = []

    class ControlledTimer:
        def __init__(self, _seconds: float, callback: Callable[[], None]) -> None:
            timers.append(callback)

        def start(self) -> None:
            pass

        def cancel(self) -> None:
            pass

    connection = _Connection()
    monkeypatch.setattr("drt.destinations.duckdb.threading.Timer", ControlledTimer)

    _run_duckdb_hook_operation(
        lambda: None,
        connection,
        5.0,
        delivery_unknown_on_timeout=False,
    )
    assert len(timers) == 1

    timers[0]()

    assert connection.interrupted.is_set() is False


def test_duckdb_hook_missing_file_fails_before_driver_connect(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    connection = _Connection()
    driver = _Driver(connection)
    monkeypatch.setattr(DuckDBDestination, "_driver", staticmethod(lambda: driver))

    with pytest.raises(FileNotFoundError, match="does not exist"):
        DuckDBDestination().execute_hook(
            [HookExecutionStatement("SELECT 1", 5.0)],
            _config(tmp_path),
            {"phase": "post_load"},
            None,
        )

    assert connection.calls == []
