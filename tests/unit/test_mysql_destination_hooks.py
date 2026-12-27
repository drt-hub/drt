"""Unit coverage for MySQL destination post-load hooks."""

from __future__ import annotations

import threading
from typing import Any

import pytest

from drt.config.models import MySQLDestinationConfig
from drt.destinations.mysql import MySQLDestination
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError


class _Cursor:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def execute(self, statement: str, params: Any = None) -> None:
        self.calls.append((statement, params))

    def close(self) -> None:
        self.calls.append(("cursor.close", None))


class _Connection:
    def __init__(self, connection_id: int | None = None) -> None:
        self.cursor_value = _Cursor()
        self.connection_id = connection_id
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self) -> _Cursor:
        return self.cursor_value

    def thread_id(self) -> int:
        assert self.connection_id is not None
        return self.connection_id

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True


def _config() -> MySQLDestinationConfig:
    return MySQLDestinationConfig(
        type="mysql",
        host="localhost",
        dbname="drt",
        user="drt",
        password="drt",
        table="users",
        upsert_key=["id"],
    )


def test_mysql_destination_hook_commits_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _Connection(123)
    destination = MySQLDestination()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: connection)

    outcomes = destination.execute_hook(
        [HookExecutionStatement("INSERT INTO audit VALUES (1)", 3.5)],
        _config(),
        {"phase": "post_load"},
        {"sync": "users", "hook_phase": "ignored"},
    )

    assert outcomes[0].status == "success"
    assert connection.committed is True
    assert connection.rolled_back is False
    assert connection.closed is True
    assert connection.cursor_value.calls[0] == (
        "SET SESSION MAX_EXECUTION_TIME = %s",
        (5500,),
    )
    assert "hook_phase=post_load" in connection.cursor_value.calls[1][0]


def test_mysql_destination_hook_watchdog_kills_query_from_second_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    primary = _Connection(123)
    killer = _Connection()
    connections = iter([primary, killer])
    connect_calls: list[dict[str, Any]] = []
    destination = MySQLDestination()

    def connect(_config: Any, **kwargs: Any) -> _Connection:
        connect_calls.append(kwargs)
        return next(connections)

    monkeypatch.setattr(destination, "_connect", connect)

    class _ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", _ImmediateTimer)

    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("UPDATE audit SET value = 1", 1.0)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "timeout"
    assert raised.value.outcome.error_code == "hook_timed_out"
    assert killer.cursor_value.calls[0] == ("KILL QUERY 123", None)
    assert primary.rolled_back is True
    assert connect_calls == [
        {"read_timeout": 3.0},
        {"connect_timeout": 5.0, "read_timeout": 5.0, "write_timeout": 5.0},
    ]


def test_mysql_destination_hook_read_timeout_makes_post_kill_io_failure_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    primary = _Connection(123)
    killer = _Connection()
    connections = iter([primary, killer])
    connect_calls: list[dict[str, Any]] = []
    destination = MySQLDestination()

    class _TimedOutCursor(_Cursor):
        def execute(self, statement: str, params: Any = None) -> None:
            super().execute(statement, params)
            if statement.startswith("UPDATE"):
                raise TimeoutError("read timed out")

    primary.cursor_value = _TimedOutCursor()

    def connect(_config: Any, **kwargs: Any) -> _Connection:
        connect_calls.append(kwargs)
        return next(connections)

    monkeypatch.setattr(destination, "_connect", connect)

    class _ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", _ImmediateTimer)

    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("UPDATE audit SET value = 1", 1.0)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "unknown"
    assert connect_calls[0] == {"read_timeout": 3.0}
    assert primary.closed is True


def test_mysql_destination_hook_query_interrupted_after_kill_stays_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pymysql = pytest.importorskip("pymysql")
    primary = _Connection(123)
    killer = _Connection()
    connections = iter([primary, killer])
    destination = MySQLDestination()

    class _InterruptedCursor(_Cursor):
        def execute(self, statement: str, params: Any = None) -> None:
            super().execute(statement, params)
            if statement.startswith("UPDATE"):
                raise pymysql.err.OperationalError(1317, "Query execution was interrupted")

    primary.cursor_value = _InterruptedCursor()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: next(connections))

    class _ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", _ImmediateTimer)

    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("UPDATE audit SET value = 1", 1.0)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "timeout"
    assert raised.value.outcome.error_code == "hook_timed_out"
    assert killer.cursor_value.calls[0] == ("KILL QUERY 123", None)
    assert primary.rolled_back is True


def test_mysql_destination_hook_fails_closed_when_kill_cannot_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    primary = _Connection(123)
    destination = MySQLDestination()

    def connect(_config: Any, **kwargs: Any) -> _Connection:
        if "connect_timeout" in kwargs:
            raise OSError("killer unavailable")
        return primary

    monkeypatch.setattr(destination, "_connect", connect)

    class _ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", _ImmediateTimer)

    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("DELETE FROM audit", 1.0)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "unknown"
    assert raised.value.outcome.error_code == "timeout_cancellation_failed"
    assert "statement may still be running" in str(raised.value)
    assert primary.closed is True
    assert primary.rolled_back is True


def test_mysql_destination_hook_waits_for_inflight_kill_before_rollback_or_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    primary = _Connection(123)
    killer = _Connection()
    kill_started = threading.Event()
    release_kill = threading.Event()
    rollback_started = threading.Event()

    class _WaitingCursor(_Cursor):
        def execute(self, statement: str, params: Any = None) -> None:
            super().execute(statement, params)
            if statement.startswith("KILL QUERY"):
                kill_started.set()
                assert release_kill.wait(2.0)

    killer.cursor_value = _WaitingCursor()

    class _PrimaryConnection(_Connection):
        def rollback(self) -> None:
            rollback_started.set()
            super().rollback()

    primary = _PrimaryConnection(123)
    connections = iter([primary, killer])
    destination = MySQLDestination()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: next(connections))

    class _ThreadedTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback
            self.thread: threading.Thread | None = None

        def start(self) -> None:
            self.thread = threading.Thread(target=self.callback)
            self.thread.start()
            assert kill_started.wait(2.0)

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", _ThreadedTimer)
    error: list[SqlHookExecutionError] = []

    def run_hook() -> None:
        try:
            destination.execute_hook(
                [HookExecutionStatement("UPDATE audit SET value = 1", 1.0)],
                _config(),
                {"phase": "post_load"},
                None,
            )
        except SqlHookExecutionError as exc:
            error.append(exc)

    worker = threading.Thread(target=run_hook)
    worker.start()
    assert kill_started.wait(2.0)
    assert not rollback_started.wait(0.1)
    assert primary.closed is False

    release_kill.set()
    worker.join(2.0)
    assert not worker.is_alive()
    assert error and error[0].outcome.status == "timeout"
    assert rollback_started.is_set()
    assert primary.closed is True


def test_mysql_destination_rejects_ddl_before_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _Connection(123)
    destination = MySQLDestination()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("CREATE TABLE audit (id INT)", 5.0)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "hook_statement_not_allowed"
    assert connection.cursor_value.calls == [("cursor.close", None)]
    assert connection.rolled_back is True
