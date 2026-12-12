"""PostgreSQL destination hook execution uses server-side validation."""

from __future__ import annotations

from typing import Any

import pytest

from drt.config.models import PostgresDestinationConfig
from drt.destinations.postgres import PostgresDestination
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError


class _Cursor:
    def __init__(self, *, fail_prepare: bool = False, fail_execute: bool = False) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.fail_prepare = fail_prepare
        self.fail_execute = fail_execute

    def execute(self, statement: str, params: Any = None) -> None:
        self.calls.append((statement, params))
        if self.fail_prepare and statement.startswith("PREPARE"):
            raise RuntimeError("server error contains SELECT secret")
        if self.fail_execute and statement.startswith("EXECUTE"):
            raise RuntimeError("server error contains SELECT secret")

    def close(self) -> None:
        self.calls.append(("cursor.close", None))


class _Connection:
    def __init__(self, cursor: _Cursor) -> None:
        self._cursor = cursor
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self) -> _Cursor:
        return self._cursor

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True


def _config() -> PostgresDestinationConfig:
    return PostgresDestinationConfig(
        type="postgres",
        host="localhost",
        dbname="drt",
        user="drt",
        password="drt",
        table="users",
        upsert_key=["id"],
    )


def test_postgres_hook_prepares_executes_and_deallocates_each_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    outcomes = PostgresDestination().execute_hook(
        [HookExecutionStatement("INSERT INTO audit VALUES (1)", 3.5)],
        _config(),
        {"phase": "post_load"},
        {"app": "drt", "sync": "users"},
    )

    assert outcomes[0].status == "success"
    assert [call[0] for call in cursor.calls] == [
        "SET LOCAL statement_timeout = %s",
        "PREPARE drt_hook_1 AS /* drt app=drt sync=users hook_phase=post_load */\n"
        "INSERT INTO audit VALUES (1)",
        "EXECUTE drt_hook_1",
        "DEALLOCATE drt_hook_1",
        "cursor.close",
    ]
    assert cursor.calls[0][1] == (3500,)
    assert connection.committed is True
    assert connection.rolled_back is False
    assert connection.closed is True


def test_postgres_refresh_hook_uses_the_strict_utility_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    PostgresDestination().execute_hook(
        [HookExecutionStatement('REFRESH MATERIALIZED VIEW "audit view"', 3.5)],
        _config(),
        {"phase": "post_load"},
        None,
    )

    assert [call[0] for call in cursor.calls] == [
        "SET LOCAL statement_timeout = %s",
        'REFRESH MATERIALIZED VIEW "audit view"',
        "cursor.close",
    ]


def test_postgres_prepare_error_is_content_free_and_does_not_execute(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor(fail_prepare=True)
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement("COMMIT", 3.5)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "hook_statement_not_allowed"
    assert "secret" not in str(raised.value)
    assert all(not call[0].startswith("EXECUTE") for call in cursor.calls)
    assert all(not call[0].startswith("DEALLOCATE") for call in cursor.calls)
    assert connection.committed is False
    assert connection.rolled_back is True


def test_postgres_execute_error_attempts_deallocate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor(fail_execute=True)
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    with pytest.raises(SqlHookExecutionError):
        PostgresDestination().execute_hook(
            [HookExecutionStatement("INSERT INTO audit VALUES (1)", 3.5)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert [call[0] for call in cursor.calls] == [
        "SET LOCAL statement_timeout = %s",
        "PREPARE drt_hook_1 AS INSERT INTO audit VALUES (1)",
        "EXECUTE drt_hook_1",
        "DEALLOCATE drt_hook_1",
        "cursor.close",
    ]
    assert connection.rolled_back is True


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1; SELECT 2",
        "SELECT 1; COMMIT",
        "SELECT ';'",
        "SELECT 1; -- comment",
        "DO $$ BEGIN; END $$",
        ";",
        ";;",
    ],
)
def test_postgres_hook_rejects_semicolons_before_sending_statement(
    monkeypatch: pytest.MonkeyPatch, sql: str
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement(sql, 3.5)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "hook_statement_not_allowed"
    assert [call[0] for call in cursor.calls] == ["cursor.close"]
    assert connection.rolled_back is True


def test_postgres_hook_accepts_one_trailing_semicolon(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    outcomes = PostgresDestination().execute_hook(
        [HookExecutionStatement("INSERT INTO audit VALUES (1);  ", 3.5)],
        _config(),
        {"phase": "post_load"},
        None,
    )

    assert outcomes[0].status == "success"
    assert cursor.calls[1][0] == "PREPARE drt_hook_1 AS INSERT INTO audit VALUES (1);  "
