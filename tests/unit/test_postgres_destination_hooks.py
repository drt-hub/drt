"""PostgreSQL destination hook execution uses server-side validation."""

from __future__ import annotations

from typing import Any

import pytest

from drt.config.models import PostgresDestinationConfig
from drt.destinations import postgres as postgres_module
from drt.destinations.postgres import PostgresDestination
from drt.sources import hooks as source_hooks
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError


class _Cursor:
    def __init__(
        self,
        *,
        prepare_error: BaseException | None = None,
        fail_execute: bool = False,
        fail_deallocate: bool = False,
    ) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.prepare_error = prepare_error
        self.fail_execute = fail_execute
        self.fail_deallocate = fail_deallocate

    def execute(self, statement: str, params: Any = None) -> None:
        self.calls.append((statement, params))
        if self.prepare_error is not None and statement.startswith("PREPARE"):
            raise self.prepare_error
        if self.fail_execute and statement.startswith("EXECUTE"):
            raise RuntimeError("server error contains SELECT secret")
        if self.fail_deallocate and statement.startswith("DEALLOCATE"):
            raise RuntimeError("transaction is aborted")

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


class _PostgresError(Exception):
    def __init__(self, message: str, pgcode: str) -> None:
        super().__init__(message)
        self.pgcode = pgcode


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
        {"app": "drt", "sync": "users", "run_id": "run-1", "sync_run_id": "sync-1"},
    )

    assert outcomes[0].status == "success"
    assert [call[0] for call in cursor.calls] == [
        "SET LOCAL statement_timeout = %s",
        "PREPARE drt_hook_1 AS /* drt app=drt sync=users run_id=run-1 "
        "sync_run_id=sync-1 hook_phase=post_load */\n"
        "INSERT INTO audit VALUES (1)",
        "EXECUTE drt_hook_1",
        "DEALLOCATE drt_hook_1",
        "cursor.close",
    ]
    assert cursor.calls[0][1] == (3500,)
    assert connection.committed is True
    assert connection.rolled_back is False
    assert connection.closed is True


def test_postgres_hook_guards_the_tagged_statement_and_sanitizes_tag_injection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    outcomes = PostgresDestination().execute_hook(
        [HookExecutionStatement("SELECT 1", 3.5)],
        _config(),
        {"phase": "post_load"},
        {"sync": "users*/; DROP TABLE 'users'\n; --"},
    )

    assert outcomes[0].status == "success"
    prepared = cursor.calls[1][0]
    assert prepared.startswith(
        "PREPARE drt_hook_1 AS /* drt sync=users DROP TABLE users -- hook_phase=post_load */\n"
    )
    assert ";" not in prepared
    assert "'" not in prepared
    assert "\n;" not in prepared


def test_postgres_hook_rejects_unsafe_final_tagged_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)
    monkeypatch.setattr(
        source_hooks,
        "hook_sql",
        lambda _sql, _phase, _query_tags: "/* drt unsafe; */\nSELECT 1",
    )

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement("SELECT 1", 3.5)],
            _config(),
            {"phase": "post_load"},
            {"sync": "users"},
        )

    assert raised.value.outcome.error_code == "hook_statement_not_allowed"
    assert [call[0] for call in cursor.calls] == [
        "SET LOCAL statement_timeout = %s",
        "cursor.close",
    ]
    assert connection.rolled_back is True


def test_postgres_hook_guard_rejects_multi_statement_final_tagged_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)
    monkeypatch.setattr(
        source_hooks,
        "hook_sql",
        lambda _sql, _phase, _query_tags: "/* drt sync=users */\nSELECT 1; SELECT 2",
    )

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement("SELECT 1", 3.5)],
            _config(),
            {"phase": "post_load"},
            {"sync": "users"},
        )

    assert raised.value.outcome.error_code == "hook_statement_not_allowed"
    assert all(not call[0].startswith("PREPARE") for call in cursor.calls)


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


@pytest.mark.parametrize(
    ("message", "pgcode"),
    [
        ('syntax error at or near "COMMIT"', "42601"),
        ('syntax error at or near "SELECT"', "42601"),
    ],
)
def test_postgres_prepare_policy_errors_are_content_free_and_do_not_execute(
    monkeypatch: pytest.MonkeyPatch,
    message: str,
    pgcode: str,
) -> None:
    cursor = _Cursor(prepare_error=_PostgresError(message, pgcode))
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


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1",
        "INSERT INTO audit VALUES (1)",
        "UPDATE audit SET value = 1",
        "DELETE FROM audit",
        (
            "MERGE INTO audit USING source ON audit.id = source.id "
            "WHEN MATCHED THEN UPDATE SET value = source.value"
        ),
        "VALUES (1)",
        "WITH source AS (SELECT 1 AS value) SELECT value FROM source",
        "WITH source AS (SELECT 1 AS value) INSERT INTO audit SELECT value FROM source",
    ],
)
def test_postgres_prepare_syntax_errors_for_preparable_types_are_plain_failures(
    monkeypatch: pytest.MonkeyPatch,
    sql: str,
) -> None:
    cursor = _Cursor(prepare_error=_PostgresError('syntax error at or near "COMMIT"', "42601"))
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement(sql, 3.5)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "_PostgresError:42601"
    assert raised.value.outcome.status == "failed"
    assert connection.rolled_back is True


def test_postgres_prepare_classification_scans_nested_quotes_and_comments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sql = (
        "WITH source AS (\n"
        "  SELECT 'COMMIT', 'it''s', \"quoted\"\"identifier\"\n"
        "  -- SELECT hidden in a line comment\n"
        "  /* UPDATE hidden in a block comment */\n"
        ") UPDATE audit SET value = 1"
    )
    cursor = _Cursor(prepare_error=_PostgresError('syntax error at or near "COMMIT"', "42601"))
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement(sql, 3.5)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "_PostgresError:42601"
    assert connection.rolled_back is True


def test_postgres_prepare_classification_rejects_unclassifiable_leading_comment() -> None:
    error = _PostgresError('syntax error at or near "SELECT"', "42601")

    assert postgres_module._postgres_prepare_rejects_statement(error, "-- hidden\nSELECT 1")


@pytest.mark.parametrize(
    "sql",
    [
        "COMMIT",
        "SET statement_timeout = 1",
        "WITH source AS (SELECT 1 AS value) VACUUM audit",
    ],
)
def test_postgres_prepare_syntax_errors_for_unpreparable_types_are_policy_failures(
    monkeypatch: pytest.MonkeyPatch,
    sql: str,
) -> None:
    cursor = _Cursor(prepare_error=_PostgresError('syntax error at or near "SELECT"', "42601"))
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
    assert raised.value.outcome.status == "failed"
    assert connection.rolled_back is True


@pytest.mark.parametrize("sql", ["-- COMMIT\nSELECT 1", "/* SELECT */ COMMIT"])
def test_postgres_hook_rejects_leading_comments_with_a_clear_message(
    monkeypatch: pytest.MonkeyPatch,
    sql: str,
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

    assert raised.value.outcome.error_code == "hook_leading_comment_not_allowed"
    assert "must not start with a SQL comment" in str(raised.value)
    assert [call[0] for call in cursor.calls] == ["cursor.close"]
    assert connection.rolled_back is True


@pytest.mark.parametrize(
    ("message", "pgcode", "expected_code"),
    [
        ('syntax error at or near "COMMIT"', "42601", "_PostgresError:42601"),
        ("permission denied", "42501", "_PostgresError:42501"),
        ("deadlock detected", "40P01", "_PostgresError:40P01"),
        ("connection lost", "08006", "_PostgresError:08006"),
        ("relation does not exist", "42P01", "_PostgresError:42P01"),
        ("utility statements cannot be prepared", "42P14", "_PostgresError:42P14"),
    ],
)
def test_postgres_prepare_operational_errors_keep_their_normal_classification(
    monkeypatch: pytest.MonkeyPatch,
    message: str,
    pgcode: str,
    expected_code: str,
) -> None:
    cursor = _Cursor(prepare_error=_PostgresError(message, pgcode))
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement("SELECT 1", 3.5)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == expected_code
    assert connection.rolled_back is True


def test_postgres_prepare_timeout_keeps_timeout_classification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor(
        prepare_error=_PostgresError("canceling statement due to statement timeout", "57014")
    )
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement("SELECT 1", 3.5)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "timeout"
    assert raised.value.outcome.error_code == "hook_timed_out"
    assert connection.rolled_back is True


def test_postgres_refresh_concurrently_is_rejected_at_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement('REFRESH MATERIALIZED VIEW CONCURRENTLY "secret_view"', 3.5)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "hook_refresh_concurrently_not_allowed"
    assert "transaction block" in str(raised.value)
    assert "secret_view" not in str(raised.value)
    assert [call[0] for call in cursor.calls] == ["cursor.close"]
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


def test_postgres_execute_error_swallows_failed_deallocate_and_keeps_original_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor(fail_execute=True, fail_deallocate=True)
    connection = _Connection(cursor)
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement("INSERT INTO audit VALUES (1)", 3.5)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "RuntimeError"
    assert [call[0] for call in cursor.calls][-3:-1] == [
        "EXECUTE drt_hook_1",
        "DEALLOCATE drt_hook_1",
    ]
    assert connection.rolled_back is True


def test_postgres_execute_path_rechecks_concurrent_refresh_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    calls = iter([False, True])
    monkeypatch.setattr(PostgresDestination, "_connect", lambda _self, _config: connection)
    monkeypatch.setattr(
        postgres_module,
        "is_postgres_refresh_materialized_view_concurrently",
        lambda _sql: next(calls),
    )
    monkeypatch.setattr(postgres_module, "_validate_postgres_hook_statement", lambda _sql: None)

    with pytest.raises(SqlHookExecutionError) as raised:
        PostgresDestination().execute_hook(
            [HookExecutionStatement("SELECT 1", 3.5)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "hook_refresh_concurrently_not_allowed"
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
