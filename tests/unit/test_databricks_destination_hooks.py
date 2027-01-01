"""Unit coverage for Databricks destination post_load hooks."""

from __future__ import annotations

import builtins
import sys
import types
from typing import Any
from unittest.mock import MagicMock

import pytest

from drt.config.models import DatabricksDestinationConfig
from drt.destinations.databricks import (
    DatabricksDestination,
    _is_databricks_connection_loss,
    _is_databricks_statement_timeout,
)
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError


def _config() -> DatabricksDestinationConfig:
    return DatabricksDestinationConfig(
        type="databricks",
        host_env="DB_HOST",
        http_path_env="DB_HTTP_PATH",
        token_env="DB_TOKEN",
        catalog="main",
        schema="default",
        table="users",
    )


def _connection() -> MagicMock:
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value = cursor
    connection._cur = cursor
    return connection


@pytest.mark.parametrize(
    "error",
    [
        type("ErrorCode", (Exception,), {"error_code": "QUERY_EXECUTION_TIMEOUT_EXCEEDED"})(),
        type("SqlState", (Exception,), {"sqlstate": "HYT00"})(),
        type("SqlStateAlias", (Exception,), {"sql_state": "57014"})(),
        type("ContextErrorCode", (Exception,), {"context": {"error-code": "HYT00"}})(),
        type("ContextErrorCodeAlias", (Exception,), {"context": {"error_code": "57014"}})(),
        type("ContextSqlState", (Exception,), {"context": {"sqlstate": "HYT00"}})(),
        type("StatementTimeout", (Exception,), {})(),
    ],
)
def test_databricks_timeout_classifier_accepts_driver_shapes(error: BaseException) -> None:
    assert _is_databricks_statement_timeout(error)


def test_databricks_timeout_classifier_rejects_unrelated_driver_error() -> None:
    assert not _is_databricks_statement_timeout(RuntimeError())


def test_databricks_connection_classifier_accepts_native_driver_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver_error = type("NativeOperationalError", (Exception,), {})
    exc_module = types.ModuleType("databricks.sql.exc")
    setattr(exc_module, "OperationalError", driver_error)
    sql_module = types.ModuleType("databricks.sql")
    setattr(sql_module, "exc", exc_module)
    databricks_module = types.ModuleType("databricks")
    setattr(databricks_module, "sql", sql_module)
    with monkeypatch.context() as patch:
        patch.setitem(sys.modules, "databricks", databricks_module)
        patch.setitem(sys.modules, "databricks.sql", sql_module)
        assert _is_databricks_connection_loss(driver_error())


def test_databricks_connection_classifier_handles_missing_optional_driver(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_import = builtins.__import__

    def import_without_databricks_sql(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "databricks.sql":
            raise ImportError("driver not installed")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", import_without_databricks_sql)
    assert not _is_databricks_connection_loss(RuntimeError())


@pytest.mark.parametrize(
    "error",
    [
        type("OperationalError", (Exception,), {})(),
        type("RequestError", (Exception,), {})(),
        type("InterfaceError", (Exception,), {})(),
        type("ConnectionError", (Exception,), {})(),
        type("SqlState", (Exception,), {"sqlstate": "08001"})(),
        type("SqlStateAlias", (Exception,), {"sql_state": "08S01"})(),
    ],
)
def test_databricks_connection_classifier_accepts_ambiguous_delivery_errors(
    error: BaseException,
) -> None:
    assert _is_databricks_connection_loss(error)


def test_databricks_connection_classifier_excludes_timeout_and_other_errors() -> None:
    assert not _is_databricks_connection_loss(
        type("TimeoutError", (Exception,), {"sqlstate": "08001"})()
    )
    assert not _is_databricks_connection_loss(RuntimeError())


def test_databricks_hook_sets_server_timeout_and_uses_native_run_id_tag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _connection()
    seen_tags: dict[str, str] | None = None

    def connect(
        _destination: DatabricksDestination,
        _config: DatabricksDestinationConfig,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> MagicMock:
        nonlocal seen_tags
        seen_tags = query_tags
        return connection

    monkeypatch.setattr(DatabricksDestination, "_connect", connect)

    outcomes = DatabricksDestination().execute_hook(
        [HookExecutionStatement("UPDATE audit SET value = 1", 5.0)],
        _config(),
        {"phase": "post_load"},
        {"sync": "users", "run_id": "run-1", "sync_run_id": "sync-1"},
    )

    assert [outcome.status for outcome in outcomes] == ["success"]
    assert seen_tags == {
        "sync": "users",
        "run_id": "run-1",
        "sync_run_id": "sync-1",
        "hook_phase": "post_load",
    }
    assert [call.args[0] for call in connection._cur.execute.call_args_list] == [
        "SET STATEMENT_TIMEOUT = 5",
        "/* drt sync=users run_id=run-1 sync_run_id=sync-1 hook_phase=post_load */\n"
        "UPDATE audit SET value = 1",
    ]
    assert not connection.commit.called
    assert not connection.rollback.called
    connection.close.assert_called_once_with()


@pytest.mark.parametrize(
    "statements",
    [
        [HookExecutionStatement("SELECT 1", 5.0)],
        [HookExecutionStatement("UPDATE audit SET value = 1; DELETE FROM audit", 5.0)],
        [
            HookExecutionStatement("UPDATE audit SET value = 1", 5.0),
            HookExecutionStatement("DELETE FROM audit", 5.0),
        ],
    ],
)
def test_databricks_hook_rejects_non_single_dml_before_dml(
    monkeypatch: pytest.MonkeyPatch,
    statements: list[HookExecutionStatement],
) -> None:
    connection = _connection()
    monkeypatch.setattr(DatabricksDestination, "_connect", lambda *_args, **_kwargs: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        DatabricksDestination().execute_hook(
            statements,
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "hook_statement_not_allowed"
    assert connection.cursor.called is (len(statements) == 1)
    if len(statements) == 1:
        assert connection._cur.execute.call_count == 1
        assert connection._cur.execute.call_args.args[0].startswith("SET STATEMENT_TIMEOUT")


def test_databricks_hook_rejects_empty_phase_without_connecting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connect = MagicMock()
    monkeypatch.setattr(DatabricksDestination, "_connect", connect)

    with pytest.raises(SqlHookExecutionError) as raised:
        DatabricksDestination().execute_hook([], _config(), {"phase": "post_load"}, None)

    assert raised.value.outcome.error_code == "hook_statement_not_allowed"
    assert raised.value.outcome.index == 1
    connect.assert_not_called()


def test_databricks_hook_clamps_subsecond_timeout_and_omits_comment_without_tags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _connection()
    monkeypatch.setattr(DatabricksDestination, "_connect", lambda *_args, **kwargs: connection)

    outcomes = DatabricksDestination().execute_hook(
        [HookExecutionStatement("DELETE FROM audit", 0.5)],
        _config(),
        {"phase": "post_load"},
        None,
    )

    assert outcomes[0].status == "success"
    assert [call.args[0] for call in connection._cur.execute.call_args_list] == [
        "SET STATEMENT_TIMEOUT = 1",
        "DELETE FROM audit",
    ]
    connection.close.assert_called_once_with()


def test_databricks_hook_revalidates_the_final_tagged_sql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _connection()
    monkeypatch.setattr(DatabricksDestination, "_connect", lambda *_args, **kwargs: connection)
    monkeypatch.setattr(
        "drt.sources.hooks.hook_sql",
        lambda _sql, _phase, _query_tags: "UPDATE audit SET value = 1; DELETE FROM audit",
    )

    with pytest.raises(SqlHookExecutionError) as raised:
        DatabricksDestination().execute_hook(
            [HookExecutionStatement("UPDATE audit SET value = 1", 5.0)],
            _config(),
            {"phase": "post_load"},
            {"sync": "users"},
        )

    assert raised.value.outcome.error_code == "hook_statement_not_allowed"
    assert all(
        "DELETE FROM audit" not in call.args[0] for call in connection._cur.execute.call_args_list
    )
    connection.close.assert_called_once_with()


@pytest.mark.parametrize(
    ("error", "status", "error_code"),
    [
        (
            type(
                "TimeoutError", (Exception,), {"error_code": "QUERY_EXECUTION_TIMEOUT_EXCEEDED"}
            )(),
            "timeout",
            "hook_timed_out",
        ),
        (type("OperationalError", (Exception,), {})(), "unknown", "hook_delivery_unknown"),
    ],
)
def test_databricks_hook_never_reports_timeout_or_connection_loss_as_success(
    monkeypatch: pytest.MonkeyPatch,
    error: BaseException,
    status: str,
    error_code: str,
) -> None:
    connection = _connection()
    connection._cur.execute.side_effect = [None, error]
    monkeypatch.setattr(DatabricksDestination, "_connect", lambda *_args, **_kwargs: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        DatabricksDestination().execute_hook(
            [HookExecutionStatement("DELETE FROM audit", 1.0)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == status
    assert raised.value.outcome.error_code == error_code
    assert "secret" not in str(raised.value)


@pytest.mark.parametrize(
    ("failure", "status", "error_code"),
    [
        (RuntimeError("secret SQL text"), "failed", "RuntimeError"),
        (type("ConnectionError", (Exception,), {})(), "unknown", "hook_delivery_unknown"),
        (
            type("SqlStateError", (Exception,), {"sqlstate": "08001"})(),
            "unknown",
            "hook_delivery_unknown",
        ),
    ],
)
def test_databricks_hook_maps_driver_failures_without_echoing_driver_text(
    monkeypatch: pytest.MonkeyPatch,
    failure: BaseException,
    status: str,
    error_code: str,
) -> None:
    connection = _connection()
    connection._cur.execute.side_effect = [None, failure]
    monkeypatch.setattr(DatabricksDestination, "_connect", lambda *_args, **kwargs: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        DatabricksDestination().execute_hook(
            [HookExecutionStatement("DELETE FROM audit", 5.0)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == status
    assert raised.value.outcome.error_code == error_code
    assert "secret SQL text" not in str(raised.value)
    connection.close.assert_called_once_with()


@pytest.mark.parametrize(
    "failure", [RuntimeError("secret connect text"), type("OperationalError", (Exception,), {})()]
)
def test_databricks_hook_maps_connect_failures_and_closes_partial_connections(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException
) -> None:
    connection = _connection()
    connection.cursor.side_effect = failure
    monkeypatch.setattr(DatabricksDestination, "_connect", lambda *_args, **kwargs: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        DatabricksDestination().execute_hook(
            [HookExecutionStatement("DELETE FROM audit", 5.0)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    expected_code = (
        "hook_delivery_unknown" if type(failure).__name__ == "OperationalError" else "RuntimeError"
    )
    assert raised.value.outcome.error_code == expected_code
    assert "secret connect text" not in str(raised.value)
    connection.close.assert_called_once_with()


def test_databricks_hook_reports_connect_failure_without_a_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        DatabricksDestination,
        "_connect",
        MagicMock(side_effect=type("OperationalError", (Exception,), {})()),
    )

    with pytest.raises(SqlHookExecutionError) as raised:
        DatabricksDestination().execute_hook(
            [HookExecutionStatement("DELETE FROM audit", 5.0)],
            _config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "unknown"
    assert raised.value.outcome.error_code == "hook_delivery_unknown"
