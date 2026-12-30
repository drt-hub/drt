"""Unit coverage for Databricks destination post_load hooks."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from drt.config.models import DatabricksDestinationConfig
from drt.destinations.databricks import DatabricksDestination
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
