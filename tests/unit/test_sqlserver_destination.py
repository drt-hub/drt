"""Unit tests for the SQL Server destination using DB-API-shaped mocks."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pydantic import ValidationError

from drt.config.models import SQLServerDestinationConfig, SyncOptions
from drt.destinations.base import ModeCapable, QueryableDestination
from drt.destinations.sql_utils import bracket_quote_ident
from drt.destinations.sqlserver import SQLServerDestination, _serialize_value


def _config(**overrides: Any) -> SQLServerDestinationConfig:
    values: dict[str, Any] = {
        "type": "sqlserver",
        "host": "localhost",
        "database": "app",
        "user": "drt",
        "password": "secret",
        "table": "dbo.users",
        "introspect_schema": False,
    }
    values.update(overrides)
    return SQLServerDestinationConfig(**values)


def _connection() -> tuple[MagicMock, MagicMock]:
    conn = MagicMock()
    cur = conn.cursor.return_value
    cur.rowcount = 1
    return conn, cur


class TestSQLServerConfig:
    def test_defaults_and_safe_description(self) -> None:
        config = _config()
        assert config.port == 1433
        assert config.schema_ == "dbo"
        assert config.describe_safe() == "sqlserver (dbo.users)"

    def test_merge_requires_a_key(self) -> None:
        with pytest.raises(ValidationError, match="requires upsert_key"):
            _config(mode="merge")

    def test_rejects_cross_database_targets(self) -> None:
        with pytest.raises(ValidationError, match="one- or two-part"):
            _config(table="server.database.dbo.users")

    def test_managed_fields_use_strict_bool(self) -> None:
        with pytest.raises(ValidationError):
            _config(manage_table="false")


def test_bracket_quoting_is_componentwise_and_escapes_closing_brackets() -> None:
    assert bracket_quote_ident("dbo.user]events") == "[dbo].[user]]events]"
    with pytest.raises(ValueError):
        bracket_quote_ident("a.b.c")
    with pytest.raises(ValueError):
        bracket_quote_ident("dbo.")


def test_json_values_use_canonical_encoding_and_allowlist() -> None:
    assert _serialize_value({"b": 2, "a": 1}) == '{"a":1,"b":2}'
    with pytest.raises(ValueError, match="not listed in json_columns"):
        _serialize_value({"a": 1}, "profile", ["metadata"])


def test_mirror_delete_uses_a_bounded_server_side_values_relation() -> None:
    destination = SQLServerDestination()
    statement, params = destination._build_mirror_delete(
        "dbo.users", ["id"], [(1,), (2,)], ["tenant_id"], [(7,)]
    )
    assert statement.startswith("DELETE target FROM [dbo].[users] AS target")
    assert "VALUES (%s), (%s)" in statement
    assert params == [7, 1, 2]
    count, count_params = destination._build_mirror_count("dbo.users", ["id"], [(1,)], negate=True)
    assert count.startswith("SELECT COUNT(*) FROM [dbo].[users] AS target")
    assert count_params == [1]


def test_connect_resolves_env_backed_fields_and_keeps_driver_lazy() -> None:
    driver = MagicMock()
    driver.connect.return_value = MagicMock()
    config = _config(
        host=None,
        host_env="MSSQL_HOST",
        database=None,
        database_env="MSSQL_DATABASE",
        user=None,
        user_env="MSSQL_USER",
        password=None,
        password_env="MSSQL_PASSWORD",
    )
    with (
        patch.dict(
            "os.environ",
            {
                "MSSQL_HOST": "db.example",
                "MSSQL_DATABASE": "warehouse",
                "MSSQL_USER": "writer",
                "MSSQL_PASSWORD": "pw",
            },
        ),
        patch.dict("sys.modules", {"pymssql": driver}),
    ):
        SQLServerDestination._connect(config)
    driver.connect.assert_called_once_with(
        server="db.example", port="1433", user="writer", password="pw", database="warehouse"
    )


@patch.object(SQLServerDestination, "_connect")
def test_insert_is_parameterized_and_committed_once(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1, "name": "Ada"}], _config(mode="insert"), SyncOptions()
    )
    assert result.success == 1
    statement, params = cur.execute.call_args.args
    assert statement == "INSERT INTO [dbo].[users] ([id], [name]) VALUES (%s, %s)"
    assert params == [1, "Ada"]
    assert "MERGE" not in statement
    conn.commit.assert_called_once()


@patch.object(SQLServerDestination, "_connect")
def test_merge_updates_existing_and_inserts_missing(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("UPDATE"):
            cur.rowcount = 1 if params == ["Ada", 1] else 0

    cur.execute.side_effect = execute
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Bob"}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(),
    )
    assert result.success == 2
    statements = [call.args[0] for call in cur.execute.call_args_list]
    assert statements[0].startswith("UPDATE [dbo].[users] WITH (UPDLOCK, HOLDLOCK)")
    assert statements[1].startswith("UPDATE [dbo].[users] WITH (UPDLOCK, HOLDLOCK)")
    assert statements[2].startswith("INSERT INTO [dbo].[users]")
    conn.commit.assert_called_once()


@patch.object(SQLServerDestination, "_connect")
def test_duplicate_and_null_keys_fail_before_connect(mock_connect: MagicMock) -> None:
    config = _config(mode="merge", upsert_key=["id"])
    with pytest.raises(ValueError, match="non-NULL"):
        SQLServerDestination().load([{"id": None}], config, SyncOptions())
    with pytest.raises(ValueError, match="unique"):
        SQLServerDestination().load([{"id": 1}, {"id": 1}], config, SyncOptions())
    mock_connect.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_skip_uses_savepoint_and_preserves_other_rows(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("INSERT") and params == [2]:
            raise RuntimeError("bad row")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1}, {"id": 2}], _config(mode="insert"), SyncOptions(on_error="skip")
    )
    assert result.success == 1
    assert result.failed == 1
    assert result.row_errors[0].batch_index == 1
    assert any("SAVEPOINT" in call.args[0] for call in cur.execute.call_args_list)
    conn.commit.assert_called_once()


@patch.object(SQLServerDestination, "_connect")
def test_fail_rolls_back_and_marks_the_batch(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    cur.execute.side_effect = RuntimeError("constraint violation")
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1}, {"id": 2}], _config(mode="insert"), SyncOptions(on_error="fail")
    )
    assert result.success == 0
    assert result.failed == 2
    conn.rollback.assert_called_once()


def test_capabilities_are_explicit() -> None:
    destination = SQLServerDestination()
    assert isinstance(destination, ModeCapable)
    assert destination.supported_modes() == frozenset({"replace", "mirror"})
    assert isinstance(destination, QueryableDestination)
    assert SQLServerDestination._rows_per_statement(3) == 666
