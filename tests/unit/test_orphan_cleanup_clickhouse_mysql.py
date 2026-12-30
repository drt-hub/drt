"""Unit coverage for ClickHouse and MySQL orphan swap cleanup."""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from unittest import mock

from drt.config.models import ClickHouseDestinationConfig, MySQLDestinationConfig
from drt.destinations.clickhouse import ClickHouseDestination
from drt.destinations.mysql import MySQLDestination


def _mysql_config(**overrides: Any) -> MySQLDestinationConfig:
    values: dict[str, Any] = {
        "type": "mysql",
        "host": "localhost",
        "dbname": "app",
        "user": "user",
        "password": "pass",
        "table": "app.users",
        "upsert_key": ["id"],
    }
    values.update(overrides)
    return MySQLDestinationConfig(**values)


def _clickhouse_config(**overrides: Any) -> ClickHouseDestinationConfig:
    values: dict[str, Any] = {
        "type": "clickhouse",
        "host": "localhost",
        "database": "analytics",
        "user": "user",
        "password": "pass",
        "table": "analytics.users",
    }
    values.update(overrides)
    return ClickHouseDestinationConfig(**values)


def test_clickhouse_list_matches_only_legacy_and_current_exact_names() -> None:
    destination = ClickHouseDestination()
    client = mock.Mock()
    client.query.return_value.result_rows = [
        ("analytics", "users__drt_swap"),
        ("analytics", "users__drt_swap_0123456789abcdef"),
        ("analytics", "users__drt_swap_0123456789abcde"),
        ("analytics", "users__drt_swap_0123456789abcdef0"),
        ("analytics", "users__drt_swap_bad"),
        ("analytics", "orders__drt_swap"),
    ]

    with mock.patch.object(destination, "_connect", return_value=client):
        result = destination.list_orphan_swap_tables(
            _clickhouse_config(), "analytics.users", timedelta(hours=24)
        )

    assert result == [
        "analytics.users__drt_swap",
        "analytics.users__drt_swap_0123456789abcdef",
    ]
    client.close.assert_called_once()
    query = client.query.call_args.args[0]
    assert "match(name" in query
    assert client.query.call_args.kwargs["parameters"]["legacy_name"] == "users__drt_swap"


def test_clickhouse_drop_rejects_other_tables_and_old_style_names() -> None:
    destination = ClickHouseDestination()
    client = mock.Mock()

    with mock.patch.object(destination, "_connect", return_value=client):
        dropped, failed = destination.drop_orphan_swap_tables(
            _clickhouse_config(),
            [
                "analytics.users__drt_swap",
                "analytics.users__drt_swap_0123456789abcdef",
                "analytics.users__drt_swap_bad",
                "analytics.orders__drt_swap",
                "analytics.users__drt_old",
                "users__drt_swap",
            ],
        )

    assert dropped == [
        "analytics.users__drt_swap",
        "analytics.users__drt_swap_0123456789abcdef",
    ]
    assert failed == [
        "analytics.users__drt_swap_bad",
        "analytics.orders__drt_swap",
        "analytics.users__drt_old",
        "users__drt_swap",
    ]
    commands = [call.args[0] for call in client.command.call_args_list]
    assert len(commands) == 2
    assert all("users__drt_swap" in command for command in commands)


def test_mysql_list_excludes_old_and_other_tables() -> None:
    destination = MySQLDestination()
    conn = mock.Mock()
    cursor = mock.Mock()
    conn.cursor.return_value = cursor
    cursor.fetchall.return_value = [
        ("app", "users__drt_swap"),
        ("app", "users__drt_old"),
        ("app", "orders__drt_swap"),
    ]

    with mock.patch.object(destination, "_connect", return_value=conn):
        result = destination.list_orphan_swap_tables(
            _mysql_config(), "app.users", timedelta(hours=24)
        )

    assert result == ["app.users__drt_swap"]
    query, params = cursor.execute.call_args.args
    assert "create_time" in query
    assert params == ("users__drt_swap", "app", 86400)
    conn.close.assert_called_once()


def test_mysql_drop_rejects_old_other_tables_and_active_lock() -> None:
    destination = MySQLDestination()
    conn = mock.Mock()
    cursor = mock.Mock()
    conn.cursor.return_value = cursor
    cursor.fetchone.side_effect = [("app",), ("lock-name",), (0,)]

    with mock.patch.object(destination, "_connect", return_value=conn):
        dropped, failed = destination.drop_orphan_swap_tables(
            _mysql_config(),
            [
                "app.users__drt_swap",
                "app.users__drt_old",
                "app.orders__drt_swap",
                "users__drt_swap",
            ],
        )

    assert dropped == []
    assert failed == [
        "app.users__drt_swap",
        "app.users__drt_old",
        "app.orders__drt_swap",
        "users__drt_swap",
    ]
    assert not any("DROP TABLE" in call.args[0] for call in cursor.execute.call_args_list)


def test_mysql_drop_only_drops_exact_shadow_when_lock_is_free() -> None:
    destination = MySQLDestination()
    conn = mock.Mock()
    cursor = mock.Mock()
    conn.cursor.return_value = cursor
    cursor.fetchone.side_effect = [("app",), ("lock-name",), (1,)]

    with mock.patch.object(destination, "_connect", return_value=conn):
        dropped, failed = destination.drop_orphan_swap_tables(
            _mysql_config(), ["app.users__drt_swap"]
        )

    assert dropped == ["app.users__drt_swap"]
    assert failed == []
    assert any("DROP TABLE IF EXISTS" in call.args[0] for call in cursor.execute.call_args_list)
    conn.commit.assert_called_once()
