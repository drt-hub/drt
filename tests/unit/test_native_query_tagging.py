"""Native query-tagging driver doubles for SQL sources and destinations."""

from __future__ import annotations

import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from drt.config.credentials import ClickHouseProfile, MySQLProfile, PostgresProfile
from drt.config.models import ClickHouseDestinationConfig, MySQLDestinationConfig
from drt.destinations.clickhouse import ClickHouseDestination
from drt.destinations.mysql import MySQLDestination
from drt.destinations.postgres import PostgresDestination
from drt.sources.clickhouse import ClickHouseSource
from drt.sources.mysql import MySQLSource
from drt.sources.postgres import PostgresSource


def _postgres_profile() -> PostgresProfile:
    return PostgresProfile(
        type="postgres", host="localhost", port=5432, dbname="db", user="u", password="p"
    )


def _mysql_profile() -> MySQLProfile:
    return MySQLProfile(
        type="mysql", host="localhost", port=3306, dbname="db", user="u", password="p"
    )


def _clickhouse_profile() -> ClickHouseProfile:
    return ClickHouseProfile(
        type="clickhouse", host="localhost", port=8123, database="db", user="u", password="p"
    )


def _mysql_destination() -> MySQLDestinationConfig:
    return MySQLDestinationConfig(
        type="mysql",
        host="localhost",
        dbname="db",
        user="u",
        password="p",
        table="t",
        upsert_key=["id"],
    )


def _clickhouse_destination() -> ClickHouseDestinationConfig:
    return ClickHouseDestinationConfig(
        type="clickhouse", host="localhost", database="db", user="u", password="p", table="t"
    )


def test_postgres_source_native_tag_and_disabled_omission(monkeypatch) -> None:
    driver = MagicMock()
    monkeypatch.setitem(sys.modules, "psycopg2", driver)
    source = PostgresSource()

    source._connect(_postgres_profile(), query_tags={"sync": "users"})
    tagged = driver.connect.call_args.kwargs
    assert tagged["application_name"].startswith("drt sync=users")

    driver.connect.reset_mock()
    source._connect(_postgres_profile())
    assert "application_name" not in driver.connect.call_args.kwargs


def test_postgres_destination_native_tag_with_dsn(monkeypatch) -> None:
    driver = MagicMock()
    monkeypatch.setitem(sys.modules, "psycopg2", driver)
    config = _postgres_destination_config(connection_string_env="PG_DSN")
    monkeypatch.setenv("PG_DSN", "postgresql://u:p@localhost/db")

    PostgresDestination._connect(config, query_tags={"sync": "users"})

    assert driver.connect.call_args.args == ("postgresql://u:p@localhost/db",)
    assert driver.connect.call_args.kwargs["application_name"].startswith("drt sync=users")


def _postgres_destination_config(**overrides):
    from drt.config.models import PostgresDestinationConfig

    values = {
        "type": "postgres",
        "host": "localhost",
        "dbname": "db",
        "user": "u",
        "password": "p",
        "table": "t",
        "upsert_key": ["id"],
    }
    values.update(overrides)
    return PostgresDestinationConfig(**values)


def test_mysql_source_and_destination_use_program_name(monkeypatch) -> None:
    driver = MagicMock()
    monkeypatch.setitem(sys.modules, "pymysql", driver)

    MySQLSource()._connect(_mysql_profile(), query_tags={"sync": "users"})
    assert driver.connect.call_args.kwargs["program_name"].startswith("drt sync=users")

    driver.connect.reset_mock()
    MySQLDestination._connect(_mysql_destination(), query_tags={"sync": "users"})
    assert driver.connect.call_args.kwargs["program_name"].startswith("drt sync=users")

    driver.connect.reset_mock()
    MySQLSource()._connect(_mysql_profile())
    assert "program_name" not in driver.connect.call_args.kwargs


def test_clickhouse_source_and_destination_use_log_comment(monkeypatch) -> None:
    driver = MagicMock()
    monkeypatch.setitem(sys.modules, "clickhouse_connect", driver)

    ClickHouseSource()._connect(_clickhouse_profile(), query_tags={"sync": "users"})
    assert driver.get_client.call_args.kwargs["settings"]["log_comment"] == "drt sync=users"

    driver.get_client.reset_mock()
    ClickHouseDestination._connect(_clickhouse_destination(), query_tags={"sync": "users"})
    assert driver.get_client.call_args.kwargs["settings"]["log_comment"] == "drt sync=users"

    driver.get_client.reset_mock()
    ClickHouseSource()._connect(_clickhouse_profile())
    assert "settings" not in driver.get_client.call_args.kwargs


def test_clickhouse_sync_connection_reads_private_tags() -> None:
    destination = ClickHouseDestination()
    options = SimpleNamespace(_query_tags={"sync": "users"})

    with patch.object(ClickHouseDestination, "_connect") as connect:
        destination._connect_for_sync(_clickhouse_destination(), options)

    connect.assert_called_once_with(_clickhouse_destination(), query_tags={"sync": "users"})
