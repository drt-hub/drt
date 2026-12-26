"""Real-container coverage for exact orphan swap cleanup."""

from __future__ import annotations

from typing import Any

import pytest

from drt.config.models import ClickHouseDestinationConfig, MySQLDestinationConfig
from drt.destinations.clickhouse import ClickHouseDestination
from drt.destinations.mysql import MySQLDestination

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke


def test_clickhouse_orphan_cleanup_matches_and_drops_only_exact_shadows() -> None:
    clickhouse_connect = pytest.importorskip("clickhouse_connect")
    testcontainers_clickhouse = pytest.importorskip("testcontainers.clickhouse")
    require_docker()
    with testcontainers_clickhouse.ClickHouseContainer(
        "clickhouse/clickhouse-server:24.8", username="drt", password="drt", dbname="drt"
    ) as container:
        connect = {
            "host": container.get_container_host_ip(),
            "port": int(container.get_exposed_port(8123)),
            "database": "drt",
            "user": "drt",
            "password": "drt",
        }
        client = clickhouse_connect.get_client(
            host=connect["host"],
            port=connect["port"],
            database="drt",
            username="drt",
            password="drt",
        )
        try:
            client.command("CREATE TABLE users (id Int32) ENGINE = MergeTree ORDER BY id")
            client.command("CREATE TABLE users__drt_swap AS users")
            client.command("CREATE TABLE users__drt_swap_0123456789abcdef AS users")
            client.command("CREATE TABLE users__drt_swap_bad AS users")
            client.command("CREATE TABLE users__drt_old AS users")
            client.command("CREATE TABLE orders__drt_swap AS users")
            config = ClickHouseDestinationConfig(type="clickhouse", table="users", **connect)
            destination = ClickHouseDestination()

            found = destination.list_orphan_swap_tables(config, "users")
            assert found == [
                "drt.users__drt_swap",
                "drt.users__drt_swap_0123456789abcdef",
            ]

            dropped, failed = destination.drop_orphan_swap_tables(config, found)
            assert dropped == found
            assert failed == []
            remaining = {
                row[0]
                for row in client.query(
                    "SELECT name FROM system.tables WHERE database = 'drt'"
                ).result_rows
            }
            assert "users" in remaining
            assert "users__drt_swap_bad" in remaining
            assert "users__drt_old" in remaining
            assert "orders__drt_swap" in remaining
        finally:
            client.close()


def _mysql_connect(container: Any) -> Any:
    pymysql = pytest.importorskip("pymysql")
    return pymysql.connect(
        host=container.get_container_host_ip(),
        port=int(container.get_exposed_port(3306)),
        user=container.username,
        password=container.password,
        database=container.dbname,
        autocommit=False,
    )


def test_mysql_orphan_cleanup_preserves_old_table_and_other_names() -> None:
    testcontainers_mysql = pytest.importorskip("testcontainers.mysql")
    require_docker()
    with testcontainers_mysql.MySqlContainer("mysql:8.4") as container:
        conn = _mysql_connect(container)
        try:
            with conn.cursor() as cursor:
                cursor.execute("CREATE TABLE users (id INT PRIMARY KEY, value VARCHAR(32))")
                cursor.execute("INSERT INTO users VALUES (1, 'live')")
                cursor.execute("CREATE TABLE users__drt_swap LIKE users")
                cursor.execute("CREATE TABLE users__drt_old LIKE users")
                cursor.execute("INSERT INTO users__drt_old VALUES (1, 'old')")
                cursor.execute("CREATE TABLE users__drt_swap_bad LIKE users")
                cursor.execute("CREATE TABLE orders__drt_swap LIKE users")
            conn.commit()
        finally:
            conn.close()

        config = MySQLDestinationConfig(
            type="mysql",
            host=container.get_container_host_ip(),
            port=int(container.get_exposed_port(3306)),
            dbname=container.dbname,
            user=container.username,
            password=container.password,
            table="users",
            upsert_key=["id"],
        )
        destination = MySQLDestination()
        found = destination.list_orphan_swap_tables(config, "users")
        assert found == [f"{container.dbname}.users__drt_swap"]

        dropped, failed = destination.drop_orphan_swap_tables(config, found)
        assert dropped == found
        assert failed == []

        verify = _mysql_connect(container)
        try:
            with verify.cursor() as cursor:
                cursor.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = DATABASE() ORDER BY table_name"
                )
                tables = {row[0] for row in cursor.fetchall()}
                assert "users" in tables
                assert "users__drt_old" in tables
                assert "users__drt_swap_bad" in tables
                assert "orders__drt_swap" in tables
                cursor.execute("SELECT value FROM users__drt_old")
                assert cursor.fetchone() == ("old",)
                cursor.execute("SELECT value FROM users")
                assert cursor.fetchone() == ("live",)
        finally:
            verify.close()
