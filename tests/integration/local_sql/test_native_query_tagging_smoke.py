"""Native query-tagging checks against the local SQL containers."""

from __future__ import annotations

import time

import pytest

from drt.config.credentials import ClickHouseProfile, MySQLProfile, PostgresProfile
from drt.config.models import (
    ClickHouseDestinationConfig,
    MySQLDestinationConfig,
    PostgresDestinationConfig,
)
from drt.config.query_tags import (
    render_mysql_program_name,
    render_postgres_application_name,
)
from drt.destinations.clickhouse import ClickHouseDestination
from drt.destinations.mysql import MySQLDestination
from drt.destinations.postgres import PostgresDestination
from drt.sources.clickhouse import ClickHouseSource
from drt.sources.mysql import MySQLSource
from drt.sources.postgres import PostgresSource

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke


def test_postgres_native_application_name_is_visible_to_sources_and_destinations() -> None:
    require_docker()
    pytest.importorskip("psycopg2")
    containers = pytest.importorskip("testcontainers.postgres")
    tags = {"sync": "native_smoke", "run_id": "pg123"}

    with containers.PostgresContainer(
        "postgres:16-alpine",
        username="admin",
        password="adminpass",
        dbname="testdb",
        driver=None,
    ) as container:
        host = container.get_container_host_ip()
        port = int(container.get_exposed_port(5432))
        profile = PostgresProfile(
            type="postgres",
            host=host,
            port=port,
            dbname="testdb",
            user="admin",
            password="adminpass",
        )
        destination_config = _postgres_destination_config(host, port)

        source_conn = PostgresSource()._connect(profile, query_tags=tags)
        destination_conn = PostgresDestination._connect(destination_config, query_tags=tags)
        try:
            for connection in (source_conn, destination_conn):
                with connection.cursor() as cursor:
                    cursor.execute("SELECT current_setting('application_name')")
                    assert cursor.fetchone()[0] == render_postgres_application_name(tags)
        finally:
            source_conn.close()
            destination_conn.close()


def test_mysql_native_program_name_is_visible_to_sources_and_destinations() -> None:
    require_docker()
    pytest.importorskip("pymysql")
    containers = pytest.importorskip("testcontainers.mysql")
    tags = {"sync": "native_smoke", "run_id": "mysql123"}

    container = containers.MySqlContainer(
        "mysql:8.4",
        username="root",
        password="rootpass",
        dbname="testdb",
        dialect="pymysql",
    ).with_env("MYSQL_ROOT_HOST", "%")
    with container:
        host = container.get_container_host_ip()
        port = int(container.get_exposed_port(3306))
        profile = MySQLProfile(
            type="mysql",
            host=host,
            port=port,
            dbname="testdb",
            user="root",
            password="rootpass",
        )
        destination_config = _mysql_destination_config(host, port)

        source_conn = MySQLSource()._connect(profile, query_tags=tags)
        destination_conn = MySQLDestination._connect(destination_config, query_tags=tags)
        try:
            for connection in (source_conn, destination_conn):
                with connection.cursor() as cursor:
                    cursor.execute(
                        "SELECT ATTR_VALUE "
                        "FROM performance_schema.session_connect_attrs "
                        "WHERE PROCESSLIST_ID = CONNECTION_ID() "
                        "AND ATTR_NAME = 'program_name'"
                    )
                    assert cursor.fetchone()[0] == render_mysql_program_name(tags)
        finally:
            source_conn.close()
            destination_conn.close()


def test_clickhouse_tagged_queries_work_for_readonly_users() -> None:
    require_docker()
    clickhouse_connect = pytest.importorskip("clickhouse_connect")
    containers = pytest.importorskip("testcontainers.core.container")
    tags = {"sync": "native_smoke", "run_id": "ch123"}

    container = (
        containers.DockerContainer("clickhouse/clickhouse-server:24.8-alpine")
        .with_exposed_ports(8123)
        .with_env("CLICKHOUSE_USER", "default")
        .with_env("CLICKHOUSE_PASSWORD", "chpass")
        .with_env("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
    )
    with container:
        host = container.get_container_host_ip()
        port = int(container.get_exposed_port(8123))
        deadline = time.monotonic() + 90
        while True:
            try:
                probe = clickhouse_connect.get_client(
                    host=host, port=port, username="default", password="chpass"
                )
                probe.command("SELECT 1")
                probe.close()
                break
            except Exception:  # noqa: BLE001 — container is still starting
                if time.monotonic() >= deadline:
                    pytest.skip("ClickHouse container did not become ready")
                time.sleep(1)

        profile = ClickHouseProfile(
            type="clickhouse",
            host=host,
            port=port,
            database="default",
            user="default",
            password="chpass",
        )
        destination_config = ClickHouseDestinationConfig(
            type="clickhouse",
            host=host,
            port=port,
            database="default",
            user="default",
            password="chpass",
            table="native_tagging",
            upsert_key=["id"],
        )

        source_client = ClickHouseSource()._connect(profile, query_tags=tags)
        destination_client = ClickHouseDestination._connect(destination_config, query_tags=tags)
        try:
            for client in (source_client, destination_client):
                assert client.query("SELECT 1").result_rows[0][0] == 1

            source_client.command(
                "CREATE USER IF NOT EXISTS drt_readonly "
                "IDENTIFIED WITH plaintext_password BY 'readonlypass' SETTINGS readonly = 1"
            )
            source_client.command("GRANT SELECT ON *.* TO drt_readonly")
            readonly_profile = ClickHouseProfile(
                type="clickhouse",
                host=host,
                port=port,
                database="default",
                user="drt_readonly",
                password="readonlypass",
            )
            readonly_client = ClickHouseSource()._connect(readonly_profile, query_tags=tags)
            try:
                assert readonly_client.query("SELECT 1").result_rows[0][0] == 1
            finally:
                readonly_client.close()
        finally:
            source_client.close()
            destination_client.close()


def _postgres_destination_config(host: str, port: int) -> PostgresDestinationConfig:
    return PostgresDestinationConfig(
        type="postgres",
        host=host,
        port=port,
        dbname="testdb",
        user="admin",
        password="adminpass",
        table="native_tagging",
        upsert_key=["id"],
    )


def _mysql_destination_config(host: str, port: int) -> MySQLDestinationConfig:
    return MySQLDestinationConfig(
        type="mysql",
        host=host,
        port=port,
        dbname="testdb",
        user="root",
        password="rootpass",
        table="native_tagging",
        upsert_key=["id"],
    )
