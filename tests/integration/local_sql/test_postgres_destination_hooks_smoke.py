"""Real PostgreSQL destination post-load hook coverage for ADR 0022 PR 3a."""

from __future__ import annotations

import pytest

from drt.config.models import PostgresDestinationConfig
from drt.destinations.postgres import PostgresDestination
from drt.sources.base import HookExecutionStatement

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

psycopg2 = pytest.importorskip("psycopg2")
testcontainers_postgres = pytest.importorskip("testcontainers.postgres")


def test_postgres_destination_post_load_hook_commits_transaction() -> None:
    require_docker()
    with testcontainers_postgres.PostgresContainer(
        "postgres:16-alpine",
        username="admin",
        password="adminpass",
        dbname="testdb",
        driver=None,
    ) as container:
        host = container.get_container_host_ip()
        port = int(container.get_exposed_port(5432))
        config = PostgresDestinationConfig(
            type="postgres",
            host=host,
            port=port,
            dbname="testdb",
            user="admin",
            password="adminpass",
            table="dest_users",
            upsert_key=["id"],
        )
        connection = psycopg2.connect(
            host=host,
            port=port,
            dbname="testdb",
            user="admin",
            password="adminpass",
        )
        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE hook_audit (id INTEGER NOT NULL)")
            connection.commit()
        finally:
            connection.close()

        PostgresDestination().execute_hook(
            [HookExecutionStatement("INSERT INTO hook_audit VALUES (7)", 5.0)],
            config,
            {"phase": "post_load"},
            None,
        )

        verify = psycopg2.connect(
            host=host,
            port=port,
            dbname="testdb",
            user="admin",
            password="adminpass",
        )
        try:
            with verify.cursor() as cursor:
                cursor.execute("SELECT id FROM hook_audit")
                assert cursor.fetchone()[0] == 7
        finally:
            verify.close()
