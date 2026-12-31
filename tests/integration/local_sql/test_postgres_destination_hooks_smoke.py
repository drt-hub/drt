"""Real PostgreSQL destination post-load hook coverage for ADR 0022 PR 3a."""

from __future__ import annotations

import pytest

from drt.config.credentials import PostgresProfile
from drt.config.models import PostgresDestinationConfig
from drt.config.query_tags import render_postgres_application_name
from drt.destinations.postgres import PostgresDestination
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError
from drt.sources.postgres import PostgresSource

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

psycopg2 = pytest.importorskip("psycopg2")
testcontainers_postgres = pytest.importorskip("testcontainers.postgres")


def test_postgres_destination_post_load_hook_commits_insert_update_delete() -> None:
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
                cursor.execute(
                    "CREATE TABLE hook_audit (id INTEGER NOT NULL, value INTEGER NOT NULL)"
                )
            connection.commit()
        finally:
            connection.close()

        PostgresDestination().execute_hook(
            [HookExecutionStatement("INSERT INTO hook_audit VALUES (7, 1)", 5.0)],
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

        PostgresDestination().execute_hook(
            [HookExecutionStatement("UPDATE hook_audit SET value = 2 WHERE id = 7", 5.0)],
            config,
            {"phase": "post_load"},
            None,
        )
        PostgresDestination().execute_hook(
            [HookExecutionStatement("DELETE FROM hook_audit WHERE id = 7", 5.0)],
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
                cursor.execute("SELECT count(*) FROM hook_audit")
                assert cursor.fetchone()[0] == 0
        finally:
            verify.close()


def test_postgres_hook_server_rejects_transaction_control_and_multistatements() -> None:
    """Unsafe forms are rejected and the surrounding transaction rolls back."""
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
        setup = psycopg2.connect(
            host=host,
            port=port,
            dbname="testdb",
            user="admin",
            password="adminpass",
        )
        try:
            with setup.cursor() as cursor:
                cursor.execute("CREATE TABLE hook_transaction_guard (id INTEGER NOT NULL)")
            setup.commit()
        finally:
            setup.close()

        for index, sql in enumerate(
            [
                "COMMIT",
                "SET statement_timeout = 0",
                "BEGIN",
                "SELECT 1; SELECT 2",
                "SELECT 1; COMMIT",
            ],
            start=1,
        ):
            with pytest.raises(SqlHookExecutionError) as raised:
                PostgresDestination().execute_hook(
                    [
                        HookExecutionStatement(
                            f"INSERT INTO hook_transaction_guard VALUES ({index})", 5.0
                        ),
                        HookExecutionStatement(sql, 5.0),
                    ],
                    config,
                    {"phase": "post_load"},
                    None,
                )

            assert raised.value.outcome.error_code == "hook_statement_not_allowed"

        verify = psycopg2.connect(
            host=host,
            port=port,
            dbname="testdb",
            user="admin",
            password="adminpass",
        )
        try:
            with verify.cursor() as cursor:
                cursor.execute("SELECT count(*) FROM hook_transaction_guard")
                assert cursor.fetchone()[0] == 0
        finally:
            verify.close()


def test_postgres_destination_refresh_materialized_view_hook_works() -> None:
    require_docker()
    with testcontainers_postgres.PostgresContainer(
        "postgres:16-alpine",
        username="admin",
        password="adminpass",
        dbname="testdb",
        driver=None,
    ) as container:
        config = PostgresDestinationConfig(
            type="postgres",
            host=container.get_container_host_ip(),
            port=int(container.get_exposed_port(5432)),
            dbname="testdb",
            user="admin",
            password="adminpass",
            table="dest_users",
            upsert_key=["id"],
        )
        connection = psycopg2.connect(
            host=config.host,
            port=config.port,
            dbname=config.dbname,
            user=config.user,
            password=config.password,
        )
        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE hook_source (id INTEGER NOT NULL)")
                cursor.execute("INSERT INTO hook_source VALUES (1)")
                cursor.execute(
                    "CREATE MATERIALIZED VIEW hook_view AS SELECT count(*) AS row_count "
                    "FROM hook_source"
                )
                cursor.execute("INSERT INTO hook_source VALUES (2)")
            connection.commit()
        finally:
            connection.close()

        PostgresDestination().execute_hook(
            [HookExecutionStatement("REFRESH MATERIALIZED VIEW hook_view", 5.0)],
            config,
            {"phase": "post_load"},
            None,
        )

        verify = psycopg2.connect(
            host=config.host,
            port=config.port,
            dbname=config.dbname,
            user=config.user,
            password=config.password,
        )
        try:
            with verify.cursor() as cursor:
                cursor.execute("SELECT row_count FROM hook_view")
                assert cursor.fetchone()[0] == 2
        finally:
            verify.close()


def test_postgres_destination_hook_uses_server_timeout_and_allows_fast_sql() -> None:
    """Server-side statement_timeout covers a slow query without a watchdog."""
    require_docker()
    with testcontainers_postgres.PostgresContainer(
        "postgres:16-alpine",
        username="admin",
        password="adminpass",
        dbname="testdb",
        driver=None,
    ) as container:
        config = PostgresDestinationConfig(
            type="postgres",
            host=container.get_container_host_ip(),
            port=int(container.get_exposed_port(5432)),
            dbname="testdb",
            user="admin",
            password="adminpass",
            table="dest_users",
            upsert_key=["id"],
        )
        destination = PostgresDestination()

        fast = destination.execute_hook(
            [HookExecutionStatement("SELECT 1", 1.0)],
            config,
            {"phase": "post_load"},
            None,
        )
        assert fast[0].status == "success"

        with pytest.raises(SqlHookExecutionError) as raised:
            destination.execute_hook(
                [HookExecutionStatement("SELECT pg_sleep(1)", 0.05)],
                config,
                {"phase": "post_load"},
                None,
            )

        assert raised.value.outcome.status == "timeout"
        assert raised.value.outcome.error_code == "hook_timed_out"


def test_postgres_source_hook_is_transactional_and_exposes_native_query_tag() -> None:
    """Source hooks commit a phase, roll it back on failure, and tag sessions."""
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
        profile = PostgresProfile(
            type="postgres",
            host=host,
            port=port,
            dbname="testdb",
            user="admin",
            password="adminpass",
        )
        setup = psycopg2.connect(
            host=host,
            port=port,
            dbname="testdb",
            user="admin",
            password="adminpass",
        )
        try:
            with setup.cursor() as cursor:
                cursor.execute(
                    "CREATE TABLE source_hook_audit (id INTEGER PRIMARY KEY, application_name TEXT)"
                )
            setup.commit()
        finally:
            setup.close()

        tags = {"app": "drt", "sync": "postgres_source_hooks", "run_id": "source-run"}
        source = PostgresSource()
        outcomes = source.execute_hook(
            [
                HookExecutionStatement(
                    "INSERT INTO source_hook_audit VALUES (1, current_setting('application_name'))",
                    5.0,
                ),
                HookExecutionStatement(
                    "INSERT INTO source_hook_audit VALUES (2, current_setting('application_name'))",
                    5.0,
                ),
            ],
            profile,
            {"phase": "pre_extract"},
            tags,
        )
        assert [outcome.status for outcome in outcomes] == ["success", "success"]

        with pytest.raises(SqlHookExecutionError) as raised:
            source.execute_hook(
                [
                    HookExecutionStatement(
                        "INSERT INTO source_hook_audit VALUES "
                        "(3, current_setting('application_name'))",
                        5.0,
                    ),
                    HookExecutionStatement("INSERT INTO missing_source_hook VALUES (4)", 5.0),
                ],
                profile,
                {"phase": "pre_extract"},
                tags,
            )
        assert raised.value.outcome.status == "failed"

        verify = psycopg2.connect(
            host=host,
            port=port,
            dbname="testdb",
            user="admin",
            password="adminpass",
        )
        try:
            with verify.cursor() as cursor:
                cursor.execute("SELECT id, application_name FROM source_hook_audit ORDER BY id")
                assert cursor.fetchall() == [
                    (1, render_postgres_application_name(tags)),
                    (2, render_postgres_application_name(tags)),
                ]
        finally:
            verify.close()


def test_postgres_source_hook_timeout_is_reported_by_the_server() -> None:
    require_docker()
    with testcontainers_postgres.PostgresContainer(
        "postgres:16-alpine",
        username="admin",
        password="adminpass",
        dbname="testdb",
        driver=None,
    ) as container:
        profile = PostgresProfile(
            type="postgres",
            host=container.get_container_host_ip(),
            port=int(container.get_exposed_port(5432)),
            dbname="testdb",
            user="admin",
            password="adminpass",
        )
        with pytest.raises(SqlHookExecutionError) as raised:
            PostgresSource().execute_hook(
                [HookExecutionStatement("SELECT pg_sleep(1)", 0.05)],
                profile,
                {"phase": "pre_extract"},
                {"app": "drt", "sync": "postgres_source_timeout", "run_id": "timeout-run"},
            )

        assert raised.value.outcome.status == "timeout"
        assert raised.value.outcome.error_code == "hook_timed_out"
