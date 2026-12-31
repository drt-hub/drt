"""Real MySQL source hook timeout/cancellation verification for ADR 0022 PR 2."""

from __future__ import annotations

import time

import pytest

from drt.config.credentials import MySQLProfile
from drt.config.query_tags import render_mysql_program_name
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError
from drt.sources.mysql import MySQLSource

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

pymysql = pytest.importorskip("pymysql")
testcontainers_mysql = pytest.importorskip("testcontainers.mysql")


def test_mysql_hook_timeout_kills_sleeping_query() -> None:
    """A DDL/DML-independent long query must be cancelled near its deadline."""
    require_docker()
    container = testcontainers_mysql.MySqlContainer(
        "mysql:8.4",
        username="root",
        password="rootpass",
        dbname="testdb",
        dialect="pymysql",
    ).with_env("MYSQL_ROOT_HOST", "%")

    with container:
        profile = MySQLProfile(
            type="mysql",
            host=container.get_container_host_ip(),
            port=int(container.get_exposed_port(3306)),
            dbname="testdb",
            user="root",
            password="rootpass",
        )
        started = time.monotonic()
        with pytest.raises(SqlHookExecutionError) as raised:
            MySQLSource().execute_hook(
                [HookExecutionStatement("SELECT SLEEP(30)", 1.0)],
                profile,
                {"phase": "pre_extract"},
                None,
            )
        elapsed = time.monotonic() - started

        assert raised.value.outcome.status == "timeout"
        assert raised.value.outcome.error_code == "hook_timed_out"
        # Allow container/driver scheduling variance, but prove this is not a
        # 30-second server-side wait.
        assert elapsed < 8.0


def test_mysql_source_hook_exposes_native_program_name() -> None:
    """The fresh hook session carries the same native tag as extraction."""
    require_docker()
    container = testcontainers_mysql.MySqlContainer(
        "mysql:8.4",
        username="root",
        password="rootpass",
        dbname="testdb",
        dialect="pymysql",
    ).with_env("MYSQL_ROOT_HOST", "%")

    with container:
        profile = MySQLProfile(
            type="mysql",
            host=container.get_container_host_ip(),
            port=int(container.get_exposed_port(3306)),
            dbname="testdb",
            user="root",
            password="rootpass",
        )
        setup = pymysql.connect(
            host=profile.host,
            port=profile.port,
            database=profile.dbname,
            user=profile.user,
            password=profile.password,
            autocommit=True,
        )
        try:
            with setup.cursor() as cursor:
                cursor.execute("CREATE TABLE source_hook_tags (program_name VARCHAR(255))")
        finally:
            setup.close()

        tags = {"app": "drt", "sync": "mysql_source_hooks", "run_id": "source-run"}
        outcomes = MySQLSource().execute_hook(
            [
                HookExecutionStatement(
                    "INSERT INTO source_hook_tags SELECT ATTR_VALUE "
                    "FROM performance_schema.session_connect_attrs "
                    "WHERE PROCESSLIST_ID = CONNECTION_ID() "
                    "AND ATTR_NAME = 'program_name'",
                    5.0,
                )
            ],
            profile,
            {"phase": "pre_extract"},
            tags,
        )
        assert outcomes[0].status == "success"

        verify = pymysql.connect(
            host=profile.host,
            port=profile.port,
            database=profile.dbname,
            user=profile.user,
            password=profile.password,
        )
        try:
            with verify.cursor() as cursor:
                cursor.execute("SELECT program_name FROM source_hook_tags")
                assert cursor.fetchone()[0] == render_mysql_program_name(tags)
        finally:
            verify.close()
