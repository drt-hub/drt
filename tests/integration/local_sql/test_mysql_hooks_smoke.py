"""Real MySQL source hook timeout/cancellation verification for ADR 0022 PR 2."""

from __future__ import annotations

import time

import pytest

from drt.config.credentials import MySQLProfile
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
