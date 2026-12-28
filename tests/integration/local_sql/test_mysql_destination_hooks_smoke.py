"""Real MySQL destination post-load hook coverage for ADR 0022 PR 3b."""

from __future__ import annotations

import time
from typing import Any

import pytest

from drt.config.models import MySQLDestinationConfig
from drt.destinations.mysql import MySQLDestination
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

pymysql = pytest.importorskip("pymysql")
testcontainers_mysql = pytest.importorskip("testcontainers.mysql")


def _config(container: Any) -> MySQLDestinationConfig:
    get_host = container.get_container_host_ip
    get_port = container.get_exposed_port
    return MySQLDestinationConfig(
        type="mysql",
        host=get_host(),
        port=int(get_port(3306)),
        dbname="testdb",
        user="root",
        password="rootpass",
        table="hook_audit",
        upsert_key=["id"],
    )


def _container() -> Any:
    return testcontainers_mysql.MySqlContainer(
        "mysql:8.4",
        username="root",
        password="rootpass",
        dbname="testdb",
        dialect="pymysql",
    ).with_env("MYSQL_ROOT_HOST", "%")


def test_mysql_destination_post_load_hook_commits_dml_and_rolls_back_on_failure() -> None:
    require_docker()
    with _container() as container:
        config = _config(container)
        setup = pymysql.connect(
            host=config.host,
            port=config.port,
            database=config.dbname,
            user=config.user,
            password=config.password,
            autocommit=True,
        )
        try:
            with setup.cursor() as cursor:
                cursor.execute(
                    "CREATE TABLE hook_audit (id INTEGER PRIMARY KEY, value INTEGER NOT NULL) "
                    "ENGINE=InnoDB"
                )
        finally:
            setup.close()

        destination = MySQLDestination()
        destination.execute_hook(
            [
                HookExecutionStatement("INSERT INTO hook_audit VALUES (7, 1)", 5.0),
                HookExecutionStatement("UPDATE hook_audit SET value = 2 WHERE id = 7", 5.0),
            ],
            config,
            {"phase": "post_load"},
            None,
        )

        with pytest.raises(SqlHookExecutionError):
            destination.execute_hook(
                [
                    HookExecutionStatement("INSERT INTO hook_audit VALUES (8, 3)", 5.0),
                    HookExecutionStatement("UPDATE missing_hook_table SET value = 4", 5.0),
                ],
                config,
                {"phase": "post_load"},
                None,
            )

        verify = pymysql.connect(
            host=config.host,
            port=config.port,
            database=config.dbname,
            user=config.user,
            password=config.password,
        )
        try:
            with verify.cursor() as cursor:
                cursor.execute("SELECT id, value FROM hook_audit ORDER BY id")
                assert cursor.fetchall() == ((7, 2),)
        finally:
            verify.close()


def test_mysql_destination_watchdog_bounds_dml_and_rolls_back_statement() -> None:
    require_docker()
    with _container() as container:
        config = _config(container)
        setup = pymysql.connect(
            host=config.host,
            port=config.port,
            database=config.dbname,
            user=config.user,
            password=config.password,
            autocommit=True,
        )
        try:
            with setup.cursor() as cursor:
                cursor.execute(
                    "CREATE TABLE hook_slow (id INTEGER PRIMARY KEY, value INTEGER NOT NULL) "
                    "ENGINE=InnoDB"
                )
                cursor.execute("INSERT INTO hook_slow VALUES (1, 10)")
        finally:
            setup.close()

        started = time.monotonic()
        with pytest.raises(SqlHookExecutionError) as raised:
            MySQLDestination().execute_hook(
                [
                    HookExecutionStatement(
                        "UPDATE hook_slow SET value = value + SLEEP(30) WHERE id = 1", 1.0
                    )
                ],
                config,
                {"phase": "post_load"},
                None,
            )
        elapsed = time.monotonic() - started

        assert raised.value.outcome.status == "timeout"
        assert elapsed < 8.0

        verify = pymysql.connect(
            host=config.host,
            port=config.port,
            database=config.dbname,
            user=config.user,
            password=config.password,
        )
        try:
            with verify.cursor() as cursor:
                cursor.execute("SELECT value FROM hook_slow WHERE id = 1")
                assert cursor.fetchone()[0] == 10
        finally:
            verify.close()
