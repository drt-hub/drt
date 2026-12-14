"""Real ClickHouse destination post-load hook coverage for ADR 0022 PR 3b."""

from __future__ import annotations

import time
from collections.abc import Iterator
from typing import Any

import pytest

from drt.config.models import ClickHouseDestinationConfig
from drt.destinations.clickhouse import ClickHouseDestination
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

clickhouse_connect = pytest.importorskip("clickhouse_connect")
containers = pytest.importorskip("testcontainers.core.container")


@pytest.fixture(scope="module")
def ch() -> Iterator[tuple[str, int]]:
    require_docker()
    container = (
        containers.DockerContainer("clickhouse/clickhouse-server:24.8-alpine")
        .with_exposed_ports(8123)
        .with_env("CLICKHOUSE_USER", "default")
        .with_env("CLICKHOUSE_PASSWORD", "chpass")
    )
    with container:
        host = container.get_container_host_ip()
        port = int(container.get_exposed_port(8123))
        client: Any | None = None
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            try:
                client = clickhouse_connect.get_client(
                    host=host, port=port, username="default", password="chpass"
                )
                client.command("SELECT 1")
                break
            except Exception:  # noqa: BLE001 — still starting
                if client is not None:
                    client.close()
                client = None
                time.sleep(1)
        else:
            pytest.skip("ClickHouse container did not become ready")
        assert client is not None
        client.close()
        yield host, port


def _config(host: str, port: int, table: str) -> ClickHouseDestinationConfig:
    return ClickHouseDestinationConfig(
        type="clickhouse",
        host=host,
        port=port,
        user="default",
        password="chpass",
        database="default",
        table=table,
    )


def test_clickhouse_destination_hook_runs_real_sql_and_reports_real_sql_failure(
    ch: tuple[str, int],
) -> None:
    host, port = ch
    table = "drt_hook_audit"
    client = clickhouse_connect.get_client(
        host=host, port=port, username="default", password="chpass"
    )
    try:
        client.command(f"DROP TABLE IF EXISTS {table}")
    finally:
        client.close()

    config = _config(host, port, table)
    destination = ClickHouseDestination()
    destination.execute_hook(
        [
            HookExecutionStatement(
                f"CREATE TABLE {table} (id Int32, value String) ENGINE = MergeTree ORDER BY id",
                5.0,
            )
        ],
        config,
        {"phase": "post_load"},
        None,
    )
    destination.execute_hook(
        [HookExecutionStatement(f"INSERT INTO {table} VALUES (7, 'ok')", 5.0)],
        config,
        {"phase": "post_load"},
        None,
    )

    verify = clickhouse_connect.get_client(
        host=host, port=port, username="default", password="chpass"
    )
    try:
        assert verify.query(f"SELECT id, value FROM {table}").result_rows == [(7, "ok")]
    finally:
        verify.close()

    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("SELEC secret_hook_value", 5.0)],
            config,
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "failed"
    assert "secret_hook_value" not in str(raised.value)


def test_clickhouse_destination_hook_uses_real_server_timeout(ch: tuple[str, int]) -> None:
    host, port = ch
    config = _config(host, port, "drt_hook_timeout_target")

    with pytest.raises(SqlHookExecutionError) as raised:
        ClickHouseDestination().execute_hook(
            [HookExecutionStatement("SELECT sleep(3)", 1.0)],
            config,
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "timeout"
    assert raised.value.outcome.error_code == "hook_timed_out"
