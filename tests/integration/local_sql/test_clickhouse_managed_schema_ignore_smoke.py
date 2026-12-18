"""Live ClickHouse proof for managed ``on_schema_change: ignore`` writes."""

from __future__ import annotations

import time
from typing import Any

import pytest

from drt.config.models import ClickHouseDestinationConfig, SyncOptions
from drt.destinations.clickhouse import ClickHouseDestination

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

clickhouse_connect = pytest.importorskip("clickhouse_connect")
containers = pytest.importorskip("testcontainers.core.container")


def test_ignore_rejects_an_empty_filtered_insert_and_writes_no_row() -> None:
    require_docker()
    container = (
        containers.DockerContainer("clickhouse/clickhouse-server:24.8-alpine")
        .with_exposed_ports(8123)
        .with_env("CLICKHOUSE_USER", "default")
        .with_env("CLICKHOUSE_PASSWORD", "chpass")
    )
    with container:
        port = int(container.get_exposed_port(8123))
        host = container.get_container_host_ip()
        deadline = time.monotonic() + 90
        client: Any | None = None
        while time.monotonic() < deadline:
            try:
                client = clickhouse_connect.get_client(
                    host=host, port=port, username="default", password="chpass"
                )
                client.command("SELECT 1")
                break
            except Exception:  # noqa: BLE001 — still starting
                time.sleep(1)
        else:
            pytest.skip("ClickHouse container did not become ready")

        assert client is not None
        table = "drt_empty_filtered_insert"
        client.command(f"DROP TABLE IF EXISTS {table}")
        client.command(
            f"CREATE TABLE {table} (id Nullable(Int32)) ENGINE = MergeTree ORDER BY tuple()"
        )
        config = ClickHouseDestinationConfig(
            type="clickhouse",
            host=host,
            port=port,
            user="default",
            password="chpass",
            database="default",
            table=table,
            upsert_key=None,
            manage_table=False,
            on_schema_change="ignore",
        )

        with pytest.raises(ValueError, match="every writable column.*empty ClickHouse INSERT"):
            ClickHouseDestination().load([{"ignored": "value"}], config, SyncOptions())

        assert client.query(f"SELECT count() FROM {table}").result_rows == [(0,)]
        client.command(f"DROP TABLE IF EXISTS {table}")
