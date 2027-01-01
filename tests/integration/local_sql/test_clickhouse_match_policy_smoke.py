"""Live ClickHouse proof for the safe ``match_policy`` slice (#757)."""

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


@pytest.mark.parametrize(
    ("table", "key_ddl", "key_column", "existing_key", "missing_key"),
    [
        ("drt_match_policy_integer", "id UInt64", "id", 1, 2),
        (
            "drt_match_policy_string",
            "email String",
            "email",
            "existing@example.com",
            "missing@example.com",
        ),
    ],
)
def test_clickhouse_update_only_mutates_existing_rows_without_inserting(
    table: str,
    key_ddl: str,
    key_column: str,
    existing_key: int | str,
    missing_key: int | str,
) -> None:
    require_docker()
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
        client: Any | None = None
        while time.monotonic() < deadline:
            try:
                client = clickhouse_connect.get_client(
                    host=host, port=port, username="default", password="chpass"
                )
                client.command("SELECT 1")
                break
            except Exception:  # noqa: BLE001 — ClickHouse is still starting
                time.sleep(1)
        else:
            pytest.skip("ClickHouse container did not become ready")

        assert client is not None
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        client.command(
            f"CREATE TABLE `{table}` ({key_ddl}, score Int32) ENGINE = MergeTree "
            f"ORDER BY `{key_column}`"
        )
        client.command(f"INSERT INTO `{table}` VALUES ({existing_key!r}, 10)")
        config = ClickHouseDestinationConfig(
            type="clickhouse",
            host=host,
            port=port,
            database="default",
            user="default",
            password="chpass",
            table=table,
            upsert_key=[key_column],
        )

        result = ClickHouseDestination().load(
            [
                {key_column: existing_key, "score": 20},
                {key_column: missing_key, "score": 30},
            ],
            config,
            SyncOptions(match_policy="update_only"),
        )

        assert result.success == 1
        assert result.skipped == 1
        assert result.skipped_no_match == 1
        assert client.query(
            f"SELECT `{key_column}`, score FROM `{table}` ORDER BY `{key_column}`"
        ).result_rows == [(existing_key, 20)]
        client.command(f"DROP TABLE `{table}`")
        client.close()
