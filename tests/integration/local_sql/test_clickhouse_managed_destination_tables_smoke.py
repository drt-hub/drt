"""Live ClickHouse proof for managed destination tables (#760).

Mocks can check SQL text, but only a real server can prove the CREATE/ALTER
statements, Nullable types, ReplacingMergeTree merge semantics, and EXCHANGE
shadow-table interaction are accepted by ClickHouse.
"""

from __future__ import annotations

import time
from datetime import datetime
from typing import Any

import pytest

from drt.config.models import ClickHouseDestinationConfig, SyncOptions
from drt.destinations.clickhouse import ClickHouseDestination

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

clickhouse_connect = pytest.importorskip("clickhouse_connect")
containers = pytest.importorskip("testcontainers.core.container")


def _start_client() -> tuple[Any, Any, str, int]:
    require_docker()
    container = (
        containers.DockerContainer("clickhouse/clickhouse-server:24.8-alpine")
        .with_exposed_ports(8123)
        .with_env("CLICKHOUSE_USER", "default")
        .with_env("CLICKHOUSE_PASSWORD", "chpass")
    )
    container.start()
    host = container.get_container_host_ip()
    port = int(container.get_exposed_port(8123))
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            client = clickhouse_connect.get_client(
                host=host, port=port, username="default", password="chpass", database="default"
            )
            client.command("SELECT 1")
            return container, client, host, port
        except Exception:  # noqa: BLE001 — ClickHouse is still starting
            time.sleep(1)
    container.stop()
    pytest.skip("ClickHouse container did not become ready")


def _config(table: str, host: str, port: int, **extra: Any) -> ClickHouseDestinationConfig:
    return ClickHouseDestinationConfig(
        type="clickhouse",
        host=host,
        port=port,
        database="default",
        table=table,
        upsert_key=["id"],
        **extra,
    )


def test_managed_clickhouse_create_append_drift_dedup_and_swap() -> None:
    container, client, host, port = _start_client()
    try:
        table = "drt_managed_clickhouse"
        client.command(f"DROP TABLE IF EXISTS `{table}__drt_swap`")
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        destination = ClickHouseDestination()
        config = _config(table, host, port, manage_table=True)
        options = SyncOptions()
        options._source_column_types = {
            "id": "integer",
            "score": "number",
            "active": "boolean",
            "seen_at": "timestamp",
        }

        created = destination.load(
            [{"id": 1, "score": 1.0, "active": True, "seen_at": datetime(2026, 1, 1)}],
            config,
            options,
        )
        assert created.success == 1
        assert (
            "ReplacingMergeTree" in client.query(f"SHOW CREATE TABLE `{table}`").result_rows[0][0]
        )
        assert client.query(f"SELECT count() FROM `{table}`").result_rows[0][0] == 1

        # A second managed run is idempotent: the table is reused and no CREATE
        # is needed, while normal inserts retain ClickHouse's existing behavior.
        second = ClickHouseDestination().load(
            [{"id": 2, "score": 2.0, "active": False, "seen_at": datetime(2026, 1, 2)}],
            config,
            SyncOptions(),
        )
        assert second.success == 1
        columns = client.query(f"DESCRIBE TABLE `{table}`").result_rows
        assert {row[0] for row in columns} == {"id", "score", "active", "seen_at"}

        append_config = _config(
            table, host, port, manage_table=False, on_schema_change="append_new_columns"
        )
        append_options = SyncOptions()
        append_options._source_column_types = {"note": "string"}
        appended = ClickHouseDestination().load(
            [{"id": 3, "note": "added"}], append_config, append_options
        )
        assert appended.success == 1
        assert any(
            row[0] == "note" and row[1] == "Nullable(String)"
            for row in client.query(f"DESCRIBE TABLE `{table}`").result_rows
        )

        with pytest.raises(ValueError, match="new column.*rejected"):
            ClickHouseDestination().load(
                [{"id": 4, "rejected": "no"}],
                _config(table, host, port, manage_table=False, on_schema_change="fail"),
                SyncOptions(),
            )

        # ReplacingMergeTree collapses duplicate keys only during a merge.
        ClickHouseDestination().load(
            [{"id": 1, "score": 9.0, "active": True, "seen_at": datetime(2026, 1, 3)}],
            _config(table, host, port, manage_table=False),
            SyncOptions(),
        )
        client.command(f"OPTIMIZE TABLE `{table}` FINAL")
        assert (
            client.query(f"SELECT count() FROM `{table}` FINAL WHERE id = 1").result_rows[0][0] == 1
        )

        # CREATE TABLE AS copies the managed engine to the swap shadow before
        # EXCHANGE TABLES promotes it.
        swap_destination = ClickHouseDestination()
        swap_options = SyncOptions(mode="replace", replace_strategy="swap")
        swap = swap_destination.load(
            [{"id": 10, "score": 10.0, "active": True, "seen_at": datetime(2026, 1, 4)}],
            _config(table, host, port, manage_table=True),
            swap_options,
        )
        assert swap.success == 1
        swap_destination.finalize_sync(_config(table, host, port, manage_table=True), swap_options)
        assert client.query(f"SELECT id FROM `{table}` FINAL").result_rows == [(10,)]
        assert (
            "ReplacingMergeTree" in client.query(f"SHOW CREATE TABLE `{table}`").result_rows[0][0]
        )
    finally:
        client.close()
        container.stop()
