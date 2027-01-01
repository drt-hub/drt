"""Two interleaved swap runs on a real ClickHouse must not mix their rows."""

from __future__ import annotations

import pytest

from drt.config.models import ClickHouseDestinationConfig, SyncOptions
from drt.destinations.clickhouse import ClickHouseDestination

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

clickhouse_connect = pytest.importorskip("clickhouse_connect")
testcontainers_clickhouse = pytest.importorskip("testcontainers.clickhouse")


def test_interleaved_swaps_publish_one_complete_run() -> None:
    require_docker()
    with testcontainers_clickhouse.ClickHouseContainer(
        "clickhouse/clickhouse-server:24.8", username="drt", password="drt", dbname="drt"
    ) as container:
        connect = {
            "host": container.get_container_host_ip(),
            "port": int(container.get_exposed_port(8123)),
            "database": "drt",
            "user": "drt",
            "password": "drt",
        }
        client = clickhouse_connect.get_client(
            host=connect["host"],
            port=connect["port"],
            database="drt",
            username="drt",
            password="drt",
        )
        client.command("CREATE TABLE swapped (id Int32) ENGINE = MergeTree ORDER BY id")
        config = ClickHouseDestinationConfig(type="clickhouse", table="swapped", **connect)
        options = SyncOptions(mode="replace", replace_strategy="swap")
        first, second = ClickHouseDestination(), ClickHouseDestination()

        first.load([{"id": 1}], config, options)
        second.load([{"id": 2}], config, options)
        first.load([{"id": 3}], config, options)
        first.finalize_sync(config, options)
        assert client.query("SELECT id FROM swapped ORDER BY id").result_rows == [(1,), (3,)]

        second.finalize_sync(config, options)
        assert client.query("SELECT id FROM swapped").result_rows == [(2,)]
        assert client.query("SHOW TABLES LIKE '%__drt_swap%'").result_rows == []

        # A run that never reaches the exchange leaves nothing behind.
        abandoned = ClickHouseDestination()
        abandoned.load([{"id": 4}], config, options)
        abandoned.reset_write_state(config, options)
        assert client.query("SHOW TABLES LIKE '%__drt_swap%'").result_rows == []
        assert client.query("SELECT id FROM swapped").result_rows == [(2,)]

        # Leftovers of killed runs are bounded; other names do not count.
        client.command("CREATE TABLE swapped__drt_swap AS swapped")
        for number in range(3):
            client.command(f"CREATE TABLE swapped__drt_swap_{number:016x} AS swapped")
        for table in ("swapped", "drt.swapped"):
            blocked = ClickHouseDestinationConfig(type="clickhouse", table=table, **connect)
            with pytest.raises(RuntimeError, match="3 swap shadow tables already exist"):
                ClickHouseDestination().load([{"id": 5}], blocked, options)
        client.command(f"DROP TABLE swapped__drt_swap_{0:016x}")
        allowed = ClickHouseDestination()
        allowed.load([{"id": 5}], config, options)
        allowed.finalize_sync(config, options)
        assert client.query("SELECT id FROM swapped").result_rows == [(5,)]
