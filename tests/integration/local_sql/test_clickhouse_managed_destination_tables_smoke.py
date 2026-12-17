"""Live ClickHouse proof for managed destination tables (#760).

Mocks can check SQL text, but only a real server can prove the CREATE/ALTER
statements, Nullable types, ReplacingMergeTree merge semantics, and EXCHANGE
shadow-table interaction are accepted by ClickHouse.
"""

from __future__ import annotations

import time
from datetime import datetime
from decimal import Decimal
from typing import Any

import pytest

from drt.config.models import ClickHouseDestinationConfig, SyncOptions
from drt.destinations.clickhouse import ClickHouseDestination

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

clickhouse_connect = pytest.importorskip("clickhouse_connect")
containers = pytest.importorskip("testcontainers.core.container")

CLICKHOUSE_USER = "default"
CLICKHOUSE_PASSWORD = "chpass"


def _start_client() -> tuple[Any, Any, str, int]:
    require_docker()
    container = (
        containers.DockerContainer("clickhouse/clickhouse-server:24.8-alpine")
        .with_exposed_ports(8123)
        .with_env("CLICKHOUSE_USER", CLICKHOUSE_USER)
        .with_env("CLICKHOUSE_PASSWORD", CLICKHOUSE_PASSWORD)
        .with_env("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
    )
    container.start()
    host = container.get_container_host_ip()
    port = int(container.get_exposed_port(8123))
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            client = clickhouse_connect.get_client(
                host=host,
                port=port,
                username=CLICKHOUSE_USER,
                password=CLICKHOUSE_PASSWORD,
                database="default",
            )
            client.command("SELECT 1")
            return container, client, host, port
        except Exception:  # noqa: BLE001 — ClickHouse is still starting
            time.sleep(1)
    container.stop()
    pytest.skip("ClickHouse container did not become ready")


def _config(table: str, host: str, port: int, **extra: Any) -> ClickHouseDestinationConfig:
    values: dict[str, Any] = {
        "type": "clickhouse",
        "host": host,
        "port": port,
        "database": "default",
        "table": table,
        "upsert_key": ["id"],
        "user": CLICKHOUSE_USER,
        "password": CLICKHOUSE_PASSWORD,
    }
    values.update(extra)
    return ClickHouseDestinationConfig(**values)


def test_managed_clickhouse_create_append_drift_and_dedup() -> None:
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
            [
                {
                    "id": 3,
                    "score": 3.0,
                    "active": True,
                    "seen_at": datetime(2026, 1, 3),
                    "note": "added",
                }
            ],
            append_config,
            append_options,
        )
        assert appended.success == 1
        assert any(
            row[0] == "note" and row[1] == "Nullable(String)"
            for row in client.query(f"DESCRIBE TABLE `{table}`").result_rows
        )

        # Ignore keeps the shared columns, but neither infers nor validates a
        # new source column and never writes it to ClickHouse.
        ignore_options = SyncOptions()
        ignore_options._source_column_types = {"ignored": "integer"}
        ignored = ClickHouseDestination().load(
            [
                {
                    "id": 7,
                    "score": 7.0,
                    "active": True,
                    "seen_at": datetime(2026, 1, 7),
                    "note": "ignored column test",
                    "ignored": "not an integer",
                }
            ],
            _config(table, host, port, manage_table=False, on_schema_change="ignore"),
            ignore_options,
        )
        assert ignored.success == 1
        assert "ignored" not in {
            row[0] for row in client.query(f"DESCRIBE TABLE `{table}`").result_rows
        }
        assert client.query(f"SELECT count() FROM `{table}` WHERE id = 7").result_rows[0][0] == 1

        before_declared_rejection = client.query(f"DESCRIBE TABLE `{table}`").result_rows
        declared_rejection_options = SyncOptions()
        declared_rejection_options._source_column_types = {"rejected": "integer"}
        with pytest.raises(ValueError, match="must be integers"):
            ClickHouseDestination().load(
                [
                    {
                        "id": 6,
                        "score": 6.0,
                        "active": True,
                        "seen_at": datetime(2026, 1, 6),
                        "note": "complete",
                        "rejected": "not an integer",
                    }
                ],
                _config(
                    table,
                    host,
                    port,
                    manage_table=False,
                    on_schema_change="append_new_columns",
                ),
                declared_rejection_options,
            )
        assert client.query(f"DESCRIBE TABLE `{table}`").result_rows == before_declared_rejection

        before_rejected_schema = client.query(f"DESCRIBE TABLE `{table}`").result_rows
        rejecting_options = SyncOptions()
        rejecting_options._source_column_types = {"accepted": "string"}
        with pytest.raises(ValueError, match=r"Cannot map Python value type\(s\).*object"):
            ClickHouseDestination().load(
                [
                    {
                        "id": 5,
                        "score": 5.0,
                        "active": True,
                        "seen_at": datetime(2026, 1, 5),
                        "note": "complete",
                        "accepted": "yes",
                        "rejected": object(),
                    }
                ],
                _config(
                    table,
                    host,
                    port,
                    manage_table=False,
                    on_schema_change="append_new_columns",
                ),
                rejecting_options,
            )
        assert client.query(f"DESCRIBE TABLE `{table}`").result_rows == before_rejected_schema

        with pytest.raises(ValueError, match="new column.*rejected"):
            ClickHouseDestination().load(
                [
                    {
                        "id": 4,
                        "score": 4.0,
                        "active": False,
                        "seen_at": datetime(2026, 1, 4),
                        "note": "complete",
                        "rejected": "no",
                    }
                ],
                _config(table, host, port, manage_table=False, on_schema_change="fail"),
                SyncOptions(),
            )

        # ReplacingMergeTree collapses duplicate keys only during a merge.
        ClickHouseDestination().load(
            [
                {
                    "id": 1,
                    "score": 9.0,
                    "active": True,
                    "seen_at": datetime(2026, 1, 3),
                    "note": "updated",
                }
            ],
            _config(table, host, port, manage_table=False),
            SyncOptions(),
        )
        client.command(f"OPTIMIZE TABLE `{table}` FINAL")
        assert (
            client.query(f"SELECT count() FROM `{table}` FINAL WHERE id = 1").result_rows[0][0] == 1
        )

    finally:
        client.close()
        container.stop()


def test_managed_clickhouse_rejects_sparse_replacing_merge_batch_including_new_columns() -> None:
    container, client, host, port = _start_client()
    try:
        table = "drt_managed_clickhouse_sparse_batch"
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        config = _config(
            table, host, port, manage_table=True, on_schema_change="append_new_columns"
        )
        destination = ClickHouseDestination()
        first = destination.load(
            [{"id": 1, "value": "kept"}],
            config,
            SyncOptions(),
        )
        assert first.success == 1

        with pytest.raises(ValueError, match="ReplacingMergeTree.*sparse records.*value"):
            destination.load([{"id": 2, "added": "new"}], config, SyncOptions())

        assert client.query(f"SELECT count() FROM `{table}`").result_rows[0][0] == 1
        assert "added" not in {
            row[0] for row in client.query(f"DESCRIBE TABLE `{table}`").result_rows
        }
    finally:
        client.close()
        container.stop()


def test_managed_clickhouse_allows_sparse_batch_on_existing_plain_merge_tree() -> None:
    container, client, host, port = _start_client()
    try:
        table = "drt_managed_clickhouse_sparse_merge_tree"
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        client.command(
            f"CREATE TABLE `{table}` (`id` Int64, `value` Nullable(String)) "
            "ENGINE = MergeTree ORDER BY `id`"
        )
        config = _config(table, host, port, manage_table=True, upsert_key=None)
        destination = ClickHouseDestination()

        assert destination.load([{"id": 1, "value": "kept"}], config, SyncOptions()).success == 1
        assert destination.load([{"id": 2}], config, SyncOptions()).success == 1

        assert client.query(f"SELECT id, value FROM `{table}` ORDER BY id").result_rows == [
            (1, "kept"),
            (2, None),
        ]
    finally:
        client.close()
        container.stop()


def test_managed_clickhouse_rejects_existing_type_drift_before_insert() -> None:
    container, client, host, port = _start_client()
    try:
        table = "drt_managed_clickhouse_type_drift"
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        client.command(
            f"CREATE TABLE `{table}` (`id` Int64, `name` Int64) "
            "ENGINE = ReplacingMergeTree ORDER BY id"
        )
        with pytest.raises(ValueError, match="incompatible.*name"):
            ClickHouseDestination().load(
                [{"id": 1, "name": "not an integer"}],
                _config(table, host, port, manage_table=True),
                SyncOptions(),
            )
        assert client.query(f"SELECT count() FROM `{table}`").result_rows[0][0] == 0
        assert client.query(f"DESCRIBE TABLE `{table}`").result_rows[1][1] == "Int64"
    finally:
        client.close()
        container.stop()


def test_managed_clickhouse_quotes_literal_dots_and_backticks_in_columns() -> None:
    container, client, host, port = _start_client()
    try:
        table = "drt_managed_clickhouse_quoted_columns"
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        config = _config(
            table,
            host,
            port,
            manage_table=True,
            upsert_key=["event.source", "back`tick"],
        )
        options = SyncOptions()
        options._source_column_types = {
            "event.source": "string",
            "back`tick": "string",
        }
        result = ClickHouseDestination().load(
            [{"event.source": "web", "back`tick": "a"}], config, options
        )
        assert result.success == 1
        names = {row[0] for row in client.query(f"DESCRIBE TABLE `{table}`").result_rows}
        assert names == {"event.source", "back`tick"}
        # SHOW CREATE uses ClickHouse's server-specific backslash escaping for
        # embedded backticks. Assert the semantic contract instead: the exact
        # names are visible through DESCRIBE and can be used in a round trip.
        assert client.query(f"SELECT `event.source`, `back``tick` FROM `{table}`").result_rows == [
            ("web", "a")
        ]
    finally:
        client.close()
        container.stop()


def test_managed_clickhouse_reconstructs_json_encoding_for_fresh_destination() -> None:
    container, client, host, port = _start_client()
    try:
        table = "drt_managed_clickhouse_json_reuse"
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        config = _config(table, host, port, manage_table=True)
        first_options = SyncOptions()
        first_options._source_column_types = {"id": "integer", "payload": "json"}
        assert (
            ClickHouseDestination()
            .load([{"id": 1, "payload": {"kind": "first"}}], config, first_options)
            .success
            == 1
        )

        second_options = SyncOptions()
        second_options._source_column_types = {"id": "integer", "payload": "json"}
        assert (
            ClickHouseDestination()
            .load([{"id": 2, "payload": {"kind": "second"}}], config, second_options)
            .success
            == 1
        )
        payloads = client.query(f"SELECT payload FROM `{table}` ORDER BY id").result_rows
        assert payloads == [('{"kind": "first"}',), ('{"kind": "second"}',)]
    finally:
        client.close()
        container.stop()


def test_managed_clickhouse_rejects_null_upsert_key_before_create() -> None:
    container, client, host, port = _start_client()
    try:
        table = "drt_managed_clickhouse_null_key"
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        with pytest.raises(ValueError, match="missing or null.*before any DDL"):
            ClickHouseDestination().load(
                [{"id": None, "value": "rejected"}],
                _config(table, host, port, manage_table=True),
                SyncOptions(),
            )
        assert client.query(f"EXISTS TABLE `{table}`").result_rows[0][0] == 0
    finally:
        client.close()
        container.stop()


def test_managed_clickhouse_rejects_empty_record_before_create() -> None:
    container, client, host, port = _start_client()
    try:
        table = "drt_managed_clickhouse_empty_record"
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        with pytest.raises(ValueError, match="no fields at all"):
            ClickHouseDestination().load(
                [{}, {"value": 1}],
                _config(table, host, port, manage_table=True, upsert_key=None),
                SyncOptions(),
            )
        assert client.query(f"EXISTS TABLE `{table}`").result_rows[0][0] == 0
    finally:
        client.close()
        container.stop()


def test_managed_clickhouse_mirror_quotes_embedded_backtick_key() -> None:
    container, client, host, port = _start_client()
    try:
        table = "drt_managed_clickhouse_mirror_quoted_key"
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        config = _config(
            table,
            host,
            port,
            manage_table=True,
            upsert_key=["back`tick"],
        )
        options = SyncOptions(mode="mirror")
        options._source_column_types = {"back`tick": "string", "value": "integer"}
        destination = ClickHouseDestination()
        assert destination.load([{"back`tick": "keep", "value": 1}], config, options).success == 1
        client.command(f"INSERT INTO `{table}` (`back``tick`, `value`) VALUES ('stale', 2)")

        destination.finalize_sync(config, options)
        assert client.query(
            f"SELECT `back``tick`, value FROM `{table}` FINAL ORDER BY value"
        ).result_rows == [("keep", 1)]
    finally:
        client.close()
        container.stop()


def test_managed_clickhouse_tracked_mirror_keeps_loaded_row_after_key_migration() -> None:
    container, client, host, port = _start_client()
    try:
        from drt.destinations._mirror_state import key_hash, key_json

        table = "drt_managed_clickhouse_tracked_key_migration"
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        client.command("DROP TABLE IF EXISTS `_drt_synced_keys`")
        client.command(
            f"CREATE TABLE `{table}` (`id` String, `value` String) "
            "ENGINE = ReplacingMergeTree ORDER BY `id`"
        )
        client.command(
            "CREATE TABLE `_drt_synced_keys` ("
            "sync_name String, key_hash String, key_json String"
            ") ENGINE = MergeTree ORDER BY (sync_name, key_hash)"
        )
        client.insert(
            "_drt_synced_keys",
            [[table, key_hash((1,)), key_json((1,))]],
            column_names=["sync_name", "key_hash", "key_json"],
        )

        config = _config(table, host, port, manage_table=True)
        options = SyncOptions(mode="mirror", mirror={"strategy": "tracked"})
        options._source_column_types = {"id": "string", "value": "string"}
        destination = ClickHouseDestination()
        assert destination.load([{"id": "1", "value": "new"}], config, options).success == 1

        destination.finalize_sync(config, options)

        assert client.query(f"SELECT id, value FROM `{table}` FINAL").result_rows == [("1", "new")]
    finally:
        client.close()
        container.stop()


def test_managed_clickhouse_infers_native_decimal_values() -> None:
    container, client, host, port = _start_client()
    try:
        table = "drt_managed_clickhouse_decimal"
        client.command(f"DROP TABLE IF EXISTS `{table}`")
        result = ClickHouseDestination().load(
            [
                {"id": 1, "amount": Decimal("12.34")},
                {"id": 2, "amount": Decimal("1.20")},
            ],
            _config(table, host, port, manage_table=True),
            SyncOptions(),
        )
        assert result.success == 2
        columns = client.query(f"DESCRIBE TABLE `{table}`").result_rows
        assert next(row[1] for row in columns if row[0] == "amount") == "Nullable(Decimal(4, 2))"
        assert client.query(f"SELECT amount FROM `{table}` ORDER BY id").result_rows == [
            (Decimal("12.34"),),
            (Decimal("1.20"),),
        ]
    finally:
        client.close()
        container.stop()
