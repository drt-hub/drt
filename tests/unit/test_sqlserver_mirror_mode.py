"""Unit coverage for SQL Server's staged mirror finalization (#1461)."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pydantic import ValidationError

from drt.config.models import SQLServerDestinationConfig, SyncConfig, SyncOptions
from drt.destinations.sqlserver import SQLServerDestination


def _config(**overrides: Any) -> SQLServerDestinationConfig:
    values: dict[str, Any] = {
        "type": "sqlserver",
        "host": "localhost",
        "database": "testdb",
        "user": "sa",
        "password": "secret",
        "table": "dbo.scores",
        "upsert_key": ["id"],
        "introspect_schema": False,
    }
    values.update(overrides)
    return SQLServerDestinationConfig(**values)


def _connection() -> MagicMock:
    conn = MagicMock()
    conn.cursor.return_value = MagicMock()
    return conn


def test_mirror_stages_keys_in_parameter_bounded_chunks() -> None:
    destination = SQLServerDestination()
    conn = _connection()
    cur = conn.cursor.return_value
    config = _config()
    records = [{"id": index} for index in range(2001)]

    destination._stage_mirror_source_keys(cur, records, config, None)

    assert cur.execute.call_args.args[0].startswith("SELECT TOP (0) [id] INTO")
    assert cur.executemany.call_count == 2
    assert len(cur.executemany.call_args_list[0].args[1]) == 2000
    assert len(cur.executemany.call_args_list[1].args[1]) == 1
    assert destination._mirror_stage_table is not None
    assert "__drt_mirror_keys_" in destination._mirror_stage_table


def test_finalize_mirror_deletes_against_stage_and_cleans_it_up() -> None:
    destination = SQLServerDestination()
    destination._mirror_stage_table = "dbo.scores__drt_mirror_keys_run"
    config = _config()
    options = SyncOptions(mode="mirror")
    conn = _connection()

    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        result = destination.finalize_sync(config, options)

    assert result is not None
    assert result.failed == 0
    statements = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
    assert any("NOT EXISTS" in statement for statement in statements)
    assert any("DROP TABLE IF EXISTS" in statement for statement in statements)
    assert all("VALUES" not in statement for statement in statements if "DELETE" in statement)
    conn.commit.assert_called_once()
    assert destination._mirror_stage_table is None


def test_finalize_mirror_skips_empty_source_without_connecting() -> None:
    destination = SQLServerDestination()

    with patch.object(SQLServerDestination, "_connect") as connect:
        assert destination.finalize_sync(_config(), SyncOptions(mode="mirror")) is None

    connect.assert_not_called()


def test_aborted_mirror_cleans_stage_without_deleting_target() -> None:
    destination = SQLServerDestination()
    destination._mirror_stage_table = "dbo.scores__drt_mirror_keys_run"
    destination._mirror_aborted = True
    conn = _connection()

    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        assert destination.finalize_sync(_config(), SyncOptions(mode="mirror")) is None

    statements = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
    assert statements == ["DROP TABLE IF EXISTS [dbo].[scores__drt_mirror_keys_run]"]
    conn.commit.assert_called_once()


@pytest.mark.parametrize(
    "options",
    [
        {"mirror": {"strategy": "tracked"}},
        {"mirror": {"strategy": "diff"}, "incremental_strategy": "diff"},
        {"mirror": {"scope": ["tenant_id"]}},
        {"incremental_strategy": "diff"},
        {"write_policy": "fill_empty"},
    ],
)
def test_unsupported_mirror_combinations_are_rejected_at_config_validation(
    options: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError, match="SQL Server.*mirror"):
        SyncConfig(
            name="sqlserver_mirror",
            model="SELECT 1",
            destination=_config(),
            sync=SyncOptions(mode="mirror", **options),
        )


def test_mirror_requires_a_destination_key_at_config_validation() -> None:
    with pytest.raises(ValidationError, match="requires destination.upsert_key"):
        SyncConfig(
            name="sqlserver_mirror",
            model="SELECT 1",
            destination=_config(upsert_key=None),
            sync=SyncOptions(mode="mirror"),
        )
