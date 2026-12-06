"""Unit coverage for ClickHouse managed destination tables (#760)."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from drt.config.models import ClickHouseDestinationConfig, SyncOptions
from drt.destinations.clickhouse import ClickHouseDestination


def _config(**overrides: Any) -> ClickHouseDestinationConfig:
    values: dict[str, Any] = {
        "type": "clickhouse",
        "host": "localhost",
        "database": "analytics",
        "table": "analytics.scores",
        "upsert_key": ["id"],
    }
    values.update(overrides)
    return ClickHouseDestinationConfig(**values)


def _result(rows: list[tuple[Any, ...]]) -> SimpleNamespace:
    return SimpleNamespace(result_rows=rows)


def test_clickhouse_managed_config_is_opt_in_and_strict() -> None:
    assert _config().manage_table is False
    assert _config().on_schema_change == "fail"
    assert _config(manage_table=True, on_schema_change="ignore").manage_table is True


def test_create_is_previewed_without_executing_ddl() -> None:
    client = MagicMock()
    client.query.return_value = _result([(0,)])
    destination = ClickHouseDestination()
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "score": "number", "payload": "json"}

    with patch.object(destination, "_connect", return_value=client):
        preparation = destination.prepare_table(
            [{"id": 1, "score": 0.5, "payload": "{}"}],
            _config(manage_table=True),
            options,
            dry_run=True,
        )

    assert preparation.ddl == [
        "CREATE TABLE IF NOT EXISTS `analytics`.`scores` "
        "(`id` Int64, `score` Nullable(Float64), `payload` Nullable(String)) "
        "ENGINE = ReplacingMergeTree ORDER BY `id`"
    ]
    client.command.assert_not_called()


def test_keyless_create_uses_plain_mergetree_and_tuple_ordering() -> None:
    destination = ClickHouseDestination()
    options = SyncOptions()
    options._source_column_types = {"label": "string"}
    client = MagicMock()
    client.query.return_value = _result([(0,)])

    with patch.object(destination, "_connect", return_value=client):
        preparation = destination.prepare_table(
            [{"label": "x"}],
            _config(table="scores", upsert_key=None, manage_table=True),
            options,
            dry_run=True,
        )

    assert preparation.ddl[0].endswith("ENGINE = MergeTree ORDER BY tuple()")


def test_append_new_columns_is_nullable_and_uses_existing_qualification() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Int64", "", "", "", "")]),
    ]
    options = SyncOptions()
    options._source_column_types = {"note": "string"}

    with patch.object(destination, "_connect", return_value=client):
        preparation = destination.prepare_table(
            [{"id": 1, "note": "new"}],
            _config(manage_table=False, on_schema_change="append_new_columns"),
            options,
            dry_run=True,
        )

    assert preparation.ddl == [
        "ALTER TABLE `analytics`.`scores` ADD COLUMN IF NOT EXISTS `note` Nullable(String)"
    ]
    client.command.assert_not_called()


def test_fail_refuses_schema_drift_before_any_ddl_or_write() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Int64", "", "", "", "")]),
    ]

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="new column.*note"):
            destination.prepare_table(
                [{"id": 1, "note": "new"}],
                _config(manage_table=False, on_schema_change="fail"),
                SyncOptions(),
                dry_run=False,
            )

    client.command.assert_not_called()


def test_ignore_filters_new_columns_from_the_insert_batch() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Int64", "", "", "", "")]),
    ]

    with patch.object(destination, "_connect", return_value=client):
        preparation = destination.prepare_table(
            [{"id": 1, "note": "ignored"}],
            _config(manage_table=False, on_schema_change="ignore"),
            SyncOptions(),
            dry_run=False,
        )

    assert preparation.records == [{"id": 1}]
    assert preparation.warnings and "note" in preparation.warnings[0]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("hello", "String"),
        (1, "Int64"),
        (1.5, "Float64"),
        (True, "Bool"),
    ],
)
def test_python_values_have_conservative_clickhouse_types(value: Any, expected: str) -> None:
    assert (
        ClickHouseDestination._managed_clickhouse_type("value", None, [{"value": value}])
        == expected
    )


def test_unmappable_python_value_is_refused_clearly() -> None:
    with pytest.raises(ValueError, match="Cannot map Python value type"):
        ClickHouseDestination._managed_clickhouse_type("value", None, [{"value": object()}])


def test_managed_load_preserves_swap_engine_ddl_shape() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(0,)]),
        _result([("id", "Int64", "", "", "", ""), ("score", "Nullable(Float64)", "", "", "", "")]),
    ]
    config = _config(manage_table=True)
    options = SyncOptions(mode="replace", replace_strategy="swap")
    options._source_column_types = {"id": "integer", "score": "number"}

    with patch.object(destination, "_connect", return_value=client):
        result = destination.load([{"id": 1, "score": 0.5}], config, options)

    assert result.ddl[0].startswith("CREATE TABLE IF NOT EXISTS `analytics`.`scores`")
    assert any(
        "CREATE TABLE `analytics`.`scores__drt_swap` AS" in call.args[0]
        for call in client.command.call_args_list
    )


def test_append_alters_an_existing_replace_shadow_too() -> None:
    destination = ClickHouseDestination()
    destination._swap_shadow_created = True
    destination._swap_table = "analytics.scores"
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Int64", "", "", "", "")]),
    ]
    options = SyncOptions()
    options._source_column_types = {"note": "string"}

    with patch.object(destination, "_connect", return_value=client):
        preparation = destination.prepare_table(
            [{"id": 1, "note": "new"}],
            _config(manage_table=False, on_schema_change="append_new_columns"),
            options,
            dry_run=False,
        )

    assert len(preparation.ddl) == 2
    assert [call.args[0] for call in client.command.call_args_list] == preparation.ddl
    assert preparation.ddl[1].startswith("ALTER TABLE `analytics`.`scores__drt_swap` ADD COLUMN")
