"""Unit coverage for ClickHouse managed destination tables (#760)."""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from decimal import Decimal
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


def test_existing_type_drift_is_rejected_before_any_ddl() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("name", "Int64", "", "", "", ""),
            ]
        ),
    ]
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "name": "string"}

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="incompatible.*name.*string -> Int64"):
            destination.prepare_table(
                [{"id": 1, "name": "wrong family"}],
                _config(manage_table=True),
                options,
                dry_run=False,
            )

    client.command.assert_not_called()


def test_managed_column_and_key_quoting_keeps_dots_and_escapes_backticks() -> None:
    destination = ClickHouseDestination()
    config = _config(upsert_key=["event.source", "back`tick"])
    statement = destination._managed_build_create_table(
        config,
        ["event.source", "back`tick"],
        {"event.source": "string", "back`tick": "string"},
        [{"event.source": "web", "back`tick": "x"}],
    )
    assert "(`event.source` String, `back``tick` String)" in statement
    assert "ORDER BY (`event.source`, `back``tick`)" in statement


def test_existing_json_string_column_is_reconstructed_for_a_fresh_destination() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("payload", "Nullable(String)", "", "", "", ""),
            ]
        ),
    ]
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "payload": "json"}

    with patch.object(destination, "_connect", return_value=client):
        preparation = destination.prepare_table(
            [{"id": 1, "payload": {"ok": True}}],
            _config(manage_table=True),
            options,
            dry_run=False,
        )

    assert preparation.records == [{"id": 1, "payload": {"ok": True}}]
    assert destination._managed_encode_json_columns(preparation.records) == [
        {"id": 1, "payload": '{"ok": true}'}
    ]


def test_existing_json_string_without_declaration_is_refused() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("payload", "Nullable(String)", "", "", "", "")]),
    ]

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="without a declared JSON type"):
            destination.prepare_table(
                [{"payload": {"unsafe": True}}],
                _config(manage_table=True, upsert_key=None),
                SyncOptions(),
                dry_run=False,
            )


def test_null_upsert_key_is_rejected_before_connect_or_create() -> None:
    destination = ClickHouseDestination()
    with patch.object(destination, "_connect") as connect:
        with pytest.raises(ValueError, match="missing or null.*before any DDL"):
            destination.prepare_table(
                [{"id": None, "value": "bad"}],
                _config(manage_table=True),
                SyncOptions(),
                dry_run=False,
            )
    connect.assert_not_called()


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        ([Decimal("12.34"), Decimal("1.20")], "Decimal(4,2)"),
        ([Decimal("1E+40")], "String"),
    ],
)
def test_decimal_values_get_a_bounded_clickhouse_type(values: list[Decimal], expected: str) -> None:
    records = [{"amount": value} for value in values]
    assert ClickHouseDestination._managed_clickhouse_type("amount", None, records) == expected


def test_multi_batch_managed_plan_ddl_is_hash_seed_deterministic() -> None:
    script = textwrap.dedent(
        """
        from types import SimpleNamespace
        from unittest.mock import MagicMock, patch
        from drt.config.models import ClickHouseDestinationConfig, SyncOptions
        from drt.destinations.clickhouse import ClickHouseDestination

        client = MagicMock()
        client.query.return_value = SimpleNamespace(result_rows=[(0,)])
        config = ClickHouseDestinationConfig(
            type="clickhouse", host="localhost", database="default", table="scores",
            manage_table=True, on_schema_change="append_new_columns",
        )
        options = SyncOptions()
        options._source_column_types = {"id": "integer"}
        destination = ClickHouseDestination()
        with patch.object(destination, "_connect", return_value=client):
            destination.prepare_table([{"id": 1}], config, options, dry_run=True)
            options._source_column_types = {"id": "integer", "z": "string", "a": "string"}
            preparation = destination.prepare_table(
                [{"id": 1, "z": "z", "a": "a"}], config, options, dry_run=True
            )
        print("\\n".join(preparation.ddl))
        """
    )
    outputs = []
    for hash_seed in ("1", "2"):
        environment = os.environ.copy()
        environment["PYTHONHASHSEED"] = hash_seed
        completed = subprocess.run(
            [sys.executable, "-c", script],
            check=True,
            capture_output=True,
            text=True,
            env=environment,
        )
        outputs.append(completed.stdout)
    assert outputs[0] == outputs[1]
    assert "`z` Nullable(String)" in outputs[0]
    assert outputs[0].index("`z`") < outputs[0].index("`a`")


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
