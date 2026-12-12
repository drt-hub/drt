"""Unit coverage for ClickHouse managed destination tables (#760)."""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from drt.config.models import ClickHouseDestinationConfig, SyncOptions
from drt.config.sync_options import (
    BackfillConfig,
    ConditionThreshold,
    SyncConfig,
    WatermarkConfig,
    _find_backfill_like_unknown_key,
)
from drt.destinations.base import TablePreparation
from drt.destinations.clickhouse import ClickHouseDestination
from drt.engine.diff import compute_diff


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


def _engine_result(name: str = "MergeTree", engine_full: str | None = None) -> SimpleNamespace:
    return _result([(name, engine_full or name)])


@pytest.mark.parametrize(
    ("engine", "engine_full", "is_replacing"),
    [
        ("MergeTree", "MergeTree ORDER BY `id`", False),
        ("ReplacingMergeTree", "ReplacingMergeTree ORDER BY `id`", True),
    ],
)
def test_managed_engine_accepts_supported_system_tables_engines(
    engine: str, engine_full: str, is_replacing: bool
) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _engine_result(engine, engine_full)

    assert destination._managed_describe_engine(client, "analytics.scores") == (
        engine,
        None,
    )
    assert destination._managed_is_replacing_merge_tree is is_replacing


@pytest.mark.parametrize(
    ("table", "database_clause", "parameters"),
    [
        (
            "analytics.scores",
            "database = {database_name:String}",
            {"database_name": "analytics", "table_name": "scores"},
        ),
        ("scores", "database = currentDatabase()", {"table_name": "scores"}),
    ],
)
def test_managed_engine_lookup_scopes_system_tables_to_database(
    table: str, database_clause: str, parameters: dict[str, str]
) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _engine_result()

    destination._managed_describe_engine(client, table)

    client.query.assert_called_once_with(
        "SELECT engine, engine_full FROM system.tables "
        f"WHERE {database_clause} AND name = {{table_name:String}}",
        parameters=parameters,
    )


@pytest.mark.parametrize(
    "engine",
    [
        "Distributed",
        "Memory",
        "Log",
        "ReplicatedMergeTree",
        "ReplicatedReplacingMergeTree",
        "SummingMergeTree",
        "AggregatingMergeTree",
        "CollapsingMergeTree",
    ],
)
def test_managed_engine_rejects_unsupported_system_tables_engines(engine: str) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _engine_result(engine, f"{engine} ORDER BY `id`")

    with pytest.raises(ValueError, match=r"unsupported engine.*MergeTree"):
        destination._managed_describe_engine(client, "analytics.scores")


@pytest.mark.parametrize(
    ("engine_full", "expected_version"),
    [
        ("ReplacingMergeTree(updated_at) ORDER BY `id`", "updated_at"),
        (
            "ReplacingMergeTree(`updated_at`, is_deleted) ORDER BY `id`",
            "updated_at",
        ),
    ],
)
def test_managed_engine_parses_version_from_top_level_replacing_arguments(
    engine_full: str, expected_version: str
) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _engine_result("ReplacingMergeTree", engine_full)

    assert destination._managed_describe_engine(client, "analytics.scores") == (
        "ReplacingMergeTree",
        expected_version,
    )


def test_clickhouse_managed_config_is_opt_in_and_strict() -> None:
    assert _config().manage_table is False
    assert _config().on_schema_change == "fail"
    assert _config(manage_table=True, on_schema_change="ignore").manage_table is True


def test_version_column_requires_an_upsert_key() -> None:
    with pytest.raises(ValueError, match="version_column requires destination.upsert_key"):
        _config(upsert_key=None, version_column="updated_at")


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
    assert "merge time and is nondeterministic" in preparation.warnings[0]
    client.command.assert_not_called()


def test_create_revalidates_the_real_engine_before_insert() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(0,)]),
        _result([("id", "Int64", "", "", "", "")]),
        _engine_result("MergeTree"),
    ]

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="engine MergeTree.*requires ReplacingMergeTree"):
            destination.prepare_table(
                [{"id": 1}],
                _config(manage_table=True),
                SyncOptions(),
                dry_run=False,
            )

    assert client.command.call_count == 1
    client.insert.assert_not_called()
    assert client.query.call_args_list[-1].kwargs["parameters"] == {
        "database_name": "analytics",
        "table_name": "scores",
    }


def test_version_column_is_quoted_and_makes_replacing_merge_deterministic() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _result([(0,)])
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "updated_at": "timestamp"}

    with patch.object(destination, "_connect", return_value=client):
        preparation = destination.prepare_table(
            [{"id": 1, "updated_at": "2026-01-01T00:00:00"}],
            _config(manage_table=True, version_column="updated_at"),
            options,
            dry_run=True,
        )

    assert "ENGINE = ReplacingMergeTree(`updated_at`) ORDER BY `id`" in preparation.ddl[0]
    assert "`updated_at` DateTime64(6)" in preparation.ddl[0]
    assert not preparation.warnings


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
        _engine_result("ReplacingMergeTree"),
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


def test_new_column_validation_rejects_before_any_alter() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Int64", "", "", "", "")]),
        _engine_result("ReplacingMergeTree"),
    ]
    options = SyncOptions()

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match=r"Cannot map Python value type\(s\).*object"):
            destination.prepare_table(
                [{"id": 1, "accepted": "yes", "rejected": object()}],
                _config(manage_table=False, on_schema_change="append_new_columns"),
                options,
                dry_run=False,
            )

    client.command.assert_not_called()


def test_declared_new_column_values_are_validated_before_any_alter() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Int64", "", "", "", "")]),
        _engine_result("ReplacingMergeTree"),
    ]
    options = SyncOptions()
    options._source_column_types = {"rejected": "integer"}

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="must be integers"):
            destination.prepare_table(
                [{"id": 1, "rejected": "not an integer"}],
                _config(manage_table=False, on_schema_change="append_new_columns"),
                options,
                dry_run=False,
            )

    client.command.assert_not_called()


def test_declared_string_values_are_validated_before_any_alter() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Int64", "", "", "", "")]),
        _engine_result("ReplacingMergeTree"),
    ]
    options = SyncOptions()
    options._source_column_types = {"rejected": "string"}

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match=r"must be strings \(bytes or str\)"):
            destination.prepare_table(
                [{"id": 1, "rejected": 42}],
                _config(manage_table=False, on_schema_change="append_new_columns"),
                options,
                dry_run=False,
            )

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
        _engine_result("ReplacingMergeTree"),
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


def test_ignore_still_rejects_type_drift_on_shared_columns() -> None:
    """ignore applies to new columns, not incompatible shared columns."""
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
        _engine_result("ReplacingMergeTree"),
    ]
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "name": "string"}

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="incompatible.*name.*string -> Int64"):
            destination.prepare_table(
                [{"id": 1, "name": "wrong family"}],
                _config(manage_table=True, on_schema_change="ignore"),
                options,
                dry_run=False,
            )

    client.command.assert_not_called()


@pytest.mark.parametrize("destination_type", ["Nullable(String)", "Nullable(Int64)"])
def test_none_only_source_values_are_compatible_with_nullable_destinations(
    destination_type: str,
) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("value", destination_type, "", "", "", "")]),
        _engine_result("MergeTree"),
    ]

    with patch.object(destination, "_connect", return_value=client):
        preparation = destination.prepare_table(
            [{"value": None}],
            _config(manage_table=True, upsert_key=None),
            SyncOptions(),
            dry_run=False,
        )

    assert preparation.records == [{"value": None}]
    client.command.assert_not_called()


def test_none_only_source_values_are_rejected_by_non_nullable_destination() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("value", "String", "", "", "", "")]),
        _engine_result("MergeTree"),
    ]

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="incompatible.*value.*unknown source -> String"):
            destination.prepare_table(
                [{"value": None}],
                _config(manage_table=True, upsert_key=None),
                SyncOptions(),
                dry_run=False,
            )

    client.command.assert_not_called()


def test_managed_replacing_merge_rejects_sparse_records_before_insert() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("note", "Nullable(String)", "", "", "", ""),
            ]
        ),
        _engine_result("ReplacingMergeTree"),
    ]

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="ReplacingMergeTree.*sparse records.*note"):
            destination.load(
                [{"id": 1, "note": "kept"}, {"id": 1}],
                _config(manage_table=True),
                SyncOptions(),
            )

    client.insert.assert_not_called()


def test_managed_replacing_merge_rejects_sparse_records_on_later_batch() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(0,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("note", "Nullable(String)", "", "", "", ""),
            ]
        ),
        _engine_result("ReplacingMergeTree"),
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("note", "Nullable(String)", "", "", "", ""),
            ]
        ),
        _engine_result("ReplacingMergeTree"),
        _engine_result("ReplacingMergeTree"),
    ]
    config = _config(manage_table=True)

    with patch.object(destination, "_connect", return_value=client):
        destination.load([{"id": 1, "note": "kept"}], config, SyncOptions())
        with pytest.raises(ValueError, match="ReplacingMergeTree.*sparse records.*note"):
            destination.load([{"id": 2}], config, SyncOptions())

    assert client.insert.call_count == 1


def test_existing_version_column_must_have_a_supported_family() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("updated_at", "Float64", "", "", "", ""),
            ]
        ),
        _engine_result("ReplacingMergeTree", "ReplacingMergeTree(updated_at)"),
    ]
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "updated_at": "timestamp"}

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="version column.*Float64"):
            destination.prepare_table(
                [{"id": 1, "updated_at": "2026-01-01T00:00:00"}],
                _config(manage_table=True, version_column="updated_at"),
                options,
                dry_run=False,
            )

    client.command.assert_not_called()


def test_existing_version_column_requires_matching_replacing_merge_engine() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("updated_at", "DateTime64(6)", "", "", "", ""),
            ]
        ),
        _engine_result("MergeTree"),
    ]
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "updated_at": "timestamp"}

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="not the configured version_column.*updated_at"):
            destination.prepare_table(
                [{"id": 1, "updated_at": "2026-01-01T00:00:00"}],
                _config(manage_table=True, version_column="updated_at"),
                options,
                dry_run=False,
            )

    client.command.assert_not_called()


@pytest.mark.parametrize(
    ("second_batch", "message"),
    [
        ([{"id": 2}], "missing or null"),
        ([{"id": 2, "updated_at": None}], "missing or null"),
        ([{"id": 2, "updated_at": 256}], "UInt8 range"),
    ],
)
def test_version_column_is_validated_on_every_managed_batch(
    second_batch: list[dict[str, Any]], message: str
) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _result([(0,)])
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "updated_at": "UInt8"}
    config = _config(manage_table=True, version_column="updated_at")

    with patch.object(destination, "_connect", return_value=client):
        destination.prepare_table([{"id": 1, "updated_at": 1}], config, options, dry_run=True)
        with pytest.raises(ValueError, match=message):
            destination.prepare_table(second_batch, config, options, dry_run=True)

    client.query.assert_called_once()


@pytest.mark.parametrize(
    ("second_value", "message"),
    [(256, "UInt8 range"), ("not an integer", "must be integers")],
)
def test_real_managed_load_validates_known_integer_types_on_every_batch(
    second_value: Any, message: str
) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "UInt8", "", "", "", "")]),
        _engine_result("ReplacingMergeTree"),
    ]
    config = _config(manage_table=True, upsert_key=["id"])
    options = SyncOptions()
    options._source_column_types = {"id": "integer"}

    with patch.object(destination, "_connect", return_value=client):
        destination.load([{"id": 1}], config, options)
        with pytest.raises(ValueError, match=message):
            destination.load([{"id": second_value}], config, options)

    assert client.insert.call_count == 1
    assert client.insert.call_args.args[1] == [[1]]


def test_real_managed_load_validates_known_version_type_on_every_batch() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "UInt8", "", "", "", ""),
                ("version", "UInt8", "", "", "", ""),
            ]
        ),
        _engine_result("ReplacingMergeTree", "ReplacingMergeTree(version)"),
    ]
    config = _config(manage_table=True, version_column="version")
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "version": "integer"}

    with patch.object(destination, "_connect", return_value=client):
        destination.load([{"id": 1, "version": 1}], config, options)
        with pytest.raises(ValueError, match="UInt8 range"):
            destination.load([{"id": 1, "version": 256}], config, options)

    assert client.insert.call_count == 1


def test_dry_run_managed_load_validates_known_types_on_later_ignore_batch() -> None:
    """Previewing a later batch must match the real load's type guard."""
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "UInt8", "", "", "", "")]),
        _engine_result("ReplacingMergeTree"),
    ]
    config = _config(manage_table=True, on_schema_change="ignore")
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "ignored": "string"}

    with patch.object(destination, "_connect", return_value=client):
        destination.prepare_table([{"id": 1}], config, options, dry_run=True)
        with pytest.raises(ValueError, match="UInt8 range"):
            destination.prepare_table(
                [{"id": 256, "ignored": "not loaded"}],
                config,
                options,
                dry_run=True,
            )

    client.command.assert_not_called()


@pytest.mark.parametrize("dry_run", [True, False], ids=["dry-run-plan", "real-load"])
def test_ignore_skips_type_inference_for_unwritable_columns(dry_run: bool) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Int64", "", "", "", "")]),
        _engine_result("ReplacingMergeTree"),
    ]
    config = _config(manage_table=True, on_schema_change="ignore")
    records = [{"id": 1, "ignored": object()}]
    options = SyncOptions()
    options._source_column_types = {"ignored": "string"}

    with patch.object(destination, "_connect", return_value=client):
        if dry_run:
            preparation = destination.prepare_table(records, config, options, dry_run=True)
            assert preparation.records == [{"id": 1}]
        else:
            result = destination.load(records, config, options)
            assert result.success == 1
            assert client.insert.call_args.args[1] == [[1]]

    client.command.assert_not_called()


def test_dry_run_ignore_does_not_reintroduce_an_earlier_ignored_column() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _result([(0,)])
    config = _config(manage_table=True, on_schema_change="ignore", upsert_key=None)
    options = SyncOptions()

    with patch.object(destination, "_connect", return_value=client):
        destination.prepare_table([{"id": 1}], config, options, dry_run=True)
        second = destination.prepare_table(
            [{"id": 2, "first_ignored": "x"}], config, options, dry_run=True
        )
        third = destination.prepare_table(
            [{"id": 3, "first_ignored": "y", "second_ignored": "z"}],
            config,
            options,
            dry_run=True,
        )

    assert second.records == [{"id": 2}]
    assert third.records == [{"id": 3}]


def test_existing_merge_tree_rejects_sparse_keyed_batches() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("note", "Nullable(String)", "", "", "", ""),
            ]
        ),
        _engine_result("MergeTree"),
    ]
    config = _config(manage_table=True)

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="engine MergeTree.*requires ReplacingMergeTree"):
            destination.load([{"id": 1}], config, SyncOptions())

    client.insert.assert_not_called()


@pytest.mark.parametrize(
    ("engine", "upsert_key", "records", "message"),
    [
        ("ReplacingMergeTree", ["id"], [{"id": 1, "note": "kept"}], None),
        (
            "ReplacingMergeTree",
            ["id"],
            [{"id": 1}],
            "ReplacingMergeTree.*sparse records.*note",
        ),
        (
            "ReplacingMergeTree",
            None,
            [{"id": 1, "note": "kept"}],
            "upsert_key is not configured",
        ),
        (
            "ReplacingMergeTree",
            None,
            [{"id": 1}],
            "upsert_key is not configured",
        ),
        ("MergeTree", ["id"], [{"id": 1, "note": "kept"}], "requires ReplacingMergeTree"),
        ("MergeTree", None, [{"id": 1, "note": "kept"}], None),
    ],
)
def test_existing_engine_is_checked_for_dense_keyless_and_sparse_batches(
    engine: str,
    upsert_key: list[str] | None,
    records: list[dict[str, Any]],
    message: str | None,
) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("note", "Nullable(String)", "", "", "", ""),
            ]
        ),
        _engine_result(engine),
    ]
    config = _config(manage_table=True, upsert_key=upsert_key)

    with patch.object(destination, "_connect", return_value=client):
        if message:
            with pytest.raises(ValueError, match=message):
                destination.prepare_table(records, config, SyncOptions(), dry_run=False)
        else:
            preparation = destination.prepare_table(records, config, SyncOptions(), dry_run=False)
            assert preparation.records == records

    assert client.query.call_count == 3


def test_appending_new_column_does_not_bypass_sparse_replacing_merge_guard() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Int64", "", "", "", ""), ("note", "Nullable(String)", "", "", "", "")]),
        _engine_result("ReplacingMergeTree"),
    ]
    config = _config(manage_table=True, on_schema_change="append_new_columns")

    with patch.object(destination, "_connect", return_value=client):
        destination.load([{"id": 1, "note": "kept"}], config, SyncOptions())
        with pytest.raises(ValueError, match="ReplacingMergeTree.*sparse records.*note"):
            destination.load([{"id": 2, "added": "new"}], config, SyncOptions())

    client.insert.assert_called_once()
    assert not any("ADD COLUMN" in call.args[0] for call in client.command.call_args_list)


def test_reset_write_state_starts_a_second_sync_clean_on_one_destination() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()

    def describe(sql: str, **_: Any) -> SimpleNamespace:
        if sql == "EXISTS TABLE `analytics`.`first_scores`":
            return _result([(1,)])
        if sql == "DESCRIBE TABLE `analytics`.`first_scores`":
            return _result([("id", "UInt8", "", "", "", "")])
        if sql.startswith("SELECT engine, engine_full FROM system.tables"):
            return _engine_result("ReplacingMergeTree")
        if sql == "EXISTS TABLE `analytics`.`second_scores`":
            return _result([(1,)])
        if sql == "DESCRIBE TABLE `analytics`.`second_scores`":
            return _result([("id", "String", "", "", "", "")])
        raise AssertionError(f"unexpected query: {sql}")

    client.query.side_effect = describe
    first_config = _config(
        table="analytics.first_scores",
        manage_table=True,
        on_schema_change="ignore",
        upsert_key=["id"],
    )
    second_config = _config(
        table="analytics.second_scores",
        manage_table=True,
        on_schema_change="ignore",
        upsert_key=["id"],
    )

    with patch.object(destination, "_connect", return_value=client):
        first = destination.load([{"id": 1}], first_config, SyncOptions(mode="mirror"))
        destination.reset_write_state(first_config, SyncOptions(mode="mirror"))
        second = destination.load([{"id": "second"}], second_config, SyncOptions(mode="mirror"))

    assert first.success == 1
    assert second.success == 1
    assert [call.args[1] for call in client.insert.call_args_list] == [[[1]], [["second"]]]
    assert destination._managed_table_checked is True
    assert destination._managed_known_columns == {"id": "id"}
    assert destination._managed_known_destination_types == {"id": "String"}
    assert destination._mirror_keys == [("second",)]
    assert destination._mirror_scopes is None


def test_managed_preparation_encodes_values_for_dry_run_and_plan_diffs() -> None:
    destination = ClickHouseDestination()
    prepare_client = MagicMock()
    prepare_client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("amount", "String", "", "", "", ""),
                ("payload", "String", "", "", "", ""),
            ]
        ),
        _engine_result("ReplacingMergeTree"),
    ]
    config = _config(manage_table=True)
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "amount": "numeric", "payload": "json"}

    with patch.object(destination, "_connect", return_value=prepare_client):
        preparation = destination.prepare_table(
            [{"id": 1, "amount": Decimal("1.20"), "payload": {"ok": True}}],
            config,
            options,
            dry_run=True,
        )

    expected = [{"id": 1, "amount": "1.20", "payload": '{"ok": true}'}]
    assert preparation.records == expected

    diff_client = MagicMock()
    diff_result = SimpleNamespace(
        column_names=("id", "amount", "payload"),
        result_rows=[(1, "1.20", '{"ok": true}')],
    )
    diff_client.query.return_value = diff_result
    with patch.object(ClickHouseDestination, "_connect", return_value=diff_client):
        diff = compute_diff(preparation.records, config, options)

    assert diff.added == []
    assert diff.updated == []


@pytest.mark.parametrize(
    "destination_type",
    ["Enum8('new' = 1)", "Array(String)", "Map(String, String)", "Tuple(String, UInt8)"],
)
def test_unsupported_destination_families_fail_closed_before_write(destination_type: str) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("value", destination_type, "", "", "", "")]),
        _engine_result("MergeTree"),
    ]
    options = SyncOptions()

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="incompatible.*value"):
            destination.prepare_table(
                [{"value": "scalar"}],
                _config(manage_table=True, upsert_key=None),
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
        _engine_result("ReplacingMergeTree"),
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

    assert preparation.records == [{"id": 1, "payload": '{"ok": true}'}]
    assert destination._managed_encode_json_columns(preparation.records) == [
        {"id": 1, "payload": '{"ok": true}'}
    ]


def test_existing_json_string_without_declaration_is_refused() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("payload", "Nullable(String)", "", "", "", "")]),
        _engine_result("MergeTree"),
    ]

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="without a declared JSON type"):
            destination.prepare_table(
                [{"payload": {"unsafe": True}}],
                _config(manage_table=True, upsert_key=None),
                SyncOptions(),
                dry_run=False,
            )


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (7, "7"),
        (1.25, "1.25"),
        (Decimal("1.20"), "1.20"),
        (True, "True"),
    ],
)
def test_existing_string_columns_encode_numeric_values_before_insert(
    value: Any, expected: str
) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("value", "String", "", "", "", ""),
            ]
        ),
        _engine_result("ReplacingMergeTree"),
    ]
    config = _config(manage_table=True)

    with patch.object(destination, "_connect", return_value=client):
        destination.load([{"id": 1, "value": value}], config, SyncOptions())

    assert client.insert.call_args.args[1] == [[1, expected]]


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


def test_empty_record_is_rejected_before_connect_or_create() -> None:
    destination = ClickHouseDestination()
    with patch.object(destination, "_connect") as connect:
        with pytest.raises(ValueError, match="no fields at all"):
            destination.load(
                [{}, {"value": 1}],
                _config(manage_table=True, upsert_key=None),
                SyncOptions(),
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
        _engine_result("ReplacingMergeTree"),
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
        _engine_result("ReplacingMergeTree"),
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


def test_engine_prepared_batch_is_not_prepared_again_before_load() -> None:
    """The engine's preparation may preserve empty rows for alignment."""
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Nullable(Int64)", "", "", "", "")]),
        _engine_result("MergeTree"),
    ]
    config = _config(manage_table=True, on_schema_change="ignore", upsert_key=None)
    options = SyncOptions()

    with patch.object(destination, "_connect", return_value=client):
        preparation = destination.prepare_table(
            [{"id": 1}, {"note": "ignored"}], config, options, dry_run=False
        )
        assert preparation.records == [{"id": 1}, {}]

        result = destination.load(preparation.records, config, options)

    assert (result.success, result.failed, result.skipped, result.total) == (1, 0, 1, 2)
    client.insert.assert_called_once()
    assert client.insert.call_args.args[1] == [[1]]
    assert len(client.query.call_args_list) == 3


def test_ignore_preserves_empty_record_positions_and_fails_an_all_new_later_batch() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Nullable(Int64)", "", "", "", "")]),
        _engine_result("MergeTree"),
    ]
    config = _config(manage_table=True, on_schema_change="ignore", upsert_key=None)
    options = SyncOptions()
    options._source_column_types = {"id": "integer"}

    def reject_empty_record(_table: str, rows: list[list[Any]], **_kwargs: Any) -> None:
        if not rows[0]:
            raise Exception("no columns to insert")

    client.insert.side_effect = reject_empty_record

    with patch.object(destination, "_connect", return_value=client):
        result = destination.load(
            [{"id": 1}, {"note": "ignored"}],
            config,
            options,
        )
        with pytest.raises(ValueError, match="no writable columns.*discard every source row"):
            destination.load([{"note": "ignored again"}], config, options)

    assert (result.success, result.failed, result.skipped) == (1, 0, 1)
    assert len(client.insert.call_args_list) == 1
    assert [call.args[1] for call in client.insert.call_args_list] == [[[1]]]
    assert client.insert.call_args_list[0].kwargs["column_names"] == ["id"]
    assert [call.args[0] for call in client.query.call_args_list] == [
        "EXISTS TABLE `analytics`.`scores`",
        "DESCRIBE TABLE `analytics`.`scores`",
        "SELECT engine, engine_full FROM system.tables WHERE database = {database_name:String} "
        "AND name = {table_name:String}",
    ]


def test_ignore_keeps_later_row_error_aligned_after_an_empty_filtered_row() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Nullable(Int64)", "", "", "", "")]),
        _engine_result("MergeTree"),
    ]
    config = _config(manage_table=True, on_schema_change="ignore", upsert_key=None)
    options = SyncOptions(on_error="skip")
    options._source_column_types = {"id": "integer", "ignored": "string"}

    def reject_bad_batch_or_row(_table: str, rows: list[list[Any]], **_kwargs: Any) -> None:
        if any(row[0] == 3 for row in rows):
            raise Exception("row rejected")

    client.insert.side_effect = reject_bad_batch_or_row

    with patch.object(destination, "_connect", return_value=client):
        result = destination.load(
            [{"id": 1}, {"ignored": "dropped"}, {"id": 3}],
            config,
            options,
        )

    assert (result.success, result.failed, result.skipped) == (1, 1, 1)
    assert [error.batch_index for error in result.row_errors] == [2]
    assert result.row_errors[0].record_preview == '{"id": 3}'


def test_ignore_fails_dry_run_when_existing_table_shares_no_source_columns() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Nullable(Int64)", "", "", "", "")]),
        _engine_result("MergeTree"),
    ]

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="no columns shared.*discard every source row"):
            destination.prepare_table(
                [{"note": "ignored"}],
                _config(manage_table=False, on_schema_change="ignore", upsert_key=None),
                SyncOptions(),
                dry_run=True,
            )

    assert [call.args[0] for call in client.query.call_args_list] == [
        "EXISTS TABLE `analytics`.`scores`",
        "DESCRIBE TABLE `analytics`.`scores`",
        "SELECT engine, engine_full FROM system.tables WHERE database = {database_name:String} "
        "AND name = {table_name:String}",
    ]
    client.command.assert_not_called()


def test_dry_run_ignore_preserves_empty_record_positions() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _result([(0,)])
    config = _config(manage_table=True, on_schema_change="ignore", upsert_key=None)
    options = SyncOptions()

    with patch.object(destination, "_connect", return_value=client):
        destination.prepare_table([{"id": 1}], config, options, dry_run=True)
        preparation = destination.prepare_table(
            [{"id": 2, "ignored": "x"}, {"ignored": "y"}],
            config,
            options,
            dry_run=True,
        )

    assert preparation.records == [{"id": 2}, {}]
    client.command.assert_not_called()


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


@pytest.mark.parametrize(
    ("value", "expected"),
    [(2**63, "UInt64"), (-(2**63) - 1, "Int128")],
)
def test_inferred_integer_widths_do_not_overflow_int64(value: int, expected: str) -> None:
    assert (
        ClickHouseDestination._managed_clickhouse_type("value", None, [{"value": value}])
        == expected
    )


def test_declared_uint64_preserves_width_and_checks_range() -> None:
    assert (
        ClickHouseDestination._managed_clickhouse_type("value", "UInt64", [{"value": 2**63}])
        == "UInt64"
    )
    with pytest.raises(ValueError, match="UInt64 range.*before CREATE"):
        ClickHouseDestination._managed_clickhouse_type("value", "UInt64", [{"value": -1}])


def test_unmappable_python_value_is_refused_clearly() -> None:
    with pytest.raises(ValueError, match="Cannot map Python value type"):
        ClickHouseDestination._managed_clickhouse_type("value", None, [{"value": object()}])


def test_swap_guard_quotes_embedded_backticks_in_key() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [_result([(2,)]), _result([(1,)])]
    config = _config(upsert_key=["back`tick"])
    options = SyncOptions(mode="replace", replace_strategy="swap")

    destination._judge_swap(
        client,
        config,
        options,
        "`scores`",
        "`scores__drt_swap`",
    )

    assert "isNull(`back``tick`)" in client.query.call_args_list[1].args[0]
    assert "ifNull(toString(`back``tick`), '')" in client.query.call_args_list[1].args[0]


@pytest.mark.parametrize(
    ("change", "expected_ddl", "expected_warning"),
    [
        ("fail", [], "new column"),
        ("ignore", [], "Ignoring"),
        (
            "append_new_columns",
            ["ALTER TABLE `analytics`.`scores` ADD COLUMN IF NOT EXISTS `note` Nullable(String)"],
            "",
        ),
    ],
)
def test_dry_run_missing_table_reconciles_later_columns(
    change: str, expected_ddl: list[str], expected_warning: str
) -> None:
    """A planned CREATE is virtual; a later batch still follows schema policy."""
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _result([(0,)])
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "note": "string"}
    config = _config(manage_table=True, on_schema_change=change)

    with patch.object(destination, "_connect", return_value=client):
        destination.prepare_table([{"id": 1}], config, options, dry_run=True)
        if change == "fail":
            with pytest.raises(ValueError, match=expected_warning):
                destination.prepare_table([{"id": 1, "note": "x"}], config, options, dry_run=True)
        else:
            preparation = destination.prepare_table(
                [{"id": 1, "note": "x"}], config, options, dry_run=True
            )
            if change == "ignore":
                later = destination.prepare_table(
                    [{"id": 1, "note": "x", "later": "y"}],
                    config,
                    options,
                    dry_run=True,
                )

    if change == "fail":
        assert options._managed_new_columns == {"note"}
    else:
        assert preparation.ddl == expected_ddl
        if expected_warning:
            assert expected_warning in preparation.warnings[0]
        else:
            assert preparation.warnings == []
        assert (
            preparation.records == [{"id": 1}] if change == "ignore" else [{"id": 1, "note": "x"}]
        )
        if change == "ignore":
            assert later.records == [{"id": 1}]


def test_managed_reconciliation_reuses_checked_schema_and_rejects_missing_key() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _result([(0,)])
    config = _config(manage_table=True)
    options = SyncOptions()
    options._source_column_types = {"id": "integer"}
    with patch.object(destination, "_connect", return_value=client):
        destination.prepare_table([{"id": 1}], config, options, dry_run=True)
        assert destination.prepare_table([{"id": 2}], config, options, dry_run=True).records == [
            {"id": 2}
        ]
        with pytest.raises(ValueError, match=r"upsert_key columns missing"):
            destination.prepare_table([{"value": "x"}], config, options, dry_run=True)


def test_managed_version_column_must_be_in_source_and_have_temporal_or_integer_type() -> None:
    with pytest.raises(ValueError, match="absent from the source batch"):
        ClickHouseDestination().prepare_table(
            [{"id": 1}],
            _config(manage_table=True, version_column="updated_at"),
            SyncOptions(),
            dry_run=True,
        )
    with pytest.raises(ValueError, match="must be a UInt/Int or DateTime"):
        ClickHouseDestination().prepare_table(
            [{"id": 1, "updated_at": "now"}],
            _config(manage_table=True, version_column="updated_at"),
            SyncOptions(),
            dry_run=True,
        )


@pytest.mark.parametrize("planning", [False, True])
def test_missing_unmanaged_table_is_planning_unavailable_or_runtime_error(planning: bool) -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.return_value = _result([(0,)])
    options = SyncOptions()
    options._planning = planning
    config = _config(manage_table=False)

    with patch.object(destination, "_connect", return_value=client):
        if planning:
            preparation = destination.prepare_table([{"id": 1}], config, options, dry_run=True)
            assert preparation.records == [{"id": 1}]
            assert "does not exist" in (options._managed_table_unavailable_reason or "")
        else:
            with pytest.raises(ValueError, match="does not exist.*manage_table"):
                destination.prepare_table([{"id": 1}], config, options, dry_run=False)


def test_create_then_describe_empty_is_a_hard_failure() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [_result([(0,)]), _result([])]
    options = SyncOptions()

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(RuntimeError, match="still unavailable after CREATE"):
            destination.prepare_table(
                [{"id": 1}], _config(manage_table=True), options, dry_run=False
            )

    assert client.command.call_args.args[0].startswith("CREATE TABLE IF NOT EXISTS")
    client.close.assert_called_once()


def test_existing_table_missing_key_or_version_is_refused() -> None:
    for overrides, rows, message in [
        ({}, [("value", "Nullable(String)", "", "", "", "")], "missing upsert_key"),
        (
            {"version_column": "updated_at"},
            [("id", "Nullable(Int64)", "", "", "", "")],
            "missing configured.*version_column",
        ),
    ]:
        destination = ClickHouseDestination()
        client = MagicMock()
        query_results = [_result([(1,)]), _result(rows)]
        if overrides:
            query_results.append(
                _engine_result("ReplacingMergeTree", "ReplacingMergeTree(updated_at)")
            )
        client.query.side_effect = query_results
        with patch.object(destination, "_connect", return_value=client):
            with pytest.raises(ValueError, match=message):
                destination.prepare_table(
                    [{"id": 1, "updated_at": 1}],
                    _config(manage_table=True, **overrides),
                    SyncOptions(),
                    dry_run=False,
                )
        client.command.assert_not_called()


def test_required_destination_column_is_checked_before_insert() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("required", "String", "", "", "", "")]),
        _engine_result("MergeTree"),
    ]
    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="required column.*required"):
            destination.prepare_table(
                [{"value": "x"}],
                _config(manage_table=True, upsert_key=None),
                SyncOptions(),
                dry_run=False,
            )


def test_low_cardinality_nullable_destination_column_is_not_required() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result(
            [
                ("id", "Int64", "", "", "", ""),
                ("note", "LowCardinality(Nullable(String))", "", "", "", ""),
            ]
        ),
        _engine_result("MergeTree"),
    ]

    with patch.object(destination, "_connect", return_value=client):
        preparation = destination.prepare_table(
            [{"id": 1}], _config(manage_table=True, upsert_key=None), SyncOptions(), dry_run=False
        )

    assert preparation.records == [{"id": 1}]


def test_ignore_rejects_missing_destination_mirror_scope_before_insert() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [
        _result([(1,)]),
        _result([("id", "Int64", "", "", "", "")]),
        _engine_result("ReplacingMergeTree"),
    ]
    options = SyncOptions(mode="mirror", mirror={"scope": ["tenant_id"]})

    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(ValueError, match="missing mirror.scope.*tenant_id"):
            destination.load(
                [{"id": 1, "tenant_id": 10}],
                _config(manage_table=True, on_schema_change="ignore"),
                options,
            )

    client.insert.assert_not_called()


@pytest.mark.parametrize(
    ("source_type", "records", "expected"),
    [
        ("Nullable(Boolean)", [{"value": True}], "Bool"),
        ("timestamp", [{"value": "2026-01-01"}], "DateTime64(6)"),
        ("date32", [{"value": "2026-01-01"}], "Date"),
        ("numeric", [{"value": Decimal("1.20")}], "Decimal(3,2)"),
        ("numeric", [{"value": 1}], "Decimal(38,9)"),
        ("double", [{"value": 1}], "Float64"),
        ("json", [{"value": {"ok": True}}], "String"),
        ("uuid", [{"value": "abc"}], "String"),
    ],
)
def test_declared_source_types_map_to_conservative_clickhouse_types(
    source_type: str, records: list[dict[str, Any]], expected: str
) -> None:
    assert ClickHouseDestination._managed_clickhouse_type("value", source_type, records) == expected


def test_type_inference_covers_temporal_json_null_and_integer_overflow() -> None:
    assert (
        ClickHouseDestination._managed_clickhouse_type("v", None, [{"v": datetime.now()}])
        == "DateTime64(6)"
    )
    assert (
        ClickHouseDestination._managed_clickhouse_type("v", None, [{"v": date.today()}]) == "Date"
    )
    assert ClickHouseDestination._managed_clickhouse_type("v", None, [{"v": [1, 2]}]) == "String"
    with pytest.raises(ValueError, match="all values are null"):
        ClickHouseDestination._managed_clickhouse_type("v", None, [{"v": None}])
    with pytest.raises(ValueError, match="exceed.*Int128"):
        ClickHouseDestination._managed_clickhouse_type("v", None, [{"v": 2**127}])
    with pytest.raises(ValueError, match="Cannot map source type"):
        ClickHouseDestination._managed_clickhouse_type("v", "geography", [{"v": "x"}])
    assert ClickHouseDestination._managed_decimal_type([Decimal("NaN")]) == "String"
    assert ClickHouseDestination._managed_decimal_type([Decimal("sNaN")]) == "String"


@pytest.mark.parametrize(
    ("declared", "message"),
    [("UInt7", "Unsupported UInt width"), ("Int7", "Unsupported Int width")],
)
def test_declared_integer_widths_fail_closed(declared: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        ClickHouseDestination._managed_clickhouse_type("v", declared, [{"v": 1}])
    assert (
        ClickHouseDestination._managed_declared_integer_type("nullable(lowcardinality(uint32))")
        == "UInt32"
    )
    assert ClickHouseDestination._managed_declared_integer_type("int32") == "Int32"
    ClickHouseDestination._managed_validate_integer_values("v", "String", [1])
    assert ClickHouseDestination._managed_integer_bounds("String") is None


@pytest.mark.parametrize(
    ("type_name", "family"),
    [
        ("Nullable(Decimal(10,2))", "decimal"),
        ("DateTime64(6)", "datetime"),
        ("Date", "date"),
        ("Bool", "bool"),
        ("Float32", "float"),
        ("UInt64", "integer"),
        ("FixedString(8)", "string"),
        ("Enum8('a'=1)", "enum"),
        ("Array(String)", "array"),
        ("Map(String, String)", "map"),
        ("Tuple(String, UInt8)", "tuple"),
        ("Nothing", "unsupported"),
    ],
)
def test_clickhouse_type_families_are_explicit(type_name: str, family: str) -> None:
    assert ClickHouseDestination._managed_type_family(type_name) == family


def test_incompatible_columns_report_unknown_and_unsupported_families() -> None:
    destination = ClickHouseDestination()
    columns = {
        "unknown": SimpleNamespace(data_type="String", nullable=False, has_default=False),
        "unsupported": SimpleNamespace(data_type="Nothing", nullable=False, has_default=False),
    }
    incompatible = destination._managed_incompatible_columns(
        ["unknown", "unsupported"], columns, {}, [{"unknown": None, "unsupported": "x"}]
    )
    assert incompatible == [
        "unknown (unknown source -> String)",
        "unsupported (string; unsupported destination type family -> Nothing)",
    ]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (True, "bool"),
        (Decimal("1.2"), "decimal"),
        (1.2, "float"),
        (datetime.now(), "datetime"),
        (date.today(), "date"),
        (["json"], "json"),
        (object(), ""),
    ],
)
def test_source_type_families_follow_observed_values(value: Any, expected: str) -> None:
    assert (
        ClickHouseDestination._managed_source_family("value", None, [{"value": value}]) == expected
    )


def test_declared_json_string_rejects_structured_values_without_json_declaration() -> None:
    with pytest.raises(ValueError, match="declared as 'string'.*dict/list"):
        ClickHouseDestination()._managed_reconstruct_encoded_columns(
            [{"payload": {"unsafe": True}}],
            {"payload": SimpleNamespace(data_type="String")},
            {"payload": "string"},
            "scores",
        )


def test_existing_string_decimal_is_encoded_and_ddl_marks_special_columns() -> None:
    destination = ClickHouseDestination()
    destination._managed_reconstruct_encoded_columns(
        [{"payload": {"ok": True}, "amount": Decimal("1.20")}],
        {
            "payload": SimpleNamespace(data_type="String"),
            "amount": SimpleNamespace(data_type="String"),
        },
        {"payload": "json", "amount": "numeric"},
        "scores",
    )
    assert destination._managed_json_columns == {"payload"}
    assert destination._managed_decimal_string_columns == {"amount"}
    assert destination._managed_encode_json_columns(
        [{"payload": {"ok": True}, "amount": Decimal("1.20")}]
    ) == [{"payload": '{"ok": true}', "amount": "1.20"}]

    statement = destination._managed_build_create_table(
        _config(manage_table=True, upsert_key=None),
        ["payload", "amount"],
        {},
        [{"payload": {"ok": True}, "amount": Decimal("1E+40")}],
    )
    assert "`payload` Nullable(String)" in statement
    assert "`amount` Nullable(String)" in statement
    assert destination._managed_json_columns == {"payload"}
    assert destination._managed_decimal_string_columns == {"amount"}


def test_add_column_marks_json_and_decimal_string_encodings() -> None:
    destination = ClickHouseDestination()
    config = _config(manage_table=True, upsert_key=None)
    assert "Nullable(String)" in destination._managed_build_add_column(
        config, "payload", "json", [{"payload": {"ok": True}}]
    )
    assert "Nullable(String)" in destination._managed_build_add_column(
        config, "amount", None, [{"amount": Decimal("1E+40")}]
    )
    assert destination._managed_json_columns == {"payload"}
    assert destination._managed_decimal_string_columns == {"amount"}

    assert "Nullable(String)" in destination._managed_build_add_column(
        config, "metadata", None, [{"metadata": {"nested": True}}]
    )


def test_managed_ddl_errors_are_wrapped_at_the_privilege_boundary() -> None:
    client = MagicMock()
    client.command.side_effect = PermissionError("not enough privileges")
    with pytest.raises(
        RuntimeError, match="Could not ALTER destination table 'scores'.*PermissionError"
    ):
        ClickHouseDestination._execute_managed_ddl(
            client, "ALTER TABLE `scores` ADD COLUMN x String", "ALTER", "scores"
        )


def test_reset_write_state_clears_all_managed_metadata() -> None:
    destination = ClickHouseDestination()
    destination._managed_table_checked = True
    destination._managed_known_columns = {"id": "id"}
    destination._managed_required_columns = {"id"}
    destination._managed_allowed_columns = {"id"}
    destination._managed_dry_run_created = True
    destination._managed_json_columns = {"payload"}
    destination._managed_decimal_string_columns = {"amount"}
    destination.reset_write_state(_config(), SyncOptions())
    assert not destination._managed_table_checked
    assert destination._managed_known_columns == {}
    assert destination._managed_required_columns == set()
    assert destination._managed_allowed_columns is None
    assert not destination._managed_dry_run_created
    assert destination._managed_json_columns == set()
    assert destination._managed_decimal_string_columns == set()


def test_signature_partition_and_empty_managed_load_are_safe() -> None:
    destination = ClickHouseDestination()
    assert destination._contiguous_signature_runs([]) == []
    assert destination._contiguous_signature_runs(
        [{"id": 1, "a": "x"}, {"id": 2}, {"id": 3, "a": "y"}]
    ) == [
        (["id", "a"], [{"id": 1, "a": "x"}]),
        (["id"], [{"id": 2}]),
        (["id", "a"], [{"id": 3, "a": "y"}]),
    ]
    with patch.object(destination, "_connect") as connect:
        assert destination.load([], _config(manage_table=True), SyncOptions()).success == 0
    connect.assert_not_called()


def test_managed_load_rejects_an_empty_prepared_batch() -> None:
    destination = ClickHouseDestination()
    preparation = TablePreparation([], ddl=["ALTER TABLE `scores` ADD COLUMN x String"])
    with patch.object(destination, "prepare_table", return_value=preparation):
        with pytest.raises(ValueError, match="no columns shared.*discard every source row"):
            destination.load(
                [{"note": "ignored"}],
                _config(manage_table=False, on_schema_change="ignore", upsert_key=None),
                SyncOptions(),
            )


def test_query_helpers_close_clients_and_return_empty_count_as_zero() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [_result([]), _result([("7",)]), _result([("8",)])]
    with patch.object(destination, "_connect", return_value=client):
        assert destination.get_row_count(_config()) == 0
        assert destination.execute_test_query(_config(), "SELECT 7") == 7
        assert destination.get_row_count(_config()) == 8
    assert client.close.call_count == 3
    assert destination.get_table_name(_config(table="db.scores")) == "db.scores"


def test_mirror_guard_count_sql_and_percentage_denominator_are_fail_closed() -> None:
    destination = ClickHouseDestination()
    client = MagicMock()
    client.query.side_effect = [_result([(2,)]), _result([(10,)])]
    options = SyncOptions(mode="mirror", guards={"max_delete_pct": 10})
    with pytest.raises(Exception, match="max_delete_pct"):
        destination._guard_mirror_delete(
            client,
            options,
            "`scores`",
            ["id"],
            [(1,)],
            ["parent_id"],
            [(10,)],
            True,
            "table",
        )
    count_sql = client.query.call_args_list[0].args[0]
    assert count_sql.startswith("SELECT count() FROM `scores`")
    assert "NOT IN" in count_sql
    assert client.query.call_args_list[1].kwargs["parameters"] == {"scope_keys": ["10"]}


def test_swap_guard_drops_shadow_and_preserves_guard_error() -> None:
    destination = ClickHouseDestination()
    destination._swap_shadow_created = True
    destination._swap_table = "scores"
    client = MagicMock()
    client.query.side_effect = [_result([(10,)]), _result([(2,)])]
    options = SyncOptions(mode="replace", replace_strategy="swap", guards={"max_deletes": 0})
    with patch.object(destination, "_connect", return_value=client):
        with pytest.raises(Exception, match="max_deletes"):
            destination.finalize_sync(_config(table="scores"), options)
    assert any("DROP TABLE IF EXISTS" in call.args[0] for call in client.command.call_args_list)
    assert destination._swap_shadow_created is False


def test_destination_connect_uses_dsn_or_resolved_parameters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = MagicMock()
    module.get_client.return_value = "client"
    monkeypatch.setitem(sys.modules, "clickhouse_connect", module)
    monkeypatch.setenv("CH_DSN", "clickhouse://example")
    assert (
        ClickHouseDestination._connect(
            _config(
                host=None,
                database=None,
                connection_string_env="CH_DSN",
            )
        )
        == "client"
    )
    module.get_client.assert_called_with(dsn="clickhouse://example")

    module.get_client.reset_mock()
    assert ClickHouseDestination._connect(_config(port=9000, secure=True)) == "client"
    module.get_client.assert_called_with(
        host="localhost",
        port=9000,
        database="analytics",
        username="default",
        password="",
        secure=True,
    )


def test_destination_connect_reports_missing_optional_dependency() -> None:
    with patch.dict(sys.modules, {"clickhouse_connect": None}):
        with pytest.raises(ImportError, match=r"drt-core\[clickhouse\]"):
            ClickHouseDestination._connect(_config())


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"host": None}, "host could not be resolved"),
        ({"database": None}, "database could not be resolved"),
    ],
)
def test_destination_connect_requires_resolved_host_and_database(
    overrides: dict[str, Any], message: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    env_key = "MISSING_CLICKHOUSE_VALUE"
    monkeypatch.delenv(env_key, raising=False)
    overrides = {**overrides, "host_env" if "host" in overrides else "database_env": env_key}
    with patch.dict(sys.modules, {"clickhouse_connect": MagicMock()}):
        with pytest.raises(ValueError, match=message):
            ClickHouseDestination._connect(_config(**overrides))


def test_sync_option_validation_guards_relevant_fail_closed_paths() -> None:
    assert _find_backfill_like_unknown_key(None, set()) is None
    assert BackfillConfig._reject_non_integral_scalars("not a mapping") == "not a mapping"
    with pytest.raises(ValueError, match="not be a boolean"):
        BackfillConfig(window=True, start=1)
    with pytest.raises(ValueError, match="positive integer"):
        BackfillConfig(window=0, start=1)
    with pytest.raises(ValueError, match="not bool"):
        BackfillConfig._check_range_types_and_values(
            BackfillConfig.model_construct(window=True, start=1)
        )
    with pytest.raises(ValueError, match="positive integer"):
        BackfillConfig._check_range_types_and_values(
            BackfillConfig.model_construct(window=0, start=1)
        )
    with pytest.raises(ValueError, match="watermark.lag"):
        WatermarkConfig._check_lag(WatermarkConfig.model_construct(lag=True))
    with pytest.raises(ValueError, match="watermark.bucket"):
        WatermarkConfig(storage="gcs", key="k")
    with pytest.raises(ValueError, match="watermark.dataset"):
        WatermarkConfig(storage="bigquery", project="p")
    with pytest.raises(ValueError, match="watermark.key"):
        WatermarkConfig._check_backend_fields(
            WatermarkConfig.model_construct(storage="gcs", bucket="b", key=None)
        )
    with pytest.raises(ValueError, match="watermark.project"):
        WatermarkConfig._check_backend_fields(
            WatermarkConfig.model_construct(storage="bigquery", project=None, dataset="d")
        )
    with pytest.raises(AssertionError, match="unreachable"):
        ConditionThreshold.model_construct().operator


def test_sync_config_reserves_clickhouse_version_column_and_accepts_non_sql_policy() -> None:
    with pytest.raises(ValueError, match="version_column.*only for clickhouse"):
        SyncConfig(
            name="scores",
            model="scores",
            destination={
                "type": "postgres",
                "host": "localhost",
                "database": "db",
                "table": "scores",
                "version_column": "updated_at",
            },
        )
    config = SyncConfig(
        name="file_sync",
        model="scores",
        destination={"type": "file", "path": "/tmp/scores.jsonl"},
        sync={"write_policy": "fill_empty"},
    )
    assert config.sync.write_policy == "fill_empty"


@pytest.mark.parametrize(
    ("mode", "managed_field"),
    [
        ("mirror", "manage_table"),
        ("replace", "manage_table"),
        ("mirror", "on_schema_change"),
        ("replace", "on_schema_change"),
    ],
)
def test_clickhouse_managed_tables_reject_destructive_sync_modes(
    mode: str, managed_field: str
) -> None:
    with pytest.raises(ValueError, match=f"not supported with sync.mode: {mode}"):
        destination = {
            "type": "clickhouse",
            "host": "localhost",
            "database": "analytics",
            "table": "scores",
            "upsert_key": ["id"],
            managed_field: True if managed_field == "manage_table" else "fail",
        }
        SyncConfig(
            name="scores",
            model="scores",
            destination=destination,
            sync={"mode": mode},
        )
