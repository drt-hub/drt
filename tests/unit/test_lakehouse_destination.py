"""PR 1 contract tests for the Delta/Iceberg destination seam."""

from __future__ import annotations

import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from types import ModuleType
from typing import Any

import pytest

from drt.config.models import (
    DeltaLakeDestinationConfig,
    IcebergDestinationConfig,
    SyncConfig,
)
from drt.connectors import registry
from drt.destinations._lakehouse import (
    build_batch_marker,
    build_batch_metadata,
    records_to_arrow_table,
)
from drt.destinations.deltalake import DeltaLakeDestination, require_deltalake
from drt.destinations.iceberg import IcebergDestination, require_pyiceberg


def _sync(destination: dict[str, Any], **sync: Any) -> dict[str, Any]:
    return {
        "name": "lakehouse_sync",
        "model": "SELECT 1",
        "destination": destination,
        "sync": {"mode": "full", **sync},
    }


def test_config_requires_explicit_mode_and_merge_key() -> None:
    with pytest.raises(ValueError, match="mode"):
        DeltaLakeDestinationConfig(type="deltalake", location="/tmp/t")
    with pytest.raises(ValueError, match="requires.*upsert_key"):
        DeltaLakeDestinationConfig(type="deltalake", location="/tmp/t", mode="merge")


def test_config_accepts_only_insert_or_merge() -> None:
    config = DeltaLakeDestinationConfig(
        type="deltalake", location="/tmp/t", mode="merge", upsert_key=["id"]
    )
    assert config.mode == "merge"
    with pytest.raises(ValueError, match="not supported yet"):
        DeltaLakeDestinationConfig(type="deltalake", location="/tmp/t", mode="replace")


@pytest.mark.parametrize(
    "key",
    ["manage_table", "match_policy", "fill_empty", "hooks", "athena"],
)
def test_destination_model_rejects_unimplemented_fields(key: str) -> None:
    with pytest.raises(ValueError, match="not supported yet"):
        DeltaLakeDestinationConfig(
            type="deltalake", location="/tmp/t", mode="insert", **{key: True}
        )
    with pytest.raises(ValueError, match="Athena.*not supported yet"):
        DeltaLakeDestinationConfig(
            type="deltalake", location="/tmp/t", mode="insert", engine="athena"
        )


def test_config_rejects_bad_keys_and_describes_delta_table() -> None:
    with pytest.raises(ValueError, match="non-empty columns"):
        DeltaLakeDestinationConfig(
            type="deltalake", location="/tmp/t", mode="merge", upsert_key=[""]
        )
    with pytest.raises(ValueError, match="duplicates"):
        DeltaLakeDestinationConfig(
            type="deltalake", location="/tmp/t", mode="merge", upsert_key=["id", "id"]
        )
    assert (
        DeltaLakeDestinationConfig(
            type="deltalake", location="/tmp/t", table="users", mode="insert"
        ).describe()
        == "deltalake (users)"
    )


@pytest.mark.parametrize(
    ("destination", "sync", "message"),
    [
        ({"manage_table": True}, {}, "manage_table.*not supported yet"),
        ({"engine": "athena"}, {}, "Athena.*not supported yet"),
        ({}, {"mode": "replace"}, "sync.mode: replace.*not supported yet"),
        ({}, {"match_policy": "update_only"}, "match_policy.*not supported yet"),
        ({}, {"write_policy": "fill_empty"}, "fill_empty.*not supported yet"),
        ({}, {"hooks": {"on_start": []}}, "hooks.*not supported yet"),
    ],
)
def test_unimplemented_lakehouse_options_fail_at_config_time(
    destination: dict[str, Any], sync: dict[str, Any], message: str
) -> None:
    payload = {
        "type": "deltalake",
        "location": "/tmp/t",
        "mode": "insert",
        **destination,
    }
    with pytest.raises(ValueError, match=message):
        SyncConfig.model_validate(_sync(payload, **sync))


def test_iceberg_config_shape() -> None:
    config = IcebergDestinationConfig(
        type="iceberg",
        table="activation.users",
        mode="insert",
        catalog_uri="sqlite:////tmp/catalog.db",
        warehouse="file:///tmp/warehouse",
    )
    assert config.describe() == "iceberg (activation.users)"


def test_arrow_column_union_and_sparse_rows() -> None:
    table = records_to_arrow_table(
        [{"id": 1, "first": "a"}, {"id": 2, "later": "b"}], extra="iceberg"
    )
    assert table.column_names == ["id", "first", "later"]
    assert table.to_pylist() == [
        {"id": 1, "first": "a", "later": None},
        {"id": 2, "first": None, "later": "b"},
    ]


def test_arrow_supports_exact_scalar_and_nested_families() -> None:
    table = records_to_arrow_table(
        [
            {
                "date": date(2026, 1, 1),
                "binary": b"x",
                "items": [1, 2],
                "struct": {"a": 1},
            }
        ]
    )
    assert table.column_names == ["date", "binary", "items", "struct"]
    with pytest.raises(TypeError, match="cannot be represented exactly"):
        records_to_arrow_table([{"value": object()}])
    assert str(records_to_arrow_table([{"all_null": None}]).schema.field("all_null").type) == "null"


def test_arrow_rejects_non_finite_and_overwide_decimals() -> None:
    with pytest.raises(ValueError, match="must be finite"):
        records_to_arrow_table([{"amount": Decimal("NaN")}])
    with pytest.raises(ValueError, match="decimal256 precision"):
        records_to_arrow_table([{"amount": Decimal("1" * 77)}])


def test_arrow_decimal_conversion_preserves_exact_values() -> None:
    table = records_to_arrow_table([{"amount": Decimal("1.23")}, {"amount": Decimal("4.567")}])
    assert str(table.schema.field("amount").type) == "decimal128(4, 3)"
    assert table.column("amount").to_pylist() == [Decimal("1.230"), Decimal("4.567")]
    with pytest.raises(TypeError, match="incompatible value types"):
        records_to_arrow_table([{"amount": Decimal("1.23")}, {"amount": 1.2}])


def test_arrow_rejects_aware_and_naive_timestamp_mismatch() -> None:
    with pytest.raises(TypeError, match="aware and naive"):
        records_to_arrow_table(
            [
                {"seen_at": datetime(2026, 1, 1)},
                {"seen_at": datetime(2026, 1, 1, tzinfo=timezone.utc)},
            ]
        )


def test_batch_metadata_is_deterministic_and_has_both_marker_shapes() -> None:
    kwargs = {
        "project": "demo",
        "sync_name": "users",
        "destination": "activation.users",
        "run_id": "run-1",
        "batch_number": 3,
        "records": [{"id": 2, "name": "B"}, {"id": 1, "name": "A"}],
    }
    first = build_batch_metadata(**kwargs)
    second = build_batch_metadata(**kwargs)
    assert first == second
    assert first.app_id == "drt/demo/users/activation.users"
    assert first.delta_transaction == {"app_id": first.app_id, "version": 3}
    assert first.commit_properties == first.iceberg_snapshot_properties
    assert first.content_hash
    assert build_batch_marker(**kwargs) == first
    with pytest.raises(ValueError, match="positive"):
        build_batch_metadata(**{**kwargs, "batch_number": 0})


def test_optional_imports_are_lazy_and_actionable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "deltalake", None)
    with pytest.raises(
        ImportError, match=r"Delta Lake destination requires: pip install drt-core\[deltalake\]"
    ):
        require_deltalake()
    monkeypatch.setitem(sys.modules, "pyiceberg", None)
    with pytest.raises(
        ImportError, match=r"Iceberg destination requires: pip install drt-core\[iceberg\]"
    ):
        require_pyiceberg()
    monkeypatch.setitem(sys.modules, "deltalake", ModuleType("deltalake"))
    monkeypatch.setitem(sys.modules, "pyiceberg", ModuleType("pyiceberg"))
    assert require_deltalake().__name__ == "deltalake"
    assert require_pyiceberg().__name__ == "pyiceberg"


def test_missing_pyarrow_has_install_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    with pytest.raises(ImportError, match=r"drt-core\[iceberg\]"):
        records_to_arrow_table([{"id": 1}], extra="iceberg")


@pytest.mark.parametrize(
    ("config", "destination", "extra"),
    [
        (
            DeltaLakeDestinationConfig(
                type="deltalake", location="/tmp/never-touched", mode="insert"
            ),
            DeltaLakeDestination(),
            "Delta Lake",
        ),
        (
            IcebergDestinationConfig(type="iceberg", table="never.touched", mode="insert"),
            IcebergDestination(),
            "Iceberg",
        ),
    ],
)
def test_writer_fails_closed_before_any_table_access(
    config: Any, destination: Any, extra: str
) -> None:
    with pytest.raises(
        NotImplementedError, match=rf"{extra} destination writer not implemented yet"
    ):
        destination.load([{"id": 1}], config, type("Options", (), {})())


def test_registry_contains_lazy_lakehouse_entries() -> None:
    assert {"deltalake", "iceberg"}.issubset(registry.registered_destination_types())
    assert registry._destination_registry["deltalake"][1].__class__.__name__ == "_LazyConnector"
    assert registry._destination_registry["iceberg"][1].__class__.__name__ == "_LazyConnector"
