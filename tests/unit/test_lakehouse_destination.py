"""Unit-level contract tests for the Delta Lake destination seam."""

from __future__ import annotations

import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from types import ModuleType
from typing import Any

import pytest

from drt.config.destinations_lakehouse import delta_location_label
from drt.config.models import DeltaLakeDestinationConfig, SyncConfig
from drt.connectors import registry
from drt.destinations._lakehouse import (
    build_batch_marker,
    build_batch_metadata,
    records_to_arrow_table,
)
from drt.destinations.deltalake import require_deltalake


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


def test_config_validation_does_not_echo_storage_options_literals() -> None:
    secret = "delta-canary-secret-6f4c2e"
    with pytest.raises(ValueError) as error:
        DeltaLakeDestinationConfig(
            type="deltalake",
            location="/tmp/t",
            mode="merge",
            storage_options={"AWS_SECRET_ACCESS_KEY": secret},
        )

    assert secret not in str(error.value)
    assert "input_value" not in str(error.value)


def test_config_accepts_only_insert_or_merge() -> None:
    config = DeltaLakeDestinationConfig(
        type="deltalake", location="/tmp/t", mode="merge", upsert_key=["id"]
    )
    assert config.mode == "merge"
    with pytest.raises(ValueError, match="not supported yet"):
        DeltaLakeDestinationConfig(type="deltalake", location="/tmp/t", mode="replace")


@pytest.mark.parametrize("key", ["manage_table", "match_policy", "fill_empty", "hooks", "athena"])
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
    location = "/data/private-table"
    assert DeltaLakeDestinationConfig(
        type="deltalake", location=location, mode="insert"
    ).describe() == (f"deltalake ({delta_location_label(location)})")


@pytest.mark.parametrize(
    "location",
    [
        "s3://user:password@bucket/table",
        "s3://bucket/table?AWS_SECRET_ACCESS_KEY=not-for-output",
        "s3://bucket/table?X-Amz-Signature=not-for-output",
    ],
)
def test_config_rejects_credential_bearing_locations_without_echoing_them(location: str) -> None:
    with pytest.raises(ValueError) as error:
        DeltaLakeDestinationConfig(type="deltalake", location=location, mode="insert")
    assert "Delta Lake location must not contain userinfo" in str(error.value)
    assert location not in str(error.value)

    with pytest.raises(ValueError) as nested_error:
        SyncConfig.model_validate(
            _sync({"type": "deltalake", "location": location, "mode": "insert"})
        )
    assert location not in str(nested_error.value)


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


def test_arrow_column_union_and_sparse_rows() -> None:
    table = records_to_arrow_table([{"id": 1, "first": "a"}, {"id": 2, "later": "b"}])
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
    with pytest.raises(
        TypeError, match=r"conversion failed: ArrowInvalid|conversion failed: ArrowTypeError"
    ):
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


@pytest.mark.parametrize(
    "records",
    [
        [
            {"payload": [{"seen_at": datetime(2026, 1, 1)}]},
            {"payload": [{"seen_at": datetime(2026, 1, 1, tzinfo=timezone.utc)}]},
        ],
        [
            {"payload": {"seen_at": datetime(2026, 1, 1, tzinfo=timezone.utc)}},
            {"payload": {"seen_at": datetime(2026, 1, 1, tzinfo=timezone(timedelta(hours=1)))}},
        ],
        [
            {"payload": {datetime(2026, 1, 1): "naive key"}},
            {"payload": {datetime(2026, 1, 1, tzinfo=timezone.utc): "aware key"}},
        ],
    ],
)
def test_arrow_rejects_nested_timestamp_timezone_mismatch(records: list[dict[str, Any]]) -> None:
    with pytest.raises(TypeError, match="inconsistent timestamp timezone information"):
        records_to_arrow_table(records)


def test_arrow_conversion_error_is_content_free_and_not_chained() -> None:
    with pytest.raises(TypeError, match=r"Arrow column 'value' conversion failed: \w+") as error:
        records_to_arrow_table([{"value": object()}])
    assert "object at" not in str(error.value)
    assert error.value.__cause__ is None


def test_batch_metadata_is_deterministic() -> None:
    kwargs = {
        "project": "demo",
        "sync_name": "users",
        "destination": "activation.users",
        "run_id": "run-1",
        "batch_number": 3,
        "records": [{"id": 2, "name": "B"}, {"id": 1, "name": "A"}],
    }
    first = build_batch_metadata(**kwargs)
    assert build_batch_metadata(**kwargs) == first
    assert first.app_id == "drt/demo/users/activation.users"
    assert first.delta_transaction == {"app_id": first.app_id, "version": 3}
    assert first.commit_properties["drt.content_hash"] == first.content_hash
    assert build_batch_marker(**kwargs) == first
    with pytest.raises(ValueError, match="positive"):
        build_batch_metadata(**{**kwargs, "batch_number": 0})


def test_optional_import_is_lazy_and_actionable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "deltalake", None)
    with pytest.raises(
        ImportError, match=r"Delta Lake destination requires: pip install drt-core\[deltalake\]"
    ):
        require_deltalake()
    monkeypatch.setitem(sys.modules, "deltalake", ModuleType("deltalake"))
    assert require_deltalake().__name__ == "deltalake"


def test_registry_contains_only_the_working_delta_destination_entry() -> None:
    assert "deltalake" in registry.registered_destination_types()
    assert "iceberg" not in registry.registered_destination_types()
    assert registry._destination_registry["deltalake"][1].__class__.__name__ == "_LazyConnector"


@pytest.mark.parametrize(
    "values",
    [
        [[2**53 + 1, 0.5]],
        [{"n": 2**53 + 1}, {"n": 0.5}],
        [{"a": [1]}, {"a": [1.5]}],
    ],
)
def test_nested_values_arrow_would_change_are_rejected(values: list[object]) -> None:
    pytest.importorskip("pyarrow")
    with pytest.raises(TypeError, match="'payload'") as error:
        records_to_arrow_table([{"payload": value} for value in values])
    assert str(2**53 + 1) not in str(error.value)


def test_exact_nested_values_are_kept() -> None:
    pytest.importorskip("pyarrow")
    values = [
        {"id": 2**53 + 1, "tags": ["a", None], "score": 0.5},
        {"id": 1, "extra": {"ok": True}},
    ]
    table = records_to_arrow_table([{"payload": value} for value in values])
    restored = table["payload"].to_pylist()
    assert restored[0]["id"] == 2**53 + 1
    assert restored[0]["tags"] == ["a", None]
    assert restored[1]["extra"] == {"ok": True}


def test_unset_credential_variable_stops_the_write(monkeypatch: pytest.MonkeyPatch) -> None:
    from drt.destinations._lakehouse import resolve_write_options

    options = {"AWS_REGION": "eu-west-1", "AWS_ACCESS_KEY_ID_ENV": "DRT_TEST_KEY"}
    for value in (None, ""):
        if value is None:
            monkeypatch.delenv("DRT_TEST_KEY", raising=False)
        else:
            monkeypatch.setenv("DRT_TEST_KEY", value)
        with pytest.raises(ValueError, match="DRT_TEST_KEY"):
            resolve_write_options(options)
    monkeypatch.setenv("DRT_TEST_KEY", "abc")
    assert resolve_write_options(options) == {"AWS_REGION": "eu-west-1", "AWS_ACCESS_KEY_ID": "abc"}


@pytest.mark.parametrize(
    "location",
    ["s3://bucket/table", "S3A://bucket/table", "gs://bucket/table", "abfs://container/table"],
)
def test_writer_rejects_object_store_locations_without_echoing_them(location: str) -> None:
    with pytest.raises(ValueError, match="local tables only") as caught:
        DeltaLakeDestinationConfig(type="deltalake", location=location, mode="insert")
    assert location not in str(caught.value)


@pytest.mark.parametrize("location", ["./data/users", "/data/users", "file:///data/users"])
def test_writer_accepts_local_locations(location: str) -> None:
    config = DeltaLakeDestinationConfig(type="deltalake", location=location, mode="insert")
    assert config.location == location

