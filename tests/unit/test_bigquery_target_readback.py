"""Offline tests for BigQuery merge-plan target read-back."""

from __future__ import annotations

import datetime as dt
import sys
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from drt.config.models import BigQueryDestinationConfig, SyncOptions
from drt.destinations.base import QueryableDestination
from drt.destinations.bigquery import BigQueryDestination
from drt.destinations.query import _chunks, fetch_rows_by_keys, is_queryable
from drt.engine.diff import compute_diff


class _Field:
    def __init__(
        self,
        name: str,
        field_type: str,
        mode: str = "REQUIRED",
        collation: str | None = None,
    ) -> None:
        self.name = name
        self.field_type = field_type
        self.mode = mode
        self.collation = collation


class _ScalarQueryParameter:
    def __init__(self, name: str, type_: str, value: Any) -> None:
        self.name = name
        self.type_ = type_
        self.value = value


class _QueryJobConfig:
    def __init__(self, **kwargs: Any) -> None:
        self.__dict__.update(kwargs)


class _ItemsRow:
    def __init__(self, values: dict[str, Any]) -> None:
        self._values = values

    def items(self) -> Any:
        return self._values.items()


def _config(**overrides: Any) -> BigQueryDestinationConfig:
    values: dict[str, Any] = {
        "type": "bigquery",
        "project": "project",
        "dataset": "dataset",
        "table": "users",
        "mode": "merge",
        "upsert_key": ["id"],
    }
    values.update(overrides)
    return BigQueryDestinationConfig.model_validate(values)


def _bigquery_modules(client: MagicMock) -> dict[str, ModuleType]:
    bigquery = ModuleType("google.cloud.bigquery")
    setattr(bigquery, "Client", lambda **_: client)
    setattr(bigquery, "ScalarQueryParameter", _ScalarQueryParameter)
    setattr(bigquery, "QueryJobConfig", _QueryJobConfig)
    cloud = ModuleType("google.cloud")
    setattr(cloud, "bigquery", bigquery)
    google = ModuleType("google")
    setattr(google, "cloud", cloud)
    return {
        "google": google,
        "google.cloud": cloud,
        "google.cloud.bigquery": bigquery,
    }


def _client(
    schema: list[_Field],
    *rows: list[dict[str, Any]],
    default_collation: str | None = None,
    include_default_collation: bool = True,
) -> MagicMock:
    client = MagicMock()
    table = SimpleNamespace(schema=schema)
    if include_default_collation:
        table.default_collation = default_collation
    client.get_table.return_value = table
    client.query.side_effect = [SimpleNamespace(result=lambda rows=batch: rows) for batch in rows]
    return client


def test_keyed_read_is_parameterized_single_query_and_select_only() -> None:
    client = _client(
        [_Field("id", "INT64"), _Field("name", "STRING")],
        [
            {"id": 1, "name": "one"},
            {"id": 2, "name": "two"},
            {"id": 3, "name": "three"},
        ],
    )
    modules = _bigquery_modules(client)

    with patch.dict(sys.modules, modules):
        rows = fetch_rows_by_keys(
            _config(),
            ["id"],
            [(1,), (2,), (3,)],
            ["id", "name"],
            batch_size=2,
        )

    assert rows == [
        {"id": 1, "name": "one"},
        {"id": 2, "name": "two"},
        {"id": 3, "name": "three"},
    ]
    assert client.get_table.call_count == 1
    assert client.query.call_count == 1
    sql = client.query.call_args.args[0]
    assert sql.startswith("SELECT ")
    assert "MERGE" not in sql and "INSERT" not in sql and "DELETE" not in sql
    assert "@drt_key_" in sql
    assert " = 1" not in sql and " = 2" not in sql and " = 3" not in sql

    parameters = client.query.call_args.kwargs["job_config"].query_parameters
    assert [(parameter.type_, parameter.value) for parameter in parameters] == [
        ("INT64", 1),
        ("INT64", 2),
        ("INT64", 3),
    ]
    assert client.query.call_args.kwargs["job_config"].maximum_bytes_billed == 1_073_741_824


def test_keyed_read_normalizes_mapping_items_and_tuple_rows() -> None:
    client = _client(
        [_Field("id", "INT64"), _Field("name", "STRING")],
        [_ItemsRow({"id": 1, "name": "one"}), (2, "two")],
    )

    with patch.dict(sys.modules, _bigquery_modules(client)):
        rows = fetch_rows_by_keys(
            _config(),
            ["id"],
            [(1,), (2,)],
            ["id", "name"],
        )

    assert rows == [{"id": 1, "name": "one"}, {"id": 2, "name": "two"}]


@pytest.mark.parametrize(
    ("field_type", "value", "expected_type"),
    [
        ("DATE", dt.date(2026, 12, 30), "DATE"),
        ("DATETIME", dt.datetime(2026, 12, 30, 12, 0), "DATETIME"),
        ("TIMESTAMP", dt.datetime(2026, 12, 30, 12, 0, tzinfo=dt.timezone.utc), "TIMESTAMP"),
    ],
)
def test_keyed_read_binds_temporal_keys_with_exact_bigquery_types(
    field_type: str, value: Any, expected_type: str
) -> None:
    client = _client([_Field("id", field_type)])
    client.query.side_effect = lambda *_args, **_kwargs: SimpleNamespace(result=lambda: [])

    with patch.dict(sys.modules, _bigquery_modules(client)):
        fetch_rows_by_keys(_config(), ["id"], [(value,)], ["id"])

    parameter = client.query.call_args.kwargs["job_config"].query_parameters[0]
    assert (parameter.type_, parameter.value) == (expected_type, value)


@pytest.mark.parametrize("value", [None, "1"])
def test_keyed_read_rejects_null_or_non_exact_key_values(value: Any) -> None:
    client = _client([_Field("id", "INT64")])
    modules = _bigquery_modules(client)

    with patch.dict(sys.modules, modules):
        with pytest.raises(ValueError, match="NULL|exact INT64"):
            fetch_rows_by_keys(_config(), ["id"], [(value,)], ["id"])

    client.query.assert_not_called()


@pytest.mark.parametrize(
    ("key_cols", "key_tuples", "columns", "message"),
    [
        ([], [(1,)], ["id"], "at least one key column"),
        (["id"], [(1, 2)], ["id"], "wrong number of columns"),
        (["id"], [(1,)], [], "at least one projected column"),
    ],
)
def test_keyed_read_rejects_invalid_request_before_touching_fake_client(
    key_cols: list[str],
    key_tuples: list[tuple[Any, ...]],
    columns: list[str],
    message: str,
) -> None:
    client = _client([_Field("id", "INT64")])

    with patch.dict(sys.modules, _bigquery_modules(client)):
        with pytest.raises(ValueError, match=message):
            fetch_rows_by_keys(_config(), key_cols, key_tuples, columns)

    client.get_table.assert_not_called()
    client.query.assert_not_called()


@pytest.mark.parametrize(
    ("config_overrides", "schema", "key_cols", "message"),
    [
        (
            {"project": "project`injected"},
            [_Field("id", "INT64")],
            ["id"],
            "Invalid BigQuery project",
        ),
        ({}, [_Field("other", "INT64")], ["id"], "not present"),
        ({}, [_Field("id", "RECORD")], ["id"], "unsupported RECORD type"),
        ({}, [_Field("id", "UNKNOWN")], ["id"], "unsupported UNKNOWN type"),
        ({}, [_Field("id", "INT64", mode="REPEATED")], ["id"], "unsupported INT64 type"),
        ({}, [_Field("id", "INT64")], ["id", "ID"], "duplicate logical column"),
    ],
)
def test_keyed_read_fails_closed_for_unsafe_or_unprovable_schema(
    config_overrides: dict[str, Any],
    schema: list[_Field],
    key_cols: list[str],
    message: str,
) -> None:
    client = _client(schema)

    with patch.dict(sys.modules, _bigquery_modules(client)):
        with pytest.raises(ValueError, match=message):
            key = (1, 2) if len(key_cols) == 2 else (1,)
            fetch_rows_by_keys(_config(**config_overrides), key_cols, [key], ["id"])

    client.query.assert_not_called()


def test_keyed_read_rejects_non_positive_batch_size() -> None:
    client = _client([_Field("id", "INT64")])

    with patch.dict(sys.modules, _bigquery_modules(client)):
        with pytest.raises(ValueError, match="batch_size must be positive"):
            fetch_rows_by_keys(_config(), ["id"], [(1,)], ["id"], batch_size=0)

    client.query.assert_not_called()


def test_shared_batching_helper_rejects_non_positive_sizes() -> None:
    with pytest.raises(ValueError, match="batch_size must be positive"):
        _chunks([(1,)], 0)


def test_keyed_read_rejects_composite_key_set_over_single_query_limit() -> None:
    key_cols = [f"key_{index}" for index in range(10_001)]
    client = _client([_Field(column, "INT64") for column in key_cols])

    with patch.dict(sys.modules, _bigquery_modules(client)):
        with pytest.raises(ValueError, match="too many key columns"):
            fetch_rows_by_keys(
                _config(upsert_key=key_cols),
                key_cols,
                [tuple(range(len(key_cols)))],
                [key_cols[0]],
            )

    client.query.assert_not_called()


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ([{"id": None}], "ambiguous key"),
        ([{"id": 1}, {"id": 1}], "multiple rows"),
        ([{"id": True}], "ambiguous key"),
    ],
)
def test_keyed_read_rejects_ambiguous_target_rows(rows: list[dict[str, Any]], message: str) -> None:
    client = _client([_Field("id", "INT64")], rows)

    with patch.dict(sys.modules, _bigquery_modules(client)):
        with pytest.raises(ValueError, match=message):
            fetch_rows_by_keys(_config(), ["id"], [(1,)], ["id"])


def test_composite_key_set_over_single_query_limit_is_rejected() -> None:
    client = _client([_Field("tenant", "STRING"), _Field("id", "INT64")])
    client.query.side_effect = lambda *_args, **_kwargs: SimpleNamespace(result=lambda: [])
    keys = [(f"tenant-{index}", index) for index in range(5_001)]

    with patch.dict(sys.modules, _bigquery_modules(client)):
        with pytest.raises(ValueError, match="more than 1000 distinct keys"):
            fetch_rows_by_keys(
                _config(upsert_key=["tenant", "id"]),
                ["tenant", "id"],
                keys,
                ["tenant", "id"],
                batch_size=10_000,
            )

    client.get_table.assert_not_called()
    client.query.assert_not_called()


def test_merge_diff_reports_unavailable_before_reading_too_many_keys() -> None:
    client = _client([_Field("id", "INT64")])
    records = [{"id": index} for index in range(1_001)]

    with patch.dict(sys.modules, _bigquery_modules(client)):
        result = compute_diff(records, _config(), SyncOptions(mode="full"))

    assert result.supported is False
    assert "more than 1000 distinct keys" in (result.fallback_reason or "")
    client.get_table.assert_not_called()
    client.query.assert_not_called()


def test_merge_diff_reports_unavailable_for_duplicate_source_keys() -> None:
    client = _client([_Field("id", "INT64")])

    with patch.dict(sys.modules, _bigquery_modules(client)):
        result = compute_diff(
            [{"id": 1, "name": "first"}, {"id": 1, "name": "second"}],
            _config(),
            SyncOptions(mode="full"),
        )

    assert result.supported is False
    assert "duplicate upsert_key tuples" in (result.fallback_reason or "")
    assert "MERGE" in (result.fallback_reason or "")
    client.get_table.assert_not_called()
    client.query.assert_not_called()


def test_merge_diff_reports_unavailable_when_read_exceeds_bytes_limit() -> None:
    client = _client([_Field("id", "INT64")])
    client.query.side_effect = None
    client.query.return_value = SimpleNamespace(
        result=MagicMock(side_effect=RuntimeError("400 Query exceeded limit for bytes billed"))
    )

    with patch.dict(sys.modules, _bigquery_modules(client)):
        result = compute_diff([{"id": 1}], _config(), SyncOptions(mode="full"))

    assert result.supported is False
    assert "maximum_bytes_billed" in (result.fallback_reason or "")
    assert "1 GiB (1,073,741,824 bytes)" in (result.fallback_reason or "")


@pytest.mark.parametrize(
    ("schema", "default_collation", "include_default_collation", "message"),
    [
        (
            [_Field("id", "STRING", collation="und:ci")],
            None,
            True,
            "non-default collation",
        ),
        (
            [_Field("id", "STRING")],
            "und:ci",
            True,
            "non-default collation",
        ),
        (
            [SimpleNamespace(name="id", field_type="STRING", mode="REQUIRED")],
            None,
            True,
            "could not determine collation metadata",
        ),
        (
            [_Field("id", "STRING")],
            None,
            False,
            "could not determine collation metadata",
        ),
    ],
)
def test_keyed_read_rejects_non_default_or_unknown_string_collation(
    schema: list[Any],
    default_collation: str | None,
    include_default_collation: bool,
    message: str,
) -> None:
    client = _client(
        schema,
        default_collation=default_collation,
        include_default_collation=include_default_collation,
    )

    with patch.dict(sys.modules, _bigquery_modules(client)):
        with pytest.raises(ValueError, match=message):
            fetch_rows_by_keys(_config(), ["id"], [("one",)], ["id"])

    client.query.assert_not_called()


def test_keyed_read_checks_raw_bigquery_collation_metadata() -> None:
    field = SimpleNamespace(
        name="id",
        field_type="STRING",
        mode="REQUIRED",
        _properties={"collation": "und:ci"},
    )
    client = _client([field], include_default_collation=False)
    client.get_table.return_value._properties = {"defaultCollation": None}

    with patch.dict(sys.modules, _bigquery_modules(client)):
        with pytest.raises(ValueError, match="non-default collation"):
            fetch_rows_by_keys(_config(), ["id"], [("one",)], ["id"])

    client.query.assert_not_called()


def test_merge_diff_uses_the_fake_keyed_read_and_mirror_replace_stay_unavailable() -> None:
    client = _client(
        [_Field("id", "INT64"), _Field("name", "STRING")],
        [{"id": 1, "name": "old"}],
    )
    modules = _bigquery_modules(client)
    records = [{"id": 1, "name": "new"}, {"id": 2, "name": "created"}]

    with patch.dict(sys.modules, modules):
        result = compute_diff(records, _config(), SyncOptions(mode="full"))
        mirror = compute_diff(records, _config(), SyncOptions(mode="mirror"))
        replace = compute_diff(records, _config(), SyncOptions(mode="replace"))

    assert result.supported is True
    assert result.added == [{"id": 2, "name": "created"}]
    assert result.updated == [({"id": 1, "name": "old"}, {"id": 1, "name": "new"})]
    assert mirror.supported is False
    assert replace.supported is False
    assert "not planned" in mirror.fallback_reason
    assert "not planned" in replace.fallback_reason


def test_bigquery_keyed_readback_does_not_enable_arbitrary_test_queries() -> None:
    assert not isinstance(BigQueryDestination(), QueryableDestination)
    assert not is_queryable(_config())


def test_merge_diff_is_unavailable_for_case_colliding_non_key_source_fields() -> None:
    client = _client(
        [_Field("id", "INT64"), _Field("name", "STRING")],
        [{"id": 1, "name": "same"}, {"id": 2, "name": "same"}],
    )
    records = [{"id": 1, "name": "same"}, {"id": 2, "Name": "same"}]

    with patch.dict(sys.modules, _bigquery_modules(client)):
        result = compute_diff(records, _config(), SyncOptions(mode="full"))

    assert result.supported is False
    assert "differ only by case" in (result.fallback_reason or "")
    assert "Name/name" in (result.fallback_reason or "")
    client.get_table.assert_not_called()
    client.query.assert_not_called()


def test_empty_bigquery_merge_diff_is_available_without_a_target_read() -> None:
    client = _client([_Field("id", "INT64")])

    with patch.dict(sys.modules, _bigquery_modules(client)):
        result = compute_diff([], _config(), SyncOptions(mode="full"))

    assert result.supported is True
    assert result.added == []
    assert result.updated == []
    client.get_table.assert_not_called()
    client.query.assert_not_called()


@pytest.mark.parametrize("record", [{"name": "missing-id"}, {"id": None, "name": "null-id"}])
def test_merge_diff_rejects_missing_or_null_source_keys_before_readback(
    record: dict[str, Any],
) -> None:
    client = _client([_Field("id", "INT64")])

    with patch.dict(sys.modules, _bigquery_modules(client)):
        with pytest.raises(ValueError, match="NULL or missing"):
            compute_diff([record], _config(), SyncOptions(mode="full"))

    client.get_table.assert_not_called()
    client.query.assert_not_called()


def test_merge_diff_fails_closed_when_fake_target_query_rejects_the_read() -> None:
    client = _client([_Field("id", "INT64")])
    client.query.side_effect = ValueError("fake permission denied")

    with patch.dict(sys.modules, _bigquery_modules(client)):
        result = compute_diff(
            [{"id": 1, "name": "one"}],
            _config(),
            SyncOptions(mode="full"),
        )

    assert result.supported is False
    assert result.sample == []
    assert result.total_source_rows == 1
    assert result.total_destination_rows is None
    assert result.fallback_reason == "fake permission denied"
