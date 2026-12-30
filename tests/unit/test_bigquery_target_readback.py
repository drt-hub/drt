"""Offline tests for BigQuery merge-plan target read-back."""

from __future__ import annotations

import sys
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from drt.config.models import BigQueryDestinationConfig, SyncOptions
from drt.destinations.query import fetch_rows_by_keys
from drt.engine.diff import compute_diff


class _Field:
    def __init__(self, name: str, field_type: str, mode: str = "REQUIRED") -> None:
        self.name = name
        self.field_type = field_type
        self.mode = mode


class _ScalarQueryParameter:
    def __init__(self, name: str, type_: str, value: Any) -> None:
        self.name = name
        self.type_ = type_
        self.value = value


class _QueryJobConfig:
    def __init__(self, **kwargs: Any) -> None:
        self.__dict__.update(kwargs)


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


def _client(schema: list[_Field], *rows: list[dict[str, Any]]) -> MagicMock:
    client = MagicMock()
    client.get_table.return_value.schema = schema
    client.query.side_effect = [SimpleNamespace(result=lambda rows=batch: rows) for batch in rows]
    return client


def test_keyed_read_is_parameterized_batched_and_select_only() -> None:
    client = _client(
        [_Field("id", "INT64"), _Field("name", "STRING")],
        [{"id": 1, "name": "one"}, {"id": 2, "name": "two"}],
        [{"id": 3, "name": "three"}],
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
    assert client.query.call_count == 2
    for call in client.query.call_args_list:
        sql = call.args[0]
        assert sql.startswith("SELECT ")
        assert "MERGE" not in sql and "INSERT" not in sql and "DELETE" not in sql
        assert "@drt_key_" in sql
        assert " = 1" not in sql and " = 2" not in sql and " = 3" not in sql

    first_parameters = client.query.call_args_list[0].kwargs["job_config"].query_parameters
    assert [(parameter.type_, parameter.value) for parameter in first_parameters] == [
        ("INT64", 1),
        ("INT64", 2),
    ]


@pytest.mark.parametrize("value", [None, "1"])
def test_keyed_read_rejects_null_or_non_exact_key_values(value: Any) -> None:
    client = _client([_Field("id", "INT64")])
    modules = _bigquery_modules(client)

    with patch.dict(sys.modules, modules):
        with pytest.raises(ValueError, match="NULL|exact INT64"):
            fetch_rows_by_keys(_config(), ["id"], [(value,)], ["id"])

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


def test_composite_key_batches_stay_under_bigquery_parameter_limit() -> None:
    client = _client([_Field("tenant", "STRING"), _Field("id", "INT64")])
    client.query.side_effect = lambda *_args, **_kwargs: SimpleNamespace(result=lambda: [])
    keys = [(f"tenant-{index}", index) for index in range(5_001)]

    with patch.dict(sys.modules, _bigquery_modules(client)):
        fetch_rows_by_keys(
            _config(upsert_key=["tenant", "id"]),
            ["tenant", "id"],
            keys,
            ["tenant", "id"],
            batch_size=10_000,
        )

    assert client.query.call_count == 2
    parameter_counts = [
        len(call.kwargs["job_config"].query_parameters) for call in client.query.call_args_list
    ]
    assert parameter_counts == [10_000, 2]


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
