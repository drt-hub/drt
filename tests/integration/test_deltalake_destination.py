"""Real delta-rs evidence for the Delta Lake destination writer.

These tests intentionally use local Delta tables and the installed deltalake
library. They do not replace write semantics with mocks.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from typing import Any

import pyarrow as pa
import pytest

deltalake = pytest.importorskip("deltalake")

from drt.config.models import DeltaLakeDestinationConfig, SyncOptions  # noqa: E402
from drt.destinations.base import SyncResult  # noqa: E402
from drt.destinations.deltalake import DeltaLakeDestination  # noqa: E402
from drt.destinations.retry import DeliveryUnknownError  # noqa: E402


def _table(tmp_path: Path, *, values: list[dict[str, Any]] | None = None) -> str:
    location = tmp_path / "users"
    rows = values or [{"id": 1, "name": "one", "score": 10}]
    deltalake.write_deltalake(location, pa.Table.from_pylist(rows))
    return str(location)


def _options() -> SyncOptions:
    options = SyncOptions()
    options._sync_name = "users_to_delta"
    return options


def _config(location: str, mode: str = "insert", **kwargs: Any) -> DeltaLakeDestinationConfig:
    return DeltaLakeDestinationConfig(
        type="deltalake",
        location=location,
        mode=mode,
        upsert_key=["id"] if mode == "merge" else None,
        **kwargs,
    )


def _rows(location: str) -> list[dict[str, Any]]:
    return deltalake.DeltaTable(location).to_pyarrow_table().to_pylist()


def test_insert_appends_and_replaying_the_same_logical_batch_is_a_marker_noop(
    tmp_path: Path,
) -> None:
    location = _table(tmp_path)
    destination = DeltaLakeDestination()
    records = [{"id": 2, "name": "two", "score": 20}]
    options = _options()
    options._lakehouse_batch_number = 1

    first = destination.load(records, _config(location), options)
    history_after_first = deltalake.DeltaTable(location).history()
    second = destination.load(records, _config(location), options)

    assert isinstance(first, SyncResult)
    assert first.success == second.success == 1
    assert sorted(_rows(location), key=lambda row: row["id"]) == [
        {"id": 1, "name": "one", "score": 10},
        {"id": 2, "name": "two", "score": 20},
    ]
    assert len(deltalake.DeltaTable(location).history()) == len(history_after_first)


def test_merge_updates_and_inserts_using_the_real_delta_merge_engine(tmp_path: Path) -> None:
    location = _table(tmp_path)
    result = DeltaLakeDestination().load(
        [{"id": 1, "name": "updated", "score": 11}, {"id": 2, "name": "new", "score": 20}],
        _config(location, mode="merge"),
        _options(),
    )

    assert result.success == 2
    assert sorted(_rows(location), key=lambda row: row["id"]) == [
        {"id": 1, "name": "updated", "score": 11},
        {"id": 2, "name": "new", "score": 20},
    ]


@pytest.mark.parametrize(
    "records, message",
    [
        ([{"id": 2, "name": "a", "score": 1}, {"id": 2, "name": "b", "score": 2}], "duplicate"),
        ([{"id": None, "name": "null", "score": 1}], "NULL"),
    ],
)
def test_merge_rejects_duplicate_and_null_source_keys_before_writing(
    tmp_path: Path, records: list[dict[str, Any]], message: str
) -> None:
    location = _table(tmp_path)
    before = _rows(location)
    with pytest.raises(ValueError, match=message):
        DeltaLakeDestination().load(records, _config(location, mode="merge"), _options())
    assert _rows(location) == before


def test_schema_type_mismatch_is_rejected_without_a_delta_commit(tmp_path: Path) -> None:
    location = _table(tmp_path)
    before_history = deltalake.DeltaTable(location).history()
    with pytest.raises(TypeError, match="type mismatch"):
        DeltaLakeDestination().load(
            [{"id": "not-an-int", "name": "bad", "score": 1}],
            _config(location),
            _options(),
        )
    assert _rows(location) == [{"id": 1, "name": "one", "score": 10}]
    assert deltalake.DeltaTable(location).history() == before_history


def test_schema_mode_merge_adds_a_nullable_column(tmp_path: Path) -> None:
    location = _table(tmp_path)
    result = DeltaLakeDestination().load(
        [{"id": 2, "name": "two", "score": 20, "country": "JP"}],
        _config(location, schema_mode="merge"),
        _options(),
    )
    assert result.success == 1
    assert sorted(_rows(location), key=lambda row: row["id"]) == [
        {"id": 1, "name": "one", "score": 10, "country": None},
        {"id": 2, "name": "two", "score": 20, "country": "JP"},
    ]


def test_empty_batch_does_not_import_or_commit_again(tmp_path: Path) -> None:
    location = _table(tmp_path)
    before = deltalake.DeltaTable(location).history()
    result = DeltaLakeDestination().load([], _config(location), _options())
    assert result == SyncResult()
    assert deltalake.DeltaTable(location).history() == before


class _CommitThenRaise(DeltaLakeDestination):
    def _commit_insert(self, table: Any, source: Any, metadata: Any, *, new_columns: bool) -> None:
        super()._commit_insert(table, source, metadata, new_columns=new_columns)
        raise TimeoutError("response lost after the real Delta commit")


def test_post_commit_exception_is_proven_by_the_real_marker(tmp_path: Path) -> None:
    location = _table(tmp_path)
    result = _CommitThenRaise().load(
        [{"id": 2, "name": "two", "score": 20}], _config(location), _options()
    )
    assert result.success == 1
    assert len(_rows(location)) == 2


class _CommitBeforeRaise(DeltaLakeDestination):
    def _commit_insert(self, table: Any, source: Any, metadata: Any, *, new_columns: bool) -> None:
        raise TimeoutError("failure before the commit call")


def test_unproven_commit_is_delivery_unknown_and_is_not_retried(tmp_path: Path) -> None:
    location = _table(tmp_path)
    with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
        _CommitBeforeRaise().load(
            [{"id": 2, "name": "two", "score": 20}], _config(location), _options()
        )
    assert _rows(location) == [{"id": 1, "name": "one", "score": 10}]


class _BarrierMerge(DeltaLakeDestination):
    def __init__(self, barrier: Barrier) -> None:
        self.barrier = barrier

    def _before_commit(self, table: Any, metadata: Any) -> None:
        self.barrier.wait(timeout=30)
        super()._before_commit(table, metadata)


def test_concurrent_merge_conflict_does_not_blindly_retry_or_clobber(tmp_path: Path) -> None:
    location = _table(tmp_path)
    barrier = Barrier(2)
    records = [
        [{"id": 2, "name": "from-a", "score": 2}],
        [{"id": 3, "name": "from-b", "score": 3}],
    ]

    def run(batch: list[dict[str, Any]]) -> SyncResult:
        return _BarrierMerge(barrier).load(batch, _config(location, mode="merge"), _options())

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(run, batch) for batch in records]
        outcomes = []
        for future in futures:
            try:
                outcomes.append(future.result())
            except DeliveryUnknownError as exc:
                outcomes.append(exc)

    assert sum(isinstance(outcome, SyncResult) for outcome in outcomes) == 1
    assert sum(isinstance(outcome, DeliveryUnknownError) for outcome in outcomes) == 1
    assert len(_rows(location)) == 2
