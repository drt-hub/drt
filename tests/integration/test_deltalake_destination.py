"""Real delta-rs evidence for the Delta Lake destination writer.

These tests intentionally use local Delta tables and the installed deltalake
library. They do not replace write semantics with mocks.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from threading import Barrier
from typing import Any

import pyarrow as pa
import pytest

deltalake = pytest.importorskip("deltalake")
from deltalake.exceptions import SchemaMismatchError  # noqa: E402

from drt.config.credentials import BigQueryProfile  # noqa: E402
from drt.config.destinations_lakehouse import delta_location_label  # noqa: E402
from drt.config.models import DeltaLakeDestinationConfig, SyncConfig, SyncOptions  # noqa: E402
from drt.destinations.base import SyncResult  # noqa: E402
from drt.destinations.deltalake import DeltaLakeDestination  # noqa: E402
from drt.destinations.retry import DeliveryUnknownError  # noqa: E402
from drt.engine.sync import run_sync  # noqa: E402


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
    upsert_key = kwargs.pop("upsert_key", ["id"] if mode == "merge" else None)
    return DeltaLakeDestinationConfig(
        type="deltalake",
        location=location,
        mode=mode,
        upsert_key=upsert_key,
        **kwargs,
    )


def _rows(location: str) -> list[dict[str, Any]]:
    return deltalake.DeltaTable(location).to_pyarrow_table().to_pylist()


def test_insert_replays_are_not_silently_skipped_by_batch_number(tmp_path: Path) -> None:
    location = _table(tmp_path)
    records = [{"id": 2, "name": "two", "score": 20}]

    class Source:
        def extract(
            self, query: str, config: Any, *, query_tags: dict[str, str] | None = None
        ) -> Any:
            del query, config, query_tags
            yield from records

    sync = SyncConfig(
        name="users_to_delta",
        model="SELECT id, name, score FROM users",
        destination=_config(location),
        sync=SyncOptions(batch_size=1),
    )
    profile = BigQueryProfile(type="bigquery", project="test", dataset="test")
    first = run_sync(sync, Source(), DeltaLakeDestination(), profile, tmp_path)
    second = run_sync(sync, Source(), DeltaLakeDestination(), profile, tmp_path)

    assert first.success == second.success == 1
    assert len(_rows(location)) == 3


def test_commit_metadata_uses_table_name_or_location_hash(tmp_path: Path) -> None:
    location = _table(tmp_path)
    destination = DeltaLakeDestination()

    destination.load([{"id": 2, "name": "two", "score": 20}], _config(location), _options())
    hashed_entry = list(deltalake.DeltaTable(location).history(limit=1))[0]
    assert hashed_entry["drt.destination"] == delta_location_label(location)
    assert location not in hashed_entry["drt.destination"]

    destination.load(
        [{"id": 3, "name": "three", "score": 30}],
        _config(location, table="users"),
        _options(),
    )
    named_entry = list(deltalake.DeltaTable(location).history(limit=1))[0]
    assert named_entry["drt.destination"] == "users"
    assert location not in named_entry["drt.destination"]


def test_merge_replays_a_rollback_value_in_a_later_run(tmp_path: Path) -> None:
    location = _table(tmp_path)
    destination = DeltaLakeDestination()

    for value in [1, 2, 1]:
        options = _options()
        destination.load(
            [{"id": 1, "name": "one", "score": value}],
            _config(location, mode="merge"),
            options,
        )

    assert _rows(location) == [{"id": 1, "name": "one", "score": 1}]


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


def test_merge_does_not_overwrite_omitted_target_columns_with_null(tmp_path: Path) -> None:
    location = _table(tmp_path)

    DeltaLakeDestination().load(
        [{"id": 1, "name": "updated"}],
        _config(location, mode="merge"),
        _options(),
    )

    assert _rows(location) == [{"id": 1, "name": "updated", "score": 10}]


def test_sparse_merge_preserves_omitted_columns_when_adding_a_new_column(
    tmp_path: Path,
) -> None:
    location = _table(tmp_path)

    DeltaLakeDestination().load(
        [{"id": 1, "name": "updated", "country": "JP"}],
        _config(location, mode="merge", schema_mode="merge"),
        _options(),
    )

    assert _rows(location) == [{"id": 1, "name": "updated", "score": 10, "country": "JP"}]


def test_merge_quotes_column_names_in_explicit_mappings(tmp_path: Path) -> None:
    location = tmp_path / "users"
    deltalake.write_deltalake(
        location,
        pa.Table.from_pylist(
            [{"record id": 1, "first name": "one", "select": "old", "keep value": 10}]
        ),
    )

    DeltaLakeDestination().load(
        [{"record id": 1, "first name": "updated", "select": "new"}],
        _config(
            str(location),
            mode="merge",
            upsert_key=["record id"],
        ),
        _options(),
    )

    assert _rows(str(location)) == [
        {"record id": 1, "first name": "updated", "select": "new", "keep value": 10}
    ]


def test_merge_with_key_only_batch_inserts_new_keys_and_leaves_matches_unchanged(
    tmp_path: Path,
) -> None:
    location = _table(tmp_path)

    result = DeltaLakeDestination().load(
        [{"id": 1}, {"id": 2}],
        _config(location, mode="merge"),
        _options(),
    )

    assert result.success == 2
    assert sorted(_rows(location), key=lambda row: row["id"]) == [
        {"id": 1, "name": "one", "score": 10},
        {"id": 2, "name": None, "score": None},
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
    with pytest.raises(ValueError, match=message) as error:
        DeltaLakeDestination().load(records, _config(location, mode="merge"), _options())
    if message == "duplicate":
        assert "2" not in str(error.value)
    assert _rows(location) == before


def test_merge_rejects_heterogeneous_rows_before_writing(tmp_path: Path) -> None:
    location = _table(tmp_path)

    with pytest.raises(ValueError, match="same source columns"):
        DeltaLakeDestination().load(
            [{"id": 1, "name": "updated"}, {"id": 2, "score": 20}],
            _config(location, mode="merge"),
            _options(),
        )

    assert _rows(location) == [{"id": 1, "name": "one", "score": 10}]


def test_schema_type_mismatch_is_rejected_without_a_delta_commit(tmp_path: Path) -> None:
    location = _table(tmp_path)
    before_history = list(deltalake.DeltaTable(location).history())
    with pytest.raises(TypeError, match="type mismatch"):
        DeltaLakeDestination().load(
            [{"id": "not-an-int", "name": "bad", "score": 1}],
            _config(location),
            _options(),
        )
    assert _rows(location) == [{"id": 1, "name": "one", "score": 10}]
    assert list(deltalake.DeltaTable(location).history()) == before_history


def test_nested_timestamp_validation_rejects_mixed_timezones_before_delta_write(
    tmp_path: Path,
) -> None:
    location = _table(
        tmp_path,
        values=[
            {
                "id": 1,
                "payload": [{"seen_at": datetime(2026, 1, 1, tzinfo=timezone.utc)}],
            }
        ],
    )
    before_history = list(deltalake.DeltaTable(location).history())

    with pytest.raises(TypeError, match="inconsistent timestamp timezone information") as error:
        DeltaLakeDestination().load(
            [
                {
                    "id": 2,
                    "payload": [
                        {"seen_at": datetime(2026, 1, 1)},
                        {"seen_at": datetime(2026, 1, 1, tzinfo=timezone.utc)},
                    ],
                }
            ],
            _config(location),
            _options(),
        )

    assert str(error.value) == (
        "Arrow column 'payload' contains inconsistent timestamp timezone information."
    )
    assert list(deltalake.DeltaTable(location).history()) == before_history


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
    before = list(deltalake.DeltaTable(location).history())
    result = DeltaLakeDestination().load([], _config(location), _options())
    assert result == SyncResult()
    assert list(deltalake.DeltaTable(location).history()) == before


def test_alignment_reads_delta_schema_without_reading_data_files(tmp_path: Path) -> None:
    location = _table(tmp_path)
    table = deltalake.DeltaTable(location)
    for uri in table.file_uris():
        Path(uri).unlink()

    result = DeltaLakeDestination().load(
        [{"id": 2, "name": "two", "score": 20}],
        _config(location),
        _options(),
    )

    assert result.success == 1
    assert deltalake.DeltaTable(location).schema().to_arrow().names == [
        "id",
        "name",
        "score",
    ]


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


class _DeltaRsValidationError(DeltaLakeDestination):
    def _commit_insert(self, table: Any, source: Any, metadata: Any, *, new_columns: bool) -> None:
        raise SchemaMismatchError("storage_options={'AWS_SECRET_ACCESS_KEY': 'not-for-output'}")


def test_unproven_commit_is_delivery_unknown_and_is_not_retried(tmp_path: Path) -> None:
    location = _table(tmp_path)
    with pytest.raises(DeliveryUnknownError, match="delivery is unknown") as error:
        _CommitBeforeRaise().load(
            [{"id": 2, "name": "two", "score": 20}], _config(location), _options()
        )
    # Raw delta-rs text can carry storage options; only the type is kept.
    assert str(error.value.cause) == "TimeoutError"
    assert error.value.__cause__ is None
    assert _rows(location) == [{"id": 1, "name": "one", "score": 10}]


def test_delta_rs_validation_errors_are_safe_ordinary_failures(tmp_path: Path) -> None:
    location = _table(tmp_path)

    with pytest.raises(ValueError) as error:
        _DeltaRsValidationError().load(
            [{"id": 2, "name": "two", "score": 20}], _config(location), _options()
        )

    assert str(error.value) == "Delta Lake schema validation failed before commit."
    assert "AWS_SECRET_ACCESS_KEY" not in str(error.value)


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
            except Exception as exc:
                outcomes.append(exc)

    assert sum(isinstance(outcome, SyncResult) for outcome in outcomes) == 1
    assert sum(isinstance(outcome, RuntimeError) for outcome in outcomes) == 1
    assert not any(isinstance(outcome, DeliveryUnknownError) for outcome in outcomes)
    assert len(_rows(location)) == 2


def test_write_refuses_an_unset_credential_variable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    location = _table(tmp_path)
    monkeypatch.delenv("DRT_TEST_KEY", raising=False)
    config = _config(location).model_copy(
        update={"storage_options": {"AWS_ACCESS_KEY_ID_ENV": "DRT_TEST_KEY"}}
    )
    with pytest.raises(ValueError, match="DRT_TEST_KEY"):
        DeltaLakeDestination().load([{"id": 2, "name": "two", "score": 20}], config, _options())
    assert _rows(location) == [{"id": 1, "name": "one", "score": 10}]


@pytest.mark.parametrize("records", [[{}], [{}, {"id": 2}]])
def test_insert_refuses_empty_records_without_committing(
    tmp_path: Path, records: list[dict[str, Any]]
) -> None:
    location = _table(tmp_path, values=[{"id": 1}])
    before = _rows(location)

    with pytest.raises(ValueError, match="no fields at all"):
        DeltaLakeDestination().load(records, _config(location), _options())

    assert _rows(location) == before
