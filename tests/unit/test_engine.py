"""Tests for the sync engine."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from drt.ai.contract import AiOutcome, FakeAiClient
from drt.config.credentials import BigQueryProfile, ProfileConfig
from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
from drt.destinations.base import OutcomeAwareFinalizer, SyncResult
from drt.destinations.salesforce_bulk import SalesforceBulkDestination
from drt.destinations.sqlserver import SQLServerBatchError
from drt.engine.observer import StatePersistingObserver, SyncObserver
from drt.engine.sync import batch, run_sync

# ---------------------------------------------------------------------------
# Fakes (prefer over MagicMock — they document the Protocol)
# ---------------------------------------------------------------------------


class FakeSource:
    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows

    def extract(
        self, query: str, config: ProfileConfig, *, query_tags: dict[str, str] | None = None
    ) -> Iterator[dict]:
        yield from self._rows

    def test_connection(self, config: ProfileConfig) -> bool:
        return True


class FakeDestination:
    def __init__(self, fail_indices: set[int] | None = None) -> None:
        self.calls: list[list[dict]] = []
        self._fail_indices = fail_indices or set()

    def load(
        self,
        records: list[dict],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        self.calls.append(records)
        result = SyncResult()
        for i, _ in enumerate(records):
            global_idx = sum(len(c) for c in self.calls[:-1]) + i
            if global_idx in self._fail_indices:
                result.failed += 1
                result.errors.append(f"Forced failure at index {global_idx}")
            else:
                result.success += 1
        return result


class OutcomeAwareFakeDestination(FakeDestination):
    """Fake destination for the additive commit/abort capability."""

    def __init__(
        self,
        fail_indices: set[int] | None = None,
        commit_result: SyncResult | None = None,
        commit_error: Exception | None = None,
        abort_error: Exception | None = None,
    ) -> None:
        super().__init__(fail_indices)
        self.events: list[str] = []
        self.commit_result = commit_result
        self.commit_error = commit_error
        self.abort_error = abort_error

    def commit_sync(
        self, config: DestinationConfig, sync_options: SyncOptions
    ) -> SyncResult | None:
        del config, sync_options
        self.events.append("commit_sync")
        if self.commit_error is not None:
            raise self.commit_error
        return self.commit_result

    def abort_sync(self, config: DestinationConfig, sync_options: SyncOptions) -> None:
        del config, sync_options
        self.events.append("abort_sync")
        if self.abort_error is not None:
            raise self.abort_error

    def reset_write_state(self, config: DestinationConfig, sync_options: SyncOptions) -> None:
        del config, sync_options
        self.events.append("reset_write_state")


class OutcomeAwareMirrorDestination:
    """Small mirror model whose commit would delete an unobserved target key."""

    def __init__(self, *, skip_no_match: bool = False) -> None:
        self.live_keys = {1, 2}
        self.staged_keys: set[int] = set()
        self.skip_no_match = skip_no_match
        self.events: list[str] = []

    def supported_modes(self) -> frozenset[str]:
        return frozenset({"mirror"})

    def load(
        self,
        records: list[dict],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del config, sync_options
        result = SyncResult()
        for record in records:
            if self.skip_no_match and record["id"] == 1:
                result.skipped += 1
                result.skipped_no_match += 1
            else:
                self.staged_keys.add(record["id"])
                result.success += 1
        return result

    def commit_sync(
        self, config: DestinationConfig, sync_options: SyncOptions
    ) -> SyncResult | None:
        del config, sync_options
        self.events.append("commit_sync")
        self.live_keys = set(self.staged_keys)
        return None

    def abort_sync(self, config: DestinationConfig, sync_options: SyncOptions) -> None:
        del config, sync_options
        self.events.append("abort_sync")
        self.staged_keys.clear()

    def reset_write_state(self, config: DestinationConfig, sync_options: SyncOptions) -> None:
        del config, sync_options
        self.events.append("reset_write_state")


def test_outcome_aware_destination_commits_only_complete_runs(tmp_path: Path) -> None:
    destination = OutcomeAwareFakeDestination()
    assert isinstance(destination, OutcomeAwareFinalizer)

    result = run_sync(_make_sync(), FakeSource([{"id": 1}]), destination, _make_profile(), tmp_path)

    assert result.success == 1
    assert result.failed == 0
    assert destination.events == ["commit_sync", "reset_write_state"]


def test_outcome_aware_destination_aborts_incomplete_runs(tmp_path: Path) -> None:
    destination = OutcomeAwareFakeDestination(fail_indices={0})

    result = run_sync(
        _make_sync(batch_size=1, on_error="skip"),
        FakeSource([{"id": 1}, {"id": 2}]),
        destination,
        _make_profile(),
        tmp_path,
    )

    assert result.failed == 1
    assert destination.events == ["abort_sync", "reset_write_state"]


@pytest.mark.parametrize(
    ("skip_kind", "extract_limit"),
    [("idempotency", None), ("skipped_no_match", None), ("limit", 1)],
)
def test_outcome_aware_mirror_aborts_before_deleting_skipped_target_keys(
    tmp_path: Path,
    skip_kind: str,
    extract_limit: int | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A partial source key set must never become the mirror delete baseline."""

    class AlreadyDelivered:
        def already_delivered(self, sync_name: str, keys: set[str]) -> set[str]:
            del sync_name
            return keys & {"1"}

        def mark_delivered(self, sync_name: str, keys: list[str], delivered_at: str) -> None:
            del sync_name, keys, delivered_at

        def prune(self, sync_name: str, retention_days: int) -> int:
            del sync_name, retention_days
            return 0

    sync = _make_sync()
    sync.sync.mode = "mirror"
    if skip_kind == "idempotency":
        sync.sync.idempotency_key = "{{ row.id }}"
        # Mirror normally disables the idempotency ledger because its source
        # key set is itself the delete baseline. Force the filter here to
        # exercise the same aggregate ``skipped`` guard for this regression.
        monkeypatch.setattr(
            "drt.engine.sync.resolve_idempotency_key_template",
            lambda _sync: "{{ row.id }}",
        )
    destination = OutcomeAwareMirrorDestination(skip_no_match=skip_kind == "skipped_no_match")
    kwargs: dict[str, Any] = {}
    if skip_kind == "idempotency":
        kwargs["idempotency_ledger"] = AlreadyDelivered()

    result = run_sync(
        sync,
        FakeSource([{"id": 1}, {"id": 2}]),
        destination,
        _make_profile(),
        tmp_path,
        extract_limit=extract_limit,
        **kwargs,
    )

    assert result.failed == 0
    assert destination.live_keys == {1, 2}
    assert destination.events == ["abort_sync", "reset_write_state"]


def test_outcome_aware_destination_merges_commit_result(tmp_path: Path) -> None:
    destination = OutcomeAwareFakeDestination(
        commit_result=SyncResult(
            success=1,
            skipped=1,
            skipped_no_match=1,
            kept_values=1,
        )
    )

    result = run_sync(_make_sync(), FakeSource([{"id": 1}]), destination, _make_profile(), tmp_path)

    assert result.success == 1
    assert result.skipped == 1
    assert result.skipped_no_match == 1
    assert result.kept_values == 1
    assert result.errors == []
    assert destination.events == ["commit_sync", "reset_write_state"]


def test_outcome_aware_commit_errors_fail_without_marks_or_state_advance(
    tmp_path: Path,
) -> None:
    class Ledger:
        def __init__(self) -> None:
            self.marked: list[str] = []

        def already_delivered(self, sync_name: str, keys: set[str]) -> set[str]:
            del sync_name, keys
            return set()

        def mark_delivered(self, sync_name: str, keys: list[str], delivered_at: str) -> None:
            del sync_name, delivered_at
            self.marked.extend(keys)

        def prune(self, sync_name: str, retention_days: int) -> int:
            del sync_name, retention_days
            return 0

    from drt.state.manager import StateManager

    destination = OutcomeAwareFakeDestination(
        commit_result=SyncResult(success=1, errors=["commit error"])
    )
    destination_sync = _make_incremental_sync()
    destination_sync.sync.idempotency_key = "{{ row.id }}"
    state = StateManager(tmp_path)
    ledger = Ledger()

    result = run_sync(
        destination_sync,
        FakeSource([{"id": 1, "updated_at": "2026-01-01"}]),
        destination,
        _make_profile(),
        tmp_path,
        state_manager=state,
        observer=StatePersistingObserver(state, None),
        idempotency_ledger=ledger,
    )

    assert result.failed == 1
    assert result.errors == ["commit error"]
    assert result.success == 0
    assert ledger.marked == []
    saved = state.get_last_sync(destination_sync.name)
    assert saved is not None
    assert saved.last_cursor_value is None


def test_outcome_aware_commit_row_errors_reach_dlq_without_cursor_advance(
    tmp_path: Path,
) -> None:
    from drt.destinations.row_errors import RowError
    from drt.engine.observer import CompositeObserver, DlqObserver
    from drt.state.dlq import DlqStore
    from drt.state.manager import StateManager

    sync = _make_incremental_sync()
    sync.sync.batch_size = 1
    state = StateManager(tmp_path)
    dlq_store = DlqStore(tmp_path)
    destination = OutcomeAwareFakeDestination(
        commit_result=SyncResult(
            success=1,
            failed=1,
            row_errors=[RowError(1, "{id: 2}", None, "commit rejected")],
        )
    )
    observer = CompositeObserver(
        [StatePersistingObserver(state, None), DlqObserver(dlq_store, max_records=100)]
    )

    result = run_sync(
        sync,
        FakeSource(
            [
                {"id": 1, "updated_at": "2026-01-01"},
                {"id": 2, "updated_at": "2026-01-02"},
            ]
        ),
        destination,
        _make_profile(),
        tmp_path,
        observer=observer,
        state_manager=state,
    )

    assert result.success == 1
    assert result.failed == 1
    assert [entry.record["id"] for entry in dlq_store.read(sync.name)] == [2]
    saved = state.get_last_sync(sync.name)
    assert saved is not None
    # The committed first row is delivered and the failed second row remains
    # eligible for retry; replaying from this cursor does not resend row 1.
    assert saved.last_cursor_value == "2026-01-01"


def test_outcome_aware_commit_raise_discards_staged_successes(
    tmp_path: Path,
) -> None:
    from drt.state.history import HistoryManager

    destination = OutcomeAwareFakeDestination(commit_error=RuntimeError("commit unavailable"))
    history = HistoryManager(tmp_path)

    with pytest.raises(RuntimeError, match="commit unavailable"):
        run_sync(
            _make_sync(),
            FakeSource([{"id": 1}, {"id": 2}]),
            destination,
            _make_profile(),
            tmp_path,
            history_manager=history,
        )

    entry = history.read(sync_name="test_sync")[0]
    assert entry.records_synced == 0
    assert destination.events == ["commit_sync", "reset_write_state"]


def test_outcome_aware_commit_failure_does_not_abort(tmp_path: Path) -> None:
    destination = OutcomeAwareFakeDestination(commit_result=SyncResult(failed=1))

    result = run_sync(_make_sync(), FakeSource([{"id": 1}]), destination, _make_profile(), tmp_path)

    assert result.failed == 1
    assert destination.events == ["commit_sync", "reset_write_state"]


def test_outcome_aware_abort_failure_is_best_effort(tmp_path: Path) -> None:
    destination = OutcomeAwareFakeDestination(fail_indices={0}, abort_error=RuntimeError("boom"))

    result = run_sync(
        _make_sync(batch_size=1, on_error="skip"),
        FakeSource([{"id": 1}, {"id": 2}]),
        destination,
        _make_profile(),
        tmp_path,
    )

    assert result.failed == 1
    assert destination.events == ["abort_sync", "reset_write_state"]


def test_outcome_aware_destination_aborts_after_cooperative_stop(tmp_path: Path) -> None:
    from threading import Event

    stop_event = Event()

    class StopAfterLoad(OutcomeAwareFakeDestination):
        def load(
            self,
            records: list[dict],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            result = super().load(records, config, sync_options)
            stop_event.set()
            return result

    destination = StopAfterLoad()
    result = run_sync(
        _make_sync(batch_size=1),
        FakeSource([{"id": 1}, {"id": 2}]),
        destination,
        _make_profile(),
        tmp_path,
        stop_event=stop_event,
    )

    assert result.interrupted is True
    assert result.success == 1
    assert destination.events == ["abort_sync", "reset_write_state"]


class _CommittedPrefixSource:
    def __init__(self, rows: list[dict], state_manager: Any) -> None:
        self._rows = rows
        self._state_manager = state_manager

    def extract(
        self, query: str, config: ProfileConfig, *, query_tags: dict[str, str] | None = None
    ) -> Iterator[dict]:
        del query, config, query_tags
        state = self._state_manager.get_last_sync("insert_sync")
        floor = int(state.last_cursor_value) if state and state.last_cursor_value else 0
        yield from (row for row in self._rows if row["id"] > floor)

    def test_connection(self, config: ProfileConfig) -> bool:
        return True


class _CommittedPrefixDestination:
    def __init__(self) -> None:
        self.calls: list[list[dict]] = []
        self.committed: list[dict] = []
        self._raise_batch_error = True

    def load(
        self,
        records: list[dict],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del config, sync_options
        self.calls.append(records)
        if self._raise_batch_error and len(self.calls) == 2:
            raise SQLServerBatchError("deadlock")
        self.committed.extend(records)
        return SyncResult(success=len(records))


def _make_profile() -> BigQueryProfile:
    return BigQueryProfile(type="bigquery", project="p", dataset="d")


def _make_sync(batch_size: int = 10, on_error: str = "fail") -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "test_sync",
            "model": "ref('table')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {"batch_size": batch_size, "on_error": on_error},
        }
    )


# ---------------------------------------------------------------------------
# batch() helper
# ---------------------------------------------------------------------------


def test_batch_exact_multiple() -> None:
    result = list(batch(iter([1, 2, 3, 4]), 2))
    assert result == [[1, 2], [3, 4]]


def test_batch_remainder() -> None:
    result = list(batch(iter([1, 2, 3]), 2))
    assert result == [[1, 2], [3]]


def test_batch_empty() -> None:
    assert list(batch(iter([]), 10)) == []


def test_batch_single_item() -> None:
    assert list(batch(iter([42]), 5)) == [[42]]


def test_batch_larger_than_size() -> None:
    result = list(batch(iter(range(10)), 3))
    assert len(result) == 4
    assert result[-1] == [9]


# ---------------------------------------------------------------------------
# run_sync()
# ---------------------------------------------------------------------------


def test_run_sync_all_success(tmp_path: Path) -> None:
    rows = [{"id": i} for i in range(5)]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_sync(batch_size=3)

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert result.success == 5
    assert result.failed == 0
    assert len(dest.calls) == 2  # batches: [0,1,2] + [3,4]
    assert result.duration_seconds is not None
    assert result.duration_seconds >= 0


def test_run_sync_sums_kept_values_across_batches(tmp_path: Path) -> None:
    class KeptValueDestination(FakeDestination):
        def load(
            self,
            records: list[dict],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            self.calls.append(records)
            return SyncResult(success=len(records), kept_values=len(self.calls))

    destination = KeptValueDestination()

    result = run_sync(
        _make_sync(batch_size=2),
        FakeSource([{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}]),
        destination,
        _make_profile(),
        tmp_path,
    )

    assert len(destination.calls) == 2
    assert result.kept_values == 3


def test_run_sync_dry_run(tmp_path: Path) -> None:
    rows = [{"id": i} for i in range(5)]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_sync()

    result = run_sync(sync, source, dest, _make_profile(), tmp_path, dry_run=True)

    assert result.success == 5
    assert dest.calls == []  # destination never called


def test_exact_plan_payload_capture_includes_metadata_columns(tmp_path: Path) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "metadata_payload",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "metadata_columns": {
                    "synced_at": "_synced_at",
                    "run_id": "_run_id",
                    "sync_name": "_sync_name",
                }
            },
        }
    )
    sync.sync._capture_plan_payload = True

    result = run_sync(
        sync,
        FakeSource([{"id": 1}]),
        FakeDestination(),
        _make_profile(),
        tmp_path,
        dry_run=True,
        compute_diff=True,
        run_id="plan-run-id",
    )

    [captured] = result._plan_payload_records  # type: ignore[attr-defined]
    assert captured["id"] == 1
    assert captured["_run_id"] == "plan-run-id"
    assert captured["_sync_name"] == "metadata_payload"
    assert captured["_synced_at"]


def _ai_plan_sync() -> SyncConfig:
    sync = SyncConfig.model_validate(
        {
            "name": "ai_plan",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "batch_size": 1,
                "ai": {
                    "provider": "anthropic",
                    "model": "test-model",
                    "prompt": "label {{ row.id }}",
                    "output_schema": {
                        "type": "object",
                        "properties": {"label": {"type": "string"}},
                        "required": ["label"],
                        "additionalProperties": False,
                    },
                },
            },
        }
    )
    sync.sync._capture_plan_payload = True
    return sync


def test_generated_ai_destination_probe_uses_the_complete_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine import sync as sync_module

    sync = _ai_plan_sync()
    sync.sync._plan_payload_max_rows = 10
    seen: list[dict] = []

    def probe(records: list[dict], _sync: SyncConfig) -> None:
        seen.extend(records)
        raise ValueError("duplicate upsert key")

    monkeypatch.setattr(sync_module, "_probe_plan_destination", probe)
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "x"}))

    with pytest.raises(ValueError, match="duplicate upsert key"):
        run_sync(
            sync,
            FakeSource([{"id": 1}, {"id": 2}]),
            FakeDestination(),
            _make_profile(),
            tmp_path,
            dry_run=True,
            compute_diff=True,
            ai_client=client,
            allow_ai_execution=True,
            ai_entry_point="plan",
            generate_ai=True,
        )

    assert [row["id"] for row in seen] == [1, 2]
    assert client.generated == 0


def test_generated_ai_payload_row_cap_runs_before_model_calls(tmp_path: Path) -> None:
    sync = _ai_plan_sync()
    sync.sync._plan_payload_max_rows = 1
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "x"}))

    with pytest.raises(ValueError, match="--max-payload-rows is 1"):
        run_sync(
            sync,
            FakeSource([{"id": 1}, {"id": 2}]),
            FakeDestination(),
            _make_profile(),
            tmp_path,
            dry_run=True,
            compute_diff=True,
            ai_client=client,
            allow_ai_execution=True,
            ai_entry_point="plan",
            generate_ai=True,
        )

    assert client.generated == 0


def test_generated_ai_snapshot_byte_cap_runs_before_model_calls(tmp_path: Path) -> None:
    sync = _ai_plan_sync()
    sync.sync._plan_payload_max_rows = 10
    sync.sync._plan_payload_max_bytes = 3
    sync.sync._plan_payload_serializer = lambda rows: b"xxxx"
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "x"}))

    with pytest.raises(ValueError, match="without row.ai output"):
        run_sync(
            sync,
            FakeSource([{"id": 1}]),
            FakeDestination(),
            _make_profile(),
            tmp_path,
            dry_run=True,
            compute_diff=True,
            ai_client=client,
            allow_ai_execution=True,
            ai_entry_point="plan",
            generate_ai=True,
        )

    assert client.generated == 0


def test_run_sync_on_error_fail_stops(tmp_path: Path) -> None:
    rows = [{"id": i} for i in range(9)]
    source = FakeSource(rows)
    dest = FakeDestination(fail_indices={0})  # first record fails
    sync = _make_sync(batch_size=3, on_error="fail")

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert result.failed > 0
    assert len(dest.calls) == 1  # stopped after first batch


def test_run_sync_on_error_skip_continues(tmp_path: Path) -> None:
    rows = [{"id": i} for i in range(6)]
    source = FakeSource(rows)
    dest = FakeDestination(fail_indices={0})
    sync = _make_sync(batch_size=3, on_error="skip")

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert len(dest.calls) == 2  # both batches processed
    assert result.success == 5
    assert result.failed == 1


@pytest.mark.xfail(
    strict=True,
    reason="A safe prefix checkpoint needs an explicit source-ordering guarantee (#1439)",
)
def test_insert_batch_error_persists_only_committed_prefix_before_rerun(
    tmp_path: Path,
) -> None:
    """A non-row batch error must not replay an already committed prefix (#1439)."""
    from drt.state.manager import StateManager

    state_manager = StateManager(tmp_path)
    source = _CommittedPrefixSource([{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}], state_manager)
    destination = _CommittedPrefixDestination()
    sync = SyncConfig.model_validate(
        {
            "name": "insert_sync",
            "model": "ref('table')",
            "destination": {
                "type": "sqlserver",
                "host": "localhost",
                "database": "app",
                "user": "drt",
                "password": "secret",
                "table": "dbo.users",
                "mode": "insert",
            },
            "sync": {
                "mode": "incremental",
                "cursor_field": "id",
                "batch_size": 2,
                "on_error": "skip",
            },
        }
    )
    observer = StatePersistingObserver(state_manager, None)

    with pytest.raises(SQLServerBatchError, match="deadlock"):
        run_sync(
            sync,
            source,
            destination,
            _make_profile(),
            tmp_path,
            state_manager=state_manager,
            observer=observer,
        )

    first_state = state_manager.get_last_sync("insert_sync")
    assert first_state is not None
    assert first_state.last_cursor_value == "2"
    assert first_state.status == "partial"
    assert [row["id"] for row in destination.committed] == [1, 2]

    destination._raise_batch_error = False
    result = run_sync(
        sync,
        source,
        destination,
        _make_profile(),
        tmp_path,
        state_manager=state_manager,
        observer=observer,
    )

    assert result.success == 2
    assert [row["id"] for row in destination.committed] == [1, 2, 3, 4]


def test_run_sync_saves_state(tmp_path: Path) -> None:
    from drt.state.manager import StateManager

    rows = [{"id": 1}]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_sync()
    state_mgr = StateManager(tmp_path)

    run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    state = state_mgr.get_last_sync("test_sync")
    assert state is not None
    assert state.status == "success"
    assert state.records_synced == 1


def test_run_sync_dry_run_does_not_persist_state(tmp_path: Path) -> None:
    """Regression test (#978): drt run --dry-run was writing an advanced
    cursor + a fake "records_synced" count to state.json even though
    nothing was sent to the destination — the next real run would then
    treat previewed-only rows as already synced. Reproduced empirically
    against the real CLI before this fix; verified here at the engine
    level via the observer's now-threaded dry_run flag."""
    from drt.state.manager import StateManager

    sync = SyncConfig.model_validate(
        {
            "name": "test_sync",
            "model": "ref('table')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "batch_size": 10,
                "on_error": "fail",
                "mode": "incremental",
                "cursor_field": "id",
            },
        }
    )
    rows = [{"id": 1}]
    source = FakeSource(rows)
    dest = FakeDestination()
    state_mgr = StateManager(tmp_path)

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        dry_run=True,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    assert result.success == 1  # rows were extracted/previewed
    assert dest.calls == []  # but never sent
    assert state_mgr.get_last_sync("test_sync") is None  # and nothing persisted


# ---------------------------------------------------------------------------
# incremental sync
# ---------------------------------------------------------------------------


def _make_incremental_sync(cursor_field: str = "updated_at") -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "inc_sync",
            "model": "ref('events')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {"mode": "incremental", "cursor_field": cursor_field, "batch_size": 10},
        }
    )


def test_incremental_saves_max_cursor(tmp_path: Path) -> None:
    from drt.state.manager import StateManager

    rows = [
        {"id": 1, "updated_at": "2024-01-01"},
        {"id": 2, "updated_at": "2024-01-03"},
        {"id": 3, "updated_at": "2024-01-02"},
    ]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_incremental_sync()
    state_mgr = StateManager(tmp_path)

    run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    state = state_mgr.get_last_sync("inc_sync")
    assert state is not None
    assert state.last_cursor_value == "2024-01-03"


# ---------------------------------------------------------------------------
# Watermark safety on partial failure (#1074)
# ---------------------------------------------------------------------------


def test_incremental_on_error_fail_reverts_whole_run(tmp_path: Path) -> None:
    """Regression test (#1074): a failed load under on_error="fail" must not
    persist a cursor past rows that were never actually loaded — the next
    incremental run would then skip them forever.

    Reverts the whole run's cursor progress, not just the failed batch's.
    A narrower, per-batch-local rollback was tried and rejected across two
    rounds of Codex review on #1083 (a tied cursor straddling a batch
    boundary, then a lower cursor in a batch the break never even
    consumed) — drt does not guarantee extraction is ordered by
    cursor_field, so no local heuristic can rule out data loss without
    reading batches the break specifically avoids reading."""
    from drt.state.manager import StateManager, SyncState

    state_mgr = StateManager(tmp_path)
    state_mgr.save_sync(
        SyncState(
            sync_name="inc_sync",
            last_run_at="2023-12-31T00:00:00",
            records_synced=1,
            status="success",
            last_cursor_value="2023-12-31",
        )
    )

    rows = [
        {"id": 1, "updated_at": "2024-01-01"},
        {"id": 2, "updated_at": "2024-01-02"},
        {"id": 3, "updated_at": "2024-01-05"},  # first row of the failing batch
        {"id": 4, "updated_at": "2024-01-06"},
    ]
    source = FakeSource(rows)
    dest = FakeDestination(fail_indices={2})  # id=3, second batch
    sync = SyncConfig.model_validate(
        {
            "name": "inc_sync",
            "model": "ref('events')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "batch_size": 2,
                "on_error": "fail",
            },
        }
    )

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    assert result.failed > 0
    assert len(dest.calls) == 2  # second batch attempted, then break

    state = state_mgr.get_last_sync("inc_sync")
    assert state is not None
    # Reverted to exactly where this run started — not the failing batch's
    # rows (never loaded), and not even the first batch's max cursor.
    assert state.last_cursor_value == "2023-12-31"


def test_incremental_on_error_fail_with_cursor_override_does_not_corrupt_durable_state(
    tmp_path: Path,
) -> None:
    """Regression test (#1074 / Codex review on #1083, round 4): a failed
    run using --cursor-value (a one-run backfill/recovery override, per its
    own CLI help text) must not persist that override as durable state.
    Rolling back to `last_cursor_value` — which IS the override when one is
    supplied — would silently replace a recent, real watermark with
    whatever old date the operator passed for a one-off backfill test, so
    the *next* regular incremental run would re-process everything since
    then. The rollback target must be the durable watermark from before
    this run, resolved independently of the override."""
    from drt.state.manager import StateManager, SyncState

    state_mgr = StateManager(tmp_path)
    state_mgr.save_sync(
        SyncState(
            sync_name="inc_sync",
            last_run_at="2026-08-01T00:00:00",
            records_synced=100,
            status="success",
            last_cursor_value="2026-08-01",  # the real, recent watermark
        )
    )

    rows = [
        {"id": 1, "updated_at": "2020-01-01"},
        {"id": 2, "updated_at": "2020-01-02"},
    ]
    source = FakeSource(rows)
    dest = FakeDestination(fail_indices={0})  # first record fails
    sync = SyncConfig.model_validate(
        {
            "name": "inc_sync",
            "model": "ref('events')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "batch_size": 10,
                "on_error": "fail",
            },
        }
    )

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
        cursor_value_override="2020-01-01",  # a one-off historical backfill test
    )

    assert result.failed > 0

    state = state_mgr.get_last_sync("inc_sync")
    assert state is not None
    # NOT "2020-01-01" (the override) — the real watermark must survive a
    # failed backfill attempt unchanged.
    assert state.last_cursor_value == "2026-08-01"


def test_incremental_on_error_fail_tied_cursor_across_batch_boundary_not_lost(
    tmp_path: Path,
) -> None:
    """Regression test (#1074 / Codex review on #1083, round 1): if the
    batch that succeeds and the batch that fails share the same max cursor
    value (a tie straddling the batch boundary), persisting any value
    tracked during this run — even the earlier batch's — would tie the
    failed row's own cursor value, and the retry's strict `cursor >
    last_cursor_value` predicate would then silently and permanently skip
    it. Whole-run revert avoids this unconditionally: it never persists
    any value from a run that hit a fail stop, tie or not."""
    from drt.state.manager import StateManager

    rows = [
        {"id": 1, "updated_at": "2024-01-01"},
        {"id": 2, "updated_at": "2024-01-02"},  # batch 1 ends here
        {"id": 3, "updated_at": "2024-01-02"},  # batch 2 starts with the SAME value...
        {"id": 4, "updated_at": "2024-01-03"},  # ...and fails
    ]
    source = FakeSource(rows)
    dest = FakeDestination(fail_indices={2})  # id=3, second batch
    sync = SyncConfig.model_validate(
        {
            "name": "inc_sync",
            "model": "ref('events')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "batch_size": 2,
                "on_error": "fail",
            },
        }
    )
    state_mgr = StateManager(tmp_path)

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    assert result.failed > 0
    state = state_mgr.get_last_sync("inc_sync")
    assert state is not None
    # NOT "2024-01-02" — that would tie the failed row's own cursor value
    # and exclude it from every future retry under a strict `>` predicate.
    assert state.last_cursor_value is None


def test_incremental_on_error_fail_unconsumed_lower_cursor_batch_not_lost(
    tmp_path: Path,
) -> None:
    """Regression test (#1074 / Codex review on #1083, round 3): extraction
    is not guaranteed ordered by cursor_field, so a batch the engine never
    even reaches (because it already broke on an earlier failure) could
    have contained a *lower* cursor value than anything seen so far. No
    per-batch-local safety check can catch this — it would require reading
    a batch the break specifically avoids reading. Whole-run revert sidesteps
    the problem entirely: it never persists anything tracked during a run
    that hit a fail stop, so an unconsumed batch's cursor value, high or
    low, never matters."""
    from drt.state.manager import StateManager, SyncState

    state_mgr = StateManager(tmp_path)
    state_mgr.save_sync(
        SyncState(
            sync_name="inc_sync",
            last_run_at="2023-12-31T00:00:00",
            records_synced=1,
            status="success",
            last_cursor_value="2023-12-31",
        )
    )

    rows = [
        {"id": 1, "updated_at": "2024-01-10"},  # batch 1 (cursor 01-10) succeeds
        {"id": 2, "updated_at": "2024-01-20"},  # batch 2 (cursor 01-20) fails, breaks
        {"id": 3, "updated_at": "2024-01-05"},  # batch 3 — LOWER cursor, never consumed
    ]
    source = FakeSource(rows)
    dest = FakeDestination(fail_indices={1})  # id=2, second batch
    sync = SyncConfig.model_validate(
        {
            "name": "inc_sync",
            "model": "ref('events')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "batch_size": 1,
                "on_error": "fail",
            },
        }
    )

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    assert result.failed > 0
    assert len(dest.calls) == 2  # third batch never reached

    state = state_mgr.get_last_sync("inc_sync")
    assert state is not None
    # NOT "2024-01-10" (the succeeded batch's cursor) — that would exclude
    # the never-consumed, lower-cursor row (id=3) from every future retry.
    assert state.last_cursor_value == "2023-12-31"


class FakeStagedDestination:
    def __init__(self, fail: bool) -> None:
        self.staged: list[dict] = []
        self._fail = fail

    def stage(
        self, records: list[dict], config: DestinationConfig, sync_options: SyncOptions
    ) -> None:
        self.staged.extend(records)

    def finalize(self, config: DestinationConfig, sync_options: SyncOptions) -> SyncResult:
        if self._fail:
            return SyncResult(failed=len(self.staged), errors=["finalize failed"])
        return SyncResult(success=len(self.staged))


class SkippingStagedDestination(FakeStagedDestination):
    """Staged destination whose final decision excludes known rows normally."""

    def __init__(self, successful: int, skipped_no_match: int) -> None:
        super().__init__(fail=False)
        self._successful = successful
        self._skipped_no_match = skipped_no_match

    def finalize(self, config: DestinationConfig, sync_options: SyncOptions) -> SyncResult:
        assert len(self.staged) == self._successful + self._skipped_no_match
        return SyncResult(
            success=self._successful,
            skipped=self._skipped_no_match,
            skipped_no_match=self._skipped_no_match,
        )


def test_staged_finalize_preserves_partial_match_policy_skips(tmp_path: Path) -> None:
    result = run_sync(
        _make_sync(),
        FakeSource([{"id": 1}, {"id": 2}]),
        SkippingStagedDestination(successful=1, skipped_no_match=1),
        _make_profile(),
        tmp_path,
    )

    assert (result.rows_extracted, result.success, result.skipped, result.skipped_no_match) == (
        2,
        1,
        1,
        1,
    )


def test_staged_finalize_preserves_all_match_policy_skips(tmp_path: Path) -> None:
    result = run_sync(
        _make_sync(),
        FakeSource([{"id": 1}, {"id": 2}]),
        SkippingStagedDestination(successful=0, skipped_no_match=2),
        _make_profile(),
        tmp_path,
    )

    assert (result.rows_extracted, result.success, result.failed, result.skipped) == (2, 0, 0, 2)
    assert result.skipped_no_match == 2


def test_staged_salesforce_ambiguous_failure_retains_every_record_in_dlq(tmp_path: Path) -> None:
    """A best-effort Salesforce RowError must not choose one DLQ record.

    Default Bulk upserts keep a diagnostic RowError for backward compatibility
    when failed-results cannot distinguish duplicate or malformed submissions.
    Its index is deliberately not a safe source identity, so the engine must
    retain every staged record rather than omit the actual failed one.
    """
    from drt.destinations.row_errors import RowError
    from drt.engine.observer import DlqObserver
    from drt.state.dlq import DlqStore

    class AmbiguousSalesforceDestination:
        def __init__(self) -> None:
            self.staged: list[dict] = []

        def stage(
            self, records: list[dict], config: DestinationConfig, sync_options: SyncOptions
        ) -> None:
            self.staged.extend(records)

        def finalize(self, config: DestinationConfig, sync_options: SyncOptions) -> SyncResult:
            return SyncResult(
                success=len(self.staged) - 1,
                failed=1,
                row_errors=[
                    RowError(
                        batch_index=0,  # best-effort only; the real failure is unknown
                        record_preview="{}",
                        http_status=None,
                        error_message="FIELD_ERROR",
                    )
                ],
                row_error_indices_trustworthy=False,
            )

    sync = SyncConfig.model_validate(
        {
            "name": "salesforce_sync",
            "model": "ref('contacts')",
            "destination": {
                "type": "salesforce_bulk",
                "instance_url": "https://test.salesforce.com",
                "object_name": "Contact",
                "client_id_env": "SF_CLIENT_ID",
                "client_secret_env": "SF_CLIENT_SECRET",
                "username_env": "SF_USERNAME",
                "password_env": "SF_PASSWORD",
            },
            "sync": {"batch_size": 2, "on_error": "skip"},
        }
    )
    store = DlqStore(tmp_path)

    result = run_sync(
        sync,
        FakeSource([{"id": 1}, {"id": 2}]),
        AmbiguousSalesforceDestination(),
        _make_profile(),
        tmp_path,
        observer=DlqObserver(store, max_records=100),
    )

    assert (result.success, result.failed) == (1, 1)
    entries = store.read("salesforce_sync")
    assert [entry.record["id"] for entry in entries] == [1, 2]
    assert all("could not be uniquely attributed" in entry.error_message for entry in entries)


@pytest.mark.parametrize(
    ("policy", "failed_results", "expected_dlq", "expected_batch_index"),
    [
        (
            "update_only",
            "sf__Id,External_Id__c,Name,Id\n,existing,Ada,003\n",
            ["existing", "new"],
            -1,
        ),
        (
            "create_only",
            "sf__Id,External_Id__c,Name\n,new,Bea\n",
            ["existing", "new"],
            -1,
        ),
        (
            "update_only",
            "sf__Id,sf__Error,External_Id__c,Name,Id\n,FIELD_ERROR,existing,Ada,003,EXTRA\n",
            ["existing", "new"],
            -1,
        ),
        (
            "create_only",
            "sf__Id,sf__Error,External_Id__c,Name\n,FIELD_ERROR,new,Bea,EXTRA\n",
            ["existing", "new"],
            -1,
        ),
        (
            "update_only",
            "sf__Id,sf__Error,External_Id__c,Name,Id\n,FIELD_ERROR,existing,Ada,003\n",
            ["existing"],
            0,
        ),
        (
            "create_only",
            "sf__Id,sf__Error,External_Id__c,Name\n,FIELD_ERROR,new,Bea\n",
            ["new"],
            1,
        ),
    ],
)
def test_staged_salesforce_failed_results_preserve_or_pinpoint_dlq(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    policy: str,
    failed_results: str,
    expected_dlq: list[str],
    expected_batch_index: int,
) -> None:
    """Malformed strict results keep the group; valid results pinpoint one row.

    The destination must return an untrusted SyncResult instead of raising, so
    the engine can retain the whole staged group rather than losing a
    potentially failed narrowed-write row.
    """
    from drt.engine.observer import DlqObserver
    from drt.state.dlq import DlqStore

    monkeypatch.setenv("SF_CLIENT_ID", "client-id")
    monkeypatch.setenv("SF_CLIENT_SECRET", "client-secret")
    monkeypatch.setenv("SF_USERNAME", "integration@example.com")
    monkeypatch.setenv("SF_PASSWORD", "password")
    sync = SyncConfig.model_validate(
        {
            "name": "salesforce_sync",
            "model": "ref('contacts')",
            "destination": {
                "type": "salesforce_bulk",
                "instance_url": "https://test.salesforce.com",
                "object_name": "Contact",
                "operation": "upsert",
                "external_id_field": "External_Id__c",
                "poll_interval_seconds": 0,
                "client_id_env": "SF_CLIENT_ID",
                "client_secret_env": "SF_CLIENT_SECRET",
                "username_env": "SF_USERNAME",
                "password_env": "SF_PASSWORD",
            },
            "sync": {"batch_size": 2, "on_error": "skip", "match_policy": policy},
        }
    )
    source_records = [
        {"External_Id__c": "existing", "Name": "Ada"},
        {"External_Id__c": "new", "Name": "Bea"},
    ]
    client = MagicMock()

    def response(
        status_code: int, json_body: dict[str, object] | None = None, text: str = ""
    ) -> MagicMock:
        result = MagicMock()
        result.status_code = status_code
        result.text = text
        result.headers = {}
        result.json.return_value = json_body or {}
        return result

    query_results = response(200, text="Id,External_Id__c\n003,existing\n")
    query_results.headers = {"Sforce-Locator": "null"}
    client.post.side_effect = [
        response(200, {"access_token": "token"}),
        response(200, {"id": "query-1"}),
        response(200, {"id": "ingest-1"}),
    ]
    client.put.return_value = response(201)
    client.patch.return_value = response(200)
    client.get.side_effect = [
        response(200, {"state": "JobComplete", "numberRecordsProcessed": 0}),
        query_results,
        response(
            200,
            {"state": "JobComplete", "numberRecordsProcessed": 1, "numberRecordsFailed": 1},
        ),
        response(200, text=failed_results),
    ]
    store = DlqStore(tmp_path)

    with patch("drt.destinations.salesforce_bulk.httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = run_sync(
            sync,
            FakeSource(source_records),
            SalesforceBulkDestination(),
            _make_profile(),
            tmp_path,
            observer=DlqObserver(store, max_records=100),
        )

    assert (result.success, result.failed, result.skipped, result.skipped_no_match) == (0, 1, 1, 1)
    assert result.row_errors[0].batch_index == expected_batch_index
    assert [
        entry.record["External_Id__c"] for entry in store.read("salesforce_sync")
    ] == expected_dlq


def test_incremental_staged_finalize_failure_reverts_cursor(tmp_path: Path) -> None:
    """Regression test (#1074, staged path — caught in Codex review on
    #1083): the staged extraction loop has no per-batch break (stage() has
    no per-batch result to fail on), so new_cursor_value already covers
    every extracted row by the time finalize() runs once at the end. A
    failed finalize() under on_error="fail" means nothing was actually
    delivered — unlike the row-by-row destination.load() path there's no
    already-succeeded subset to narrow the rollback around — so the cursor
    must revert all the way to where the run started."""
    from drt.state.manager import StateManager, SyncState

    state_mgr = StateManager(tmp_path)
    state_mgr.save_sync(
        SyncState(
            sync_name="inc_sync",
            last_run_at="2023-12-31T00:00:00",
            records_synced=1,
            status="success",
            last_cursor_value="2023-12-31",
        )
    )

    rows = [
        {"id": 1, "updated_at": "2024-01-01"},
        {"id": 2, "updated_at": "2024-01-02"},
    ]
    source = FakeSource(rows)
    dest = FakeStagedDestination(fail=True)
    sync = SyncConfig.model_validate(
        {
            "name": "inc_sync",
            "model": "ref('events')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "batch_size": 10,
                "on_error": "fail",
            },
        }
    )

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    assert result.failed > 0
    assert len(dest.staged) == 2  # both rows staged before finalize failed

    state = state_mgr.get_last_sync("inc_sync")
    assert state is not None
    assert state.last_cursor_value == "2023-12-31"


def test_incremental_on_error_skip_still_advances_cursor(tmp_path: Path) -> None:
    """The #1074 rollback is scoped to on_error="fail" — a skip-mode sync
    with row failures must keep advancing the watermark as before, or
    every sync with any bad row would stall forever."""
    from drt.state.manager import StateManager

    rows = [
        {"id": 1, "updated_at": "2024-01-01"},
        {"id": 2, "updated_at": "2024-01-02"},
        {"id": 3, "updated_at": "2024-01-05"},
        {"id": 4, "updated_at": "2024-01-06"},
    ]
    source = FakeSource(rows)
    dest = FakeDestination(fail_indices={2})
    sync = SyncConfig.model_validate(
        {
            "name": "inc_sync",
            "model": "ref('events')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "batch_size": 2,
                "on_error": "skip",
            },
        }
    )
    state_mgr = StateManager(tmp_path)

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    assert result.failed == 1
    assert len(dest.calls) == 2  # both batches processed despite the failure

    state = state_mgr.get_last_sync("inc_sync")
    assert state is not None
    assert state.last_cursor_value == "2024-01-06"


# ---------------------------------------------------------------------------
# Cursor value stringification (#475)
# ---------------------------------------------------------------------------


class TestCursorStringification:
    """tz-aware datetimes (e.g. BigQuery TIMESTAMP) must persist as naive UTC
    so that user SQL written tz-naive doesn't re-fire the boundary row.
    """

    def test_tz_aware_datetime_normalized_to_naive_utc(self, tmp_path: Path) -> None:
        from datetime import datetime, timezone

        from drt.state.manager import StateManager

        # Simulate what BigQuery's Python client returns for a TIMESTAMP column
        tz_aware = datetime(2026, 5, 7, 12, 24, 17, tzinfo=timezone.utc)
        rows = [{"id": 1, "updated_at": tz_aware}]
        source = FakeSource(rows)
        dest = FakeDestination()
        sync = _make_incremental_sync()
        state_mgr = StateManager(tmp_path)

        run_sync(
            sync,
            source,
            dest,
            _make_profile(),
            tmp_path,
            state_manager=state_mgr,
            observer=StatePersistingObserver(state_mgr, None),
        )

        state = state_mgr.get_last_sync("inc_sync")
        assert state is not None
        # No "+00:00" suffix — the persisted form should round-trip through
        # naive TIMESTAMP() literals in user SQL.
        assert state.last_cursor_value is not None
        assert "+00:00" not in state.last_cursor_value
        assert state.last_cursor_value == "2026-05-07 12:24:17"

    def test_tz_aware_non_utc_normalized_to_utc_then_naive(self, tmp_path: Path) -> None:
        """JST 21:24 → UTC 12:24 (naive) — preserves the instant."""
        from datetime import datetime, timedelta, timezone

        from drt.state.manager import StateManager

        jst = timezone(timedelta(hours=9))
        tz_aware = datetime(2026, 5, 7, 21, 24, 17, tzinfo=jst)
        rows = [{"id": 1, "updated_at": tz_aware}]
        source = FakeSource(rows)
        dest = FakeDestination()
        sync = _make_incremental_sync()
        state_mgr = StateManager(tmp_path)

        run_sync(
            sync,
            source,
            dest,
            _make_profile(),
            tmp_path,
            state_manager=state_mgr,
            observer=StatePersistingObserver(state_mgr, None),
        )

        state = state_mgr.get_last_sync("inc_sync")
        assert state is not None
        assert state.last_cursor_value == "2026-05-07 12:24:17"

    def test_naive_datetime_preserved_unchanged(self, tmp_path: Path) -> None:
        """Naive datetimes were already correct — must not be touched."""
        from datetime import datetime

        from drt.state.manager import StateManager

        naive = datetime(2026, 5, 7, 12, 24, 17)
        rows = [{"id": 1, "updated_at": naive}]
        source = FakeSource(rows)
        dest = FakeDestination()
        sync = _make_incremental_sync()
        state_mgr = StateManager(tmp_path)

        run_sync(
            sync,
            source,
            dest,
            _make_profile(),
            tmp_path,
            state_manager=state_mgr,
            observer=StatePersistingObserver(state_mgr, None),
        )

        state = state_mgr.get_last_sync("inc_sync")
        assert state is not None
        assert state.last_cursor_value == "2026-05-07 12:24:17"

    def test_string_cursor_unchanged(self, tmp_path: Path) -> None:
        """String cursors (e.g. ISO date strings) pass through str() unchanged."""
        from drt.state.manager import StateManager

        rows = [
            {"id": 1, "updated_at": "2026-05-07"},
            {"id": 2, "updated_at": "2026-05-09"},
        ]
        source = FakeSource(rows)
        dest = FakeDestination()
        sync = _make_incremental_sync()
        state_mgr = StateManager(tmp_path)

        run_sync(
            sync,
            source,
            dest,
            _make_profile(),
            tmp_path,
            state_manager=state_mgr,
            observer=StatePersistingObserver(state_mgr, None),
        )

        state = state_mgr.get_last_sync("inc_sync")
        assert state is not None
        assert state.last_cursor_value == "2026-05-09"

    def test_numeric_cursor_unchanged(self, tmp_path: Path) -> None:
        """Numeric cursors (epoch seconds, auto-incrementing IDs) unchanged."""
        from drt.state.manager import StateManager

        rows = [{"id": 1, "updated_at": 1746619457}]
        source = FakeSource(rows)
        dest = FakeDestination()
        sync = _make_incremental_sync()
        state_mgr = StateManager(tmp_path)

        run_sync(
            sync,
            source,
            dest,
            _make_profile(),
            tmp_path,
            state_manager=state_mgr,
            observer=StatePersistingObserver(state_mgr, None),
        )

        state = state_mgr.get_last_sync("inc_sync")
        assert state is not None
        assert state.last_cursor_value == "1746619457"


def test_incremental_uses_saved_cursor(tmp_path: Path) -> None:
    from drt.state.manager import StateManager, SyncState

    state_mgr = StateManager(tmp_path)
    state_mgr.save_sync(
        SyncState(
            sync_name="inc_sync",
            last_run_at="2024-01-01T00:00:00",
            records_synced=5,
            status="success",
            last_cursor_value="2024-01-01",
        )
    )

    captured_queries: list[str] = []

    class CapturingSource:
        def extract(
            self, query: str, config: object, *, query_tags: dict[str, str] | None = None
        ) -> list[dict]:
            captured_queries.append(query)
            return []

        def test_connection(self, config: object) -> bool:
            return True

    dest = FakeDestination()
    sync = _make_incremental_sync()

    run_sync(
        sync,
        CapturingSource(),
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    assert len(captured_queries) == 1
    assert "WHERE updated_at > '2024-01-01'" in captured_queries[0]


def test_watermark_storage_used_when_configured(tmp_path: Path) -> None:
    """When watermark config is set, engine uses WatermarkStorage."""
    from drt.state.watermark import LocalWatermarkStorage

    wm_storage = LocalWatermarkStorage(tmp_path)
    wm_storage.save("wm_sync", "2024-01-01")

    captured_queries: list[str] = []

    class CapturingSource:
        def extract(
            self, query: str, config: object, *, query_tags: dict[str, str] | None = None
        ) -> list[dict]:
            captured_queries.append(query)
            return [{"id": 1, "ts": "2024-01-05"}]

        def test_connection(self, config: object) -> bool:
            return True

    sync = SyncConfig.model_validate(
        {
            "name": "wm_sync",
            "model": "SELECT * FROM events WHERE ts >= '{{ cursor_value }}'",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "ts",
                "watermark": {"storage": "local"},
            },
        }
    )
    dest = FakeDestination()
    result = run_sync(
        sync,
        CapturingSource(),
        dest,
        _make_profile(),
        tmp_path,
        watermark_storage=wm_storage,
        observer=StatePersistingObserver(None, wm_storage),
    )

    assert result.success == 1
    assert "2024-01-01" in captured_queries[0]
    # Watermark should be updated
    assert wm_storage.get("wm_sync") == "2024-01-05"


def test_exact_replay_updates_run_state_without_using_transformed_cursor(tmp_path: Path) -> None:
    from drt.cli._apply_flow import _exact_replay_sync
    from drt.state.manager import StateManager, SyncState
    from drt.state.watermark import LocalWatermarkStorage

    state = StateManager(tmp_path)
    state.save_sync(
        SyncState(
            sync_name="exact_incremental",
            last_run_at="before",
            records_synced=7,
            status="success",
            last_cursor_value="2026-10-20",
        )
    )
    watermark = LocalWatermarkStorage(tmp_path)
    watermark.save("exact_incremental", "2026-10-20")
    sync = SyncConfig.model_validate(
        {
            "name": "exact_incremental",
            "model": "SELECT * FROM events",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "source_cursor",
                "field_mappings": {"source_cursor": "delivered_cursor"},
                "mask": {"delivered_cursor": "redact"},
            },
        }
    )
    replay_sync = _exact_replay_sync(sync)
    destination = FakeDestination()

    result = run_sync(
        replay_sync,
        FakeSource([{"id": 1, "delivered_cursor": "[REDACTED]"}]),
        destination,
        _make_profile(),
        tmp_path,
        state_manager=state,
        watermark_storage=watermark,
        observer=StatePersistingObserver(state, watermark),
        exact=True,
    )

    assert result.cursor_value_used is None
    assert destination.calls == [[{"id": 1, "delivered_cursor": "[REDACTED]"}]]
    saved = state.get_last_sync("exact_incremental")
    assert saved is not None
    assert saved.last_run_at != "before"
    assert saved.records_synced == 1
    assert saved.status == "success"
    assert saved.last_cursor_value == "2026-10-20"
    assert watermark.get("exact_incremental") == "2026-10-20"


# ---------------------------------------------------------------------------
# rows_extracted tracking (#342)
# ---------------------------------------------------------------------------


def test_rows_extracted_counts_source_rows(tmp_path: Path) -> None:
    rows = [{"id": i} for i in range(5)]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_sync()

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)
    assert result.rows_extracted == 5


def test_rows_extracted_with_failures(tmp_path: Path) -> None:
    rows = [{"id": i} for i in range(5)]
    source = FakeSource(rows)
    dest = FakeDestination(fail_indices={0, 2})
    sync = _make_sync(on_error="skip")

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)
    assert result.rows_extracted == 5
    assert result.success == 3
    assert result.failed == 2


def test_rows_extracted_zero_rows(tmp_path: Path) -> None:
    source = FakeSource([])
    dest = FakeDestination()
    sync = _make_sync()

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)
    assert result.rows_extracted == 0
    assert result.success == 0


def test_rows_extracted_dry_run(tmp_path: Path) -> None:
    rows = [{"id": i} for i in range(3)]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_sync()

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        dry_run=True,
    )
    assert result.rows_extracted == 3


# ---------------------------------------------------------------------------
# destination_lookup integration (#345)
# ---------------------------------------------------------------------------


def _make_lookup_sync() -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "lookup_sync",
            "model": "ref('child_table')",
            "destination": {
                "type": "mysql",
                "host": "localhost",
                "dbname": "testdb",
                "table": "child_table",
                "upsert_key": ["parent_id", "code"],
                "lookups": {
                    "parent_id": {
                        "table": "parent_table",
                        "match": {"user_id": "user_id"},
                        "select": "id",
                        "on_miss": "skip",
                    },
                },
            },
            "sync": {"batch_size": 10},
        }
    )


@patch(
    "drt.engine.sync.build_lookup_map",
    return_value={("u1",): 10, ("u2",): 20},
)
def test_run_sync_with_lookup_all_match(
    mock_build: MagicMock,
    tmp_path: Path,
) -> None:
    rows = [
        {"user_id": "u1", "code": "a"},
        {"user_id": "u2", "code": "b"},
    ]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_lookup_sync()

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert result.rows_extracted == 2
    assert result.success == 2
    assert result.skipped == 0
    # Verify lookup values were injected
    loaded = dest.calls[0]
    assert loaded[0]["parent_id"] == 10
    assert loaded[1]["parent_id"] == 20


@patch(
    "drt.engine.sync.build_lookup_map",
    return_value={("u1",): 10},
)
def test_run_sync_with_lookup_skip_miss(
    mock_build: MagicMock,
    tmp_path: Path,
) -> None:
    rows = [
        {"user_id": "u1", "code": "a"},
        {"user_id": "unknown", "code": "b"},
    ]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_lookup_sync()

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert result.rows_extracted == 2
    assert result.success == 1
    assert result.skipped == 1
    assert len(result.row_errors) == 1


@patch(
    "drt.engine.sync.build_lookup_map",
    return_value={("u1",): 10, ("u2",): 20},
)
def test_run_sync_with_lookup_dry_run(
    mock_build: MagicMock,
    tmp_path: Path,
) -> None:
    rows = [{"user_id": "u1", "code": "a"}]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_lookup_sync()

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        dry_run=True,
    )

    assert result.rows_extracted == 1
    assert result.success == 1
    assert dest.calls == []  # destination never called


def _make_incremental_lookup_sync() -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "lookup_sync",
            "model": "ref('child_table')",
            "destination": {
                "type": "mysql",
                "host": "localhost",
                "dbname": "testdb",
                "table": "child_table",
                "upsert_key": ["parent_id", "code"],
                "lookups": {
                    "parent_id": {
                        "table": "parent_table",
                        "match": {"user_id": "user_id"},
                        "select": "id",
                        "on_miss": "fail",
                    },
                },
            },
            "sync": {
                "batch_size": 10,
                "mode": "incremental",
                "cursor_field": "updated_at",
                "on_error": "fail",
            },
        }
    )


@patch(
    "drt.engine.sync.build_lookup_map",
    return_value={("u1",): 10, ("u3",): 30},
)
def test_run_sync_fatal_lookup_miss_reverts_cursor(
    mock_build: MagicMock,
    tmp_path: Path,
) -> None:
    """Regression test (#1084 / #1074, Codex review on #1083): a fatal
    lookup miss (on_miss: fail) under on_error: fail must stop the run and
    revert the cursor, not just skip the batch. Cursor tracking runs over
    the whole raw batch *before* lookups — so without this fix, the u3 row
    (cursor 13, never even attempted because apply_lookups() stopped at
    the u2 miss) would have its cursor persisted anyway once the
    surviving u1 prefix loads cleanly, permanently excluding it."""
    from drt.state.manager import StateManager

    rows = [
        {"user_id": "u1", "code": "a", "updated_at": "11"},
        {"user_id": "u2", "code": "b", "updated_at": "12"},  # misses the lookup, fatal
        {"user_id": "u3", "code": "c", "updated_at": "13"},  # never even attempted
    ]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_incremental_lookup_sync()
    state_mgr = StateManager(tmp_path)

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    assert result.failed > 0
    # Only the pre-miss prefix (u1) ever reached the destination.
    assert len(dest.calls) == 1
    assert dest.calls[0][0]["code"] == "a"

    state = state_mgr.get_last_sync("lookup_sync")
    assert state is not None
    # NOT "13" — reverted to before this (first) run started.
    assert state.last_cursor_value is None


@patch(
    "drt.engine.sync.build_lookup_map",
    return_value={("u1",): 10, ("u3",): 30},
)
def test_run_sync_fatal_lookup_miss_in_later_batch_reverts_to_run_start(
    mock_build: MagicMock,
    tmp_path: Path,
) -> None:
    """Same as test_run_sync_fatal_lookup_miss_reverts_cursor, but with the
    fatal miss in the SECOND batch (batch_size=1) after a first batch that
    loaded cleanly on its own. The revert must land on the durable cursor
    from before this run started — not on the first batch's own (higher)
    max cursor, matching the whole-run-revert design #1074/#1083 settled
    on for the destination.load() fatal path."""
    from drt.state.manager import StateManager, SyncState

    state_mgr = StateManager(tmp_path)
    state_mgr.save_sync(
        SyncState(
            sync_name="lookup_sync",
            last_run_at="2023-12-31T00:00:00",
            records_synced=1,
            status="success",
            last_cursor_value="10",
        )
    )

    rows = [
        {"user_id": "u1", "code": "a", "updated_at": "11"},  # batch 1: loads cleanly
        {"user_id": "u2", "code": "b", "updated_at": "12"},  # batch 2: fatal miss
        {"user_id": "u3", "code": "c", "updated_at": "13"},  # never even attempted
    ]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_incremental_lookup_sync()
    sync.sync.batch_size = 1

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    assert result.failed > 0
    # Batch 1 (u1) loaded; batch 2's fatal miss stopped the run before any
    # further destination call.
    assert len(dest.calls) == 1
    assert dest.calls[0][0]["code"] == "a"

    state = state_mgr.get_last_sync("lookup_sync")
    assert state is not None
    # NOT "11" (batch 1's own max) and NOT "13" — reverted all the way to
    # the run's start.
    assert state.last_cursor_value == "10"


def test_full_sync_no_cursor_saved(tmp_path: Path) -> None:
    from drt.state.manager import StateManager

    rows = [{"id": 1, "updated_at": "2024-01-01"}]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_sync()  # mode=full, no cursor_field
    state_mgr = StateManager(tmp_path)

    run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    state = state_mgr.get_last_sync("test_sync")
    assert state is not None
    assert state.last_cursor_value is None


# ---------------------------------------------------------------------------
# watermark default_value (#390) & observability (#391)
# ---------------------------------------------------------------------------


def _make_incremental_template_sync(
    *,
    default_value: str | None = None,
) -> SyncConfig:
    """Incremental sync using {{ cursor_value }} template."""
    watermark: dict = {"storage": "local"}
    if default_value is not None:
        watermark["default_value"] = default_value
    return SyncConfig.model_validate(
        {
            "name": "tmpl_sync",
            "model": "SELECT * FROM events WHERE ts >= '{{ cursor_value }}'",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "ts",
                "watermark": watermark,
            },
        }
    )


def test_incremental_first_run_raises_without_default(tmp_path: Path) -> None:
    """Cursor template + no watermark + no default_value → ValueError."""
    from drt.state.watermark import LocalWatermarkStorage

    source = FakeSource([])
    dest = FakeDestination()
    sync = _make_incremental_template_sync()
    wm_storage = LocalWatermarkStorage(tmp_path)

    with pytest.raises(ValueError, match="no cursor value provided"):
        run_sync(
            sync,
            source,
            dest,
            _make_profile(),
            tmp_path,
            watermark_storage=wm_storage,
        )


def test_incremental_first_run_uses_default_value(tmp_path: Path) -> None:
    """Cursor template + no watermark + default_value → uses default."""
    from drt.state.watermark import LocalWatermarkStorage

    captured_queries: list[str] = []

    class CapturingSource:
        def extract(
            self, query: str, config: object, *, query_tags: dict[str, str] | None = None
        ) -> list[dict]:
            captured_queries.append(query)
            return [{"id": 1, "ts": "2026-05-01"}]

        def test_connection(self, config: object) -> bool:
            return True

    sync = _make_incremental_template_sync(default_value="2026-04-20 00:00:00")
    wm_storage = LocalWatermarkStorage(tmp_path)
    dest = FakeDestination()

    result = run_sync(
        sync,
        CapturingSource(),
        dest,
        _make_profile(),
        tmp_path,
        watermark_storage=wm_storage,
    )

    assert result.success == 1
    assert "2026-04-20 00:00:00" in captured_queries[0]
    assert result.watermark_source == "default_value"
    assert result.cursor_value_used == "2026-04-20 00:00:00"


def test_cursor_value_override_takes_priority(tmp_path: Path) -> None:
    """--cursor-value overrides stored watermark."""
    from drt.state.watermark import LocalWatermarkStorage

    wm_storage = LocalWatermarkStorage(tmp_path)
    wm_storage.save("tmpl_sync", "2026-01-01")

    captured_queries: list[str] = []

    class CapturingSource:
        def extract(
            self, query: str, config: object, *, query_tags: dict[str, str] | None = None
        ) -> list[dict]:
            captured_queries.append(query)
            return []

        def test_connection(self, config: object) -> bool:
            return True

    sync = _make_incremental_template_sync()
    dest = FakeDestination()

    result = run_sync(
        sync,
        CapturingSource(),
        dest,
        _make_profile(),
        tmp_path,
        watermark_storage=wm_storage,
        cursor_value_override="2026-03-15",
    )

    assert "2026-03-15" in captured_queries[0]
    assert "2026-01-01" not in captured_queries[0]
    assert result.watermark_source == "cli_override"
    assert result.cursor_value_used == "2026-03-15"


def test_watermark_source_storage(tmp_path: Path) -> None:
    """Normal incremental with stored watermark → source='storage'."""
    from drt.state.watermark import LocalWatermarkStorage

    wm_storage = LocalWatermarkStorage(tmp_path)
    wm_storage.save("tmpl_sync", "2026-04-01")

    source = FakeSource([])
    dest = FakeDestination()
    sync = _make_incremental_template_sync()

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        watermark_storage=wm_storage,
    )

    assert result.watermark_source == "storage"
    assert result.cursor_value_used == "2026-04-01"


def test_auto_injection_first_run_no_error(tmp_path: Path) -> None:
    """Auto-injection (no cursor template) + first run → full extract, no error."""
    source = FakeSource([{"id": 1, "updated_at": "2024-01-01"}])
    dest = FakeDestination()
    sync = _make_incremental_sync()  # uses ref('events'), no template

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert result.success == 1
    assert result.watermark_source is None


# ---------------------------------------------------------------------------
# Alert dispatch integration
# ---------------------------------------------------------------------------


class _AlertingDestination:
    """Destination that returns a configurable SyncResult or raises."""

    def __init__(
        self,
        result: SyncResult | None = None,
        raise_exc: BaseException | None = None,
    ) -> None:
        self._result = result
        self._raise = raise_exc

    def load(
        self,
        records: list[dict],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        if self._raise is not None:
            raise self._raise
        assert self._result is not None
        return self._result


def _make_sync_with_alerts() -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "alerting_sync",
            "model": "ref('table')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {"batch_size": 10, "on_error": "skip"},
            "alerts": {"on_failure": [{"type": "slack", "webhook_url": "https://hooks.example/x"}]},
        }
    )


class TestEngineAlertDispatch:
    @patch("drt.alerts.dispatch_alerts")
    def test_alerts_fired_when_failed_count_positive(
        self, mock_dispatch: MagicMock, tmp_path: Path
    ) -> None:
        rows = [{"id": i} for i in range(3)]
        source = FakeSource(rows)
        result = SyncResult()
        result.success = 1
        result.failed = 2
        result.errors = ["downstream 500"]
        dest = _AlertingDestination(result=result)
        sync = _make_sync_with_alerts()

        run_sync(sync, source, dest, _make_profile(), tmp_path)

        assert mock_dispatch.called
        args, kwargs = mock_dispatch.call_args
        # Signature: dispatch_alerts(alerts, event, context)
        event = args[1] if len(args) > 1 else kwargs.get("event")
        assert event == "on_failure"

    @patch("drt.alerts.dispatch_alerts")
    def test_alerts_fired_on_exception_then_reraised(
        self, mock_dispatch: MagicMock, tmp_path: Path
    ) -> None:
        rows = [{"id": 1}]
        source = FakeSource(rows)
        dest = _AlertingDestination(raise_exc=RuntimeError("boom"))
        sync = _make_sync_with_alerts()

        with pytest.raises(RuntimeError, match="boom"):
            run_sync(sync, source, dest, _make_profile(), tmp_path)

        assert mock_dispatch.called
        args, kwargs = mock_dispatch.call_args
        event = args[1] if len(args) > 1 else kwargs.get("event")
        assert event == "on_failure"

    @patch("drt.alerts.dispatch_alerts")
    def test_alerts_not_fired_on_success(self, mock_dispatch: MagicMock, tmp_path: Path) -> None:
        rows = [{"id": i} for i in range(10)]
        source = FakeSource(rows)
        result = SyncResult()
        result.success = 10
        result.failed = 0
        dest = _AlertingDestination(result=result)
        sync = _make_sync_with_alerts()

        run_sync(sync, source, dest, _make_profile(), tmp_path)

        assert not mock_dispatch.called

    @patch("drt.alerts.dispatch_alerts")
    def test_alerts_not_fired_on_dry_run(self, mock_dispatch: MagicMock, tmp_path: Path) -> None:
        rows = [{"id": i} for i in range(3)]
        source = FakeSource(rows)
        # Result irrelevant — dry_run skips destination entirely.
        dest = _AlertingDestination(result=SyncResult())
        sync = _make_sync_with_alerts()

        run_sync(sync, source, dest, _make_profile(), tmp_path, dry_run=True)

        assert not mock_dispatch.called


import threading  # noqa: E402  — keep near the test classes that use it

# ---------------------------------------------------------------------------
# finalize_sync() duck-typed hook (#338)
# ---------------------------------------------------------------------------


class FakeDestinationWithFinalize:
    """Non-staged destination that also implements duck-typed finalize_sync()."""

    def __init__(self, finalize_result: SyncResult | None = None) -> None:
        self.calls: list[list[dict]] = []
        self.finalize_called = False
        self.finalize_args: tuple[DestinationConfig, SyncOptions] | None = None
        self._finalize_result = finalize_result if finalize_result is not None else SyncResult()

    def load(
        self,
        records: list[dict],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        self.calls.append(records)
        result = SyncResult()
        result.success = len(records)
        return result

    def finalize_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        self.finalize_called = True
        self.finalize_args = (config, sync_options)
        return self._finalize_result


def test_finalize_sync_called_when_destination_has_it(tmp_path: Path) -> None:
    """Engine should call finalize_sync() if the destination implements it."""
    rows = [{"id": i} for i in range(3)]
    source = FakeSource(rows)
    dest = FakeDestinationWithFinalize()
    sync = _make_sync(batch_size=10)

    run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert dest.finalize_called is True
    assert dest.finalize_args is not None


def test_finalize_sync_absent_does_not_crash(tmp_path: Path) -> None:
    """Engine should not crash when destination has no finalize_sync attr."""
    rows = [{"id": i} for i in range(3)]
    source = FakeSource(rows)
    dest = FakeDestination()  # has only load(), no finalize_sync
    sync = _make_sync(batch_size=10)

    # Must not raise AttributeError
    result = run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert result.success == 3
    assert not hasattr(dest, "finalize_called")


def test_finalize_sync_result_accumulated_into_total(tmp_path: Path) -> None:
    """finalize_sync's SyncResult should be merged into total_result."""
    rows = [{"id": i} for i in range(2)]
    source = FakeSource(rows)
    finalize_result = SyncResult(success=5, failed=1, errors=["finalize warn"])
    dest = FakeDestinationWithFinalize(finalize_result=finalize_result)
    sync = _make_sync(batch_size=10)

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)

    # load() reported 2 success; finalize_sync adds 5 success + 1 failed.
    assert result.success == 2 + 5
    assert result.failed == 1
    assert "finalize warn" in result.errors


def test_finalize_sync_skipped_on_dry_run(tmp_path: Path) -> None:
    """finalize_sync must NOT be called during dry_run (no side effects)."""
    rows = [{"id": i} for i in range(2)]
    source = FakeSource(rows)
    dest = FakeDestinationWithFinalize()
    sync = _make_sync(batch_size=10)

    run_sync(sync, source, dest, _make_profile(), tmp_path, dry_run=True)

    assert dest.finalize_called is False


class _GuardingFinalizeDestination(FakeDestination):
    def __init__(
        self,
        deletes: int = 2,
        *,
        fail_after_guard: bool = False,
        reject_guard_metadata: bool = False,
    ) -> None:
        super().__init__()
        self.deletes = deletes
        self.fail_after_guard = fail_after_guard
        self.reject_guard_metadata = reject_guard_metadata

    def finalize_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        from drt.engine.guards import enforce_delete_guards

        trips = enforce_delete_guards(
            sync_options.guards,
            deletes=self.deletes,
            baseline=3,
            force=sync_options._force_guards,
            reviewed_deletes=sync_options._reviewed_guard_deletes,
            reviewed_baseline=sync_options._reviewed_guard_baseline,
            reviewed_guards=sync_options._reviewed_forced_guards,
        )
        sync_options._forced_guard_trips.extend(trips)
        if self.reject_guard_metadata:

            class NoMetadataError(RuntimeError):
                def __setattr__(self, name: str, value: object) -> None:
                    if name == "_drt_guards":
                        raise TypeError("metadata rejected")
                    super().__setattr__(name, value)

            raise NoMetadataError("post-commit cleanup failed")
        if self.fail_after_guard:
            raise RuntimeError("post-commit cleanup failed")
        return SyncResult()


def _runtime_guard_sync() -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "guarded",
            "model": "ref('table')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "id",
                "guards": {"max_deletes": 1},
            },
        }
    )


def test_finalize_guard_failure_is_history_failure_and_does_not_advance_state(
    tmp_path: Path,
) -> None:
    from drt.engine.guards import GuardTripped
    from drt.state.history import HistoryManager
    from drt.state.manager import StateManager

    sync = _runtime_guard_sync()
    state = StateManager(tmp_path)
    history = HistoryManager(tmp_path)

    with pytest.raises(GuardTripped, match="max_deletes"):
        run_sync(
            sync,
            FakeSource([{"id": 2}]),
            _GuardingFinalizeDestination(),
            _make_profile(),
            tmp_path,
            state_manager=state,
            history_manager=history,
            observer=StatePersistingObserver(state, None),
        )

    assert state.get_last_sync(sync.name) is None
    entry = history.read(sync.name)[0]
    assert entry.status == "failed"
    assert entry.guards is not None
    assert entry.guards["forced"] is False
    assert entry.guards["tripped"][0]["guard"] == "max_deletes"
    assert "max_deletes" in entry.errors[0]


def test_force_guards_reaches_finalize_and_is_recorded_in_result_and_history(
    tmp_path: Path,
) -> None:
    from drt.state.history import HistoryManager

    sync = _runtime_guard_sync()
    history = HistoryManager(tmp_path)

    result = run_sync(
        sync,
        FakeSource([{"id": 2}]),
        _GuardingFinalizeDestination(),
        _make_profile(),
        tmp_path,
        history_manager=history,
        force_guards=True,
    )

    assert result.guards is not None
    assert result.guards["forced"] is True
    assert result.guards["tripped"][0]["guard"] == "max_deletes"
    assert history.read(sync.name)[0].guards == result.guards


def test_reviewed_force_refuses_a_larger_late_runtime_trip(tmp_path: Path) -> None:
    from drt.engine.guards import GuardTripped

    sync = _runtime_guard_sync()
    with pytest.raises(GuardTripped, match="Re-run `drt plan`") as raised:
        run_sync(
            sync,
            FakeSource([{"id": 2}]),
            _GuardingFinalizeDestination(deletes=3),
            _make_profile(),
            tmp_path,
            force_guards=True,
            reviewed_forced_guards={"max_deletes"},
            reviewed_guard_deletes=2,
            reviewed_guard_baseline=3,
        )

    assert raised.value.trips[0].observed == 3


def test_forced_trip_reaches_history_and_exception_when_cleanup_fails(tmp_path: Path) -> None:
    from drt.state.history import HistoryManager

    sync = _runtime_guard_sync()
    history = HistoryManager(tmp_path)
    with pytest.raises(RuntimeError, match="post-commit cleanup failed") as raised:
        run_sync(
            sync,
            FakeSource([{"id": 2}]),
            _GuardingFinalizeDestination(fail_after_guard=True),
            _make_profile(),
            tmp_path,
            history_manager=history,
            force_guards=True,
        )

    outcome = getattr(raised.value, "_drt_guards")
    assert outcome["forced"] is True
    assert outcome["tripped"][0]["guard"] == "max_deletes"
    assert history.read(sync.name)[0].guards == outcome


def test_cleanup_error_that_rejects_metadata_is_not_masked(tmp_path: Path) -> None:
    sync = _runtime_guard_sync()

    with pytest.raises(RuntimeError, match="post-commit cleanup failed"):
        run_sync(
            sync,
            FakeSource([{"id": 2}]),
            _GuardingFinalizeDestination(reject_guard_metadata=True),
            _make_profile(),
            tmp_path,
            force_guards=True,
        )


# ---------------------------------------------------------------------------
# reset_write_state() — guaranteed write-state reset on every exit path (#1145)
# ---------------------------------------------------------------------------


class FakeDestinationWithResetWriteState:
    """Non-staged destination that also implements duck-typed
    reset_write_state() -- deliberately a SEPARATE hook from finalize_sync
    (see FakeDestinationWithFinalize above), since it must be safe to call
    unconditionally, including when the batch loop never completes."""

    def __init__(self) -> None:
        self.calls: list[list[dict]] = []
        self.reset_call_count = 0
        self.reset_args: tuple[DestinationConfig, SyncOptions] | None = None

    def load(
        self,
        records: list[dict],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        self.calls.append(records)
        result = SyncResult()
        result.success = len(records)
        return result

    def reset_write_state(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        self.reset_call_count += 1
        self.reset_args = (config, sync_options)


class _RaisingAfterNSource:
    """Yields the first ``n`` rows, then raises -- simulates a dropped
    source connection mid-extraction (#1145). ``n=0`` raises before any
    batch is ever assembled."""

    def __init__(self, rows: list[dict], n: int) -> None:
        self._rows = rows
        self._n = n

    def extract(
        self, query: str, config: ProfileConfig, *, query_tags: dict[str, str] | None = None
    ) -> Iterator[dict]:
        for i, row in enumerate(self._rows):
            if i >= self._n:
                raise RuntimeError("source connection dropped")
            yield row

    def test_connection(self, config: ProfileConfig) -> bool:
        return True


def test_reset_write_state_called_on_success(tmp_path: Path) -> None:
    """Engine should call reset_write_state() if the destination implements
    it, on a normal, non-exception completion."""
    rows = [{"id": i} for i in range(3)]
    source = FakeSource(rows)
    dest = FakeDestinationWithResetWriteState()
    sync = _make_sync(batch_size=10)

    run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert dest.reset_call_count == 1
    assert dest.reset_args is not None


def test_reset_write_state_absent_does_not_crash(tmp_path: Path) -> None:
    """Engine should not crash when destination has no reset_write_state
    attr -- same contract as the finalize_sync absent-hook test above."""
    rows = [{"id": i} for i in range(3)]
    source = FakeSource(rows)
    dest = FakeDestination()  # has only load(), no reset_write_state
    sync = _make_sync(batch_size=10)

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert result.success == 3
    assert not hasattr(dest, "reset_call_count")


def test_reset_write_state_skipped_on_dry_run(tmp_path: Path) -> None:
    """A dry run never calls destination.load(), so there's no write-state
    to reset -- same gating as every sibling block in run_sync()'s outer
    finally."""
    rows = [{"id": i} for i in range(2)]
    source = FakeSource(rows)
    dest = FakeDestinationWithResetWriteState()
    sync = _make_sync(batch_size=10)

    run_sync(sync, source, dest, _make_profile(), tmp_path, dry_run=True)

    assert dest.reset_call_count == 0


def test_reset_write_state_called_when_source_raises_after_first_batch(tmp_path: Path) -> None:
    """The core #1145 guarantee: reset_write_state() must still fire even
    when the source raises mid-extraction, after at least one batch was
    already loaded -- unlike finalize_sync(), which the batch loop's own
    try/finally does NOT guarantee on this path (see FakeDestinationWithFinalize's
    tests above, none of which cover an exception)."""
    rows = [{"id": i} for i in range(5)]
    source = _RaisingAfterNSource(rows, n=3)
    dest = FakeDestinationWithResetWriteState()
    sync = _make_sync(batch_size=3)

    with pytest.raises(RuntimeError, match="source connection dropped"):
        run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert dest.calls == [[{"id": 0}, {"id": 1}, {"id": 2}]]
    assert dest.reset_call_count == 1


def test_reset_write_state_called_when_source_raises_before_any_batch(tmp_path: Path) -> None:
    """Even a source that raises on its very first ``next()`` -- zero
    batches ever reached, destination.load() never called -- must still
    get its write-state reset called safely (there's nothing to reset, but
    the hook must not assume load() ran first)."""
    source = _RaisingAfterNSource([{"id": 0}], n=0)
    dest = FakeDestinationWithResetWriteState()
    sync = _make_sync(batch_size=10)

    with pytest.raises(RuntimeError, match="source connection dropped"):
        run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert dest.calls == []
    assert dest.reset_call_count == 1


# ---------------------------------------------------------------------------
# Graceful shutdown via stop_event (#279)
# ---------------------------------------------------------------------------


class _StopAfterBatchDestination:
    """FakeDestination that sets stop_event after the Nth load() completes."""

    def __init__(self, stop_after_batch: int, stop_event: threading.Event) -> None:
        self.calls: list[list[dict]] = []
        self._stop_after = stop_after_batch
        self._event = stop_event

    def load(
        self,
        records: list[dict],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        self.calls.append(records)
        result = SyncResult()
        result.success = len(records)
        if len(self.calls) >= self._stop_after:
            self._event.set()
        return result


class TestGracefulShutdown:
    def test_stop_event_set_before_first_batch_no_loads(self, tmp_path: Path) -> None:
        rows = [{"id": i} for i in range(10)]
        source = FakeSource(rows)
        dest = FakeDestination()
        sync = _make_sync(batch_size=3)
        stop_event = threading.Event()
        stop_event.set()  # already cancelled

        result = run_sync(sync, source, dest, _make_profile(), tmp_path, stop_event=stop_event)

        assert dest.calls == []  # no batches loaded
        assert result.interrupted is True
        assert result.success == 0

    def test_stop_event_set_mid_sync_finishes_current_batch(self, tmp_path: Path) -> None:
        rows = [{"id": i} for i in range(15)]
        source = FakeSource(rows)
        stop_event = threading.Event()
        # Set stop after batch 1 completes — batch 2 should NOT run
        dest = _StopAfterBatchDestination(stop_after_batch=1, stop_event=stop_event)
        sync = _make_sync(batch_size=5)

        result = run_sync(sync, source, dest, _make_profile(), tmp_path, stop_event=stop_event)

        assert len(dest.calls) == 1  # only batch 1 processed
        assert result.success == 5
        assert result.interrupted is True

    def test_interrupted_unordered_source_loses_no_rows(self, tmp_path: Path) -> None:
        """The unread rows hold lower cursors than the batch already delivered."""
        from drt.state.manager import StateManager

        class _CursorSource:
            def __init__(self) -> None:
                self.floor = 0

            def extract(
                self, query: str, config: ProfileConfig, **_kwargs: object
            ) -> Iterator[dict]:
                for cursor in (3, 1, 2):
                    if cursor > self.floor:
                        yield {"id": cursor, "updated_at": cursor}

            def test_connection(self, config: ProfileConfig) -> bool:
                return True

        sync = _make_sync(batch_size=1)
        sync = sync.model_copy(
            update={
                "sync": sync.sync.model_copy(
                    update={"mode": "incremental", "cursor_field": "updated_at"}
                )
            }
        )
        state = StateManager(tmp_path)
        source = _CursorSource()
        stop_event = threading.Event()
        delivered: list[int] = []

        for dest in (_StopAfterBatchDestination(1, stop_event), FakeDestination()):
            saved = state.get_last_sync(sync.name)
            source.floor = int((saved and saved.last_cursor_value) or 0)
            run_sync(
                sync,
                source,
                dest,
                _make_profile(),
                tmp_path,
                state_manager=state,
                observer=StatePersistingObserver(state, None),
                stop_event=stop_event,
            )
            delivered += [row["id"] for call in dest.calls for row in call]
            stop_event.clear()

        assert set(delivered) == {1, 2, 3}
        saved = state.get_last_sync(sync.name)
        assert saved is not None and saved.last_cursor_value == "3"

    def test_stop_event_none_default_no_behavior_change(self, tmp_path: Path) -> None:
        """Backward compat: stop_event default (None) must not change behavior."""
        rows = [{"id": i} for i in range(7)]
        source = FakeSource(rows)
        dest = FakeDestination()
        sync = _make_sync(batch_size=3)

        result = run_sync(sync, source, dest, _make_profile(), tmp_path)

        assert len(dest.calls) == 3  # [0,1,2] [3,4,5] [6]
        assert result.success == 7
        assert result.interrupted is False

    def test_interrupted_state_saved(self, tmp_path: Path) -> None:
        """State manager must persist partial result on graceful shutdown."""
        from drt.state.manager import StateManager

        rows = [{"id": i} for i in range(15)]
        source = FakeSource(rows)
        stop_event = threading.Event()
        dest = _StopAfterBatchDestination(stop_after_batch=1, stop_event=stop_event)
        sync = _make_sync(batch_size=5)
        state_mgr = StateManager(tmp_path)

        run_sync(
            sync,
            source,
            dest,
            _make_profile(),
            tmp_path,
            state_manager=state_mgr,
            stop_event=stop_event,
            observer=StatePersistingObserver(state_mgr, None),
        )

        saved = state_mgr.get_last_sync(sync.name)
        assert saved is not None
        assert saved.records_synced == 5  # partial

    def test_staged_shutdown_between_batches_replays_all_rows_from_durable_cursor(
        self, tmp_path: Path
    ) -> None:
        from drt.state.manager import StateManager, SyncState

        stop_event = threading.Event()

        class ReplayableStagedDestination:
            def __init__(self) -> None:
                self.records: list[dict] = []
                self.delivered: list[dict] = []
                self.finalize_calls = 0
                self._stop_requested = False

            def stage(
                self,
                records: list[dict],
                config: DestinationConfig,
                sync_options: SyncOptions,
            ) -> None:
                del config, sync_options
                self.records.extend(records)
                if not self._stop_requested:
                    self._stop_requested = True
                    stop_event.set()

            def finalize(
                self,
                config: DestinationConfig,
                sync_options: SyncOptions,
            ) -> SyncResult:
                del config, sync_options
                self.finalize_calls += 1
                self.delivered.extend(self.records)
                count = len(self.records)
                self.records.clear()
                return SyncResult(success=count)

            def reset_write_state(
                self,
                config: DestinationConfig,
                sync_options: SyncOptions,
            ) -> None:
                del config, sync_options
                self.records.clear()

        state = StateManager(tmp_path)
        state.save_sync(
            SyncState(
                sync_name="test_sync",
                last_run_at="2026-01-01T00:00:00Z",
                records_synced=0,
                status="success",
                last_cursor_value="0",
            )
        )
        sync = _make_sync(batch_size=1)
        sync = sync.model_copy(
            update={
                "sync": sync.sync.model_copy(
                    update={"mode": "incremental", "cursor_field": "updated_at"}
                )
            }
        )
        destination = ReplayableStagedDestination()
        rows = [{"id": 1, "updated_at": 1}, {"id": 2, "updated_at": 2}]

        first = run_sync(
            sync,
            FakeSource(rows),
            destination,
            _make_profile(),
            tmp_path,
            state_manager=state,
            observer=StatePersistingObserver(state, None),
            stop_event=stop_event,
        )

        assert first.interrupted is True
        assert first.success == 0  # stage() did not durably deliver anything
        assert destination.finalize_calls == 0
        saved = state.get_last_sync(sync.name)
        assert saved is not None and saved.last_cursor_value == "0"

        stop_event.clear()
        second = run_sync(
            sync,
            FakeSource(rows),
            destination,
            _make_profile(),
            tmp_path,
            state_manager=state,
            observer=StatePersistingObserver(state, None),
            stop_event=stop_event,
        )

        assert second.interrupted is False
        assert second.success == 2
        assert [row["id"] for row in destination.delivered] == [1, 2]
        saved = state.get_last_sync(sync.name)
        assert saved is not None and saved.last_cursor_value == "2"


# ---------------------------------------------------------------------------
# field_mappings (#415)
# ---------------------------------------------------------------------------


def _make_sync_with_mappings(field_mappings: dict[str, str], batch_size: int = 10) -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "test_sync",
            "model": "ref('table')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {"batch_size": batch_size, "field_mappings": field_mappings},
        }
    )


def test_field_mappings_renames_keys_before_destination(tmp_path: Path) -> None:
    """The destination receives records with mapped (destination) field
    names, not the source column names."""
    rows = [{"user_id": 1, "full_name": "Alice"}, {"user_id": 2, "full_name": "Bob"}]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_sync_with_mappings({"user_id": "id", "full_name": "name"})

    result = run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert result.success == 2
    # The destination saw the renamed keys.
    received = [r for call in dest.calls for r in call]
    assert received == [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]


def test_field_mappings_none_is_passthrough(tmp_path: Path) -> None:
    rows = [{"id": 1, "name": "Alice"}]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_sync(batch_size=10)  # no field_mappings

    run_sync(sync, source, dest, _make_profile(), tmp_path)

    received = [r for call in dest.calls for r in call]
    assert received == [{"id": 1, "name": "Alice"}]


def test_missing_mask_field_warns_once_without_changing_non_ai_sync(
    tmp_path: Path,
) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "test_sync",
            "model": "ref('table')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {"batch_size": 1, "mask": {"emali": "redact"}},
        }
    )
    observer = MagicMock(spec=SyncObserver)
    destination = FakeDestination()

    result = run_sync(
        sync,
        FakeSource([{"id": 1, "email": "alice@example.com"}, {"id": 2, "emali": "x"}]),
        destination,
        _make_profile(),
        tmp_path,
        observer=observer,
    )

    assert result.success == 2
    warning_calls = [call for call in observer.on_warning.call_args_list if "emali" in call.args[1]]
    assert len(warning_calls) == 1
    assert "alice@example.com" not in warning_calls[0].args[1]
    assert destination.calls[0][0]["email"] == "alice@example.com"


def test_field_mappings_cursor_field_uses_source_name(tmp_path: Path) -> None:
    """cursor_field references the SOURCE column and is tracked before the
    rename — so incremental state is captured even when the cursor column
    is itself remapped to a different destination name."""
    rows = [
        {"created_ts": "2026-01-01T00:00:00", "v": 1},
        {"created_ts": "2026-01-02T00:00:00", "v": 2},
    ]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = SyncConfig.model_validate(
        {
            "name": "test_sync",
            "model": "ref('table')",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "created_ts",
                "field_mappings": {"created_ts": "created_at"},
            },
        }
    )
    from drt.state.manager import StateManager

    state_mgr = StateManager(tmp_path)

    run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
    )

    # Destination got the renamed column...
    received = [r for call in dest.calls for r in call]
    assert all("created_at" in r and "created_ts" not in r for r in received)
    # ...and the cursor (source-side) was still tracked to the max value.
    saved = state_mgr.get_last_sync(sync.name)
    assert saved is not None
    assert saved.last_cursor_value == "2026-01-02T00:00:00"


# ---------------------------------------------------------------------------
# IncrementalSource capability dispatch (#767)
# ---------------------------------------------------------------------------


class FakeIncrementalSource:
    """Source implementing the optional IncrementalSource capability."""

    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows
        self.extract_calls: list[str] = []
        self.incremental_calls: list[str | None] = []

    def extract(
        self, query: str, config: ProfileConfig, *, query_tags: dict[str, str] | None = None
    ) -> Iterator[dict]:
        self.extract_calls.append(query)
        yield from self._rows

    def extract_incremental(
        self,
        query: str,
        config: ProfileConfig,
        cursor_value: str | None,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict]:
        self.incremental_calls.append(cursor_value)
        yield from self._rows

    def test_connection(self, config: ProfileConfig) -> bool:
        return True


def _make_incremental_sync_config() -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "inc_sync",
            "model": "users",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {"mode": "incremental", "cursor_field": "updated_at"},
        }
    )


def test_incremental_source_receives_cursor_value(tmp_path: Path) -> None:
    source = FakeIncrementalSource([{"id": 1, "updated_at": "2026-01-02"}])
    dest = FakeDestination()
    sync = _make_incremental_sync_config()

    result = run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        cursor_value_override="2026-01-01",
    )

    assert source.incremental_calls == ["2026-01-01"]
    assert source.extract_calls == []
    assert result.success == 1


def test_incremental_source_called_with_none_on_first_run(tmp_path: Path) -> None:
    source = FakeIncrementalSource([{"id": 1, "updated_at": "2026-01-02"}])
    dest = FakeDestination()
    sync = _make_incremental_sync_config()

    run_sync(sync, source, dest, _make_profile(), tmp_path)

    # mode=incremental with no stored watermark / default: capability is
    # still used, with cursor_value=None (source decides what that means).
    assert source.incremental_calls == [None]
    assert source.extract_calls == []


def test_incremental_source_uses_plain_extract_for_full_mode(tmp_path: Path) -> None:
    source = FakeIncrementalSource([{"id": 1}])
    dest = FakeDestination()
    sync = _make_sync()  # mode: full

    run_sync(sync, source, dest, _make_profile(), tmp_path)

    assert source.incremental_calls == []
    assert len(source.extract_calls) == 1


def test_non_incremental_source_unaffected(tmp_path: Path) -> None:
    """Plain sources keep the query-based path for incremental syncs."""
    source = FakeSource([{"id": 1, "updated_at": "2026-01-02"}])
    dest = FakeDestination()
    sync = _make_incremental_sync_config()

    result = run_sync(
        sync, source, dest, _make_profile(), tmp_path, cursor_value_override="2026-01-01"
    )

    assert result.success == 1


def test_incremental_source_receives_lag_adjusted_cursor(tmp_path: Path) -> None:
    """IncrementalSource composes with watermark.lag (#759): the source sees
    the same lag-adjusted cursor the SQL predicate would use."""

    class _Storage:
        def get(self, sync_name: str) -> str:
            return "2026-07-10 12:00:00"

        def save(self, sync_name: str, value: str) -> None: ...

    source = FakeIncrementalSource([{"id": 1, "updated_at": "2026-07-10 12:30:00"}])
    dest = FakeDestination()
    sync = SyncConfig.model_validate(
        {
            "name": "inc_lag_sync",
            "model": "users",
            "destination": {"type": "rest_api", "url": "https://example.com"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "watermark": {"lag": "1 hour"},
            },
        }
    )

    run_sync(sync, source, dest, _make_profile(), tmp_path, watermark_storage=_Storage())

    assert source.incremental_calls == ["2026-07-10 11:00:00"]


# extract_limit (#774) — sampled runs
# ---------------------------------------------------------------------------


def test_extract_limit_caps_rows(tmp_path: Path) -> None:
    rows = [{"id": i} for i in range(10)]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_sync(batch_size=4)

    result = run_sync(sync, source, dest, _make_profile(), tmp_path, extract_limit=3)

    assert result.success == 3
    assert result.rows_extracted == 3
    assert result.limit_applied == 3


def test_extract_limit_none_is_unchanged(tmp_path: Path) -> None:
    rows = [{"id": i} for i in range(5)]
    result = run_sync(_make_sync(), FakeSource(rows), FakeDestination(), _make_profile(), tmp_path)
    assert result.success == 5
    assert result.limit_applied is None


def test_extract_limit_never_advances_watermark(tmp_path: Path) -> None:
    from drt.state.manager import StateManager

    rows = [
        {"id": 1, "updated_at": "2024-01-01"},
        {"id": 2, "updated_at": "2024-01-03"},
    ]
    source = FakeSource(rows)
    dest = FakeDestination()
    sync = _make_incremental_sync()
    state_mgr = StateManager(tmp_path)

    run_sync(
        sync,
        source,
        dest,
        _make_profile(),
        tmp_path,
        state_manager=state_mgr,
        observer=StatePersistingObserver(state_mgr, None),
        extract_limit=1,
    )

    state = state_mgr.get_last_sync("inc_sync")
    assert state is not None
    # The sampled run must not eat the skipped rows' cursor progress.
    assert state.last_cursor_value is None


# ---------------------------------------------------------------------------
# run_id / sync_run_id correlation (#762)
# ---------------------------------------------------------------------------


class TestRunIdCorrelation:
    """sync_run_id is always generated; run_id only when a caller supplies one.

    Both ride on the single `total_result` object `_run_sync_body` mutates in
    place (engine/sync.py's own docstring: "so the outer finally-block can
    read partial results when an exception propagates") — stamped once, right
    after construction, before anything that could observe or persist it.
    """

    def test_sync_run_id_is_always_generated(self, tmp_path: Path) -> None:
        result = run_sync(
            _make_sync(), FakeSource([{"id": 1}]), FakeDestination(), _make_profile(), tmp_path
        )
        assert result.sync_run_id
        uuid.UUID(result.sync_run_id)  # a real UUID, not a placeholder string

    def test_sync_run_id_is_fresh_per_call(self, tmp_path: Path) -> None:
        sync, source, dest, profile = (
            _make_sync(),
            FakeSource([{"id": 1}]),
            FakeDestination(),
            _make_profile(),
        )
        first = run_sync(sync, source, dest, profile, tmp_path)
        second = run_sync(sync, FakeSource([{"id": 1}]), FakeDestination(), profile, tmp_path)
        assert first.sync_run_id != second.sync_run_id

    def test_run_id_defaults_to_none_and_passes_through_when_given(self, tmp_path: Path) -> None:
        no_id = run_sync(
            _make_sync(), FakeSource([{"id": 1}]), FakeDestination(), _make_profile(), tmp_path
        )
        assert no_id.run_id is None

        with_id = run_sync(
            _make_sync(),
            FakeSource([{"id": 1}]),
            FakeDestination(),
            _make_profile(),
            tmp_path,
            run_id="cli-invocation-42",
        )
        assert with_id.run_id == "cli-invocation-42"

    def test_history_entry_carries_both_ids(self, tmp_path: Path) -> None:
        from drt.state.history import HistoryManager

        history_mgr = HistoryManager(tmp_path)
        result = run_sync(
            _make_sync(),
            FakeSource([{"id": 1}]),
            FakeDestination(),
            _make_profile(),
            tmp_path,
            history_manager=history_mgr,
            run_id="cli-invocation-1",
        )

        entries = history_mgr.read(sync_name="test_sync")
        assert len(entries) == 1
        assert entries[0].run_id == "cli-invocation-1"
        assert entries[0].sync_run_id == result.sync_run_id

    def test_history_entry_carries_ids_even_on_a_raised_exception(self, tmp_path: Path) -> None:
        """The history write happens in the finally-block, before re-raise."""
        from drt.state.history import HistoryManager

        history_mgr = HistoryManager(tmp_path)
        dest = _AlertingDestination(raise_exc=RuntimeError("boom"))
        sync = _make_sync_with_alerts()

        with pytest.raises(RuntimeError):
            run_sync(
                sync,
                FakeSource([{"id": 1}]),
                dest,
                _make_profile(),
                tmp_path,
                history_manager=history_mgr,
                run_id="cli-invocation-2",
            )

        entries = history_mgr.read(sync_name=sync.name)
        assert len(entries) == 1
        assert entries[0].run_id == "cli-invocation-2"
        assert entries[0].sync_run_id  # generated even though the sync failed

    def test_dead_letter_carries_sync_run_id(self, tmp_path: Path) -> None:
        from drt.destinations.row_errors import RowError
        from drt.engine.observer import DlqObserver
        from drt.state.dlq import DlqStore

        class _RowErrorDestination:
            """Fails one row with a pinpointed RowError — FakeDestination
            only ever populates `failed`/`errors`, never `row_errors`, so the
            DLQ's dead-letter path (which reads `row_errors`) never fires
            against it."""

            def load(
                self, records: list[dict], config: DestinationConfig, sync_options: SyncOptions
            ) -> SyncResult:
                result = SyncResult()
                result.success = len(records) - 1
                result.failed = 1
                result.row_errors = [
                    RowError(
                        batch_index=0,
                        record_preview="{}",
                        http_status=None,
                        error_message="boom",
                    )
                ]
                return result

        dlq_store = DlqStore(tmp_path)
        observer = DlqObserver(dlq_store, max_records=100)
        sync = _make_sync(batch_size=10, on_error="skip")

        result = run_sync(
            sync,
            FakeSource([{"id": 1}]),
            _RowErrorDestination(),
            _make_profile(),
            tmp_path,
            observer=observer,
        )

        dead_letters = dlq_store.read(sync.name)
        assert len(dead_letters) == 1
        assert dead_letters[0].sync_run_id == result.sync_run_id

    @patch("drt.alerts.dispatch_alerts")
    def test_failure_alert_context_carries_both_ids(
        self, mock_dispatch: MagicMock, tmp_path: Path
    ) -> None:
        result = SyncResult()
        result.success = 1
        result.failed = 2
        result.errors = ["downstream 500"]
        dest = _AlertingDestination(result=result)
        sync = _make_sync_with_alerts()

        run_sync(sync, FakeSource([{"id": 1}]), dest, _make_profile(), tmp_path, run_id="cli-77")

        args, kwargs = mock_dispatch.call_args
        context = args[2] if len(args) > 2 else kwargs.get("context")
        assert context["run_id"] == "cli-77"
        assert context["sync_run_id"]  # generated, and not the placeholder ""


class _ReplaceCapableDestination(FakeDestination):
    def supported_modes(self) -> frozenset[str]:
        return frozenset({"replace"})


class _DestructiveLegacyDestination(FakeDestination):
    def __init__(self, fail_indices: set[int] | None = None) -> None:
        super().__init__(fail_indices)
        self.finalize_called = False

    def supported_modes(self) -> frozenset[str]:
        return frozenset({"replace", "mirror"})

    def finalize_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del config, sync_options
        self.finalize_called = True
        return SyncResult()


@pytest.mark.parametrize("mode", ["replace", "mirror"])
def test_legacy_destructive_finalizer_is_not_called_after_row_failure(
    mode: str, tmp_path: Path
) -> None:
    sync = _make_sync(batch_size=1, on_error="skip")
    sync.sync.mode = mode
    destination = _DestructiveLegacyDestination(fail_indices={0})

    result = run_sync(
        sync,
        FakeSource([{"id": 1}, {"id": 2}]),
        destination,
        _make_profile(),
        tmp_path,
    )

    assert result.failed == 1
    assert destination.finalize_called is False


def test_extract_limit_refuses_replace_before_touching_the_destination(tmp_path: Path) -> None:
    sync = _make_sync()
    sync.sync.mode = "replace"
    source, dest = FakeSource([{"id": 1}]), _ReplaceCapableDestination()

    with pytest.raises(ValueError, match="not allowed with sync.mode: replace"):
        run_sync(sync, source, dest, _make_profile(), tmp_path, extract_limit=1)

    assert dest.calls == []


def test_extract_limit_still_previews_a_replace_dry_run(tmp_path: Path) -> None:
    sync = _make_sync()
    sync.sync.mode = "replace"
    source, dest = FakeSource([{"id": 1}, {"id": 2}]), _ReplaceCapableDestination()

    result = run_sync(sync, source, dest, _make_profile(), tmp_path, dry_run=True, extract_limit=1)

    assert result.failed == 0
    assert dest.calls == []


@pytest.mark.parametrize("field", ["errors", "row_errors"])
def test_outcome_aware_commit_refuses_error_metadata_without_a_failed_count(field: str) -> None:
    from drt.engine.sync import _outcome_aware_run_complete

    result = SyncResult()
    assert _outcome_aware_run_complete(result, stream_consumed=True, contract_failed=False)
    getattr(result, field).append("boom")
    assert not _outcome_aware_run_complete(result, stream_consumed=True, contract_failed=False)
