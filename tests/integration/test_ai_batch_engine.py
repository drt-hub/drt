from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

duckdb = pytest.importorskip("duckdb")

from drt.ai.providers.anthropic import AnthropicAdapter  # noqa: E402
from drt.config.base import LookupConfig  # noqa: E402
from drt.config.credentials import BigQueryProfile  # noqa: E402
from drt.config.models import SyncConfig  # noqa: E402
from drt.destinations.base import SyncResult  # noqa: E402
from drt.destinations.duckdb import DuckDBDestination  # noqa: E402
from drt.destinations.row_errors import RowError  # noqa: E402
from drt.engine import sync as sync_module  # noqa: E402
from drt.engine.ai_batch import batch_delivery_scope  # noqa: E402
from drt.engine.observer import (  # noqa: E402
    NullObserver,
    StatePersistingObserver,
)
from drt.engine.sync import run_sync  # noqa: E402
from drt.state.ai import LocalAiCacheStore  # noqa: E402
from drt.state.ai_batch import (  # noqa: E402
    AiBatchFingerprintMismatchError,
    AiBatchLeaseError,
    LocalAiBatchStore,
)
from drt.state.manager import LocalStateManager  # noqa: E402


@pytest.fixture(autouse=True)
def _batch_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TEST_BATCH_KEY", "test-key")
    # Main's adapter keeps exact token counting on its SDK client. The batch
    # transport tests use a deterministic local estimate and never call the
    # network.
    monkeypatch.setattr(AnthropicAdapter, "estimate_tokens", lambda self, request: 3)


class _Killed(BaseException):
    """Stands in for a process that dies: no handler in drt may absorb it."""


class _Source:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.extract_calls = 0

    def extract(
        self,
        query: str,
        config: BigQueryProfile,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        del query, config, query_tags
        self.extract_calls += 1
        yield from self.rows


def _incremental_sync(
    database: Path,
    *,
    poll_interval: str = "1s",
    skip_unchanged: bool = False,
    batch_size: int = 1000,
    on_error: str = "fail",
    **sync_overrides: Any,
) -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": str(database),
                "table": "users",
                "mode": "merge",
                "upsert_key": ["id"],
            },
            "sync": {
                "mode": "incremental",
                "cursor_field": "id",
                "on_error": on_error,
                "batch_size": batch_size,
                "mask": {"secret": "redact"},
                **sync_overrides,
                "ai": {
                    "provider": "anthropic",
                    "mode": "batch",
                    "model": "claude-test",
                    "prompt": "classify {{ row.id }} {{ row.secret }}",
                    "output_schema": {
                        "type": "object",
                        "properties": {"label": {"type": "string"}},
                        "required": ["label"],
                        "additionalProperties": False,
                    },
                    "auth": {"api_key_env": "TEST_BATCH_KEY"},
                    "skip_unchanged": skip_unchanged,
                    "batch": {"max_requests": 10, "poll_interval": poll_interval},
                },
            },
        }
    )


def _batch_handler(
    custom_ids: list[str],
    *,
    poll_statuses: list[str] | None = None,
    crash_on_first_poll: bool = False,
    result_type: str | dict[int, str] = "succeeded",
    events: list[str] | None = None,
) -> tuple[Any, dict[str, int]]:
    status_values = iter(poll_statuses or ["ended"])
    counts = {"post": 0, "poll": 0}
    crashed = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal crashed
        if request.url.path.endswith("/count_tokens"):
            return httpx.Response(200, json={"input_tokens": 3}, request=request)
        if request.url.path.endswith("/batches") and request.method == "POST":
            if events is not None:
                events.append("post")
            counts["post"] += 1
            body = json.loads(request.content)
            custom_ids.extend(item["custom_id"] for item in body["requests"])
            return httpx.Response(
                200,
                json={"id": "msgbatch_test", "processing_status": "in_progress"},
                request=request,
            )
        if request.url.path.endswith("/msgbatch_test"):
            counts["poll"] += 1
            if crash_on_first_poll and not crashed:
                crashed = True
                raise _Killed
            return httpx.Response(
                200,
                json={
                    "processing_status": next(status_values, "ended"),
                },
                request=request,
            )
        if request.url.path.endswith("/msgbatch_test/results"):
            payload = [
                {
                    "custom_id": custom_id,
                    "result": {
                        "type": kind,
                        **(
                            {
                                "message": {
                                    "content": [{"type": "text", "text": '{"label":"ok"}'}],
                                    "stop_reason": "end_turn",
                                    "usage": {"input_tokens": 3, "output_tokens": 1},
                                }
                            }
                            if kind == "succeeded"
                            else {}
                        ),
                    },
                }
                for position, custom_id in enumerate(custom_ids)
                for kind in [
                    result_type
                    if isinstance(result_type, str)
                    else result_type.get(position, "succeeded")
                ]
            ]
            return httpx.Response(
                200,
                content=("\n".join(json.dumps(item) for item in payload) + "\n").encode(),
                request=request,
            )
        return httpx.Response(404, request=request)

    return handler, counts


def _run_recovery_case(
    tmp_path: Path,
    sync: SyncConfig,
    adapter: AnthropicAdapter,
    *,
    destination: DuckDBDestination | None = None,
    clock: Any = None,
    sleep: Any = None,
    rows: list[dict[str, Any]] | None = None,
    stop_event: threading.Event | None = None,
    **run_options: Any,
) -> Any:
    state = LocalStateManager(tmp_path)
    return run_sync(
        sync,
        _Source(rows or [{"id": 1, "secret": "one"}, {"id": 2, "secret": "two"}]),
        destination or DuckDBDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=StatePersistingObserver(state, None),
        ai_client=adapter,
        ai_batch=LocalAiBatchStore(tmp_path, clock=clock),
        allow_ai_execution=True,
        ai_entry_point="run",
        ai_batch_clock=clock,
        ai_batch_sleep=sleep,
        stop_event=stop_event,
        **run_options,
    )


class _RejectSecondDestination(DuckDBDestination):
    def load(self, records: list[dict[str, Any]], config: Any, options: Any) -> SyncResult:
        if any(record.get("id") == 2 for record in records):
            return SyncResult(
                failed=len(records),
                row_errors=[
                    RowError(
                        batch_index=index,
                        record_preview="",
                        http_status=None,
                        error_message="rejected",
                    )
                    for index in range(len(records))
                ],
            )
        return super().load(records, config, options)


def _adapter(handler: Any) -> AnthropicAdapter:
    return AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )


def _saved_cursor(project: Path) -> str | None:
    saved = LocalStateManager(project).get_last_sync("enrich")
    return None if saved is None else saved.last_cursor_value


def test_anthropic_batch_engine_uses_masked_rows_and_duckdb(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = tmp_path / "batch.duckdb"
    connection = duckdb.connect(str(database))
    try:
        connection.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, secret VARCHAR, ai JSON)")
    finally:
        connection.close()

    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": str(database),
                "table": "users",
                "mode": "merge",
                "upsert_key": ["id"],
            },
            "sync": {
                "mode": "full",
                "on_error": "fail",
                "mask": {"secret": "redact"},
                "ai": {
                    "provider": "anthropic",
                    "mode": "batch",
                    "model": "claude-test",
                    "prompt": "classify {{ row.id }} {{ row.secret }}",
                    "output_schema": {
                        "type": "object",
                        "properties": {"label": {"type": "string"}},
                        "required": ["label"],
                        "additionalProperties": False,
                    },
                    "auth": {"api_key_env": "TEST_BATCH_KEY"},
                    "batch": {"max_requests": 10, "poll_interval": "1s"},
                },
            },
        }
    )
    monkeypatch.setenv("TEST_BATCH_KEY", "test-key")
    custom_ids: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/count_tokens"):
            return httpx.Response(200, json={"input_tokens": 3}, request=request)
        if request.url.path.endswith("/batches") and request.method == "POST":
            body = json.loads(request.content)
            custom_ids.extend(item["custom_id"] for item in body["requests"])
            return httpx.Response(
                200,
                json={"id": "msgbatch_test", "processing_status": "in_progress"},
                request=request,
            )
        if request.url.path.endswith("/msgbatch_test"):
            return httpx.Response(200, json={"processing_status": "ended"}, request=request)
        if request.url.path.endswith("/msgbatch_test/results"):
            payload = {
                "custom_id": custom_ids[0],
                "result": {
                    "type": "succeeded",
                    "message": {
                        "content": [{"type": "text", "text": '{"label":"ok"}'}],
                        "stop_reason": "end_turn",
                        "usage": {"input_tokens": 3, "output_tokens": 1},
                    },
                },
            }
            return httpx.Response(
                200, content=(json.dumps(payload) + "\n").encode(), request=request
            )
        return httpx.Response(404, request=request)

    adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    source = _Source([{"id": 1, "secret": "raw-secret"}])
    result = run_sync(
        sync,
        source,
        DuckDBDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        observer=NullObserver(),
        ai_client=adapter,
        ai_batch=LocalAiBatchStore(tmp_path),
        allow_ai_execution=True,
        ai_entry_point="run",
    )

    assert result.success == 1
    assert result.failed == 0
    assert source.extract_calls == 2  # complete preflight plus the delivery pass
    connection = duckdb.connect(str(database))
    try:
        row = connection.execute("SELECT id, secret, ai::VARCHAR FROM users").fetchone()
    finally:
        connection.close()
    assert row == (1, "[REDACTED]", '{"label": "ok"}')
    sidecar = tmp_path / ".drt" / "state" / "ai-batch" / "enrich.json"
    payload = json.loads(sidecar.read_text())
    assert payload["state"] == "applied"
    assert payload["custom_id_manifest"] == {}
    assert "raw-secret" not in json.dumps(payload)


def test_anthropic_batch_engine_writes_nullable_ai_provenance_columns(tmp_path: Path) -> None:
    database = tmp_path / "batch-provenance.duckdb"
    connection = duckdb.connect(str(database))
    try:
        connection.execute(
            "CREATE TABLE users ("
            "id INTEGER PRIMARY KEY, secret VARCHAR, ai JSON, "
            "ai_provider VARCHAR, ai_model VARCHAR, ai_template_hash VARCHAR, "
            "ai_generated_at VARCHAR)"
        )
    finally:
        connection.close()

    sync = _incremental_sync(
        database,
        metadata_columns={
            "ai_provider": "ai_provider",
            "ai_model": "ai_model",
            "ai_template_hash": "ai_template_hash",
            "ai_generated_at": "ai_generated_at",
        },
    )
    handler, _ = _batch_handler([])
    _run_recovery_case(tmp_path, sync, _adapter(handler), rows=[{"id": 1, "secret": "one"}])

    connection = duckdb.connect(str(database))
    try:
        row = connection.execute(
            "SELECT ai_provider, ai_model, ai_template_hash, ai_generated_at FROM users"
        ).fetchone()
    finally:
        connection.close()
    assert row[0] == "anthropic"
    assert row[1] is None
    assert isinstance(row[2], str) and len(row[2]) == 64
    assert isinstance(row[3], str)


def test_legacy_metadata_columns_preserve_origin_main_batch_fingerprint() -> None:
    sync = _incremental_sync(Path("users.duckdb"), metadata_columns={"synced_at": "synced_at"})
    assert sync.sync.ai is not None
    scope = batch_delivery_scope(sync)
    assert scope["sync"]["metadata_columns"] == {
        "synced_at": "synced_at",
        "run_id": None,
        "sync_name": None,
    }
    assert (
        sync_module.batch_config_fingerprint(sync.sync.ai, delivery_scope=scope)
        == "13ece5723a09f600d5b1ecbe26f929586047869da20ae625c77fd7314998f841"
    )


def test_changed_metadata_target_is_rejected_while_batch_is_pending(tmp_path: Path) -> None:
    database = tmp_path / "changed-metadata.duckdb"
    _prepare_database(database)
    clock = [datetime(2000, 1, 1, tzinfo=timezone.utc)]
    handler, counts = _batch_handler([], crash_on_first_poll=True)
    sync = _incremental_sync(database, metadata_columns={"ai_model": "ai_model"})
    with pytest.raises(_Killed):
        _run_recovery_case(tmp_path, sync, _adapter(handler), clock=lambda: clock[0])
    clock[0] += timedelta(seconds=301)

    changed = _incremental_sync(database, metadata_columns={"ai_model": "different_ai_model"})
    with pytest.raises(AiBatchFingerprintMismatchError, match="different configuration"):
        _run_recovery_case(tmp_path, changed, _adapter(handler), clock=lambda: clock[0])
    assert counts["post"] == 1


def _prepare_database(path: Path) -> None:
    connection = duckdb.connect(str(path))
    try:
        connection.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, secret VARCHAR, ai JSON)")
    finally:
        connection.close()


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ([{"id": None, "secret": "one"}], "non-NULL"),
        ([{"id": 1, "secret": "one"}, {"id": 1, "secret": "two"}], "duplicate"),
    ],
)
def test_batch_key_guard_refuses_before_provider_submission(
    tmp_path: Path, rows: list[dict[str, Any]], message: str
) -> None:
    database = tmp_path / "invalid-keys.duckdb"
    _prepare_database(database)
    handler, counts = _batch_handler([])

    with pytest.raises(ValueError, match=message):
        _run_recovery_case(tmp_path, _incremental_sync(database), _adapter(handler), rows=rows)

    assert counts["post"] == 0
    assert LocalAiBatchStore(tmp_path).get("enrich") is None


def _assert_two_rows_and_watermark(database: Path, state: LocalStateManager) -> None:
    connection = duckdb.connect(str(database))
    try:
        assert connection.execute("SELECT COUNT(*) FROM users").fetchone() == (2,)
    finally:
        connection.close()
    saved = state.get_last_sync("enrich")
    assert saved is not None and saved.last_cursor_value == "2"


def test_run_sync_resumes_after_poll_crash_without_a_second_post(tmp_path: Path) -> None:
    database = tmp_path / "poll-crash.duckdb"
    _prepare_database(database)
    custom_ids: list[str] = []
    handler, counts = _batch_handler(custom_ids, crash_on_first_poll=True)
    sync = _incremental_sync(database)
    current = [datetime(2000, 1, 1, tzinfo=timezone.utc)]

    def clock() -> datetime:
        return current[0]

    first_adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    with pytest.raises(_Killed):
        _run_recovery_case(tmp_path, sync, first_adapter, clock=clock)
    current[0] += timedelta(seconds=301)

    second_adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    state = LocalStateManager(tmp_path)
    result = _run_recovery_case(tmp_path, sync, second_adapter, clock=clock)
    assert result.success == 2
    assert result.rows_extracted == 2
    assert any("Resumed the pending AI batch" in warning for warning in result.warnings)
    assert counts["post"] == 1
    _assert_two_rows_and_watermark(database, state)


def test_destination_result_is_persisted_before_lost_lease_surfaces(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = tmp_path / "lease-after-load.duckdb"
    _prepare_database(database)
    custom_ids: list[str] = []
    handler, counts = _batch_handler(custom_ids)
    sync = _incremental_sync(database)
    destination = DuckDBDestination()
    original_load = destination.load
    load_returned = False

    def load(records: list[dict[str, Any]], config: Any, options: Any) -> SyncResult:
        nonlocal load_returned
        result = original_load(records, config, options)
        load_returned = True
        return result

    monkeypatch.setattr(destination, "load", load)
    original_heartbeat = sync_module.AiBatchLifecycle.heartbeat

    @contextmanager
    def heartbeat_with_lost_lease(lifecycle: Any) -> Iterator[None]:
        with original_heartbeat(lifecycle):
            yield
        if load_returned:
            lifecycle._set_lease_error(RuntimeError("renewal unavailable"))
            lifecycle._raise_if_lease_lost()

    monkeypatch.setattr(sync_module.AiBatchLifecycle, "heartbeat", heartbeat_with_lost_lease)
    state = LocalStateManager(tmp_path)

    with pytest.raises(AiBatchLeaseError, match="lease renewal failed"):
        _run_recovery_case(
            tmp_path,
            sync,
            _adapter(handler),
            destination=destination,
            rows=[{"id": 1, "secret": "one"}, {"id": 2, "secret": "two"}],
        )

    _assert_two_rows_and_watermark(database, state)
    sidecar = LocalAiBatchStore(tmp_path).get("enrich")
    assert sidecar is not None and sidecar.state == "ended"
    assert counts["post"] == 1


def test_run_sync_dry_run_reports_pending_batch_without_posting(tmp_path: Path) -> None:
    database = tmp_path / "pending-dry-run.duckdb"
    _prepare_database(database)
    custom_ids: list[str] = []
    handler, counts = _batch_handler(custom_ids, crash_on_first_poll=True)
    sync = _incremental_sync(database)
    current = [datetime(2000, 1, 1, tzinfo=timezone.utc)]

    def clock() -> datetime:
        return current[0]

    adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    with pytest.raises(_Killed):
        _run_recovery_case(tmp_path, sync, adapter, clock=clock)
    before = counts["post"]
    dry_run = run_sync(
        sync,
        _Source([{"id": 1, "secret": "one"}, {"id": 2, "secret": "two"}]),
        DuckDBDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        state_manager=LocalStateManager(tmp_path),
        observer=StatePersistingObserver(LocalStateManager(tmp_path), None),
        ai_client=adapter,
        ai_batch=LocalAiBatchStore(tmp_path, clock=clock),
        allow_ai_execution=True,
        ai_entry_point="run",
        ai_batch_clock=clock,
    )
    assert counts["post"] == before
    assert any("pending" in warning.lower() for warning in dry_run.warnings)


def test_run_sync_resumes_after_destination_crash_without_a_second_post(tmp_path: Path) -> None:
    database = tmp_path / "destination-crash.duckdb"
    _prepare_database(database)
    custom_ids: list[str] = []
    handler, counts = _batch_handler(custom_ids)
    sync = _incremental_sync(database)
    current = [datetime(2000, 1, 1, tzinfo=timezone.utc)]

    def clock() -> datetime:
        return current[0]

    first_destination = DuckDBDestination()
    original_load = first_destination.load
    crashed = False

    def crash_after_write(records: list[dict[str, Any]], config: Any, options: Any) -> Any:
        nonlocal crashed
        result = original_load(records, config, options)
        if not crashed:
            crashed = True
            raise RuntimeError("injected destination crash")
        return result

    first_destination.load = crash_after_write  # type: ignore[method-assign]
    first_adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    with pytest.raises(RuntimeError, match="injected destination crash"):
        _run_recovery_case(
            tmp_path, sync, first_adapter, destination=first_destination, clock=clock
        )
    current[0] += timedelta(seconds=301)

    second_adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    result = _run_recovery_case(tmp_path, sync, second_adapter, clock=clock)
    assert result.success == 2
    assert counts["post"] == 1
    _assert_two_rows_and_watermark(database, LocalStateManager(tmp_path))


def test_run_sync_sigterm_during_delivery_keeps_batch_resumable(tmp_path: Path) -> None:
    database = tmp_path / "delivery-sigterm.duckdb"
    _prepare_database(database)
    custom_ids: list[str] = []
    handler, counts = _batch_handler(custom_ids)
    sync = _incremental_sync(database, batch_size=1)
    current = [datetime(2000, 1, 1, tzinfo=timezone.utc)]

    def clock() -> datetime:
        return current[0]

    stop_event = threading.Event()
    first_destination = DuckDBDestination()
    original_load = first_destination.load
    loads = 0

    def stop_after_first_load(records: list[dict[str, Any]], config: Any, options: Any) -> Any:
        nonlocal loads
        loads += 1
        result = original_load(records, config, options)
        if loads == 1:
            stop_event.set()
        return result

    first_destination.load = stop_after_first_load  # type: ignore[method-assign]
    first_adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    first = _run_recovery_case(
        tmp_path,
        sync,
        first_adapter,
        destination=first_destination,
        clock=clock,
        stop_event=stop_event,
    )
    assert first.interrupted
    assert LocalAiBatchStore(tmp_path).get("enrich") is not None
    current[0] += timedelta(seconds=301)

    second_adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    result = _run_recovery_case(tmp_path, sync, second_adapter, clock=clock)
    assert result.success == 2
    assert counts["post"] == 1
    _assert_two_rows_and_watermark(database, LocalStateManager(tmp_path))


def test_run_sync_retries_a_crash_before_create_from_prepared(tmp_path: Path) -> None:
    database = tmp_path / "before-create.duckdb"
    _prepare_database(database)
    custom_ids: list[str] = []
    handler, counts = _batch_handler(custom_ids)
    sync = _incremental_sync(database)

    class _CrashBeforeCreate(AnthropicAdapter):
        def __init__(self, *, crash: bool) -> None:
            super().__init__(
                transport=httpx.MockTransport(handler),
                base_url="https://batch.test",
                api_key_env="TEST_BATCH_KEY",
            )
            self.crash = crash

        def submit_batch(self, requests: list[tuple[str, Any]]) -> Any:
            if self.crash:
                raise RuntimeError("injected before create")
            return super().submit_batch(requests)

    with pytest.raises(RuntimeError, match="injected before create"):
        _run_recovery_case(tmp_path, sync, _CrashBeforeCreate(crash=True))
    prepared = LocalAiBatchStore(tmp_path).get("enrich")
    assert prepared is not None and prepared.state == "expired"

    result = _run_recovery_case(tmp_path, sync, _CrashBeforeCreate(crash=False))
    assert result.success == 2
    assert counts["post"] == 1
    _assert_two_rows_and_watermark(database, LocalStateManager(tmp_path))


def test_run_sync_completes_a_short_poll_with_injected_time(tmp_path: Path) -> None:
    database = tmp_path / "long-poll.duckdb"
    _prepare_database(database)
    custom_ids: list[str] = []
    handler, counts = _batch_handler(custom_ids, poll_statuses=["in_progress", "ended"])
    sync = _incremental_sync(database, poll_interval="1s")
    current = [datetime(2000, 1, 1, tzinfo=timezone.utc)]

    def clock() -> datetime:
        return current[0]

    def sleep(seconds: float) -> None:
        current[0] += timedelta(seconds=seconds)

    adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    result = _run_recovery_case(tmp_path, sync, adapter, clock=clock, sleep=sleep)
    assert result.success == 2
    assert current[0] > datetime(2000, 1, 1, tzinfo=timezone.utc)
    assert counts["post"] == 1
    _assert_two_rows_and_watermark(database, LocalStateManager(tmp_path))


def test_ai_failure_delivers_successes_and_keeps_paid_batch_for_replay(
    tmp_path: Path,
) -> None:
    database = tmp_path / "ai-failure.duckdb"
    _prepare_database(database)
    custom_ids: list[str] = []
    handler, counts = _batch_handler(custom_ids, result_type={1: "errored"})
    sync = _incremental_sync(database)
    state = LocalStateManager(tmp_path)
    current = [datetime(2000, 1, 1, tzinfo=timezone.utc)]

    class _RecordingObserver(StatePersistingObserver):
        def __init__(self) -> None:
            super().__init__(state, None)
            self.dead_letters: list[Any] = []

        def on_records_failed(self, sync_name: str, dead_letters: list[Any]) -> None:
            del sync_name
            self.dead_letters.extend(dead_letters)

    observer = _RecordingObserver()
    adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    result = run_sync(
        sync,
        _Source([{"id": 1, "secret": "one"}, {"id": 2, "secret": "two"}]),
        DuckDBDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=observer,
        ai_client=adapter,
        ai_cache=LocalAiCacheStore(tmp_path),
        ai_batch=LocalAiBatchStore(tmp_path),
        allow_ai_execution=True,
        ai_entry_point="run",
        ai_batch_clock=lambda: current[0],
    )
    assert (result.success, result.failed) == (1, 1)
    assert len(observer.dead_letters) == 1
    assert state.get_last_sync("enrich") is None
    sidecar = LocalAiBatchStore(tmp_path).get("enrich")
    assert sidecar is not None and sidecar.state == "ended"
    assert not (tmp_path / ".drt/state/ai/enrich.json").exists()
    assert counts["post"] == 1

    current[0] += timedelta(seconds=301)
    second = _run_recovery_case(tmp_path, sync, _adapter(handler), clock=lambda: current[0])
    assert second.success == 1
    assert counts["post"] == 1
    assert any("remains pending" in warning for warning in result.warnings)


def test_cached_rows_deliver_before_new_batch_and_resume_watermark(tmp_path: Path) -> None:
    database = tmp_path / "cache-before-submit.duckdb"
    _prepare_database(database)
    sync = _incremental_sync(database, skip_unchanged=True)
    first_ids: list[str] = []
    first_handler, first_counts = _batch_handler(first_ids)
    first_adapter = AnthropicAdapter(
        transport=httpx.MockTransport(first_handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    _run_recovery_case(
        tmp_path,
        sync,
        first_adapter,
        rows=[{"id": 1, "secret": "one"}],
    )
    assert first_counts["post"] == 1

    events: list[str] = []
    second_ids: list[str] = []
    second_handler, second_counts = _batch_handler(second_ids, events=events)
    second_adapter = AnthropicAdapter(
        transport=httpx.MockTransport(second_handler),
        base_url="https://batch.test",
        api_key_env="TEST_BATCH_KEY",
    )
    destination = DuckDBDestination()
    original_load = destination.load

    def record_load(records: list[dict[str, Any]], config: Any, options: Any) -> Any:
        events.append("destination")
        return original_load(records, config, options)

    destination.load = record_load  # type: ignore[method-assign]
    result = _run_recovery_case(
        tmp_path,
        sync,
        second_adapter,
        destination=destination,
        rows=[{"id": 1, "secret": "one"}, {"id": 2, "secret": "two"}],
    )
    assert result.success == 2
    assert second_counts["post"] == 1
    assert events.index("destination") < events.index("post")
    _assert_two_rows_and_watermark(database, LocalStateManager(tmp_path))


def test_batch_cache_write_failure_is_nonfatal_and_redacted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = tmp_path / "cache-write-failure.duckdb"
    _prepare_database(database)
    sync = _incremental_sync(database, skip_unchanged=True)
    custom_ids: list[str] = []
    handler, counts = _batch_handler(custom_ids)

    def fail_put(self: LocalAiCacheStore, sync_name: str, identity: str, entry: Any) -> None:
        del self, sync_name, identity, entry
        raise OSError("cache backend unavailable for secret one")

    monkeypatch.setattr(LocalAiCacheStore, "put", fail_put)
    result = _run_recovery_case(
        tmp_path,
        sync,
        _adapter(handler),
        rows=[
            {"id": 1, "secret": "one"},
            {"id": 2, "secret": "two"},
            {"id": 3, "secret": "three"},
        ],
    )

    assert (result.success, result.failed) == (3, 0)
    assert counts["post"] == 1
    warnings = [warning for warning in result.warnings if "AI cache write failed" in warning]
    assert warnings == [
        "AI cache write failed for sync 'enrich' (OSError); continuing without cache support."
    ]
    assert "cache backend unavailable for secret one" not in warnings[0]
    assert all(value not in warnings[0] for value in ("one", "two", "three"))


def test_a_failed_row_keeps_the_watermark_below_it(tmp_path: Path) -> None:
    database = tmp_path / "ceiling.duckdb"
    _prepare_database(database)
    handler, counts = _batch_handler([], result_type={1: "errored"})
    result = _run_recovery_case(
        tmp_path,
        _incremental_sync(database, on_error="skip"),
        _adapter(handler),
        rows=[{"id": number, "secret": "x"} for number in (1, 2, 3)],
    )
    assert (result.success, result.failed, counts["post"]) == (2, 1, 1)
    assert _saved_cursor(tmp_path) == "1"


def test_a_limited_run_never_moves_the_watermark(tmp_path: Path) -> None:
    database = tmp_path / "limit.duckdb"
    _prepare_database(database)
    handler, _ = _batch_handler([])
    result = _run_recovery_case(
        tmp_path, _incremental_sync(database), _adapter(handler), extract_limit=1
    )
    assert result.success == 1
    assert _saved_cursor(tmp_path) is None


@pytest.mark.parametrize("on_error", ["skip", "fail"])
def test_any_destination_failure_keeps_paid_batch_pending(tmp_path: Path, on_error: str) -> None:
    database = tmp_path / "destination-failure.duckdb"
    _prepare_database(database)
    clock = [datetime(2000, 1, 1, tzinfo=timezone.utc)]
    handler, counts = _batch_handler([])
    sync = _incremental_sync(database, batch_size=1, on_error=on_error)
    first = _run_recovery_case(
        tmp_path,
        sync,
        _adapter(handler),
        destination=_RejectSecondDestination(),
        clock=lambda: clock[0],
    )
    assert first.success == 1 and first.failed == 1
    assert _saved_cursor(tmp_path) is None
    sidecar = LocalAiBatchStore(tmp_path).get("enrich")
    assert sidecar is not None and sidecar.state == "ended"

    clock[0] += timedelta(hours=1)
    second = _run_recovery_case(tmp_path, sync, _adapter(handler), clock=lambda: clock[0])
    assert second.success == 2
    assert counts["post"] == 1
    _assert_two_rows_and_watermark(database, LocalStateManager(tmp_path))


def test_a_failed_source_check_submits_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = tmp_path / "lookup.duckdb"
    _prepare_database(database)
    handler, counts = _batch_handler([])
    sync = _incremental_sync(database)
    calls = 0

    def fatal_on_delivery_pass(records: Any, maps: Any, on_error: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:  # preflight
            return records, [], False
        return records[:1], [], True

    monkeypatch.setattr(sync_module, "build_lookup_map", lambda *a, **k: {}, raising=False)
    monkeypatch.setattr(sync_module, "apply_lookups", fatal_on_delivery_pass)
    object.__setattr__(
        sync.destination,
        "lookups",
        {
            "team_id": LookupConfig.model_validate(
                {"table": "teams", "match": {"id": "id"}, "select": "id", "on_miss": "null"}
            )
        },
    )
    result = _run_recovery_case(tmp_path, sync, _adapter(handler))
    assert result.success == 0
    assert counts["post"] == 0
    assert _saved_cursor(tmp_path) is None


@pytest.mark.parametrize("option", ["manage_table", "audit_trail", "idempotency", "diff"])
def test_options_without_batch_support_are_refused(tmp_path: Path, option: str) -> None:
    database = tmp_path / "refused.duckdb"
    _prepare_database(database)
    handler, counts = _batch_handler([])
    sync = _incremental_sync(database)
    options: dict[str, Any] = {}
    if option == "manage_table":
        sync.destination.manage_table = True  # type: ignore[union-attr]
    elif option == "diff":
        sync.sync.incremental_strategy = "diff"
    elif option == "audit_trail":
        options["audit_trail"] = object()
    else:
        sync.sync.idempotency_key = "{{ row.id }}"
        options["idempotency_ledger"] = object()
    with pytest.raises(ValueError, match=f"{option}.*use mode: realtime"):
        _run_recovery_case(tmp_path, sync, _adapter(handler), **options)
    assert counts["post"] == 0


def test_a_transient_poll_error_does_not_end_a_long_wait(tmp_path: Path) -> None:
    database = tmp_path / "transient.duckdb"
    _prepare_database(database)
    handler, counts = _batch_handler([])
    failures = {"/v1/messages/batches/msgbatch_test": 2}

    def flaky(request: httpx.Request) -> httpx.Response:
        if failures.get(request.url.path, 0):
            failures[request.url.path] -= 1
            return httpx.Response(503, request=request)
        return handler(request)

    sync = _incremental_sync(
        database, retry={"max_attempts": 3, "initial_backoff": 0, "max_backoff": 0}
    )
    result = _run_recovery_case(tmp_path, sync, _adapter(flaky))
    assert result.success == 2
    assert counts["post"] == 1
    assert failures["/v1/messages/batches/msgbatch_test"] == 0


@pytest.mark.parametrize("change", ["table", "mask"])
def test_paid_results_are_not_delivered_under_changed_settings(tmp_path: Path, change: str) -> None:
    database = tmp_path / "changed.duckdb"
    _prepare_database(database)
    clock = [datetime(2000, 1, 1, tzinfo=timezone.utc)]
    handler, counts = _batch_handler([], crash_on_first_poll=True)
    sync = _incremental_sync(database)
    with pytest.raises(_Killed):
        _run_recovery_case(tmp_path, sync, _adapter(handler), clock=lambda: clock[0])
    clock[0] += timedelta(seconds=301)

    if change == "table":
        changed = _incremental_sync(database)
        changed.destination.table = "other_users"  # type: ignore[union-attr]
    else:
        changed = _incremental_sync(database, mask={"secret": "hash"})
    with pytest.raises(AiBatchFingerprintMismatchError, match="different configuration"):
        _run_recovery_case(tmp_path, changed, _adapter(handler), clock=lambda: clock[0])

    # Restoring the settings, even with other pacing, finishes the same batch.
    restored = _incremental_sync(database, poll_interval="5s", batch_size=1)
    result = _run_recovery_case(tmp_path, restored, _adapter(handler), clock=lambda: clock[0])
    assert result.success == 2
    assert counts["post"] == 1


@pytest.mark.parametrize(
    ("outcome", "cursor"),
    [
        # Skipped on purpose: finished, or every run would pay for these rows again.
        ({"success": 1, "skipped": 1, "skipped_no_match": 1}, "2"),
        # One failure that the destination did not attribute to a row: nothing is certain.
        ({"success": 1, "failed": 1}, None),
        # Row 2 was never attempted.
        ({"success": 1, "skipped": 1, "unattempted": [1]}, "1"),
    ],
)
def test_the_watermark_follows_what_the_destination_reported(
    tmp_path: Path, outcome: dict[str, Any], cursor: str | None
) -> None:
    class _Reports(DuckDBDestination):
        def load(self, records: list[dict[str, Any]], config: Any, options: Any) -> SyncResult:
            return SyncResult(**outcome)

    handler, _ = _batch_handler([])
    sync = _incremental_sync(tmp_path / "unused.duckdb", on_error="skip")
    _run_recovery_case(tmp_path, sync, _adapter(handler), destination=_Reports())
    assert _saved_cursor(tmp_path) == cursor


def test_every_write_option_is_bound_to_a_pending_batch_but_pacing_is_not(tmp_path: Path) -> None:
    def scope(**changes: Any) -> dict[str, Any]:
        sync = _incremental_sync(tmp_path / "unused.duckdb")
        for name, value in changes.items():
            setattr(sync.sync, name, value)
        return batch_delivery_scope(sync)

    base = scope()
    assert scope(write_policy="fill_empty") != base
    assert scope(write_policy_overrides={"secret": "fill_empty"}) != base
    assert scope(match_policy="update_only") != base
    assert scope(batch_size=7, on_error="skip") == base
