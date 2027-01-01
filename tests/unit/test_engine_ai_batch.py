from __future__ import annotations

import hashlib
import json
import threading
from collections.abc import Iterator
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from drt.ai.contract import (
    AiBatchHandle,
    AiBatchResult,
    AiBatchStatus,
    AiOutcome,
    AiProviderError,
    AiRequest,
    AiUsage,
    FakeAiClient,
)
from drt.config.ai import AiConfig
from drt.config.base import RetryConfig
from drt.config.credentials import BigQueryProfile
from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.engine.ai_batch import AiBatchLifecycle, PreparedAiBatchRow, batch_config_fingerprint
from drt.engine.observer import NullObserver
from drt.engine.sync import run_sync
from drt.state.ai import AiCacheEntry
from drt.state.ai_batch import (
    AiBatchFingerprintMismatchError,
    LocalAiBatchStore,
)


def _config(**overrides: Any) -> AiConfig:
    value: dict[str, Any] = {
        "provider": "anthropic",
        "mode": "batch",
        "model": "claude-test",
        "prompt": "label {{ row.id }}",
        "output_schema": {
            "type": "object",
            "properties": {"label": {"type": "string"}},
            "required": ["label"],
            "additionalProperties": False,
        },
        "batch": {"max_requests": 10, "poll_interval": "1s"},
        "auth": {"api_key_env": "TEST_BATCH_KEY"},
    }
    value.update(overrides)
    return AiConfig.model_validate(value)


class _BatchClient(FakeAiClient):
    def __init__(self, *, statuses: list[str] | None = None, outcome: str = "success") -> None:
        super().__init__(estimated_tokens=1)
        self.submit_calls = 0
        self.status_calls = 0
        self.result_calls = 0
        self.requests_by_id: list[str] = []
        self.statuses = iter(statuses or ["ended"])
        self.stop_event: threading.Event | None = None
        self.outcome = outcome

    def submit_batch(self, requests: list[tuple[str, AiRequest]]) -> AiBatchHandle:
        self.submit_calls += 1
        self.requests_by_id = [custom_id for custom_id, _ in requests]
        return AiBatchHandle("msgbatch_test")

    def retrieve_batch_status(self, batch_id: str) -> AiBatchStatus:
        self.status_calls += 1
        status = next(self.statuses, "ended")
        if self.stop_event is not None and status == "in_progress":
            self.stop_event.set()
        return AiBatchStatus(batch_id, status)

    def stream_batch_results(
        self, batch_id: str, custom_ids: set[str], output_schema: dict[str, Any]
    ) -> Iterator[AiBatchResult]:
        del batch_id, output_schema
        self.result_calls += 1
        return iter(
            [
                AiBatchResult(
                    custom_id,
                    AiOutcome(
                        self.outcome,  # type: ignore[arg-type]
                        output={"label": custom_id[-4:]} if self.outcome == "success" else None,
                        usage=AiUsage(input_tokens=1, output_tokens=1),
                    ),
                )
                for custom_id in sorted(custom_ids)
            ]
        )


def _lifecycle(
    tmp_path: Path,
    client: _BatchClient,
    *,
    config: AiConfig | None = None,
    cache: Any = None,
    clock: Any = None,
    stop_event: threading.Event | None = None,
    sleep: Any = None,
    cache_warning_reporter: Any = None,
) -> AiBatchLifecycle:
    return AiBatchLifecycle(
        sync_name="enrich",
        run_id="run-1",
        config=config or _config(),
        adapter=client,
        store=LocalAiBatchStore(tmp_path, clock=clock),
        cache=cache,
        retry_config=RetryConfig(max_attempts=1, initial_backoff=0, max_backoff=0),
        identity_fields=["id"],
        upsert_key=["id"],
        request_fingerprint=lambda request: request.prompt,
        identity_digest=lambda row, fields: (
            hashlib.sha256(str(row[fields[0]]).encode()).hexdigest() if fields else None
        ),
        output_is_valid=lambda output, schema: (
            isinstance(output, dict) and isinstance(output.get("label"), str)
        ),
        stop_event=stop_event,
        clock=clock,
        sleep=sleep,
        cache_warning_reporter=cache_warning_reporter,
    )


def _row(identifier: int | None = 1, secret: str = "masked-only") -> PreparedAiBatchRow:
    return PreparedAiBatchRow(
        {"id": identifier, "secret": secret},
        {"id": identifier, "secret": "raw-secret"},
        str(identifier),
    )


def test_batch_persists_id_and_resumes_without_a_second_submission(tmp_path: Path) -> None:
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    client = _BatchClient()
    first = _lifecycle(tmp_path, client, clock=lambda: now)
    first.execute([_row()])
    assert client.submit_calls == 1

    second = _lifecycle(tmp_path, client, clock=lambda: now + timedelta(seconds=301))
    resumed = second.execute([])
    assert resumed.successes[0].row["ai"]["label"]
    assert client.submit_calls == 1
    assert client.result_calls == 2


def test_batch_maps_output_columns_and_can_omit_ai_object(tmp_path: Path) -> None:
    client = _BatchClient()
    config = _config(output_columns={"label": "ai_label"}, include_ai=False)
    lifecycle = _lifecycle(tmp_path, client, config=config)

    result = lifecycle.execute([_row()])

    assert result.successes[0].row["id"] == 1
    assert result.successes[0].row["secret"] == "masked-only"
    assert isinstance(result.successes[0].row["ai_label"], str)
    assert "ai" not in result.successes[0].row


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ([_row(None)], "non-NULL"),
        ([_row(1), _row(1)], "duplicate"),
    ],
)
def test_invalid_upsert_keys_are_refused_before_provider_submission(
    tmp_path: Path, rows: list[PreparedAiBatchRow], message: str
) -> None:
    client = _BatchClient()
    with pytest.raises(ValueError, match=message):
        _lifecycle(tmp_path, client).execute(rows)
    assert client.submit_calls == 0


def test_polling_with_main_sidecar_claim_completes_within_lease(tmp_path: Path) -> None:
    current = [datetime(2026, 1, 1, tzinfo=timezone.utc)]
    client = _BatchClient(statuses=["in_progress", "ended"])

    def clock() -> datetime:
        return current[0]

    def sleep(seconds: float) -> None:
        current[0] += timedelta(seconds=seconds)

    execution = _lifecycle(
        tmp_path,
        client,
        config=_config(batch={"max_requests": 10, "poll_interval": "1s"}),
        clock=clock,
        sleep=sleep,
    ).execute([_row()])
    assert execution.successes
    assert current[0] > datetime(2026, 1, 1, tzinfo=timezone.utc)
    record = LocalAiBatchStore(tmp_path, clock=clock).get("enrich")
    assert record is not None and record.state == "ended"


def test_polling_longer_than_lease_keeps_ownership_with_fake_clock(tmp_path: Path) -> None:
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    current = [start]
    client = _BatchClient(statuses=["in_progress"] * 305 + ["ended"])

    def clock() -> datetime:
        return current[0]

    def sleep(seconds: float) -> None:
        current[0] += timedelta(seconds=seconds)

    execution = _lifecycle(
        tmp_path,
        client,
        config=_config(batch={"max_requests": 10, "poll_interval": "1s"}),
        clock=clock,
        sleep=sleep,
    ).execute([_row()])

    assert current[0] > start + timedelta(seconds=300)
    assert execution.successes
    record = LocalAiBatchStore(tmp_path, clock=clock).get("enrich")
    assert record is not None and record.state == "ended"
    assert record.lease is not None
    assert datetime.fromisoformat(record.lease.expires_at) > current[0]


def test_non_creation_submission_failure_is_scrubbed_for_a_safe_retry(tmp_path: Path) -> None:
    class _RejectedClient(_BatchClient):
        def submit_batch(self, requests: list[tuple[str, AiRequest]]) -> AiBatchHandle:
            self.submit_calls += 1
            raise AiProviderError(
                "rejected", request_sent=True, status_code=400, error_code="fatal"
            )

    client = _RejectedClient()
    with pytest.raises(AiProviderError):
        _lifecycle(tmp_path, client).execute([_row()])
    record = LocalAiBatchStore(tmp_path).get("enrich")
    assert record is not None and record.state == "expired" and not record.custom_id_manifest


def test_poll_interval_is_not_a_batch_fingerprint_field() -> None:
    assert batch_config_fingerprint(
        _config(batch={"max_requests": 10, "poll_interval": "1s"})
    ) == batch_config_fingerprint(_config(batch={"max_requests": 10, "poll_interval": "10m"}))


def test_default_output_features_preserve_v15_batch_fingerprint() -> None:
    config = _config()
    legacy_payload = {
        "provider": config.provider,
        "mode": config.mode,
        "model": config.model,
        "prompt": config.prompt,
        "prompt_file": config.prompt_file,
        "prompt_source": None,
        "context": [block.model_dump(mode="json") for block in config.context],
        "output_schema": config.output_schema,
        "max_output_tokens": config.max_output_tokens,
        "prompt_cache": config.prompt_cache,
        "delivery": None,
    }
    expected = hashlib.sha256(
        json.dumps(legacy_payload, sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()

    assert config.output_columns == {}
    assert config.include_ai is True
    assert batch_config_fingerprint(config) == expected


def test_moving_the_api_key_variable_does_not_strand_a_pending_batch() -> None:
    assert batch_config_fingerprint(
        _config(auth={"api_key_env": "OLD_KEY"})
    ) == batch_config_fingerprint(_config(auth={"api_key_env": "NEW_KEY"}))


def test_delivery_unknown_blocks_resubmission(tmp_path: Path) -> None:
    class _UnknownClient(_BatchClient):
        def submit_batch(self, requests: list[tuple[str, AiRequest]]) -> AiBatchHandle:
            self.submit_calls += 1
            raise AiProviderError("unknown", request_sent=True, error_code="delivery_unknown")

    client = _UnknownClient()
    with pytest.raises(ValueError, match="delivery-unknown.*did not resubmit"):
        _lifecycle(tmp_path, client).execute([_row()])
    with pytest.raises(ValueError, match="submission_unknown"):
        _lifecycle(tmp_path, client).execute([])
    assert client.submit_calls == 1


def test_config_change_refuses_pending_batch(tmp_path: Path) -> None:
    client = _BatchClient()
    _lifecycle(tmp_path, client).execute([_row()])
    changed = _config(model="claude-changed")
    with pytest.raises(AiBatchFingerprintMismatchError):
        _lifecycle(tmp_path, client, config=changed).execute([])
    assert client.submit_calls == 1


def _provider_error(**fields: Any) -> AiProviderError:
    return AiProviderError("injected", **fields)


def _fail_submit(error: BaseException) -> type[_BatchClient]:
    class _Client(_BatchClient):
        def submit_batch(self, requests: list[tuple[str, AiRequest]]) -> AiBatchHandle:
            self.submit_calls += 1
            raise error

    return _Client


@pytest.mark.parametrize(
    ("error", "state"),
    [
        (
            AiProviderError("400", request_sent=True, status_code=400, error_code="fatal"),
            "expired",
        ),
        (
            AiProviderError("429", request_sent=True, status_code=429, error_code="retryable"),
            "expired",
        ),
        (_provider_error(request_sent=False, error_code="retryable"), "expired"),
        (ValueError("too large"), "expired"),
        (RuntimeError("missing key"), "expired"),
        (
            AiProviderError("408", request_sent=True, status_code=408, error_code="fatal"),
            "submission_unknown",
        ),
        (
            AiProviderError("302", request_sent=True, status_code=302, error_code="fatal"),
            "submission_unknown",
        ),
        (
            AiProviderError("odd", request_sent=True, error_code="invalid_response"),
            "submission_unknown",
        ),
        (OSError("unclassified"), "submission_unknown"),
        (TypeError("unclassified"), "submission_unknown"),
    ],
)
def test_only_proven_non_creation_can_be_submitted_again(
    tmp_path: Path, error: Exception, state: str
) -> None:
    client = _fail_submit(error)()
    with pytest.raises((AiProviderError, ValueError, RuntimeError)):
        _lifecycle(tmp_path, client).execute([_row()])
    record = LocalAiBatchStore(tmp_path).get("enrich")
    assert record is not None and record.state == state

    retry = _BatchClient()
    if state in {"prepared", "expired"}:
        assert _lifecycle(tmp_path, retry).execute([_row()]).successes
        assert retry.submit_calls == 1
    else:
        with pytest.raises(ValueError, match="submission_unknown"):
            _lifecycle(tmp_path, retry).execute([_row()])
        assert retry.submit_calls == 0


def test_a_process_killed_during_submission_is_never_resubmitted(tmp_path: Path) -> None:
    now = [datetime(2026, 1, 1, tzinfo=timezone.utc)]
    killed = _fail_submit(KeyboardInterrupt())()
    with pytest.raises(KeyboardInterrupt):
        _lifecycle(tmp_path, killed, clock=lambda: now[0]).execute([_row()])
    retry = _BatchClient()
    for wait in (1, 301, 86_400):
        now[0] += timedelta(seconds=wait)
        with pytest.raises((RuntimeError, ValueError)):
            _lifecycle(tmp_path, retry, clock=lambda: now[0]).execute([_row()])
    assert retry.submit_calls == 0
    record = LocalAiBatchStore(tmp_path, clock=lambda: now[0]).get("enrich")
    assert record is not None and record.state == "submission_unknown"


def test_an_upload_within_the_lease_still_saves_the_batch_id(tmp_path: Path) -> None:
    now = [datetime(2026, 1, 1, tzinfo=timezone.utc)]

    class _Slow(_BatchClient):
        def submit_batch(self, requests: list[tuple[str, AiRequest]]) -> AiBatchHandle:
            now[0] += timedelta(seconds=60)
            return super().submit_batch(requests)

    client = _Slow()
    assert _lifecycle(tmp_path, client, clock=lambda: now[0]).execute([_row()]).successes
    record = LocalAiBatchStore(tmp_path, clock=lambda: now[0]).get("enrich")
    assert record is not None and record.batch_id == "msgbatch_test"


def test_an_unsaved_batch_id_is_reported_to_the_operator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _BatchClient()
    lifecycle = _lifecycle(tmp_path, client)
    original = lifecycle.store.transition

    def fail_accept(sync_name: str, **kwargs: Any) -> Any:
        if kwargs["to_state"] == "accepted":
            raise OSError("disk full")
        return original(sync_name, **kwargs)

    monkeypatch.setattr(lifecycle.store, "transition", fail_accept)
    with pytest.raises(RuntimeError, match="msgbatch_test.*Do not resubmit"):
        lifecycle.execute([_row()])


def test_a_prepared_snapshot_is_rebuilt_from_fresh_rows(tmp_path: Path) -> None:
    client = _fail_submit(RuntimeError("missing key"))()
    with pytest.raises(RuntimeError, match="missing key"):
        _lifecycle(tmp_path, client).execute([_row(1)])
    # Neither the changed model nor the old snapshot matters: nothing was sent.
    retry = _BatchClient()
    execution = _lifecycle(tmp_path, retry, config=_config(model="claude-changed")).execute(
        [_row(9)]
    )
    assert [item.row["id"] for item in execution.successes] == [9]
    assert retry.submit_calls == 1


def test_crash_after_preparing_before_submission_is_recovered_atomically(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = _BatchClient()
    first = _lifecycle(tmp_path, client)

    def crash_before_claim(record: Any) -> Any:
        del record
        raise KeyboardInterrupt

    monkeypatch.setattr(first, "_claim", crash_before_claim)
    with pytest.raises(KeyboardInterrupt):
        first.execute([_row(1)])
    prepared = LocalAiBatchStore(tmp_path).get("enrich")
    assert prepared is not None and prepared.state == "prepared"

    retry = _BatchClient()
    execution = _lifecycle(tmp_path, retry).execute([_row(2)])

    assert [item.row["id"] for item in execution.successes] == [2]
    assert retry.submit_calls == 1
    current = LocalAiBatchStore(tmp_path).get("enrich")
    assert current is not None and current.state == "ended"
    assert current.custom_id_secret != prepared.custom_id_secret
    assert current.fencing_token > prepared.fencing_token


def test_stop_while_waiting_to_retry_leaves_nothing_ambiguous(tmp_path: Path) -> None:
    stop_event = threading.Event()

    class _Limited(_BatchClient):
        def submit_batch(self, requests: list[tuple[str, AiRequest]]) -> AiBatchHandle:
            stop_event.set()
            raise AiProviderError("429", request_sent=True, status_code=429, error_code="retryable")

    lifecycle = _lifecycle(tmp_path, _Limited(), stop_event=stop_event)
    lifecycle.retry_config = RetryConfig(max_attempts=3, initial_backoff=1, max_backoff=1)
    assert lifecycle.execute([_row()]).interrupted
    record = LocalAiBatchStore(tmp_path).get("enrich")
    assert record is not None and record.state == "expired"


def test_snapshot_round_trips_warehouse_types(tmp_path: Path) -> None:
    row = {
        "id": 1,
        "at": datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=timezone.utc),
        "day": date(2026, 1, 2),
        "clock": time(3, 4, 5),
        "amount": Decimal("10.10"),
        "uid": UUID("12345678-1234-5678-1234-567812345678"),
        "raw": b"\x00\xff",
        "nested": {"items": [Decimal("1.0"), None, True]},
    }
    prepared = PreparedAiBatchRow(row, row, "1")
    execution = _lifecycle(tmp_path, _BatchClient()).execute([prepared])
    delivered = dict(execution.successes[0].row)
    delivered.pop("ai")
    assert delivered == row
    assert {key: type(value) for key, value in delivered.items()} == {
        key: type(value) for key, value in row.items()
    }


@pytest.mark.parametrize(
    ("value", "message"), [(object(), "cast the column"), ({"$drt_type": "x"}, "reserves the key")]
)
def test_unstorable_values_are_refused_before_submission(
    tmp_path: Path, value: object, message: str
) -> None:
    client = _BatchClient()
    with pytest.raises(ValueError, match=message):
        _lifecycle(tmp_path, client).execute(
            [PreparedAiBatchRow({"id": 1, "value": value}, {"id": 1}, "1")]
        )
    assert client.submit_calls == 0


def test_applied_batch_does_not_block_a_new_config(tmp_path: Path) -> None:
    client = _BatchClient()
    execution = _lifecycle(tmp_path, client).execute([_row()])
    assert execution.lifecycle is not None
    execution.lifecycle.apply()
    changed = _lifecycle(tmp_path, client, config=_config(model="claude-changed"))
    changed.execute([_row(2)])
    assert client.submit_calls == 2


def test_snapshot_contains_masked_values_only(tmp_path: Path) -> None:
    client = _BatchClient()
    _lifecycle(tmp_path, client).execute([_row(secret="[REDACTED]")])
    sidecar = next((tmp_path / ".drt" / "state" / "ai-batch").glob("*.json"))
    payload = json.loads(sidecar.read_text())
    serialized = json.dumps(payload)
    assert "raw-secret" not in serialized
    assert "[REDACTED]" in serialized


def test_stop_while_polling_leaves_batch_resumable(tmp_path: Path) -> None:
    stop_event = threading.Event()
    client = _BatchClient(statuses=["in_progress"])
    client.stop_event = stop_event
    execution = _lifecycle(tmp_path, client, stop_event=stop_event).execute([_row()])
    assert execution.interrupted
    assert client.submit_calls == 1
    record = LocalAiBatchStore(tmp_path).get("enrich")
    assert record is not None
    assert record.batch_id == "msgbatch_test"
    assert record.state == "in_progress"
    assert not execution.successes


def test_more_than_one_provider_batch_is_refused_before_create(tmp_path: Path) -> None:
    client = _BatchClient()
    config = _config(batch={"max_requests": 1, "poll_interval": "1s"})
    with pytest.raises(ValueError, match="more than one provider batch"):
        _lifecycle(tmp_path, client, config=config).execute([_row(1), _row(2)])
    assert client.submit_calls == 0


def test_row_and_token_guards_run_before_create(tmp_path: Path) -> None:
    client = _BatchClient()
    with pytest.raises(ValueError, match="max_rows"):
        _lifecycle(tmp_path, client, config=_config(max_rows=1)).execute([_row(1), _row(2)])
    assert client.submit_calls == 0

    client = _BatchClient()
    client.estimated_tokens = 2
    with pytest.raises(ValueError, match="max_input_tokens"):
        _lifecycle(
            tmp_path,
            client,
            config=_config(max_input_tokens=1),
        ).execute([_row()])
    assert client.submit_calls == 0


def test_cache_hit_is_excluded_from_batch_submission(tmp_path: Path) -> None:
    class _Cache:
        def get(self, sync_name: str, identity: str, *, ttl_seconds: float | None) -> AiCacheEntry:
            del sync_name, identity, ttl_seconds
            return AiCacheEntry("label 1", {"label": "cached"}, "2026-01-01T00:00:00+00:00")

    client = _BatchClient()
    execution = _lifecycle(
        tmp_path,
        client,
        config=_config(skip_unchanged=True),
        cache=_Cache(),
    ).execute([_row()])
    assert execution.successes[0].row["ai"] == {"label": "cached"}
    assert client.submit_calls == 0


def test_cache_read_failure_is_reported_and_treated_as_a_miss(tmp_path: Path) -> None:
    class _BrokenCache:
        def get(self, sync_name: str, identity: str, *, ttl_seconds: float | None) -> None:
            del sync_name, identity, ttl_seconds
            raise OSError("cache backend unavailable")

    failures: list[tuple[str, BaseException]] = []
    client = _BatchClient()
    execution = _lifecycle(
        tmp_path,
        client,
        config=_config(skip_unchanged=True),
        cache=_BrokenCache(),
        cache_warning_reporter=lambda operation, error: failures.append((operation, error)),
    ).execute([_row()])

    assert len(execution.successes) == 1
    assert len(execution.failures) == 0
    assert client.submit_calls == 1
    assert [(operation, type(error)) for operation, error in failures] == [("read", OSError)]


def test_terminal_row_failure_stays_paired_to_its_custom_id(tmp_path: Path) -> None:
    client = _BatchClient(outcome="refusal")
    execution = _lifecycle(tmp_path, client).execute([_row(7)])
    assert not execution.successes
    assert len(execution.failures) == 1
    assert execution.failures[0].row["id"] == 7
    assert execution.failures[0].outcome.kind == "refusal"


def test_dry_run_counts_planned_rows_without_creating_a_batch(tmp_path: Path) -> None:
    class _Source:
        def extract(
            self,
            query: str,
            config: BigQueryProfile,
            *,
            query_tags: dict[str, str] | None = None,
        ) -> Iterator[dict[str, Any]]:
            del query, config, query_tags
            yield {"id": 1}

    class _Destination:
        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            del records, config, sync_options
            raise AssertionError("dry-run must not load the destination")

    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": "target.duckdb",
                "table": "users",
                "mode": "merge",
                "upsert_key": ["id"],
            },
            "sync": {
                "ai": {
                    "provider": "anthropic",
                    "mode": "batch",
                    "model": "claude-test",
                    "prompt": "label {{ row.id }}",
                    "output_schema": {"type": "object", "properties": {}},
                    "batch": {"max_requests": 10, "poll_interval": "1s"},
                }
            },
        }
    )
    client = _BatchClient()
    result = run_sync(
        sync,
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        observer=NullObserver(),
        ai_client=client,
        ai_batch=LocalAiBatchStore(tmp_path),
        ai_entry_point="run",
    )
    assert result.ai_rows == 1
    assert client.submit_calls == 0
    assert not (tmp_path / ".drt" / "state" / "ai-batch" / "enrich.json").exists()


def test_batch_missing_mask_field_fails_before_provider_submission(tmp_path: Path) -> None:
    class _Source:
        def extract(
            self,
            query: str,
            config: BigQueryProfile,
            *,
            query_tags: dict[str, str] | None = None,
        ) -> Iterator[dict[str, Any]]:
            del query, config, query_tags
            yield {"id": 1, "email": "alice@example.com"}

    class _Destination:
        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            del records, config, sync_options
            raise AssertionError("dry-run must not load the destination")

    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": "target.duckdb",
                "table": "users",
                "mode": "merge",
                "upsert_key": ["id"],
            },
            "sync": {
                "mask": {"emali": "redact"},
                "ai": {
                    "provider": "anthropic",
                    "mode": "batch",
                    "model": "claude-test",
                    "prompt": "label {{ row.id }}",
                    "output_schema": {"type": "object", "properties": {}},
                    "batch": {"max_requests": 10, "poll_interval": "1s"},
                },
            },
        }
    )
    client = _BatchClient()

    with pytest.raises(ValueError, match="emali") as exc_info:
        run_sync(
            sync,
            _Source(),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            observer=NullObserver(),
            ai_client=client,
            ai_batch=LocalAiBatchStore(tmp_path),
            ai_entry_point="run",
        )

    assert "alice@example.com" not in str(exc_info.value)
    assert client.submit_calls == 0


@pytest.mark.parametrize("match_policy", ["update_only", "create_only"])
def test_batch_refuses_match_policy_that_can_skip_paid_rows(match_policy: str) -> None:
    with pytest.raises(ValueError, match="match_policy.*paid result"):
        SyncConfig.model_validate(
            {
                "name": "batch_match_policy",
                "model": "SELECT 1 AS id",
                "destination": {
                    "type": "postgres",
                    "host": "localhost",
                    "dbname": "db",
                    "table": "t",
                    "upsert_key": ["id"],
                },
                "sync": {
                    "match_policy": match_policy,
                    "ai": {
                        "provider": "anthropic",
                        "mode": "batch",
                        "model": "claude-test",
                        "prompt": "x",
                        "output_schema": {
                            "type": "object",
                            "properties": {"a": {"type": "string"}},
                            "required": ["a"],
                            "additionalProperties": False,
                        },
                    },
                },
            }
        )
