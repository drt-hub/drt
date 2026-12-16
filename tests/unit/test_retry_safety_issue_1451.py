"""End-to-end reproductions for the two #1451 retry-safety findings."""

from __future__ import annotations

import csv
import io
from collections.abc import Callable, Iterator
from pathlib import Path

import httpx
import pytest

from drt.config.credentials import BigQueryProfile
from drt.config.models import SyncConfig
from drt.destinations import salesforce_bulk, staged_upload
from drt.destinations.salesforce_bulk import SalesforceBulkDestination
from drt.destinations.staged_upload import StagedUploadDestination
from drt.engine.observer import CompositeObserver, DlqObserver, StatePersistingObserver
from drt.engine.sync import run_sync
from drt.state.dlq import DlqStore
from drt.state.manager import StateManager
from drt.state.watermark import LocalWatermarkStorage

_HTTPX_CLIENT = httpx.Client


class _Source:
    def __init__(self, rows: list[dict[str, object]]) -> None:
        self._rows = rows

    def extract(self, *_args: object, **_kwargs: object) -> Iterator[dict[str, object]]:
        yield from self._rows

    def test_connection(self, *_args: object, **_kwargs: object) -> bool:
        return True


def _client_factory(
    handler: Callable[[httpx.Request], httpx.Response],
) -> Callable[..., httpx.Client]:
    def factory(**kwargs: object) -> httpx.Client:
        return _HTTPX_CLIENT(transport=httpx.MockTransport(handler), **kwargs)

    return factory


def _profile() -> BigQueryProfile:
    return BigQueryProfile(type="bigquery", project="project", dataset="dataset")


def _observer(
    tmp_path: Path,
) -> tuple[CompositeObserver, StateManager, LocalWatermarkStorage, DlqStore]:
    state = StateManager(tmp_path)
    watermark = LocalWatermarkStorage(tmp_path)
    dlq = DlqStore(tmp_path)
    return (
        CompositeObserver(
            [StatePersistingObserver(state, watermark), DlqObserver(dlq, max_records=100)]
        ),
        state,
        watermark,
        dlq,
    )


def _staged_sync(*, name: str = "staged_timeout") -> SyncConfig:
    base = "http://fake.example"
    return SyncConfig.model_validate(
        {
            "name": name,
            "model": "ref('rows')",
            "destination": {
                "type": "staged_upload",
                "format": "jsonl",
                "stage": {
                    "url": f"{base}/upload",
                    "response_extract": {"upload_id": "uploadId"},
                },
                "trigger": {
                    "url": f"{base}/jobs",
                    "response_extract": {"job_id": "jobId"},
                },
                "poll": {
                    "url": f"{base}/jobs/{{{{ job_id }}}}",
                    "interval_seconds": 1,
                    "timeout_seconds": 1,
                },
            },
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "batch_size": 2,
                "on_error": "skip",
            },
        }
    )


def test_staged_upload_timeout_is_delivery_unknown_and_does_not_advance_watermark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reproduce #1451 finding 1 through run_sync()."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/upload":
            return httpx.Response(200, json={"uploadId": "upload-1"}, request=request)
        if request.method == "POST" and request.url.path == "/jobs":
            return httpx.Response(200, json={"jobId": "job-1"}, request=request)
        if request.method == "GET" and request.url.path == "/jobs/job-1":
            return httpx.Response(200, json={"status": "RUNNING"}, request=request)
        raise AssertionError(f"unexpected staged request: {request.method} {request.url}")

    monkeypatch.setattr(staged_upload.httpx, "Client", _client_factory(handler))

    observer, state, watermark, dlq = _observer(tmp_path)
    result = run_sync(
        _staged_sync(),
        _Source([{"id": 1, "updated_at": "2026-12-16T00:00:01"}]),
        StagedUploadDestination(),
        _profile(),
        tmp_path,
        state_manager=state,
        watermark_storage=watermark,
        observer=observer,
    )

    assert result.failed == 1
    assert len(result.row_errors) == 1
    assert watermark.get("staged_timeout") is None
    assert state.get_last_sync("staged_timeout").last_cursor_value is None  # type: ignore[union-attr]
    assert [entry.record["id"] for entry in dlq.read("staged_timeout")] == [1]


def _salesforce_sync(*, name: str = "salesforce_timeout") -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": name,
            "model": "ref('rows')",
            "destination": {
                "type": "salesforce_bulk",
                "instance_url": "http://fake.example",
                "object_name": "Contact",
                "operation": "insert",
                "poll_timeout_seconds": 1,
                "poll_interval_seconds": 1,
                "client_id_env": "SF_CLIENT_ID",
                "client_secret_env": "SF_CLIENT_SECRET",
                "username_env": "SF_USERNAME",
                "password_env": "SF_PASSWORD",
            },
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "batch_size": 2,
                "on_error": "skip",
            },
        }
    )


def test_salesforce_bulk_poll_timeout_is_delivery_unknown_without_auto_resend(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reproduce #1451 finding 2 through the engine's staged finalize path."""
    for name, value in {
        "SF_CLIENT_ID": "client",
        "SF_CLIENT_SECRET": "secret",
        "SF_USERNAME": "user@example.com",
        "SF_PASSWORD": "password",
    }.items():
        monkeypatch.setenv(name, value)

    uploaded_rows: list[dict[str, str]] = []

    jobs_created = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal jobs_created
        path = request.url.path
        if request.method == "POST" and path == "/services/oauth2/token":
            return httpx.Response(200, json={"access_token": "token"}, request=request)
        if request.method == "POST" and path == "/services/data/v58.0/jobs/ingest":
            jobs_created += 1
            return httpx.Response(200, json={"id": f"job-{jobs_created}"}, request=request)
        if request.method == "PUT" and path.endswith("/batches"):
            uploaded_rows.extend(csv.DictReader(io.StringIO(request.content.decode())))
            return httpx.Response(201, request=request)
        if request.method == "PATCH" and "/services/data/v58.0/jobs/ingest/" in path:
            return httpx.Response(200, json={}, request=request)
        if request.method == "GET" and path.endswith("/job-1"):
            return httpx.Response(200, json={"state": "InProgress"}, request=request)
        if request.method == "GET" and path.endswith("/job-2"):
            return httpx.Response(
                200,
                json={
                    "state": "JobComplete",
                    "numberRecordsProcessed": 1,
                    "numberRecordsFailed": 0,
                },
                request=request,
            )
        raise AssertionError(f"unexpected Salesforce request: {request.method} {request.url}")

    monkeypatch.setattr(salesforce_bulk.httpx, "Client", _client_factory(handler))

    observer, state, watermark, dlq = _observer(tmp_path)
    sync = _salesforce_sync()
    rows = [{"Name": "Ada", "updated_at": "2026-12-16T00:00:01"}]

    result = run_sync(
        sync,
        _Source(rows),
        SalesforceBulkDestination(),
        _profile(),
        tmp_path,
        state_manager=state,
        watermark_storage=watermark,
        observer=observer,
    )

    assert uploaded_rows == [{"Name": "Ada", "updated_at": "2026-12-16T00:00:01"}]
    assert (result.success, result.failed) == (0, 1)
    assert "delivery is unknown" in result.row_errors[0].error_message.lower()
    assert jobs_created == 1  # no second ingest job was sent by the poll path
    assert watermark.get("salesforce_timeout") is None
    assert [entry.record["Name"] for entry in dlq.read("salesforce_timeout")] == ["Ada"]
