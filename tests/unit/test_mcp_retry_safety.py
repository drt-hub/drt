"""Focused tests for the three MCP retry-safety presentation surfaces."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from drt.destinations.base import SyncResult
from drt.destinations.row_errors import RowError
from drt.mcp._context import McpContext
from drt.mcp.tools._retry_safety import error_summary, row_error_to_dict
from drt.mcp.tools.get_status import get_status
from drt.mcp.tools.retry import retry
from drt.mcp.tools.run_sync import _progress_summary, run_sync


@pytest.mark.parametrize(
    "message",
    ["Delivery is unknown", "delivery-unknown", "DELIVERY UNKNOWN"],
)
def test_delivery_unknown_wording_is_classified_stably(message: str) -> None:
    error = SimpleNamespace(
        batch_index=3,
        http_status=502,
        timestamp="2026-12-09T00:00:00+00:00",
        error_message=message,
        record_preview="record must not be returned",
    )

    output = row_error_to_dict(error)

    assert output == {
        "batch_index": 3,
        "http_status": 502,
        "timestamp": "2026-12-09T00:00:00+00:00",
        "category": "delivery_unknown",
        "delivery_unknown": True,
    }


@pytest.mark.parametrize(
    ("rows_synced", "rows_failed", "run_failed", "expected"),
    [
        (0, 2, False, "failed"),
        (2, 2, False, "partial"),
        (2, 0, True, "failed"),
        (2, 0, False, "success"),
    ],
)
def test_run_sync_status_distinguishes_all_failed_from_partial(
    rows_synced: int, rows_failed: int, run_failed: bool, expected: str
) -> None:
    result = _progress_summary(
        rows_extracted=rows_synced + rows_failed,
        rows_synced=rows_synced,
        rows_failed=rows_failed,
        rows_skipped=0,
        run_failed=run_failed,
    )

    assert result["status"] == expected
    assert result["rows_synced"] == rows_synced
    assert result["rows_failed"] == rows_failed


def test_exception_summary_is_content_free() -> None:
    secret = "sk_live_exception_secret"

    result = error_summary(RuntimeError(secret))

    assert result == {
        "error_category": "unknown",
        "error_count": 1,
        "error_categories": {"unknown": 1},
    }
    assert secret not in str(result)


def test_run_sync_output_keeps_counts_and_drops_row_runtime_text(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "destination token=sk_live_run_secret"
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs = tmp_path / "syncs"
    syncs.mkdir()
    (syncs / "notify.yml").write_text(
        "name: notify\nmodel: SELECT 1\n"
        "destination:\n  type: rest_api\n  url: https://example.com/hook\n"
    )

    def fake_engine_run(*_args: Any, **_kwargs: Any) -> SyncResult:
        return SyncResult(
            rows_extracted=3,
            success=2,
            failed=1,
            errors=[secret],
            row_errors=[
                RowError(
                    batch_index=2,
                    record_preview=f"{{'token': '{secret}'}}",
                    error_message=f"delivery unknown: {secret}",
                    http_status=504,
                )
            ],
        )

    monkeypatch.setattr("drt.engine.sync.run_sync", fake_engine_run)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    result = run_sync(McpContext(tmp_path), "notify")

    assert result["status"] == "partial"
    assert result["rows_extracted"] == 3
    assert result["rows_synced"] == 2
    assert result["rows_failed"] == 1
    assert result["delivery_unknown_count"] == 1
    assert result["error_categories"] == {"delivery_unknown": 1, "sync_error": 1}
    assert secret not in str(result)
    assert "errors" not in result
    assert "record_preview" not in str(result)


def test_run_sync_surfaces_batch_delivery_unknown_count(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs = tmp_path / "syncs"
    syncs.mkdir()
    (syncs / "notify.yml").write_text(
        "name: notify\nmodel: SELECT 1\n"
        "destination:\n  type: rest_api\n  url: https://example.com/hook\n"
    )

    monkeypatch.setattr(
        "drt.engine.sync.run_sync",
        lambda *_args, **_kwargs: SyncResult(
            rows_extracted=3,
            failed=3,
            errors=["batch delivery is unknown"],
        ),
    )
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    result = run_sync(McpContext(tmp_path), "notify")

    assert result["delivery_unknown_count"] == 3
    assert result["row_errors"] == []


def test_run_sync_surfaces_batch_delivery_unknown_from_failure_metadata(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs = tmp_path / "syncs"
    syncs.mkdir()
    (syncs / "notify.yml").write_text(
        "name: notify\nmodel: SELECT 1\n"
        "destination:\n  type: rest_api\n  url: https://example.com/hook\n"
    )

    def fail_with_unknown_delivery(*_args: Any, **_kwargs: Any) -> None:
        from drt.engine.sync import _attach_sync_failure_metadata

        error = RuntimeError("batch delivery is unknown")
        _attach_sync_failure_metadata(error, SyncResult(rows_extracted=5, success=2))
        raise error

    monkeypatch.setattr("drt.engine.sync.run_sync", fail_with_unknown_delivery)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    result = run_sync(McpContext(tmp_path), "notify")

    assert result["delivery_unknown_count"] == 3
    assert result["rows_synced"] == 2
    assert result["rows_failed"] == 3
    assert result["status"] == "partial"


def test_get_status_uses_dlq_count_capability_without_reading_records(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class CountOnlyDlq:
        def count_delivery_unknown(self, sync_name: str) -> int:
            assert sync_name == "customers"
            return 7

        def read(self, sync_name: str) -> list[Any]:
            raise AssertionError(f"status must not load DLQ records for {sync_name}")

    class States:
        def get_all(self) -> dict[str, Any]:
            return {
                "customers": SimpleNamespace(
                    last_run_at=None,
                    records_synced=0,
                    status="success",
                    last_cursor_value=None,
                    error=None,
                )
            }

    bundle = SimpleNamespace(state=States(), dlq=CountOnlyDlq(), history=SimpleNamespace())
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)
    ctx = SimpleNamespace(
        project_dir=None,
        load_project_for_state=lambda: SimpleNamespace(),
        load_syncs_safe=lambda: SimpleNamespace(
            syncs=[
                SimpleNamespace(
                    name="customers",
                    destination=SimpleNamespace(retry_creates=False),
                    sync=SimpleNamespace(dlq=SimpleNamespace(enabled=True)),
                )
            ],
            errors={},
        ),
    )

    result = get_status(ctx)

    assert result["customers"]["delivery_unknown_count"] == 7
    assert result["customers"]["retry_creates"] is False


def test_get_status_lists_dlq_only_sync_with_delivery_unknown_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class CountOnlyDlq:
        def all_depths(self) -> dict[str, int]:
            return {"orphan": 2}

        def count_delivery_unknown(self, sync_name: str) -> int:
            assert sync_name == "orphan"
            return 1

        def read(self, sync_name: str) -> list[Any]:
            raise AssertionError(f"status must not load DLQ records for {sync_name}")

    class States:
        def get_all(self) -> dict[str, Any]:
            return {}

    bundle = SimpleNamespace(state=States(), dlq=CountOnlyDlq(), history=SimpleNamespace())
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)
    ctx = SimpleNamespace(
        project_dir=None,
        load_project_for_state=lambda: SimpleNamespace(),
        load_syncs_safe=lambda: SimpleNamespace(syncs=[], errors={}),
    )

    result = get_status(ctx)

    assert result["orphan"] == {
        "status": "unknown",
        "delivery_unknown_count": 1,
    }


def test_get_status_removes_state_error_text(monkeypatch: pytest.MonkeyPatch) -> None:
    secret = "destination token=sk_live_status_secret"

    class States:
        def get_all(self) -> dict[str, Any]:
            return {
                "customers": SimpleNamespace(
                    last_run_at=None,
                    records_synced=0,
                    status="failed",
                    last_cursor_value=None,
                    error=secret,
                )
            }

    bundle = SimpleNamespace(state=States(), dlq=SimpleNamespace(), history=SimpleNamespace())
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)
    ctx = SimpleNamespace(
        project_dir=None,
        load_project_for_state=lambda: SimpleNamespace(),
        load_syncs_safe=lambda: SimpleNamespace(syncs=[], errors={}),
    )

    result = get_status(ctx)

    assert secret not in str(result)
    assert result["customers"]["error_category"] == "unknown"
    assert "error" not in result["customers"]


def test_retry_runtime_error_is_content_free(monkeypatch: pytest.MonkeyPatch) -> None:
    secret = "destination token=sk_live_retry_secret"
    sync = SimpleNamespace(destination=SimpleNamespace(retry_creates=True))
    ctx = SimpleNamespace(
        find_sync=lambda _name: sync,
        load_project_for_state=lambda: SimpleNamespace(),
        project_dir=None,
    )
    monkeypatch.setattr(
        "drt.cli.commands.retry.replay_dead_letters",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError(secret)),
    )

    result = retry(ctx, "customers")

    assert secret not in str(result)
    assert result["error_category"] == "unknown"
    assert result["retry_creates"] is True
