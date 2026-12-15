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


def _run_mcp_sync(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
    engine_run: Any,
) -> dict[str, Any]:
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs = tmp_path / "syncs"
    syncs.mkdir()
    (syncs / "notify.yml").write_text(
        "name: notify\nmodel: SELECT 1\n"
        "destination:\n  type: rest_api\n  url: https://example.com/hook\n"
    )
    monkeypatch.setattr("drt.engine.sync.run_sync", engine_run)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())
    return run_sync(McpContext(tmp_path), "notify")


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


def test_run_sync_counts_row_errors_without_ambiguous_batch(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = _run_mcp_sync(
        tmp_path,
        monkeypatch,
        lambda *_args, **_kwargs: SyncResult(
            rows_extracted=4,
            success=2,
            failed=2,
            row_errors=[
                RowError(
                    batch_index=0,
                    record_preview="row",
                    error_message="delivery is unknown",
                    http_status=502,
                ),
                RowError(
                    batch_index=1,
                    record_preview="row",
                    error_message="validation failed",
                    http_status=400,
                ),
            ],
        ),
    )

    assert result["status"] == "partial"
    assert result["rows_failed"] == 2
    assert result["delivery_unknown_count"] == 1
    assert (
        result["rows_synced"] + result["rows_failed"] + result["rows_skipped"]
        <= result["rows_extracted"]
    )


def test_run_sync_counts_only_a_raised_ambiguous_batch(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_with_unknown_delivery(*_args: Any, **_kwargs: Any) -> None:
        from drt.engine.sync import _attach_sync_failure_metadata

        error = RuntimeError("batch delivery is unknown")
        _attach_sync_failure_metadata(error, SyncResult(rows_extracted=5, success=2))
        raise error

    result = _run_mcp_sync(tmp_path, monkeypatch, fail_with_unknown_delivery)

    assert result["status"] == "partial"
    assert result["rows_failed"] == 3
    assert result["delivery_unknown_count"] == 3
    assert (
        result["rows_synced"] + result["rows_failed"] + result["rows_skipped"]
        <= result["rows_extracted"]
    )


def test_run_sync_adds_ambiguous_batch_to_existing_row_errors(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_with_mixed_errors(*_args: Any, **_kwargs: Any) -> None:
        from drt.engine.sync import _attach_sync_failure_metadata

        error = RuntimeError("batch delivery is unknown")
        _attach_sync_failure_metadata(
            error,
            SyncResult(
                rows_extracted=7,
                success=2,
                failed=1,
                row_errors=[
                    RowError(
                        batch_index=0,
                        record_preview="row",
                        error_message="delivery is unknown",
                        http_status=502,
                    )
                ],
            ),
        )
        raise error

    result = _run_mcp_sync(tmp_path, monkeypatch, fail_with_mixed_errors)

    assert result["status"] == "partial"
    assert result["rows_failed"] == 5
    assert result["delivery_unknown_count"] == 5
    assert (
        result["rows_synced"] + result["rows_failed"] + result["rows_skipped"]
        <= result["rows_extracted"]
    )


def test_run_sync_keeps_zero_row_counts_when_failure_precedes_extraction(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_before_extraction(*_args: Any, **_kwargs: Any) -> None:
        from drt.engine.sync import _attach_sync_failure_metadata

        error = RuntimeError("batch delivery is unknown")
        _attach_sync_failure_metadata(error, SyncResult())
        raise error

    result = _run_mcp_sync(tmp_path, monkeypatch, fail_before_extraction)

    assert result["status"] == "failed"
    assert result["rows_extracted"] == 0
    assert result["rows_synced"] == 0
    assert result["rows_failed"] == 0
    assert result["rows_skipped"] == 0
    assert result["delivery_unknown_count"] == 0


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


def test_run_sync_surfaces_staged_job_timeout_as_delivery_unknown(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine.sync import _mark_staged_finalize_result

    def staged_timeout(*_args: Any, **_kwargs: Any) -> SyncResult:
        result = SyncResult(
            rows_extracted=3,
            failed=3,
            errors=["Delivery is unknown: Poll timed out after 5s (last status: RUNNING)"],
        )
        _mark_staged_finalize_result(result)
        return result

    result = _run_mcp_sync(tmp_path, monkeypatch, staged_timeout)

    assert result["status"] == "failed"
    assert result["rows_failed"] == 3
    assert result["delivery_unknown_count"] == 3


def test_run_sync_surfaces_raised_staged_job_timeout_as_delivery_unknown(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.destinations.retry import DeliveryUnknownTimeout
    from drt.engine.sync import _attach_sync_failure_metadata, _mark_staged_finalize_timeout

    def staged_timeout(*_args: Any, **_kwargs: Any) -> None:
        error = DeliveryUnknownTimeout(
            "Salesforce ingest job poll", cause=TimeoutError("timed out")
        )
        _mark_staged_finalize_timeout(error)
        _attach_sync_failure_metadata(error, SyncResult(rows_extracted=3))
        raise error

    result = _run_mcp_sync(tmp_path, monkeypatch, staged_timeout)

    assert result["status"] == "failed"
    assert result["rows_failed"] == 3
    assert result["delivery_unknown_count"] == 3


def test_run_sync_does_not_mark_read_only_staged_timeout_as_delivery_unknown(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine.sync import _mark_staged_finalize_result

    def lookup_timeout(*_args: Any, **_kwargs: Any) -> SyncResult:
        result = SyncResult(
            rows_extracted=3,
            failed=3,
            errors=["Salesforce query job did not complete within 5s"],
        )
        _mark_staged_finalize_result(result)
        return result

    result = _run_mcp_sync(tmp_path, monkeypatch, lookup_timeout)

    assert result["status"] == "failed"
    assert result["rows_failed"] == 3
    assert result["delivery_unknown_count"] == 0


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


def _status_context(
    bundle: Any,
    *,
    syncs: list[Any] | None = None,
    errors: dict[str, Any] | None = None,
) -> Any:
    return SimpleNamespace(
        project_dir=None,
        load_project_for_state=lambda: SimpleNamespace(),
        load_syncs_safe=lambda: SimpleNamespace(syncs=syncs or [], errors=errors or {}),
    )


def _status_state(*, status: str = "success", error: str | None = None) -> Any:
    return SimpleNamespace(
        last_run_at=None,
        records_synced=0,
        status=status,
        last_cursor_value=None,
        error=error,
    )


def test_get_status_summarizes_project_load_failures_without_runtime_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "warehouse password=sk_status_project"
    monkeypatch.setattr(
        "drt.state.factory.build_state_bundle",
        lambda *_: (_ for _ in ()).throw(RuntimeError(secret)),
    )

    result = get_status(_status_context(SimpleNamespace()))

    assert result == {
        "error_category": "unknown",
        "error_count": 1,
        "error_categories": {"unknown": 1},
    }
    assert secret not in str(result)


def test_get_status_summarizes_safe_sync_load_failures_without_runtime_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "invalid token=sk_status_syncs"
    bundle = SimpleNamespace(
        state=SimpleNamespace(get_all=lambda: {}),
        dlq=SimpleNamespace(all_depths=lambda: {}),
        history=SimpleNamespace(),
    )
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)
    ctx = _status_context(bundle)
    ctx.load_syncs_safe = lambda: (_ for _ in ()).throw(RuntimeError(secret))

    result = get_status(ctx)

    assert result["error_category"] == "unknown"
    assert secret not in str(result)


def test_get_status_falls_back_to_dlq_records_and_degrades_count_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class ReadOnlyDlq:
        def read(self, sync_name: str) -> list[Any]:
            assert sync_name == "fallback"
            return [SimpleNamespace(error_message="delivery unknown")]

    state = _status_state()
    bundle = SimpleNamespace(
        state=SimpleNamespace(get_all=lambda: {"fallback": state}),
        dlq=ReadOnlyDlq(),
        history=SimpleNamespace(),
    )
    syncs = [
        SimpleNamespace(
            name="fallback",
            destination=SimpleNamespace(retry_creates=False),
            sync=SimpleNamespace(dlq=SimpleNamespace(enabled=True)),
        ),
    ]

    class BrokenCountDlq(ReadOnlyDlq):
        def all_depths(self) -> dict[str, int]:
            return {}

        def count_delivery_unknown(self, sync_name: str) -> int:
            raise RuntimeError(f"count failed for {sync_name}")

    bundle.dlq = BrokenCountDlq()

    # The fallback path is deliberately a backend without the optional count
    # method; a separate test proves a failing optional count is per-sync.
    class MixedDlq(BrokenCountDlq):
        def __getattribute__(self, name: str) -> Any:
            if name == "count_delivery_unknown":
                raise AttributeError(name)
            return super().__getattribute__(name)

    bundle.dlq = MixedDlq()
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)
    result = get_status(_status_context(bundle, syncs=syncs))

    assert result["fallback"]["delivery_unknown_count"] == 1


def test_get_status_reports_none_when_optional_dlq_count_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Dlq:
        def all_depths(self) -> dict[str, int]:
            return {"customers": 1, "healthy": 1}

        def count_delivery_unknown(self, sync_name: str) -> int:
            if sync_name == "customers":
                raise RuntimeError("backend unavailable")
            return 4

    state = _status_state()
    bundle = SimpleNamespace(
        state=SimpleNamespace(get_all=lambda: {"customers": state, "healthy": state}),
        dlq=Dlq(),
        history=SimpleNamespace(),
    )
    syncs = [
        SimpleNamespace(
            name=name,
            destination=SimpleNamespace(retry_creates=False),
            sync=SimpleNamespace(dlq=SimpleNamespace(enabled=True)),
        )
        for name in ("customers", "healthy")
    ]
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)

    result = get_status(_status_context(bundle, syncs=syncs))

    assert result["customers"]["delivery_unknown_count"] is None
    assert result["customers"]["status"] == "success"
    assert result["healthy"]["delivery_unknown_count"] == 4


def test_get_status_reports_dlq_listing_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    state = _status_state()
    bundle = SimpleNamespace(
        state=SimpleNamespace(get_all=lambda: {"customers": state}),
        dlq=SimpleNamespace(all_depths=lambda: (_ for _ in ()).throw(RuntimeError("dlq down"))),
        history=SimpleNamespace(),
    )
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)

    result = get_status(_status_context(bundle))

    assert result["error"] == "DLQ unavailable"
    assert result["error_category"] == "unknown"


def test_get_status_reports_unparseable_state_and_dlq_only_syncs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _status_state(status="failed", error="secret validation detail")

    class Dlq:
        def all_depths(self) -> dict[str, int]:
            return {"orphan": 2}

        def count_delivery_unknown(self, name: str) -> int:
            assert name == "orphan"
            return 2

    bundle = SimpleNamespace(
        state=SimpleNamespace(get_all=lambda: {"broken": state}),
        dlq=Dlq(),
        history=SimpleNamespace(),
    )
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)
    ctx = _status_context(bundle, errors={"broken": ["invalid yaml"]})

    result = get_status(ctx)
    assert result["broken"] == {
        "last_run_at": None,
        "records_synced": 0,
        "status": "unparseable",
        "last_cursor_value": None,
        "error_category": "unknown",
        "error_count": 1,
        "error_categories": {"unknown": 1},
        "unparseable": True,
    }
    assert result["orphan"] == {"status": "unknown", "delivery_unknown_count": 2}
    assert "secret validation detail" not in str(result)


def test_get_status_specific_unparseable_and_unknown_syncs(monkeypatch: pytest.MonkeyPatch) -> None:
    bundle = SimpleNamespace(
        state=SimpleNamespace(get_all=lambda: {}),
        dlq=SimpleNamespace(all_depths=lambda: {"orphan": 1}, count_delivery_unknown=lambda _: 1),
        history=SimpleNamespace(),
    )
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)
    ctx = _status_context(bundle, errors={"broken": ["bad"]})

    all_status = get_status(ctx)
    broken = get_status(ctx, sync_name="broken")
    orphan = get_status(ctx, sync_name="orphan")

    assert all_status["broken"]["unparseable"] is True
    assert broken["broken"]["unparseable"] is True
    assert broken["broken"]["error_category"] == "validation"
    assert orphan == {"orphan": {"status": "unknown", "delivery_unknown_count": 1}}


def test_get_status_check_handles_unparseable_and_state_backend_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bundle = SimpleNamespace(
        state=SimpleNamespace(get_all=lambda: {}),
        dlq=SimpleNamespace(all_depths=lambda: {}),
        history=SimpleNamespace(),
    )
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)
    ctx = _status_context(bundle, errors={"broken": ["bad"]})

    result = get_status(ctx, sync_name="broken", check=True)
    assert result["ok"] is False
    assert result["syncs"][0]["state"] == "unparseable"

    bundle.state.get_all = lambda: (_ for _ in ()).throw(RuntimeError("state down"))
    failed = get_status(ctx, check=True)
    assert failed["error_category"] == "unknown"

    regular_failed = get_status(ctx)
    assert regular_failed["error_category"] == "unknown"


def test_retry_summarizes_find_sync_errors_and_strips_result_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "destination response secret=sk_retry_result"
    sync = SimpleNamespace(destination=SimpleNamespace(retry_creates=False))
    ctx = SimpleNamespace(
        find_sync=lambda _name: (_ for _ in ()).throw(RuntimeError("find failed")),
        load_project_for_state=lambda: SimpleNamespace(),
        project_dir=None,
    )
    assert retry(ctx, "customers")["error_category"] == "unknown"

    ctx.find_sync = lambda _name: sync
    monkeypatch.setattr(
        "drt.cli.commands.retry.replay_dead_letters",
        lambda *_args, **_kwargs: {"error": secret, "status": "failed"},
    )
    result = retry(ctx, "customers")
    assert result["status"] == "failed"
    assert result["error_category"] == "unknown"
    assert result["error_count"] == 1
    assert "error" not in result
    assert secret not in str(result)


def test_delivery_unknown_count_uses_unaccounted_raised_batch_rows() -> None:
    from drt.engine.sync import delivery_unknown_count

    result = SyncResult(rows_extracted=7, success=3, failed=1, skipped=1)
    count = delivery_unknown_count(result, failure=RuntimeError("delivery-unknown"))

    assert count == 2


def test_sync_failure_metadata_survives_metadata_assignment_failure() -> None:
    from drt.engine.sync import _attach_sync_failure_metadata, sync_failure_metadata

    class UnsettableError(RuntimeError):
        def __setattr__(self, name: str, value: Any) -> None:
            if name == "_drt_sync_failure":
                raise TypeError("metadata is read-only")
            super().__setattr__(name, value)

    error = UnsettableError("delivery unknown")
    _attach_sync_failure_metadata(error, SyncResult(rows_extracted=1))

    assert sync_failure_metadata(error) is None


@pytest.mark.asyncio
async def test_server_status_and_retry_wrappers_return_safe_categories(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("fastmcp", reason="requires drt-core[mcp]")
    from drt.mcp.server import create_server

    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    (tmp_path / "syncs").mkdir()
    secret = "wrapper destination secret=sk_wrapper"
    monkeypatch.setattr(
        "drt.mcp.server._get_status",
        lambda *_: (_ for _ in ()).throw(RuntimeError(secret)),
    )
    monkeypatch.setattr(
        "drt.mcp.server._retry",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError(secret)),
    )
    server = create_server(tmp_path)

    status = await server.call_tool("drt_get_status", {})
    retry_result = await server.call_tool("drt_retry", {"sync_name": "missing"})

    assert status.structured_content["error_category"] == "unknown"
    assert retry_result.structured_content["error_category"] == "unknown"
    assert secret not in str(status.structured_content)
    assert secret not in str(retry_result.structured_content)
