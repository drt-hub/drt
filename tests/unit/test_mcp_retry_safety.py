"""Focused tests for MCP retry-safety presentation and status counts."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from drt.mcp.tools._retry_safety import (
    error_summary,
    is_delivery_unknown,
    row_error_to_dict,
    safe_dead_letter,
    safe_error_text,
    safe_history_entry,
    safe_mcp_output,
    safe_record,
)
from drt.mcp.tools.get_history import get_history
from drt.mcp.tools.get_status import get_status
from drt.mcp.tools.retry import retry
from drt.mcp.tools.run_sync import _progress_summary


@pytest.mark.parametrize(
    "message",
    ["Delivery is unknown", "delivery-unknown", "DELIVERY UNKNOWN"],
)
def test_delivery_unknown_wording_is_classified_stably(message: str) -> None:
    assert is_delivery_unknown(message) is True


def test_row_error_mcp_output_does_not_expose_secret_text() -> None:
    secret = "sk_live_very_secret_value"
    error = SimpleNamespace(
        batch_index=3,
        http_status=502,
        timestamp="2026-12-09T00:00:00+00:00",
        error_message=f"destination rejected token={secret}",
        record_preview=f"{{'token': '{secret}'}}",
    )

    output = row_error_to_dict(error)

    assert secret not in str(output)
    assert "error_message" not in output
    assert "record_preview" not in output
    assert output["category"] == "row_error"
    assert output["delivery_unknown"] is False


@pytest.mark.parametrize(
    ("error", "category"),
    [
        (PermissionError("secret"), "auth"),
        (TimeoutError("secret"), "network"),
        (ValueError("secret"), "validation"),
        (RuntimeError("secret"), "unknown"),
    ],
)
def test_exception_summary_is_fixed_category_and_count_only(
    error: Exception, category: str
) -> None:
    secret = "sk_live_exception_secret"

    output = error_summary(type(error)(secret))

    assert output == {
        "error_category": category,
        "error_count": 1,
        "error_categories": {category: 1},
    }
    assert secret not in str(output)


@pytest.mark.parametrize(
    ("tool_field", "project"),
    [
        (
            "drt_get_history",
            lambda secret: safe_history_entry(
                SimpleNamespace(
                    to_json_dict=lambda: {
                        "sync_name": "customers",
                        "errors": [f"connector token={secret}"],
                    }
                )
            ),
        ),
        (
            "drt_dlq",
            lambda secret: safe_dead_letter(
                SimpleNamespace(
                    record={"email": secret},
                    error_message=f"destination token={secret}",
                    http_status=502,
                    timestamp="2026-12-10T00:00:00+00:00",
                    attempts=1,
                    sync_run_id=None,
                )
            ),
        ),
        ("drt_run_sync", lambda secret: safe_record({"preview": f"record token={secret}"})),
        (
            "all_mcp_tools",
            lambda secret: safe_mcp_output(
                {
                    "error": f"destination token={secret}",
                    "detail": f"connector token={secret}",
                    "preview": {"email": secret},
                }
            ),
        ),
        (
            "drt_test_profile",
            lambda secret: safe_error_text(RuntimeError(f"connector token={secret}")),
        ),
    ],
)
def test_shared_mcp_safety_projection_drops_secret_like_text(tool_field: str, project: Any) -> None:
    secret = "sk_live_mcp_boundary_secret"

    output = project(secret)

    assert secret not in str(output), tool_field


def test_mcp_output_preserves_authored_text_and_projects_runtime_fields() -> None:
    record_value = "record-value"

    output = safe_mcp_output(
        {
            "status": "success",
            "name": "customers",
            "error": "validation failed for customers",
            "nested": {
                "model_text": "SELECT * FROM customers",
                "message": "destination response",
                "detail": "connector detail",
                "record": {"email": record_value},
                "records": [{"email": record_value}],
                "errors": ["row failed"],
            },
        }
    )

    assert output == {
        "status": "success",
        "name": "customers",
        "error": "validation failed for customers",
        "nested": {
            "model_text": "SELECT * FROM customers",
            "record": {"email": "value omitted"},
            "records": [{"email": "value omitted"}],
        },
    }
    assert record_value not in str(output)


def test_get_status_uses_dlq_count_capability_without_reading_records(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []

    class CountOnlyDlq:
        def count_delivery_unknown(self, sync_name: str) -> int:
            calls.append(sync_name)
            return 7

        def read(self, sync_name: str) -> list[Any]:
            raise AssertionError("status must not load DLQ records")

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
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda project, path: bundle)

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
            errors={"broken": ["invalid configuration"]},
        ),
    )

    result = get_status(ctx)

    assert result["customers"]["delivery_unknown_count"] == 7
    assert calls == ["customers"]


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
    assert (
        _progress_summary(
            rows_extracted=rows_synced + rows_failed,
            rows_synced=rows_synced,
            rows_failed=rows_failed,
            rows_skipped=0,
            run_failed=run_failed,
        )["status"]
        == expected
    )


def test_history_replaces_raw_errors_with_stable_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "ghp_history_connector_secret"
    entry = SimpleNamespace(
        to_json_dict=lambda: {
            "sync_name": "customers",
            "status": "failed",
            "errors": [f"destination rejected token={secret}", "timeout"],
        }
    )

    bundle = SimpleNamespace(history=SimpleNamespace(read=lambda **_: [entry]))
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_: bundle)
    ctx = SimpleNamespace(
        load_project_for_state=lambda: SimpleNamespace(),
        project_dir=None,
    )

    result = get_history(ctx)
    entry_result = result["entries"][0]

    assert secret not in str(result)
    assert "errors" not in entry_result
    assert entry_result["error_count"] == 2
    assert entry_result["error_categories"] == {"unknown": 2}


def test_get_status_falls_back_to_read_for_legacy_dlq_backend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class LegacyDlq:
        def read(self, sync_name: str) -> list[Any]:
            assert sync_name == "customers"
            return [
                SimpleNamespace(error_message="delivery unknown"),
                SimpleNamespace(error_message="ordinary failure"),
            ]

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

    bundle = SimpleNamespace(state=States(), dlq=LegacyDlq(), history=SimpleNamespace())
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda project, path: bundle)
    ctx = SimpleNamespace(
        project_dir=None,
        load_project_for_state=lambda: SimpleNamespace(),
        load_syncs_safe=lambda: SimpleNamespace(
            syncs=[
                SimpleNamespace(
                    name="customers",
                    destination=SimpleNamespace(retry_creates=True),
                    sync=SimpleNamespace(dlq=SimpleNamespace(enabled=True)),
                )
            ]
        ),
    )

    result = get_status(ctx)

    assert result["customers"]["delivery_unknown_count"] == 1
    assert result["customers"]["retry_creates"] is True


def test_retry_exception_does_not_escape_destination_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "sk_live_retry_secret"
    sync = SimpleNamespace(destination=SimpleNamespace(retry_creates=False))
    ctx = SimpleNamespace(
        find_sync=lambda _name: sync,
        load_project_for_state=lambda: SimpleNamespace(),
        project_dir=None,
    )
    monkeypatch.setattr(
        "drt.cli.commands.retry.replay_dead_letters",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            RuntimeError(f"destination token={secret}")
        ),
    )

    result = retry(ctx, "customers")

    assert secret not in str(result)
    assert result["error_category"] == "unknown"
    assert result["error_count"] == 1


def test_retry_sync_lookup_is_inside_the_safe_error_boundary() -> None:
    secret = "sk_live_retry_lookup_secret"
    ctx = SimpleNamespace(
        find_sync=lambda _name: (_ for _ in ()).throw(RuntimeError(f"connector token={secret}")),
        project_dir=None,
    )

    result = retry(ctx, "customers")

    assert secret not in str(result)
    assert result["error_category"] == "unknown"


def test_status_state_error_does_not_escape_exception_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "sk_live_status_secret"

    class States:
        def get_all(self) -> dict[str, Any]:
            return {
                "customers": SimpleNamespace(
                    last_run_at=None,
                    records_synced=0,
                    status="failed",
                    last_cursor_value=None,
                    error=f"destination token={secret}",
                )
            }

    bundle = SimpleNamespace(state=States(), dlq=SimpleNamespace(), history=SimpleNamespace())
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda project, path: bundle)
    ctx = SimpleNamespace(
        project_dir=None,
        load_project_for_state=lambda: SimpleNamespace(),
        load_syncs_safe=lambda: SimpleNamespace(syncs=[], errors={}),
    )

    result = get_status(ctx)

    assert secret not in str(result)
    assert "error" not in result["customers"]
    assert result["customers"]["error_category"] == "unknown"


def test_retry_staged_failure_redacts_destination_exception(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from drt.destinations.staged_upload import StagedUploadDestination
    from drt.mcp._context import McpContext
    from drt.state.dlq import DeadLetter

    secret = "sk_live_staged_finalize_secret"
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "notify.yml").write_text(
        "name: notify\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: staged_upload\n"
        "  stage:\n"
        "    url: https://example.com/upload\n"
        "  trigger:\n"
        "    url: https://example.com/trigger\n"
        "sync:\n"
        "  dlq:\n"
        "    enabled: true\n"
    )

    class Store:
        def read(self, sync_name: str) -> list[DeadLetter]:
            assert sync_name == "notify"
            return [DeadLetter(record={"id": 1}, error_message="failed")]

        def reconcile(self, sync_name: str, **_: Any) -> list[DeadLetter]:
            assert sync_name == "notify"
            return []

    bundle = SimpleNamespace(
        dlq=Store(),
        history=SimpleNamespace(),
        ledger=None,
        audit_trail=None,
    )
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda project, path: bundle)

    destination = StagedUploadDestination()

    def fail_finalize(*_: Any) -> Any:
        raise RuntimeError(f"upload rejected token={secret}")

    monkeypatch.setattr(destination, "finalize", fail_finalize)
    monkeypatch.setattr("drt.cli._helpers.get_destination", lambda sync: destination)

    result = retry(McpContext(tmp_path), "notify")

    assert secret not in str(result)
    assert "error" not in result
    assert result["error_count"] == 1
    assert result["error_categories"] == {"unknown": 1}
    assert result["still_failing"] == 1


def test_get_status_reports_one_unavailable_dlq_count_and_continues(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class CountOnlyDlq:
        def count_delivery_unknown(self, sync_name: str) -> int:
            if sync_name == "customers":
                raise RuntimeError("backend unavailable")
            return 3

    class States:
        def get_all(self) -> dict[str, Any]:
            return {
                name: SimpleNamespace(
                    last_run_at=None,
                    records_synced=0,
                    status="success",
                    last_cursor_value=None,
                    error=None,
                )
                for name in ("customers", "orders")
            }

    bundle = SimpleNamespace(state=States(), dlq=CountOnlyDlq(), history=SimpleNamespace())
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda project, path: bundle)
    ctx = SimpleNamespace(
        project_dir=None,
        load_project_for_state=lambda: SimpleNamespace(),
        load_syncs_safe=lambda: SimpleNamespace(
            syncs=[
                SimpleNamespace(
                    name=name,
                    destination=SimpleNamespace(retry_creates=False),
                    sync=SimpleNamespace(dlq=SimpleNamespace(enabled=True)),
                )
                for name in ("customers", "orders")
            ]
        ),
    )

    result = get_status(ctx)

    assert result["customers"]["delivery_unknown_count"] is None
    assert result["orders"]["delivery_unknown_count"] == 3


def test_get_status_skips_retry_details_for_malformed_sync(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from drt.mcp._context import McpContext

    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "customers.yml").write_text(
        "name: customers\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/hook\n"
    )
    (syncs_dir / "broken.yml").write_text("name: broken\ndestination: [\n")

    class States:
        def get_all(self) -> dict[str, Any]:
            return {
                "customers": SimpleNamespace(
                    last_run_at=None,
                    records_synced=2,
                    status="success",
                    last_cursor_value=None,
                    error=None,
                ),
                "broken": SimpleNamespace(
                    last_run_at=None,
                    records_synced=0,
                    status="failed",
                    last_cursor_value=None,
                    error="configuration failed",
                ),
            }

    bundle = SimpleNamespace(
        state=States(),
        dlq=SimpleNamespace(),
        history=SimpleNamespace(),
    )
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda project, path: bundle)

    ctx = McpContext(tmp_path)

    result = get_status(ctx)

    assert result["customers"]["retry_creates"] is False
    assert "retry_creates" not in result["broken"]
