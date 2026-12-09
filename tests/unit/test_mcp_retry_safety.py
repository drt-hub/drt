"""Focused tests for MCP retry-safety presentation and status counts."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from drt.mcp.tools._retry_safety import is_delivery_unknown, row_error_to_dict
from drt.mcp.tools.get_status import get_status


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
        load_syncs=lambda: [
            SimpleNamespace(
                name="customers",
                destination=SimpleNamespace(retry_creates=False),
                sync=SimpleNamespace(dlq=SimpleNamespace(enabled=True)),
            )
        ],
    )

    result = get_status(ctx)

    assert result["customers"]["delivery_unknown_count"] == 7
    assert calls == ["customers"]
