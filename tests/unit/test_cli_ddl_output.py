"""The executed-DDL line renders its label and never interprets identifiers."""

from __future__ import annotations

import io

import pytest
from rich.console import Console

from drt.cli import output
from drt.destinations.base import SyncResult


def test_executed_ddl_has_no_raw_markup_and_keeps_bracketed_identifiers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    buffer = io.StringIO()
    monkeypatch.setattr(output, "console", Console(file=buffer, width=200))
    statement = "CREATE TABLE [dbo].[red] ([id] BIGINT, [/dim] INT)"
    result = SyncResult(success=1, rows_extracted=1)
    result.ddl = [statement]

    output.print_sync_result("customers", result, 0.1)

    assert f"  DDL executed: {statement}" in buffer.getvalue()
    assert "[dim]" not in buffer.getvalue()


def test_sync_result_reports_ai_deliver_if_skips(monkeypatch: pytest.MonkeyPatch) -> None:
    buffer = io.StringIO()
    monkeypatch.setattr(output, "console", Console(file=buffer, width=200))

    output.print_sync_result(
        "customers",
        SyncResult(rows_extracted=2, success=1, skipped=1, skipped_ai_filter=1),
        0.1,
    )

    assert "AI deliver_if skipped: 1" in buffer.getvalue()


def test_sync_result_reports_group_summary_metadata_without_content(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    buffer = io.StringIO()
    monkeypatch.setattr(output, "console", Console(file=buffer, width=200))

    output.print_sync_result(
        "customers",
        SyncResult(
            rows_extracted=2,
            success=2,
            ai_group_summary={
                "status": "complete",
                "artifact_path": "summaries/customers/run-1.json",
                "provider_calls": 2,
                "generated_summary": "must not be displayed",
            },
        ),
        0.1,
    )

    text = buffer.getvalue()
    assert "AI group summary: status=complete, provider calls=2" in text
    assert "artifact=summaries/customers/run-1.json" in text
    assert "must not be displayed" not in text


def test_sync_result_reports_group_summary_skip_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    buffer = io.StringIO()
    monkeypatch.setattr(output, "console", Console(file=buffer, width=200))

    output.print_sync_result(
        "customers",
        SyncResult(
            rows_extracted=1,
            success=1,
            warnings=["sync.ai.group_summary skipped: bounded failure"],
            ai_group_summary={"status": "skipped", "provider_calls": 0},
        ),
        0.1,
    )

    text = buffer.getvalue()
    assert "AI group summary: status=skipped, provider calls=0" in text
    assert "sync.ai.group_summary skipped: bounded failure" in text
