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
