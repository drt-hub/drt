"""Keep the documented whole-table AI narrative example runnable through validation."""

from __future__ import annotations

from pathlib import Path

import pytest
from typer.testing import CliRunner

from drt.cli.main import app

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "ai_table_narrative"
runner = CliRunner()


def test_ai_table_narrative_example_passes_drt_validate(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(EXAMPLE)

    result = runner.invoke(app, ["validate"])

    assert result.exit_code == 0, result.output
    assert "✓ weekly_table_narrative" in result.output
