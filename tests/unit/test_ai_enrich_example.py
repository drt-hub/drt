"""Keep the documented AI text-column example runnable through ``drt validate``."""

from __future__ import annotations

from pathlib import Path

import pytest
from typer.testing import CliRunner

from drt.cli.main import app

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "ai_enrich_dry_run"
runner = CliRunner()


def test_ai_enrich_text_example_passes_drt_validate(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(EXAMPLE)

    result = runner.invoke(app, ["validate"])

    assert result.exit_code == 0, result.output
    assert "✓ enrich_customers" in result.output
