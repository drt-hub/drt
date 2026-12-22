"""Keep the documented whole-table AI narrative example runnable through validation."""

from __future__ import annotations

import runpy
from datetime import date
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


def test_ai_table_narrative_rollup_does_not_cross_a_calendar_week_gap(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    duckdb = pytest.importorskip("duckdb")
    monkeypatch.chdir(tmp_path)

    runpy.run_path(str(EXAMPLE / "seed.py"), run_name="__main__")
    model_sql = (EXAMPLE / "syncs/models/weekly_table_rollup.sql").read_text()

    with duckdb.connect(str(tmp_path / "data/source.duckdb"), read_only=True) as connection:
        result = connection.execute(model_sql).fetchone()

    assert result == (
        # 2026-12-14 is absent from the seed, so these are not compared with
        # the older 2026-12-07 observations.
        date(2026, 12, 21),
        5,
        4,
        1,
        5,
        0.8,
        0.2,
        None,
        None,
        None,
        None,
    )


def test_reseeding_keeps_generated_narratives(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    duckdb = pytest.importorskip("duckdb")
    monkeypatch.chdir(tmp_path)
    runpy.run_path(str(EXAMPLE / "seed.py"), run_name="__main__")
    with duckdb.connect("data/narrative.duckdb") as connection:
        connection.execute(
            "INSERT INTO weekly_narratives (report_week, ai) VALUES ('2026-12-21', '{}')"
        )

    runpy.run_path(str(EXAMPLE / "seed.py"), run_name="__main__")

    with duckdb.connect("data/narrative.duckdb", read_only=True) as connection:
        assert connection.execute("SELECT count(*) FROM weekly_narratives").fetchone() == (1,)
