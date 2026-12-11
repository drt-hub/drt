"""Tests for drt test CLI command."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from drt.cli.main import app
from tests.unit._state_cli_helpers import write_state_baseline

runner = CliRunner()


def _write_sync(tmp_path: Path, data: dict) -> None:
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir(exist_ok=True)
    with (syncs_dir / "sync.yml").open("w") as f:
        yaml.dump(data, f)


def test_drt_test_no_syncs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(app, ["test"])
    assert "No syncs found" in result.output


def test_drt_test_no_tests_defined(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "no-tests",
            "model": "SELECT 1",
            "destination": {
                "type": "rest_api",
                "url": "http://example.com",
                "method": "POST",
            },
        },
    )
    result = runner.invoke(app, ["test"])
    assert "No tests defined" in result.output


def test_drt_test_fails_closed_for_ai_sync(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "ai-sync",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "http://example.com"},
            "sync": {
                "ai": {
                    "model": "claude-sonnet-test",
                    "prompt": "classify {{ row.id }}",
                    "output_schema": {"type": "object"},
                }
            },
            "tests": [{"row_count": {"min": 1}}],
        },
    )

    result = runner.invoke(app, ["test"])
    assert result.exit_code == 1
    assert "not executed yet" in result.output


def test_drt_test_skips_non_queryable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "api-sync",
            "model": "SELECT 1",
            "destination": {
                "type": "rest_api",
                "url": "http://example.com",
                "method": "POST",
            },
            "tests": [{"row_count": {"min": 1}}],
        },
    )
    result = runner.invoke(app, ["test"])
    assert "not supported" in result.output.lower()


def test_drt_test_select_not_found(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "existing",
            "model": "SELECT 1",
            "destination": {
                "type": "rest_api",
                "url": "http://example.com",
                "method": "POST",
            },
            "tests": [{"row_count": {"min": 1}}],
        },
    )
    result = runner.invoke(app, ["test", "--select", "nonexistent"])
    assert result.exit_code == 1


def test_drt_test_select_state_modified_runs_only_changed_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    for name in ("unchanged", "changed"):
        (syncs_dir / f"{name}.yml").write_text(
            yaml.dump(
                {
                    "name": name,
                    "model": "SELECT 1",
                    "destination": {
                        "type": "postgres",
                        "connection_string_env": "DB_CONN",
                        "table": name,
                        "upsert_key": ["id"],
                    },
                    "tests": [{"row_count": {"min": 1}}],
                }
            )
        )
    baseline = write_state_baseline(tmp_path)
    with (syncs_dir / "changed.yml").open("a", encoding="utf-8") as f:
        f.write("\n# changed in this branch\n")

    result = runner.invoke(
        app,
        [
            "test",
            "--select",
            "state:modified",
            "--state",
            str(baseline),
            "--dry-run",
            "--output",
            "json",
        ],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert [entry["sync"] for entry in payload["results"]] == ["changed"]


def test_drt_test_select_state_modified_no_changes_is_a_clean_noop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "unchanged.yml").write_text(
        yaml.dump(
            {
                "name": "unchanged",
                "model": "SELECT 1",
                "destination": {
                    "type": "postgres",
                    "connection_string_env": "DB_CONN",
                    "table": "unchanged",
                    "upsert_key": ["id"],
                },
                "tests": [{"row_count": {"min": 1}}],
            }
        )
    )
    baseline = write_state_baseline(tmp_path)

    result = runner.invoke(
        app,
        ["test", "--select", "state:modified", "--state", str(baseline), "--output", "json"],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload == {"status": "no_changes", "results": []}


def test_drt_test_dry_run_shows_plan(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that dry-run shows the test plan without executing tests."""
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "test-sync",
            "model": "SELECT 1",
            "destination": {
                "type": "postgres",
                "connection_string_env": "DB_CONN",
                "table": "test_table",
                "upsert_key": ["id"],
            },
            "tests": [{"row_count": {"min": 1}}],
        },
    )
    result = runner.invoke(app, ["test", "--dry-run"])
    assert result.exit_code == 0
    assert "(dry-run)" in result.output
    assert "row_count" in result.output


def test_drt_test_dry_run_skips_non_queryable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test dry-run shows skip message for non-queryable destinations."""
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "api-sync",
            "model": "SELECT 1",
            "destination": {
                "type": "rest_api",
                "url": "http://example.com",
                "method": "POST",
            },
            "tests": [{"row_count": {"min": 1}}],
        },
    )
    result = runner.invoke(app, ["test", "--dry-run"])
    assert result.exit_code == 0
    assert "would be skipped" in result.output


def test_drt_test_dry_run_json_output(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test dry-run with --output json produces valid JSON."""
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "json-sync",
            "model": "SELECT 1",
            "destination": {
                "type": "postgres",
                "connection_string_env": "DB_CONN",
                "table": "test_table",
                "upsert_key": ["id"],
            },
            "tests": [{"row_count": {"min": 1}}],
        },
    )
    result = runner.invoke(app, ["test", "--dry-run", "--output", "json"])
    assert result.exit_code == 0
    import json

    data = json.loads(result.output)
    assert data["dry_run"] is True
    assert len(data["results"]) == 1
    assert data["results"][0]["tests"][0]["dry_run"] is True


def test_drt_test_dry_run_not_null(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test dry-run with not_null test type shows correct label."""
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "nn-sync",
            "model": "SELECT 1",
            "destination": {
                "type": "postgres",
                "connection_string_env": "DB_CONN",
                "table": "test_table",
                "upsert_key": ["id"],
            },
            "tests": [{"not_null": {"columns": ["id", "name"]}}],
        },
    )
    result = runner.invoke(app, ["test", "--dry-run"])
    assert result.exit_code == 0
    assert "not_null" in result.output


def test_drt_test_dry_run_freshness(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test dry-run with freshness test type shows correct label."""
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "fresh-sync",
            "model": "SELECT 1",
            "destination": {
                "type": "postgres",
                "connection_string_env": "DB_CONN",
                "table": "test_table",
                "upsert_key": ["id"],
            },
            "tests": [{"freshness": {"column": "created_at", "max_age": "1 hour"}}],
        },
    )
    result = runner.invoke(app, ["test", "--dry-run"])
    assert result.exit_code == 0
    assert "freshness" in result.output


def test_drt_test_dry_run_unique(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test dry-run with unique test type shows correct label."""
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "uniq-sync",
            "model": "SELECT 1",
            "destination": {
                "type": "postgres",
                "connection_string_env": "DB_CONN",
                "table": "test_table",
                "upsert_key": ["id"],
            },
            "tests": [{"unique": {"columns": ["email"]}}],
        },
    )
    result = runner.invoke(app, ["test", "--dry-run"])
    assert result.exit_code == 0
    assert "unique" in result.output


def test_drt_test_dry_run_accepted_values(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test dry-run with accepted_values test type."""
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "av-sync",
            "model": "SELECT 1",
            "destination": {
                "type": "postgres",
                "connection_string_env": "DB_CONN",
                "table": "test_table",
                "upsert_key": ["id"],
            },
            "tests": [{"accepted_values": {"column": "status", "values": ["active", "inactive"]}}],
        },
    )
    result = runner.invoke(app, ["test", "--dry-run"])
    assert result.exit_code == 0
    assert "accepted_values" in result.output


def test_drt_test_dry_run_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test dry-run shows summary line at the end."""
    monkeypatch.chdir(tmp_path)
    _write_sync(
        tmp_path,
        {
            "name": "summary-sync",
            "model": "SELECT 1",
            "destination": {
                "type": "postgres",
                "connection_string_env": "DB_CONN",
                "table": "test_table",
                "upsert_key": ["id"],
            },
            "tests": [{"row_count": {"min": 1}}],
        },
    )
    result = runner.invoke(app, ["test", "--dry-run"])
    assert result.exit_code == 0
    assert "Preview of tests" in result.output


def test_drt_test_fail_fast_skips_remaining(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """--fail-fast (#775): first failing sync stops the loop; the rest are
    reported skipped with reason=fail_fast."""
    import json as json_mod

    monkeypatch.chdir(tmp_path)
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    for name in ("a_first", "b_second"):
        (syncs_dir / f"{name}.yml").write_text(
            yaml.dump(
                {
                    "name": name,
                    "model": "SELECT 1",
                    "destination": {
                        "type": "postgres",
                        "connection_string_env": "DB_CONN",
                        "table": "test_table",
                        "upsert_key": ["id"],
                    },
                    "tests": [{"not_null": {"columns": ["id"]}}],
                }
            )
        )

    from drt.destinations import query as query_module

    monkeypatch.setattr(query_module, "is_queryable", lambda d: True)
    monkeypatch.setattr(query_module, "get_table_name", lambda d: "test_table")
    # not_null check passes when the NULL-count is 0 — return 5 so it fails.
    monkeypatch.setattr(query_module, "execute_test_query", lambda d, q: 5)

    result = runner.invoke(app, ["test", "--fail-fast", "--output", "json"])

    assert result.exit_code == 1
    payload = json_mod.loads(result.output)
    assert payload["status"] == "failed"
    by_sync = {r["sync"]: r for r in payload["results"]}
    assert by_sync["a_first"]["tests"], "first sync's tests ran"
    assert by_sync["b_second"].get("skipped") is True
    assert by_sync["b_second"].get("reason") == "fail_fast"


def test_drt_test_fail_fast_prints_skip_notice_in_text_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Same as above, but default (text) output — pins the console message
    ``run_test_suite`` (#870) prints for the skipped syncs, which the JSON
    variant above never exercises (``json_mode=True`` suppresses it)."""
    monkeypatch.chdir(tmp_path)
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    for name in ("a_first", "b_second"):
        (syncs_dir / f"{name}.yml").write_text(
            yaml.dump(
                {
                    "name": name,
                    "model": "SELECT 1",
                    "destination": {
                        "type": "postgres",
                        "connection_string_env": "DB_CONN",
                        "table": "test_table",
                        "upsert_key": ["id"],
                    },
                    "tests": [{"not_null": {"columns": ["id"]}}],
                }
            )
        )

    from drt.destinations import query as query_module

    monkeypatch.setattr(query_module, "is_queryable", lambda d: True)
    monkeypatch.setattr(query_module, "get_table_name", lambda d: "test_table")
    monkeypatch.setattr(query_module, "execute_test_query", lambda d, q: 5)

    result = runner.invoke(app, ["test", "--fail-fast"])

    assert result.exit_code == 1
    assert "--fail-fast: skipped 1 sync(s) after the first failure." in result.output
