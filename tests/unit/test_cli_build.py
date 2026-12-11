"""Tests for `drt build` (#777) — run + tests per sync, sequential."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from typer.testing import CliRunner

from drt.cli.main import app
from tests.unit._state_cli_helpers import write_state_baseline

runner = CliRunner()

QUERYABLE_DEST = {
    "type": "postgres",
    "connection_string_env": "DB_CONN",
    "table": "t",
    "upsert_key": ["id"],
}


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "a_with_tests.yml").write_text(
        yaml.dump(
            {
                "name": "a_with_tests",
                "model": "SELECT 1",
                "destination": QUERYABLE_DEST,
                "tests": [{"not_null": {"columns": ["id"]}}],
            }
        )
    )
    (syncs_dir / "b_plain.yml").write_text(
        yaml.dump(
            {
                "name": "b_plain",
                "model": "SELECT 2",
                "destination": {"type": "rest_api", "url": "https://example.com"},
            }
        )
    )
    return tmp_path


class _FakeResult:
    def __init__(self, success: int = 1, failed: int = 0) -> None:
        self.success = success
        self.failed = failed
        self.skipped = 0
        self.skipped_no_match = 0  # #757 — subset of skipped
        self.rows_extracted = success
        self.row_errors: list[Any] = []
        self.errors: list[str] = ["boom"] if failed else []
        self.watermark_source: str | None = None
        self.cursor_value_used: str | None = None
        self.watermark_lag: str | None = None
        self.limit_applied: int | None = None
        self.duration_seconds = 0.01
        self.interrupted = False
        self.run_id: str | None = None
        self.sync_run_id: str | None = "fake-sync-run-id"


@pytest.fixture
def patched_runtime(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Patch engine + credentials + query layer; return recorders."""
    from drt.cli import main as cli_main
    from drt.config import credentials as creds
    from drt.destinations import query as query_module
    from drt.engine import sync as sync_module

    run_calls: list[str] = []
    run_kwargs: list[dict[str, Any]] = []
    test_queries: list[str] = []
    fail_runs: set[str] = set()
    null_count = {"value": 0}  # not_null passes when 0

    def fake_run_sync(sync, *_a: Any, **_k: Any) -> _FakeResult:
        run_calls.append(sync.name)
        run_kwargs.append(_k)
        if sync.name in fail_runs:
            return _FakeResult(success=0, failed=1)
        return _FakeResult()

    monkeypatch.setattr(sync_module, "run_sync", fake_run_sync, raising=False)
    monkeypatch.setattr(
        creds,
        "load_profile",
        lambda *_a, **_k: creds.DuckDBProfile(type="duckdb"),
        raising=False,
    )
    monkeypatch.setattr(cli_main, "_get_source", lambda *_a, **_kw: object(), raising=False)
    monkeypatch.setattr(cli_main, "_get_destination", lambda *_a, **_kw: object(), raising=False)
    monkeypatch.setattr(query_module, "is_queryable", lambda d: d.type == "postgres")
    monkeypatch.setattr(query_module, "get_table_name", lambda d: "t")

    def fake_execute(d: Any, q: str) -> int:
        test_queries.append(q)
        return null_count["value"]

    monkeypatch.setattr(query_module, "execute_test_query", fake_execute)
    return {
        "run_calls": run_calls,
        "run_kwargs": run_kwargs,
        "test_queries": test_queries,
        "fail_runs": fail_runs,
        "null_count": null_count,
    }


def test_build_runs_syncs_and_their_tests(project: Path, patched_runtime: dict[str, Any]) -> None:
    result = runner.invoke(app, ["build", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert patched_runtime["run_calls"] == ["a_with_tests", "b_plain"]
    assert len(patched_runtime["test_queries"]) == 1  # only a_with_tests has tests
    payload = json.loads(result.output)
    by_name = {e["name"]: e for e in payload["syncs"]}
    assert by_name["a_with_tests"]["tests"][0]["passed"] is True
    assert by_name["b_plain"]["tests"] == []  # no tests: defined — stable empty shape
    assert payload["succeeded"] == 2


def test_build_fails_closed_for_ai_sync(project: Path, patched_runtime: dict[str, Any]) -> None:
    (project / "syncs" / "ai.yml").write_text(
        yaml.safe_dump(
            {
                "name": "ai",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.com"},
                "sync": {
                    "ai": {
                        "model": "claude-sonnet-test",
                        "prompt": "classify {{ row.id }}",
                        "output_schema": {"type": "object"},
                    }
                },
            }
        )
    )

    result = runner.invoke(app, ["build", "--select", "ai"])
    assert result.exit_code == 1
    assert "not executed yet" in result.output
    assert patched_runtime["run_calls"] == []


def test_build_wires_the_idempotency_ledger_into_run_sync(
    project: Path, patched_runtime: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression for a Codex-review finding on #1100: `drt build` builds
    its own `_RunContext` (drt/cli/commands/build.py) rather than reusing
    `drt run`'s, and had never been updated to pass `state_bundle.ledger`
    through -- a project with `state.idempotency: true` silently lost that
    protection specifically under `drt build`, not `drt run`."""
    from drt.state import factory as factory_module
    from drt.state.factory import StateBundle

    sentinel_ledger = object()
    real_build_state_bundle = factory_module.build_state_bundle

    def fake_build_state_bundle(project_cfg, project_dir):
        bundle = real_build_state_bundle(project_cfg, project_dir)
        return StateBundle(
            state=bundle.state, history=bundle.history, dlq=bundle.dlq, ledger=sentinel_ledger
        )

    monkeypatch.setattr(factory_module, "build_state_bundle", fake_build_state_bundle)

    result = runner.invoke(app, ["build", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert patched_runtime["run_kwargs"]
    assert all(
        k.get("idempotency_ledger") is sentinel_ledger for k in patched_runtime["run_kwargs"]
    )


def test_build_wires_the_audit_trail_into_run_sync(
    project: Path, patched_runtime: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Same gap, same fix, for #1100's own compliance audit trail: `drt
    build` never passed state_bundle.audit_trail / the configured fields /
    retain_days through to run_sync() either."""
    from drt.config.base import AuditTrailConfig
    from drt.state import factory as factory_module
    from drt.state.factory import StateBundle

    sentinel_audit = object()
    real_build_state_bundle = factory_module.build_state_bundle

    def fake_build_state_bundle(project_cfg, project_dir):
        bundle = real_build_state_bundle(project_cfg, project_dir)
        project_cfg.state.audit_trail = AuditTrailConfig(
            enabled=True, retain_days=45, fields=["email"]
        )
        return StateBundle(
            state=bundle.state, history=bundle.history, dlq=bundle.dlq, audit_trail=sentinel_audit
        )

    monkeypatch.setattr(factory_module, "build_state_bundle", fake_build_state_bundle)

    result = runner.invoke(app, ["build", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert patched_runtime["run_kwargs"]
    for kwargs in patched_runtime["run_kwargs"]:
        assert kwargs.get("audit_trail") is sentinel_audit
        assert kwargs.get("audit_fields") == ["email"]
        assert kwargs.get("audit_retain_days") == 45


def test_build_select_state_modified_runs_only_changed_sync(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    baseline = write_state_baseline(project)
    with (project / "syncs" / "b_plain.yml").open("a", encoding="utf-8") as f:
        f.write("\n# changed in this branch\n")

    result = runner.invoke(
        app,
        [
            "build",
            "--select",
            "state:modified",
            "--state",
            str(baseline),
            "--output",
            "json",
        ],
    )

    assert result.exit_code == 0, result.output
    assert patched_runtime["run_calls"] == ["b_plain"]


def test_build_select_state_modified_no_changes_is_a_clean_noop(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    baseline = write_state_baseline(project)

    result = runner.invoke(
        app,
        ["build", "--select", "state:modified", "--state", str(baseline)],
    )

    assert result.exit_code == 0, result.output
    assert patched_runtime["run_calls"] == []


def test_build_json_entries_share_a_real_invocation_run_id(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    import uuid

    result = runner.invoke(app, ["build", "--output", "json"])

    assert result.exit_code == 0, result.output
    run_ids = {entry["run_id"] for entry in json.loads(result.output)["syncs"]}
    assert len(run_ids) == 1
    uuid.UUID(run_ids.pop())


def test_build_failing_test_marks_sync_failed(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    patched_runtime["null_count"]["value"] = 7  # not_null now fails

    result = runner.invoke(app, ["build", "--output", "json"])

    assert result.exit_code == 1
    payload = json.loads(result.output)
    by_name = {e["name"]: e for e in payload["syncs"]}
    assert by_name["a_with_tests"]["status"] == "tests_failed"
    assert payload["failed"] == 1
    assert payload["succeeded"] == 1  # b_plain unaffected (no --fail-fast)


def test_build_failed_run_skips_its_tests(project: Path, patched_runtime: dict[str, Any]) -> None:
    patched_runtime["fail_runs"].add("a_with_tests")

    result = runner.invoke(app, ["build", "--output", "json"])

    assert result.exit_code == 1
    assert patched_runtime["test_queries"] == []  # tests never ran for the failed sync
    payload = json.loads(result.output)
    by_name = {e["name"]: e for e in payload["syncs"]}
    assert by_name["a_with_tests"]["tests"] == []  # run failed — tests skipped, key still present


def test_build_fail_fast_skips_remaining(project: Path, patched_runtime: dict[str, Any]) -> None:
    patched_runtime["null_count"]["value"] = 7  # first sync's test fails

    result = runner.invoke(app, ["build", "--fail-fast", "--output", "json"])

    assert result.exit_code == 1
    assert patched_runtime["run_calls"] == ["a_with_tests"]  # b never scheduled
    payload = json.loads(result.output)
    by_name = {e["name"]: e for e in payload["syncs"]}
    assert by_name["b_plain"]["status"] == "skipped"
    assert by_name["b_plain"]["reason"] == "fail_fast"
    assert payload["skipped"] == 1


def test_build_dry_run_previews_tests_without_executing(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    result = runner.invoke(app, ["build", "--dry-run", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert patched_runtime["test_queries"] == []  # plan only, nothing executed
    payload = json.loads(result.output)
    by_name = {e["name"]: e for e in payload["syncs"]}
    assert by_name["a_with_tests"]["tests"][0]["dry_run"] is True


def test_build_quiet_suppresses_test_output_in_text_mode(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    loud = runner.invoke(app, ["build"])
    quiet = runner.invoke(app, ["build", "--quiet"])

    assert loud.exit_code == 0, loud.output
    assert quiet.exit_code == 0, quiet.output
    # The loud run announces the test it ran and the summary; --quiet does neither,
    # while still executing them (exit code + test_queries prove the work happened).
    assert "not_null" in loud.output
    assert "Build summary" in loud.output
    assert "not_null" not in quiet.output
    assert "Build summary" not in quiet.output
    assert len(patched_runtime["test_queries"]) == 2  # one per invocation


def test_build_selection_applies(project: Path, patched_runtime: dict[str, Any]) -> None:
    result = runner.invoke(app, ["build", "--select", "b_plain", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert patched_runtime["run_calls"] == ["b_plain"]


def test_build_validates_project_hooks_for_the_resolved_source_before_source_creation(
    project: Path, patched_runtime: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.config import credentials
    from drt.config.profiles import RestApiProfile

    (project / "drt_project.yml").write_text(
        "name: demo\nprofile: default\non_run_start:\n  - sql: SELECT 1\n"
    )
    monkeypatch.setattr(
        credentials,
        "load_profile",
        lambda *_a, **_k: RestApiProfile(type="rest_api", url="https://source.example"),
    )
    monkeypatch.setattr(
        "drt.cli._helpers.get_source",
        lambda *_a, **_k: pytest.fail("source construction must follow hook preflight"),
    )

    result = runner.invoke(app, ["build", "--select", "b_plain"])

    assert result.exit_code == 1
    # Project-level phases are not executed yet, so they are rejected before
    # any source is constructed or any sync runs.
    assert "on_run_start" in result.output
    assert "not executed yet" in " ".join(result.output.split())
    assert patched_runtime["run_calls"] == []


def test_build_rejects_invalid_hook_templates_before_running_any_selected_sync(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    (project / "drt_project.yml").write_text(
        "name: demo\nprofile: default\non_run_start:\n  - sql: \"SELECT '{{ missing }}'\"\n"
    )

    result = runner.invoke(app, ["build", "--select", "b_plain"])

    assert result.exit_code == 1
    assert "hook template error" in result.output
    assert patched_runtime["run_calls"] == []


def test_build_preflights_hook_support_for_all_selected_syncs(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    (project / "syncs" / "b_plain.yml").write_text(
        yaml.dump(
            {
                "name": "b_plain",
                "model": "SELECT 2",
                "destination": {"type": "rest_api", "url": "https://example.com"},
                "sync": {"hooks": {"pre_extract": [{"sql": "SELECT 1"}]}},
            }
        )
    )

    result = runner.invoke(app, ["build", "--output", "json"])

    assert result.exit_code == 1, result.output
    assert "sync.hooks are not supported through drt build yet" in result.output
    assert patched_runtime["run_calls"] == []


def test_build_only_validates_hooks_for_the_final_selection(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    (project / "syncs" / "b_plain.yml").write_text(
        yaml.dump(
            {
                "name": "b_plain",
                "model": "SELECT 2",
                "destination": {"type": "rest_api", "url": "https://example.com"},
                "sync": {"hooks": {"post_load": [{"sql": "SELECT 1"}]}},
            }
        )
    )

    result = runner.invoke(app, ["build", "--select", "a_with_tests", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert patched_runtime["run_calls"] == ["a_with_tests"]


def test_build_tests_skipped_for_nonqueryable_destination(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    """A sync with ``tests:`` but a non-queryable destination reports the tests
    as skipped-with-reason, not run — mirrors ``drt test`` semantics."""
    (project / "syncs" / "c_rest_with_tests.yml").write_text(
        yaml.dump(
            {
                "name": "c_rest_with_tests",
                "model": "SELECT 3",
                "destination": {"type": "rest_api", "url": "https://example.com/c"},
                "tests": [{"not_null": {"columns": ["id"]}}],
            }
        )
    )

    result = runner.invoke(app, ["build", "--select", "c_rest_with_tests", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert patched_runtime["test_queries"] == []  # non-queryable — no test query ran
    entry = json.loads(result.output)["syncs"][0]
    assert entry["tests"] == []
    assert "not supported" in entry["tests_skipped_reason"]


def test_build_fail_fast_prints_skip_summary_in_text_mode(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    """Text-mode ``--fail-fast`` prints the '"skipped N after the first failure"'
    line (the JSON-mode tests never exercise that console path)."""
    patched_runtime["null_count"]["value"] = 7  # first sync's test fails

    result = runner.invoke(app, ["build", "--fail-fast"])

    assert result.exit_code == 1
    assert "skipped 1 sync(s) after the first failure" in result.output


def test_build_no_syncs_found_exits_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, patched_runtime: dict[str, Any]
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    (tmp_path / "syncs").mkdir()

    result = runner.invoke(app, ["build"])

    assert result.exit_code == 0
    assert "No syncs found" in result.output


def test_build_selection_matching_nothing_exits_nonzero(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    result = runner.invoke(app, ["build", "--select", "a_with_tests", "--exclude", "*"])

    assert result.exit_code == 1
    assert patched_runtime["run_calls"] == []


def test_build_unknown_selector_exits_nonzero(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    result = runner.invoke(app, ["build", "--select", "no_such_sync"])

    assert result.exit_code == 1
    assert patched_runtime["run_calls"] == []


def test_build_missing_project_exits_nonzero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)  # no drt_project.yml

    result = runner.invoke(app, ["build"])

    assert result.exit_code == 1


# ---------------------------------------------------------------------------
# warnings[] parity with `drt test` (#838)
# ---------------------------------------------------------------------------


def test_build_json_includes_warnings_array_matching_drt_test_shape(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, patched_runtime: dict[str, Any]
) -> None:
    """`drt build` shares execute_tests_for_sync and honours the same
    severity rule as `drt test`, but its JSON had no top-level `warnings[]`
    — a CI pipeline running `drt build` had to reimplement `_collect_warnings`
    in jq to get what `drt test` hands over directly (#838)."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "warn_sync.yml").write_text(
        yaml.dump(
            {
                "name": "warn_sync",
                "model": "SELECT 1",
                "destination": QUERYABLE_DEST,
                "tests": [
                    {
                        "not_null": {"columns": ["id"]},
                        "severity": "warn",
                        "name": "id_nn",
                    }
                ],
            }
        )
    )
    patched_runtime["null_count"]["value"] = 3  # fails the check

    result = runner.invoke(app, ["build", "--output", "json"])

    # A severity: warn failure is reported but must not fail the build.
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["succeeded"] == 1
    assert len(payload["warnings"]) == 1
    warning = payload["warnings"][0]
    assert warning["sync"] == "warn_sync"
    assert warning["test"] == "not_null(id_nn)"
    # #837's split: a threshold breach carries `value`, never `error`.
    assert warning["value"] == "3"
    assert "error" not in warning


def test_build_json_warnings_empty_when_no_warn_severity_failures(
    project: Path, patched_runtime: dict[str, Any]
) -> None:
    """The default fixture has no severity: warn tests — warnings[] must be
    present and empty, not absent, so JSON consumers see a stable shape."""
    result = runner.invoke(app, ["build", "--output", "json"])

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["warnings"] == []
