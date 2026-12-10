"""Coverage tests for `drt validate` edge paths (#573 follow-up).

Covers two branches that were silent in codecov on the PR (b) move:

- `--select <name>` where the name doesn't match any sync → exits 1
  with a "No sync named '<name>' found." error.
- `--emit-schema` in text mode (the JSON-mode emit_schema path is
  already covered by other tests) → writes JSON schemas to
  ``.drt/schemas/`` and prints the paths.

Both paths require nothing more than a minimal ``drt_project.yml`` in
cwd; no profile loading or sync execution involved.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from drt.cli.main import app
from drt.mcp._context import McpContext
from drt.mcp.tools.validate import validate as mcp_validate
from tests.unit._state_cli_helpers import write_state_baseline

runner = CliRunner()


_LATE_FAILURES = [
    pytest.param(
        {
            "model": "ref('customers')",
            "contract": {"enforced": True, "source": "dbt"},
        },
        "dbt manifest not found",
        id="missing-dbt-manifest",
    ),
    pytest.param(
        {"model": "SELECT {{ var('missing_model_var') }}"},
        "Undefined var 'missing_model_var'",
        id="undefined-model-var",
    ),
]


@pytest.fixture
def empty_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A drt project with no syncs/."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text(
        yaml.dump({"name": "t", "version": "0.1", "profile": "default"})
    )
    (tmp_path / "syncs").mkdir()
    return tmp_path


@pytest.fixture
def project_with_sync(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A drt project with one minimal valid sync. emit_schema only fires
    once result.syncs is non-empty (the no-syncs branch returns early)."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text(
        yaml.dump({"name": "t", "version": "0.1", "profile": "default"})
    )
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "post_users.yml").write_text(
        yaml.dump(
            {
                "name": "post_users",
                "model": "SELECT 1 AS id",
                "destination": {
                    "type": "rest_api",
                    "url": "https://example.com",
                    "method": "POST",
                },
            }
        )
    )
    return tmp_path


def test_validate_select_nonexistent_sync_exits_1(empty_project: Path) -> None:
    """``--select <unknown>`` exits 1 with 'No sync named' error."""
    result = runner.invoke(app, ["validate", "--select", "nonexistent_sync"])
    assert result.exit_code == 1
    assert "No sync named 'nonexistent_sync' found." in result.output


@pytest.mark.parametrize(
    ("name", "token", "matches"),
    [
        ("broken_sync", "*", True),
        ("broken_sync", "all", True),
        ("broken_sync", "tag:finance", False),
        ("broken_sync", "broken_*", True),
        ("broken_sync", "other_*", False),
    ],
)
def test_error_key_selector_matching_uses_only_bare_names_and_globs(
    name: str, token: str, matches: bool
) -> None:
    from drt.cli.commands.validate import _fnmatch_token

    assert _fnmatch_token(name, token) is matches


def test_validate_selects_a_broken_sync_by_its_error_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "broken.yml").write_text("name: broken\nmodel: SELECT 1\n")

    result = runner.invoke(app, ["validate", "--select", "broken", "--output", "json"])

    assert result.exit_code == 1
    payload = json.loads(result.output)
    assert [entry["name"] for entry in payload["results"]] == ["broken"]
    assert payload["results"][0]["valid"] is False
    assert any("destination" in message for message in payload["results"][0]["errors"])


def test_validate_selection_keeps_project_hook_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\non_run_start: []\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "selected.yml").write_text(
        yaml.dump(
            {
                "name": "selected",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.test"},
            }
        )
    )

    result = runner.invoke(app, ["validate", "--select", "selected", "--output", "json"])

    assert result.exit_code == 1
    payload = json.loads(result.output)
    by_name = {entry["name"]: entry for entry in payload["results"]}
    assert by_name["selected"]["valid"] is True
    assert by_name["drt_project"]["valid"] is False
    assert "on_run_start" in " ".join(by_name["drt_project"]["errors"])


def test_validate_exclude_filters_broken_sync_error_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    for name in ("excluded_broken", "reported_broken"):
        (syncs_dir / f"{name}.yml").write_text(f"name: {name}\nmodel: SELECT 1\n")

    result = runner.invoke(
        app,
        [
            "validate",
            "--select",
            "*",
            "--exclude",
            "excluded_*",
            "--output",
            "json",
        ],
    )

    assert result.exit_code == 1
    payload = json.loads(result.output)
    assert [entry["name"] for entry in payload["results"]] == ["reported_broken"]


@pytest.mark.parametrize("selector", ["tag:finance", "destination:rest_api"])
def test_validate_selects_hook_invalid_syncs_by_parseable_metadata_with_mcp_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, selector: str
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: missing\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    base = {
        "model": "SELECT 1",
        "tags": ["finance"],
        "destination": {"type": "rest_api", "url": "https://example.test"},
    }
    (syncs_dir / "valid.yml").write_text(yaml.safe_dump({"name": "valid", **base}))
    (syncs_dir / "invalid.yml").write_text(
        yaml.safe_dump(
            {
                "name": "invalid",
                **base,
                "sync": {"hooks": {"pre_extract": [{"sql": "SELECT '{{ undocumented_name }}'"}]}},
            }
        )
    )

    cli = runner.invoke(app, ["validate", "--select", selector, "--output", "json"])
    mcp = mcp_validate(McpContext(tmp_path), select=[selector])

    assert cli.exit_code == 1
    cli_by_name = {entry["name"]: entry for entry in json.loads(cli.output)["results"]}
    assert cli_by_name["valid"]["valid"] is True
    assert cli_by_name["invalid"]["valid"] is False
    assert mcp["valid"] == ["valid"]
    assert "invalid" in mcp["errors"]


@pytest.mark.parametrize("exclude", ["tag:finance", "destination:rest_api"])
def test_validate_excludes_hook_invalid_sync_by_parseable_metadata_with_mcp_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, exclude: str
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: missing\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "valid.yml").write_text(
        yaml.safe_dump(
            {
                "name": "valid",
                "model": "SELECT 1",
                "tags": ["operations"],
                "destination": {"type": "file", "path": "valid.jsonl"},
            }
        )
    )
    (syncs_dir / "invalid.yml").write_text(
        yaml.safe_dump(
            {
                "name": "invalid",
                "model": "SELECT 1",
                "tags": ["finance"],
                "destination": {"type": "rest_api", "url": "https://example.test"},
                "sync": {"hooks": {"pre_extract": [{"sql": "SELECT '{{ undocumented_name }}'"}]}},
            }
        )
    )

    cli = runner.invoke(app, ["validate", "--exclude", exclude, "--output", "json"])
    mcp = mcp_validate(McpContext(tmp_path), exclude=[exclude])

    assert cli.exit_code == 0, cli.output
    assert [entry["name"] for entry in json.loads(cli.output)["results"]] == ["valid"]
    assert mcp["valid"] == ["valid"]
    assert "invalid" not in mcp["errors"]


@pytest.mark.parametrize(("late_fields", "expected_error"), _LATE_FAILURES)
@pytest.mark.parametrize("selector", ["tag:finance", "destination:rest_api"])
def test_validate_selects_post_schema_failures_by_candidate_metadata_with_mcp_parity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    late_fields: dict[str, object],
    expected_error: str,
    selector: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\nvars: {}\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "filename_does_not_match.yml").write_text(
        yaml.safe_dump(
            {
                "name": "late_invalid",
                "tags": ["finance"],
                "destination": {"type": "rest_api", "url": "https://example.test"},
                **late_fields,
            },
            sort_keys=False,
        )
    )

    cli = runner.invoke(app, ["validate", "--select", selector, "--output", "json"])
    mcp = mcp_validate(McpContext(tmp_path), select=[selector])

    assert cli.exit_code == 1, cli.output
    cli_by_name = {entry["name"]: entry for entry in json.loads(cli.output)["results"]}
    assert expected_error in " ".join(cli_by_name["late_invalid"]["errors"])
    assert expected_error in " ".join(mcp["errors"]["late_invalid"])
    assert "filename_does_not_match" not in cli_by_name
    assert "selection" not in mcp["errors"]


@pytest.mark.parametrize(("late_fields", "expected_error"), _LATE_FAILURES)
@pytest.mark.parametrize("exclude", ["tag:finance", "destination:rest_api"])
def test_validate_excludes_post_schema_failures_by_candidate_metadata_with_mcp_parity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    late_fields: dict[str, object],
    expected_error: str,
    exclude: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\nvars: {}\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "keep.yml").write_text(
        yaml.safe_dump(
            {
                "name": "keep",
                "model": "SELECT 1",
                "tags": ["operations"],
                "destination": {"type": "file", "path": "keep.jsonl"},
            }
        )
    )
    (syncs_dir / "late.yml").write_text(
        yaml.safe_dump(
            {
                "name": "late_invalid",
                "tags": ["finance"],
                "destination": {"type": "rest_api", "url": "https://example.test"},
                **late_fields,
            },
            sort_keys=False,
        )
    )

    cli = runner.invoke(app, ["validate", "--exclude", exclude, "--output", "json"])
    mcp = mcp_validate(McpContext(tmp_path), exclude=[exclude])

    assert cli.exit_code == 0, cli.output
    assert [entry["name"] for entry in json.loads(cli.output)["results"]] == ["keep"]
    assert mcp["valid"] == ["keep"]
    assert "late_invalid" not in mcp["errors"]
    assert expected_error not in json.dumps(mcp)


def test_project_errors_cannot_be_removed_by_sync_exclusion_with_mcp_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\nprofile: missing\non_run_start:\n  - sql: SELECT '{{ undocumented_name }}'\n"
    )
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "users.yml").write_text(
        "name: users\nmodel: SELECT 1\ndestination: {type: rest_api, url: https://example.test}\n"
    )

    cli = runner.invoke(app, ["validate", "--exclude", "drt_project", "--output", "json"])
    mcp = mcp_validate(McpContext(tmp_path), exclude=["drt_project"])

    assert cli.exit_code == 1
    cli_by_name = {entry["name"]: entry for entry in json.loads(cli.output)["results"]}
    assert cli_by_name["users"]["valid"] is True
    assert cli_by_name["drt_project"]["valid"] is False
    assert mcp["valid"] == ["users"]
    assert "drt_project" in mcp["errors"]


def test_validate_reports_content_free_diagnostic_for_malformed_non_hook_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    leaked_value = "ghp_NON_HOOK_PROJECT_YAML_SECRET"
    (tmp_path / "drt_project.yml").write_text(f'name: demo\nvars: [\n  - "{leaked_value}"\n')
    (tmp_path / "syncs").mkdir()

    result = runner.invoke(app, ["validate", "--output", "json"])

    assert result.exit_code == 1
    payload = json.loads(result.output)
    errors = payload["results"][0]["errors"]
    assert errors == ["drt_project.yml: invalid YAML at line 3, column 3"]
    assert leaked_value not in result.output
    assert '- "' not in result.output


def test_validate_reports_when_exclude_removes_every_non_state_selection(
    project_with_sync: Path,
) -> None:
    result = runner.invoke(app, ["validate", "--select", "*", "--exclude", "*"])

    assert result.exit_code == 1
    assert "Selection matched no syncs (after --exclude)." in result.output


def test_validate_emit_schema_text_mode_writes_files(project_with_sync: Path) -> None:
    """``--emit-schema`` (text mode) writes schemas under .drt/schemas/."""
    result = runner.invoke(app, ["validate", "--emit-schema"])
    assert result.exit_code == 0
    schemas_dir = project_with_sync / ".drt" / "schemas"
    assert schemas_dir.exists()
    schema_files = list(schemas_dir.glob("*.json"))
    assert len(schema_files) > 0
    assert "Schemas written to" in result.output


def test_validate_select_state_modified_reports_only_changed_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    for name in ("unchanged", "changed"):
        (syncs_dir / f"{name}.yml").write_text(
            yaml.dump(
                {
                    "name": name,
                    "model": "SELECT 1 AS id",
                    "destination": {
                        "type": "rest_api",
                        "url": f"https://example.com/{name}",
                        "method": "POST",
                    },
                }
            )
        )
    baseline = write_state_baseline(tmp_path)
    with (syncs_dir / "changed.yml").open("a", encoding="utf-8") as f:
        f.write("\n# changed in this branch\n")

    result = runner.invoke(
        app,
        [
            "validate",
            "--select",
            "state:modified",
            "--state",
            str(baseline),
            "--output",
            "json",
        ],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert [entry["name"] for entry in payload["results"]] == ["changed"]


def test_validate_select_state_modified_no_changes_is_a_clean_noop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "unchanged.yml").write_text(
        yaml.dump(
            {
                "name": "unchanged",
                "model": "SELECT 1 AS id",
                "destination": {
                    "type": "rest_api",
                    "url": "https://example.com/unchanged",
                    "method": "POST",
                },
            }
        )
    )
    baseline = write_state_baseline(tmp_path)

    result = runner.invoke(
        app, ["validate", "--select", "state:modified", "--state", str(baseline)]
    )

    assert result.exit_code == 0, result.output


def test_validate_state_modified_omits_unchanged_hook_invalid_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hook-invalid syncs parsed successfully, so state selectors can safely
    filter them by the same fingerprint membership as valid syncs."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "unchanged_invalid.yml").write_text(
        yaml.safe_dump(
            {
                "name": "unchanged_invalid",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.test"},
                "sync": {"hooks": {"pre_extract": [{"sql": "SELECT '{{ undocumented_name }}'"}]}},
            }
        )
    )
    baseline = write_state_baseline(tmp_path)

    result = runner.invoke(
        app,
        [
            "validate",
            "--select",
            "state:modified",
            "--state",
            str(baseline),
        ],
    )

    assert result.exit_code == 0, result.output
    assert "No syncs changed relative to the baseline" in result.output
    assert "unchanged_invalid" not in result.output


def test_validate_select_state_modified_still_reports_a_changed_broken_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A broken sync has no SyncConfig, so it can't be matched via state-diff
    membership the way a valid sync can. That must not let a changed-but-
    broken sync silently disappear from --select state:modified output just
    because another, valid sync also changed and got selected."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "changed_valid.yml").write_text(
        yaml.dump(
            {
                "name": "changed_valid",
                "model": "SELECT 1 AS id",
                "destination": {
                    "type": "rest_api",
                    "url": "https://example.com/valid",
                    "method": "POST",
                },
            }
        )
    )
    # Starts out valid so write_state_baseline() (which uses the strict
    # load_syncs()) can include it in the baseline at all.
    (syncs_dir / "changed_broken.yml").write_text(
        yaml.dump(
            {
                "name": "changed_broken",
                "model": "SELECT 1 AS id",
                "destination": {
                    "type": "rest_api",
                    "url": "https://example.com/broken",
                    "method": "POST",
                },
            }
        )
    )
    baseline = write_state_baseline(tmp_path)
    with (syncs_dir / "changed_valid.yml").open("a", encoding="utf-8") as f:
        f.write("\n# changed in this branch\n")
    # Now break it: missing the required `destination` key entirely -- fails
    # SyncConfig validation, so it never gets a SyncConfig and lives only in
    # result.errors (keyed by file stem, not by its own `name:` field).
    (syncs_dir / "changed_broken.yml").write_text(
        yaml.dump({"name": "changed_broken", "model": "SELECT 1"})
    )

    result = runner.invoke(
        app,
        [
            "validate",
            "--select",
            "state:modified",
            "--state",
            str(baseline),
            "--output",
            "json",
        ],
    )

    payload = json.loads(result.output)
    by_name = {entry["name"]: entry for entry in payload["results"]}
    assert "changed_broken" in by_name, payload
    assert by_name["changed_broken"]["valid"] is False
    assert "changed_valid" in by_name


@pytest.mark.parametrize(("late_fields", "expected_error"), _LATE_FAILURES)
def test_validate_state_modified_reports_changed_post_schema_failure_by_real_name(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    late_fields: dict[str, object],
    expected_error: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\nvars: {}\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    path = syncs_dir / "filename_does_not_match.yml"
    base = {
        "name": "late_invalid",
        "model": "SELECT 1",
        "tags": ["finance"],
        "destination": {"type": "rest_api", "url": "https://example.test"},
    }
    path.write_text(yaml.safe_dump(base, sort_keys=False))
    baseline = write_state_baseline(tmp_path)
    path.write_text(yaml.safe_dump({**base, **late_fields}, sort_keys=False))

    cli = runner.invoke(
        app,
        [
            "validate",
            "--select",
            "state:modified",
            "--state",
            str(baseline),
            "--output",
            "json",
        ],
    )

    assert cli.exit_code == 1, cli.output
    by_name = {entry["name"]: entry for entry in json.loads(cli.output)["results"]}
    assert expected_error in " ".join(by_name["late_invalid"]["errors"])
    assert "filename_does_not_match" not in by_name


def test_validate_json_strict_promotes_warnings_and_includes_connection_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "secret.yml").write_text(
        yaml.dump(
            {
                "name": "secret",
                "model": "SELECT 1",
                "destination": {
                    "type": "rest_api",
                    "url": "https://example.test",
                    "auth": {"type": "bearer", "token": "sk-" + "a" * 32},
                },
            }
        )
    )

    result = runner.invoke(
        app,
        ["validate", "--output", "json", "--strict", "--check-connection"],
    )

    assert result.exit_code == 1
    (entry,) = json.loads(result.output)["results"]
    assert entry["name"] == "secret"
    assert entry["valid"] is False
    assert "hardcoded secret" in entry["errors"][0]
    assert entry["connection_test"] == {"success": None, "error": None, "skipped": True}


def test_validate_json_reports_parse_errors_with_their_secret_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "broken.yml").write_text(
        "name: broken\nmodel: SELECT 1\napi_key: sk-" + "b" * 32 + "\n"
    )

    result = runner.invoke(app, ["validate", "--output", "json"])

    assert result.exit_code == 1
    (entry,) = json.loads(result.output)["results"]
    assert entry["name"] == "broken"
    assert entry["valid"] is False
    assert any("destination" in message for message in entry["errors"])
    assert entry["warnings"][0]["path"] == "api_key"
    assert "hardcoded secret" in entry["warnings"][0]["message"]


def test_validate_reports_project_hook_secret_not_owned_by_a_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.config.profiles import DuckDBProfile

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: DuckDBProfile(type="duckdb", database=":memory:"),
    )
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\non_run_start:\n  - sql: SELECT 'ghp_" + "C" * 24 + "'\n"
    )
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "selected.yml").write_text(
        yaml.dump(
            {
                "name": "selected",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.test"},
            }
        )
    )

    json_result = runner.invoke(app, ["validate", "--output", "json"])
    text_result = runner.invoke(app, ["validate"])

    # Project-level on_run_start is not executed yet, so validate rejects it
    # (fail closed); the hardcoded-secret warning is still reported alongside.
    assert json_result.exit_code == 1
    by_name = {entry["name"]: entry for entry in json.loads(json_result.output)["results"]}
    assert by_name["drt_project"]["valid"] is False
    assert by_name["drt_project"]["errors"] == ["on_run_start hooks are not executed yet."]
    assert by_name["drt_project"]["warnings"][0]["path"] == "on_run_start.[0].sql"
    assert text_result.exit_code == 1
    assert "WARNING drt_project:" in text_result.output
    assert "on_run_start.[0].sql" in text_result.output
