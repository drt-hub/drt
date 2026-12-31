"""CLI recovery tests for the Anthropic AI batch sidecar."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, cast

import pytest
from typer.testing import CliRunner

from drt.cli.main import app
from drt.state.ai_batch import (
    AiBatchInvalidTransitionError,
    AiBatchManifestEntry,
    AiBatchRecord,
    BatchState,
    LocalAiBatchStore,
    make_custom_id,
)

runner = CliRunner()
_NOW = datetime(2026, 12, 20, tzinfo=timezone.utc)
_SECRET = "s" * 64


class _FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz: object = None) -> datetime:
        del tz
        return _NOW


def _write_project(project_dir: Path) -> None:
    (project_dir / "drt_project.yml").write_text("name: test\nprofile: default\n", encoding="utf-8")
    (project_dir / "syncs").mkdir()
    yaml = (
        "name: enrich\nmodel: SELECT 1\n"
        "destination:\n  type: duckdb\n  database: output.duckdb\n  table: target\n"
        "  mode: merge\n  upsert_key: [id]\n"
        "sync:\n  mode: full\n  ai:\n    provider: anthropic\n    mode: batch\n"
        "    model: claude-test\n    prompt: 'classify {{ row.id }}'\n"
        "    output_schema:\n      type: object\n      properties:\n"
        "        label: {type: string}\n      required: [label]\n"
        "      additionalProperties: false\n    auth:\n      api_key_env: TEST_BATCH_KEY\n"
    )
    (project_dir / "syncs" / "enrich.yml").write_text(yaml, encoding="utf-8")


def _record(*, state: str = "prepared", batch_id: str | None = None) -> AiBatchRecord:
    custom_id = make_custom_id("run-1", 0, _SECRET)
    return AiBatchRecord(
        sync_name="enrich",
        run_id="run-1",
        config_fingerprint="fp-1",
        state=cast(BatchState, state),
        created_at="2026-12-20T00:00:00+00:00",
        expires_at="2027-01-01T00:00:00+00:00",
        custom_id_manifest={
            custom_id: AiBatchManifestEntry(
                custom_id=custom_id,
                post_mask_row={"id": "ROW-VALUE", "secret": "ROW-SECRET"},
                cursor="1",
                identity_hash="sha256:" + "b" * 64,
            )
        },
        batch_id=batch_id,
        custom_id_secret=_SECRET,
    )


def _seed_unknown(project_dir: Path) -> LocalAiBatchStore:
    store = LocalAiBatchStore(project_dir, clock=lambda: _NOW)
    store.create_prepared(_record())
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=0,
        now=_NOW,
    )
    store.transition(
        "enrich",
        to_state="submitting",
        owner=claimed.lease.owner if claimed.lease else "missing",
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
        now=_NOW,
    )
    with pytest.raises(AiBatchInvalidTransitionError):
        store.claim(
            "enrich",
            owner="recovery",
            lease_seconds=60,
            config_fingerprint="fp-1",
            fencing_token=claimed.fencing_token,
            now=_NOW.replace(minute=1, second=1),
        )
    return store


def _seed_ended(project_dir: Path) -> LocalAiBatchStore:
    store = LocalAiBatchStore(project_dir, clock=lambda: _NOW)
    store.create_prepared(_record())
    claimed = store.claim(
        "enrich", owner="worker", lease_seconds=300, config_fingerprint="fp-1", fencing_token=0
    )
    owner = claimed.lease.owner if claimed.lease else "missing"
    submitting = store.transition(
        "enrich",
        to_state="submitting",
        owner=owner,
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
    )
    accepted = store.transition(
        "enrich",
        to_state="accepted",
        owner=owner,
        config_fingerprint="fp-1",
        fencing_token=submitting.fencing_token,
        batch_id="msgbatch_terminal",
    )
    in_progress = store.transition(
        "enrich",
        to_state="in_progress",
        owner=owner,
        config_fingerprint="fp-1",
        fencing_token=accepted.fencing_token,
    )
    store.transition(
        "enrich",
        to_state="ended",
        owner=owner,
        config_fingerprint="fp-1",
        fencing_token=in_progress.fencing_token,
    )
    return store


@pytest.fixture(autouse=True)
def _fixed_cli_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("drt.cli.commands.ai_batch.datetime", _FrozenDatetime)


def test_status_is_content_free(tmp_path: Path, monkeypatch: Any) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    _seed_unknown(tmp_path)
    result = runner.invoke(app, ["ai-batch", "status", "enrich", "--output", "json"])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["state"] == "submission_unknown"
    assert payload["row_count"] == 1 and payload["lease_active"] is False
    assert "ROW-VALUE" not in result.output
    assert "ROW-SECRET" not in result.output and _SECRET not in result.output


def test_declined_resolution_does_not_mutate(tmp_path: Path, monkeypatch: Any) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = _seed_unknown(tmp_path)
    before = store.get("enrich")
    result = runner.invoke(
        app,
        ["ai-batch", "resolve", "enrich", "--never-submitted", "--reason", "verified"],
        input="n\n",
    )
    assert result.exit_code == 1 and "paying twice" in result.output
    assert store.get("enrich") == before


def test_accepted_resolution_only_records_the_supplied_id(tmp_path: Path, monkeypatch: Any) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = _seed_unknown(tmp_path)
    result = runner.invoke(
        app,
        [
            "ai-batch",
            "resolve",
            "enrich",
            "--accepted",
            "msgbatch_recovered",
            "--reason",
            "verified",
            "--yes",
            "--output",
            "json",
        ],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["state"] == "accepted"
    assert payload["provider_batch_id"] == "msgbatch_recovered"
    assert "ROW-VALUE" not in result.output
    record = store.get("enrich")
    assert record is not None and record.state == "accepted"


def test_never_submitted_scrubs_record_for_the_next_run(tmp_path: Path, monkeypatch: Any) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = _seed_unknown(tmp_path)
    result = runner.invoke(
        app,
        ["ai-batch", "resolve", "enrich", "--never-submitted", "--reason", "verified", "--yes"],
    )
    assert result.exit_code == 0, result.output
    record = store.get("enrich")
    assert record is not None and record.state == "expired" and record.custom_id_manifest == {}
    store.create_prepared(_record())


def test_live_submitting_lease_is_refused(tmp_path: Path, monkeypatch: Any) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = LocalAiBatchStore(tmp_path, clock=lambda: _NOW)
    store.create_prepared(_record())
    claimed = store.claim(
        "enrich", owner="worker", lease_seconds=60, config_fingerprint="fp-1", fencing_token=0
    )
    store.transition(
        "enrich",
        to_state="submitting",
        owner=claimed.lease.owner if claimed.lease else "missing",
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
    )
    result = runner.invoke(
        app,
        ["ai-batch", "resolve", "enrich", "--accepted", "msgbatch_x", "--reason", "verified"],
    )
    assert result.exit_code == 1 and "live lease" in result.output


def test_terminal_pending_batch_can_be_discarded_explicitly(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = _seed_ended(tmp_path)
    declined = runner.invoke(app, ["ai-batch", "discard", "enrich"], input="n\n")
    assert declined.exit_code == 1 and store.get("enrich") is not None
    result = runner.invoke(app, ["ai-batch", "discard", "enrich", "--yes", "--output", "json"])
    assert result.exit_code == 0, result.output
    assert "ROW-VALUE" not in result.output
    record = store.get("enrich")
    assert record is not None and record.state == "expired" and record.custom_id_manifest == {}
    store.create_prepared(_record())


def test_discard_refuses_nonterminal_states(tmp_path: Path, monkeypatch: Any) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    _seed_unknown(tmp_path)
    result = runner.invoke(app, ["ai-batch", "discard", "enrich", "--yes"])
    assert result.exit_code == 1 and "ai-batch resolve enrich" in result.output


def test_status_all_and_invalid_output(tmp_path: Path, monkeypatch: Any) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    empty = runner.invoke(app, ["ai-batch", "status"])
    assert empty.exit_code == 0 and "No AI batch recovery records" in empty.output
    invalid = runner.invoke(app, ["ai-batch", "status", "-o", "yaml"])
    assert invalid.exit_code == 2 and "--output must be" in invalid.output


def test_backend_without_batch_support_is_refused(tmp_path: Path, monkeypatch: Any) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)

    class _Bundle:
        ai_batch = None

    monkeypatch.setattr(
        "drt.cli.commands.ai_batch.build_state_bundle", lambda project, path: _Bundle()
    )
    result = runner.invoke(app, ["ai-batch", "status"])
    assert result.exit_code == 1 and "does not support AI batch recovery" in result.output
