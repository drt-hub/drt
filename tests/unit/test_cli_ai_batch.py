"""CLI recovery tests for the Anthropic AI batch sidecar."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, cast

import pytest
from typer.testing import CliRunner

from drt.cli.main import app
from drt.state.ai_batch import (
    AiBatchInvalidTransitionError,
    AiBatchLeaseError,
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
                post_mask_row={
                    "id": "ROW-VALUE",
                    "secret": "ROW-SECRET",
                    "api_key": "API-KEY-VALUE",
                },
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


def _seed_ended(
    project_dir: Path,
    *,
    claim_at: datetime = _NOW,
    lease_seconds: float = 300,
) -> LocalAiBatchStore:
    store = LocalAiBatchStore(project_dir, clock=lambda: _NOW)
    transition_at = claim_at
    store.create_prepared(_record())
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=lease_seconds,
        config_fingerprint="fp-1",
        fencing_token=0,
        now=claim_at,
    )
    owner = claimed.lease.owner if claimed.lease else "missing"
    submitting = store.transition(
        "enrich",
        to_state="submitting",
        owner=owner,
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
        now=transition_at,
    )
    accepted = store.transition(
        "enrich",
        to_state="accepted",
        owner=owner,
        config_fingerprint="fp-1",
        fencing_token=submitting.fencing_token,
        batch_id="msgbatch_terminal",
        now=transition_at,
    )
    in_progress = store.transition(
        "enrich",
        to_state="in_progress",
        owner=owner,
        config_fingerprint="fp-1",
        fencing_token=accepted.fencing_token,
        now=transition_at,
    )
    store.transition(
        "enrich",
        to_state="ended",
        owner=owner,
        config_fingerprint="fp-1",
        fencing_token=in_progress.fencing_token,
        now=transition_at,
    )
    return store


def _seed_submitting(
    project_dir: Path, *, claim_at: datetime = _NOW, lease_seconds: float = 300
) -> LocalAiBatchStore:
    store = LocalAiBatchStore(project_dir, clock=lambda: _NOW)
    store.create_prepared(_record())
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=lease_seconds,
        config_fingerprint="fp-1",
        fencing_token=0,
        now=claim_at,
    )
    store.transition(
        "enrich",
        to_state="submitting",
        owner=claimed.lease.owner if claimed.lease else "missing",
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
        now=claim_at,
    )
    return store


def _seed_terminal(project_dir: Path, *, applied: bool = False) -> LocalAiBatchStore:
    store = _seed_submitting(project_dir)
    submitting = store.get("enrich")
    assert submitting is not None and submitting.lease is not None
    accepted = store.transition(
        "enrich",
        to_state="accepted",
        owner=submitting.lease.owner,
        config_fingerprint="fp-1",
        fencing_token=submitting.fencing_token,
        batch_id="msgbatch_terminal",
    )
    in_progress = store.transition(
        "enrich",
        to_state="in_progress",
        owner=accepted.lease.owner if accepted.lease else submitting.lease.owner,
        config_fingerprint="fp-1",
        fencing_token=accepted.fencing_token,
    )
    ended = store.transition(
        "enrich",
        to_state="ended",
        owner=in_progress.lease.owner if in_progress.lease else submitting.lease.owner,
        config_fingerprint="fp-1",
        fencing_token=in_progress.fencing_token,
    )
    if applied:
        store.transition(
            "enrich",
            to_state="applied",
            owner=ended.lease.owner if ended.lease else submitting.lease.owner,
            config_fingerprint="fp-1",
            fencing_token=ended.fencing_token,
            now=_NOW,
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
    assert set(payload) == {
        "config_differs",
        "created_at",
        "expires_at",
        "lease_active",
        "next_action",
        "note",
        "provider_batch_id",
        "row_count",
        "state",
        "sync",
        "updated_at",
    }
    assert "ROW-VALUE" not in result.output
    assert "ROW-SECRET" not in result.output
    assert "API-KEY-VALUE" not in result.output and _SECRET not in result.output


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
    assert "API-KEY-VALUE" not in result.output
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
    store = _seed_ended(tmp_path, claim_at=_NOW - timedelta(seconds=2), lease_seconds=1)
    declined = runner.invoke(app, ["ai-batch", "discard", "enrich"], input="n\n")
    assert declined.exit_code == 1 and store.get("enrich") is not None
    result = runner.invoke(app, ["ai-batch", "discard", "enrich", "--yes", "--output", "json"])
    assert result.exit_code == 0, result.output
    assert "ROW-VALUE" not in result.output
    assert "API-KEY-VALUE" not in result.output
    record = store.get("enrich")
    assert record is not None and record.state == "expired" and record.custom_id_manifest == {}
    store.create_prepared(_record())


def test_discard_refuses_an_ended_batch_with_a_live_lease(tmp_path: Path, monkeypatch: Any) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = _seed_ended(tmp_path)
    monkeypatch.setattr("drt.state.ai_batch.datetime", _FrozenDatetime)

    result = runner.invoke(app, ["ai-batch", "discard", "enrich", "--yes"])

    assert result.exit_code == 1 and "actively claimed" in result.output
    current = store.get("enrich")
    assert current is not None and current.state == "ended" and current.custom_id_manifest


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


def test_missing_record_is_refused_and_selected_status_is_empty(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)

    status = runner.invoke(app, ["ai-batch", "status", "enrich"])
    assert status.exit_code == 0 and "No AI batch recovery record" in status.output

    missing = runner.invoke(
        app,
        ["ai-batch", "resolve", "enrich", "--never-submitted", "--reason", "verified"],
    )
    assert missing.exit_code == 1 and "No AI batch recovery record" in missing.output


def test_corrupt_record_is_refused_without_echoing_sidecar_contents(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    sidecar = tmp_path / ".drt/state/ai-batch/enrich.json"
    sidecar.parent.mkdir(parents=True)
    sidecar.write_text('{"post_mask_row": "ROW-VALUE",', encoding="utf-8")

    result = runner.invoke(app, ["ai-batch", "status", "enrich", "--output", "json"])
    assert result.exit_code == 1
    assert "corrupt" in result.output
    assert "ROW-VALUE" not in result.output

    resolve = runner.invoke(
        app,
        ["ai-batch", "resolve", "enrich", "--never-submitted", "--reason", "verified"],
    )
    assert resolve.exit_code == 1 and "corrupt" in resolve.output


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ("prepared", "Nothing was submitted"),
        ("submitting-active", "Wait for the active run"),
        ("submitting-expired", "stopped while submitting"),
        ("accepted", "finish the saved batch"),
        ("in_progress", "finish the saved batch"),
        ("ended", "retry delivery"),
        ("applied", "was applied"),
    ],
)
def test_status_describes_each_recovery_state(
    tmp_path: Path, monkeypatch: Any, state: str, expected: str
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    if state == "prepared":
        store = LocalAiBatchStore(tmp_path, clock=lambda: _NOW)
        store.create_prepared(_record())
    elif state == "submitting-active":
        _seed_submitting(tmp_path)
    elif state == "submitting-expired":
        _seed_submitting(tmp_path, claim_at=_NOW - timedelta(seconds=2), lease_seconds=1)
    else:
        if state == "accepted":
            _seed_submitting(tmp_path)
            submitting = LocalAiBatchStore(tmp_path).get("enrich")
            assert submitting is not None and submitting.lease is not None
            LocalAiBatchStore(tmp_path).transition(
                "enrich",
                to_state="accepted",
                owner=submitting.lease.owner,
                config_fingerprint="fp-1",
                fencing_token=submitting.fencing_token,
                batch_id="msgbatch_status",
                now=_NOW,
            )
        elif state == "in_progress":
            _seed_submitting(tmp_path)
            current = LocalAiBatchStore(tmp_path).get("enrich")
            assert current is not None and current.lease is not None
            accepted = LocalAiBatchStore(tmp_path).transition(
                "enrich",
                to_state="accepted",
                owner=current.lease.owner,
                config_fingerprint="fp-1",
                fencing_token=current.fencing_token,
                batch_id="msgbatch_status",
                now=_NOW,
            )
            LocalAiBatchStore(tmp_path).transition(
                "enrich",
                to_state="in_progress",
                owner=accepted.lease.owner or current.lease.owner,
                config_fingerprint="fp-1",
                fencing_token=accepted.fencing_token,
                now=_NOW,
            )
        else:
            _seed_terminal(tmp_path, applied=state == "applied")
    monkeypatch.setattr("drt.cli.commands.ai_batch._current_fingerprint", lambda sync: "fp-1")
    result = runner.invoke(app, ["ai-batch", "status", "enrich"])
    assert result.exit_code == 0, result.output
    assert expected in result.output


def test_expired_status_and_clean_tombstone_have_distinct_next_actions(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = _seed_unknown(tmp_path)
    resolved = runner.invoke(
        app,
        ["ai-batch", "resolve", "enrich", "--never-submitted", "--reason", "verified", "--yes"],
    )
    assert resolved.exit_code == 0, resolved.output
    clean = runner.invoke(app, ["ai-batch", "status", "enrich"])
    assert "Nothing is left to recover" in clean.output

    store.create_prepared(_record())
    expired_at = datetime(2027, 1, 2, tzinfo=timezone.utc)
    with pytest.raises(AiBatchInvalidTransitionError):
        store.claim(
            "enrich",
            owner="late-worker",
            lease_seconds=60,
            config_fingerprint="fp-1",
            fencing_token=store.get("enrich").fencing_token if store.get("enrich") else 0,
            now=expired_at,
        )
    pending = runner.invoke(app, ["ai-batch", "status", "enrich"])
    assert "Confirm provider results are gone" in pending.output


def test_text_status_reports_configuration_note_without_sensitive_values(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    _seed_terminal(tmp_path)
    result = runner.invoke(app, ["ai-batch", "status", "enrich"])
    assert result.exit_code == 0, result.output
    assert "current sync configuration differs" in result.output
    assert "ROW-VALUE" not in result.output
    assert "ROW-SECRET" not in result.output
    assert _SECRET not in result.output


def test_config_fingerprint_failure_is_safe_and_json_remains_content_free(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    _seed_unknown(tmp_path)
    monkeypatch.setattr(
        "drt.cli.commands.ai_batch._current_fingerprint",
        lambda sync: (_ for _ in ()).throw(RuntimeError("config contains a secret")),
    )
    result = runner.invoke(app, ["ai-batch", "status", "enrich", "--output", "json"])
    assert result.exit_code == 0, result.output
    assert "config contains a secret" not in result.output
    assert "ROW-VALUE" not in result.output
    assert "ROW-SECRET" not in result.output
    assert _SECRET not in result.output


def test_resolve_requires_exactly_one_resolution_option(tmp_path: Path, monkeypatch: Any) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(app, ["ai-batch", "resolve", "enrich", "--reason", "verified"])
    assert result.exit_code == 2 and "Choose exactly one" in result.output


def test_expired_submitting_record_can_be_resolved_from_real_local_state(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = _seed_submitting(tmp_path, claim_at=_NOW - timedelta(seconds=2), lease_seconds=1)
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
    assert json.loads(result.output)["state"] == "accepted"
    recovered = store.get("enrich")
    assert recovered is not None and recovered.state == "accepted"


def test_resolve_rejects_a_non_ambiguous_state_without_mutating_it(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = LocalAiBatchStore(tmp_path, clock=lambda: _NOW)
    store.create_prepared(_record())
    before = store.get("enrich")
    result = runner.invoke(
        app,
        ["ai-batch", "resolve", "enrich", "--accepted", "msgbatch_x", "--reason", "verified"],
    )
    assert result.exit_code == 1 and "cannot resolve batch in state 'prepared'" in result.output
    assert store.get("enrich") == before


def test_resolve_reports_a_concurrent_local_state_change_without_leaking_rows(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = _seed_unknown(tmp_path)
    original = LocalAiBatchStore.reconcile_submission_unknown

    def race(self: LocalAiBatchStore, sync_name: str, **kwargs: Any) -> Any:
        other = LocalAiBatchStore(tmp_path)
        original(other, sync_name, **kwargs)
        return original(self, sync_name, **kwargs)

    monkeypatch.setattr(LocalAiBatchStore, "reconcile_submission_unknown", race)
    result = runner.invoke(
        app,
        [
            "ai-batch",
            "resolve",
            "enrich",
            "--accepted",
            "msgbatch_race",
            "--reason",
            "verified",
            "--yes",
        ],
    )
    assert result.exit_code == 1 and "only valid for that state" in result.output
    assert "ROW-VALUE" not in result.output and "ROW-SECRET" not in result.output
    current = store.get("enrich")
    assert current is not None and current.state == "accepted"


def test_discard_reports_a_concurrent_local_state_change_without_leaking_rows(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = _seed_ended(tmp_path)
    original = LocalAiBatchStore.cleanup

    def race(self: LocalAiBatchStore, sync_name: str, **kwargs: Any) -> Any:
        other = LocalAiBatchStore(tmp_path)
        original(other, sync_name, **kwargs)
        other.create_prepared(_record())
        return original(self, sync_name, **kwargs)

    monkeypatch.setattr(LocalAiBatchStore, "cleanup", race)
    result = runner.invoke(app, ["ai-batch", "discard", "enrich", "--yes", "--output", "json"])
    assert result.exit_code == 1 and "stale" in result.output
    assert "ROW-VALUE" not in result.output and "ROW-SECRET" not in result.output
    current = store.get("enrich")
    assert current is not None and current.state == "prepared"


def test_discard_refuses_prepared_state_without_confirmation_or_mutation(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_project(tmp_path)
    monkeypatch.chdir(tmp_path)
    store = LocalAiBatchStore(tmp_path, clock=lambda: _NOW)
    store.create_prepared(_record())
    before = store.get("enrich")
    result = runner.invoke(app, ["ai-batch", "discard", "enrich", "--yes"])
    assert result.exit_code == 1 and "Cannot discard" in result.output
    assert store.get("enrich") == before


def test_resolve_internal_live_lease_guard_is_fail_closed(tmp_path: Path) -> None:
    from drt.cli.commands.ai_batch import _resolve_record

    store = _seed_submitting(tmp_path)
    current = store.get("enrich")
    assert current is not None
    with pytest.raises(AiBatchLeaseError, match="live lease"):
        _resolve_record(
            store,
            "enrich",
            current,
            resolution="accepted",
            provider_batch_id="msgbatch_x",
            reason="verified",
        )
