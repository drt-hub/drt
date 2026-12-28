"""`drt run` hook validation boundaries (ADR 0022 PR 1): selection and diagnostics."""

from __future__ import annotations

import signal
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml
from typer.testing import CliRunner

from drt.cli.main import app
from drt.config.models import ProjectConfig, SyncConfig
from drt.engine.sync import ensure_sync_hooks_allowed

runner = CliRunner()


def _sync(name: str, **extra: object) -> str:
    return yaml.dump(
        {
            "name": name,
            "model": "SELECT 1 AS id",
            "destination": {"type": "rest_api", "url": "https://example.test"},
            **extra,
        }
    )


def _project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, project_extra: dict, syncs: dict[str, str]
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "drt_project.yml").write_text(
        yaml.dump({"name": "t", "version": "0.1", "profile": "default", **project_extra})
    )
    (tmp_path / "syncs").mkdir()
    for filename, text in syncs.items():
        (tmp_path / "syncs" / filename).write_text(text)


def _invoke(*args: str):  # type: ignore[no-untyped-def]
    profile = MagicMock(type="duckdb")
    with patch("drt.config.credentials.load_profile", return_value=profile):
        return runner.invoke(app, ["run", *args])


def test_unselected_backfill_sync_does_not_block_project_hooks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    backfill = _sync(
        "wide",
        sync={
            "mode": "incremental",
            "cursor_field": "id",
            "backfill": {"window": 10, "start": 0, "end": 100},
        },
    )
    _project(
        tmp_path,
        monkeypatch,
        {"on_run_start": [{"sql": "CALL begin('{{ run_id }}')"}]},
        {"plain.yml": _sync("plain"), "wide.yml": backfill},
    )

    selected = " ".join(_invoke("--select", "plain", "--dry-run").output.split()).lower()
    assert not ("hook" in selected and "backfill" in selected)

    everything = _invoke("--dry-run")
    flat = " ".join(everything.output.split()).lower()
    # Project-level phases are not executed yet, so both invocations are
    # rejected for that reason (fail closed) before the backfill conflict is
    # even reached; an unselected backfill sync must never be what blocks.
    assert everything.exit_code == 1
    assert "hook" in flat


def test_invalid_hook_template_never_prints_expanded_sql_or_secret(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOOK_LEAK_SECRET", "s3cr3t-value")
    broken = _sync(
        "plain",
        sync={"hooks": {"pre_extract": [{"sql": "CALL use('${HOOK_LEAK_SECRET}') {{"}]}},
    )
    _project(tmp_path, monkeypatch, {}, {"plain.yml": broken})

    result = _invoke("--dry-run")

    assert result.exit_code == 1
    assert "s3cr3t-value" not in result.output
    assert "CALL use" not in result.output


def test_invalid_project_hook_template_never_prints_expanded_sql_or_secret(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOOK_LEAK_SECRET", "s3cr3t-value")
    _project(
        tmp_path,
        monkeypatch,
        {"on_run_end": [{"sql": "CALL end('${HOOK_LEAK_SECRET}') {{"}]},
        {"plain.yml": _sync("plain")},
    )

    result = _invoke("--dry-run")

    assert result.exit_code != 0
    assert "s3cr3t-value" not in result.output
    assert "CALL end" not in result.output


def test_enabled_project_hooks_reject_unsupported_source_at_runtime() -> None:
    project = ProjectConfig.model_validate({"name": "t", "on_run_start": [{"sql": "SELECT 1"}]})
    sync = SyncConfig.model_validate(
        {
            "name": "plain",
            "model": "SELECT 1 AS id",
            "destination": {"type": "rest_api", "url": "https://example.test"},
        }
    )

    with pytest.raises(ValueError, match="source connector 'iceberg'"):
        ensure_sync_hooks_allowed(
            sync,
            allow_hooks=True,
            entry_point="drt run",
            project=project,
            source_type="iceberg",
            allow_project_run_hooks=True,
        )


@pytest.mark.parametrize("raising", ["_RunContext", "_run_one"])
def test_on_run_end_reports_failed_when_the_run_raises_after_on_run_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raising: str
) -> None:
    _project(
        tmp_path,
        monkeypatch,
        {
            "on_run_start": [{"sql": "CALL begin()"}],
            "on_run_end": [{"sql": "CALL finish()"}],
        },
        {"plain.yml": _sync("plain")},
    )
    phases: list[tuple[str, str]] = []

    def record(*_args: object, **kwargs: object) -> list[object]:
        phases.append((str(kwargs["phase"]), str(kwargs["status"])))
        return []

    with (
        patch("drt.cli.commands.run.run_project_hook", side_effect=record),
        patch(f"drt.cli.commands.run.{raising}", side_effect=RuntimeError("broke")),
    ):
        result = _invoke()

    assert result.exit_code != 0
    assert phases == [("on_run_start", "running"), ("on_run_end", "failed")]


def test_sigterm_during_on_run_start_unwinds_the_hook(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _project(
        tmp_path,
        monkeypatch,
        {"on_run_start": [{"sql": "CALL begin()"}]},
        {"plain.yml": _sync("plain")},
    )
    unwound: list[str] = []
    before = signal.getsignal(signal.SIGTERM)

    def terminate(*_args: object, **_kwargs: object) -> list[object]:
        try:
            signal.raise_signal(signal.SIGTERM)
        except KeyboardInterrupt:
            # A second SIGTERM must not cut the cancellation short.
            signal.raise_signal(signal.SIGTERM)
            unwound.append("cancelled")
            raise
        return []

    with patch("drt.cli.commands.run.run_project_hook", side_effect=terminate):
        result = _invoke()

    assert unwound == ["cancelled"]
    assert result.exit_code == 128 + signal.SIGTERM
    assert signal.getsignal(signal.SIGTERM) == before
