"""Behavioral tests for the ``drt ai-compare`` command."""

from __future__ import annotations

import json
from importlib import import_module
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from rich.console import Console
from typer.testing import CliRunner

from drt.cli import output
from drt.cli.main import app
from drt.engine.ai_compare import AiCompareBucket, AiCompareResult, AiCompareVersionResult

command = import_module("drt.cli.commands.ai_compare")
runner = CliRunner()


def _wire_project(monkeypatch: pytest.MonkeyPatch) -> Mock:
    monkeypatch.setattr(
        command, "load_project", Mock(return_value=SimpleNamespace(profile="default", vars={}))
    )
    monkeypatch.setattr(command, "load_profile", Mock(return_value=object()))
    monkeypatch.setattr(
        command,
        "load_syncs",
        lambda *_args, **_kwargs: [
            SimpleNamespace(name="classify", sync=SimpleNamespace(ai=SimpleNamespace()))
        ],
    )
    model = Mock()
    monkeypatch.setattr(command, "compare_ai", model)
    return model


def test_ai_compare_does_not_construct_a_source(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object
) -> None:
    monkeypatch.chdir(tmp_path)
    model = _wire_project(monkeypatch)
    examples = tmp_path / "examples.yml"
    examples.write_text("version: 1\nexamples: []\n")
    result_value = AiCompareResult("classify", ())
    model.return_value = result_value

    result = runner.invoke(
        app,
        [
            "ai-compare",
            "classify",
            "--examples",
            str(examples),
            "--version",
            "v1=prompts/v1.j2",
            "--value-field",
            "label",
        ],
    )

    assert result.exit_code == 0
    model.assert_called_once()
    assert "get_source" not in result.output


def test_ai_compare_provider_errors_are_content_free(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object
) -> None:
    monkeypatch.chdir(tmp_path)
    model = _wire_project(monkeypatch)
    examples = tmp_path / "examples.yml"
    examples.write_text("version: 1\nexamples:\n  - input: {x: secret}\n    expected: yes\n")
    model.side_effect = ValueError("provider response contains private prediction")

    result = runner.invoke(
        app,
        [
            "ai-compare",
            "classify",
            "--examples",
            str(examples),
            "--version",
            "v1=prompts/v1.j2",
            "--value-field",
            "label",
            "--output",
            "json",
        ],
    )

    assert result.exit_code == 1
    assert json.loads(result.output) == {
        "error": "AI compare provider call failed.",
        "error_category": "provider",
    }
    assert "private prediction" not in result.output


def test_ai_compare_rejects_an_invalid_output_format_before_loading_project(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    load_project = Mock()
    monkeypatch.setattr(command, "load_project", load_project)

    result = runner.invoke(
        app,
        [
            "ai-compare",
            "classify",
            "--examples",
            "examples.yml",
            "--value-field",
            "label",
            "--output",
            "yaml",
        ],
    )

    assert result.exit_code == 2
    assert "--output must be 'text' or 'json'." in result.output
    load_project.assert_not_called()


def test_ai_compare_reports_missing_project_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        command, "load_project", Mock(side_effect=FileNotFoundError("missing project"))
    )

    result = runner.invoke(
        app, ["ai-compare", "classify", "--examples", "examples.yml", "--value-field", "label"]
    )

    assert result.exit_code == 1
    assert "missing project" in result.output


def test_ai_compare_redacts_configuration_exception(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object
) -> None:
    monkeypatch.chdir(tmp_path)
    dsn = "postgresql://compare_user:super-secret-password@db.internal:5432/app"
    monkeypatch.setattr(command, "load_project", Mock(side_effect=ValueError(f"bad vars: {dsn}")))

    result = runner.invoke(
        app,
        [
            "ai-compare",
            "classify",
            "--examples",
            "examples.yml",
            "--value-field",
            "label",
            "--output",
            "json",
        ],
    )

    assert result.exit_code == 1
    payload = json.loads(result.output)
    assert payload["error_category"] == "config"
    assert "super-secret-password" not in result.output
    assert dsn not in result.output


def test_ai_compare_reports_unexpected_configuration_exception(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(command, "load_project", Mock(side_effect=RuntimeError("config exploded")))

    result = runner.invoke(
        app, ["ai-compare", "classify", "--examples", "examples.yml", "--value-field", "label"]
    )

    assert result.exit_code == 1
    assert "config exploded" in result.output


def test_ai_compare_reports_missing_sync(monkeypatch: pytest.MonkeyPatch, tmp_path: object) -> None:
    monkeypatch.chdir(tmp_path)
    _wire_project(monkeypatch)
    monkeypatch.setattr(command, "load_syncs", lambda *_args, **_kwargs: [])

    result = runner.invoke(
        app, ["ai-compare", "missing", "--examples", "examples.yml", "--value-field", "label"]
    )

    assert result.exit_code == 1
    assert "No sync named 'missing' found." in result.output


def test_compare_error_payload_uses_default_stage_for_unknown_stage() -> None:
    class _UnknownStageError(Exception):
        stage = "source"

    assert command._compare_error_payload(_UnknownStageError("private"), "provider") == {
        "error_category": "provider",
        "error": "AI compare provider call failed.",
    }


def test_print_ai_compare_json_contains_only_aggregate_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    buffer = StringIO()
    monkeypatch.setattr(output, "console", Console(file=buffer, no_color=True))
    output.print_ai_compare(
        AiCompareResult(
            "classify",
            (
                AiCompareVersionResult(
                    "v1",
                    2,
                    1,
                    1,
                    (AiCompareBucket("yes", 1, 1, 0),),
                ),
            ),
        ),
        "json",
    )

    assert json.loads(buffer.getvalue()) == {
        "sync": "classify",
        "versions": [
            {
                "version": "v1",
                "total": 2,
                "correct": 1,
                "incorrect": 1,
                "by_expected": {"yes": {"total": 1, "correct": 1, "incorrect": 0}},
            }
        ],
    }
