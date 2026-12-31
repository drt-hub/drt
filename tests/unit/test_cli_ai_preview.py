"""Behavioral tests for the ``drt ai-preview`` command and its renderers."""

from __future__ import annotations

import json
from importlib import import_module
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import typer
from rich.console import Console
from typer.testing import CliRunner

from drt.cli import output
from drt.cli.main import app
from drt.engine.ai_preview import AiPreviewResult

command = import_module("drt.cli.commands.ai_preview")

runner = CliRunner()
_DEFAULT_AI = object()


def _project() -> SimpleNamespace:
    return SimpleNamespace(profile="default", vars={})


def _sync(*, ai: object | None = _DEFAULT_AI) -> SimpleNamespace:
    if ai is _DEFAULT_AI:
        ai = SimpleNamespace(mode="realtime", narrative=None)
    return SimpleNamespace(name="preview", sync=SimpleNamespace(ai=ai))


def _wire_project(
    monkeypatch: pytest.MonkeyPatch,
    syncs: list[SimpleNamespace],
) -> tuple[Mock, Mock, Mock]:
    load_project = Mock(return_value=_project())
    load_profile = Mock(return_value=object())
    get_source = Mock(return_value=object())
    monkeypatch.setattr(command, "load_project", load_project)
    monkeypatch.setattr(command, "load_profile", load_profile)
    monkeypatch.setattr(command, "load_syncs", lambda *_args, **_kwargs: syncs)
    monkeypatch.setattr(command, "get_source", get_source)
    return load_project, load_profile, get_source


@pytest.mark.parametrize(
    "args",
    [
        ["preview", "--output", "yaml"],
        ["preview", "--rows", "0"],
        ["preview", "--rows", "21"],
    ],
)
def test_ai_preview_option_validation_happens_before_loading(
    tmp_path: object, monkeypatch: pytest.MonkeyPatch, args: list[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    load_project = Mock()
    monkeypatch.setattr(command, "load_project", load_project)

    result = runner.invoke(app, ["ai-preview", *args])

    assert result.exit_code == 2
    assert load_project.call_count == 0


def test_ai_preview_direct_hard_limit_guard_has_a_safe_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    printer = Mock()
    monkeypatch.setattr(command, "print_error", printer)

    with pytest.raises(typer.Exit) as exc_info:
        command.ai_preview("preview", rows=command.MAX_ROWS + 1, output="text")

    assert getattr(exc_info.value, "exit_code", None) == 2
    printer.assert_called_once_with(f"--rows cannot exceed the hard maximum of {command.MAX_ROWS}.")


def test_ai_preview_help_explains_source_query_cost_scope() -> None:
    result = runner.invoke(app, ["ai-preview", "--help"])

    assert result.exit_code == 0
    assert "warehouse scan/billing is not capped" in result.output
    assert "source query still runs as in `drt run`" in result.output


def test_ai_preview_reports_project_file_errors(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(command, "load_project", Mock(side_effect=FileNotFoundError("missing")))

    result = runner.invoke(app, ["ai-preview", "preview"])

    assert result.exit_code == 1
    assert "missing" in result.output


def test_ai_preview_reports_configuration_value_errors(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(command, "load_project", Mock(side_effect=ValueError("bad vars")))

    result = runner.invoke(app, ["ai-preview", "preview"])

    assert result.exit_code == 1
    assert "bad vars" in result.output


@pytest.mark.parametrize(
    ("ai", "message"),
    [
        (None, "has no sync.ai configuration"),
        (SimpleNamespace(mode="batch", narrative=None), "only sync.ai.mode: realtime"),
        (
            SimpleNamespace(mode="realtime", narrative=object()),
            "does not support sync.ai.narrative",
        ),
    ],
)
def test_ai_preview_refusals_happen_before_source_or_model(
    tmp_path: object,
    monkeypatch: pytest.MonkeyPatch,
    ai: object | None,
    message: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    _load_project, _load_profile, get_source = _wire_project(monkeypatch, [_sync(ai=ai)])
    model = Mock()
    monkeypatch.setattr(command, "preview_ai", model)

    result = runner.invoke(app, ["ai-preview", "preview"])

    assert result.exit_code == 1
    assert message in result.output
    assert get_source.call_count == 0
    assert model.call_count == 0


def test_ai_preview_reports_missing_sync(monkeypatch: pytest.MonkeyPatch, tmp_path: object) -> None:
    monkeypatch.chdir(tmp_path)
    _wire_project(monkeypatch, [])

    result = runner.invoke(app, ["ai-preview", "missing"])

    assert result.exit_code == 1
    assert "No sync named 'missing' found." in result.output


@pytest.mark.parametrize("output_format", ["text", "json"])
def test_ai_preview_passes_profile_vars_and_renders_result(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object, output_format: str
) -> None:
    monkeypatch.chdir(tmp_path)
    _load_project, load_profile, get_source = _wire_project(monkeypatch, [_sync()])
    result_value = AiPreviewResult("preview", ({"label": "ok"},), 7, 12)
    model = Mock(return_value=result_value)
    renderer = Mock()
    monkeypatch.setattr(command, "preview_ai", model)
    monkeypatch.setattr(command, "print_ai_preview", renderer)

    result = runner.invoke(
        app,
        [
            "ai-preview",
            "preview",
            "--profile",
            "staging",
            "--vars",
            "lookback_days: 1",
            "--output",
            output_format,
        ],
    )

    assert result.exit_code == 0
    load_profile.assert_called_once_with("staging")
    get_source.assert_called_once()
    model.assert_called_once()
    assert model.call_args.kwargs["vars"] == {"lookback_days": 1}
    renderer.assert_called_once_with(result_value, output_format)


@pytest.mark.parametrize("output_format", ["text", "json"])
def test_ai_preview_provider_failure_uses_safe_error_surface(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object, output_format: str
) -> None:
    monkeypatch.chdir(tmp_path)
    _wire_project(monkeypatch, [_sync()])
    monkeypatch.setattr(command, "preview_ai", Mock(side_effect=ValueError("provider_error")))

    result = runner.invoke(app, ["ai-preview", "preview", "--output", output_format])

    assert result.exit_code == 1
    assert "provider_error" in result.output
    assert "private prompt" not in result.output
    assert "private model output" not in result.output
    if output_format == "json":
        assert json.loads(result.output) == {
            "error": "provider_error",
            "error_category": "provider",
        }


@pytest.mark.parametrize("output_format", ["text", "json"])
def test_ai_preview_redacts_dsn_exception_text(
    monkeypatch: pytest.MonkeyPatch, tmp_path: object, output_format: str
) -> None:
    monkeypatch.chdir(tmp_path)
    _wire_project(monkeypatch, [_sync()])
    dsn = "postgresql://preview_user:super-secret-password@db.internal:5432/app"
    monkeypatch.setattr(
        command, "preview_ai", Mock(side_effect=RuntimeError(f"provider failed: {dsn}"))
    )

    result = runner.invoke(app, ["ai-preview", "preview", "--output", output_format])

    assert result.exit_code == 1
    assert "super-secret-password" not in result.output
    assert dsn not in result.output
    if output_format == "json":
        payload = json.loads(result.output)
        assert payload["error_category"] == "provider"
        assert "redacted" in payload["error"]


def test_print_ai_preview_json_is_machine_readable(monkeypatch: pytest.MonkeyPatch) -> None:
    buffer = StringIO()
    monkeypatch.setattr(output, "console", Console(file=buffer, no_color=True))

    output.print_ai_preview(
        AiPreviewResult("preview", ({"label": "こんにちは"}, {"label": "ok"}), 14, 32),
        "json",
    )

    assert json.loads(buffer.getvalue()) == {
        "sync": "preview",
        "rows": [
            {"row": 1, "ai": {"label": "こんにちは"}},
            {"row": 2, "ai": {"label": "ok"}},
        ],
        "input_tokens_estimate": 14,
        "max_output_tokens": 32,
        "note": (
            "--rows caps model calls and rows read from the returned result. The source query "
            "still runs as in drt run (a warehouse may scan and bill the full query), and "
            "destination lookups are read as in drt run."
        ),
    }


def test_print_ai_preview_text_renders_rows_as_a_table(monkeypatch: pytest.MonkeyPatch) -> None:
    buffer = StringIO()
    monkeypatch.setattr(output, "console", Console(file=buffer, no_color=True, width=100))

    output.print_ai_preview(
        AiPreviewResult("preview", ({"label": "ok"},), 7, 12),
        "text",
    )

    rendered = buffer.getvalue()
    assert "AI preview for preview" in rendered
    assert "Rows: 1" in rendered
    assert "source query still runs" in rendered
    assert "row.ai" in rendered
    assert '{"label": "ok"}' in rendered


def test_print_ai_preview_rejects_an_untyped_result() -> None:
    with pytest.raises(TypeError, match="invalid AI preview result"):
        output.print_ai_preview(object(), "text")
