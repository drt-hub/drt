"""CLI-only labelled comparison for realtime AI prompt versions (#1573)."""

from __future__ import annotations

import json
from pathlib import Path

import typer
from pydantic import ValidationError

from drt._redaction import redact_error_text
from drt.cli._app import app
from drt.cli._helpers import resolve_profile_name
from drt.cli.output import console, print_ai_compare, print_error
from drt.config.credentials import load_profile
from drt.config.parser import format_validation_error, load_project, load_syncs
from drt.config.vars import VarError, parse_cli_vars, resolve_vars
from drt.engine.ai_compare import compare_ai

_COMPARE_ERROR_STAGES = {"config", "provider"}


def _compare_error_payload(exc: BaseException, default_stage: str) -> dict[str, str]:
    stage = getattr(exc, "stage", default_stage)
    if stage not in _COMPARE_ERROR_STAGES:
        stage = default_stage
    if stage == "provider":
        # Provider exceptions can contain response bodies, prompts, or model
        # output. The compare command exposes only a fixed safe category.
        message = "AI compare provider call failed."
    else:
        message = redact_error_text(str(exc))
    return {"error_category": stage, "error": message}


def _print_compare_error(exc: BaseException, *, stage: str, output: str) -> None:
    payload = _compare_error_payload(exc, stage)
    if output == "json":
        console.print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
    else:
        print_error(f"{payload['error_category']}: {payload['error']}")


@app.command("ai-compare")
def ai_compare(
    sync_name: str = typer.Argument(..., help="Name of the sync containing sync.ai."),
    examples: Path = typer.Option(
        ..., "--examples", help="YAML file containing strict labelled examples."
    ),
    version: list[str] = typer.Option(
        [],
        "--version",
        help="Prompt version as name=prompt_file; repeat for each version.",
    ),
    value_field: str = typer.Option(
        ..., "--value-field", help="Top-level sync.ai.output_schema property to compare."
    ),
    output: str = typer.Option("text", "--output", "-o", help="Output format: text or json."),
    profile_name: str | None = typer.Option(
        None, "--profile", "-p", help="Override profile (default: drt_project.yml or DRT_PROFILE)."
    ),
    vars_raw: str | None = typer.Option(
        None,
        "--vars",
        help="Override project vars, e.g. --vars 'lookback_days: 1'.",
    ),
) -> None:
    """Compare realtime prompt versions against labelled examples.

    All examples are rendered and token-preflighted for every version before
    the first model call. The command never reads the sync source and never
    writes destinations, state, caches, history, DLQ, or run results.
    """
    if output not in {"text", "json"}:
        _print_compare_error(
            ValueError("--output must be 'text' or 'json'."), stage="config", output="text"
        )
        raise typer.Exit(2)

    project_dir = Path(".")
    try:
        project = load_project(project_dir)
        resolved_profile = resolve_profile_name(profile_name, project.profile)
        # Keep the same profile flag and validation boundary as ai-preview;
        # compare deliberately does not construct or read a source.
        load_profile(resolved_profile)
        cli_vars = parse_cli_vars(vars_raw) if vars_raw else None
        project_vars = resolve_vars(project.vars, cli_vars)
        syncs = load_syncs(project_dir, vars=project_vars)
    except FileNotFoundError as exc:
        _print_compare_error(exc, stage="config", output=output)
        raise typer.Exit(1) from exc
    except (ValidationError, VarError, ValueError) as exc:
        message = format_validation_error(exc) if isinstance(exc, ValidationError) else str(exc)
        _print_compare_error(ValueError(message), stage="config", output=output)
        raise typer.Exit(1) from exc
    except Exception as exc:  # noqa: BLE001 - config boundary renders a safe failure
        _print_compare_error(exc, stage="config", output=output)
        raise typer.Exit(1) from exc

    sync = next((candidate for candidate in syncs if candidate.name == sync_name), None)
    if sync is None:
        _print_compare_error(
            ValueError(f"No sync named '{sync_name}' found."), stage="config", output=output
        )
        raise typer.Exit(1)

    try:
        result = compare_ai(
            sync,
            project_dir,
            examples_path=examples,
            version_specs=version,
            value_field=value_field,
        )
    except Exception as exc:  # noqa: BLE001 - compare boundary hides provider details
        _print_compare_error(exc, stage="provider", output=output)
        raise typer.Exit(1) from exc
    print_ai_compare(result, output)
