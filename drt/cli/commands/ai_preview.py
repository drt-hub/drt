"""CLI-only bounded AI generation preview (#1551)."""

from __future__ import annotations

import json
from pathlib import Path

import typer
from pydantic import ValidationError

from drt._redaction import redact_error_text
from drt.cli._app import app
from drt.cli._helpers import get_source, resolve_profile_name
from drt.cli.output import console, print_ai_preview, print_error
from drt.config.credentials import load_profile
from drt.config.parser import format_validation_error, load_project, load_syncs
from drt.config.vars import VarError, parse_cli_vars, resolve_vars
from drt.engine.ai_preview import (
    AI_PREVIEW_DEFAULT_ROWS,
    AI_PREVIEW_HARD_MAX_ROWS,
    preview_ai,
)

DEFAULT_ROWS = AI_PREVIEW_DEFAULT_ROWS
MAX_ROWS = AI_PREVIEW_HARD_MAX_ROWS
_PREVIEW_ERROR_STAGES = {"config", "source", "lookup", "provider"}


def _preview_error_payload(exc: BaseException, default_stage: str) -> dict[str, str]:
    stage = getattr(exc, "stage", default_stage)
    if stage not in _PREVIEW_ERROR_STAGES:
        stage = default_stage
    return {"error_category": stage, "error": redact_error_text(str(exc))}


def _print_preview_error(exc: BaseException, *, stage: str, output: str) -> None:
    payload = _preview_error_payload(exc, stage)
    if output == "json":
        console.print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
    else:
        print_error(f"{payload['error_category']}: {payload['error']}")


@app.command("ai-preview")
def ai_preview(
    sync_name: str = typer.Argument(..., help="Name of the sync containing sync.ai."),
    rows: int = typer.Option(
        DEFAULT_ROWS,
        "--rows",
        min=1,
        max=MAX_ROWS,
        help=(
            f"Rows to generate and read from the result (default {DEFAULT_ROWS}; "
            f"hard maximum {MAX_ROWS}). The source query still runs as in `drt run` "
            "and destination lookups are read as in `drt run`; warehouse scan/billing "
            "is not capped. Each row gets one provider attempt; preview never retries."
        ),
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
    """Generate a small realtime AI sample locally without delivering it anywhere.

    This command is deliberately CLI-only. It reads the source and destination
    lookup tables, then runs the normal post-lookup/computed/mapping/mask/prompt
    order. It never runs hooks, writes a destination, or persists state.
    ``--rows`` caps model calls and rows consumed from the returned result. Each
    row gets one provider attempt; preview never retries. It does not add a SQL
    limit: the source query still runs as in ``drt run`` and a warehouse may
    scan and bill the full query. Destination lookups are read as in ``drt run``.
    """
    if output not in {"text", "json"}:
        _print_preview_error(
            ValueError("--output must be 'text' or 'json'."), stage="config", output="text"
        )
        raise typer.Exit(2)
    if rows > MAX_ROWS:
        # Typer normally catches this through the option range, but keeping the
        # guard in the command protects direct calls and alternate Click paths.
        print_error(f"--rows cannot exceed the hard maximum of {MAX_ROWS}.")
        raise typer.Exit(2)

    project_dir = Path(".")
    try:
        project = load_project(project_dir)
        resolved_profile = resolve_profile_name(profile_name, project.profile)
        profile = load_profile(resolved_profile)
        cli_vars = parse_cli_vars(vars_raw) if vars_raw else None
        project_vars = resolve_vars(project.vars, cli_vars)
        syncs = load_syncs(project_dir, vars=project_vars)
    except FileNotFoundError as exc:
        _print_preview_error(exc, stage="config", output=output)
        raise typer.Exit(1) from exc
    except (ValidationError, VarError, ValueError) as exc:
        message = format_validation_error(exc) if isinstance(exc, ValidationError) else str(exc)
        _print_preview_error(ValueError(message), stage="config", output=output)
        raise typer.Exit(1) from exc
    except Exception as exc:  # noqa: BLE001 - config boundary renders a safe failure
        _print_preview_error(exc, stage="config", output=output)
        raise typer.Exit(1) from exc

    sync = next((candidate for candidate in syncs if candidate.name == sync_name), None)
    if sync is None:
        _print_preview_error(
            ValueError(f"No sync named '{sync_name}' found."), stage="config", output=output
        )
        raise typer.Exit(1)
    if sync.sync.ai is None:
        _print_preview_error(
            ValueError(f"Sync '{sync_name}' has no sync.ai configuration."),
            stage="config",
            output=output,
        )
        raise typer.Exit(1)
    if sync.sync.ai.mode == "batch":
        _print_preview_error(
            ValueError(
                "AI preview supports only sync.ai.mode: realtime; batch mode is never submitted "
                "by `drt ai-preview`."
            ),
            stage="config",
            output=output,
        )
        raise typer.Exit(1)
    if sync.sync.ai.narrative is not None:
        _print_preview_error(
            ValueError(
                "AI preview does not support sync.ai.narrative; use a per-row sync.ai "
                "configuration."
            ),
            stage="config",
            output=output,
        )
        raise typer.Exit(1)
    if getattr(sync.sync.ai, "group_by", None) is not None:
        _print_preview_error(
            ValueError(
                "AI preview does not support sync.ai.group_by; group summaries are supported "
                "only by realtime drt run and dry-run in this slice."
            ),
            stage="config",
            output=output,
        )
        raise typer.Exit(1)

    try:
        state_manager = None
        if getattr(sync.sync, "mode", "full") == "incremental":
            from drt.state.factory import build_state_bundle

            # The preview needs the same state read that drt run uses as the
            # fallback watermark, but never receives a write-capable path.
            state_manager = build_state_bundle(project, project_dir).state
        source = get_source(profile)
    except Exception as exc:  # noqa: BLE001 - source boundary renders a safe failure
        _print_preview_error(exc, stage="source", output=output)
        raise typer.Exit(1) from exc

    try:
        result = preview_ai(
            sync,
            source,
            profile,
            project_dir,
            rows=rows,
            vars=project_vars,
            state_manager=state_manager,
        )
    except Exception as exc:  # noqa: BLE001 - CLI boundary renders a safe failure
        _print_preview_error(exc, stage="provider", output=output)
        raise typer.Exit(1) from exc
    print_ai_preview(result, output)
