"""``drt apply`` -- execute a saved plan only if the world still matches (#1217).

A thin wrapper: the verification, the single-use claim and the write live in
``drt/cli/_apply_flow.py`` so the MCP ``drt_apply`` tool runs the same code.
"""

from __future__ import annotations

import json
from pathlib import Path

import typer

from drt.cli._app import app
from drt.cli.output import console, print_error


@app.command()
def apply(
    plan_file: Path = typer.Argument(
        ...,
        help=(
            "plan.json written by `drt plan --out`, or a directory of them "
            "(`drt plan --all`), applied in file-name order."
        ),
    ),
    auto_approve: bool = typer.Option(
        False, "--auto-approve", help="Do not prompt (required without a terminal, e.g. CI)."
    ),
    approved_by: str = typer.Option(
        None,
        "--approved-by",
        help="Who approved this apply; recorded in the run results and the plan's claim.",
    ),
    max_age: str = typer.Option(
        "24h", "--max-age", help="Refuse a plan older than this (30m, 24h, 7d)."
    ),
    allow_drift_pct: float = typer.Option(
        0.0,
        "--allow-drift-pct",
        help="Proceed if at most this percent of the planned keys drifted (logged). Default 0.",
    ),
    force_guards: bool = typer.Option(
        False,
        "--force-guards",
        help="Apply even though a sync.guards limit trips (recorded in the run results).",
    ),
    allow_hooks: bool = typer.Option(
        False,
        "--allow-hooks",
        help="Operator opt-in: execute configured SQL hooks during this apply.",
    ),
    exact: bool = typer.Option(
        False,
        "--exact",
        help="Replay the plan's encrypted .payload rows instead of extracting the source.",
    ),
    accept_partial_review: bool = typer.Option(
        False,
        "--accept-partial-review",
        help=(
            "Allow --exact to apply generated AI output when the review hid rows "
            "or shortened values; the refusal reports both counts."
        ),
    ),
    keep_payload: bool = typer.Option(
        False,
        "--keep-payload",
        help="Retain the encrypted sidecar after a successful --exact apply.",
    ),
    cursor_value: str = typer.Option(
        None,
        "--cursor-value",
        help="The cursor override the plan was made with (`drt plan --cursor-value`).",
    ),
    output: str = typer.Option("text", "--output", "-o", help="Output format: text or json."),
    vars_raw: str = typer.Option(None, "--vars", help="Override project vars, as for `drt run`."),
    profile_name: str = typer.Option(None, "--profile", "-p", help="Override profile."),
    manifest_path: Path | None = typer.Option(
        None,
        "--manifest-path",
        help="dbt manifest for contract.source: dbt (default: target/manifest.json).",
    ),
) -> None:
    """Apply a plan only if recomputing it gives the same change set.

    Nothing is written when the plan is stale, edited, from another drt major
    version, already applied, or when the world drifted since it was made.
    The write itself is the normal `drt run` path (rate limiting, DLQ,
    history, watermarks, alerts).

    A directory applies each plan in file-name order and stops at the first one
    that is refused or fails; the plans before it stay applied.

    Examples:
      drt plan orders_to_pg --out plan.json
      drt apply plan.json
      drt apply plan.json --auto-approve --max-age 2h   # in CI
      drt apply plans/ --auto-approve                    # every plan from `drt plan --all`
    """
    from drt.cli._apply_flow import (
        ApplyAborted,
        ApplyRefused,
        apply_plan,
        load_exact_payload,
        load_plan_directory,
        parse_duration,
    )
    from drt.cli._plan_payload import payload_path_for
    from drt.cli._plan_runner import PlanCliError, parse_vars_option

    if output not in ("text", "json"):
        print_error("--output must be 'text' or 'json'.")
        raise typer.Exit(1)
    if keep_payload and not exact:
        print_error("--keep-payload is only valid with --exact.")
        raise typer.Exit(1)
    if accept_partial_review and not exact:
        print_error("--accept-partial-review is only valid with --exact.")
        raise typer.Exit(1)
    try:
        max_age_delta = parse_duration(max_age)
    except ValueError as e:
        print_error(f"--max-age: {e}")
        raise typer.Exit(1)
    try:
        if plan_file.is_dir():
            plan_texts = [
                (plan_file / name, text)
                for name, text in load_plan_directory(plan_file, max_age=max_age_delta)
            ]
            if not plan_texts:
                console.print(
                    "Every sync in the manifest is unplannable or has no plan; nothing to apply.",
                    markup=False,
                )
                raise typer.Exit(0)
        else:
            plan_texts = [(plan_file, plan_file.read_text(encoding="utf-8"))]
        cli_vars = parse_vars_option(vars_raw)
    except ApplyRefused as e:
        print_error(str(e))
        raise typer.Exit(1)
    except OSError as e:
        print_error(f"Cannot apply {plan_file}: {e}")
        raise typer.Exit(1)
    except PlanCliError as e:
        print_error(str(e))
        raise typer.Exit(1)

    def confirm(question: str) -> bool:
        if not typer.get_text_stream("stdin").isatty():
            raise ApplyRefused("--auto-approve is required without a terminal.")
        console.print(question, markup=False)
        return typer.confirm("Apply?")

    documents: list[dict[str, object]] = []
    failed = False
    for source_file, plan_text in plan_texts:
        try:
            # Directory applies deliberately decrypt one sidecar at a time;
            # aggregate payload bytes are never retained in memory.
            loaded_payload = (
                load_exact_payload(
                    plan_text,
                    payload_path_for(source_file),
                    max_age=max_age_delta,
                    accept_partial_review=accept_partial_review,
                )
                if exact
                else None
            )
            outcome = apply_plan(
                plan_text,
                approved=auto_approve,
                approved_by=approved_by,
                confirm=confirm,
                max_age=max_age_delta,
                allow_drift_pct=allow_drift_pct,
                force_guards=force_guards,
                cursor_value=cursor_value,
                cli_vars=cli_vars,
                profile_name=profile_name,
                manifest_path=manifest_path,
                json_output=output == "json",
                # stderr, so `--output json` stays one parseable document on stdout.
                notify=lambda message: typer.echo(message, err=True),
                allow_hooks=allow_hooks,
                exact_records=loaded_payload.records if loaded_payload is not None else None,
                accept_partial_review=accept_partial_review,
            )
        except ApplyRefused as e:
            if isinstance(e, ApplyAborted):  # the person declined: not an error
                console.print(str(e), markup=False)
            else:
                label = f"{source_file.name}: " if len(plan_texts) > 1 else ""
                print_error(f"{label}{e}")
            raise typer.Exit(1)

        if exact and outcome.applied and not outcome.had_error and not keep_payload:
            sidecar = payload_path_for(source_file)
            try:
                current = sidecar.stat(follow_symlinks=False)
                assert loaded_payload is not None
                if (current.st_dev, current.st_ino) != loaded_payload.identity:
                    typer.echo(
                        f"Warning: applied successfully but payload {sidecar} was replaced "
                        "after it was read; the replacement was not deleted.",
                        err=True,
                    )
                else:
                    sidecar.unlink()
            except OSError as e:
                typer.echo(
                    f"Warning: applied successfully but could not delete payload {sidecar}: {e}",
                    err=True,
                )
        if not outcome.applied:
            console.print(outcome.message, markup=False)
            continue
        documents.append(
            {
                "plan_id": outcome.plan_id,
                "run_id": outcome.run_id,
                "sync": outcome.sync,
                "result": outcome.entry,
            }
        )
        if outcome.had_error:
            failed = True
            break  # later plans may depend on this one having landed

    if output == "json" and documents:
        print(
            json.dumps(
                documents[0] if len(plan_texts) == 1 else {"applies": documents}, default=str
            )
        )
    if failed:
        raise typer.Exit(1)
