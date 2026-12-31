"""Operator recovery commands for ``sync.ai.mode: batch``."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import typer

from drt.cli._app import app
from drt.cli._helpers import confirm_destructive
from drt.cli.output import console, print_error
from drt.config.base import ProjectConfig
from drt.config.parser import load_project, load_syncs
from drt.engine.ai_batch import batch_config_fingerprint, batch_delivery_scope
from drt.state.ai_batch import (
    AiBatchInvalidTransitionError,
    AiBatchLeaseError,
    AiBatchNotFoundError,
    AiBatchRecord,
    AiBatchSidecarError,
    AiBatchStore,
)
from drt.state.factory import build_state_bundle

ai_batch_app = typer.Typer(
    name="ai-batch",
    help="Inspect and recover Anthropic AI batch submissions.",
    no_args_is_help=True,
)
app.add_typer(ai_batch_app)

_ACTOR = "drt ai-batch resolve"


def _project_and_sync(sync_name: str | None) -> tuple[ProjectConfig, list[Any], Any | None]:
    project_dir = Path(".")
    project = (
        load_project(project_dir)
        if (project_dir / "drt_project.yml").exists()
        else ProjectConfig(name="drt")
    )
    syncs = load_syncs(project_dir)
    if sync_name is None:
        return project, syncs, None
    sync = next((candidate for candidate in syncs if candidate.name == sync_name), None)
    if sync is None:
        print_error(f"No sync named '{sync_name}' found.")
        raise typer.Exit(1)
    return project, syncs, sync


def _store(project: ProjectConfig, *, project_dir: Path = Path(".")) -> AiBatchStore:
    bundle = build_state_bundle(project, project_dir)
    if bundle.ai_batch is None:
        print_error(
            "The configured state backend does not support AI batch recovery; "
            "use local, gcs, or s3 state."
        )
        raise typer.Exit(1)
    return bundle.ai_batch


def _current_fingerprint(sync: Any) -> str | None:
    ai_config = sync.sync.ai
    if ai_config is None or ai_config.mode != "batch":
        return None
    prompt_source = None
    prompt_info = getattr(ai_config, "_prompt_file_info", None)
    if prompt_info is not None:
        prompt_source = prompt_info.descriptor
    return batch_config_fingerprint(ai_config, prompt_source, batch_delivery_scope(sync))


def _config_note(record: AiBatchRecord, sync: Any) -> str | None:
    try:
        current = _current_fingerprint(sync)
    except Exception:  # noqa: BLE001 - do not expose config contents at this boundary
        current = None
    if current != record.config_fingerprint:
        return (
            "The current sync configuration differs from the configuration stored with "
            "this batch; restore it before running."
        )
    return None


def _lease_active(record: AiBatchRecord) -> bool:
    if record.lease is None:
        return False
    expires_at = datetime.fromisoformat(record.lease.expires_at)
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    return expires_at.astimezone(timezone.utc) > datetime.now(timezone.utc)


def _next_action(record: AiBatchRecord, sync_name: str) -> str:
    command = f"drt run --select {sync_name}"
    if record.state == "submission_unknown":
        return (
            f"Check the provider batch list, then use `drt ai-batch resolve {sync_name} "
            f"--accepted BATCH_ID --reason TEXT` or `drt ai-batch resolve {sync_name} "
            "--never-submitted --reason TEXT`."
        )
    if record.state == "expired" and not record.custom_id_manifest:
        return f"Nothing is left to recover; run `{command}` to start fresh."
    if record.state == "expired":
        return f"Confirm provider results are gone, then use `drt ai-batch discard {sync_name}`."
    if record.state == "applied":
        return "The batch was applied; no recovery action is needed."
    if record.state == "submitting" and _lease_active(record):
        return "Wait for the active run to finish; do not resolve or discard this record."
    if record.state == "submitting":
        return (
            "The run stopped while submitting. Check the provider batch list, then use "
            f"`drt ai-batch resolve {sync_name} --accepted BATCH_ID --reason TEXT` or "
            f"`drt ai-batch resolve {sync_name} --never-submitted --reason TEXT`. "
            "Running again cannot unblock it."
        )
    if record.state == "ended":
        return (
            f"Run `{command}` to retry delivery, or after confirming the provider batch is "
            f"terminal use `drt ai-batch discard {sync_name}` to abandon failed rows."
        )
    if record.state == "prepared":
        return f"Nothing was submitted; run `{command}` to start with fresh rows."
    return f"Run `{command}` to finish the saved batch."


def _status_payload(record: AiBatchRecord, sync_name: str, sync: Any | None) -> dict[str, Any]:
    bound = record.state in {"submission_unknown", "submitting", "accepted", "in_progress", "ended"}
    note = _config_note(record, sync) if sync is not None and bound else None
    next_action = (
        f"Restore the configuration this batch was submitted with, then run `drt run --select "
        f"{sync_name}`."
        if note is not None and record.state in {"accepted", "in_progress", "ended"}
        else _next_action(record, sync_name)
    )
    return {
        "sync": sync_name,
        "state": record.state,
        "provider_batch_id": record.batch_id,
        "created_at": record.created_at,
        "updated_at": record.updated_at,
        "expires_at": record.expires_at,
        "row_count": len(record.custom_id_manifest),
        "lease_active": _lease_active(record),
        "config_differs": note is not None,
        "note": note,
        "next_action": next_action,
    }


def _emit(payload: dict[str, Any], output: str) -> None:
    if output == "json":
        typer.echo(json.dumps(payload, sort_keys=True))
        return
    console.print(f"\n[bold]{payload['sync']}[/bold]")
    console.print(f"  state:              {payload['state']}")
    console.print(f"  provider batch ID:  {payload['provider_batch_id'] or '(none)'}")
    console.print(f"  created:            {payload['created_at']}")
    console.print(f"  updated:            {payload['updated_at'] or '(none)'}")
    console.print(f"  expires:            {payload['expires_at']}")
    console.print(f"  rows:               {payload['row_count']}")
    console.print(f"  lease active:       {'yes' if payload['lease_active'] else 'no'}")
    if payload["note"]:
        console.print(f"  [yellow]Note: {payload['note']}[/yellow]")
    console.print(f"  Next: {payload['next_action']}")


def _record_or_exit(store: AiBatchStore, sync_name: str) -> AiBatchRecord:
    try:
        record = store.get(sync_name)
    except AiBatchSidecarError as exc:
        print_error(str(exc))
        raise typer.Exit(1) from exc
    if record is None:
        print_error(f"No AI batch recovery record exists for '{sync_name}'.")
        raise typer.Exit(1)
    return record


def _check_output(output: str) -> None:
    if output not in {"text", "json"}:
        print_error("--output must be 'text' or 'json'.")
        raise typer.Exit(2)


@ai_batch_app.command("status")
def ai_batch_status(
    sync_name: str | None = typer.Argument(None, help="Sync to inspect. Omit for all syncs."),
    output: str = typer.Option("text", "--output", "-o", help="Output format: text or json."),
) -> None:
    """Show safe recovery metadata for one or all configured syncs."""
    _check_output(output)
    project, syncs, selected = _project_and_sync(sync_name)
    store = _store(project)
    candidates = [selected] if selected is not None else syncs
    payloads: list[dict[str, Any]] = []
    for sync in candidates:
        if sync is None:
            continue
        try:
            record = store.get(sync.name)
        except AiBatchSidecarError as exc:
            print_error(str(exc))
            raise typer.Exit(1) from exc
        if record is not None:
            payloads.append(_status_payload(record, sync.name, sync))
    if output == "json":
        value: Any = payloads if sync_name is None else (payloads[0] if payloads else None)
        typer.echo(json.dumps(value, sort_keys=True))
    elif payloads:
        for payload in payloads:
            _emit(payload, output)
    elif sync_name is not None:
        console.print(f"[dim]No AI batch recovery record exists for '{sync_name}'.[/dim]")
    else:
        console.print("[dim]No AI batch recovery records found.[/dim]")


def _make_submission_unknown(
    store: AiBatchStore, sync_name: str, record: AiBatchRecord
) -> AiBatchRecord:
    try:
        store.claim(
            sync_name,
            owner="drt-ai-batch-resolve",
            lease_seconds=300.0,
            config_fingerprint=record.config_fingerprint,
            fencing_token=record.fencing_token,
        )
    except AiBatchInvalidTransitionError:
        pass
    updated = _record_or_exit(store, sync_name)
    if updated.state != "submission_unknown":
        print_error(
            "The submitting record did not become submission_unknown; no resolution was made."
        )
        raise typer.Exit(1)
    return updated


def _resolve_record(
    store: AiBatchStore,
    sync_name: str,
    record: AiBatchRecord,
    *,
    resolution: Literal["accepted", "never_submitted"],
    provider_batch_id: str | None,
    reason: str,
) -> AiBatchRecord:
    if record.state == "submitting":
        if _lease_active(record):
            raise AiBatchLeaseError(
                "the submitting batch has a live lease; wait for `drt run` to finish"
            )
        record = _make_submission_unknown(store, sync_name, record)
    if record.state != "submission_unknown":
        command = (
            f"drt ai-batch discard {sync_name}"
            if record.state in {"expired", "ended"}
            else f"drt run --select {sync_name}"
        )
        raise AiBatchInvalidTransitionError(
            f"cannot resolve batch in state '{record.state}'; use `{command}` instead"
        )
    resolved = store.reconcile_submission_unknown(
        sync_name,
        resolution=resolution,
        actor=_ACTOR,
        reason=reason,
        config_fingerprint=record.config_fingerprint,
        fencing_token=record.fencing_token,
        provider_batch_id=provider_batch_id,
    )
    if resolution == "never_submitted":
        resolved = store.cleanup(
            sync_name,
            config_fingerprint=resolved.config_fingerprint,
            fencing_token=resolved.fencing_token,
            provider_batch_terminal=False,
        )
    return resolved


@ai_batch_app.command("resolve")
def ai_batch_resolve(
    sync_name: str = typer.Argument(..., help="Sync whose ambiguous submission to resolve."),
    accepted: str | None = typer.Option(None, "--accepted", help="Provider batch ID."),
    never_submitted: bool = typer.Option(
        False, "--never-submitted", help="Confirm that no provider batch was created."
    ),
    reason: str = typer.Option(..., "--reason", help="Bounded operator reason reference."),
    yes: bool = typer.Option(False, "--yes", help="Skip confirmation."),
    output: str = typer.Option("text", "--output", "-o", help="Output format: text or json."),
) -> None:
    """Resolve an ambiguous submission without making a provider call."""
    _check_output(output)
    if (accepted is None) == (not never_submitted):
        print_error("Choose exactly one of --accepted BATCH_ID or --never-submitted.")
        raise typer.Exit(2)
    project, _, sync = _project_and_sync(sync_name)
    assert sync is not None
    store = _store(project)
    record = _record_or_exit(store, sync_name)
    if record.state == "submitting" and _lease_active(record):
        print_error("the submitting batch has a live lease; wait for `drt run` to finish")
        raise typer.Exit(1)
    question = (
        "Confirm that no `drt run` for this sync is still running and that no provider batch "
        "was created. A wrong answer means paying twice; continue?"
        if accepted is None
        else f"Confirm that no `drt run` for this sync is still running, and record {accepted} "
        "as its batch. drt cannot check the ID here, and a wrong one cannot be corrected later; "
        "continue?"
    )
    if record.state in {"submitting", "submission_unknown"} and not confirm_destructive(
        question, yes
    ):
        raise typer.Exit(1)
    try:
        resolved = _resolve_record(
            store,
            sync_name,
            record,
            resolution="accepted" if accepted is not None else "never_submitted",
            provider_batch_id=accepted,
            reason=reason,
        )
    except (
        AiBatchLeaseError,
        AiBatchInvalidTransitionError,
        AiBatchNotFoundError,
        ValueError,
    ) as exc:
        print_error(str(exc))
        raise typer.Exit(1) from exc
    payload = _status_payload(resolved, sync_name, sync)
    payload["result"] = "resolved"
    _emit(payload, output)


@ai_batch_app.command("discard")
def ai_batch_discard(
    sync_name: str = typer.Argument(..., help="Sync whose terminal batch record to discard."),
    yes: bool = typer.Option(False, "--yes", help="Skip confirmation."),
    output: str = typer.Option("text", "--output", "-o", help="Output format: text or json."),
) -> None:
    """Scrub a terminal batch manifest after accepting that its rows are abandoned."""
    _check_output(output)
    project, _, sync = _project_and_sync(sync_name)
    assert sync is not None
    store = _store(project)
    record = _record_or_exit(store, sync_name)
    if record.state not in {"expired", "ended"}:
        command = (
            f"drt ai-batch resolve {sync_name} --accepted BATCH_ID --reason TEXT"
            if record.state == "submission_unknown"
            else f"drt run --select {sync_name}"
        )
        print_error(f"Cannot discard a batch in state '{record.state}'; use `{command}` instead.")
        raise typer.Exit(1)
    question = (
        "Confirm no `drt run` for this sync is still active, including one stalled in a "
        "state-store call; confirm the provider batch is terminal and that failed rows "
        "may be abandoned; discard the recovery record?"
        if record.state == "ended"
        else (
            "Confirm no `drt run` for this sync is still active, including one stalled in a "
            "state-store call, and that provider results for this expired batch are gone; "
            "discard the recovery record?"
        )
    )
    if not confirm_destructive(question, yes):
        raise typer.Exit(1)
    try:
        discarded = store.cleanup(
            sync_name,
            config_fingerprint=record.config_fingerprint,
            fencing_token=record.fencing_token,
            provider_batch_terminal=True,
        )
    except (
        AiBatchInvalidTransitionError,
        AiBatchLeaseError,
        AiBatchNotFoundError,
        ValueError,
    ) as exc:
        print_error(str(exc))
        raise typer.Exit(1) from exc
    payload = _status_payload(discarded, sync_name, sync)
    payload["result"] = "discarded"
    _emit(payload, output)
