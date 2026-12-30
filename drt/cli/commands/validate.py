"""``drt validate`` — sync schema validation + secret scan + optional connection probe.

Extracted from ``drt/cli/main.py`` in Phase 2b PR (b) of the #546 split
(tracked under #573). The two private helpers (``_group_secret_findings``,
``_run_connection_test``) move along with the command since they are not
used anywhere else.

Back-compat: ``drt.cli.main`` re-exports the underscore-prefixed helpers
so existing ``from drt.cli.main import _run_connection_test`` (used by
tests and library callers) keeps working.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import typer
from rich.markup import escape

if TYPE_CHECKING:
    from drt.config.models import SyncConfig
    from drt.config.secrets import SecretFinding


from drt.cli._app import app
from drt.cli._selection import (
    SelectionError,
    complete_selector,
    is_state_only_select,
    select_syncs,
)
from drt.cli.output import (
    console,
    print_error,
    print_validation_error,
    print_validation_ok,
)


@dataclass(frozen=True)
class _NativeIdempotencyFinding:
    """A sync whose destination.native_idempotency_key is set on a
    destination type with no wiring for it yet (#897) -- accepted by the
    config schema (so it's never silently dropped) but currently a no-op."""

    sync_name: str
    destination_type: str

    @property
    def message(self) -> str:
        return (
            f"destination.native_idempotency_key is set on a '{self.destination_type}' "
            "destination, which has no wiring for it yet — this currently has no effect"
        )

    def to_dict(self) -> dict[str, str]:
        return {
            "sync": self.sync_name,
            "destination_type": self.destination_type,
            "message": self.message,
        }


def _find_ineffective_native_idempotency_keys(
    syncs: list[SyncConfig],
) -> list[_NativeIdempotencyFinding]:
    """Warn on syncs where ``destination.native_idempotency_key`` is set but
    the destination instance doesn't actually consume it (#897).

    Support is checked via ``NativeIdempotencyCapable`` rather than a
    hardcoded core-only type set, so a correctly-wired plugin destination
    (#297 entry-point registry) doesn't get a false "no effect" warning.
    """
    from drt.connectors.registry import get_destination
    from drt.destinations.base import NativeIdempotencyCapable

    findings = []
    for s in syncs:
        key = getattr(s.destination, "native_idempotency_key", None)
        if key is None:
            continue
        try:
            dest = get_destination(s.destination)
        except Exception:
            # Can't construct (missing credentials, unresolved env var) --
            # can't determine wiring, so don't warn. Same try/except shape
            # as _run_connection_test's own construction of this destination.
            continue
        if isinstance(dest, NativeIdempotencyCapable) and dest.supports_native_idempotency_key(
            s.destination
        ):
            continue
        findings.append(_NativeIdempotencyFinding(s.name, s.destination.type))
    return findings


def _reject_unsafe_backfill_destinations(syncs: list[SyncConfig]) -> dict[str, list[str]]:
    """Return fail-closed destination errors for ``drt validate``.

    Parsing remains connector-agnostic so tooling can inspect a staged slice-3
    config, but validation and execution both enforce the destination safety
    declaration.  Plugin destinations therefore default to unsupported until
    they explicitly implement the additive capability.
    """
    from drt.config.models import BackfillConfig
    from drt.connectors.registry import get_destination
    from drt.destinations.base import ensure_windowed_backfill_destination

    errors: dict[str, list[str]] = {}
    for sync in syncs:
        if not isinstance(sync.sync.backfill, BackfillConfig):
            continue
        try:
            destination = get_destination(sync.destination)
            ensure_windowed_backfill_destination(destination, sync.destination)
        except (TypeError, ValueError) as exc:
            errors[sync.name] = [str(exc)]
    return errors


def _fnmatch_token(name: str, token: str) -> bool:
    """Bare-name/glob select tokens only — method tokens (tag:, destination:)
    cannot match unparseable syncs, which exist solely as error-dict keys."""
    if token in ("*", "all"):
        return True
    if ":" in token:
        return False
    from fnmatch import fnmatchcase

    return fnmatchcase(name, token)


def _match_error_keys(errors: dict[str, Any], select: list[str]) -> set[str]:
    return {k for k in errors if any(_fnmatch_token(k, t) for t in select)}


def _filter_validation_errors(
    errors: dict[str, list[str]],
    *,
    unparseable_names: set[str],
    parseable_invalid_names: set[str],
    selected_names: set[str],
    select: list[str] | None,
    exclude: list[str] | None,
    state_selector_active: bool,
) -> dict[str, list[str]]:
    """Filter errors without treating metadata-capable failures as files.

    Hook/capability-invalid syncs still have a ``SyncConfig`` and therefore
    follow the exact selector result. Files that never parsed can only follow
    bare-name/glob selectors; state selection keeps those fail-closed because
    no reliable fingerprint-to-sync-name mapping exists for them.
    """
    error_names = parseable_invalid_names & selected_names
    if state_selector_active:
        error_names.update(unparseable_names)
    elif select:
        error_names.update(_match_error_keys(errors, select) & unparseable_names)
    else:
        error_names.update(unparseable_names)
    if "drt_project" in errors:
        error_names.add("drt_project")
    for token in exclude or ():
        error_names = {
            name
            for name in error_names
            if name == "drt_project"
            or name not in unparseable_names
            or not _fnmatch_token(name, token)
        }
    return {name: messages for name, messages in errors.items() if name in error_names}


@app.command()
def validate(
    select: list[str] = typer.Option(
        None,
        "--select",
        "-s",
        help=(
            "Select syncs: name or glob, tag:<pattern>, destination:<type>, "
            'state:modified/state:new, or "*" / "all". Repeat to union.'
        ),
        autocompletion=complete_selector,
    ),
    exclude: list[str] = typer.Option(
        None,
        "--exclude",
        help="Subtract syncs from the selection (same grammar as --select). Repeatable.",
        autocompletion=complete_selector,
    ),
    state: Path | None = typer.Option(
        None,
        "--state",
        help=(
            "Baseline manifest path for state:modified/state:new selectors "
            "(for example, a prior `drt docs generate --format json` CI artifact)."
        ),
    ),
    manifest_path: Path | None = typer.Option(
        None,
        "--manifest-path",
        help="dbt manifest for contract.source: dbt (default: target/manifest.json).",
    ),
    emit_schema: bool = typer.Option(  # noqa: E501
        False, "--emit-schema", help="Write JSON Schemas to .drt/schemas/."
    ),
    check_connection: bool = typer.Option(
        False, "--check-connection", help="Test connectivity to SQL destinations."
    ),
    output: str = typer.Option("text", "--output", "-o", help="Output format: text or json."),
    strict: bool = typer.Option(False, "--strict", help="Treat warnings as validation errors."),
) -> None:
    """Validate sync definitions against the JSON Schema.

    Examples:
      drt validate
      drt validate --select post_users
      drt validate --select state:modified --state ci-baseline/manifest.json
      drt validate --emit-schema
      drt validate --strict
    """

    from drt.config.parser import load_syncs_safe
    from drt.config.schema import write_schemas
    from drt.config.secrets import find_hardcoded_secrets

    result = (
        load_syncs_safe(Path("."))
        if manifest_path is None
        else load_syncs_safe(Path("."), manifest_path=manifest_path)
    )
    # A sync can pass SyncConfig validation, yielding reliable selector
    # metadata, then fail dbt-contract resolution or model var() trial
    # rendering. Keep those candidates selectable while excluding them from
    # every operation that requires a fully valid sync.
    candidates = result.selection_candidates
    parseable_syncs = list(candidates if isinstance(candidates, list) else result.syncs)
    candidate_names = {sync.name for sync in parseable_syncs}
    unparseable_names = set(result.errors) - candidate_names
    parseable_invalid_names = set(result.errors) & candidate_names
    valid_syncs = list(result.syncs)
    from drt.config.hooks import project_hook_validation_errors

    hook_errors = project_hook_validation_errors(
        Path("."), valid_syncs, allow_project_run_hooks=True
    )
    invalid_names: set[str] = set()
    if hook_errors:
        invalid_names.update(set(hook_errors) - {"drt_project"})
        result.errors.update(hook_errors)
    backfill_destination_errors = _reject_unsafe_backfill_destinations(valid_syncs)
    if backfill_destination_errors:
        invalid_names.update(backfill_destination_errors)
        result.errors.update(backfill_destination_errors)
    parseable_invalid_names.update(invalid_names)
    result.syncs = [sync for sync in valid_syncs if sync.name not in invalid_names]
    secret_findings = find_hardcoded_secrets(Path("."))
    idempotency_findings = _find_ineffective_native_idempotency_keys(result.syncs)

    if select or exclude:
        # Resolve method/glob selectors against the parseable syncs. Broken
        # syncs never parse, so bare-name/glob select tokens additionally
        # match error keys directly — `drt validate --select broken_sync`
        # must still surface that sync's errors.
        try:
            if state is not None:
                from drt.cli._state_selection import load_state_diff

                state_diff = load_state_diff(state, parseable_syncs, Path("."))
                selected = select_syncs(parseable_syncs, select, exclude, state_diff=state_diff)
            else:
                selected = select_syncs(parseable_syncs, select, exclude)
        except SelectionError as e:
            error_keys: set[str] = set()
            if select:
                error_keys = _match_error_keys(result.errors, select)
            if not error_keys:
                print_error(str(e))
                raise typer.Exit(1)
            selected = []
        selected_names = {s.name for s in selected}
        result.syncs = [sync for sync in result.syncs if sync.name in selected_names]
        result.errors = _filter_validation_errors(
            result.errors,
            unparseable_names=unparseable_names,
            parseable_invalid_names=parseable_invalid_names,
            selected_names=selected_names,
            select=select,
            exclude=exclude,
            state_selector_active=any(
                token in {"state:modified", "state:new"} for token in select or ()
            ),
        )
        result.deprecations = {k: v for k, v in result.deprecations.items() if k in selected_names}
        result.warnings = {k: v for k, v in result.warnings.items() if k in selected_names}
        secret_findings = [
            f
            for f in secret_findings
            if f.sync_name in selected_names or f.sync_name == "drt_project"
        ]
        idempotency_findings = [f for f in idempotency_findings if f.sync_name in selected_names]
        if not result.syncs and not result.errors:
            if is_state_only_select(select):
                console.print(
                    "[dim]No syncs changed relative to the baseline — nothing to validate.[/dim]"
                )
                raise typer.Exit()
            print_error("Selection matched no syncs (after --exclude).")
            raise typer.Exit(1)

    secret_warnings_by_sync = _group_secret_findings(secret_findings)
    idempotency_warnings_by_sync: dict[str, list[_NativeIdempotencyFinding]] = {}
    for f in idempotency_findings:
        idempotency_warnings_by_sync.setdefault(f.sync_name, []).append(f)

    if output == "json":
        # Collect all deprecations into a flat list for JSON output
        all_deprecations = []
        for sync_name, sync_deprecations in result.deprecations.items():
            all_deprecations.extend(sync_deprecations)

        results_json = []
        for s in result.syncs:
            entry = {
                "name": s.name,
                "valid": True,
                "deprecations": result.deprecations.get(s.name, []),
                "warnings": [
                    finding.to_dict() for finding in secret_warnings_by_sync.get(s.name, [])
                ]
                + [
                    {"type": "dbt_contract", "message": warning}
                    for warning in result.warnings.get(s.name, [])
                ],
                "idempotency_warnings": [
                    finding.to_dict() for finding in idempotency_warnings_by_sync.get(s.name, [])
                ],
            }
            if strict and entry["warnings"]:
                entry["valid"] = False
                entry["errors"] = [
                    finding.message for finding in secret_warnings_by_sync.get(s.name, [])
                ] + result.warnings.get(s.name, [])
            if check_connection:
                entry["connection_test"] = _run_connection_test(s)
            results_json.append(entry)

        for name, errs in result.errors.items():
            results_json.append(
                {
                    "name": name,
                    "valid": False,
                    "errors": errs,
                    "warnings": [
                        finding.to_dict() for finding in secret_warnings_by_sync.get(name, [])
                    ],
                }
            )

        emitted_names = {entry["name"] for entry in results_json}
        for name, findings in secret_warnings_by_sync.items():
            if name not in emitted_names:
                results_json.append(
                    {
                        "name": name,
                        "valid": not strict,
                        "warnings": [finding.to_dict() for finding in findings],
                        **({"errors": [finding.message for finding in findings]} if strict else {}),
                    }
                )

        print(
            json.dumps(
                {"results": results_json},
                indent=2,
            )
        )
        if result.errors or (strict and (secret_findings or result.warnings)):
            raise typer.Exit(code=1)
        return

    if not result.syncs and not result.errors:
        console.print("[dim]No syncs found.[/dim]")
        return

    for sync in result.syncs:
        if strict and (sync.name in secret_warnings_by_sync or sync.name in result.warnings):
            continue
        print_validation_ok(sync.name)
        # Print deprecation warnings for this sync
        if sync.name in result.deprecations:
            for deprecation in result.deprecations[sync.name]:
                console.print(
                    f"  [yellow]⚠️  {deprecation['key']} is deprecated "
                    f"(removed in {deprecation['removed_in']})[/yellow]"
                )
                console.print(f"       Use {deprecation['replacement']} instead.")
                if deprecation["docs_link"]:
                    console.print(f"       See {deprecation['docs_link']}")

        for finding in secret_warnings_by_sync.get(sync.name, []):
            console.print(f"  [yellow]WARNING[/yellow] {finding.message}")

        for warning in result.warnings.get(sync.name, []):
            console.print(f"  [yellow]WARNING[/yellow] {escape(warning)}")

        for idempotency_finding in idempotency_warnings_by_sync.get(sync.name, []):
            console.print(f"  [yellow]WARNING[/yellow] {idempotency_finding.message}")

        if check_connection:
            from drt.cli.output import print_connection_test_result

            conn_res = _run_connection_test(sync)
            print_connection_test_result(
                sync.name,
                success=conn_res["success"],
                error=conn_res["error"],
            )

    for name, errors in result.errors.items():
        print_validation_error(name, errors)

    if not strict:
        sync_names = {sync.name for sync in result.syncs}
        for name, findings in secret_warnings_by_sync.items():
            if name in sync_names:
                continue
            for finding in findings:
                console.print(f"[yellow]WARNING[/yellow] {name}: {finding.message}")

    if strict:
        strict_warning_names = set(secret_warnings_by_sync) | set(result.warnings)
        for name in sorted(strict_warning_names):
            print_validation_error(
                name,
                [finding.message for finding in secret_warnings_by_sync.get(name, [])]
                + result.warnings.get(name, []),
            )

    if result.errors or (strict and (secret_findings or result.warnings)):
        raise typer.Exit(code=1)

    if emit_schema:
        schema_dir = Path(".") / ".drt" / "schemas"
        written = write_schemas(schema_dir)
        console.print(f"\n[dim]Schemas written to {schema_dir}/[/dim]")
        for p in written:
            console.print(f"  {p}")


def _group_secret_findings(
    findings: list[SecretFinding],
) -> dict[str, list[SecretFinding]]:
    grouped: dict[str, list[SecretFinding]] = {}
    for finding in findings:
        grouped.setdefault(finding.sync_name, []).append(finding)
    return grouped


def _run_connection_test(sync: SyncConfig) -> dict[str, Any]:
    """Internal helper to test connectivity for a sync's destination."""
    from drt.connectors.registry import get_destination
    from drt.destinations.base import ConnectionTestable

    dest_config = sync.destination
    try:
        dest = get_destination(dest_config)
        if isinstance(dest, ConnectionTestable):
            dest.test_connection(dest_config)
            return {"success": True, "error": None, "skipped": False}
        return {"success": None, "error": None, "skipped": True}
    except Exception as e:
        return {"success": False, "error": str(e), "skipped": False}
