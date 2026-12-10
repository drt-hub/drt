"""Implementation for the ``drt_validate`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from drt.mcp.tools._retry_safety import error_summary, safe_error_text

if TYPE_CHECKING:
    from drt.mcp._context import McpContext


def _strip_control_characters(value: object) -> str:
    """Keep structured MCP diagnostics intact while removing terminal controls."""
    return "".join(character if character.isprintable() else "?" for character in str(value))


def validate(
    ctx: McpContext,
    check_connection: bool = False,
    strict: bool = False,
    manifest_path: str | None = None,
    select: list[str] | None = None,
    exclude: list[str] | None = None,
) -> dict[str, Any]:
    """Mirrors ``drt validate``'s secret-scan + strict + connection-test
    behaviour (#870) — the pre-#870 version only re-ran schema parsing,
    silently dropping the hardcoded-secret warnings ``--strict`` promotes
    to errors on the CLI, so this tool couldn't answer the question
    ``--strict`` exists to answer.
    """
    from drt.cli._selection import SelectionError, select_syncs
    from drt.cli.commands.validate import (
        _filter_validation_errors,
        _find_ineffective_native_idempotency_keys,
        _group_secret_findings,
        _match_error_keys,
        _reject_unsafe_backfill_destinations,
        _run_connection_test,
    )
    from drt.config.hooks import project_hook_validation_errors
    from drt.config.secrets import find_hardcoded_secrets

    result = ctx.load_syncs_safe(manifest_path=manifest_path)
    candidates = result.selection_candidates
    parseable_syncs = list(candidates if isinstance(candidates, list) else result.syncs)
    candidate_names = {sync.name for sync in parseable_syncs}
    unparseable_names = set(result.errors) - candidate_names
    parseable_invalid_names = set(result.errors) & candidate_names
    valid_syncs = list(result.syncs)
    hook_errors = project_hook_validation_errors(ctx.project_dir, valid_syncs)
    invalid_names: set[str] = set()
    if hook_errors:
        invalid_names.update(set(hook_errors) - {"drt_project"})
        result.errors.update(hook_errors)
    backfill_errors = _reject_unsafe_backfill_destinations(valid_syncs)
    if backfill_errors:
        invalid_names.update(backfill_errors)
        result.errors.update(backfill_errors)
    parseable_invalid_names.update(invalid_names)

    selected = parseable_syncs
    if select or exclude:
        try:
            selected = select_syncs(parseable_syncs, select, exclude)
        except SelectionError as exc:
            error_keys = _match_error_keys(result.errors, select or [])
            if not error_keys:
                return {
                    "valid": [],
                    "errors": {"selection": [safe_error_text(exc, limit=None)]},
                }
            selected = []
        selected_names = {sync.name for sync in selected}
        result.errors = _filter_validation_errors(
            result.errors,
            unparseable_names=unparseable_names,
            parseable_invalid_names=parseable_invalid_names,
            selected_names=selected_names,
            select=select,
            exclude=exclude,
            state_selector_active=False,
        )
        result.warnings = {
            name: messages for name, messages in result.warnings.items() if name in selected_names
        }
        result.deprecations = {
            name: messages
            for name, messages in result.deprecations.items()
            if name in selected_names
        }

    selected_names = {sync.name for sync in selected}
    result.syncs = [
        sync
        for sync in valid_syncs
        if sync.name in selected_names and sync.name not in invalid_names
    ]
    secret_findings = find_hardcoded_secrets(ctx.project_dir)
    if select or exclude:
        selected_names = {sync.name for sync in selected}
        secret_findings = [
            finding
            for finding in secret_findings
            if finding.sync_name in selected_names or finding.sync_name == "drt_project"
        ]
    secret_warnings_by_sync = _group_secret_findings(secret_findings)
    idempotency_findings = _find_ineffective_native_idempotency_keys(result.syncs)
    idempotency_warnings_by_sync: dict[str, list[str]] = {}
    for f in idempotency_findings:
        idempotency_warnings_by_sync.setdefault(f.sync_name, []).append(
            safe_error_text(f.message, limit=None)
        )

    errors = {
        name: [safe_error_text(_strip_control_characters(error), limit=None) for error in messages]
        for name, messages in result.errors.items()
    }
    warnings: dict[str, list[str]] = {}
    idempotency_warnings: dict[str, list[str]] = {}
    valid: list[str] = []

    for s in result.syncs:
        sync_warnings = [
            safe_error_text(f.message, limit=None) for f in secret_warnings_by_sync.get(s.name, [])
        ]
        sync_warnings.extend(
            safe_error_text(_strip_control_characters(warning), limit=None)
            for warning in result.warnings.get(s.name, [])
        )
        if sync_warnings:
            warnings[s.name] = sync_warnings
        if s.name in idempotency_warnings_by_sync:
            idempotency_warnings[s.name] = idempotency_warnings_by_sync[s.name]
        # Deliberately not part of `strict`'s promotion below, matching the
        # CLI: a no-op native_idempotency_key is a missed opportunity, not a
        # security issue (#897, Codex review of PR #1150).
        if strict and sync_warnings:
            errors[s.name] = sync_warnings
        else:
            valid.append(s.name)

    # A sync that failed to parse (in `result.errors`, keyed by file stem —
    # same key `find_hardcoded_secrets` falls back to when the YAML has no
    # readable `name:`) can still carry a hardcoded-secret finding; the CLI
    # reports it alongside the parse error rather than dropping it (#870
    # review). `strict` never touches this branch — the sync is already
    # invalid, there is nothing left to promote.
    for name in result.errors:
        error_warnings = [
            safe_error_text(f.message, limit=None) for f in secret_warnings_by_sync.get(name, [])
        ]
        if error_warnings:
            warnings[name] = error_warnings

    represented = {sync.name for sync in result.syncs} | set(result.errors)
    for name, findings in secret_warnings_by_sync.items():
        if name in represented:
            continue
        messages = [safe_error_text(finding.message, limit=None) for finding in findings]
        warnings[name] = messages
        if strict:
            errors[name] = messages

    response: dict[str, Any] = {"valid": valid, "errors": errors}
    if warnings:
        response["warnings"] = warnings
    if idempotency_warnings:
        response["idempotency_warnings"] = idempotency_warnings
    if check_connection:
        connection_tests = {}
        for sync in result.syncs:
            test_result = _run_connection_test(sync)
            if isinstance(test_result.get("error"), str):
                test_result = {key: value for key, value in test_result.items() if key != "error"}
                test_result.update(error_summary(None))
            connection_tests[sync.name] = test_result
        response["connection_tests"] = connection_tests
    return response
