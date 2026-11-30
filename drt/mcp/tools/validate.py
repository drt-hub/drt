"""Implementation for the ``drt_validate`` MCP tool.

Public docstring lives on the ``@mcp.tool()`` wrapper in
``drt/mcp/server.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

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
) -> dict[str, Any]:
    """Mirrors ``drt validate``'s secret-scan + strict + connection-test
    behaviour (#870) — the pre-#870 version only re-ran schema parsing,
    silently dropping the hardcoded-secret warnings ``--strict`` promotes
    to errors on the CLI, so this tool couldn't answer the question
    ``--strict`` exists to answer.
    """
    from drt.cli.commands.validate import (
        _find_ineffective_native_idempotency_keys,
        _group_secret_findings,
        _run_connection_test,
    )
    from drt.config.hooks import project_hook_validation_errors
    from drt.config.secrets import find_hardcoded_secrets

    result = ctx.load_syncs_safe(manifest_path=manifest_path)
    hook_errors = project_hook_validation_errors(ctx.project_dir, result.syncs)
    if hook_errors:
        invalid_names = set(hook_errors) - {"drt_project"}
        result.syncs = [sync for sync in result.syncs if sync.name not in invalid_names]
        result.errors.update(hook_errors)
    secret_findings = find_hardcoded_secrets(ctx.project_dir)
    secret_warnings_by_sync = _group_secret_findings(secret_findings)
    idempotency_findings = _find_ineffective_native_idempotency_keys(result.syncs)
    idempotency_warnings_by_sync: dict[str, list[str]] = {}
    for f in idempotency_findings:
        idempotency_warnings_by_sync.setdefault(f.sync_name, []).append(f.message)

    errors = {
        name: [_strip_control_characters(error) for error in messages]
        for name, messages in result.errors.items()
    }
    warnings: dict[str, list[str]] = {}
    idempotency_warnings: dict[str, list[str]] = {}
    valid: list[str] = []

    for s in result.syncs:
        sync_warnings = [f.message for f in secret_warnings_by_sync.get(s.name, [])]
        sync_warnings.extend(
            _strip_control_characters(warning) for warning in result.warnings.get(s.name, [])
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
        error_warnings = [f.message for f in secret_warnings_by_sync.get(name, [])]
        if error_warnings:
            warnings[name] = error_warnings

    represented = {sync.name for sync in result.syncs} | set(result.errors)
    for name, findings in secret_warnings_by_sync.items():
        if name in represented:
            continue
        messages = [finding.message for finding in findings]
        warnings[name] = messages
        if strict:
            errors[name] = messages

    response: dict[str, Any] = {"valid": valid, "errors": errors}
    if warnings:
        response["warnings"] = warnings
    if idempotency_warnings:
        response["idempotency_warnings"] = idempotency_warnings
    if check_connection:
        response["connection_tests"] = {s.name: _run_connection_test(s) for s in result.syncs}
    return response
