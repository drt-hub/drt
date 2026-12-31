"""``drt run`` — sync execution command + supporting infrastructure.

Extracted from ``drt/cli/main.py`` in Phase 2b PR (a) of the #546 split
(see #573 for the umbrella). Bundles:

- ``LogFormat`` Enum (the ``--log-format`` option)
- ``_RunContext`` dataclass (shared state for one sync invocation)
- ``_run_one`` (per-sync execution; observer composition via ``_build_observer``;
  telemetry)
- ``_print_watermark_summary`` (post-run notes about default / override
  watermark usage)
- ``_write_run_results`` (``target/drt/run_results.json`` per invocation, #778)
- ``run`` (the @app.command itself; signal handling; parallel/sequential
  dispatch; JSON-mode output)

Two pieces of generic infrastructure that started here have since moved to
``drt.cli._helpers`` (#723) and are re-imported: the JSON Lines logging
(``_JsonFormatter`` / ``_configure_json_logging``, factored out earlier)
and ``_exit_code_for_signal`` (the POSIX 128 + signum convention, imported
here under its original name for the ``drt.cli.main`` back-compat
re-export). The rest of this module's original contents stay because
``run`` is their only caller.

Back-compat: ``drt.cli.main`` re-exports each of the underscore-prefixed
names + ``LogFormat`` so that ``from drt.cli.main import _RunContext``
(used by tests + library callers) keeps working.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any

import typer

from drt import __version__

if TYPE_CHECKING:
    from drt.config.models import SyncConfig
    from drt.config.profiles import ProfileConfigLike
    from drt.state.manager import StateStore


from drt._identifiers import new_run_id
from drt._redaction import REDACTED, redact_error_text
from drt.cli._app import app
from drt.cli._helpers import (
    exit_code_for_signal as _exit_code_for_signal,
)
from drt.cli._helpers import (
    get_destination,
    get_source,
    get_watermark_storage,
    resolve_profile_name,
)
from drt.cli._selection import (
    SelectionError,
    complete_selector,
    is_state_only_select,
    select_syncs,
)
from drt.cli.output import (
    console,
    print_backfill_window_preview,
    print_dry_run_summary,
    print_error,
    print_row_errors,
    print_sync_result,
    print_sync_start,
)
from drt.engine.invocation import SyncInvocationContext, build_observer, run_sync_once
from drt.engine.run_hooks import aggregate_run_hook_context, run_project_hook


class LogFormat(str, Enum):
    """Output format for application logs (separate from --output)."""

    TEXT = "text"
    JSON = "json"


# ---------------------------------------------------------------------------
# JSON logging
# ---------------------------------------------------------------------------

# JSON-lines logging (``--log-format json``) lives in ``drt.cli._logging``.
from drt.cli._logging import _configure_json_logging  # noqa: E402

# ---------------------------------------------------------------------------
# Run context + helpers
# ---------------------------------------------------------------------------


class _Terminated(KeyboardInterrupt):
    """SIGTERM unwinding like Ctrl-C, so a running hook can cancel its job."""


def _interrupt_on_sigterm(signum: int, _frame: Any) -> None:
    # A repeated SIGTERM must not interrupt the cancellation it started. The
    # source's cancel/confirm calls have their own timeouts.
    signal.signal(signum, signal.SIG_IGN)
    raise _Terminated


def _force_exit(signum: int) -> None:
    """Hard-exit after the shutdown grace period, leaving no paid AI call behind."""
    # Only loaded when a sync uses that provider; never import it from here.
    claude_code = sys.modules.get("drt.ai.providers.claude_code")
    try:
        if claude_code is not None:
            claude_code.kill_running_children()
    finally:
        os._exit(_exit_code_for_signal(signum))


# Backwards-compatible CLI name.  The actual context is shared with MCP and
# serve so the preparation and safety flags cannot drift between entry points.
_RunContext = SyncInvocationContext


def _build_observer(sync: SyncConfig, ctx: _RunContext, wm_storage: Any) -> Any:
    """Compose the engine's default observer surface for one sync (#723).

    Logging events to the ``drt`` logger (legacy parity) + state/watermark
    persistence on sync_completed — the engine itself no longer reaches for
    state directly (#548); the CLI wires this up here. Dead Letter Queue
    (#278) is opt-in per sync, adding a ``DlqObserver`` that persists failed
    records to ``.drt/dlq/<sync>.jsonl`` for ``drt retry`` — skipped on dry
    runs, since nothing is actually sent, and exact replay, since persisting
    a failed row would write the decrypted payload back to durable storage.
    """
    return build_observer(sync, ctx, wm_storage)


def _run_one(
    sync: SyncConfig,
    ctx: _RunContext,
    profile: ProfileConfigLike,
) -> tuple[str, dict[str, object], bool]:
    """Execute a single sync and return (name, result_dict, had_error)."""
    from drt import telemetry

    t0 = time.monotonic()
    started_at = datetime.now(timezone.utc).isoformat()  # for #784 degraded-alert context
    status_str = "failed"
    rows_synced = 0
    elapsed = 0.0
    return_value: tuple[str, dict[str, object], bool]
    try:
        try:
            prepared_destination: list[Any] = []

            def destination_factory(selected_sync: SyncConfig) -> Any:
                destination = get_destination(selected_sync)
                prepared_destination.append(destination)
                return destination

            if not ctx.json_mode and not ctx.dry_run and not ctx.quiet:
                print_sync_start(sync.name, ctx.dry_run)
            if ctx.log_json:
                logging.info("sync_started", extra={"sync": sync.name})

            result = run_sync_once(
                sync,
                ctx,
                profile,
                destination_factory=destination_factory,
                watermark_factory=get_watermark_storage,
            )
            dest = prepared_destination[0]
        except Exception as e:
            from drt.cli.errors import FormattedError, Stage, format_error, render_to_console

            elapsed = round(time.monotonic() - t0, 2)
            fe = (
                FormattedError(
                    sync_name=sync.name,
                    stage=Stage.UNKNOWN,
                    error_type=type(e).__name__,
                    message=str(e),
                    suggestion=None,
                )
                if getattr(e, "_drt_invocation_no_stage", False)
                else format_error(sync.name, e)
            )
            entry: dict[str, object] = {
                "name": sync.name,
                "status": "failed",
                "rows_synced": 0,
                "rows_failed": 0,
                "duration_seconds": elapsed,
                "dry_run": ctx.dry_run,
                # Preserve `error` for backwards compatibility with JSON
                # consumers that already parse it. Add structured siblings
                # for new consumers (stage, error_type, error_suggestion).
                # Raw and unredacted, same as before #778 -- a heuristic
                # keyword sweep has no fixed point against arbitrary
                # connector-exception text (#778 review, several rounds).
                # `_sanitize_entry_for_artifact` drops this key entirely
                # before it reaches the persisted run_results.json instead;
                # it stays here, unredacted, for --output json stdout and
                # the console render, same as always.
                "error": str(e),
                "error_type": fe.error_type,
                "error_stage": fe.stage.value,
                "error_suggestion": fe.suggestion,
                # run_id (#762): known at the CLI regardless of what happened
                # inside run_sync(). sync_run_id has no home here — run_sync
                # raised instead of returning a SyncResult to read it from —
                # but the history entry and failure alert it wrote before
                # re-raising still carry the correct one.
                "run_id": ctx.run_id,
            }
            from drt.engine.guards import GuardTripped, guards_outcome_of

            if isinstance(e, GuardTripped):
                entry["guards"] = guards_outcome_of(e)
            else:
                forced_outcome = getattr(e, "_drt_guards", None)
                if forced_outcome is not None:
                    entry["guards"] = forced_outcome
            from drt.engine.sync import sync_failure_metadata

            failure_counts = sync_failure_metadata(e)
            if failure_counts is not None:
                entry.update(failure_counts)
                rows_synced = int(failure_counts.get("rows_synced", 0))
                if rows_synced > 0:
                    entry["status"] = "partial"
                    status_str = "partial"
            from drt.engine.sync import backfill_failure_metadata

            failure_metadata = backfill_failure_metadata(e)
            if failure_metadata is not None:
                entry.update(failure_metadata)
            from drt.engine.sync import hook_failure_metadata

            hook_metadata = hook_failure_metadata(e)
            if hook_metadata is not None:
                entry.update(hook_metadata)
                rows_synced = int(hook_metadata.get("rows_synced", 0))
                status_str = "partial"
                if ctx.hook_entry_point == "drt apply" and _is_failed_post_load(hook_metadata):
                    fe.message = f"{fe.message} {_APPLY_POST_LOAD_FAILURE_ADVICE}"
                    fe.suggestion = _APPLY_POST_LOAD_FAILURE_ADVICE
                    entry["error"] = f"{entry['error']} {_APPLY_POST_LOAD_FAILURE_ADVICE}"
                    entry["error_suggestion"] = _APPLY_POST_LOAD_FAILURE_ADVICE
            if ctx.log_json:
                logging.error(
                    "sync_complete",
                    extra={
                        "sync": sync.name,
                        "rows": rows_synced,
                        "duration_ms": round(elapsed * 1000),
                        "status": str(entry.get("status", "failed")),
                        "error_stage": fe.stage.value,
                        "error_type": fe.error_type,
                        "run_id": ctx.run_id,
                    },
                )
            if not ctx.json_mode:
                render_to_console(fe)
            return_value = (sync.name, entry, True)
            return return_value

        elapsed = round(time.monotonic() - t0, 2)
        status_str = (
            "partial"
            if getattr(result, "interrupted", False)
            else "success"
            if result.failed == 0
            else "partial"
            if result.success > 0
            else "failed"
        )
        rows_synced = result.success
        entry = {
            "name": sync.name,
            "status": status_str,
            "rows_extracted": result.rows_extracted,
            "rows_synced": result.success,
            "rows_failed": result.failed,
            "rows_skipped": result.skipped,
            "duration_seconds": elapsed,
            "dry_run": ctx.dry_run,
            "run_id": ctx.run_id,
            "sync_run_id": result.sync_run_id,
        }
        # match_policy no-match skips (#757) — a breakdown of rows_skipped, only
        # emitted when present so healthy runs keep a lean entry.
        if result.skipped_no_match:
            entry["rows_skipped_no_match"] = result.skipped_no_match
        if getattr(result, "kept_values", 0):
            entry["kept_values"] = result.kept_values
        if sync.sync.ai is not None:
            entry["ai_rows"] = result.ai_rows
            entry["ai_input_tokens_estimate"] = result.ai_input_tokens_estimate
            entry["ai_rows_skipped_unchanged"] = result.ai_rows_skipped_unchanged
            entry["ai_rows_delivered_without_ai"] = result.ai_rows_delivered_without_ai
            prompt_source = getattr(result, "ai_prompt_source", None)
            if isinstance(prompt_source, dict):
                entry["ai_prompt_source"] = dict(prompt_source)
            narrative = getattr(result, "ai_narrative", None)
            if isinstance(narrative, dict):
                entry["ai_narrative"] = dict(narrative)
        if result.watermark_source:
            entry["watermark_source"] = result.watermark_source
        if result.cursor_value_used is not None:
            entry["cursor_value_used"] = result.cursor_value_used
        if result.watermark_lag is not None:
            entry["watermark_lag"] = result.watermark_lag
        if result.limit_applied is not None:
            entry["limit"] = result.limit_applied
        warnings = getattr(result, "warnings", [])
        if warnings:
            entry["warnings"] = list(warnings)
        hook_outcomes = getattr(result, "hook_outcomes", [])
        if hook_outcomes:
            entry["hook_outcomes"] = [dict(outcome) for outcome in hook_outcomes]
        guards_outcome = getattr(result, "guards", None)
        if guards_outcome is not None:
            entry["guards"] = guards_outcome
        result_ddl = list(getattr(result, "ddl", []))
        if result_ddl:
            entry["ddl"] = result_ddl
        # ADR 0021 slice 4: a windowed backfill reports its plan summary and one entry per
        # window (bounds, row counts, outcome, checkpoint state). Counts and bounds only,
        # never row data or error text, so it is as safe to persist as the rest of the entry.
        backfill_summary = getattr(result, "backfill", None)
        if backfill_summary is not None:
            entry["backfill"] = dict(backfill_summary)
            entry["windows"] = [dict(window) for window in getattr(result, "windows", [])]
        if ctx.log_json:
            logging.info(
                "sync_complete",
                extra={
                    "sync": sync.name,
                    "rows": result.success,
                    "duration_ms": round(elapsed * 1000),
                    "status": status_str,
                    "run_id": ctx.run_id,
                    "sync_run_id": result.sync_run_id,
                },
            )
        if not ctx.json_mode and not ctx.quiet:
            if ctx.dry_run:
                if getattr(result, "backfill", None) is not None:
                    print_backfill_window_preview(result)
                else:
                    print_dry_run_summary(
                        sync,
                        profile,
                        result.success,
                        dest,
                        ai_rows=getattr(result, "ai_rows", 0),
                        ai_input_tokens_estimate=getattr(result, "ai_input_tokens_estimate", 0),
                        ai_rows_skipped_unchanged=getattr(result, "ai_rows_skipped_unchanged", 0),
                        ai_rows_delivered_without_ai=getattr(
                            result, "ai_rows_delivered_without_ai", 0
                        ),
                        ai_prompt_source=getattr(result, "ai_prompt_source", None),
                        ai_prompt_previews=(
                            getattr(result, "ai_prompt_previews", []) if ctx.verbose else []
                        ),
                        ai_narrative=getattr(result, "ai_narrative", None),
                    )
                for error in getattr(result, "errors", [])[:5]:
                    print_error(error)
                from rich.markup import escape

                for warning in getattr(result, "warnings", []):
                    console.print(f"  [yellow]⚠ {escape(warning)}[/yellow]")
                if result_ddl:
                    from drt.cli.output import print_ddl_preview

                    print_ddl_preview(result_ddl)
            else:
                print_sync_result(sync.name, result, elapsed)
        if not ctx.json_mode and ctx.verbose and not ctx.quiet and result.row_errors:
            print_row_errors(result.row_errors)
        diff_value = getattr(result, "diff", None)
        if diff_value is not None:
            # Populated unconditionally (#778) -- this feeds both the
            # --output json stdout and the run_results.json artifact, which
            # is documented as independent of --output; gating it on
            # ctx.json_mode silently dropped diff data from the artifact for
            # a plain-text `--dry-run --diff` run. Console rendering stays a
            # separate, text-mode-only concern below.
            from drt.cli.output import diff_to_dict

            entry["diff"] = diff_to_dict(diff_value)
            if not ctx.json_mode and not ctx.quiet:
                from drt.cli.output import print_diff_table

                print_diff_table(diff_value, sync.name)

        # Degraded-sync conditions (#784): evaluated here at the CLI seam — the
        # one place with both the finished aggregate SyncResult and the DLQ
        # store.  MCP uses the same completion helper, while the engine (Rust
        # boundary) remains free of this I/O.
        from drt.alerts import complete_degraded_alerts

        conditions_tripped = complete_degraded_alerts(
            sync_name=sync.name,
            alerts=sync.alerts,
            result=result,
            dlq_store=ctx.dlq_store,
            duration_s=elapsed,
            started_at=started_at,
            dry_run=ctx.dry_run,
        )
        if conditions_tripped:
            entry["conditions_tripped"] = conditions_tripped

        return_value = (
            sync.name,
            entry,
            result.failed > 0 or getattr(result, "interrupted", False),
        )
        return return_value
    finally:
        if not ctx.dry_run:
            telemetry.track_sync_completed(
                sync_mode=sync.sync.mode,
                source_type=profile.type,
                destination_type=sync.destination.type,
                rows_synced=rows_synced,
                duration_seconds=elapsed,
                status=status_str,
            )


def _print_watermark_summary(results: list[dict[str, object]]) -> None:
    """Print notes about watermark sources used during a run."""
    default_syncs = [e for e in results if e.get("watermark_source") == "default_value"]
    override_syncs = [e for e in results if e.get("watermark_source") == "cli_override"]
    if default_syncs:
        names = ", ".join(str(e["name"]) for e in default_syncs)
        console.print(
            f"\n[yellow]Note: {len(default_syncs)} sync(s) used watermark.default_value "
            f"(first run): {names}[/yellow]"
        )
    if override_syncs:
        names = ", ".join(str(e["name"]) for e in override_syncs)
        console.print(
            f"\n[cyan]Note: {len(override_syncs)} sync(s) used --cursor-value "
            f"override: {names}[/cyan]"
        )
    lag_syncs = [e for e in results if e.get("watermark_lag")]
    if lag_syncs:
        names = ", ".join(f"{e['name']} ({e['watermark_lag']})" for e in lag_syncs)
        console.print(
            f"\n[cyan]Note: {len(lag_syncs)} sync(s) widened the read window via "
            f"watermark.lag (overlap rows re-sent): {names}[/cyan]"
        )


def _redact_argv(argv: list[str]) -> list[str]:
    """Redact ``argv`` for persistence into ``run_results.json`` (#778).

    ``--vars`` carries arbitrary, project-defined variable names -- unlike
    ``entry["error"]``'s free-form connector exceptions, there is no fixed
    keyword list (``password``, ``token``, ...) that could ever cover every
    project's own var names (a ``stripe_key: sk_live_...`` var wouldn't
    match any of them), so a heuristic sweep under-redacts here. Every value
    directly following ``--vars`` (both ``--vars value`` and ``--vars=value``
    forms) is therefore treated as wholly sensitive and redacted outright,
    same trust model as `docs/guides/using-with-dbt.md`'s "project config,
    surface injection-shaped ones rather than blocking" already applies to
    vars elsewhere. Every other argument still goes through the free-text
    sweep (a connector URL/DSN could appear in, say, a ``--state`` path).
    """
    redacted = []
    take_next_whole = False
    for arg in argv:
        if take_next_whole:
            redacted.append(REDACTED)
            take_next_whole = False
        elif arg == "--vars":
            redacted.append(arg)
            take_next_whole = True
        elif arg.startswith("--vars="):
            redacted.append(f"--vars={REDACTED}")
        else:
            redacted.append(redact_error_text(arg))
    return redacted


_DIFF_REASON_REDACTED = (
    "redacted for run_results.json -- see console output or --output json for detail"
)


def _sanitize_entry_for_artifact(entry: dict[str, object]) -> dict[str, object]:
    """Drop or replace the free-text fields a per-sync entry can carry
    before it reaches the persisted run_results.json (#778 review).

    A #778 review round found no fixed point for redacting arbitrary
    connector-exception text by pattern (see ``drt/_redaction.py``'s
    docstring) -- so this doesn't try. Instead, the two fields that are
    *only* ever raw exception text are kept out of the file entirely:

    - ``error`` (``str(exception)`` from a sync failure) is dropped outright.
      ``error_type``/``error_stage``/``error_suggestion`` are bounded
      vocabulary (an exception class name, an enum value, a static
      rule-table string) and stay -- a CI consumer still gets stage +
      exception class, which is what triage needs. The full text is still
      in the job log (console render) and in ``--output json`` stdout for
      existing consumers, unredacted, same as always -- this only stops
      duplicating it into a file this project documents uploading to CI
      artifact storage.
    - ``ai_prompt_previews`` are local ``--verbose`` diagnostics and are
      removed even if a caller supplies them in an entry.
    - ``diff.delete_preview_unavailable_reason`` (a failed mirror-delete
      preview read) is replaced with a fixed placeholder rather than
      dropped or set to null -- unlike ``error``, null already means
      something specific here (the delete read succeeded), and the two
      must not collapse into each other (see ``DiffResult``'s own
      docstring). ``diff.fallback_reason`` needs no such handling: its one
      exception-derived case is sanitized at the source
      (``drt/engine/diff.py``) since, unlike ``delete_preview_unavailable_
      reason``, existing tests pin its exact text for the other three
      (static, benign) cases and dropping it wholesale would cost real,
      always-safe diagnostic value for the common non-queryable-destination
      path.
    """
    sanitized = {k: v for k, v in entry.items() if k not in {"error", "ai_prompt_previews"}}
    diff_value = sanitized.get("diff")
    if isinstance(diff_value, dict) and diff_value.get("delete_preview_unavailable_reason"):
        sanitized["diff"] = {
            **diff_value,
            "delete_preview_unavailable_reason": _DIFF_REASON_REDACTED,
        }
    return sanitized


def _run_hook_failure_metadata(phase: str, error: BaseException) -> dict[str, object]:
    """Return content-free metadata for a failed project-level run hook."""
    outcome = getattr(error, "outcome", None)
    outcome_phase = getattr(outcome, "phase", None)
    outcome_status = getattr(outcome, "status", None)
    outcome_error_code = getattr(outcome, "error_code", None)
    metadata: dict[str, object] = {
        "phase": outcome_phase if isinstance(outcome_phase, str) else phase,
        "status": (
            outcome_status
            if outcome_status in {"failed", "timeout", "unknown", "skipped"}
            else "failed"
        ),
        "error_code": (
            outcome_error_code
            if isinstance(outcome_error_code, str) and outcome_error_code
            else type(error).__name__
        ),
    }
    return metadata


_APPLY_POST_LOAD_FAILURE_ADVICE = (
    "Destination rows are already committed, so a new plan may be a no-op that does not "
    "rerun the hook or advance state. Fix the post_load hook, then run `drt run` for this sync."
)


def _is_failed_post_load(metadata: object) -> bool:
    if not isinstance(metadata, dict):
        return False
    outcomes = metadata.get("hook_outcomes")
    return isinstance(outcomes, list) and any(
        isinstance(outcome, dict)
        and outcome.get("phase") == "post_load"
        and outcome.get("status") in {"failed", "timeout", "unknown"}
        for outcome in outcomes
    )


def _write_run_results(
    target_path: Path,
    *,
    run_id: str,
    started_at: str,
    results: list[dict[str, object]],
    succeeded: int,
    failed: int,
    skipped: int,
    total_duration: float,
    exit_code: int,
    run_hook_failure: dict[str, object] | None = None,
    run_hook_outcomes: dict[str, list[dict[str, object]]] | None = None,
) -> None:
    """Write ``<target_path>/run_results.json`` (#778) — a durable,
    machine-readable per-invocation record, dbt's ``run_results.json``
    pattern, for CI/observability consumption that stdout doesn't serve
    (a CI system can't upload a run artifact from console output).

    Written independent of ``--output`` (text vs json) -- the point is a
    durable record *even when* JSON wasn't requested on stdout -- reusing
    the exact same ``results`` entries ``--output json`` already builds
    (``run.py``'s ``_run_one``/``_skipped_entry``, including ``diff`` --
    populated unconditionally there, not gated on json_mode), so there is
    no second, divergent shape to keep in sync.

    ``schema_version`` follows the docs manifest's own convention
    (``drt/docs/manifest.py``'s ``SCHEMA_VERSION``) rather than publishing a
    separate JSON Schema file -- this repo has no precedent for the latter
    even for the docs manifest, a comparably important artifact, and a
    second, different versioning story for one more artifact type would be
    its own inconsistency. New fields are additive/omit-when-absent, same
    discipline as the manifest.

    ``exit_code`` disambiguates a legitimate zero-result no-op (nothing
    selected/changed/failed to retry -- ``succeeded``/``failed``/``skipped``
    genuinely all 0, ``exit_code`` 0) from a *rejected* invocation (a bad
    ``--limit``/``--full-refresh``/``--cursor-value`` combination, an
    unmatched selector) that never got far enough to attempt a sync either,
    but is not healthy -- without it the two are byte-identical on the
    ``results``/counts alone (#778 review).

    Best-effort: a write failure (permissions, a read-only filesystem, disk
    full) is logged and swallowed rather than raised -- this bookkeeping
    must never change the run's own exit code or mask a real sync failure.
    Serialization uses ``default=str`` -- a diff sample (#778 review) can
    carry warehouse-native ``datetime``/``Decimal``/UUID values ``json``
    can't handle natively, and a serialization failure on an otherwise
    successful preview must degrade to a readable string, not crash the
    command's own bookkeeping. Called from a ``finally`` block wrapping the
    whole "syncs are known" portion of ``run()`` -- so it fires on the no-op
    exits too, not just after a full dispatch loop, and still fires on a
    graceful-shutdown (#279) exit or an unhandled exception. It does *not*
    fire on preflight failures before ``syncs`` is resolved (bad
    project/profile/vars) -- mirrors dbt's own run_results.json, which isn't
    written until compilation resolves a node list.

    Not included in this version, deliberately: a per-sync watermark
    before/after pair. The engine never returns the post-run watermark
    value to the CLI today (only to ``StatePersistingObserver``, which
    persists it directly) -- adding it would mean an extra
    ``watermark_storage.get()`` read per sync purely for this artifact,
    which isn't justified until a real consumer asks for it.
    """
    # Redacted (#778 review): this is the one place argv is persisted to
    # disk rather than transient console/log output.
    argv = _redact_argv(sys.argv)
    invocation: dict[str, object] = {
        "run_id": run_id,
        "started_at": started_at,
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": total_duration,
        "argv": argv,
        "drt_version": __version__,
        "exit_code": exit_code,
        "succeeded": succeeded,
        "failed": failed,
        "skipped": skipped,
    }
    if run_hook_failure is not None:
        invocation["run_hook_failure"] = run_hook_failure
    if run_hook_outcomes:
        invocation["hooks"] = {
            phase: [dict(outcome) for outcome in outcomes]
            for phase, outcomes in run_hook_outcomes.items()
        }
    run_results = {
        "schema_version": 1,
        "invocation": invocation,
        "results": results,
    }
    final_path = target_path / "run_results.json"
    # Suffixed with run_id (#778 review) -- a fixed temp name would collide
    # if two `drt run` invocations ever share a target_path concurrently,
    # letting one process's rename land mid-write of the other's and
    # defeating the atomic-write guarantee below.
    tmp_path = target_path / f".run_results.json.{run_id}.tmp"
    try:
        target_path.mkdir(parents=True, exist_ok=True)
        # Write-then-rename: a disk-full or interrupted write hitting
        # `write_text()` on the final path directly could leave a
        # truncated, invalid JSON file behind for the documented
        # `if: always()` CI step to upload -- worse than no file at all.
        # `Path.replace()` is an atomic same-filesystem rename (os.replace),
        # so the final path only ever holds a complete write or its
        # previous (possibly absent) content.
        # Create privately and exclusively, then write through that same file
        # descriptor. This cannot inherit a permissive umask-derived mode or
        # follow a symlink swapped into the pathname after creation.
        fd = os.open(tmp_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(run_results, handle, indent=2, default=str)
        tmp_path.replace(final_path)
    except OSError as e:
        logging.getLogger(__name__).warning("Failed to write run_results.json: %s", e)
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass


# ---------------------------------------------------------------------------
# @app.command run
# ---------------------------------------------------------------------------


def _validate_backfill_range_flags(
    syncs: list[SyncConfig],
    backfill_start: str | None,
    backfill_end: str | None,
    *,
    cursor_value: str | None,
    full_refresh: bool,
    limit: int | None,
) -> None:
    """Refuse every combination where a range override could mislead (ADR 0021 s5).

    The flags carry one range, so they are accepted only when exactly one sync is
    selected and that sync declares ``sync.backfill``; otherwise the same text would
    be applied to unrelated syncs or silently ignored by them.
    """
    from drt.engine.backfill import canonicalize_bound, parse_cli_range

    for flag, active in (
        ("--cursor-value", cursor_value is not None),
        ("--full-refresh", full_refresh),
        ("--limit", limit is not None),
    ):
        if active:
            print_error(f"--backfill-start/--backfill-end and {flag} are mutually exclusive.")
            raise typer.Exit(1)
    if len(syncs) != 1 or syncs[0].sync.backfill is None:
        selected = ", ".join(s.name for s in syncs) or "none"
        print_error(
            "--backfill-start/--backfill-end need exactly one selected sync, and it must "
            f"declare sync.backfill (selected: {selected})."
        )
        raise typer.Exit(1)
    backfill = syncs[0].sync.backfill
    try:
        parse_cli_range(
            canonicalize_bound(backfill.start, field_name="sync.backfill.start"),
            backfill_start,
            backfill_end,
        )
    except ValueError as exc:
        print_error(str(exc))
        raise typer.Exit(1) from exc


def _reset_watermarks_for(
    syncs: list[SyncConfig],
    state_mgr: StateStore,
    *,
    json_mode: bool,
    quiet: bool,
    dry_run: bool = False,
) -> None:
    """Clear stored watermarks for ``syncs`` ahead of a --full-refresh run.

    Clears **both** sources deliberately. ``engine/sync.py`` resolves a cursor
    from ``watermark_storage`` first and from ``StateManager.last_cursor_value``
    only when no storage is configured — an ``elif``, so exactly one applies per
    project. Clearing just one would make the flag silently do nothing in the
    other configuration, and "no watermark backend" is the default.

    Watermark only. Tracked-mirror state is untouched: re-baselining
    ``_drt_synced_keys`` makes rows other systems wrote into deletion
    candidates on the next mirror pass (#686), which has to be an explicit
    request via ``drt state reset --tracked-mirror``.

    ``dry_run``: skips the actual delete/reset calls — ``--dry-run`` is
    documented as "preview without writing data," and a stored watermark is
    data. Without this guard, ``--full-refresh --dry-run`` silently
    destroyed the real watermark despite the flag's contract (caught in
    review before merge, #876). Still prints what *would* be cleared, so a
    dry run stays informative rather than pretending ``--full-refresh``
    wasn't passed.
    """
    project = Path(".")
    incremental = [s for s in syncs if s.sync.mode == "incremental"]

    if not dry_run:
        for sync in incremental:
            storage = get_watermark_storage(sync, project)
            if storage is not None:
                storage.delete(sync.name)
            # Also the fallback copy — see the docstring.
            state_mgr.reset(sync.name)

    if incremental and not json_mode and not quiet:
        names = ", ".join(s.name for s in incremental)
        if dry_run:
            console.print(
                f"[yellow]--full-refresh (dry-run): would clear watermark for "
                f"{names} — re-reading from the start. Not cleared.[/yellow]"
            )
        else:
            console.print(
                f"[yellow]--full-refresh: watermark cleared for {names} — "
                "re-reading from the start.[/yellow]"
            )


@app.command()
def run(
    select: list[str] = typer.Option(
        None,
        "--select",
        "-s",
        help=(
            "Select syncs: name or glob (users_*), tag:<pattern>, "
            "destination:<type>, state:modified/state:new, "
            'or "*" / "all". Repeat to union.'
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
    failed_only: bool = typer.Option(
        False,
        "--failed",
        help=(
            "Re-run only syncs whose last recorded status was not success "
            "(intersects with --select/--exclude). Never-run syncs are not included."
        ),
    ),
    limit: int = typer.Option(
        None,
        "--limit",
        help=(
            "Extract at most N rows per sync — a sampled run for safe first sends. "
            "Watermarks do not advance; refused for mirror/replace syncs."
        ),
    ),
    vars_raw: str = typer.Option(
        None,
        "--vars",
        help=(
            "Override project vars for this run, e.g. --vars 'lookback_days: 1, "
            "tag: crm'. Takes precedence over DRT_VAR_* and drt_project.yml vars:."
        ),
    ),
    fail_fast: bool = typer.Option(
        False,
        "--fail-fast",
        help=(
            "Stop scheduling syncs after the first failure; in-flight syncs finish, "
            "remaining ones are reported as skipped."
        ),
    ),
    threads: int = typer.Option(1, "--threads", "-t", help="Parallel execution threads."),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Preview without writing data; sync.backfill lists bounds without querying rows.",
    ),
    verbose: bool = typer.Option(False, "--verbose", help="Show row-level error details."),
    quiet: bool = typer.Option(
        False,
        "--quiet",
        "-q",
        help="Suppress output except errors. Wins over --verbose.",
    ),
    output: str = typer.Option("text", "--output", "-o", help="Output format: text or json."),
    profile_name: str = typer.Option(
        None, "--profile", "-p", help="Override profile (default: drt_project.yml or DRT_PROFILE)."
    ),
    manifest_path: Path | None = typer.Option(
        None,
        "--manifest-path",
        help="dbt manifest for contract.source: dbt (default: target/manifest.json).",
    ),
    log_format: LogFormat = typer.Option(
        LogFormat.TEXT,
        "--log-format",
        help=(
            "Log format: 'text' (default) or 'json' (structured JSON Lines,"
            " separate from --output json)."
        ),
    ),
    cursor_value: str = typer.Option(
        None,
        "--cursor-value",
        help=(
            "Override the cursor/watermark for legacy/ad-hoc one-bound recovery "
            "(refused for sync.backfill)."
        ),
    ),
    backfill_start: str = typer.Option(
        None,
        "--backfill-start",
        help=(
            "Start the windows of a sync.backfill here instead of at the stored "
            "checkpoint or the configured start: an integer for a numeric backfill, "
            "an ISO-8601 timestamp for a timestamp one. A start below the checkpoint "
            "is a bounded replay and never moves the checkpoint back. Needs exactly "
            "one selected sync, which must declare sync.backfill."
        ),
    ),
    backfill_end: str = typer.Option(
        None,
        "--backfill-end",
        help=(
            "Exclusive upper bound for the windows of a sync.backfill, replacing the "
            "configured or automatic ceiling. Same format and constraints as "
            "--backfill-start."
        ),
    ),
    full_refresh: bool = typer.Option(
        False,
        "--full-refresh",
        help=(
            "Clear the stored watermark first, so this run re-reads everything "
            "and then persists a fresh watermark. Does NOT reset tracked-mirror "
            "state — use `drt state reset --tracked-mirror` for that."
        ),
    ),
    force_guards: bool = typer.Option(
        False,
        "--force-guards",
        help=(
            "Proceed when a run-time max_deletes/max_delete_pct guard trips; "
            "record the override in run results and history."
        ),
    ),
    diff: bool = typer.Option(
        False,
        "--diff",
        help=(
            "When combined with --dry-run, show record-level diff (added/"
            "updated/deleted) for queryable destinations or a sample of "
            "records to send for non-queryable destinations."
        ),
    ),
    diff_limit: int = typer.Option(
        20,
        "--diff-limit",
        help="Maximum number of records to show per diff category (default 20).",
    ),
    diff_fields: str | None = typer.Option(
        None,
        "--diff-fields",
        help=(
            "Comma-separated fields to display in the diff; upsert key columns are "
            "always included. Comparison still uses all columns."
        ),
    ),
    target_path: Path = typer.Option(
        Path("target/drt"),
        "--target-path",
        help=(
            "Directory to write run_results.json into (#778). Defaults to "
            "target/drt, not dbt's own target/, so a co-located `dbt run && "
            "drt run` (docs/guides/using-with-dbt.md) doesn't clobber dbt's "
            "own target/run_results.json. Written independent of --output "
            "for every invocation that resolves a sync list, including "
            "no-op runs (nothing selected/changed/failed) -- not written "
            "for preflight failures (bad project/profile/vars) before "
            "syncs are known."
        ),
    ),
) -> None:
    """Run sync(s) defined in the project.

    Without --select, runs all syncs sequentially (existing behaviour).
    --select accepts a sync name or glob, tag:<pattern>, destination:<type>,
    or "*" / "all"; repeat --select to union, --exclude to subtract (#771).
    Use --threads N for parallel execution.
    Use --dry-run --diff to preview record-level changes (#413).

    Examples:
      drt run
      drt run --select post_users
      drt run --select 'users_*' --exclude users_backfill
      drt run --select tag:crm --select tag:ads --threads 4
      drt run --select destination:hubspot
      drt run --select state:modified --state ci-baseline/manifest.json --dry-run --diff
      drt run --failed
      drt run --dry-run --diff
    """
    # #778 review: clear any prior invocation's artifact up front. A
    # preflight failure (this check, a missing project/profile, malformed
    # --vars) never reaches the try/finally below that writes a fresh one
    # (by design -- syncs aren't known yet, see _write_run_results), so a
    # stale successful artifact from a previous run in a reused workspace
    # would otherwise sit there to be silently re-uploaded by a CI job's
    # `if: always()` step as if it were this (failed) invocation's result.
    try:
        (target_path / "run_results.json").unlink(missing_ok=True)
    except OSError:
        pass

    if diff and not dry_run:
        print_error("--diff requires --dry-run")
        raise typer.Exit(1)
    if diff_fields is not None and not diff:
        print_error("--diff-fields requires --diff")
        raise typer.Exit(1)
    parsed_diff_fields: list[str] | None = None
    if diff_fields is not None:
        from drt.engine.diff import normalize_diff_fields

        try:
            parsed_diff_fields = normalize_diff_fields(diff_fields)
        except ValueError as e:
            print_error(str(e))
            raise typer.Exit(1) from e
    from concurrent.futures import Future, ThreadPoolExecutor, as_completed

    from pydantic import ValidationError

    from drt.config.credentials import load_profile
    from drt.config.parser import format_validation_error, load_project, load_syncs
    from drt.state.factory import StateBundle, build_state_bundle

    if log_format is LogFormat.JSON:
        _configure_json_logging()

    json_mode = output == "json"

    try:
        project = load_project(Path("."))
    except FileNotFoundError as e:
        print_error(str(e))
        raise typer.Exit(1)
    except ValidationError as e:
        print_error(format_validation_error(e))
        raise typer.Exit(1)
    except ValueError as e:
        print_error(str(e))
        raise typer.Exit(1)

    resolved = resolve_profile_name(profile_name, project.profile)
    try:
        profile = load_profile(resolved)
    except (FileNotFoundError, KeyError, ValueError) as e:
        print_error(str(e))
        raise typer.Exit(1)

    # Project vars (#783): `vars:` block < DRT_VAR_* < --vars. Resolved once and
    # used for both the YAML side (load_syncs) and model SQL (via _RunContext).
    from drt.config.vars import VarError, parse_cli_vars, resolve_vars, suspicious_vars

    try:
        cli_vars = parse_cli_vars(vars_raw) if vars_raw else None
        project_vars = resolve_vars(project.vars, cli_vars)
    except (VarError, ValueError) as e:
        print_error(str(e))
        raise typer.Exit(1)

    # Var values interpolate into SQL text (#783) — surface injection-shaped
    # ones rather than blocking: they're project config, and a WHERE fragment or
    # an apostrophe in a label is legitimate.
    if (odd := suspicious_vars(project_vars)) and not json_mode and not quiet:
        console.print(
            f"[yellow]Warning: var(s) {', '.join(odd)} contain SQL metacharacters "
            "(quote/semicolon/comment) and interpolate into SQL text — check quoting.[/yellow]"
        )

    try:
        if manifest_path is None:
            syncs = load_syncs(Path("."), vars=project_vars)
        else:
            syncs = load_syncs(Path("."), vars=project_vars, manifest_path=manifest_path)
    except ValidationError as e:
        print_error(format_validation_error(e))
        raise typer.Exit(1)
    except (VarError, ValueError) as e:
        print_error(str(e))
        raise typer.Exit(1)

    # #778: hoisted here, before any exit path below (including the no-op
    # "nothing to run" exits), and wrapped in try/finally so *every* one of
    # them writes a run_results.json -- previously only the final
    # normal-completion path did, so e.g. `--failed` with a clean prior run
    # or `--select state:modified` with no changes left no artifact at all
    # (Codex review). Preflight failures above this point (bad
    # project/profile/vars) are deliberately excluded -- syncs aren't known
    # yet, mirroring dbt's own run_results.json, which isn't written until
    # compilation resolves a node list.
    run_id = new_run_id()
    invocation_started_at = datetime.now(timezone.utc).isoformat()
    t_total = time.monotonic()
    json_results: list[dict[str, object]] = []
    succeeded = 0
    failed = 0
    skipped = 0
    total_duration: float | None = None
    # #778 review: disambiguates a legitimate zero-result no-op (exit 0,
    # nothing selected/changed/failed to retry) from a *rejected* invocation
    # (bad --limit/--full-refresh combination, unmatched selector) that also
    # never attempts a sync -- both would otherwise write byte-identical
    # empty-results artifacts.
    exit_code = 0
    run_hook_failure: dict[str, object] | None = None
    run_hook_outcomes: dict[str, list[dict[str, object]]] = {}
    range_override = backfill_start is not None or backfill_end is not None

    try:
        if not syncs:
            if range_override:
                _validate_backfill_range_flags(
                    [],
                    backfill_start,
                    backfill_end,
                    cursor_value=cursor_value,
                    full_refresh=full_refresh,
                    limit=limit,
                )
            if not json_mode:
                console.print("[dim]No syncs found in syncs/. Add .yml files to get started.[/dim]")
            raise typer.Exit()

        try:
            if state is not None:
                from drt.cli._state_selection import load_state_diff

                state_diff = load_state_diff(state, syncs, Path("."))
                syncs = select_syncs(syncs, select, exclude, state_diff=state_diff)
            else:
                syncs = select_syncs(syncs, select, exclude)
        except SelectionError as e:
            print_error(str(e))
            raise typer.Exit(1)
        selection_was_empty = not syncs
        state_only_selection_was_empty = selection_was_empty and is_state_only_select(select)

        # --failed needs state before the AI gate because it supplies the
        # previous run status used to narrow that selection. Ordinary runs
        # initialize state only after the fail-closed gate below.
        state_bundle: StateBundle | None = None
        if failed_only:
            failed_state_bundle = build_state_bundle(project, Path("."))
            state_bundle = failed_state_bundle

        # --failed (#773): sync-level re-run of the previous invocation's
        # failures. Applied after --select/--exclude (intersection semantics).
        # A clean previous state exits 0 — recovery loops shouldn't page when
        # there is nothing to recover. (Record-level replay is `drt retry`.)
        if failed_only:

            def _last_run_failed(sync_cfg: SyncConfig) -> bool:
                prev = failed_state_bundle.state.get_last_sync(sync_cfg.name)
                return prev is not None and prev.status != "success"

            syncs = [s for s in syncs if _last_run_failed(s)]
            if syncs and not json_mode and not quiet:
                console.print(
                    f"[dim]--failed: re-running {len(syncs)} sync(s): "
                    f"{', '.join(s.name for s in syncs)}[/dim]"
                )

        if threads > 1 and any(
            selected.sync.ai is not None and selected.sync.ai.mode == "batch" for selected in syncs
        ):
            print_error(
                "sync.ai mode: batch refuses `drt run --threads > 1`; provider batches "
                "must have one sync in flight at a time."
            )
            raise typer.Exit(1)

        from drt.ai import ensure_ai_execution_allowed

        try:
            for selected_sync in syncs:
                ensure_ai_execution_allowed(
                    selected_sync,
                    dry_run=dry_run,
                    entrypoint="run",
                    execution_enabled=not dry_run,
                )
        except ValueError as e:
            print_error(str(e))
            raise typer.Exit(1) from e

        if state_bundle is None:
            state_bundle = build_state_bundle(project, Path("."))
        assert state_bundle is not None

        # Range safety is evaluated against the final selection, after every
        # selector, exclusion and --failed intersection, but before any healthy
        # zero-selection exit. The mutual exclusions live inside this helper and
        # deliberately fire even when the final selection is empty or ambiguous.
        if range_override:
            _validate_backfill_range_flags(
                syncs,
                backfill_start,
                backfill_end,
                cursor_value=cursor_value,
                full_refresh=full_refresh,
                limit=limit,
            )

        if not syncs:
            if state_only_selection_was_empty:
                # Nothing changed relative to the baseline — the normal, healthy
                # outcome for a CI job on a PR that touched no sync definitions,
                # not an error the way a dud tag:/bare-name selector would be.
                if not json_mode:
                    console.print(
                        "[dim]No syncs changed relative to the baseline — nothing to run.[/dim]"
                    )
                raise typer.Exit()
            if failed_only and not selection_was_empty:
                if json_mode:
                    print(
                        json.dumps(
                            {
                                "syncs": [],
                                "succeeded": 0,
                                "failed": 0,
                                "note": "nothing_failed",
                            },
                            indent=2,
                        )
                    )
                else:
                    console.print(
                        "[green]Nothing failed in the previous run — nothing to re-run.[/green]"
                    )
                raise typer.Exit(0)
            print_error("Selection matched no syncs (after --exclude).")
            raise typer.Exit(1)

        # Hook conflicts and connector eligibility are invocation properties:
        # validate project source hooks once, and sync/backfill/destination
        # rules only for the final selection after every selector and --failed.
        from drt.config.hooks import ensure_hook_configuration
        from drt.engine.sync import ensure_sync_hooks_allowed

        try:
            # The entry-point gate must run before --full-refresh can clear a
            # watermark, and before source/destination setup or worker
            # submission. Keep this at invocation scope so a rejected run is
            # side-effect free even when --full-refresh was requested.
            for sync in syncs:
                ensure_sync_hooks_allowed(
                    sync,
                    allow_hooks=True,
                    entry_point="drt run",
                    project=project,
                    source_type=getattr(profile, "type", ""),
                    full_refresh=full_refresh,
                    allow_project_run_hooks=True,
                )
            ensure_hook_configuration(
                project,
                syncs,
                source_type=getattr(profile, "type", ""),
                allow_project_run_hooks=True,
            )
        except ValueError as e:
            print_error(str(e))
            raise typer.Exit(1)

        # --limit (#774): sampled run guards. A sampled mirror would DELETE the
        # destination rows the sample skipped; a sampled replace would truncate
        # a full table down to N rows. Refuse both outright.
        if limit is not None:
            if limit < 1:
                print_error("--limit must be a positive integer.")
                raise typer.Exit(1)
            guarded = [s.name for s in syncs if s.sync.mode in ("mirror", "replace")]
            if guarded:
                print_error(
                    "--limit is not allowed for mode=mirror/replace syncs "
                    f"(a sample would delete or replace real rows): {', '.join(guarded)}"
                )
                raise typer.Exit(1)
            backfills = [s.name for s in syncs if s.sync.backfill is not None]
            if backfills:
                print_error(
                    "--limit is not allowed with sync.backfill because a sampled window "
                    f"cannot be checkpointed as complete: {', '.join(backfills)}"
                )
                raise typer.Exit(1)
            if not json_mode and not quiet:
                console.print(
                    f"[yellow]--limit {limit}: sampled run — watermarks will not advance.[/yellow]"
                )

        if full_refresh and cursor_value is not None:
            # One says "start from nothing", the other "start from here". Silently
            # picking a winner would make a backfill look like it worked.
            print_error("--full-refresh and --cursor-value are mutually exclusive.")
            raise typer.Exit(1)

        backfills = [s.name for s in syncs if s.sync.backfill is not None]
        if full_refresh and backfills:
            print_error("--full-refresh is not allowed with sync.backfill: " + ", ".join(backfills))
            raise typer.Exit(1)
        if cursor_value is not None and backfills:
            print_error(
                "--cursor-value is not allowed with sync.backfill; use --backfill-start and "
                "--backfill-end to override the range: " + ", ".join(backfills)
            )
            raise typer.Exit(1)
        if dry_run and diff and backfills:
            print_error(
                "--dry-run --diff is not supported with sync.backfill; the safe preview "
                "lists window bounds only and never queries source rows or the destination: "
                + ", ".join(backfills)
            )
            raise typer.Exit(1)

        if cursor_value is not None:
            incremental = [s for s in syncs if s.sync.mode == "incremental"]
            if not incremental:
                print_error(
                    "--cursor-value is only valid for incremental syncs,"
                    " but no selected syncs are incremental."
                )
                raise typer.Exit(1)
            non_incremental = [s for s in syncs if s.sync.mode != "incremental"]
            if non_incremental and not json_mode:
                console.print(
                    f"[yellow]Warning: --cursor-value will be ignored for non-incremental "
                    f"syncs: {', '.join(s.name for s in non_incremental)}[/yellow]"
                )

        source = get_source(profile)
        run_hooks_completed = False
        run_query_tags: dict[str, str] | None = None
        if project.query_tagging.enabled:
            run_query_tags = {
                "app": "drt",
                **project.query_tagging.extra,
                "run_id": run_id,
            }

        # Project hooks form the invocation barrier. No watermark reset or
        # sync submission happens until on_run_start completes. The graceful
        # shutdown handlers are installed later, so SIGTERM would otherwise
        # kill the process without cancelling the hook's job.
        previous_sigterm = signal.signal(signal.SIGTERM, _interrupt_on_sigterm)
        try:
            start_outcomes = run_project_hook(
                source,
                profile,
                project.on_run_start,
                phase="on_run_start",
                run_id=run_id,
                rows_synced=0,
                status="running",
                project_variables=project.vars,
                query_tags=run_query_tags,
                dry_run=dry_run,
            )
            if start_outcomes:
                run_hook_outcomes["on_run_start"] = [
                    outcome.to_safe_dict() for outcome in start_outcomes
                ]
        except Exception as e:
            run_hook_failure = _run_hook_failure_metadata("on_run_start", e)
            outcome = getattr(e, "outcome", None)
            to_safe_dict = getattr(outcome, "to_safe_dict", None)
            if callable(to_safe_dict):
                run_hook_outcomes["on_run_start"] = [to_safe_dict()]
            if not json_mode:
                print_error(str(e))
            # No sync may be submitted after a failed invocation barrier. Keep
            # flowing through reporting so JSON stdout and run_results.json are
            # complete before the non-zero exit is raised.
            syncs = []
        except _Terminated:
            raise typer.Exit(_exit_code_for_signal(signal.SIGTERM)) from None
        finally:
            signal.signal(signal.SIGTERM, previous_sigterm)
        if run_hook_failure is None:
            run_hooks_completed = True

        received_signal: dict[str, int | None] = {"sig": None}
        force_timer: dict[str, threading.Timer | None] = {"t": None}
        invocation_completed = False
        # Everything after a completed on_run_start stays inside this try, so
        # on_run_end also runs when setup or execution below raises.
        try:
            if full_refresh:
                _reset_watermarks_for(
                    syncs,
                    state_bundle.state,
                    json_mode=json_mode,
                    quiet=quiet,
                    dry_run=dry_run,
                )

            history_cfg = project.history
            history_mgr = state_bundle.history if history_cfg.enabled else None

            def _skipped_entry(sync_cfg: SyncConfig) -> dict[str, object]:
                # --fail-fast (#775): "didn't run" is distinct from "ran and failed".
                return {
                    "name": sync_cfg.name,
                    "status": "skipped",
                    "reason": "fail_fast",
                    "rows_extracted": 0,
                    "rows_synced": 0,
                    "rows_failed": 0,
                    "duration_seconds": 0.0,
                    "dry_run": dry_run,
                }

            # Cooperative graceful shutdown for SIGTERM/SIGINT (#279).
            # Signals are delivered to the main thread by Python; the engine checks
            # stop_event between batches so the current batch always finishes cleanly,
            # state is persisted, and then we exit. A 30s watchdog forces _exit if
            # the current batch hangs (e.g. an unresponsive destination).
            stop_event = threading.Event()

            def _on_signal(signum: int, _frame: Any) -> None:
                if received_signal["sig"] is not None:
                    return  # idempotent — second signal is a no-op
                received_signal["sig"] = signum
                stop_event.set()
                if not json_mode and not quiet:
                    console.print(
                        f"\n[yellow]Graceful shutdown requested "
                        f"({signal.Signals(signum).name}). "
                        f"Finishing current batch — force-exit in 30s.[/yellow]"
                    )
                # Watchdog: if shutdown takes > 30s, hard-exit.
                timer = threading.Timer(30.0, _force_exit, args=(signum,))
                timer.daemon = True
                timer.start()
                force_timer["t"] = timer

            signal.signal(signal.SIGINT, _on_signal)
            if hasattr(signal, "SIGTERM"):
                signal.signal(signal.SIGTERM, _on_signal)

            ctx = _RunContext(
                source=source,
                state_mgr=state_bundle.state,
                history_mgr=history_mgr,
                dlq_store=state_bundle.dlq,
                history_retention_days=history_cfg.retention_days,
                json_mode=json_mode,
                dry_run=dry_run,
                verbose=verbose,
                quiet=quiet,
                log_json=log_format is LogFormat.JSON,
                cursor_value=cursor_value,
                backfill_start=backfill_start,
                backfill_end=backfill_end,
                stop_event=stop_event,
                full_refresh=full_refresh,
                compute_diff=diff,
                diff_limit=diff_limit,
                diff_fields=parsed_diff_fields,
                extract_limit=limit,
                vars=project_vars,
                project_vars=project.vars,
                query_tagging=project.query_tagging,
                run_id=run_id,
                idempotency_ledger=state_bundle.ledger,
                ai_cache=state_bundle.ai_cache,
                ai_batch=state_bundle.ai_batch,
                audit_trail=state_bundle.audit_trail,
                audit_fields=project.state.audit_trail.fields,
                audit_retain_days=project.state.audit_trail.retain_days or 30,
                force_guards=force_guards,
                allow_hooks=True,
                hook_entry_point="drt run",
                allow_project_run_hooks=True,
                allow_ai_execution=True,
                ai_entry_point="run",
                allow_backfill_execution=True,
                project=project,
            )

            # Execute syncs — parallel if threads > 1, sequential otherwise
            if threads > 1 and len(syncs) > 1:
                if not json_mode and not quiet:
                    console.print(f"[dim]Running {len(syncs)} syncs with {threads} threads[/dim]\n")
                with ThreadPoolExecutor(max_workers=threads) as pool:
                    futures = {pool.submit(_run_one, s, ctx, profile): s for s in syncs}
                    reaped: set[Future[Any]] = set()
                    for future in as_completed(futures):
                        reaped.add(future)
                        name, entry, had_err = future.result()
                        json_results.append(entry)
                        if had_err:
                            failed += 1
                            if fail_fast:
                                # Stop scheduling, then STOP ITERATING as_completed().
                                #
                                # shutdown(cancel_futures=True) calls Future.cancel() on
                                # everything still queued, but a future cancelled that way
                                # never reaches as_completed()'s waiter — the waiter is only
                                # notified from set_running_or_notify_cancel(), which a worker
                                # calls when it *picks up* the item, and these items were pulled
                                # off the queue instead. Staying in the loop would block forever
                                # waiting for futures that can never be delivered.
                                pool.shutdown(wait=False, cancel_futures=True)
                                break
                        else:
                            succeeded += 1

                    # Reap what the loop above didn't: cancelled futures (never started —
                    # report them as skipped) and in-flight ones (let them drain; the
                    # with-block would wait for them regardless).
                    for future, sync in futures.items():
                        if future in reaped:
                            continue
                        if future.cancelled():
                            json_results.append(_skipped_entry(sync))
                            skipped += 1
                            continue
                        name, entry, had_err = future.result()
                        json_results.append(entry)
                        if had_err:
                            failed += 1
                        else:
                            succeeded += 1
            else:
                stop_scheduling = False
                for sync in syncs:
                    if stop_scheduling:
                        json_results.append(_skipped_entry(sync))
                        skipped += 1
                        continue
                    name, entry, had_err = _run_one(sync, ctx, profile)
                    json_results.append(entry)
                    if had_err:
                        failed += 1
                        if fail_fast:
                            stop_scheduling = True
                    else:
                        succeeded += 1

            invocation_completed = True
        finally:
            if run_hooks_completed:
                rows_synced, run_status = aggregate_run_hook_context(
                    json_results,
                    failed=failed if invocation_completed else failed + 1,
                    skipped=skipped,
                    interrupted=received_signal["sig"] is not None,
                )
                try:
                    end_outcomes = run_project_hook(
                        source,
                        profile,
                        project.on_run_end,
                        phase="on_run_end",
                        run_id=run_id,
                        rows_synced=rows_synced,
                        status=run_status,
                        project_variables=project.vars,
                        query_tags=run_query_tags,
                        dry_run=dry_run,
                    )
                    if end_outcomes:
                        run_hook_outcomes["on_run_end"] = [
                            outcome.to_safe_dict() for outcome in end_outcomes
                        ]
                except Exception as e:
                    # Per-sync state and history are already settled. A run-end
                    # failure affects only the invocation exit status.
                    run_hook_failure = _run_hook_failure_metadata("on_run_end", e)
                    outcome = getattr(e, "outcome", None)
                    to_safe_dict = getattr(outcome, "to_safe_dict", None)
                    if callable(to_safe_dict):
                        run_hook_outcomes["on_run_end"] = [to_safe_dict()]
                    if force_timer["t"] is not None:
                        force_timer["t"].cancel()
                    if not json_mode:
                        print_error(str(e))

        if skipped and not json_mode and not quiet:
            console.print(
                f"[yellow]--fail-fast: skipped {skipped} sync(s) after the first failure.[/yellow]"
            )

        total_duration = round(time.monotonic() - t_total, 2)

        # Summary report
        if not json_mode and not quiet and len(syncs) > 1:
            console.print(
                f"\n[bold]Summary:[/bold] {succeeded} succeeded, {failed} failed, "
                f"{total_duration}s total"
            )

        if not json_mode and not quiet:
            _print_watermark_summary(json_results)

        if json_mode:
            json_output: dict[str, object] = {
                "run_id": ctx.run_id,
                "syncs": json_results,
                "succeeded": succeeded,
                "failed": failed,
                "skipped": skipped,
                "total_duration_seconds": total_duration,
            }
            if run_hook_failure is not None:
                json_output["run_hook_failure"] = run_hook_failure
            if run_hook_outcomes:
                json_output["hooks"] = {
                    phase: [dict(outcome) for outcome in outcomes]
                    for phase, outcomes in run_hook_outcomes.items()
                }
            print(json.dumps(json_output, indent=2))

        # Graceful shutdown path (#279) takes precedence over the failure exit
        # code: even if some syncs reported failures before the signal arrived,
        # the operator's intent was "stop now", and the SIGTERM/SIGINT exit code
        # carries that information.
        if received_signal["sig"] is not None:
            if force_timer["t"] is not None:
                force_timer["t"].cancel()
            if not json_mode and not quiet:
                console.print(
                    f"[yellow]Stopped after {succeeded + failed} sync(s). State persisted.[/yellow]"
                )
            raise typer.Exit(_exit_code_for_signal(received_signal["sig"]))

        if failed > 0:
            raise typer.Exit(1)
        if run_hook_failure is not None:
            raise typer.Exit(1)
    except typer.Exit as exc:
        exit_code = exc.exit_code if exc.exit_code is not None else 0
        raise
    except BaseException:
        exit_code = 1
        raise
    finally:
        _write_run_results(
            target_path,
            run_id=run_id,
            started_at=invocation_started_at,
            results=[_sanitize_entry_for_artifact(e) for e in json_results],
            succeeded=succeeded,
            failed=failed,
            skipped=skipped,
            total_duration=(
                total_duration
                if total_duration is not None
                else round(time.monotonic() - t_total, 2)
            ),
            exit_code=exit_code,
            run_hook_failure=run_hook_failure,
            run_hook_outcomes=run_hook_outcomes,
        )
