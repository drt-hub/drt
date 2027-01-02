"""drt MCP Server — exposes drt operations as MCP tools.

Start with:
    uvx drt-core[mcp] mcp run          # from a drt project directory
    drt mcp run                         # if drt-core[mcp] is installed

Tools:
    drt_list_syncs      — list all sync definitions
    drt_run_sync        — run a specific sync (dry_run + compute_diff supported)
    drt_run_test        — run post-sync validation tests for a sync
    drt_get_status      — get last sync result for a sync
    drt_get_history     — get recent sync run history (v0.7+)
    drt_validate        — validate all sync YAML configs (per-file errors)
    drt_get_schema      — return JSON Schema for drt_project.yml / sync.yml
    drt_list_connectors — list available source and destination connectors
    drt_dlq             — inspect a sync's Dead Letter Queue (depth + records)
    drt_retry           — replay a sync's Dead Letter Queue (v0.7.9)
    drt_get_manifest    — machine-readable sync catalog + lineage (drt docs)
    drt_list_profiles   — list credential profiles (name + type, no secrets)
    drt_test_profile    — connectivity check for a credential profile
    drt_doctor          — environment diagnostics (mirrors `drt doctor` CLI)
    drt_state_show      — stored watermark + last-run state (#776)
    drt_state_reset     — reset watermark / run state / mirror keys (#776)
    drt_plan            — read-only change set for a sync + plan_id (#1220)
    drt_apply           — apply a fetched plan if the world still matches (#1220)

Business logic for each tool lives in ``drt/mcp/tools/`` (one module per
tool, independently testable without a running server); this module wires
each one up as a thin ``@mcp.tool()`` closure carrying the public
docstring/signature MCP clients see, plus the shared ``McpContext``
(``drt/mcp/_context.py``) that replaces the project/sync-config loading
that used to be duplicated inline in every closure.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from functools import wraps
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from drt.config.credentials import secrets_project_dir
from drt.mcp._context import _load_ctx
from drt.mcp.tools.apply import apply as _apply
from drt.mcp.tools.dlq import dlq as _dlq
from drt.mcp.tools.doctor import doctor as _doctor
from drt.mcp.tools.get_history import get_history as _get_history
from drt.mcp.tools.get_manifest import get_manifest as _get_manifest
from drt.mcp.tools.get_schema import get_schema as _get_schema
from drt.mcp.tools.get_status import get_status as _get_status
from drt.mcp.tools.list_connectors import list_connectors as _list_connectors
from drt.mcp.tools.list_profiles import list_profiles as _list_profiles
from drt.mcp.tools.list_syncs import list_syncs as _list_syncs
from drt.mcp.tools.plan import plan as _plan
from drt.mcp.tools.retry import retry as _retry
from drt.mcp.tools.run_sync import run_sync as _run_sync
from drt.mcp.tools.run_test import run_test as _run_test
from drt.mcp.tools.state import state_reset as _state_reset
from drt.mcp.tools.state import state_show as _state_show
from drt.mcp.tools.test_profile import test_profile as _test_profile
from drt.mcp.tools.validate import validate as _validate


def create_server(
    project_dir: Path | None = None,
    *,
    allow_hooks: bool = False,
    allow_ai_execution: bool = False,
) -> Any:
    """Create a configured MCP server.

    ``allow_hooks`` and ``allow_ai_execution`` are server-owner settings, not
    MCP tool arguments.  Both default to false so connecting a client cannot
    enable SQL hooks or paid provider calls by itself.
    """
    try:
        from fastmcp import FastMCP
    except ImportError as e:
        raise ImportError("MCP server requires: pip install drt-core[mcp]") from e

    ctx = _load_ctx(project_dir or Path("."))
    _project_dir = ctx.project_dir

    mcp: Any = FastMCP(
        "drt",
        instructions=(
            "drt is a Reverse ETL CLI tool. "
            "Use these tools to list, run, validate, and monitor data syncs "
            "from a data warehouse to external services. Sync configuration "
            "supports cursor or warehouse snapshot-diff incremental delivery, "
            "replace/mirror modes, and local, object-store, or warehouse state. "
            "To change data on a destination that can be read back, prefer "
            "drt_plan then drt_apply: show the human the change set and any "
            "tripped guards, and call drt_apply only after they approve "
            "(approved_by is required). Never use force_guards on your own."
        ),
    )

    def scoped_tool(*args: Any, **kwargs: Any) -> Callable[[Callable[..., Any]], Any]:
        """Register a tool whose whole operation uses this server's project secrets."""

        def register(fn: Callable[..., Any]) -> Any:
            if inspect.iscoroutinefunction(fn):

                @wraps(fn)
                async def async_scoped(*fn_args: Any, **fn_kwargs: Any) -> Any:
                    try:
                        with secrets_project_dir(_project_dir):
                            return await fn(*fn_args, **fn_kwargs)
                    except ValidationError as exc:
                        from drt.config.parser import format_validation_error

                        raise ValueError(format_validation_error(exc)) from None

                scoped = async_scoped
            else:

                @wraps(fn)
                def sync_scoped(*fn_args: Any, **fn_kwargs: Any) -> Any:
                    try:
                        with secrets_project_dir(_project_dir):
                            return fn(*fn_args, **fn_kwargs)
                    except ValidationError as exc:
                        from drt.config.parser import format_validation_error

                        raise ValueError(format_validation_error(exc)) from None

                scoped = sync_scoped
            return mcp.tool(*args, **kwargs)(scoped)

        return register

    # -----------------------------------------------------------------------
    # drt_list_syncs
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_list_syncs() -> list[dict[str, str]]:
        """List all sync definitions in the current drt project.

        Returns a list of sync summaries including name, description,
        model reference, and destination type.
        """
        return _list_syncs(ctx)

    # -----------------------------------------------------------------------
    # drt_run_sync
    # -----------------------------------------------------------------------

    @scoped_tool(annotations={"readOnlyHint": False, "destructiveHint": True})
    def drt_run_sync(
        sync_name: str,
        dry_run: bool = False,
        compute_diff: bool = False,
        diff_limit: int = 20,
        diff_fields: str | None = None,
        cursor_value: str | None = None,
        profile_name: str | None = None,
        manifest_path: str | None = None,
        full_refresh: bool = False,
        limit: int | None = None,
        vars: dict[str, Any] | None = None,
        force_guards: bool = False,
        approved_by: str | None = None,
        backfill_start: str | None = None,
        backfill_end: str | None = None,
    ) -> dict[str, Any]:
        """Run a specific drt sync.

        Args:
            sync_name: Name of the sync to run (from drt_list_syncs).
            dry_run: If True, preview without writing. For ``sync.backfill``
                this is a bounds-only window plan: it does not query source
                rows, write the destination, or checkpoint progress.
                A sync with ``sync.ai.lookups`` must use a read-only SQL source
                and realtime AI; this tool supports its normal run and dry-run
                paths, but not batch mode, ``drt plan``, or non-SQL sources.
                Each lookup is a static ``SELECT``/``WITH`` query executed once
                against the source, so dry-run still performs those reads.
            compute_diff: When True (requires ``dry_run=True``), compute a
                record-level diff (added / updated / deleted / unchanged)
                against the destination. Queryable destinations get a true
                diff; non-queryable destinations get a sample preview.
                Refused for ``sync.backfill`` because its preview is deliberately
                bounds-only and source-query-free.
                Missing fields keep write semantics: partial upserts preserve
                them, replace reports ``<default>``, and append-only writes
                report INSERT. Snapshot-diff mirror previews use the exact
                removed-key set without a destination delete scan.
                Mirrors ``drt run --dry-run --diff`` (v0.7.1+).
            diff_limit: Cap on records per diff category (default 20).
            diff_fields: Optional comma-separated positive list of fields to
                display in the diff. Upsert key columns are always included;
                comparison still uses every column.
            cursor_value: Override the legacy incremental watermark for
                one-bound recovery (mirrors ``drt run --cursor-value``,
                v0.6.2). Refused when ``sync.backfill`` is configured and
                ignored for non-incremental syncs.
            profile_name: Override the profile resolved from drt_project.yml /
                ``DRT_PROFILE`` (mirrors ``drt run --profile``).
            manifest_path: dbt manifest used by ``contract.source: dbt``;
                defaults to ``target/manifest.json`` in the project. MCP paths
                must be relative and resolve inside the project directory.
            full_refresh: Clear the stored watermark first, so this run
                re-reads everything and then persists a fresh watermark
                (mirrors ``drt run --full-refresh``, #776). Mutually exclusive
                with ``cursor_value``. Does **not** reset tracked-mirror
                state — use ``drt_state_reset(tracked_mirror=True)`` for that,
                and read its warning before doing so.
            limit: Extract at most N rows — a sampled run for safe first
                sends (mirrors ``drt run --limit``, #774). Watermarks do not
                advance, and neither does an ``incremental_strategy: diff``
                snapshot baseline; rejected for ``mode: mirror``/``replace``
                syncs, where a sample would delete or replace real rows.
            vars: Override project vars for this run, e.g.
                ``{"lookback_days": 1, "tag": "crm"}`` (mirrors
                ``drt run --vars``, already parsed — no string form needed
                here). Takes precedence over ``DRT_VAR_*`` and
                ``drt_project.yml``'s ``vars:``.
            force_guards: Proceed when a run-time delete guard trips and
                record the explicit override. Requires non-empty
                ``approved_by``.
            approved_by: Person who approved a forced guard override. Required
                when ``force_guards=True`` and recorded in the result.
            backfill_start: For a sync with ``sync.backfill`` only: start the
                windows here instead of at the durable checkpoint or the
                configured start (mirrors ``drt run --backfill-start``). An
                integer for a numeric backfill, an ISO-8601 timestamp for a
                timestamp one. A start below the checkpoint is a bounded
                replay; the checkpoint never moves backwards. Mutually
                exclusive with ``cursor_value``, ``full_refresh`` and ``limit``.
            backfill_end: Exclusive ceiling override for the same sync
                (mirrors ``drt run --backfill-end``); same format and
                exclusions as ``backfill_start``.

        Returns:
            Content-safe result summary with ``success``, ``failed``, and
            ``errors``. AI syncs may also include ``ai_rows``,
            ``ai_input_tokens_estimate``, ``rows_skipped_ai_filter`` (rows
            rejected by ``sync.ai.deliver_if``), and
            ``ai_rows_delivered_without_ai`` (rows accepted by a supported
            template destination after a row-level AI failure). A raised
            sync can still return a ``status: partial`` summary with the
            same delivery counters. When ``compute_diff=True``, the result
            includes a structured ``diff`` preview. Cache read/write
            failures are non-fatal and appear as bounded ``warnings``.
        """
        return _run_sync(
            ctx,
            sync_name,
            dry_run=dry_run,
            compute_diff=compute_diff,
            diff_limit=diff_limit,
            diff_fields=diff_fields,
            cursor_value=cursor_value,
            profile_name=profile_name,
            manifest_path=manifest_path,
            full_refresh=full_refresh,
            limit=limit,
            vars=vars,
            force_guards=force_guards,
            approved_by=approved_by,
            backfill_start=backfill_start,
            backfill_end=backfill_end,
            allow_hooks=allow_hooks,
            allow_ai_execution=allow_ai_execution,
        )

    @scoped_tool(annotations={"readOnlyHint": False, "destructiveHint": False})
    def drt_plan(
        sync_name: str,
        redact_keys: bool = False,
        cursor_value: str | None = None,
        profile_name: str | None = None,
        manifest_path: str | None = None,
        vars: dict[str, Any] | None = None,
        max_entries: int = 100,
    ) -> dict[str, Any]:
        """Compute what a sync would change, without writing anything.

        Read-only (mirrors ``drt plan``, #1216): the same complete, key-level
        change set a human would review, never row values. The full plan is
        stored on the server side and identified by the returned ``plan_id``;
        ``drt_apply`` can only apply a plan fetched here.

        Summarise the changes for the human (for example, what the deletes
        are) and let them decide. Do not call ``drt_apply`` on your own
        initiative.

        Args:
            sync_name: Name of the sync to plan (from drt_list_syncs).
            redact_keys: Hash key values in the plan instead of showing them
                (mirrors ``drt plan --redact-keys``). ``sync.mask`` columns are
                always hashed.
            cursor_value: Override the incremental watermark, as for
                ``drt_run_sync``; pass the same value to ``drt_apply``.
            profile_name: Override the profile (mirrors ``drt plan --profile``).
            manifest_path: dbt manifest used by ``contract.source: dbt``;
                defaults to ``target/manifest.json`` in the project. MCP paths
                must be relative and resolve inside the project directory.
            vars: Override project vars, already parsed (mirrors ``--vars``).
            max_entries: How many changed keys to return (0-1000, default 100);
                ``entries_total`` and ``entries_truncated`` say what was cut.
                The summary counts always cover everything.

        Returns:
            ``plan_id``, ``summary`` (create/insert/update/replace/delete),
            ``guards`` (configured limits and any that tripped), the first
            ``entries``, and a ``next_step``. A sync that cannot be planned
            returns ``available: false`` with the reason.
        """
        return _plan(
            ctx,
            sync_name,
            redact_keys=redact_keys,
            cursor_value=cursor_value,
            profile_name=profile_name,
            manifest_path=manifest_path,
            vars=vars,
            max_entries=max_entries,
        )

    @scoped_tool(annotations={"readOnlyHint": False, "destructiveHint": True})
    def drt_apply(
        plan_id: str,
        approved_by: str,
        max_age: str = "24h",
        allow_drift_pct: float = 0.0,
        force_guards: bool = False,
        cursor_value: str | None = None,
        profile_name: str | None = None,
        manifest_path: str | None = None,
        vars: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Apply a plan from ``drt_plan``, only if the world still matches.

        **This writes to the destination. Only call it after a human has
        reviewed the plan and approved it**, and put it behind your client's
        approval prompt. It recomputes the plan first (mirrors ``drt apply``,
        #1217) and refuses, writing nothing, when the plan drifted, was edited,
        is older than ``max_age``, was made in another environment, or was
        already applied. A plan is single-use. MCP has no exact-replay or
        payload-decryption path; generated-AI plans are refused and cannot
        bypass the CLI exact-apply partial-review gate.

        Args:
            plan_id: The id ``drt_plan`` returned. Plans not fetched with
                ``drt_plan`` on this project cannot be applied.
            approved_by: Mandatory. The person who approved this apply; recorded
                with the run (``run_results.json`` and the plan's claim).
            max_age: Refuse a plan older than this (``30m``, ``24h``, ``7d``).
            allow_drift_pct: Proceed if at most this percent of the planned
                entries drifted (default 0 refuses any difference).
            force_guards: Apply even though a ``sync.guards`` limit tripped;
                recorded in the run results. Leave False unless the human
                explicitly accepted the tripped guard.
            cursor_value: The cursor override the plan was made with, if any.
            profile_name: Override the profile (mirrors ``drt apply --profile``).
            manifest_path: dbt manifest used by ``contract.source: dbt``;
                must match the path used to create the plan and resolve inside
                the project directory.
            vars: Override project vars, already parsed (mirrors ``--vars``).

        Returns:
            ``applied`` plus, when written, ``run_id`` and a ``result``; when
            refused, ``applied: false`` and the reason in ``error``.
        """
        return _apply(
            ctx,
            plan_id,
            approved_by,
            max_age=max_age,
            allow_drift_pct=allow_drift_pct,
            force_guards=force_guards,
            cursor_value=cursor_value,
            profile_name=profile_name,
            manifest_path=manifest_path,
            vars=vars,
            allow_hooks=allow_hooks,
        )

    # -----------------------------------------------------------------------
    # drt_run_test
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_run_test(
        sync_name: str | None = None,
        unit: bool = False,
        dry_run: bool = False,
        fail_fast: bool = False,
        store_failures: bool = False,
        store_failures_limit: int = 10,
    ) -> dict[str, Any]:
        """Run post-sync validation tests for one or all syncs.

        Mirrors the `drt test` CLI: for each sync with `tests:` defined,
        executes the test queries against the destination and reports
        per-test pass/fail.

        Args:
            sync_name: Restrict to one sync. If omitted, runs tests for
                every sync that has tests defined.
            unit: Run top-level `unit_tests` instead of top-level `tests` (#780) —
                fixture rows through the transform pipeline, zero
                credentials, zero network. No destination is touched, so a
                sync with `destination.lookups` configured reports a failed
                test rather than running (no fake lookup table yet).
                Mutually exclusive with `dry_run`/`store_failures`.
            dry_run: Preview which tests would run without connecting to the
                destination or executing queries (mirrors `drt test
                --dry-run`). Each `tests` entry becomes
                {name, dry_run: true, severity} and the response carries
                `dry_run: true`.
            fail_fast: Stop after the first sync with a failing test;
                remaining syncs are appended with {skipped: true,
                reason: "fail_fast"} rather than run (mirrors `drt test
                --fail-fast`).
            store_failures: Write up to `store_failures_limit` failing rows
                per failed test to `.drt/test_failures/<sync>/<test>.jsonl`
                (sync.mask applied before write; mirrors `drt test
                --store-failures`). A stored entry's `failures_stored` field
                carries the written `path` and `count` — reading the file
                itself requires separate filesystem access to the project
                directory, which this tool does not provide.
            store_failures_limit: Max rows written per failed test when
                `store_failures` is set (default 10).

        Returns:
            Dict with `status` ("passed" | "failed" | "no_tests" | "no_syncs"),
            and `results` — a list of per-sync result objects.

            When `unit` is false, each `tests` entry reports
            {name, passed, severity}; completed checks add
            `value_category: "runtime"` instead of the runtime value.
            Execution failures carry an error category and count, not
            exception text. Severity is "warn" | "error" (#779); a
            "warn" failure is reported here but never flips the top-level
            `status` to "failed". A sync may also carry `skipped` + `reason`
            when its destination type isn't queryable.

            When `unit` is true, each `tests` entry is instead
            {name, passed, mismatches} when passed or
            {name, passed, mismatch_count} when failed. Record values in
            mismatch text are not returned. There is no `severity` tier and
            no `skipped` state for unit tests.
        """
        return _run_test(
            ctx,
            sync_name,
            unit=unit,
            dry_run=dry_run,
            fail_fast=fail_fast,
            store_failures=store_failures,
            store_failures_limit=store_failures_limit,
        )

    # -----------------------------------------------------------------------
    # drt_get_status
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_get_status(
        sync_name: str | None = None, check: bool = False, allow_empty: bool = False
    ) -> dict[str, Any]:
        """Get the last sync run result(s), or judge their freshness.

        Args:
            sync_name: Name of a specific sync. If omitted, returns all syncs.
            check: Instead of the last run, return the freshness verdict of every
                sync that configures ``alerts.on_stale`` (same as
                ``drt status --check``): ``ok`` plus one entry per sync with
                ``state`` (fresh / stale / never_run / clock_skew), ``severity``, age and
                limit. ``ok`` is false when nothing is monitored.
            allow_empty: With ``check``, treat "no sync configures ``alerts.on_stale``"
                as ``ok`` (for rolling the watchdog out).

        Returns:
            Dict of sync_name → last run status (last_run_at, records_synced,
            status, redacted last_cursor_value, has_cursor, and an error
            category); with ``check``, the freshness verdict.
        """
        return _get_status(ctx, sync_name, check, allow_empty)

    # -----------------------------------------------------------------------
    # drt_state_show / drt_state_reset (#776)
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_state_show(sync_name: str | None = None) -> dict[str, Any]:
        """Show drt's stored state for a sync (watermark + last run).

        Project state may be local, GCS/S3-backed, or warehouse-backed through
        a Postgres, Snowflake, Databricks, or BigQuery connection profile.

        Args:
            sync_name: Sync to inspect. If omitted, returns all syncs.

        Returns:
            The last run time, status and row count. The stored watermark is
            intentionally represented as ``null`` in this untrusted view.
        """
        return _state_show(ctx, sync_name)

    @scoped_tool()
    def drt_state_reset(
        sync_name: str,
        watermark: bool = False,
        runs: bool = False,
        tracked_mirror: bool = False,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Reset one sync's durable state. At least one level is required.

        The levels are separate on purpose and none is implied by another.

        Args:
            sync_name: Sync whose state to reset.
            watermark: Clear the stored watermark, so the next run re-reads
                everything. This is the equivalent of `drt run --full-refresh`.
            runs: Clear recorded run state (last status, row count, and the
                fallback cursor used when no watermark backend is configured).
            tracked_mirror: Re-baseline the destination's `_drt_synced_keys`.
                **Destructive in a non-obvious way**: afterwards, rows written
                by other systems count as drt's own and become deletion
                candidates on the next mirror pass. Ask for this only when
                that is intended.
            dry_run: Report what would be reset without changing anything.

        Returns:
            Which levels were reset, or an error if none was requested.
        """
        return _state_reset(ctx, sync_name, watermark, runs, tracked_mirror, dry_run)

    # -----------------------------------------------------------------------
    # drt_get_history
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_get_history(
        sync_name: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        """Get past sync execution entries (newest first).

        Each entry corresponds to one ``drt run`` invocation against a sync.
        Use this to answer questions like "did the daily user_sync run last
        night and how many rows were transferred?".

        Args:
            sync_name: Restrict to one sync. If omitted, all syncs are merged
                and re-sorted by start time.
            limit: Maximum number of entries to return (default 20).

        Returns:
            Dict with ``entries`` list, each entry containing sync_name,
            started_at, completed_at, duration_seconds, status, records_synced,
            records_failed, categorized errors (truncated), and a redacted
            cursor_value_used. Runs applied from a reviewed plan also carry
            ``plan_id`` and
            ``approved_by``; runs that tripped or forced a change guard carry
            ``guards``.
        """
        return _get_history(ctx, sync_name, limit)

    # -----------------------------------------------------------------------
    # drt_validate
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_validate(
        check_connection: bool = False,
        strict: bool = False,
        manifest_path: str | None = None,
        select: list[str] | None = None,
        exclude: list[str] | None = None,
    ) -> dict[str, Any]:
        """Validate all sync YAML configs in the current project.

        Args:
            check_connection: Also test connectivity to SQL destinations
                and every other destination implementing the optional
                ConnectionTestable capability. Adds a 'connection_tests'
                dict keyed by sync name; unsupported destinations are marked
                skipped rather than failed.
            strict: Treat hardcoded-secret warnings as validation errors —
                a sync with a warning moves from 'valid' into 'errors' and
                its messages appear there instead of in 'warnings'.
            manifest_path: dbt manifest used by ``contract.source: dbt``;
                defaults to ``target/manifest.json`` in the project. MCP paths
                must be relative and resolve inside the project directory.
            select: Optional sync selectors (name/glob, tag, or destination),
                unioned with the same grammar as the CLI.
            exclude: Optional sync selectors to subtract after selection.

        Returns:
            Dict with 'valid' list of sync names, 'errors' dict of
            sync_name → list of error messages for invalid configs, and
            'warnings' dict of sync_name → list of hardcoded-secret warning
            messages (present only when there are any). Also
            'idempotency_warnings' dict of sync_name → list of messages for
            a set `destination.native_idempotency_key` with no wiring on
            that destination type yet (present only when there are any;
            never promoted to 'errors' by strict — a missed opportunity,
            not a security issue). With check_connection, also
            'connection_tests' keyed by sync name, each a dict with
            success/error/skipped.
        """
        return _validate(
            ctx,
            check_connection=check_connection,
            strict=strict,
            manifest_path=manifest_path,
            select=select,
            exclude=exclude,
        )

    # -----------------------------------------------------------------------
    # drt_get_schema
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_get_schema(schema_type: str = "sync") -> dict[str, Any]:
        """Return the JSON Schema for drt configuration files.

        The sync schema reflects installed connector plugins that registered
        a YAML-usable destination type before this call.

        Args:
            schema_type: "sync" for sync YAML schema, "project" for
                         drt_project.yml schema.

        Returns:
            JSON Schema as a dict.
        """
        return _get_schema(schema_type)

    # -----------------------------------------------------------------------
    # drt_list_connectors
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_list_connectors() -> dict[str, list[dict[str, str]]]:
        """List drt-core's built-in source and destination connector inventory.

        Installed entry-point connectors are loaded and usable by normal MCP
        sync parsing, but this inventory remains the built-in installation
        catalog. Use CLI ``drt plugins list --format json`` to inspect plugin
        package/version/load status and failures; there is no plugin-status MCP
        tool.

        Returns:
            Dict with 'sources' and 'destinations' lists, each containing
            connector name, type key, and install extras (if any).
        """
        return _list_connectors()

    # -----------------------------------------------------------------------
    # drt_dlq
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_dlq(sync_name: str | None = None, limit: int = 20) -> dict[str, Any]:
        """Inspect a sync's Dead Letter Queue — records that failed to load and
        are persisted for replay (``sync.dlq.enabled: true``, v0.7.9).

        Args:
            sync_name: Restrict to one sync. If omitted, returns queue depth for
                every sync that has a non-empty DLQ.
            limit: Max queued records to return for a single sync (default 20).

        Returns:
            Without ``sync_name``: ``{"depths": {sync_name: depth, ...}}``.
            With ``sync_name``: the queue ``depth`` plus up to ``limit`` records
            (each with the failed payload, error_message, http_status, timestamp,
            attempts) and a ``truncated`` flag.
        """
        return _dlq(ctx, sync_name, limit)

    # -----------------------------------------------------------------------
    # drt_retry
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_retry(
        sync_name: str,
        limit: int | None = None,
        dry_run: bool = False,
        clear: bool = False,
    ) -> dict[str, Any]:
        """Replay records from a sync's Dead Letter Queue (mirrors ``drt retry``).

        Re-sends queued records (stored post-mapping, so they replay verbatim),
        drops the ones that now succeed, and writes the rest back with a bumped
        attempt count.
        Refuses ``sync.mode: replace``: rerun the sync instead.

        Args:
            sync_name: Sync whose DLQ to replay.
            limit: Only retry the oldest N queued records (default: all).
            dry_run: Report what would be retried without sending anything.
            clear: Discard the queue without replaying (records are lost).

        Returns:
            A summary with ``status``
            ("empty" | "cleared" | "dry_run" | "ok" | "failed") and, for a
            real run, ``succeeded`` / ``still_failing`` / ``remaining_depth``
            counts. A failed staged finalize also includes ``error``.
        """
        return _retry(ctx, sync_name, limit=limit, dry_run=dry_run, clear=clear)

    # -----------------------------------------------------------------------
    # drt_get_manifest
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_get_manifest(
        include_state: bool = False,
        full_labels: bool = False,
        history_depth: int = 10,
        manifest_path: str | None = None,
    ) -> dict[str, Any]:
        """Return the drt docs manifest — the machine-readable sync catalog and
        lineage graph (the ``--format json`` artifact of ``drt docs generate``).

        This is the structured view of the whole project: every sync, its source
        model and destination, the source→sync→destination edges, and each
        sync's declared column facts (``fields`` — renames + masks, schema v2).

        Args:
            include_state: Also embed what is machine-local: each sync's
                last-run state (status, records synced, timestamps), recent
                run history (``runs``), and DLQ depth.
            full_labels: Keep verbatim connection details (endpoints, senders,
                buckets) in destination labels and include personal-data fields
                such as ``owner_email`` and run-history ``approved_by``. Runtime
                error and cursor values remain redacted in this MCP view.
                Defaults to the same docs-safe output as the CLI (#696/#698),
                mirroring ``drt docs generate --full-labels`` for labels only.
            history_depth: Recent runs per sync to embed when *include_state*
                (newest first; 0 disables). Mirrors ``--history-depth``.
            manifest_path: dbt manifest used by ``contract.source: dbt``;
                defaults to ``target/manifest.json`` in the project. MCP paths
                must be relative and resolve inside the project directory.

        Returns:
            The manifest as a JSON-serializable dict (schema-versioned).
        """
        return _get_manifest(
            ctx,
            include_state=include_state,
            full_labels=full_labels,
            history_depth=history_depth,
            manifest_path=manifest_path,
        )

    # -----------------------------------------------------------------------
    # drt_list_profiles
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_list_profiles() -> dict[str, Any]:
        """List credential profiles from ``~/.drt/profiles.yml`` (v0.7.9).

        Read-only and secret-free — returns only each profile's name and source
        type, never credential values.

        Returns:
            ``{"profiles": [{"name": ..., "type": ...}, ...]}``.
        """
        return _list_profiles()

    # -----------------------------------------------------------------------
    # drt_test_profile
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_test_profile(name: str) -> dict[str, Any]:
        """Check connectivity for a credential profile (mirrors ``drt profile test``).

        Runs the profile's source ``test_connection`` — a lightweight diagnostic
        that complements ``drt_doctor``.

        Args:
            name: Profile name (from drt_list_profiles).

        Returns:
            ``{"name": ..., "type": ..., "ok": bool}`` and, on failure, an
            ``error`` message.
        """
        return _test_profile(name, project_dir=_project_dir)

    # -----------------------------------------------------------------------
    # drt_doctor
    # -----------------------------------------------------------------------

    @scoped_tool()
    def drt_doctor() -> dict[str, Any]:
        """Run environment diagnostics — the MCP equivalent of ``drt doctor``.

        Mirrors the CLI ``drt doctor`` (v0.7.0+) but returns a structured
        report instead of a console table. Useful for "why won't this drt
        project run?" before reading any code — catches missing env vars,
        malformed profile, uninstalled extras, etc.

        Returns:
            ``{"passed": bool, "checks": [{"category", "name", "ok",
            "message"}, ...]}`` where ``passed`` is False if any required
            check failed (project file / profile / Python version).
        """
        return _doctor()

    return mcp


def run(*, allow_hooks: bool = False, allow_ai_execution: bool = False) -> None:
    """Entry point for `drt mcp run` with server-owner execution settings."""
    server = create_server(allow_hooks=allow_hooks, allow_ai_execution=allow_ai_execution)
    server.run()
