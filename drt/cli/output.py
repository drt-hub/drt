"""Centralized Rich output for the drt CLI.

All console output goes through this module — never call console.print()
directly from engine, config, or source/destination code.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from rich.console import Console
from rich.markup import escape
from rich.table import Table
from rich.text import Text

if TYPE_CHECKING:
    from drt.config.models import SyncConfig
    from drt.config.profiles import ProfileConfigLike
    from drt.destinations.base import SyncResult
    from drt.destinations.row_errors import RowError
    from drt.state.manager import SyncState

console = Console()

_AI_ARTIFACT_METADATA_KEYS = frozenset(
    {
        "status",
        "delivery",
        "artifact_path",
        "provider_calls",
        "generation",
        "budget",
        "input",
        "row_count",
        "digest",
        "order_by",
        "snapshot_key",
        "materialized",
        "group_by",
        "groups",
        "rows",
        "input_tokens_estimate",
        "output_tokens_reserved",
    }
)


def safe_ai_artifact_metadata(metadata: object) -> dict[str, object] | None:
    """Keep AI reporting content-free at every user-facing boundary."""
    if not isinstance(metadata, dict):
        return None
    return {str(key): value for key, value in metadata.items() if key in _AI_ARTIFACT_METADATA_KEYS}


# ---------------------------------------------------------------------------
# init
# ---------------------------------------------------------------------------


def print_init_success(paths: list[str]) -> None:
    console.print()
    console.print("[bold green]✓ drt project initialized[/bold green]")
    for p in paths:
        console.print(f"  [dim]Created[/dim] {p}")
    console.print()
    console.print("Next steps:")
    console.print("  1. Edit [bold]drt_project.yml[/bold] — set your profile credentials")
    console.print("  2. Edit [bold]syncs/example_sync.yml[/bold] — define your first sync")
    console.print("  3. Run: [bold]drt validate[/bold]\t\t[dim](check config)[/dim]")
    console.print("  4. Run: [bold]drt run --dry-run[/bold]\t[dim](preview without writing)[/dim]")
    console.print("  5. Run: [bold]drt run[/bold]\t\t[dim](execute)[/dim]")
    console.print()
    console.print("Docs: https://github.com/drt-hub/drt#quickstart")
    console.print()


# ---------------------------------------------------------------------------
# run
# ---------------------------------------------------------------------------


def print_sync_start(sync_name: str, dry_run: bool) -> None:
    tag = " [dim](dry-run)[/dim]" if dry_run else ""
    console.print(f"\n[bold]→ {sync_name}[/bold]{tag}")


def print_ai_preview(result: object, output: str) -> None:
    """Render AI preview values locally; prompts and source rows are omitted."""
    from drt.engine.ai_preview import AiPreviewResult

    if not isinstance(result, AiPreviewResult):
        raise TypeError("invalid AI preview result")
    payload = {
        "sync": result.sync_name,
        "rows": [
            {"row": index, "ai": value} for index, value in enumerate(result.outputs, start=1)
        ],
        "input_tokens_estimate": result.input_tokens_estimate,
        "max_output_tokens": result.max_output_tokens,
        "note": (
            "--rows caps model calls and rows read from the returned result. The source query "
            "still runs as in drt run (a warehouse may scan and bill the full query), and "
            "destination lookups are read as in drt run."
        ),
    }
    if output == "json":
        console.print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
        return

    console.print(
        f"AI preview for [bold]{result.sync_name}[/bold] "
        "[dim](realtime; no destination/state/history/DLQ writes)[/dim]"
    )
    console.print(
        f"  Rows: {len(result.outputs)}   "
        f"Input token estimate: {result.input_tokens_estimate}   "
        f"Max output tokens: {result.max_output_tokens}"
    )
    console.print(
        "  [yellow]Note: --rows caps model calls and rows read from the returned result; "
        "the source query still runs as in drt run (a warehouse may scan and bill the "
        "full query), and destination lookups are read as in drt run.[/yellow]"
    )
    table = Table(show_header=True, header_style="bold", box=None, padding=(0, 2))
    table.add_column("row")
    table.add_column("row.ai")
    for index, value in enumerate(result.outputs, start=1):
        table.add_row(str(index), json.dumps(value, ensure_ascii=False, sort_keys=True))
    console.print(table)


def print_ai_compare(result: object, output: str) -> None:
    """Render only aggregate prompt-comparison counts."""
    from drt.engine.ai_compare import AiCompareResult

    if not isinstance(result, AiCompareResult):
        raise TypeError("invalid AI compare result")
    versions = [
        {
            "version": version.name,
            "total": version.total,
            "correct": version.correct,
            "incorrect": version.incorrect,
            "by_expected": {
                bucket.expected: {
                    "total": bucket.total,
                    "correct": bucket.correct,
                    "incorrect": bucket.incorrect,
                }
                for bucket in version.by_expected
            },
        }
        for version in result.versions
    ]
    payload = {"sync": result.sync_name, "versions": versions}
    if output == "json":
        console.print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
        return

    console.print(f"AI compare for [bold]{result.sync_name}[/bold] [dim](realtime)[/dim]")
    for version in result.versions:
        console.print(
            f"  Version [bold]{version.name}[/bold]: "
            f"total={version.total} correct={version.correct} incorrect={version.incorrect}"
        )
        table = Table(show_header=True, header_style="bold", box=None, padding=(0, 2))
        table.add_column("expected")
        table.add_column("total", justify="right")
        table.add_column("correct", justify="right")
        table.add_column("incorrect", justify="right")
        for bucket in version.by_expected:
            table.add_row(
                bucket.expected,
                str(bucket.total),
                str(bucket.correct),
                str(bucket.incorrect),
            )
        console.print(table)


def print_dry_run_summary(
    sync: SyncConfig,
    profile: ProfileConfigLike,
    rows: int,
    destination: object | None = None,
    *,
    ai_rows: int = 0,
    ai_input_tokens_estimate: int = 0,
    ai_rows_skipped_unchanged: int = 0,
    ai_rows_delivered_without_ai: int = 0,
    ai_prompt_source: dict[str, object] | None = None,
    ai_prompt_previews: list[str] | None = None,
    ai_narrative: dict[str, object] | None = None,
    ai_group_summary: dict[str, object] | None = None,
) -> None:
    """Print a summary of what would be synced during a dry run.

    Args:
        sync: Sync configuration.
        profile: Source profile configuration.
        rows: Number of rows that would be synced from source.
        destination: Destination instance (optional, used for row count in replace mode).
    """
    from drt.engine.resolver import parse_ref

    source_desc = profile.describe()
    model_name = parse_ref(sync.model)
    if model_name:
        # bigquery (project.dataset.table)
        source_desc = source_desc.replace(")", f".{model_name})")

    console.print("Dry run summary:")
    console.print(f"  Source: {source_desc}")
    console.print(f"  Destination: {sync.destination.describe()}")
    console.print(f"  Rows to sync: {rows}")
    console.print(f"  Sync mode: {sync.sync.mode}")
    if sync.sync.ai is not None:
        console.print(f"  AI prompts rendered: {ai_rows}")
        console.print(f"  AI input token estimate: {ai_input_tokens_estimate}")
        if sync.sync.ai.skip_unchanged:
            console.print(f"  AI cache: {ai_rows_skipped_unchanged} hits, {ai_rows} misses")
        if ai_rows_delivered_without_ai:
            console.print(f"  AI rows delivered without AI: {ai_rows_delivered_without_ai}")
        if ai_prompt_source is not None:
            kind = "file" if ai_prompt_source.get("kind") == "file" else "inline"
            console.print(f"  AI prompt_source: {kind}")
            if kind == "file":
                console.print(f"  AI prompt_file: {ai_prompt_source.get('path')}")
                console.print(f"  AI prompt_file_bytes: {ai_prompt_source.get('byte_size')}")
                console.print(f"  AI prompt_file_sha256: {ai_prompt_source.get('sha256')}")
            context_blocks = ai_prompt_source.get("context", [])
            for block in context_blocks if isinstance(context_blocks, list) else []:
                if isinstance(block, dict):
                    console.print(
                        "  AI context: "
                        f"{block.get('name')} ({block.get('kind')}, "
                        f"{block.get('byte_size')} bytes, {block.get('sha256')})"
                    )
        console.print(
            "  AI dry-run note: sync results are computed from a second source extraction; "
            "guards are enforced again at execution."
        )
        for preview in ai_prompt_previews or []:
            console.print(f"  AI prompt preview: {preview}", markup=False)
        if ai_narrative is not None:
            console.print(f"  AI narrative snapshot rows: {ai_narrative.get('row_count')}")
            console.print(f"  AI narrative snapshot digest: {ai_narrative.get('digest')}")
            console.print("  AI narrative generation: unavailable (snapshot/plan only)")
        _print_ai_artifact_metadata("AI group summary", ai_group_summary)
    if sync.sync.mode == "replace":
        console.print(
            "  [yellow]⚠ replace mode will TRUNCATE the destination table"
            " before inserting rows[/yellow]"
        )
        # Show row count diff if destination is provided
        if destination is not None:
            _print_row_count_diff(sync, destination, rows)


def print_backfill_window_preview(result: SyncResult) -> None:
    """Render a bounds-only, source-query-free ADR 0021 window plan."""
    summary = result.backfill or {}
    console.print("Backfill window plan (read-only; no source query or destination write):")
    console.print(f"  Effective start: {summary.get('effective_start')}")
    console.print(f"  Exclusive ceiling: {summary.get('ceiling')}")
    console.print(f"  Window size: {summary.get('window')}")
    console.print(f"  Windows planned: {summary.get('windows_planned', 0)}")
    for window in result.windows:
        console.print(
            f"  [{window['index']}] [{window['low']}, {window['high']})",
            markup=False,
        )


def _print_row_count_diff(sync: SyncConfig, destination: object, new_rows: int) -> None:
    """Print current vs new row count for replace mode.

    Args:
        sync: Sync configuration.
        destination: Destination instance.
        new_rows: Number of new rows from source.
    """
    from drt.destinations.sql_utils import get_row_count_for_destination

    try:
        current_rows = get_row_count_for_destination(destination, sync.destination)
        if current_rows is not None:
            diff = new_rows - current_rows
            diff_str = f"{diff:+d}" if diff != 0 else "0"
            if diff > 0:
                diff_color = "green"
            elif diff < 0:
                diff_color = "red"
            else:
                diff_color = "dim"
            console.print(
                f"  Current destination rows: {current_rows} "
                f"→ New: {new_rows} "
                f"([{diff_color}]{diff_str}[/{diff_color}])"
            )
    except Exception as e:
        # Silently skip row count if unable to connect (not a blocking error)
        console.print(f"  [dim](Could not retrieve current row count: {type(e).__name__})[/dim]")


def print_sync_result(sync_name: str, result: SyncResult, elapsed: float) -> None:
    if result.failed == 0:
        status = "[green]✓[/green]"
    elif result.success > 0:
        status = "[yellow]⚠[/yellow]"
    else:
        status = "[red]✗[/red]"

    if result.rows_extracted == 0 and result.failed == 0:
        console.print(f"  {status} 0 rows [dim](no rows)[/dim]  [dim]({elapsed:.1f}s)[/dim]")
        _print_ai_artifact_metadata("AI narrative", getattr(result, "ai_narrative", None))
        _print_ai_artifact_metadata("AI group summary", getattr(result, "ai_group_summary", None))
        for warning in getattr(result, "warnings", []):
            console.print(f"  [yellow]⚠ {escape(warning)}[/yellow]")
        return

    console.print(
        f"  {status} {result.success} synced"
        + (f", {result.failed} failed" if result.failed else "")
        + (
            f", {result.skipped} skipped"
            + (f" ({result.skipped_no_match} no match)" if result.skipped_no_match else "")
            if result.skipped
            else ""
        )
        + (
            f", {result.kept_values} properties kept (non-empty)"
            if getattr(result, "kept_values", 0)
            else ""
        )
        + (
            f", {result.ai_rows_delivered_without_ai} delivered without AI"
            if getattr(result, "ai_rows_delivered_without_ai", 0)
            else ""
        )
        + f"  [dim]({elapsed:.1f}s)[/dim]"
    )
    if getattr(result, "skipped_ai_filter", 0):
        console.print(f"  AI deliver_if skipped: {result.skipped_ai_filter}")
    _print_ai_artifact_metadata("AI narrative", getattr(result, "ai_narrative", None))
    _print_ai_artifact_metadata("AI group summary", getattr(result, "ai_group_summary", None))
    for err in result.errors[:5]:
        console.print(f"  [red]  • {escape(err)}[/red]")
    for warning in getattr(result, "warnings", []):
        console.print(f"  [yellow]  ⚠ {escape(warning)}[/yellow]")
    if len(result.errors) > 5:
        console.print(f"  [red]  … and {len(result.errors) - 5} more errors[/red]")
    for statement in getattr(result, "ddl", []):
        console.print(f"  [dim]DDL executed:[/dim] {escape(statement)}")


def _print_ai_artifact_metadata(label: str, metadata: object) -> None:
    """Print safe AI artifact metadata without prompts or generated content."""
    safe_metadata = safe_ai_artifact_metadata(metadata)
    if safe_metadata is None:
        return
    status = safe_metadata.get("status")
    provider_calls = safe_metadata.get("provider_calls")
    details = f"status={status}, provider calls={provider_calls}"
    artifact_path = safe_metadata.get("artifact_path")
    if artifact_path is not None:
        details += f", artifact={artifact_path}"
    console.print(f"  {label}: {details}")


def print_ddl_preview(statements: list[str]) -> None:
    """Render managed-table DDL without Rich interpreting hostile identifiers."""
    for statement in statements:
        console.print(f"  DDL would run: {statement}", markup=False)


# ---------------------------------------------------------------------------
# list
# ---------------------------------------------------------------------------


def print_sync_table(syncs: list[SyncConfig]) -> None:
    if not syncs:
        console.print("[dim]No syncs found. Add .yml files to the syncs/ directory.[/dim]")
        return

    table = Table(show_header=True, header_style="bold", box=None, padding=(0, 2))
    table.add_column("name")
    table.add_column("model")
    table.add_column("destination")
    table.add_column("mode")
    table.add_column("description", style="dim")

    for sync in syncs:
        dest_label = (
            sync.destination.describe()
            if hasattr(sync.destination, "describe")
            else sync.destination.type
        )
        table.add_row(
            sync.name,
            sync.model,
            dest_label,
            sync.sync.mode,
            sync.description or "",
        )

    console.print(table)


# ---------------------------------------------------------------------------
# validate
# ---------------------------------------------------------------------------


def print_validation_ok(sync_name: str) -> None:
    console.print(f"[green]✓[/green] {sync_name}")


def print_validation_error(sync_name: str, errors: list[str]) -> None:
    console.print(f"[red]✗[/red] {sync_name}")
    for err in errors:
        console.print(f"  [red]• {escape(err)}[/red]")


def print_connection_test_result(
    sync_name: str,
    success: bool | None,
    error: str | None = None,
) -> None:
    if success is None:
        console.print("  [dim]⏭ connection test skipped (non-SQL)[/dim]")
    elif success:
        console.print("  [green]✓ connection ok[/green]")
    elif error:
        console.print(f"  [red]✗ connection failed: {error}[/red]")
    else:
        # SQL destination but no tester method
        console.print("  [red]✗ connection failed: test_connection method missing[/red]")


# ---------------------------------------------------------------------------
# test
# ---------------------------------------------------------------------------


def print_test_header(sync_name: str) -> None:
    console.print(f"\n[bold]{sync_name}[/bold]")


def print_test_result(
    test_name: str, passed: bool, message: str, *, severity: str = "error"
) -> None:
    """``severity`` (#779) distinguishes a warn-severity failure (yellow ⚠,
    reported but doesn't fail the run) from an error-severity one (red ✗).
    Defaults to "error" so any existing caller keeps today's marks unchanged.
    """
    if passed:
        mark = "[green]✓[/green]"
    elif severity == "warn":
        mark = "[yellow]⚠[/yellow]"
    else:
        mark = "[red]✗[/red]"
    console.print(f"  {mark} {test_name}: {message}")


def print_test_skip(sync_name: str, reason: str) -> None:
    console.print(f"  [dim]⏭ {sync_name}: {reason}[/dim]")


# ---------------------------------------------------------------------------
# status
# ---------------------------------------------------------------------------


def print_status_table(states: dict[str, SyncState]) -> None:
    if not states:
        console.print("[dim]No sync history found. Run `drt run` first.[/dim]")
        return

    table = Table(show_header=True, header_style="bold", box=None, padding=(0, 2))
    table.add_column("sync")
    table.add_column("status")
    table.add_column("records")
    table.add_column("last run")
    table.add_column("error", style="dim")

    for name, state in sorted(states.items()):
        status_text = {
            "success": "[green]success[/green]",
            "failed": "[red]failed[/red]",
            "partial": "[yellow]partial[/yellow]",
        }.get(state.status, state.status)

        table.add_row(
            name,
            Text.from_markup(status_text),
            str(state.records_synced),
            state.last_run_at[:19].replace("T", " "),  # trim microseconds
            state.error or "",
        )

    console.print(table)


# ---------------------------------------------------------------------------
# verbose row errors
# ---------------------------------------------------------------------------


def print_row_errors(row_errors: list[RowError]) -> None:
    """Print per-row error details (used with --verbose flag)."""
    for re in row_errors:
        http_part = f"HTTP {re.http_status} " if re.http_status is not None else ""
        console.print(
            f"  [dim]row {re.batch_index}:[/dim] [red]{http_part}{re.error_message[:120]}[/red]"
        )


def print_status_verbose(
    states: dict[str, SyncState],
    row_errors_by_sync: dict[str, list[RowError]],
) -> None:
    """Print status table followed by per-row error details for each sync."""
    if not states:
        console.print("[dim]No sync history found. Run `drt run` first.[/dim]")
        return

    for name, state in sorted(states.items()):
        status_icon = {
            "success": "[green]✓[/green]",
            "failed": "[red]✗[/red]",
            "partial": "[yellow]⚠[/yellow]",
        }.get(state.status, state.status)

        last_run = state.last_run_at[:19].replace("T", " ")
        console.print(
            f"{name}  last run: {last_run}  "
            f"{status_icon} {state.records_synced}"
            + (f"  [red]✗ {state.error}[/red]" if state.error else "")
        )

        row_errs = row_errors_by_sync.get(name, [])
        for re in row_errs:
            http_part = f"HTTP {re.http_status} " if re.http_status is not None else ""
            console.print(
                f"  [dim]row {re.batch_index}:[/dim] [red]{http_part}{re.error_message[:120]}[/red]"
            )


# ---------------------------------------------------------------------------
# errors
# ---------------------------------------------------------------------------


def print_error(message: str) -> None:
    # Escape Rich markup in the user-supplied message so square-bracket
    # fragments like ``drt-core[mcp]`` or ``[INFO]`` aren't consumed as
    # style tags and silently dropped from the rendered output.
    console.print(f"[bold red]Error:[/bold red] {escape(message)}")


# ---------------------------------------------------------------------------
# diff (#413)
# ---------------------------------------------------------------------------


def _format_row_keys(row: dict[str, object], max_chars: int = 80) -> str:
    """Render a record as ``key=value, ...`` with truncation."""
    parts = [f"{k}={_format_diff_value(v)}" for k, v in row.items()]
    rendered = ", ".join(parts)
    if len(rendered) > max_chars:
        rendered = rendered[: max_chars - 1] + "…"
    return rendered


def _format_diff_value(value: object) -> object:
    """Use SQL's spelling for NULL in the human-readable diff preview."""
    return "SQL NULL" if value is None else value


def _project_diff_row(row: dict[str, object], diff: object) -> dict[str, object]:
    """Return the display projection without changing the compared rows."""
    display_fields = getattr(diff, "display_fields", None)
    if display_fields is None:
        return row
    key_columns = list(getattr(diff, "resolved_key_columns", None) or [])
    requested = [*key_columns, *display_fields]
    projected: dict[str, object] = {}
    used: set[str] = set()
    for requested_column in requested:
        actual = next(
            (
                column
                for column in row
                if column == requested_column or column.casefold() == requested_column.casefold()
            ),
            None,
        )
        if actual is not None and actual.casefold() not in used:
            projected[actual] = row[actual]
            used.add(actual.casefold())
    return projected


def _display_changed_fields(
    old: dict[str, object], new: dict[str, object], diff: object, *, include_removed: bool = False
) -> dict[str, tuple[object, object]]:
    """Filter rendered field changes while retaining full-row comparison."""
    from drt.engine.diff import DiffResult

    changed = DiffResult.changed_fields(old, new, include_removed=include_removed)
    display_fields = getattr(diff, "display_fields", None)
    if display_fields is None:
        return changed
    selected = {field.casefold() for field in display_fields}
    return {column: values for column, values in changed.items() if column.casefold() in selected}


def _unselected_changed_count(
    old: dict[str, object], new: dict[str, object], diff: object, *, include_removed: bool = False
) -> int:
    """Count changed columns hidden by an active ``--diff-fields`` projection."""
    from drt.engine.diff import DiffResult

    display_fields = getattr(diff, "display_fields", None)
    if display_fields is None:
        return 0

    selected = {field.casefold() for field in display_fields}
    selected.update(
        field.casefold() for field in (getattr(diff, "resolved_key_columns", None) or [])
    )
    changed = DiffResult.changed_fields(old, new, include_removed=include_removed)
    return sum(column.casefold() not in selected for column in changed)


def _unselected_changed_text(count: int) -> str:
    noun = "field" if count == 1 else "fields"
    return f"{count} unselected {noun} changed"


def _diff_key_repr(old: dict[str, object], new: dict[str, object], diff: object) -> str:
    """Render all configured key columns when a projection is active."""
    key_columns = list(getattr(diff, "resolved_key_columns", None) or [])
    if getattr(diff, "display_fields", None) is None or not key_columns:
        key_columns = [next((column for column in new if column in old), "?")]
    parts: list[str] = []
    for key_column in key_columns:
        actual = next(
            (
                column
                for column in new
                if column == key_column or column.casefold() == key_column.casefold()
            ),
            key_column,
        )
        if actual in new:
            parts.append(f"{actual}={_format_diff_value(new[actual])}")
    return ", ".join(parts) or "(?)"


def print_diff_table(diff: object, sync_name: str) -> None:
    """Print a record-level diff produced by :func:`drt.engine.diff.compute_diff`.

    For queryable destinations: renders added / updated / replaced / inserted
    (with field-level changes where applicable) / deleted in colored sections.
    For non-queryable destinations: renders the sample of records with a clear
    "no comparison available" note.
    """
    from drt.engine.diff import DiffResult

    assert isinstance(diff, DiffResult)

    console.print(f"\n[bold]Diff preview — {sync_name}[/bold]")

    if not diff.supported:
        console.print(f"  [dim]{diff.fallback_reason}[/dim]")
        n_shown = len(diff.sample)
        n_total = diff.total_source_rows
        more = f" ({n_total - n_shown} more not shown)" if n_total > n_shown else ""
        console.print(
            f"  [bold]→ {n_total} record(s) would be sent.[/bold] Sample (first {n_shown}{more}):"
        )
        for row in diff.sample:
            console.print(f"    {_format_row_keys(_project_diff_row(row, diff))}")
        return

    n_added = len(diff.added)
    n_updated = len(diff.updated)
    n_replaced = len(diff.replaced)
    n_inserted = len(diff.inserted)
    n_deleted = len(diff.deleted)
    if diff.total_destination_rows is not None:
        destination_summary = f"destination rows: {diff.total_destination_rows}"
    elif diff.destination_keys_scanned:
        destination_summary = (
            "destination keys: scan unavailable (append-only mirror)"
            if diff.delete_preview_unavailable_reason is not None
            else "destination keys: scanned (append-only mirror)"
        )
    else:
        destination_summary = "destination rows: not read (append-only)"
    console.print(f"  [dim]source rows: {diff.total_source_rows} · {destination_summary}[/dim]")

    # Added
    if n_added:
        console.print(f"\n  [green]+ Added ({n_added}):[/green]")
        for row in diff.added:
            console.print(f"    [green]+[/green] {_format_row_keys(_project_diff_row(row, diff))}")
    else:
        console.print("\n  [dim]+ Added: none[/dim]")

    # Updated — show field-level changes
    if n_updated:
        console.print(f"\n  [yellow]~ Updated ({n_updated}):[/yellow]")
        for old, new in diff.updated:
            changed = _display_changed_fields(old, new, diff)
            unselected_changed_count = _unselected_changed_count(old, new, diff)
            key_repr = _diff_key_repr(old, new, diff)
            change_repr = ", ".join(
                f"{c}: {_format_diff_value(old_v)} → {_format_diff_value(new_v)}"
                for c, (old_v, new_v) in changed.items()
            )
            if unselected_changed_count:
                hidden_text = _unselected_changed_text(unselected_changed_count)
                change_repr = (
                    f"{change_repr}, ({hidden_text})" if change_repr else f"({hidden_text})"
                )
            if not change_repr:
                change_repr = "(other columns changed)"
            console.print(f"    [yellow]~[/yellow] {key_repr} — {change_repr}")
    else:
        console.print("\n  [dim]~ Updated: none[/dim]")

    # Replaced — replace mode rebuilds a matching row from the source record,
    # including resets for target fields the record omits.
    if n_replaced:
        console.print(f"\n  [yellow]~ REPLACE (full row) ({n_replaced}):[/yellow]")
        for old, new in diff.replaced:
            changed = _display_changed_fields(old, new, diff, include_removed=True)
            unselected_changed_count = _unselected_changed_count(
                old, new, diff, include_removed=True
            )
            key_repr = _diff_key_repr(old, new, diff)
            change_repr = ", ".join(
                f"{column}: {_format_diff_value(old_value)} → {_format_diff_value(new_value)}"
                for column, (old_value, new_value) in changed.items()
            )
            if unselected_changed_count:
                hidden_text = _unselected_changed_text(unselected_changed_count)
                change_repr = (
                    f"{change_repr}, ({hidden_text})" if change_repr else f"({hidden_text})"
                )
            if not change_repr:
                change_repr = "(other columns changed)"
            console.print(f"    [yellow]~[/yellow] {key_repr} — {change_repr}")

    # Inserted — append-only writes create a new physical row. Do not reuse
    # the upsert-oriented "Added" label: a duplicate key is still an INSERT.
    if n_inserted:
        console.print(f"\n  [green][+] INSERT (new row) ({n_inserted}):[/green]")
        for row in diff.inserted:
            console.print(
                f"    [green][+] INSERT (new row)[/green] "
                f"{_format_row_keys(_project_diff_row(row, diff))}"
            )

    # Deleted — populated for replace mode (rows lost to the table rebuild) and
    # for both mirror strategies (rows removed by explicit DELETE statements).
    # Those are very different blast radii, so label the mirror cases (#693); the
    # replace label is the pre-existing contract and stays as-is.
    #
    # The two mirror labels differ only in provenance: "mirror" came free from
    # drt's own state table, "mirror_scan" cost a read of the destination's key
    # set — the one strategy where previewing is not free, so the note is what
    # keeps that round trip from being invisible.
    if n_deleted:
        if diff.delete_reason in ("mirror", "mirror_scan"):
            suffix = (
                "key columns only, read from destination"
                if diff.delete_reason == "mirror_scan"
                else "key columns only"
            )
            console.print(
                f"\n  [red]- Deleted ({n_deleted}, mirror DELETE):[/red] [dim]({suffix})[/dim]"
            )
        else:
            console.print(f"\n  [red]- Deleted ({n_deleted}):[/red]")
        for row in diff.deleted:
            console.print(f"    [red]-[/red] {_format_row_keys(_project_diff_row(row, diff))}")
    elif diff.delete_preview_unavailable_reason is not None:
        from rich.markup import escape

        reason = escape(diff.delete_preview_unavailable_reason)
        console.print("\n  [yellow]- Deleted (mirror DELETE): preview unavailable[/yellow]")
        console.print(f"    [dim]{reason}[/dim]")
    elif diff.deleted == [] and any([n_added, n_updated, n_replaced, n_inserted]):
        # Don't always print "Deleted: none" — only when other change types
        # are present, to avoid noise on full-upsert mode where deleted
        # never applies.
        pass

    if diff.truncated:
        console.print(
            "\n  [dim]…some records omitted (limit reached). Use --diff-limit N to see more.[/dim]"
        )


def diff_to_dict(diff: object) -> dict[str, object]:
    """Serialise a DiffResult for ``--output json`` mode (and, via
    ``run.py``'s ``entry["diff"]``, the persisted run_results.json
    artifact, #778 -- which drops ``delete_preview_unavailable_reason``
    before writing, since unlike ``fallback_reason`` it can only ever be
    raw connector-exception text; see ``run.py``'s
    ``_sanitize_entry_for_artifact``)."""
    from drt.engine.diff import DiffResult

    assert isinstance(diff, DiffResult)

    if not diff.supported:
        return {
            "supported": False,
            "fallback_reason": diff.fallback_reason,
            "total_source_rows": diff.total_source_rows,
            "sample": [_project_diff_row(row, diff) for row in diff.sample],
            "truncated": diff.truncated,
        }

    return {
        "supported": True,
        "total_source_rows": diff.total_source_rows,
        "total_destination_rows": diff.total_destination_rows,
        "destination_keys_scanned": diff.destination_keys_scanned,
        "added": [_project_diff_row(row, diff) for row in diff.added],
        "updated": [
            {
                "old": _project_diff_row(old, diff),
                "new": _project_diff_row(new, diff),
                "changed_fields": list(_display_changed_fields(old, new, diff).keys()),
                "unselected_changed_count": _unselected_changed_count(old, new, diff),
            }
            for old, new in diff.updated
        ],
        "replaced": [
            {
                "old": _project_diff_row(old, diff),
                "new": _project_diff_row(new, diff),
                "changed_fields": list(
                    _display_changed_fields(old, new, diff, include_removed=True).keys()
                ),
                "unselected_changed_count": _unselected_changed_count(
                    old, new, diff, include_removed=True
                ),
            }
            for old, new in diff.replaced
        ],
        "inserted": [_project_diff_row(row, diff) for row in diff.inserted],
        "deleted": [_project_diff_row(row, diff) for row in diff.deleted],
        # Why those rows go away: "replace" (table rebuild) | "mirror" (explicit
        # DELETEs, tracked state) | "mirror_scan" (explicit DELETEs, established
        # by reading the destination's keys) | null. Additive — ``deleted`` keeps
        # its shape.
        "delete_reason": diff.delete_reason,
        # null means the delete read succeeded (including a genuine zero-row
        # result); a string means only the mirror DELETE portion is unknown.
        "delete_preview_unavailable_reason": diff.delete_preview_unavailable_reason,
        "truncated": diff.truncated,
    }
