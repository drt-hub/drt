"""Sync Engine — orchestrates extract → transform → load.

This module is the primary candidate for future Rust rewrite (PyO3).
Keep it pure: no I/O side effects beyond source/destination calls.
CLI owns all console output; engine only returns SyncResult.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import sys
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from functools import partial
from itertools import chain, islice
from pathlib import Path
from queue import Empty, Queue
from threading import Lock, Thread
from typing import Any, Literal

from jsonschema import Draft202012Validator

from drt._identifiers import new_run_id as new_correlation_id
from drt.ai import (
    AiClient,
    AiOutcome,
    AiRequest,
    BatchCapableAiClient,
    ensure_ai_execution_allowed,
    get_ai_client,
    redact_prompt_preview,
)
from drt.ai.providers.claude_code import claude_code_runtime_fingerprint
from drt.config.ai import validate_ai_on_failure_config
from drt.config.ai_prompt import (
    PromptFileInfo,
    context_descriptors,
    context_metadata,
    load_context_blocks,
    load_prompt_file,
)
from drt.config.base import QueryTaggingConfig
from drt.config.duration import parse_duration
from drt.config.hooks import (
    HookPhase,
    destination_hook_type_supported,
    ensure_sync_hook_capabilities,
    render_hook_sql,
    source_hook_type_supported,
)
from drt.config.models import LookupConfig, ProjectConfig, SyncConfig, SyncOptions
from drt.config.profiles import ProfileConfigLike
from drt.config.query_tags import build_query_tags, new_run_id, render_comment_header
from drt.config.sync_options import (
    ensure_ai_exact_replay_policy,
    ensure_ai_review_write_policy,
    validate_ai_compatibility,
    validate_ai_degraded_destination,
)
from drt.destinations.base import (
    Destination,
    ManagedDestinationTableCapable,
    MatchPolicyCapable,
    ModeCapable,
    OutcomeAwareFinalizer,
    PendingFlushCapable,
    StagedDestination,
    SyncResult,
    ensure_windowed_backfill_destination,
    is_sql_hook_destination,
    writes_disabled_reason,
)
from drt.destinations.lookup import (
    apply_lookups,
    build_lookup_map,
    detect_ambiguous_lookup_ordering,
)
from drt.destinations.rate_limiter import resolve_rate_limiter
from drt.destinations.row_errors import RowError
from drt.engine.ai_batch import (
    AiBatchExecution,
    AiBatchLifecycle,
    AiBatchOutputRow,
    PreparedAiBatchRow,
    batch_config_fingerprint,
    batch_delivery_scope,
    load_pending_batch,
)
from drt.engine.ai_lookups import (
    AiLookupMap,
    ai_lookup_values,
    append_ai_lookup_context,
    apply_ai_lookup_rows,
    load_ai_lookup_maps,
    lookup_descriptors,
    strip_ai_lookup_context,
)
from drt.engine.ai_output import apply_ai_output, ensure_ai_output_columns_available
from drt.engine.backfill import (
    BackfillBound,
    BackfillWindow,
    WindowCursorRangeError,
    apply_lag_then_clamp,
    canonical_window_upsert_key,
    canonicalize_bound,
    canonicalize_record_cursor,
    parse_cli_range,
    plan_windows,
    validate_window_row,
    validate_window_upsert_keys,
)
from drt.engine.backfill import (
    stringify_cursor_value as _stringify_cursor_value,
)
from drt.engine.backfill_extraction import snapshot_numeric_ceiling
from drt.engine.computed_fields import apply_computed_fields
from drt.engine.contract import (
    ai_output_column_types,
    check_contract,
    declared_destination_types,
    destination_column_types,
    drop_extra_columns,
)
from drt.engine.cursor import cursor_gt as _cursor_gt
from drt.engine.field_mappings import apply_field_mappings
from drt.engine.group_summary import (
    GroupSummaryError,
    materialize_group_summary_snapshot,
)
from drt.engine.group_summary_artifact import deliver_group_summary
from drt.engine.key_safety import backfill_key_safety_error
from drt.engine.masking import apply_mask
from drt.engine.metadata_columns import AiProvenance, apply_metadata_columns
from drt.engine.narrative import (
    MAX_NARRATIVE_SNAPSHOT_BYTES,
    NarrativeEngineError,
    NarrativeSnapshotError,
    build_narrative_request_plan,
    canonical_narrative_row_bytes,
    execute_narrative_request_plan,
    materialize_narrative_snapshot,
)
from drt.engine.narrative_artifact import read_narrative_artifact
from drt.engine.observer import (
    NullObserver,
    SyncObserver,
    WindowCheckpointObserver,
    is_window_checkpoint_capable,
)
from drt.engine.resolver import (
    is_sql_source_profile,
    resolve_model_ref,
    resolve_windowed_model_ref,
)
from drt.observability import build_status, get_tracer
from drt.observability.ai_spans import (
    capture_current_context,
    generation_span,
    mark_ai_provider_exception,
    sanitized_description,
    sanitized_exception,
    set_generation_error,
    set_generation_result,
)
from drt.observability.otel import (
    safe_start_as_current_span,
    safe_start_span,
    warn_observability,
)
from drt.sources.base import (
    HookExecutionStatement,
    HookStatementOutcome,
    IncrementalSource,
    SnapshotDiffSource,
    Source,
    SourceColumnMetadata,
    SqlHookExecutionError,
    is_sql_hook_capable,
    is_window_capable,
)
from drt.state.ai import AiCacheEntry, AiCacheStore, LocalAiCacheStore
from drt.state.ai_batch import AiBatchLeaseError, AiBatchStore, LocalAiBatchStore
from drt.state.audit_trail import AuditEntry, ComplianceAuditTrail, json_safe_audit_value
from drt.state.dlq import (
    DeadLetter,
    backfill_dead_letter_id,
    validate_keyless_backfill_identities,
)
from drt.state.history import HistoryEntry, HistoryStore
from drt.state.idempotency import (
    IdempotencyLedger,
    RenewingIdempotencyLedger,
    compute_idempotency_key,
    resolve_idempotency_key_template,
    successful_indices,
)
from drt.state.manager import LocalStateManager, StateStore
from drt.state.watermark import WatermarkStorage
from drt.templates.renderer import render_sandboxed_template

_INT_CURSOR_PATTERN = re.compile(r"-?\d+")

_BACKFILL_FAILURE_SUMMARY_FIELDS = (
    "requested_start",
    "effective_start",
    "ceiling",
    "window",
    "windows_planned",
    "windows_completed",
    "failed_window",
    "failed_window_bounds",
    "final_checkpoint",
    "ledger_bypassed",
)


def ensure_sync_hooks_allowed(
    sync: SyncConfig,
    *,
    allow_hooks: bool,
    entry_point: str,
    project: ProjectConfig | None = None,
    source_type: str | None = None,
    destination_type: str | None = None,
    full_refresh: bool = False,
    allow_project_run_hooks: bool = False,
) -> None:
    """Fail closed for hook phases this release does not execute."""
    has_project_hooks = project is not None and bool(project.on_run_start or project.on_run_end)
    has_pre_extract_hook = bool(sync.sync.hooks is not None and sync.sync.hooks.pre_extract)
    has_post_load_hook = bool(sync.sync.hooks is not None and sync.sync.hooks.post_load)
    if (
        sync.sync.ai is not None
        and sync.sync.ai.mode == "batch"
        and (sync.sync.hooks is not None or has_project_hooks)
    ):
        raise ValueError(
            "sync.ai mode: batch cannot be combined with sync.hooks or project run hooks; "
            "replaying a pending batch could repeat hook side effects."
        )
    if full_refresh and (has_project_hooks or has_pre_extract_hook):
        raise ValueError(
            f"--full-refresh is not allowed for sync {sync.name!r} when source hooks "
            "are configured; use `drt run` without `--full-refresh`; reset the "
            "watermark explicitly first if you need to."
        )
    if project is not None and not allow_project_run_hooks:
        for phase, statements in (
            ("on_run_start", project.on_run_start),
            ("on_run_end", project.on_run_end),
        ):
            if statements:
                raise ValueError(f"{phase} hooks are not executed yet.")
    if (
        project is not None
        and allow_project_run_hooks
        and (project.on_run_start or project.on_run_end)
        and source_type is not None
        and not source_hook_type_supported(source_type)
    ):
        raise ValueError(
            f"project run hooks are not supported for source connector {source_type!r}."
        )
    actual_destination_type = destination_type or sync.destination.type
    if has_post_load_hook and not destination_hook_type_supported(actual_destination_type):
        raise ValueError(f"post_load is not supported for {actual_destination_type} yet.")
    if sync.sync.hooks is not None and not allow_hooks:
        raise ValueError(f"sync.hooks are not supported through {entry_point} yet (ADR 0022 PR 4)")


_BACKFILL_FAILURE_WINDOW_FIELDS = (
    "index",
    "low",
    "high",
    "rows_extracted",
    "rows_synced",
    "rows_failed",
    "rows_skipped",
    "status",
    "checkpoint",
    "duration_seconds",
)


def _outcome_aware_run_complete(
    result: SyncResult,
    *,
    stream_consumed: bool,
    contract_failed: bool,
    allow_failed_rows: bool = False,
    allow_interrupted: bool = False,
) -> bool:
    """Return whether an outcome-aware destination may commit this run."""
    # Error metadata without a failed count still means delivery was not clean.
    failed = bool(result.errors or (result.failed and not allow_failed_rows))
    if not allow_failed_rows:
        failed = failed or bool(result.row_errors)
    return (
        stream_consumed
        and (allow_interrupted or not result.interrupted)
        and not failed
        and not contract_failed
    )


def _mirror_finalize_is_allowed(
    sync_options: SyncOptions,
    result: SyncResult,
    *,
    extract_limit: int | None,
    stream_consumed: bool,
    contract_failed: bool,
) -> bool:
    """Keep the mirror destructive boundary behind its legacy safety gate.

    Mirror finalization has always required a complete, unfiltered source
    snapshot.  ``commit_sync()`` must use the same rule as the old
    ``finalize_sync()`` path: a normal skipped outcome is not a load failure,
    but it still means the observed source key set is incomplete.
    """
    return (
        stream_consumed
        and not contract_failed
        and not result.interrupted
        and not sync_options._interrupted
        and extract_limit is None
        and result.failed == 0
        and result.skipped == 0
        and result.skipped_no_match == 0
    )


def _attach_backfill_failure_metadata(exc: BaseException, result: SyncResult) -> None:
    """Carry only bounds, counts, status, and correlation through a raise."""
    if result.backfill is None:
        return
    metadata: dict[str, Any] = {
        "sync_run_id": result.sync_run_id,
        "rows_extracted": result.rows_extracted,
        "rows_synced": result.success,
        "rows_failed": result.failed,
        "rows_skipped": result.skipped,
        "backfill": {
            key: result.backfill[key]
            for key in _BACKFILL_FAILURE_SUMMARY_FIELDS
            if key in result.backfill
        },
        "windows": [
            {key: window[key] for key in _BACKFILL_FAILURE_WINDOW_FIELDS if key in window}
            for window in result.windows
        ],
    }
    try:
        setattr(exc, "_drt_backfill_failure", metadata)
    except Exception:  # noqa: BLE001 — metadata must never replace the original failure
        pass


def backfill_failure_metadata(exc: BaseException) -> dict[str, Any] | None:
    """Return sanitized structured metadata attached to a raised backfill."""
    metadata = getattr(exc, "_drt_backfill_failure", None)
    return metadata if isinstance(metadata, dict) else None


def _attach_sync_failure_metadata(exc: BaseException, result: SyncResult) -> None:
    """Carry content-free cumulative counts across a raised sync failure."""
    metadata: dict[str, Any] = {
        "rows_extracted": result.rows_extracted,
        "rows_synced": result.success,
        "rows_failed": result.failed,
        "rows_skipped": result.skipped,
        "rows_skipped_ai_filter": result.skipped_ai_filter,
        "ai_rows_delivered_without_ai": result.ai_rows_delivered_without_ai,
        "sync_run_id": result.sync_run_id,
    }
    if result.warnings:
        metadata["warnings"] = list(result.warnings)
    if result.hook_outcomes:
        metadata["hook_outcomes"] = [dict(outcome) for outcome in result.hook_outcomes]
    try:
        setattr(exc, "_drt_sync_failure", metadata)
    except Exception:  # noqa: BLE001 — metadata must never replace the original failure
        pass


def sync_failure_metadata(exc: BaseException) -> dict[str, Any] | None:
    """Return content-free cumulative counts attached to a raised sync."""
    metadata = getattr(exc, "_drt_sync_failure", None)
    return metadata if isinstance(metadata, dict) else None


def _apply_watermark_lag(value: str, lag: str | int) -> str:
    """Return ``value`` shifted back by ``lag`` for the extraction predicate (#759).

    Integer cursors take an integer ``lag`` (units of the cursor); timestamp
    cursors take a duration string like ``"1 hour"`` (grammar shared with
    ``freshness.max_age``). The lagged timestamp is re-stringified with the
    same normalization as persisted watermarks (#475) so the rendered
    predicate stays format-compatible with stored/default values.
    """
    text = value.strip()
    if _INT_CURSOR_PATTERN.fullmatch(text):
        if not isinstance(lag, int):
            raise ValueError(
                f"watermark.lag {lag!r} cannot apply to numeric cursor {value!r}: "
                "numeric cursors take an integer lag (e.g. lag: 1000)."
            )
        return str(int(text) - lag)
    if isinstance(lag, int):
        raise ValueError(
            f"watermark.lag {lag!r} cannot apply to timestamp cursor {value!r}: "
            "timestamp cursors take a duration string (e.g. lag: '1 hour')."
        )
    iso = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
    try:
        parsed = datetime.fromisoformat(iso)
    except ValueError as e:
        raise ValueError(
            "watermark.lag requires a numeric or ISO-format timestamp cursor; "
            f"could not parse stored watermark {value!r}."
        ) from e
    lagged = parsed - parse_duration(lag, field_name="watermark.lag")
    return _stringify_cursor_value(lagged)


def _check_write_policy_supported(sync_options: Any, destination: Any) -> None:
    """Fail fast on ``fill_empty`` for a destination that cannot honour it (#1238)."""
    from drt.destinations.base import WritePolicyCapable

    if not sync_options.uses_fill_empty:
        return
    supported: frozenset[str] = frozenset()
    if isinstance(destination, WritePolicyCapable):
        supported = destination.supported_write_policies()
    if "fill_empty" not in supported:
        raise ValueError(
            f"sync.write_policy: fill_empty is not supported by {type(destination).__name__}. "
            "It writes a column only when the destination's value is empty, which this "
            "destination cannot do; remove write_policy / write_policy_overrides, or use a "
            "destination that supports it."
        )


def _check_match_policy_supported(
    match_policy: str, destination: Destination | StagedDestination
) -> None:
    """Fail fast on a ``sync.match_policy`` a destination can't serve (#757).

    No-op for the default ``upsert`` policy. For ``update_only`` / ``create_only``
    the destination must declare support via :class:`MatchPolicyCapable` and
    list the specific policy in ``supported_match_policies()`` — otherwise we
    raise rather than silently upsert (which would create the junk CRM rows
    ``update_only`` exists to prevent). Same fail-fast stance as unsupported
    ``mirror`` configs; pure (no I/O), so it is safe inside ``engine/sync.py``.
    """
    if match_policy == "upsert":
        return
    supported: frozenset[str] = frozenset()
    if isinstance(destination, MatchPolicyCapable):
        supported = destination.supported_match_policies()
    if match_policy not in supported:
        dest_name = type(destination).__name__
        raise ValueError(
            f"sync.match_policy: {match_policy} is not supported by "
            f"{dest_name}. Supported here: "
            f"{', '.join(sorted(supported)) or 'upsert only'}. "
            "match_policy currently ships on the Postgres, MySQL, ClickHouse (update_only only), "
            "SQL Server, HubSpot, Intercom, "
            "Klaviyo, Pipedrive, and Salesforce Bulk destinations (update_only / "
            "create_only); other "
            "destinations follow (#757)."
        )


def _check_mode_supported(mode: str, destination: Destination | StagedDestination) -> None:
    """Fail fast on an advanced ``sync.mode`` a destination can't serve (#1042).

    No-op for ``full`` / ``incremental`` / ``upsert``: those use the normal
    destination load path. ``replace`` / ``mirror`` require the destination to
    declare support via :class:`ModeCapable` and list the specific mode in
    ``supported_modes()`` — otherwise we raise rather than silently perform a
    normal load. This is a pure capability check with no I/O, so it is safe
    inside ``engine/sync.py``.
    """
    if mode in {"full", "incremental", "upsert"}:
        return
    supported: frozenset[str] = frozenset()
    if isinstance(destination, ModeCapable):
        supported = destination.supported_modes()
    if mode not in supported:
        dest_name = type(destination).__name__
        raise ValueError(
            f"sync.mode: {mode} is not supported by {dest_name}. "
            f"Supported here: "
            f"{', '.join(sorted(supported)) or 'full / incremental / upsert only'}. "
            "replace / mirror currently ship on the Postgres, MySQL, Snowflake, "
            "Databricks, ClickHouse, BigQuery, and SQL Server "
            "destinations (#1042/#1055/#1461)."
        )


def _build_audit_entries(
    record_batch: list[dict[str, Any]], confirmed_indices: set[int], fields: list[str]
) -> list[AuditEntry]:
    """One ``AuditEntry`` per successfully-delivered record (#1100).

    ``fields`` is read from the record as it reaches the destination —
    after ``sync.mask`` — so the audit log reflects what was actually
    delivered, never a pre-mask value the destination never received (see
    ``ComplianceAuditTrail``'s module docstring). A configured field absent
    from this particular record (different syncs have different schemas)
    is simply omitted rather than null-padded; ``record_key`` joins
    whichever configured fields were present, in configured order. Values
    are normalized to JSON-safe types (see ``json_safe_audit_value``)
    before being stored on the entry, not left for the warehouse write to
    discover the hard way.
    """
    entries: list[AuditEntry] = []
    for i in range(len(record_batch)):
        if i not in confirmed_indices:
            continue
        row = record_batch[i]
        present = {f: json_safe_audit_value(row[f]) for f in fields if f in row}
        record_key = ":".join(str(row[f]) for f in fields if f in row)
        entries.append(AuditEntry(record_key=record_key, fields=present))
    return entries


def _dead_letter_for_record(
    *,
    sync_name: str,
    record: dict[str, Any],
    error_message: str,
    http_status: int | None,
    timestamp: str,
    sync_run_id: str | None,
    window_bounds: BackfillWindow | None,
    row_cursor: BackfillBound | None = None,
    validated_upsert_key: list[str] | None = None,
    pre_metadata_record: dict[str, Any] | None = None,
) -> DeadLetter:
    """Build a stable backfill entry while preserving legacy random ids."""
    if window_bounds is None:
        return DeadLetter(
            record=record,
            error_message=error_message,
            http_status=http_status,
            timestamp=timestamp,
            sync_run_id=sync_run_id,
        )
    stable_identity: dict[str, Any]
    if validated_upsert_key:
        stable_identity = {
            "destination_upsert_key": canonical_window_upsert_key(record, validated_upsert_key)
        }
    else:
        stable_identity = {
            "pre_metadata_record": pre_metadata_record
            if pre_metadata_record is not None
            else record
        }
    return DeadLetter(
        record=record,
        error_message=error_message,
        http_status=http_status,
        timestamp=timestamp,
        sync_run_id=sync_run_id,
        id=backfill_dead_letter_id(
            sync_name,
            row_cursor,
            stable_identity,
        ),
    )


def batch(iterable: Iterator[Any], size: int) -> Iterator[list[Any]]:
    """Yield successive batches of `size` from an iterator."""
    chunk: list[Any] = []
    for item in iterable:
        chunk.append(item)
        if len(chunk) >= size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


def _missing_mask_fields(
    record_batch: list[dict[str, Any]],
    mask: dict[str, Any] | None,
    *,
    available_via_lookup: set[str] | None = None,
) -> list[str]:
    """Return configured mask fields absent from every row in a non-empty batch."""
    if not record_batch or not mask:
        return []
    lookup_fields = available_via_lookup or set()
    return [
        field
        for field in mask
        if field not in lookup_fields and not any(field in record for record in record_batch)
    ]


def _ai_mask_field_error(missing_fields: list[str]) -> str:
    """Build a content-free error for an AI mask-field mismatch."""
    fields = ", ".join(repr(field) for field in missing_fields)
    return (
        "sync.ai refuses to call the model because sync.mask field(s) "
        f"{fields} are absent from every record in the first non-empty transformed batch."
    )


def _mask_field_warning(missing_fields: list[str]) -> str:
    """Build a content-free warning for a non-AI mask-field mismatch."""
    fields = ", ".join(repr(field) for field in missing_fields)
    return (
        f"sync.mask field(s) {fields} are absent from every record in the first non-empty "
        "transformed batch; those fields were not masked."
    )


def _preflight_ai(
    records_iter: Iterator[dict[str, Any]],
    sync: SyncConfig,
    ai_adapter: AiClient,
    lookup_maps: dict[str, tuple[LookupConfig, dict[tuple[Any, ...], Any]]],
    ai_lookup_maps: AiLookupMap | None = None,
    *,
    ai_preview: bool,
    ai_cache: AiCacheStore | None = None,
    identity_fields: list[str] | None = None,
    prompt_template: str | None = None,
    prompt_source: dict[str, Any] | None = None,
    cache_skipped: list[int] | None = None,
    cache_warning_reporter: _AiCacheWarningReporter | None = None,
) -> tuple[Iterator[dict[str, Any]], int, int, list[str], str | None, int]:
    """Render and estimate the complete AI input before any generation.

    AI execution is fail-closed in this phase, but keeping this as a real
    whole-stream preflight makes the guard contract correct when generation is
    enabled: limits are checked once against all rows that survive the
    preparation pipeline, rather than once per extraction batch. The source
    stream is consumed without retaining its rows; once the guards pass, the
    caller re-extracts the source for the ordinary dry-run pipeline instead of
    replaying this iterator.
    """
    ai_config = sync.sync.ai
    assert ai_config is not None
    input_token_limit_enabled = _ai_input_token_limit_enabled(ai_config)
    effective_prompt = prompt_template if prompt_template is not None else ai_config.prompt
    assert effective_prompt is not None

    eligible_rows = 0
    extracted_rows = 0
    input_tokens = 0
    previews: list[str] = []
    limiter = _ai_limiter(ai_config, sync.sync)
    contract_error: str | None = None
    contract = sync.contract if sync.columns is not None else None
    contract_checked = False
    mask_fields_checked = False
    lookup_result_columns = {
        column for lookup, _mapping in (ai_lookup_maps or {}).values() for column in lookup.columns
    }
    plan_payload_max_rows = sync.sync._plan_payload_max_rows
    plan_snapshot: list[dict[str, Any]] | None = [] if plan_payload_max_rows is not None else None
    for raw_batch in batch(records_iter, sync.sync.batch_size):
        extracted_rows += len(raw_batch)
        record_batch = [dict(record) for record in raw_batch]
        _reject_reserved_ai_fields(
            record_batch,
            reserve_ai_failed=ai_config.on_failure == "deliver_without_ai",
        )
        if contract is not None and contract.enforced and not contract_checked:
            contract_checked = True
            assert sync.columns is not None
            contract_check = check_contract(record_batch, sync.columns, contract.on_extra_columns)
            if not contract_check.passed:
                contract_error = contract_check.message()
                break
        if contract is not None and contract.enforced:
            if contract.on_extra_columns == "drop":
                assert sync.columns is not None
                record_batch = drop_extra_columns(record_batch, sync.columns)
        if lookup_maps:
            record_batch, _, lookup_fatal = apply_lookups(
                record_batch, lookup_maps, sync.sync.on_error
            )
            if lookup_fatal:
                raise ValueError(
                    "sync.ai preflight could not establish eligible rows before model spend; "
                    "a lookup failed closed."
                )
            if not record_batch:
                continue
        record_batch, _ = apply_computed_fields(
            record_batch, sync.sync.computed_fields, sync.sync.on_error
        )
        record_batch = apply_field_mappings(record_batch, sync.sync.field_mappings)
        _reject_reserved_ai_fields(
            record_batch,
            reserve_ai_failed=ai_config.on_failure == "deliver_without_ai",
        )
        if not mask_fields_checked and record_batch:
            missing_mask_fields = _missing_mask_fields(
                record_batch,
                sync.sync.mask,
                available_via_lookup=lookup_result_columns,
            )
            if missing_mask_fields:
                raise ValueError(_ai_mask_field_error(missing_mask_fields))
            mask_fields_checked = True
        identity_records = record_batch
        record_batch = apply_mask(record_batch, sync.sync.mask)
        if ai_lookup_maps:
            record_batch = apply_ai_lookup_rows(record_batch, ai_lookup_maps)
        for record, identity_record in zip(record_batch, identity_records, strict=True):
            ensure_ai_output_columns_available(record, ai_config)
            if plan_snapshot is not None:
                assert plan_payload_max_rows is not None
                plan_snapshot.append(dict(record))
                if len(plan_snapshot) > plan_payload_max_rows:
                    raise ValueError(
                        "exact replay payload has more than "
                        f"{plan_payload_max_rows} rows; --max-payload-rows is "
                        f"{plan_payload_max_rows}. No model call was made."
                    )
            if not ai_config.skip_unchanged:
                eligible_rows += 1
                if eligible_rows > ai_config.max_rows:
                    raise ValueError(
                        "sync.ai.max_rows guard tripped before model spend: "
                        f"{eligible_rows} eligible rows exceeds max_rows={ai_config.max_rows}."
                    )
            prompt = append_ai_lookup_context(
                render_sandboxed_template(effective_prompt, record), record
            )
            request = ai_adapter.render_request(ai_config, prompt)
            identity = _ai_identity_digest(identity_record, identity_fields)
            fingerprint = _ai_request_fingerprint(
                ai_config,
                request,
                prompt_source,
                lookup_values=ai_lookup_values(record),
            )
            if (
                ai_config.skip_unchanged
                and ai_cache is not None
                and identity is not None
                and _ai_cache_get(
                    ai_cache,
                    sync.name,
                    identity,
                    ai_config,
                    fingerprint,
                    cache_warning_reporter,
                )
                is not None
            ):
                if cache_skipped is not None:
                    cache_skipped.append(1)
                continue
            if ai_config.skip_unchanged:
                eligible_rows += 1
            if ai_config.skip_unchanged and eligible_rows > ai_config.max_rows:
                raise ValueError(
                    "sync.ai.max_rows guard tripped before model spend: "
                    f"{eligible_rows} eligible rows exceeds max_rows={ai_config.max_rows}."
                )
            if input_token_limit_enabled:
                estimate = _estimate_ai_tokens_with_policy(
                    ai_adapter, request, sync.sync.retry, limiter
                )
                if estimate < 0:
                    raise ValueError(
                        "sync.ai preflight could not establish a safe input-token estimate "
                        "before model spend."
                    )
                input_tokens += estimate
                if input_tokens > ai_config.max_input_tokens:
                    raise ValueError(
                        "sync.ai.max_input_tokens guard tripped before model spend: "
                        f"{input_tokens} estimated tokens exceeds "
                        f"max_input_tokens={ai_config.max_input_tokens}."
                    )
            if ai_preview:
                # Only the bounded, redacted rendered request is eligible for
                # an explicit local preview.  A static prompt file renders to
                # its raw template unchanged, so do not turn --verbose into a
                # path-less file-content dump in that case. Context-only lookup
                # values are also excluded from this result surface.
                has_context_lookup = any(
                    lookup.use == "context" for lookup in getattr(ai_config, "lookups", ())
                )
                if (prompt_source is None or prompt != effective_prompt) and not has_context_lookup:
                    previews.append(redact_prompt_preview(prompt))

    if plan_snapshot is not None:
        serializer = sync.sync._plan_payload_serializer
        if serializer is not None and sync.sync._plan_payload_max_bytes is not None:
            try:
                snapshot_bytes = len(serializer(plan_snapshot))
            except ValueError as exc:
                raise ValueError(f"{exc}. No model call was made.") from exc
            if snapshot_bytes > sync.sync._plan_payload_max_bytes:
                raise ValueError(
                    f"exact replay payload without row.ai output is {snapshot_bytes} bytes; "
                    f"the byte cap is {sync.sync._plan_payload_max_bytes} bytes. "
                    "No model call was made."
                )
        if plan_snapshot:
            _probe_plan_destination(plan_snapshot, sync)

    # This iterator is intentionally empty because preflight must never itself
    # write or generate; the caller re-extracts after the guards pass.
    return iter(()), eligible_rows, input_tokens, previews, contract_error, extracted_rows


def _reject_reserved_ai_fields(
    records: list[dict[str, Any]], *, reserve_ai_failed: bool = False
) -> None:
    """Fail closed if an AI input row would populate the reserved ``row.ai`` namespace."""
    reserved = sorted(
        {
            name
            for record in records
            for name in record
            if name == "ai" or name.startswith("ai.") or (reserve_ai_failed and name == "ai_failed")
        }
    )
    if reserved:
        names = ", ".join(repr(name) for name in reserved)
        raise ValueError(
            f"sync.ai cannot run when a row declares the reserved 'ai' key or namespace: {names}."
        )


def _ai_input_token_limit_enabled(config: Any) -> bool:
    """Return whether AI input-token estimation and guarding are configured."""
    if getattr(config, "provider", None) != "openai_compatible":
        return True
    if "max_input_tokens" in getattr(config, "model_fields_set", set()):
        raise ValueError(
            "sync.ai.max_input_tokens cannot be used with provider openai_compatible: "
            "the endpoint has no verified exact token counter; omit max_input_tokens "
            "to run without an input-token limit."
        )
    return False


class _AiRateLimitIdentity:
    """Adapter for the existing process-wide drt rate-limiter registry."""

    rate_limit = None

    def __init__(self, key: str) -> None:
        self._key = key

    def rate_limit_key(self) -> str:
        return self._key


def _ai_limiter(config: Any, sync_options: Any) -> Any:
    # Phase-one Anthropic calls all use the provider's default account/API
    # endpoint. The environment-variable name is only a credential lookup
    # detail; it is not a quota identity, since two names may hold keys for the
    # same account. Keep the scope conservative until providers expose an
    # explicit account/base-URL identity.
    return resolve_rate_limiter(
        _AiRateLimitIdentity(f"ai:{config.provider}:default-account"),
        sync_options,
    )


def _retry_delay(retry_config: Any, backoff: float, retry_after: float | None) -> float:
    delay = backoff if retry_after is None else max(backoff, retry_after)
    return min(delay, max(0.0, float(retry_config.max_backoff)))


def _estimate_ai_tokens_with_policy(
    adapter: AiClient,
    request: AiRequest,
    retry_config: Any,
    limiter: Any,
) -> int:
    """Count input tokens under the same pacing and retry policy as generate."""
    attempts = 0
    backoff = max(0.0, float(retry_config.initial_backoff))
    max_attempts = max(1, int(retry_config.max_attempts))
    while True:
        attempts += 1
        limiter.acquire()
        error: BaseException
        try:
            return adapter.estimate_tokens(request)
        except ImportError as exc:
            mark_ai_provider_exception(exc)
            raise
        except RuntimeError as exc:
            # Setup errors are actionable and must not be retried. Provider
            # operation errors carry request metadata and are retryable here.
            if not hasattr(exc, "request_sent"):
                mark_ai_provider_exception(exc)
                raise
            error = exc
        except Exception as exc:  # noqa: BLE001 - adapters may be test doubles
            error = exc
        request_sent = bool(getattr(error, "request_sent", False))
        kind = adapter.classify_error(error, request_sent=request_sent)
        if kind != "retryable" or attempts >= max_attempts:
            mark_ai_provider_exception(error)
            raise error
        if (
            delay := _retry_delay(
                retry_config, backoff, getattr(error, "retry_after_seconds", None)
            )
        ) > 0:
            time.sleep(delay)
        backoff = min(
            max(0.0, float(retry_config.max_backoff)),
            backoff * float(retry_config.backoff_multiplier),
        )


@dataclass
class _AiSpendBudget:
    max_rows: int
    max_input_tokens: int | None
    rows: int = 0
    input_tokens: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def reserve(self, rows: int, input_tokens: int) -> None:
        with self._lock:
            next_rows = self.rows + rows
            next_tokens = self.input_tokens + input_tokens
            if next_rows > self.max_rows:
                raise ValueError(
                    "sync.ai.max_rows guard tripped during model execution: "
                    f"{next_rows} eligible rows exceeds max_rows={self.max_rows}."
                )
            if self.max_input_tokens is not None and next_tokens > self.max_input_tokens:
                raise ValueError(
                    "sync.ai.max_input_tokens guard tripped during model execution: "
                    f"{next_tokens} estimated tokens exceeds "
                    f"max_input_tokens={self.max_input_tokens}."
                )
            self.rows = next_rows
            self.input_tokens = next_tokens


def _ai_row_ref(row: dict[str, Any], key: str | None) -> str:
    """Return a stable, non-sensitive row reference for diagnostics/DLQ."""
    if key is not None and key in row:
        value = str(row[key]).encode("utf-8", errors="replace")
    else:
        value = json.dumps(row, default=str, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(value).hexdigest()[:16]


def _ai_identity_digest(row: dict[str, Any], identity_fields: list[str] | None) -> str | None:
    """Hash only the configured identity, never the complete row."""
    if not identity_fields or any(
        field not in row or row[field] is None for field in identity_fields
    ):
        return None
    payload = {
        "fields": identity_fields,
        "values": [row[field] for field in identity_fields],
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode()
    return hashlib.sha256(encoded).hexdigest()


def _ai_identity_fields(config: Any, destination: Any) -> list[str] | None:
    if config.key:
        return [config.key]
    key = getattr(destination, "upsert_key", None)
    return list(key) if key else None


_AI_ENDPOINT_ENV_NAME_RE = re.compile(r"(?:ENDPOINT|URL|HOST|PROXY|NO_PROXY)", re.IGNORECASE)
_AI_SECRET_ENV_NAME_RE = re.compile(r"(?:KEY|TOKEN|SECRET|PASSWORD|CREDENTIAL|AUTH)", re.IGNORECASE)
_AI_SECRET_ENDPOINT_VALUE_RE = re.compile(
    r"(?:token|secret|password|api[_-]?key|authorization)\s*=", re.IGNORECASE
)
_AI_DEFAULT_ENDPOINT_ENV_NAMES = frozenset(
    {"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy"}
)


def _ai_forwarded_endpoint_environment(request: AiRequest) -> dict[str, Any]:
    """Return safe endpoint passthrough names and values for cache identity.

    ``env_passthrough`` contains names only so credentials never enter the
    request or its fingerprint.  Endpoint values are the one intentional
    exception needed for cache invalidation, but values that visibly contain
    credentials are excluded rather than copied into the fingerprint.
    """
    configured = request.provider_options.get("env_passthrough", [])
    if not isinstance(configured, list):
        return {"names": [], "values": {}}

    configured_names = {name for name in configured if isinstance(name, str)}
    candidate_names = configured_names | {
        name for name in _AI_DEFAULT_ENDPOINT_ENV_NAMES if name in os.environ
    }
    names: list[str] = []
    for name in sorted(candidate_names):
        if not _AI_ENDPOINT_ENV_NAME_RE.search(name) or _AI_SECRET_ENV_NAME_RE.search(name):
            continue
        value = os.environ.get(name)
        if (
            value is not None
            and name not in configured_names
            and name.casefold() in {"http_proxy", "https_proxy"}
            and "@" in value
        ):
            # Claude Code omits credential-bearing proxy values unless the
            # exact variable was explicitly opted into.
            continue
        names.append(name)
    values: dict[str, str] = {}
    for name in names:
        value = os.environ.get(name)
        if value is None or "@" in value or _AI_SECRET_ENDPOINT_VALUE_RE.search(value):
            continue
        values[name] = value
    return {"names": names, "values": values}


def _ai_request_fingerprint(
    config: Any,
    request: AiRequest,
    prompt_source: dict[str, Any] | None = None,
    runtime_fingerprint: dict[str, str | int | None] | None = None,
    *,
    lookup_values: dict[str, Any] | None = None,
) -> str:
    """Return a canonical fingerprint for all model-output-relevant inputs."""
    if prompt_source is None:
        prompt_file_info = getattr(config, "_prompt_file_info", None)
        if prompt_file_info is not None:
            prompt_source = prompt_file_info.descriptor
    claude_runtime = None
    if request.provider == "claude_code":
        if runtime_fingerprint is not None:
            claude_runtime = runtime_fingerprint
        else:
            binary = request.provider_options.get("binary")
            env_passthrough = request.provider_options.get("env_passthrough", [])
            if isinstance(binary, str) and isinstance(env_passthrough, list):
                claude_runtime = claude_code_runtime_fingerprint(binary, env_passthrough)
    payload = {
        "provider": request.provider,
        "mode": config.mode,
        "model": request.model,
        "base_url": request.base_url,
        "api_key_env": request.api_key_env,
        "allow_private_hosts": request.allow_private_hosts,
        "prompt": request.prompt,
        "output_schema": request.output_schema,
        "system_prompt": request.system_prompt,
        "max_output_tokens": request.max_output_tokens,
        "prompt_cache": request.prompt_cache,
        # Keep provider-specific request configuration in the cache identity.
        # Claude Code has no API-key default and carries its executable,
        # isolation, budget, timeout, and passthrough settings here.
        "provider_options": request.provider_options,
        "claude_code_runtime": claude_runtime,
        "forwarded_endpoint_environment": _ai_forwarded_endpoint_environment(request),
        "acknowledge_experimental": (
            config.acknowledge_experimental if config.provider == "claude_code" else None
        ),
    }
    if prompt_source is not None:
        payload["prompt_source"] = prompt_source
    if getattr(config, "context", None):
        payload["context"] = context_descriptors(config)
    configured_lookups = getattr(config, "lookups", None)
    if configured_lookups:
        payload["ai_lookups"] = lookup_descriptors(configured_lookups)
        payload["ai_lookup_values"] = lookup_values
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode()
    return hashlib.sha256(encoded).hexdigest()


def _ai_template_hash(config: Any, prompt_template: str | None = None) -> str:
    """Hash static prompt inputs without including any row content."""
    prompt = prompt_template if prompt_template is not None else getattr(config, "prompt", "")
    infos = getattr(config, "_context_info", ())
    if infos:
        context = [{"name": info.name, "text": info.text} for info in infos]
    else:
        context = [
            {"name": block.name, "text": block.text or ""}
            for block in getattr(config, "context", ())
        ]
    payload = {
        "prompt": prompt,
        "context": context,
        "output_schema": getattr(config, "output_schema", {}),
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()


def _ai_provenance(entry: AiCacheEntry | None) -> AiProvenance | None:
    if entry is None:
        return None
    return AiProvenance(
        provider=entry.ai_provider,
        model=entry.ai_model,
        template_hash=entry.ai_template_hash,
        generated_at=entry.ai_generated_at,
    )


@dataclass
class _AiCacheWarningReporter:
    """Emit at most one warning for each AI cache failure kind per run."""

    sync_name: str
    observer: SyncObserver
    result: SyncResult
    _reported: set[str] = field(default_factory=set)

    def report(self, operation: Literal["read", "write"], error: BaseException) -> None:
        if operation in self._reported:
            return
        self._reported.add(operation)
        message = (
            f"AI cache {operation} failed for sync {self.sync_name!r} "
            f"({type(error).__name__}); continuing without cache support."
        )
        self.result.warnings.append(message)
        with contextlib.suppress(Exception):
            self.observer.on_warning(self.sync_name, message)


def _record_group_summary_skip(
    result: SyncResult,
    observer: SyncObserver,
    sync_name: str,
    reason: str = "bounded failure",
) -> None:
    """Record an optional group-summary failure without changing the sync."""
    result.ai_group_summary = {
        "status": "skipped",
        "delivery": "run_artifact",
        "provider_calls": 0,
        "generation": "unavailable",
    }
    # Reasons originate only from bounded engine categories. Keep the warning
    # short so provider/filesystem details never become an operational leak.
    message = f"sync.ai.group_summary skipped: {reason[:120]}"
    result.warnings.append(message)
    with contextlib.suppress(Exception):
        observer.on_warning(sync_name, message)


def _record_narrative_skip(
    result: SyncResult,
    observer: SyncObserver,
    sync_name: str,
    reason: str,
) -> None:
    """Record a bounded narrative skip without changing sync outcome state."""
    result.ai_narrative = {
        "status": "skipped",
        "delivery": "run_artifact",
        "provider_calls": 0,
        "generation": "unavailable",
    }
    message = f"sync.ai.narrative skipped: {reason}"
    result.warnings.append(message)
    with contextlib.suppress(Exception):
        observer.on_warning(sync_name, message)


def _ai_cache_get(
    cache: AiCacheStore,
    sync_name: str,
    identity: str,
    config: Any,
    fingerprint: str,
    cache_warning_reporter: _AiCacheWarningReporter | None = None,
) -> AiCacheEntry | None:
    try:
        ttl = (
            parse_duration(config.cache_ttl, field_name="sync.ai.cache_ttl").total_seconds()
            if config.cache_ttl
            else None
        )
        entry = cache.get(sync_name, identity, ttl_seconds=ttl)
    except Exception as exc:  # noqa: BLE001 - cache reads are always misses on error
        if cache_warning_reporter is not None:
            cache_warning_reporter.report("read", exc)
        return None
    if entry is None or entry.fingerprint != fingerprint:
        return None
    return entry if _ai_output_is_valid(entry.output, config.output_schema) else None


def _ai_output_is_valid(output: Any, schema: dict[str, Any]) -> bool:
    """Apply the provider output contract to a cached Python value.

    Model responses are parsed as standard JSON before their schema is
    checked.  Legacy cache sidecars are loaded by Python's permissive JSON
    parser, however, which accepts ``NaN`` and ``Infinity``.  Serializing with
    ``allow_nan=False`` restores the same finite-number boundary before the
    schema validation is repeated.
    """
    if not isinstance(output, dict):
        return False
    try:
        json.dumps(output, allow_nan=False)
    except (TypeError, ValueError):
        return False
    return bool(Draft202012Validator(schema).is_valid(output))


def _exact_json_value_equal(left: Any, right: Any) -> bool:
    """Compare JSON values without Python's bool/int equality surprise."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(
            _exact_json_value_equal(left[key], right[key]) for key in left
        )
    if isinstance(left, list):
        return len(left) == len(right) and all(
            _exact_json_value_equal(a, b) for a, b in zip(left, right, strict=True)
        )
    return bool(left == right)


def _ai_deliver_if_matches(row: dict[str, Any], config: Any) -> bool:
    condition = getattr(config, "deliver_if", None)
    if condition is None:
        return True
    if config.include_ai:
        actual = row["ai"][condition.path]
    else:
        mapped_column = config.output_columns.get(condition.path)
        if mapped_column is None:
            raise ValueError(
                "sync.ai.deliver_if requires include_ai: true or an output_columns mapping "
                f"for {condition.path!r}."
            )
        actual = row[mapped_column]
    return _exact_json_value_equal(actual, condition.equals)


def _ensure_ai_deliver_if_supported(
    sync: SyncConfig,
    destination: Destination | StagedDestination,
    *,
    dry_run: bool,
    exact: bool | None,
    plan_id: str | None,
) -> None:
    """Refuse lifecycle shapes whose delivery semantics are not implemented."""
    ai = sync.sync.ai
    if ai is None or ai.deliver_if is None:
        return
    reasons: list[str] = []
    if sync.sync.mode in {"mirror", "replace"}:
        reasons.append(f"sync.mode: {sync.sync.mode}")
    if sync.sync.incremental_strategy == "diff":
        reasons.append("sync.incremental_strategy: diff")
    if ai.mode == "batch":
        reasons.append("sync.ai.mode: batch")
    if dry_run:
        reasons.append("--dry-run")
    if sync.sync._planning:
        reasons.append("drt plan")
    if plan_id is not None or exact:
        reasons.append("drt apply/exact replay")
    if sync.sync.backfill is not None:
        reasons.append("sync.backfill")
    if isinstance(destination, StagedDestination):
        reasons.append("staged destinations")
    if reasons:
        raise ValueError(
            "sync.ai.deliver_if is not supported with "
            f"{', '.join(reasons)}; no source extraction or provider call was made."
        )


def _ensure_ai_lookups_supported(
    sync: SyncConfig,
    profile: ProfileConfigLike,
    *,
    dry_run: bool,
    ai_entry_point: str,
) -> None:
    """Keep A1 limited to realtime ``run``/dry-run and ``ai-preview`` paths."""
    ai = sync.sync.ai
    if ai is None or not ai.lookups:
        return
    reasons: list[str] = []
    if ai.mode == "batch":
        reasons.append("sync.ai.mode: batch")
    if sync.sync._planning or ai_entry_point == "plan":
        reasons.append("drt plan")
    if not dry_run and ai_entry_point != "run":
        reasons.append(f"entry point {ai_entry_point!r}")
    if not is_sql_source_profile(profile):
        reasons.append(f"source profile {profile.type!r}")
    if reasons:
        raise ValueError(
            "sync.ai.lookups are supported only for read-only SQL sources through realtime "
            "`drt run`, `drt run --dry-run`, or `drt ai-preview`; unsupported: "
            f"{', '.join(reasons)}. No lookup or model call was made."
        )


def _ai_safe_record(record: dict[str, Any], ai_config: Any | None) -> dict[str, Any]:
    """Keep model output out of the generic destination DLQ payload."""
    if ai_config is None:
        return record
    safe = dict(record)
    safe.pop("ai", None)
    if ai_config.on_failure == "deliver_without_ai":
        safe.pop("ai_failed", None)
    return safe


def _ai_safe_optional_record(
    record: dict[str, Any] | None,
    ai_config: Any | None,
) -> dict[str, Any] | None:
    return None if record is None else _ai_safe_record(record, ai_config)


def _ai_failure_message(config: Any, outcome: AiOutcome, *, row_ref: str | None = None) -> str:
    category = outcome.error_category or outcome.kind
    stop_reason = outcome.stop_reason or "none"
    message = (
        "AI enrichment failed: "
        f"provider={config.provider}, model={config.model}, category={category}, "
        f"stop_reason={stop_reason}, attempts={outcome.attempts}"
    )
    return f"{message}, row_ref={row_ref}" if row_ref is not None else message


def _probe_plan_destination(records: list[dict[str, Any]], sync: SyncConfig) -> None:
    """Refuse an unplannable destination before any model call is paid for.

    Reads the destination once with empty stand-ins for AI output, so a missing
    table or column, or a column type the diff cannot compare, stops the plan
    while it is still free.
    """
    from drt.engine.diff import compute_diff

    ai_config = sync.sync.ai
    probe_records: list[dict[str, Any]] = []
    for record in records:
        probe = dict(record)
        if ai_config is not None and ai_config.include_ai:
            probe["ai"] = {}
        else:
            probe.pop("ai", None)
        if ai_config is not None:
            probe.update({column: None for column in ai_config.output_columns.values()})
        probe_records.append(probe)
    try:
        result = compute_diff(
            probe_records,
            sync.destination,
            sync.sync,
            limit=sys.maxsize,
        )
    except ValueError as exc:
        raise ValueError(f"{str(exc).rstrip('.')}. No model call was made.") from exc
    reason = result.delete_preview_unavailable_reason
    if not result.supported:
        reason = result.fallback_reason or "destination cannot report its contents"
    if reason:
        raise ValueError(f"{reason.rstrip('.')}. No model call was made.")


def _ai_failed_output(config: Any) -> dict[str, Any]:
    """Build the branchable, content-free AI value for a degraded row."""
    properties = config.output_schema.get("properties", {})
    return {name: None for name in properties} if isinstance(properties, dict) else {}


_AI_HTTP_PROVIDERS = frozenset({"anthropic", "gemini", "openai", "openai_compatible"})


def _ai_failure_can_degrade(config: Any, outcome: AiOutcome) -> bool:
    """Return whether an outcome is an explicitly safe row-level model failure."""
    if config.on_failure != "deliver_without_ai" or outcome.error_category == "prompt_render_error":
        return False
    if outcome.kind in {"refusal", "invalid_output"}:
        return True
    # ``retryable`` reaches this point only after the shared retry policy has
    # exhausted its attempts. Delivery-unknown and exhausted HTTP retries are
    # the only transport-level failures that may be row-degraded.
    return config.provider in _AI_HTTP_PROVIDERS and outcome.kind in {
        "delivery_unknown",
        "retryable",
    }


def _generate_ai_with_policy(
    adapter: AiClient,
    request: AiRequest,
    retry_config: Any,
    limiter: Any,
    stop_event: threading.Event | None = None,
    shutdown_event: threading.Event | None = None,
) -> AiOutcome:
    """Run one non-idempotent generation with drt's commit-aware policy."""
    attempts = 0
    cacheable = True
    backoff = max(0.0, float(retry_config.initial_backoff))
    max_attempts = max(1, int(retry_config.max_attempts))
    while True:
        attempts += 1
        if (stop_event is not None and stop_event.is_set()) or (
            shutdown_event is not None and shutdown_event.is_set()
        ):
            return AiOutcome("delivery_unknown", error_category="cancelled")
        limiter.acquire()
        if (stop_event is not None and stop_event.is_set()) or (
            shutdown_event is not None and shutdown_event.is_set()
        ):
            return AiOutcome("delivery_unknown", error_category="cancelled")
        try:
            generate_with_shutdown = getattr(adapter, "generate_with_shutdown", None)
            if shutdown_event is not None and callable(generate_with_shutdown):
                outcome = generate_with_shutdown(request, shutdown_event)
            else:
                outcome = adapter.generate(request)
        except RuntimeError as exc:
            # Provider errors carry request metadata and participate in the
            # retry policy. Setup failures (missing SDK/credentials/client)
            # must abort the run instead of becoming row DLQs.
            if not hasattr(exc, "request_sent"):
                raise
            request_sent = bool(getattr(exc, "request_sent", True))
            kind = adapter.classify_error(exc, request_sent=request_sent)
            if kind == "fatal":
                raise
            outcome = AiOutcome(kind=kind, error_category=kind)
        except Exception as exc:  # noqa: BLE001 - adapters may be test doubles
            request_sent = bool(getattr(exc, "request_sent", True))
            kind = adapter.classify_error(exc, request_sent=request_sent)
            if kind == "fatal":
                raise
            outcome = AiOutcome(kind=kind, error_category=kind)
        cacheable = cacheable and outcome.cacheable
        if outcome.usage is not None:
            adapter.report_usage(outcome.usage)
        outcome = AiOutcome(
            kind=outcome.kind,
            output=outcome.output,
            usage=outcome.usage,
            stop_reason=outcome.stop_reason,
            error_category=outcome.error_category,
            retry_after_seconds=outcome.retry_after_seconds,
            attempts=attempts,
            response_model=outcome.response_model,
            response_id=outcome.response_id,
            runtime_fingerprint=outcome.runtime_fingerprint,
            cacheable=cacheable,
        )
        if outcome.kind != "retryable" or attempts >= max_attempts:
            return outcome
        if (stop_event is not None and stop_event.is_set()) or (
            shutdown_event is not None and shutdown_event.is_set()
        ):
            return AiOutcome("delivery_unknown", error_category="cancelled")
        retry_after = outcome.retry_after_seconds
        delay = backoff if retry_after is None else max(backoff, retry_after)
        if delay > 0:
            bounded_delay = min(delay, max(0.0, float(retry_config.max_backoff)))
            if shutdown_event is not None and shutdown_event.wait(bounded_delay):
                return AiOutcome("delivery_unknown", error_category="cancelled")
            time.sleep(0 if shutdown_event is not None else bounded_delay)
        backoff = min(
            max(0.0, float(retry_config.max_backoff)),
            backoff * float(retry_config.backoff_multiplier),
        )


_AI_CANCELLATION_GRACE_SECONDS = 1.0


def _set_span_status_best_effort(span: Any, *, ok: bool, description: str = "") -> None:
    """Set a span status without changing the sync's outcome."""
    try:
        span.set_status(build_status(ok=ok, description=description))
    except Exception:
        warn_observability("OTel span status update failed; continuing without tracing.")


def _execute_ai_batch(
    record_batch: list[dict[str, Any]],
    config: Any,
    adapter: AiClient,
    sync_options: Any,
    spend_budget: _AiSpendBudget | None = None,
    *,
    sync_name: str = "",
    ai_cache: AiCacheStore | None = None,
    identity_fields: list[str] | None = None,
    identity_records: list[dict[str, Any]] | None = None,
    cache_candidates: list[tuple[dict[str, Any], str, AiCacheEntry]] | None = None,
    cache_skipped: list[int] | None = None,
    cache_seen: set[str] | None = None,
    prompt_template: str | None = None,
    prompt_source: dict[str, Any] | None = None,
    template_hash: str | None = None,
    ai_provenance_candidates: list[tuple[dict[str, Any], AiProvenance]] | None = None,
    ai_parent_context: Any = None,
    shutdown_event: threading.Event | None = None,
    cancel_in_flight: bool = True,
    cache_warning_reporter: _AiCacheWarningReporter | None = None,
) -> tuple[list[dict[str, Any]], list[tuple[int, dict[str, Any], AiOutcome]], list[int]]:
    """Enrich a bounded batch concurrently, preserving input order.

    The third return value contains original row indices cancelled before a
    provider call was made.  They are intentionally separate from failures:
    cancellation is replayable work, not a DLQ outcome.

    ``cancel_in_flight`` must be False for a client the caller supplied: its
    ``cancel()`` stops every call it is running, including another sync's.
    """
    requests: list[tuple[int, dict[str, Any], AiRequest]] = []
    request_by_index: dict[int, AiRequest] = {}
    cached_successes: list[tuple[int, dict[str, Any]]] = []
    prompt_failures: list[tuple[int, dict[str, Any], AiOutcome]] = []
    effective_prompt = prompt_template if prompt_template is not None else config.prompt
    assert effective_prompt is not None
    input_token_limit_enabled = _ai_input_token_limit_enabled(config)
    limiter = _ai_limiter(config, sync_options)
    ai_parent_context = (
        ai_parent_context if ai_parent_context is not None else capture_current_context()
    )
    estimates: list[int] = []
    stop_event = threading.Event()
    for index, record in enumerate(record_batch):
        if stop_event.is_set():
            break
        ensure_ai_output_columns_available(record, config)
        try:
            prompt = append_ai_lookup_context(
                render_sandboxed_template(effective_prompt, record), record
            )
            request = adapter.render_request(config, prompt)
        except Exception:
            outcome = AiOutcome("invalid_output", error_category="prompt_render_error")
            prompt_failures.append(
                (
                    index,
                    record,
                    outcome,
                )
            )
            if sync_options.on_error == "fail" and not _ai_failure_can_degrade(config, outcome):
                stop_event.set()
            continue
        identity_record = record if identity_records is None else identity_records[index]
        identity = _ai_identity_digest(identity_record, identity_fields)
        if identity is not None:
            if cache_seen is not None:
                cache_seen.add(identity)
            fingerprint = _ai_request_fingerprint(
                config,
                request,
                prompt_source,
                lookup_values=ai_lookup_values(record),
            )
            cached = (
                _ai_cache_get(
                    ai_cache,
                    sync_name,
                    identity,
                    config,
                    fingerprint,
                    cache_warning_reporter,
                )
                if config.skip_unchanged and ai_cache is not None
                else None
            )
            if cached is not None:
                enriched = apply_ai_output(record, cached.output, config)
                if config.on_failure == "deliver_without_ai":
                    enriched["ai_failed"] = False
                cached_successes.append((index, enriched))
                if cache_candidates is not None:
                    cache_candidates.append((enriched, identity, cached))
                if ai_provenance_candidates is not None:
                    provenance = _ai_provenance(cached)
                    if provenance is not None:
                        ai_provenance_candidates.append((enriched, provenance))
                if cache_skipped is not None:
                    cache_skipped.append(1)
                continue
        requests.append((index, record, request))
        request_by_index[index] = request
        if input_token_limit_enabled:
            estimate_tokens = getattr(adapter, "estimate_tokens", None)
            estimates.append(
                _estimate_ai_tokens_with_policy(adapter, request, sync_options.retry, limiter)
                if callable(estimate_tokens)
                else 0
            )

    if spend_budget is not None:
        spend_budget.reserve(len(requests), sum(estimates))

    def execute(
        item: tuple[int, dict[str, Any], AiRequest],
    ) -> tuple[int, dict[str, Any], AiOutcome]:
        index, record, request = item
        if stop_event.is_set() or (shutdown_event is not None and shutdown_event.is_set()):
            return index, record, AiOutcome("delivery_unknown", error_category="cancelled")
        with started_lock:
            started_indices.add(index)
        try:
            with generation_span(request, ai_parent_context) as span:
                try:
                    outcome = _generate_ai_with_policy(
                        adapter,
                        request,
                        sync_options.retry,
                        limiter,
                        stop_event,
                        shutdown_event,
                    )
                except BaseException as error:
                    mark_ai_provider_exception(error)
                    set_generation_error(span, error)
                    stop_event.set()
                    raise
                set_generation_result(span, outcome, provider=request.provider)
        except BaseException:
            stop_event.set()
            raise
        # Once the provider call has launched, always return its outcome. A
        # concurrent failure may set stop_event while this row is still in
        # flight; converting that post-launch result to ``cancelled`` would
        # drop an ambiguous delivery instead of writing its row-level DLQ.
        if (
            sync_options.on_error == "fail"
            and outcome.kind != "success"
            and outcome.error_category != "cancelled"
            and not _ai_failure_can_degrade(config, outcome)
        ):
            stop_event.set()
        return index, record, outcome

    completed: list[tuple[int, dict[str, Any], AiOutcome]] = []
    completed_indices: set[int] = set()
    started_indices: set[int] = set()
    started_lock = Lock()
    work_queue: Queue[tuple[int, dict[str, Any], AiRequest]] = Queue()
    result_queue: Queue[tuple[str, Any]] = Queue()
    for item in requests:
        work_queue.put(item)

    def worker() -> None:
        while True:
            try:
                item = work_queue.get_nowait()
            except Empty:
                return
            try:
                result_queue.put(("result", execute(item)))
            except BaseException as error:
                result_queue.put(("error", error))
            finally:
                work_queue.task_done()

    concurrency_limit = getattr(adapter, "max_concurrency", config.concurrency)
    workers = [
        Thread(target=worker, name=f"drt-ai-{index}", daemon=True)
        for index in range(min(config.concurrency, concurrency_limit, len(requests)))
    ]
    for worker_thread in workers:
        worker_thread.start()

    stopped_after_failure = False
    cancelled_indices: list[int] = []
    for _ in requests:
        try:
            kind, payload = result_queue.get()
        except BaseException:
            # Ctrl-C lands here. Stop the workers first: otherwise they would take
            # the next row and start a new paid call after cancel() returned.
            stop_event.set()
            cancel = getattr(adapter, "cancel", None) if cancel_in_flight else None
            if callable(cancel):
                cancel()
            raise
        if kind == "error":
            stop_event.set()
            cancel = getattr(adapter, "cancel", None) if cancel_in_flight else None
            if callable(cancel):
                cancel()
            # A provider call already in progress cannot be force-cancelled.
            # Give it a short opportunity to exit, but never let a fatal AI
            # error make the sync wait for the provider's full HTTP timeout.
            deadline = time.monotonic() + _AI_CANCELLATION_GRACE_SECONDS
            for worker_thread in workers:
                worker_thread.join(max(0.0, deadline - time.monotonic()))
            raise payload
        completed_indices.add(payload[0])
        if payload[2].error_category == "cancelled":
            cancelled_indices.append(payload[0])
            continue
        completed.append(payload)
        if (
            sync_options.on_error == "fail"
            and payload[2].kind != "success"
            and payload[2].error_category != "cancelled"
            and not _ai_failure_can_degrade(config, payload[2])
        ):
            stop_event.set()
            cancel = getattr(adapter, "cancel", None) if cancel_in_flight else None
            if callable(cancel):
                cancel()
            # A provider call already in progress cannot be force-cancelled.
            # Give in-flight calls a short opportunity to exit, but never let
            # a row failure make the sync wait for the provider's full HTTP
            # timeout. Their outcomes are drained below so post-launch
            # delivery-unknown rows reach the DLQ.
            deadline = time.monotonic() + _AI_CANCELLATION_GRACE_SECONDS
            for worker_thread in workers:
                worker_thread.join(max(0.0, deadline - time.monotonic()))
            stopped_after_failure = True
            break

    if not stopped_after_failure:
        for worker_thread in workers:
            worker_thread.join()
    else:
        for worker_thread in workers:
            worker_thread.join(max(0.0, deadline - time.monotonic()))
        while True:
            try:
                kind, payload = result_queue.get_nowait()
            except Empty:
                break
            if kind == "result":
                completed_indices.add(payload[0])
                if payload[2].error_category != "cancelled":
                    completed.append(payload)
        record_by_index = {index: record for index, record, _ in requests}
        for index in sorted(started_indices - completed_indices):
            record = record_by_index[index]
            completed.append(
                (
                    index,
                    record,
                    AiOutcome("delivery_unknown", error_category="delivery_unknown"),
                )
            )

    successes_by_index: dict[int, dict[str, Any]] = {
        index: record for index, record in cached_successes
    }
    failures: list[tuple[int, dict[str, Any], AiOutcome]] = []
    for index, record, outcome in sorted([*completed, *prompt_failures], key=lambda item: item[0]):
        if outcome.error_category == "cancelled":
            continue
        if outcome.kind == "success" and outcome.output is not None:
            enriched = apply_ai_output(record, outcome.output, config)
            if config.on_failure == "deliver_without_ai":
                enriched["ai_failed"] = False
            successes_by_index[index] = enriched
            if cache_candidates is not None:
                identity_record = record if identity_records is None else identity_records[index]
                identity = _ai_identity_digest(identity_record, identity_fields)
                generated_at = datetime.now(timezone.utc).isoformat()
                entry = AiCacheEntry(
                    fingerprint=_ai_request_fingerprint(
                        config,
                        request_by_index[index],
                        prompt_source,
                        outcome.runtime_fingerprint,
                        lookup_values=ai_lookup_values(record),
                    ),
                    output=dict(outcome.output),
                    cached_at=generated_at,
                    ai_provider=request_by_index[index].provider,
                    ai_model=outcome.response_model,
                    ai_template_hash=template_hash,
                    ai_generated_at=generated_at,
                )
                if identity is not None and outcome.cacheable:
                    cache_candidates.append((enriched, identity, entry))
                if ai_provenance_candidates is not None:
                    ai_provenance_candidates.append(
                        (
                            enriched,
                            AiProvenance(
                                provider=entry.ai_provider,
                                model=entry.ai_model,
                                template_hash=entry.ai_template_hash,
                                generated_at=entry.ai_generated_at,
                            ),
                        )
                    )
        elif _ai_failure_can_degrade(config, outcome):
            degraded = dict(record)
            degraded["ai"] = _ai_failed_output(config)
            degraded["ai_failed"] = True
            successes_by_index[index] = degraded
            # It is returned in the ordinary ordered delivery stream, but is
            # intentionally not added to ``failures`` or the AI cache.
        else:
            failures.append((index, record, outcome))
    successes = [successes_by_index[index] for index in sorted(successes_by_index)]
    return successes, failures, sorted(cancelled_indices)


def _refuse_unsupported_batch_options(
    sync: SyncConfig,
    *,
    audit_trail: ComplianceAuditTrail | None,
    idempotency_ledger: IdempotencyLedger | None,
) -> None:
    """Reject options the batch delivery path does not implement yet.

    Each of these would otherwise be skipped silently, which is worse than a refusal.
    """
    unsupported = []
    if idempotency_ledger is not None and resolve_idempotency_key_template(sync) is not None:
        unsupported.append("state.idempotency")
    if getattr(sync.destination, "manage_table", False):
        unsupported.append("destination.manage_table")
    if audit_trail is not None:
        unsupported.append("state.audit_trail")
    if sync.sync.incremental_strategy == "diff":
        # Finishing a pending batch would commit the current snapshot as delivered,
        # although rows that changed since the submission were never sent.
        unsupported.append("sync.incremental_strategy: diff")
    if unsupported:
        raise ValueError(
            f"sync.ai mode: batch does not support {', '.join(unsupported)} yet; "
            "use mode: realtime. No provider call was made."
        )


def _lowest_cursor(values: Iterable[str | None]) -> str | None:
    lowest: str | None = None
    for value in values:
        if value is not None and (lowest is None or _cursor_gt(lowest, value)):
            lowest = value
    return lowest


@dataclass(frozen=True)
class _AiBatchDelivery:
    completed: bool
    cursor: str | None
    notify_completion: bool = True
    # The provider batch is fully consumed and its record can be closed.
    consumed: bool = True
    lowest_failed_cursor: str | None = None
    lease_error: AiBatchLeaseError | None = None


def _deliver_ai_batch_execution(
    execution: AiBatchExecution,
    *,
    sync: SyncConfig,
    destination: Destination,
    observer: SyncObserver,
    total_result: SyncResult,
    ai_cache: AiCacheStore | None,
    started_at: str,
    durable_cursor_value: str | None,
    sync_run_id: str | None,
    window_bounds: BackfillWindow | None,
    window_upsert_key: list[str] | None,
    cache_warning_reporter: _AiCacheWarningReporter | None = None,
    lifecycle: AiBatchLifecycle | None = None,
) -> _AiBatchDelivery:
    """Deliver completed batch rows through the ordinary destination surface."""
    failures = list(execution.failures)
    failed_cursors: list[str | None] = [failure.cursor for failure in failures]

    def add_failure(row: dict[str, Any], cursor: Any, outcome: AiOutcome) -> None:
        row_ref = _ai_row_ref(row, sync.sync.ai.key if sync.sync.ai else None)
        message = _ai_failure_message(sync.sync.ai, outcome, row_ref=row_ref)
        total_result.row_errors.append(
            RowError(
                batch_index=-1,
                record_preview=f"row_ref={row_ref}",
                http_status=None,
                error_message=message,
            )
        )
        observer.on_records_failed(
            sync.name,
            [
                _dead_letter_for_record(
                    sync_name=sync.name,
                    record=_ai_safe_record(row, sync.sync.ai),
                    error_message=message,
                    http_status=None,
                    timestamp=datetime.now(timezone.utc).isoformat(),
                    sync_run_id=sync_run_id,
                    window_bounds=window_bounds,
                    row_cursor=cursor,
                    validated_upsert_key=window_upsert_key,
                    pre_metadata_record=_ai_safe_record(row, sync.sync.ai),
                )
            ],
        )

    total_result.failed += len(failures)
    for failure in failures:
        add_failure(failure.row, failure.cursor, failure.outcome)
    ai_failures_require_replay = bool(failures and sync.sync.on_error == "fail")
    destination_failed = False

    rows = list(execution.successes)
    delivered_cursors: list[str | None] = []
    lease_error: AiBatchLeaseError | None = None
    for chunk in batch(iter(rows), sync.sync.batch_size):
        if lifecycle is not None:
            if lifecycle.stop_requested():
                return _AiBatchDelivery(False, durable_cursor_value, consumed=False)
            lifecycle.renew()
        records = apply_metadata_columns(
            [item.row for item in chunk],
            sync.sync.metadata_columns,
            synced_at=started_at,
            run_id=total_result.run_id,
            sync_name=sync.name,
            ai_provenance=[_ai_provenance(item.cache_entry) for item in chunk],
        )
        with _stage_ctx("destination"):
            if lifecycle is None:
                result = destination.load(records, sync.destination, sync.sync)
            else:
                load_returned = False
                try:
                    with lifecycle.heartbeat():
                        result = destination.load(records, sync.destination, sync.sync)
                        load_returned = True
                except AiBatchLeaseError as exc:
                    if not load_returned:
                        raise
                    lease_error = exc
        total_result.success += result.success
        total_result.failed += result.failed
        total_result.skipped += result.skipped
        total_result.skipped_no_match += result.skipped_no_match
        total_result.kept_values += result.kept_values
        if sync.sync.ai is not None:
            total_result.errors.extend(
                ["destination_error for AI-enriched batch"] * len(result.errors)
            )
        else:
            total_result.errors.extend(result.errors)
        row_errors = getattr(result, "row_errors", [])
        failed_indices = {error.batch_index for error in row_errors}
        successful = set(successful_indices(records, result))
        if result.failed and not row_errors:
            failed_indices = set(range(len(records))) - successful
        if row_errors or result.failed or result.errors:
            destination_failed = True
            for index in sorted(failed_indices):
                if not 0 <= index < len(chunk):
                    continue
                cursor = chunk[index].cursor
                failed_cursors.append(cursor)
                row_ref = _ai_row_ref(chunk[index].row, sync.sync.ai.key if sync.sync.ai else None)
                message = f"destination_error for AI-enriched row; row_ref={row_ref}"
                observer.on_records_failed(
                    sync.name,
                    [
                        _dead_letter_for_record(
                            sync_name=sync.name,
                            record=_ai_safe_record(chunk[index].row, sync.sync.ai),
                            error_message=message,
                            http_status=None,
                            timestamp=datetime.now(timezone.utc).isoformat(),
                            sync_run_id=sync_run_id,
                            window_bounds=window_bounds,
                            row_cursor=cursor,
                            validated_upsert_key=window_upsert_key,
                            pre_metadata_record=_ai_safe_record(chunk[index].row, sync.sync.ai),
                        )
                    ],
                )
        # A row the destination skipped on purpose (for example match_policy:
        # update_only without a match) is finished: holding the watermark for it
        # would buy the same result again on every run. A row whose outcome is
        # unclear is not finished, and keeps the watermark below it.
        everything = set(range(len(chunk)))
        unattempted = set(result.unattempted)
        if len(failed_indices) >= result.failed:
            finished = everything - failed_indices - unattempted
        else:
            finished = successful - failed_indices
        delivered_cursors.extend(chunk[index].cursor for index in sorted(finished))
        failed_cursors.extend(
            chunk[index].cursor for index in sorted(everything - finished - failed_indices)
        )
        for index in sorted(successful):
            item = chunk[index]
            if (
                sync.sync.ai is not None
                and sync.sync.ai.skip_unchanged
                and ai_cache is not None
                and item.identity is not None
                and item.cache_entry is not None
            ):
                try:
                    ai_cache.put(sync.name, item.identity, item.cache_entry)
                except Exception as exc:  # noqa: BLE001 - cache is best effort like realtime
                    if cache_warning_reporter is not None:
                        cache_warning_reporter.report("write", exc)
        if result.failed and sync.sync.on_error == "fail":
            # Stop this delivery pass, but use the same pending outcome as
            # on_error=skip below. The paid batch must remain replayable either way.
            break
        if lease_error is not None:
            break

    lowest_failed = _lowest_cursor(failed_cursors)
    if destination_failed:
        total_result.warnings.append(
            "AI batch remains pending because the destination reported a failure; "
            "successful results will be replayed from the same provider batch and no "
            "watermark will advance."
        )
        return _AiBatchDelivery(
            False,
            durable_cursor_value,
            notify_completion=False,
            consumed=False,
            lowest_failed_cursor=_lowest_cursor(failed_cursors),
            lease_error=lease_error,
        )
    if ai_failures_require_replay:
        total_result.warnings.append(
            "AI batch remains pending because on_error=fail found failed rows; "
            "successful results were delivered, no new paid batch will be submitted, "
            "and the failed rows remain in the DLQ until the operator fixes or explicitly "
            "discards this batch."
        )
        return _AiBatchDelivery(
            False,
            durable_cursor_value,
            notify_completion=False,
            consumed=False,
            lowest_failed_cursor=lowest_failed,
            lease_error=lease_error,
        )
    safe_cursor = durable_cursor_value
    for candidate in delivered_cursors:
        if candidate is None or (
            lowest_failed is not None and not _cursor_gt(lowest_failed, candidate)
        ):
            continue
        if safe_cursor is None or _cursor_gt(candidate, safe_cursor):
            safe_cursor = candidate
    return _AiBatchDelivery(
        True,
        safe_cursor,
        lowest_failed_cursor=lowest_failed,
        lease_error=lease_error,
    )


class _stage_ctx:
    """Tag any exception raised within the block with ``_drt_stage = <stage>``.

    Retrofit for #544 (ErrorFormatter): supersedes the traceback-walk
    heuristic in ``drt.cli.errors.infer_stage`` with an engine-emitted
    string tag. ``infer_stage`` reads ``getattr(exc, '_drt_stage', None)``
    first, falls back to the walk if absent (preserving back-compat for
    exceptions raised outside any ``_stage_ctx`` block).

    Stages are strings (``"source"`` / ``"destination"`` / ``"state"`` /
    ``"engine"``) rather than the ``drt.cli.errors.Stage`` enum so the
    engine module stays free of CLI imports — ``Stage`` has ``str`` as
    its base so ``Stage(tag)`` round-trips cleanly on the reader side.

    First writer wins. Nested blocks don't overwrite the outer-most
    attribution — if a source-raised exception bubbles up through a
    destination-stage block, the SOURCE tag set by the inner block
    stays. (Engine sites that wrap source iteration are themselves
    inside the for-loop that destination calls live in; the inner
    ``_stage_ctx("source")`` runs first.)
    """

    __slots__ = ("_stage",)

    def __init__(self, stage: str) -> None:
        self._stage = stage

    def __enter__(self) -> _stage_ctx:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, tb: Any) -> Literal[False]:
        if exc_val is not None and getattr(exc_val, "_drt_stage", None) is None:
            try:
                exc_val._drt_stage = self._stage
            except (AttributeError, TypeError):
                # Some C-level exception types reject attribute setting.
                # Silent skip — the traceback-walk fallback still works.
                pass
        return False  # propagate


def _staged_source_iter(
    source: Source,
    query: str,
    profile: ProfileConfigLike,
    cursor_value: str | None = None,
    incremental: bool = False,
    query_tags: dict[str, str] | None = None,
) -> Iterator[dict[str, Any]]:
    """Wrap ``source.extract`` so iteration errors get tagged with stage="source".

    ``source.extract`` returns an iterator. Errors that fire during the
    initial call OR during subsequent ``__next__`` invocations both bubble
    through this generator's frame, which means ``_stage_ctx`` catches
    them whether the source materialises eagerly or lazily.

    For ``mode: incremental`` syncs, sources implementing the optional
    ``IncrementalSource`` capability (#767) receive the resolved watermark
    directly via ``extract_incremental`` — API-shaped sources have no SQL
    query to carry it. SQL sources keep consuming it through ``query``.

    ``query_tags`` (#768) is the cost-attribution payload — ``None`` when
    ``query_tagging.enabled`` is false. Passed as a keyword so every source
    implementation, including ones with no native tagging mechanism, keeps
    working unchanged; the universal SQL-comment fallback is already baked
    into ``query`` by the caller before this is reached, so a connector that
    ignores the kwarg entirely is still tagged.
    """
    with _stage_ctx("source"):
        if incremental and isinstance(source, IncrementalSource):
            yield from source.extract_incremental(
                query, profile, cursor_value, query_tags=query_tags
            )
        else:
            yield from source.extract(query, profile, query_tags=query_tags)


def _wrap_stage_ctx(it: Iterator[dict[str, Any]], stage: str) -> Iterator[dict[str, Any]]:
    """Tag exceptions raised during ``it``'s iteration with ``stage`` (#544).

    Same purpose as ``_staged_source_iter`` above, generalized for
    ``incremental_strategy: diff`` (#755), whose ``added``/``changed``
    iterators already come pre-built (chained) from
    ``SnapshotDiffSource.extract_snapshot_diff`` rather than being
    constructed from a single ``source.extract`` call here.
    """
    with _stage_ctx(stage):
        yield from it


def run_sync(
    sync: SyncConfig,
    source: Source,
    destination: Destination | StagedDestination,
    profile: ProfileConfigLike,
    project_dir: Path,
    dry_run: bool = False,
    state_manager: StateStore | None = None,
    watermark_storage: WatermarkStorage | None = None,
    cursor_value_override: str | None = None,
    history_manager: HistoryStore | None = None,
    history_retention_days: int = 30,
    stop_event: threading.Event | None = None,
    compute_diff: bool = False,
    diff_limit: int = 20,
    observer: SyncObserver | None = None,
    extract_limit: int | None = None,
    vars: dict[str, Any] | None = None,
    project_vars: dict[str, Any] | None = None,
    query_tagging: QueryTaggingConfig | None = None,
    run_id: str | None = None,
    idempotency_ledger: IdempotencyLedger | None = None,
    audit_trail: ComplianceAuditTrail | None = None,
    audit_fields: list[str] | None = None,
    audit_retain_days: int = 30,
    force_guards: bool = False,
    reviewed_forced_guards: set[str] | None = None,
    reviewed_guard_deletes: int | None = None,
    reviewed_guard_baseline: int | None = None,
    plan_id: str | None = None,
    approved_by: str | None = None,
    exact: bool | None = None,
    full_refresh: bool = False,
    *,
    allow_hooks: bool = False,
    hook_entry_point: str = "library",
    allow_project_run_hooks: bool = False,
    project: ProjectConfig | None = None,
    allow_backfill_execution: bool = False,
    backfill_start: str | int | None = None,
    backfill_end: str | int | None = None,
    ai_client: AiClient | None = None,
    ai_cache: AiCacheStore | None = None,
    ai_batch: AiBatchStore | None = None,
    ai_batch_clock: Callable[[], datetime] | None = None,
    ai_batch_sleep: Callable[[float], None] | None = None,
    group_summary_artifact_writer: Callable[..., str] | None = None,
    narrative_artifact_writer: Callable[..., str] | None = None,
    ai_preview: bool = False,
    allow_ai_execution: bool = False,
    ai_entry_point: str = "library",
    generate_ai: bool = False,
    diff_fields: list[str] | None = None,
    sync_run_id: str | None = None,
    pre_extract_hook_already_run: bool = False,
    pre_extract_hook_outcomes: list[HookStatementOutcome] | None = None,
) -> SyncResult:
    """Run a single sync: extract from source, load to destination.

    Args:
        sync: Parsed sync YAML configuration.
        source: Source implementation (BigQuery, etc.).
        destination: Destination implementation (REST API, etc.).
        profile: Resolved source credentials.
        project_dir: Root of drt project (for ref() resolution).
        dry_run: If True, ordinary syncs extract without calling
            ``destination.load()``. A ``sync.backfill`` returns only its
            source-query-free window plan and does not checkpoint.
        state_manager: Source of truth for cursor reads (incremental sync
            watermark fallback chain). State PERSISTENCE no longer happens
            inside the engine — pass a ``StatePersistingObserver`` via
            ``observer=`` to persist the post-run ``SyncState`` (#548).
        watermark_storage: Source of truth for cursor reads from external
            watermark storage. As with ``state_manager``, watermark PERSISTENCE
            now flows through ``observer``.
        stop_event: Cooperative cancellation signal. When set (e.g. by a
            SIGTERM/SIGINT handler in the CLI), the engine finishes the
            current batch, marks ``result.interrupted=True``, persists state
            via the observer, and returns. ``None`` (default) preserves
            backward behaviour.
        compute_diff: When True (and ``dry_run`` is also True), compute a
            record-level diff (#413) against the destination's current state
            and populate ``SyncResult.diff``. Ignored when ``dry_run=False``.
        diff_limit: Cap on how many records appear in each diff category
            (added / updated / deleted / sample). Default 20.
        diff_fields: Optional positive display-only field list for the diff
            preview. Comparison still uses every column.
        observer: Event sink for logging, state persistence, OTel spans,
            etc. Defaults to ``NullObserver`` — the engine becomes silent
            and does not persist state unless a real observer is passed.
            Library callers compose with ``CompositeObserver``; the CLI
            sets up ``LoggingObserver`` + ``StatePersistingObserver`` by
            default (see ``drt.cli.main._run_one``).
        run_id: Invocation-level correlation id (#762) — one ``drt run``
            process's identifier, threaded through every sync it executes.
            ``None`` for library callers that don't track one; this sync's
            own ``sync_run_id`` (always generated, regardless of ``run_id``)
            is what ties its own history/DLQ/alert/span records together
            either way. See ``drt._identifiers``.
        idempotency_ledger: Warehouse-backed dedup ledger (#1099), from
            ``StateBundle.ledger`` — ``None`` unless the project sets
            ``state.backend: warehouse`` and ``state.idempotency: true``.
            Read (never write) happens directly in the batch loop, same as
            an ``IncrementalSource`` capability call; the write
            (``mark_delivered``) only happens after a successful
            ``destination.load()`` — see ``drt.state.idempotency`` for the
            full write-path contract. Has no effect on a sync with no
            resolvable key (see ``drt.state.idempotency.resolve_idempotency_key_template``)
            or during a dry run.
        audit_trail: Warehouse-backed compliance delivery log (#1100), from
            ``StateBundle.audit_trail`` — ``None`` unless the project sets
            ``state.backend: warehouse`` and ``state.audit_trail.enabled:
            true``. Project-wide, not resolved per-sync like
            ``idempotency_ledger``: every sync logs the same configured
            ``audit_fields`` for every record its ``destination.load()``
            calls report successful. No effect during a dry run.
        audit_fields: Field names to log per delivered record (#1100),
            from ``state.audit_trail.fields`` — read from the record
            **after** ``sync.mask``, so the log reflects what was actually
            delivered. Ignored when ``audit_trail`` is ``None``.
        audit_retain_days: Purge window for the audit log (#1100), from
            ``state.audit_trail.retain_days``. Ignored when ``audit_trail``
            is ``None``.
        force_guards: Continue past tripped run-time delete guards and record
            the override. False by default for existing callers.
        reviewed_forced_guards: For apply only, guard names the reviewed plan
            tripped. Together with the reviewed delete counts this bounds
            ``force_guards`` so a larger late change still refuses.
        exact: ``True`` only for an exact-replay apply; copied to history as
            additive lineage metadata. Ordinary runs leave it unset.
            allow_hooks: Explicit caller opt-in for SQL hook execution. Only the
                normal ``drt run`` write path sets this in ADR 0022 PR 3a; library
                and every other entry point fail closed when hooks are configured.
        hook_entry_point: Content-free name used in the fail-closed diagnostic
            for callers that do not yet support hooks.
        allow_backfill_execution: Explicit caller opt-in for slice-3 windowed
            execution. Only ``drt run`` and MCP ``drt_run_sync`` set this;
            every library/orchestrator/preview caller fails closed by default.
        backfill_start: Optional start override for a ``sync.backfill`` run
            (``drt run --backfill-start``): beats the durable checkpoint and the
            configured start. A start below the checkpoint is a bounded replay;
            the checkpoint itself never moves backwards.
        backfill_end: Optional exclusive ceiling override
            (``--backfill-end``), replacing the configured/automatic ceiling.

    Returns:
        Aggregated SyncResult across all batches, with ``run_id`` and
        ``sync_run_id`` stamped on it.
    """
    if generate_ai and not (
        ai_entry_point == "plan" and dry_run and compute_diff and sync.sync._capture_plan_payload
    ):
        raise ValueError(
            "generate_ai requires ai_entry_point='plan', dry_run=True, compute_diff=True, "
            "and exact payload capture; no source extraction, provider call, or "
            "destination write was made."
        )
    _ensure_ai_deliver_if_supported(
        sync,
        destination,
        dry_run=dry_run,
        exact=exact,
        plan_id=plan_id,
    )
    # A config-only destination can be reached without destination.load() when
    # extraction yields no rows or every row is filtered before loading. Fail
    # closed before touching the source so an unsupported write path cannot be
    # reported as a successful run or advance state through the observer.
    writes_blocker = writes_disabled_reason(destination, sync.destination.type)
    if writes_blocker is not None:
        raise RuntimeError(
            f"{writes_blocker} {('dry-run and ' if dry_run else '')}execution is unavailable."
        )

    # ``load_syncs`` validates and records this metadata, but run_sync is also
    # a public library/orchestrator entry point.  Re-validate there before any
    # source extraction or model setup so an unvalidated or changed prompt file
    # always fails closed before provider spend.
    ai_config = sync.sync.ai
    _ensure_ai_lookups_supported(
        sync,
        profile,
        dry_run=dry_run,
        ai_entry_point=ai_entry_point,
    )
    if generate_ai and ai_config is not None:
        ensure_ai_review_write_policy(sync.sync)
        ensure_ai_exact_replay_policy(sync.sync)
        configured: set[str] = getattr(sync.destination, "model_fields_set", set())
        if getattr(sync.destination, "manage_table", False) or (
            {"on_schema_change", "version_column"} & configured
        ):
            # Table preparation and schema validation run at write time, after
            # the model has been paid for, so they cannot be checked here.
            raise ValueError(
                "--generate-ai does not support destinations with manage_table, "
                "on_schema_change or version_column yet. "
                "No model call was made."
            )
        # The pre-generation checks must not depend on the caller having set a cap.
        if sync.sync._plan_payload_max_rows is None:
            sync.sync._plan_payload_max_rows = 10_000

    if ai_config is not None and ai_config.on_failure == "deliver_without_ai":
        validate_ai_on_failure_config(ai_config)
        validate_ai_degraded_destination(ai_config, sync.destination)
        validate_ai_compatibility(ai_config, sync.sync.mode, sync.destination)
        if isinstance(destination, StagedDestination):
            raise ValueError(
                "sync.ai.on_failure: deliver_without_ai is not supported for staged "
                "destination implementations."
            )
    if (
        ai_config is not None
        and ai_config.mode == "batch"
        and (
            sync.sync.hooks is not None
            or (project is not None and bool(project.on_run_start or project.on_run_end))
        )
    ):
        raise ValueError(
            "sync.ai mode: batch cannot be combined with sync.hooks or project run hooks; "
            "replaying a pending batch could repeat hook side effects."
        )
    if ai_config is not None and ai_config.mode == "batch" and ai_config.narrative is not None:
        raise ValueError(
            "sync.ai mode: batch cannot be combined with sync.ai.narrative; "
            "narrative is a dry-run snapshot and cannot be submitted as a batch."
        )
    if ai_config is not None and ai_config.narrative is not None:
        effective_ai_entry_point = (
            ai_entry_point
            if ai_entry_point != "library"
            else ("run" if allow_ai_execution else "library")
        )
        ensure_ai_execution_allowed(
            sync,
            dry_run=dry_run,
            entrypoint=effective_ai_entry_point,
            execution_enabled=allow_ai_execution,
            allow_plan_generation=generate_ai,
        )
        if extract_limit is not None:
            raise ValueError(
                "sync.ai.narrative cannot use --limit: a partial source extraction is not "
                "a coherent narrative snapshot."
            )
        if sync.sync.backfill is not None:
            raise ValueError(
                "sync.ai.narrative cannot be combined with sync.backfill until a complete "
                "window snapshot is implemented."
            )
        if sync.sync.incremental_strategy == "diff":
            raise ValueError(
                "sync.ai.narrative cannot be combined with incremental_strategy: diff until "
                "the complete source snapshot is available to the narrative."
            )
    if ai_config is not None and ai_config.group_by is not None:
        if exact or generate_ai or plan_id is not None:
            raise ValueError(
                "sync.ai.group_by is not supported yet by plan/apply or exact replay; "
                "no provider call was made."
            )
        if extract_limit is not None:
            raise ValueError(
                "sync.ai.group_by is not supported yet with --limit; a partial group input "
                "cannot be delivered safely."
            )
        if sync.sync.backfill is not None or sync.sync.incremental_strategy == "diff":
            raise ValueError(
                "sync.ai.group_by is not supported yet with backfill or snapshot diff."
            )
    if ai_config is not None and ai_config.prompt_file is not None:
        load_prompt_file(
            project_dir,
            ai_config.prompt_file,
            expected=ai_config._prompt_file_info,
        )
    if ai_config is not None and ai_config.mode == "batch" and exact:
        raise ValueError(
            "sync.ai mode: batch cannot be used with apply --exact; "
            "exact replay cannot create or consume an asynchronous batch."
        )
    if ai_config is not None and ai_config.mode == "batch" and sync.sync.backfill is not None:
        raise ValueError(
            "sync.ai mode: batch cannot be used with backfill; "
            "windowed multi-run recovery is not supported."
        )
    if ai_config is not None and ai_config.mode == "batch" and ai_entry_point != "run":
        raise ValueError(
            "sync.ai mode: batch is supported only by `drt run`; MCP, serve, "
            "library/orchestrator, plan/apply, and retry do not submit batches."
        )
    effective_ai_entry_point = (
        ai_entry_point
        if ai_entry_point != "library"
        else ("run" if allow_ai_execution else "library")
    )

    if ai_config is not None and ai_config.on_failure == "deliver_without_ai":
        if ai_config.mode != "realtime":
            raise ValueError(
                "sync.ai.on_failure: deliver_without_ai is supported only with "
                "sync.ai.mode: realtime."
            )
        if ai_config.narrative is not None:
            raise ValueError(
                "sync.ai.on_failure: deliver_without_ai cannot be combined with sync.ai.narrative."
            )
        if ai_config.provider == "claude_code":
            raise ValueError(
                "sync.ai.on_failure: deliver_without_ai is not supported for provider "
                "'claude_code'; Claude Code process, login, and workspace failures cannot "
                "be distinguished safely from row-level delivery failures."
            )
        validate_ai_degraded_destination(ai_config, sync.destination)
    ensure_ai_execution_allowed(
        sync,
        dry_run=dry_run,
        entrypoint=effective_ai_entry_point,
        execution_enabled=allow_ai_execution,
        allow_plan_generation=generate_ai,
    )
    if ai_config is not None and ai_config.mode == "batch":
        if ai_batch is None and (
            state_manager is None or isinstance(state_manager, LocalStateManager)
        ):
            ai_batch = LocalAiBatchStore(project_dir)
        if ai_batch is None or not isinstance(ai_batch, AiBatchStore):
            raise ValueError(
                "sync.ai mode: batch requires a state backend with atomic AI sidecar "
                "support; use local, gcs, or s3 state."
            )
        batch_client = ai_client or get_ai_client(ai_config)
        if not isinstance(batch_client, BatchCapableAiClient):
            raise ValueError(
                "sync.ai mode: batch requires an Anthropic batch-capable AI client, "
                "and no provider call was made."
            )
        _refuse_unsupported_batch_options(
            sync, audit_trail=audit_trail, idempotency_ledger=idempotency_ledger
        )
        if isinstance(destination, StagedDestination):
            raise ValueError(
                "sync.ai mode: batch refuses staged/streaming destinations until their "
                "cross-system recovery boundary is proven; no provider call was made."
            )
    if ai_config is not None and ai_config.skip_unchanged:
        if ai_cache is None and (
            state_manager is None or isinstance(state_manager, LocalStateManager)
        ):
            ai_cache = LocalAiCacheStore(project_dir)
        if ai_cache is None:
            raise ValueError(
                "sync.ai.skip_unchanged requires a state backend with atomic AI sidecar writes; "
                "the configured backend does not provide one. Use local, gcs, or s3 state."
            )
        if not isinstance(ai_cache, AiCacheStore):
            raise ValueError(
                "sync.ai.skip_unchanged requires a state backend with atomic AI sidecar writes."
            )
    source_type = getattr(profile, "type", None)
    ensure_sync_hooks_allowed(
        sync,
        allow_hooks=allow_hooks,
        entry_point=hook_entry_point,
        project=project,
        source_type=source_type,
        destination_type=getattr(sync.destination, "type", None),
        full_refresh=full_refresh,
        allow_project_run_hooks=allow_project_run_hooks,
    )
    backfill = sync.sync.backfill
    if backfill is not None and sync.sync.hooks is not None:
        raise ValueError(
            "sync.backfill cannot be combined with sync.hooks in hook v1; "
            "both features require incompatible checkpoint ordering."
        )
    if sync.sync.hooks is not None:
        assert source_type is not None
        ensure_sync_hook_capabilities(
            sync,
            source_type=source_type,
            destination_type=getattr(sync.destination, "type", None),
        )
        if sync.sync.hooks.post_load and not is_sql_hook_destination(destination):
            raise ValueError(
                f"post_load is not supported for {sync.destination.type} yet: "
                "the destination does not implement the required SQL hook capability."
            )
    if observer is None:
        observer = NullObserver()
    if backfill is None and (backfill_start is not None or backfill_end is not None):
        raise ValueError(
            "--backfill-start/--backfill-end are only valid for a sync with sync.backfill."
        )
    if extract_limit is not None and sync.sync.mode == "replace" and not dry_run:
        # The CLI and MCP refuse this too; library callers reach the engine directly.
        raise ValueError(
            "extract_limit (--limit) is not allowed with sync.mode: replace; "
            "a sample would replace the whole target with only the sampled rows."
        )
    if backfill is not None:
        if not allow_backfill_execution:
            raise ValueError(
                "sync.backfill execution is disabled for this entry point in ADR 0021 "
                "slice 3; use `drt run` or MCP `drt_run_sync`."
            )
        if extract_limit is not None:
            raise ValueError(
                "--limit is not allowed with sync.backfill because a sampled window "
                "cannot be checkpointed as complete."
            )
        if cursor_value_override is not None:
            raise ValueError(
                "--cursor-value is not allowed with sync.backfill; use --backfill-start "
                "and --backfill-end to override the range."
            )
        if full_refresh:
            raise ValueError("--full-refresh is not allowed with sync.backfill.")
        if exact:
            raise ValueError("Exact replay does not support sync.backfill yet (ADR 0021 slice 6).")
        if compute_diff:
            raise ValueError(
                "--dry-run --diff is not supported for sync.backfill; slice 4 previews "
                "window bounds only, without querying source rows or the destination."
            )
        if sync.sync._planning:
            raise ValueError(
                "drt plan/apply does not support sync.backfill yet (ADR 0021 slices 5-6)."
            )
        key_safety_error = backfill_key_safety_error(sync)
        if key_safety_error is not None:
            raise ValueError(key_safety_error)
        if not is_window_checkpoint_capable(observer):
            raise RuntimeError(
                "sync.backfill requires one designated checkpoint-capable observer; "
                "compose StatePersistingObserver with CompositeObserver before extraction."
            )
        ensure_windowed_backfill_destination(destination, sync.destination)
        if not dry_run:
            validate_backfill_target = getattr(destination, "validate_backfill_target", None)
            if callable(validate_backfill_target):
                validate_backfill_target(sync.destination)
    else:
        previous_boundary: str | None = None
        if state_manager is not None:
            previous_state = state_manager.get_last_sync(sync.name)
            previous_boundary = (
                previous_state.cursor_boundary if previous_state is not None else None
            )
        elif is_window_checkpoint_capable(observer):
            # Some callers deliberately give the engine no direct StateStore and
            # route both reads and writes through StatePersistingObserver.  The
            # downgrade guard must consult that same capability or removing the
            # backfill block would silently reinterpret an exclusive checkpoint.
            assert isinstance(observer, WindowCheckpointObserver)
            _, previous_boundary = observer.read_window_checkpoint(sync.name)
        if previous_boundary == "exclusive":
            raise ValueError(
                "This sync has an exclusive window checkpoint but sync.backfill was removed. "
                "Refusing to reinterpret it with legacy cursor '>' semantics. Restore the "
                "sync.backfill block, or run `drt state reset <sync>` and deliberately restart."
            )
    sync_run_id = sync_run_id or new_correlation_id()
    if (
        run_id is None
        and sync.sync.hooks is not None
        and (sync.sync.hooks.pre_extract or sync.sync.hooks.post_load)
    ):
        # Hook-bearing direct library calls still need one stable invocation id
        # for every rendered statement and its warehouse query tags.
        run_id = new_correlation_id()
    started_at = datetime.now(timezone.utc).isoformat()
    t0 = time.perf_counter()
    total_result = SyncResult()
    # Private observer signal: an exact replay did not read the source and
    # must never persist source cursor/watermark state.
    total_result._exact_replay = bool(exact)  # type: ignore[attr-defined]
    total_result.run_id = run_id
    total_result.sync_run_id = sync_run_id
    total_result.dry_run = dry_run
    cache_warning_reporter = _AiCacheWarningReporter(sync.name, observer, total_result)
    sync.sync._force_guards = force_guards
    sync.sync._forced_guard_trips = []
    sync.sync._reviewed_forced_guards = reviewed_forced_guards
    sync.sync._reviewed_guard_deletes = reviewed_guard_deletes
    sync.sync._reviewed_guard_baseline = reviewed_guard_baseline
    sync.sync._managed_table_missing = False
    sync.sync._managed_new_columns = set()
    sync.sync._managed_table_unavailable_reason = None
    sync.sync._executed_ddl = []
    # A declared contract is stable config and therefore wins over optional,
    # connector-specific cursor metadata. Names are mapped to the exact
    # destination-facing shape used by managed-table reconciliation.
    sync.sync._source_column_types = declared_destination_types(
        sync.columns, sync.sync.field_mappings, sync.sync.mask
    )
    if sync.sync.ai is not None:
        sync.sync._source_column_types.update(ai_output_column_types(sync.sync.ai))
    sync.sync._source_column_metadata_loaded = False
    if isinstance(destination, OutcomeAwareFinalizer):
        sync.sync._outcome_aware_commit_attempted = False
        sync.sync._outcome_aware_commit_succeeded = False
    raised: BaseException | None = None
    tracer = get_tracer()

    observer.on_sync_started(sync.name, started_at)
    for hook_outcome in pre_extract_hook_outcomes or []:
        _record_hook_outcome(total_result, observer, sync.name, hook_outcome)
    # Provider startup warnings belong to the run boundary, not the row loop.
    # Resolve the adapter once here so a windowed run also emits one warning.
    run_ai_client = ai_client
    if (
        sync.sync.ai is not None
        and sync.sync.ai.group_by is None
        and allow_ai_execution
        and (not dry_run or generate_ai)
    ):
        run_ai_client = ai_client or get_ai_client(sync.sync.ai)
    if backfill is not None:
        begin_backfill = getattr(observer, "begin_backfill", None)
        if callable(begin_backfill):
            begin_backfill(sync.name)

    if (
        backfill is not None
        and idempotency_ledger is not None
        and sync.sync.watermark is not None
        and isinstance(sync.sync.watermark.lag, str)
        and parse_duration(sync.sync.watermark.lag, field_name="watermark.lag") > timedelta(days=7)
    ):
        observer.on_warning(
            sync.name,
            "sync.backfill watermark.lag exceeds the 7-day idempotency-ledger "
            "retention window; overlap rows may be delivered again after ledger pruning.",
        )

    try:
        # Top-level span for the whole sync. ``get_tracer()`` returns a no-op
        # tracer when ``[otel]`` is absent or no endpoint is configured
        # (Phase 2 contract), so this is unconditional — no ``if otel`` branch.
        # ``record_exception``/``set_status_on_exception`` are disabled so the
        # exception is recorded exactly once — explicitly, below — instead of a
        # second time by the context manager's __exit__. This also makes the
        # real-OTel and no-op paths behave identically (the no-op span's
        # __exit__ records nothing).
        with safe_start_as_current_span(
            tracer,
            "drt.sync.run",
            record_exception=False,
            set_status_on_exception=False,
        ) as run_span:
            run_span.set_attribute("sync.name", sync.name)
            run_span.set_attribute("source.type", getattr(profile, "type", "unknown"))
            run_span.set_attribute("destination.type", sync.destination.type)
            run_span.set_attribute("sync.mode", sync.sync.mode)
            run_span.set_attribute("batch_size", sync.sync.batch_size)
            run_span.set_attribute("sync.run_id", sync_run_id)
            if run_id is not None:
                run_span.set_attribute("run.id", run_id)
            run_ai_parent_context = capture_current_context()
            try:
                if (
                    sync.sync.ai is not None
                    and sync.sync.ai.group_by is None
                    and allow_ai_execution
                    and (not dry_run or generate_ai)
                    and not exact
                ):
                    assert run_ai_client is not None
                    ensure_available = getattr(run_ai_client, "ensure_available", None)
                    if callable(ensure_available) and sync.sync.ai.mode != "batch":
                        ensure_available(sync.sync.ai)
                    startup_warning = getattr(run_ai_client, "startup_warning", None)
                    if isinstance(startup_warning, str):
                        observer.on_warning(sync.name, startup_warning)
                body: Callable[..., SyncResult] = (
                    partial(
                        _run_backfill_body,
                        backfill_start=backfill_start,
                        backfill_end=backfill_end,
                        ai_client=run_ai_client,
                        ai_client_owned=ai_client is None,
                        ai_cache=ai_cache,
                        ai_batch=ai_batch,
                        ai_batch_clock=ai_batch_clock,
                        ai_batch_sleep=ai_batch_sleep,
                        group_summary_artifact_writer=group_summary_artifact_writer,
                        narrative_artifact_writer=narrative_artifact_writer,
                        ai_preview=ai_preview,
                        allow_ai_execution=allow_ai_execution,
                        cache_warning_reporter=cache_warning_reporter,
                    )
                    if backfill is not None
                    else _run_sync_body
                )
                result = body(
                    sync=sync,
                    source=source,
                    destination=destination,
                    profile=profile,
                    project_dir=project_dir,
                    dry_run=dry_run,
                    state_manager=state_manager,
                    watermark_storage=watermark_storage,
                    cursor_value_override=cursor_value_override,
                    stop_event=stop_event,
                    compute_diff=compute_diff,
                    diff_limit=diff_limit,
                    started_at=started_at,
                    t0=t0,
                    total_result=total_result,
                    observer=observer,
                    tracer=tracer,
                    extract_limit=extract_limit,
                    vars=vars,
                    project_vars=project_vars,
                    query_tagging=query_tagging,
                    idempotency_ledger=None if exact else idempotency_ledger,
                    audit_trail=audit_trail,
                    audit_fields=audit_fields,
                    exact=bool(exact),
                    ai_client=run_ai_client,
                    ai_client_owned=ai_client is None,
                    ai_cache=ai_cache,
                    ai_batch=ai_batch,
                    ai_batch_clock=ai_batch_clock,
                    ai_batch_sleep=ai_batch_sleep,
                    group_summary_artifact_writer=group_summary_artifact_writer,
                    narrative_artifact_writer=narrative_artifact_writer,
                    ai_preview=ai_preview,
                    allow_ai_execution=allow_ai_execution,
                    generate_ai=generate_ai,
                    ai_entry_point=ai_entry_point,
                    ai_parent_context=run_ai_parent_context,
                    cache_warning_reporter=cache_warning_reporter,
                    diff_fields=diff_fields,
                    pre_extract_hook_already_run=pre_extract_hook_already_run,
                    pre_extract_hook_outcomes=pre_extract_hook_outcomes,
                )
            except BaseException as exc:
                raised = exc
                _attach_sync_failure_metadata(exc, total_result)
                if backfill is not None:
                    _attach_backfill_failure_metadata(exc, total_result)
                _mark_post_load_replay_warning(exc, total_result, observer, sync.name)
                run_span.record_exception(sanitized_exception(exc))
                _set_span_status_best_effort(
                    run_span,
                    ok=False,
                    description=sanitized_description(exc),
                )
                raise
            _set_span_status_best_effort(run_span, ok=True)
            return result
    finally:
        # A client passed in by the caller may be serving another sync right now.
        cancel_ai = getattr(run_ai_client, "cancel", None) if ai_client is None else None
        if callable(cancel_ai):
            cancel_ai()
        duration_s = round(time.perf_counter() - t0, 3)
        # A forced swap can commit successfully and then fail while dropping
        # the old table. Preserve the already-observed override even though no
        # SyncResult is returned: history and the CLI failure artifact still
        # need the structured record.
        if sync.sync._forced_guard_trips:
            forced_guards_outcome: dict[str, Any] = {
                "tripped": [trip.to_dict() for trip in sync.sync._forced_guard_trips],
                "forced": True,
            }
            total_result.guards = forced_guards_outcome
            if raised is not None:
                try:
                    raised._drt_guards = forced_guards_outcome  # type: ignore[attr-defined]
                except Exception:  # noqa: BLE001 — metadata must not mask failure
                    pass
        if not dry_run and (
            raised is not None or total_result.failed > 0 or total_result.interrupted
        ):
            try:
                from drt.alerts import build_context, dispatch_alerts

                dispatch_alerts(
                    sync.alerts,
                    "on_failure",
                    build_context(
                        sync_name=sync.name,
                        result=total_result,
                        duration_s=duration_s,
                        started_at=started_at,
                        exception=raised,
                    ),
                )
            except Exception as exc:  # noqa: BLE001 — best-effort
                observer.on_warning(sync.name, f"Alert dispatch outer failure: {exc}")

        # Append execution history (best-effort; never affects sync result).
        # Skip dry-run so test/preview invocations don't pollute history.
        if not dry_run and history_manager is not None:
            try:
                hook_partial_failure = hook_failure_metadata(raised) if raised else None
                if raised is not None:
                    status = "partial" if hook_partial_failure is not None else "failed"
                elif total_result.interrupted:
                    status = "partial"
                elif total_result.failed == 0:
                    status = "success"
                elif total_result.success > 0:
                    status = "partial"
                else:
                    status = "failed"

                error_strs: list[str] = list(total_result.errors)
                if raised is not None and not error_strs:
                    if hook_partial_failure is not None:
                        error_strs = ["hook execution failed; details omitted"]
                    else:
                        error_strs = [f"{type(raised).__name__}: {raised}"]

                guards_outcome: dict[str, Any] | None = total_result.guards
                if raised is not None:
                    from drt.engine.guards import GuardTripped, guards_outcome_of

                    if isinstance(raised, GuardTripped):
                        guards_outcome = guards_outcome_of(raised)

                history_manager.append(
                    HistoryEntry(
                        sync_name=sync.name,
                        started_at=started_at,
                        completed_at=datetime.now(timezone.utc).isoformat(),
                        duration_seconds=duration_s,
                        status=status,
                        records_synced=total_result.success,
                        records_failed=total_result.failed,
                        errors=error_strs,
                        cursor_value_used=getattr(total_result, "cursor_value_used", None),
                        run_id=run_id,
                        sync_run_id=sync_run_id,
                        guards=guards_outcome,
                        plan_id=plan_id,
                        approved_by=approved_by,
                        exact=exact,
                        ddl=sync.sync._executed_ddl or None,
                        backfill=(
                            dict(total_result.backfill)
                            if total_result.backfill is not None
                            else None
                        ),
                        hook_outcomes=[
                            dict(outcome)
                            for outcome in (
                                hook_partial_failure.get("hook_outcomes", [])
                                if hook_partial_failure is not None
                                else total_result.hook_outcomes
                            )
                            if isinstance(outcome, dict)
                        ],
                    )
                )
                history_manager.prune(sync.name, history_retention_days)
            except Exception as exc:  # noqa: BLE001 — best-effort
                observer.on_warning(sync.name, f"History append outer failure: {exc}")

        # Idempotency ledger retention (#1099) — unlike history, an unbounded
        # ledger isn't just noisy, it's a per-delivered-row-forever table, so
        # every non-dry-run sync prunes it, mirroring history_manager.prune
        # above. Hardcoded 7-day TTL for the first cut rather than a second
        # config knob (`state.idempotency` is a bool, not yet a nested
        # config block) — same scope-narrowing call made on #755; a
        # configurable retention is a defensible follow-up, not a gap that
        # needs solving now.
        failed_operator_replay = (
            raised is not None
            and backfill is not None
            and (backfill_start is not None or backfill_end is not None)
        )
        if (
            not dry_run
            and not exact
            and idempotency_ledger is not None
            and not failed_operator_replay
        ):
            try:
                idempotency_ledger.prune(sync.name, retention_days=7)
            except Exception as exc:  # noqa: BLE001 — best-effort
                observer.on_warning(sync.name, f"Idempotency ledger prune failure: {exc}")

        # Compliance audit log retention (#1100) — same per-sync prune call
        # site as the idempotency ledger above, answering the issue's own
        # open question about where purge is triggered from with the
        # precedent already shipped for #1099. Unlike the ledger's
        # hardcoded 7 days, `audit_retain_days` is a required, explicit
        # config value (`state.audit_trail.retain_days`) — no silent
        # unbounded-retention default, per the issue's own differentiation
        # from Hightouch's customer-managed purge.
        if not dry_run and audit_trail is not None:
            try:
                audit_trail.prune(sync.name, audit_retain_days)
            except Exception as exc:  # noqa: BLE001 — best-effort
                observer.on_warning(sync.name, f"Compliance audit log prune failure: {exc}")

        # Outcome-aware destinations get an explicit non-destructive cleanup
        # for incomplete runs. Legacy destinations intentionally stay on the
        # origin/main lifecycle below. Once commit_sync() has been attempted,
        # the outcome may be ambiguous, so do not guess by calling abort_sync().
        if (
            not dry_run
            and isinstance(destination, OutcomeAwareFinalizer)
            and not getattr(sync.sync, "_outcome_aware_commit_attempted", False)
        ):
            try:
                destination.abort_sync(sync.destination, sync.sync)
            except Exception as exc:  # noqa: BLE001 — best-effort cleanup
                observer.on_warning(sync.name, f"Destination abort cleanup failed: {exc}")

        # Guaranteed destination write-state reset (#1145) — fires on every
        # exit path (success, exception, interruption), unlike
        # finalize_sync() below in _run_sync_body(), which only runs when
        # the batch loop completes without raising. A destination that
        # keeps per-instance write-state to distinguish "first batch of
        # this run" from "later batch" (FileDestination,
        # GoogleSheetsDestination) needs that reset even when a source-side
        # exception skips finalize_sync() entirely — otherwise a reused
        # instance's next run_sync() call wrongly treats its own first
        # batch as a continuation of the run that raised. Deliberately a
        # SEPARATE hook from finalize_sync(): sql_base.py's finalize_sync()
        # does real, non-idempotent work (shadow-table promotion, mirror
        # DELETE) that must NOT run on a raised exception — promoting an
        # incomplete shadow because the *source* died mid-stream would
        # replace good, complete live data with a partial one. Widening
        # finalize_sync()'s own contract (e.g. an added `exc=` parameter)
        # would touch every existing implementer (four SQL dialects) and
        # any third-party plugin destination (#297) defining it today, just
        # to have them ignore a new argument. This hook is purely additive:
        # absent on a destination, nothing changes; present, it must be
        # side-effect-free enough to call unconditionally, on both a clean
        # and a raised exit, and (once per instance) more than once per
        # instance's lifetime if reused. dry_run never calls
        # destination.load()/stage(), so there's no write-state to reset —
        # gated the same as every sibling block in this `finally`.
        if not dry_run or isinstance(destination, ManagedDestinationTableCapable):
            resetter = getattr(destination, "reset_write_state", None)
            if callable(resetter):
                try:
                    resetter(sync.destination, sync.sync)
                except Exception as exc:  # noqa: BLE001 — best-effort
                    observer.on_warning(sync.name, f"Write-state reset failed: {exc}")

        # Guaranteed final flush point — fires on every exit path (success,
        # exception, interruption), unlike on_sync_completed which only fires
        # on the normal-return path. Observers that buffer writes in memory
        # (the DLQ) rely on this to never lose already-buffered entries.
        if not dry_run:
            try:
                observer.on_sync_ended(sync.name)
            except Exception as exc:  # noqa: BLE001 — best-effort
                observer.on_warning(sync.name, f"on_sync_ended outer failure: {exc}")


def _coerce_checkpoint(value: str, start: BackfillBound) -> BackfillBound:
    """Parse a persisted string using the configured backfill arithmetic family."""
    if isinstance(start, int):
        try:
            parsed = int(value)
        except ValueError as exc:
            raise ValueError(
                f"Stored sync.backfill checkpoint {value!r} is not an integer."
            ) from exc
        return canonicalize_bound(parsed, field_name="sync.backfill checkpoint")
    return canonicalize_bound(value, field_name="sync.backfill checkpoint")


def _accumulate_result(total: SyncResult, window: SyncResult) -> None:
    total.rows_extracted += window.rows_extracted
    total.success += window.success
    total.failed += window.failed
    total.skipped += window.skipped
    total.skipped_no_match += window.skipped_no_match
    total.skipped_ai_filter += window.skipped_ai_filter
    total.skipped_duplicate += window.skipped_duplicate
    total.kept_values += window.kept_values
    total.ai_rows += window.ai_rows
    total.ai_input_tokens_estimate += window.ai_input_tokens_estimate
    total.ai_rows_skipped_unchanged += window.ai_rows_skipped_unchanged
    total.ai_rows_delivered_without_ai += window.ai_rows_delivered_without_ai
    total.ai_prompt_previews.extend(window.ai_prompt_previews)
    if window.ai_prompt_source is not None:
        total.ai_prompt_source = dict(window.ai_prompt_source)
    if window.ai_narrative is not None:
        total.ai_narrative = dict(window.ai_narrative)
    total.errors.extend(window.errors)
    total.hook_outcomes.extend(window.hook_outcomes)
    total.row_errors.extend(window.row_errors)
    total.ddl.extend(window.ddl)
    total.interrupted = total.interrupted or window.interrupted


def _window_event(observer: SyncObserver, name: str, *args: object) -> None:
    """Emit an optional fire-and-forget window event without capability fan-out."""
    method = getattr(observer, name, None)
    if not callable(method):
        return
    try:
        method(*args)
    except Exception as exc:  # noqa: BLE001 - fire-and-forget event contract
        observer.on_warning("windowed-backfill", f"Observer {name} raised: {exc}")


def _flush_uncheckpointed_window(
    observer: SyncObserver,
    sync_name: str,
    result: SyncResult,
    *,
    original_error: BaseException | None,
) -> None:
    """Strictly flush failed-window DLQ data without replacing its failure."""
    boundary_flusher = getattr(observer, "flush_window", None)
    if not callable(boundary_flusher):
        return
    try:
        boundary_flusher(sync_name)
    except BaseException as exc:
        message = (
            f"Uncheckpointed backfill window DLQ flush failed for '{sync_name}'; "
            f"the checkpoint was not written: {exc}"
        )
        result.errors.append(message)
        try:
            observer.on_warning(sync_name, message)
        except BaseException:
            pass
        if original_error is not None:
            try:
                # BaseException.add_note() only exists on Python 3.11+; it just
                # appends to __notes__, which is a plain attribute everywhere.
                notes = getattr(original_error, "__notes__", None)
                if isinstance(notes, list):
                    notes.append(message)
                else:
                    setattr(original_error, "__notes__", [message])
            except Exception:  # noqa: BLE001 — failure metadata is best-effort
                pass


def _record_idempotency_delivery(
    ledger: IdempotencyLedger,
    sync_name: str,
    keys: list[str],
    delivered_at: str,
    *,
    renew: bool,
) -> None:
    """Mark ordinary deliveries or refresh marks after an operator replay."""
    if renew:
        if not isinstance(ledger, RenewingIdempotencyLedger):
            raise RuntimeError(
                "Operator replay requires the idempotency ledger's renew_delivered capability."
            )
        ledger.renew_delivered(sync_name, keys, delivered_at)
        return
    ledger.mark_delivered(sync_name, keys, delivered_at)


def _record_confirmed_delivery(
    *,
    idempotency_ledger: IdempotencyLedger | None,
    audit_trail: ComplianceAuditTrail | None,
    sync_name: str,
    run_id: str | None,
    sync_run_id: str | None,
    destination_type: str,
    delivered_keys: list[str],
    audit_entries: list[AuditEntry],
    delivered_at: str,
    renew_idempotency_marks: bool,
) -> None:
    """Persist independent post-delivery records without masking ledger failure."""
    # Only ordinary failures are deferred so the audit record is still written.
    # Cancellation-class BaseExceptions (KeyboardInterrupt, SystemExit) propagate
    # immediately and are never replaced by a deferred ledger error.
    ledger_error: Exception | None = None
    if idempotency_ledger is not None and delivered_keys:
        try:
            with _stage_ctx("state"):
                _record_idempotency_delivery(
                    idempotency_ledger,
                    sync_name,
                    delivered_keys,
                    delivered_at,
                    renew=renew_idempotency_marks,
                )
        except Exception as exc:
            ledger_error = exc

    if audit_trail is not None and audit_entries:
        try:
            with _stage_ctx("state"):
                audit_trail.log_delivered(
                    sync_name,
                    run_id,
                    sync_run_id,
                    destination_type,
                    audit_entries,
                    delivered_at,
                )
        except Exception:
            if ledger_error is not None:
                # Both failed: surface the ledger failure, keep the audit one as context.
                raise ledger_error from None
            raise
    if ledger_error is not None:
        raise ledger_error


def _set_backfill_window_span_attributes(
    span: Any,
    *,
    index: int,
    low: BackfillBound,
    high: BackfillBound,
    result: SyncResult,
) -> None:
    """Attach only operational bounds/counts to a window span.

    In particular, error strings, row values, cursor-field names, and rendered
    source queries never cross this observability boundary.
    """
    span.set_attribute("backfill.window.index", index)
    span.set_attribute("backfill.window.low", low)
    span.set_attribute("backfill.window.high", high)
    span.set_attribute("backfill.window.rows_extracted", result.rows_extracted)
    span.set_attribute("backfill.window.rows_synced", result.success)
    span.set_attribute("backfill.window.rows_failed", result.failed)
    span.set_attribute("backfill.window.rows_skipped", result.skipped)


def _mark_failed_backfill_window(
    summary: dict[str, Any], index: int, low: BackfillBound, high: BackfillBound
) -> None:
    summary["failed_window"] = index
    summary["failed_window_bounds"] = {"low": low, "high": high}


def _run_backfill_body(
    *,
    sync: SyncConfig,
    source: Source,
    destination: Destination | StagedDestination,
    profile: ProfileConfigLike,
    project_dir: Path,
    dry_run: bool,
    state_manager: StateStore | None,
    watermark_storage: WatermarkStorage | None,
    cursor_value_override: str | None,
    stop_event: threading.Event | None,
    compute_diff: bool,
    diff_limit: int,
    diff_fields: list[str] | None,
    started_at: str,
    t0: float,
    total_result: SyncResult,
    observer: SyncObserver,
    tracer: Any,
    extract_limit: int | None = None,
    vars: dict[str, Any] | None = None,
    project_vars: dict[str, Any] | None = None,
    query_tagging: QueryTaggingConfig | None = None,
    idempotency_ledger: IdempotencyLedger | None = None,
    audit_trail: ComplianceAuditTrail | None = None,
    audit_fields: list[str] | None = None,
    exact: bool = False,
    backfill_start: str | int | None = None,
    backfill_end: str | int | None = None,
    ai_client: AiClient | None = None,
    ai_client_owned: bool = False,
    ai_cache: AiCacheStore | None = None,
    ai_batch: AiBatchStore | None = None,
    ai_batch_clock: Callable[[], datetime] | None = None,
    ai_batch_sleep: Callable[[float], None] | None = None,
    group_summary_artifact_writer: Callable[..., str] | None = None,
    narrative_artifact_writer: Callable[..., str] | None = None,
    ai_preview: bool = False,
    allow_ai_execution: bool = False,
    generate_ai: bool = False,
    ai_entry_point: str = "library",
    ai_parent_context: Any = None,
    cache_warning_reporter: _AiCacheWarningReporter | None = None,
    sync_run_id: str | None = None,
    pre_extract_hook_already_run: bool = False,
    pre_extract_hook_outcomes: list[HookStatementOutcome] | None = None,
) -> SyncResult:
    """Plan and execute ADR 0021 windows sequentially around the existing body."""
    del cursor_value_override, compute_diff, extract_limit, exact
    config = sync.sync.backfill
    assert config is not None
    cursor_field = sync.sync.cursor_field
    assert cursor_field is not None

    checkpoint_reader = getattr(observer, "read_window_checkpoint", None)
    if not callable(checkpoint_reader):
        raise RuntimeError(
            "sync.backfill requires its designated checkpoint observer to read resume state."
        )
    stored, _stored_boundary = checkpoint_reader(sync.name)

    configured_start = canonicalize_bound(config.start, field_name="sync.backfill.start")
    durable_checkpoint = (
        _coerce_checkpoint(stored, configured_start) if stored is not None else None
    )
    cli_start, cli_end = parse_cli_range(configured_start, backfill_start, backfill_end)
    operator_replay = cli_start is not None or cli_end is not None
    if (
        operator_replay
        and idempotency_ledger is not None
        and resolve_idempotency_key_template(sync) is not None
        and not isinstance(idempotency_ledger, RenewingIdempotencyLedger)
    ):
        raise RuntimeError(
            "Explicit backfill range replay with an idempotency ledger requires "
            "the additive renew_delivered capability; refusing before extraction "
            "because an old delivery mark could otherwise be pruned immediately."
        )
    effective_start = durable_checkpoint if durable_checkpoint is not None else configured_start
    watermark_lag: str | None = None
    if cli_start is not None:
        # An explicit start beats the checkpoint and the config. Lag is not applied to
        # CLI range overrides. Starting below the checkpoint is a bounded replay: the
        # never-regress rule keeps the durable checkpoint where it is.
        effective_start = cli_start
    elif (
        durable_checkpoint is not None
        and sync.sync.watermark is not None
        and sync.sync.watermark.lag is not None
    ):
        effective_start = apply_lag_then_clamp(
            configured_start, durable_checkpoint, sync.sync.watermark.lag
        )
        watermark_lag = str(sync.sync.watermark.lag)

    if not is_sql_source_profile(profile) and not is_window_capable(source):
        raise NotImplementedError(
            f"sync.backfill is not supported by {type(source).__name__}; non-SQL sources "
            "must implement synchronous extract_window(query, profile, low, high)."
        )

    summary: dict[str, Any] = {
        "requested_start": configured_start,
        "effective_start": effective_start,
        "ceiling": None,
        "window": config.window,
        "windows_planned": 0,
        "windows_completed": 0,
        "failed_window": None,
        "final_checkpoint": stored,
        "ledger_bypassed": operator_replay,
    }
    total_result.backfill = summary

    if cli_end is not None:
        ceiling: BackfillBound | None = cli_end
    elif config.end is not None:
        ceiling = canonicalize_bound(config.end, field_name="sync.backfill.end")
    elif isinstance(config.window, int):
        if dry_run:
            raise ValueError(
                "A numeric sync.backfill dry-run needs --backfill-end or configured "
                "sync.backfill.end; discovering an automatic ceiling would query the source, "
                "but window-plan preview is source-query-free."
            )
        resolved_model = resolve_model_ref(
            sync.model,
            project_dir,
            profile,
            cursor_field,
            vars=vars,
            dbt_relation_name=sync._dbt_relation_name,
            dbt_manifest_resolved=sync._dbt_contract_resolved,
            sync_name=sync.name,
            windowed_backfill=True,
        )
        ceiling = snapshot_numeric_ceiling(
            source, resolved_model, profile, cursor_field, query_tags=None
        )
    else:
        ceiling = canonicalize_bound(started_at, field_name="sync.backfill run ceiling")

    windows = (
        list(plan_windows(effective_start, ceiling, config.window)) if ceiling is not None else []
    )
    final_checkpoint = stored
    summary["ceiling"] = ceiling
    summary["windows_planned"] = len(windows)
    total_result.watermark_source = (
        "cli" if cli_start is not None else ("storage" if stored is not None else "config")
    )
    total_result.cursor_value_used = _stringify_cursor_value(effective_start)
    total_result.watermark_lag = watermark_lag

    if dry_run:
        _run_pre_extract_hook(
            sync=sync,
            source=source,
            profile=profile,
            query_tags=None,
            project_vars=project_vars,
            dry_run=True,
            exact=False,
            skipped=True,
            result=total_result,
            observer=observer,
        )
        for index, bounds in enumerate(windows):
            low, high = bounds
            window_result = SyncResult(
                run_id=total_result.run_id,
                sync_run_id=total_result.sync_run_id,
                dry_run=True,
            )
            with safe_start_as_current_span(
                tracer,
                "drt.sync.backfill.window",
                record_exception=False,
                set_status_on_exception=False,
            ) as window_span:
                _window_event(observer, "window_started", sync.name, index, low, high)
                _set_backfill_window_span_attributes(
                    window_span, index=index, low=low, high=high, result=window_result
                )
                _set_span_status_best_effort(window_span, ok=True)
                _window_event(
                    observer,
                    "window_completed",
                    sync.name,
                    index,
                    low,
                    high,
                    window_result,
                )
            total_result.windows.append(
                {
                    "index": index,
                    "low": low,
                    "high": high,
                    "rows_extracted": 0,
                    "rows_synced": 0,
                    "rows_failed": 0,
                    "rows_skipped": 0,
                    "status": "planned",
                    "checkpoint": "not_written",
                    "duration_seconds": 0.0,
                }
            )
        total_result.duration_seconds = round(time.perf_counter() - t0, 3)
        observer.on_sync_completed(
            sync.name, total_result, started_at, final_checkpoint, cursor_field
        )
        return total_result

    for index, bounds in enumerate(windows):
        low, high = bounds
        if isinstance(destination, OutcomeAwareFinalizer):
            # Each backfill window has its own commit/abort lifecycle. A
            # successful earlier window must not make a later incomplete
            # window look as though it already committed.
            sync.sync._outcome_aware_commit_attempted = False
            sync.sync._outcome_aware_commit_succeeded = False
        if stop_event is not None and stop_event.is_set():
            total_result.interrupted = True
            observer.on_interrupted(sync.name, 0)
            _mark_failed_backfill_window(summary, index, low, high)
            _flush_uncheckpointed_window(observer, sync.name, total_result, original_error=None)
            break

        window_started_at = time.perf_counter()
        _window_event(observer, "window_started", sync.name, index, low, high)
        window_result = SyncResult(
            run_id=total_result.run_id,
            sync_run_id=total_result.sync_run_id,
            dry_run=dry_run,
        )
        with safe_start_as_current_span(
            tracer,
            "drt.sync.backfill.window",
            record_exception=False,
            set_status_on_exception=False,
        ) as window_span:
            try:
                _run_sync_body(
                    sync=sync,
                    source=source,
                    destination=destination,
                    profile=profile,
                    project_dir=project_dir,
                    dry_run=dry_run,
                    state_manager=state_manager,
                    watermark_storage=watermark_storage,
                    cursor_value_override=None,
                    stop_event=stop_event,
                    compute_diff=False,
                    diff_limit=diff_limit,
                    diff_fields=None,
                    started_at=started_at,
                    t0=window_started_at,
                    total_result=window_result,
                    observer=observer,
                    tracer=tracer,
                    vars=vars,
                    project_vars=project_vars,
                    query_tagging=query_tagging,
                    idempotency_ledger=idempotency_ledger,
                    audit_trail=audit_trail,
                    audit_fields=audit_fields,
                    window_bounds=bounds,
                    bypass_idempotency_filter=operator_replay,
                    renew_idempotency_marks=operator_replay,
                    notify_completion=False,
                    ai_client=ai_client,
                    ai_client_owned=ai_client_owned,
                    ai_cache=ai_cache,
                    ai_preview=ai_preview,
                    allow_ai_execution=allow_ai_execution,
                    ai_parent_context=ai_parent_context,
                    ai_batch_clock=ai_batch_clock,
                    ai_batch_sleep=ai_batch_sleep,
                    group_summary_artifact_writer=group_summary_artifact_writer,
                    narrative_artifact_writer=narrative_artifact_writer,
                    cache_warning_reporter=cache_warning_reporter,
                )
            except BaseException as exc:
                _accumulate_result(total_result, window_result)
                detail = {
                    "index": index,
                    "low": low,
                    "high": high,
                    "rows_extracted": window_result.rows_extracted,
                    "rows_synced": window_result.success,
                    "rows_failed": window_result.failed,
                    "rows_skipped": window_result.skipped,
                    "status": "failed",
                    "checkpoint": "not_written",
                    "duration_seconds": round(time.perf_counter() - window_started_at, 3),
                }
                total_result.windows.append(detail)
                _mark_failed_backfill_window(summary, index, low, high)
                _set_backfill_window_span_attributes(
                    window_span, index=index, low=low, high=high, result=window_result
                )
                _set_span_status_best_effort(window_span, ok=False)
                _window_event(observer, "window_failed", sync.name, index, low, high, exc)
                _flush_uncheckpointed_window(observer, sync.name, total_result, original_error=exc)
                raise

            _accumulate_result(total_result, window_result)
            window_succeeded = window_result._stream_consumed and not window_result.interrupted
            if sync.sync.on_error == "fail" and window_result.failed:
                window_succeeded = False

            detail = {
                "index": index,
                "low": low,
                "high": high,
                "rows_extracted": window_result.rows_extracted,
                "rows_synced": window_result.success,
                "rows_failed": window_result.failed,
                "rows_skipped": window_result.skipped,
                "status": "success" if window_succeeded else "failed",
                "checkpoint": "not_written",
                "duration_seconds": round(time.perf_counter() - window_started_at, 3),
            }
            total_result.windows.append(detail)
            _set_backfill_window_span_attributes(
                window_span, index=index, low=low, high=high, result=window_result
            )
            if not window_succeeded:
                _mark_failed_backfill_window(summary, index, low, high)
                _set_span_status_best_effort(window_span, ok=False)
                _window_event(observer, "window_failed", sync.name, index, low, high, None)
                _flush_uncheckpointed_window(observer, sync.name, total_result, original_error=None)
                break

            try:
                boundary_flusher = getattr(observer, "flush_window", None)
                if callable(boundary_flusher):
                    boundary_flusher(sync.name)
                if isinstance(destination, PendingFlushCapable):
                    with _stage_ctx("destination"):
                        destination.flush_pending()
                    if not isinstance(destination, OutcomeAwareFinalizer):
                        delivered_at = datetime.now(timezone.utc).isoformat()
                        _record_confirmed_delivery(
                            idempotency_ledger=idempotency_ledger,
                            audit_trail=audit_trail,
                            sync_name=sync.name,
                            run_id=total_result.run_id,
                            sync_run_id=total_result.sync_run_id,
                            destination_type=sync.destination.type,
                            delivered_keys=window_result._deferred_ledger_keys,
                            audit_entries=window_result._deferred_audit_entries,
                            delivered_at=delivered_at,
                            renew_idempotency_marks=operator_replay,
                        )
                checkpoint_writer = getattr(observer, "checkpoint_window", None)
                if not callable(checkpoint_writer):
                    raise RuntimeError("The designated checkpoint observer is unavailable.")
                final_checkpoint = checkpoint_writer(
                    sync.name, started_at, total_result, cursor_field, high
                )
            except BaseException as exc:
                detail["status"] = "failed"
                detail["checkpoint"] = "failed"
                _mark_failed_backfill_window(summary, index, low, high)
                _set_span_status_best_effort(window_span, ok=False)
                _window_event(observer, "window_failed", sync.name, index, low, high, exc)
                raise
            detail["checkpoint"] = "written"
            summary["final_checkpoint"] = final_checkpoint
            summary["windows_completed"] = int(summary["windows_completed"]) + 1
            _set_span_status_best_effort(window_span, ok=True)
            _window_event(observer, "window_completed", sync.name, index, low, high, window_result)

    total_result.duration_seconds = round(time.perf_counter() - t0, 3)
    observer.on_sync_completed(sync.name, total_result, started_at, final_checkpoint, cursor_field)
    return total_result


def _record_hook_outcome(
    result: SyncResult,
    observer: SyncObserver,
    sync_name: str,
    outcome: HookStatementOutcome,
) -> None:
    result.hook_outcomes.append(outcome.to_safe_dict())
    with safe_start_as_current_span(get_tracer(), "drt.sync.hook") as hook_span:
        hook_span.set_attribute("hook.phase", outcome.phase)
        hook_span.set_attribute("hook.statement_index", outcome.index)
        hook_span.set_attribute("hook.status", outcome.status)
        hook_span.set_attribute("hook.duration_seconds", outcome.duration_seconds)
        if outcome.error_code is not None:
            hook_span.set_attribute("hook.error_code", outcome.error_code)
    _notify_hook_observer(
        observer, "on_hook_outcome", sync_name, outcome.phase, outcome.index, outcome.status
    )
    _notify_hook_observer(observer, "on_hook_outcome_detail", sync_name, outcome.to_safe_dict())


def _notify_hook_observer(
    observer: SyncObserver, method: str, sync_name: str, *args: object
) -> None:
    """Deliver an optional hook event; an observer failure never affects the sync."""
    event = getattr(observer, method, None)
    if not callable(event):
        return
    try:
        event(sync_name, *args)
    except Exception as exc:  # noqa: BLE001 — additive event is fire-and-forget
        # A broken warning sink is ignored too; the engine does not log directly.
        with contextlib.suppress(Exception):
            observer.on_warning(sync_name, f"Hook observer failure: {type(exc).__name__}.")


def _attach_hook_failure_metadata(exc: BaseException, result: SyncResult) -> None:
    """Carry bounded partial counts/outcomes across a raised post-load error."""
    metadata = {
        "status": "partial",
        "rows_extracted": result.rows_extracted,
        "rows_synced": result.success,
        "rows_failed": result.failed,
        "rows_skipped": result.skipped,
        "sync_run_id": result.sync_run_id,
        "hook_outcomes": [dict(outcome) for outcome in result.hook_outcomes],
        "warnings": list(result.warnings),
    }
    try:
        setattr(exc, "_drt_hook_failure", metadata)
    except Exception:  # noqa: BLE001 — metadata must never replace the hook error
        pass


def hook_failure_metadata(exc: BaseException) -> dict[str, Any] | None:
    """Return sanitized structured metadata attached to a post-load failure."""
    metadata = getattr(exc, "_drt_hook_failure", None)
    return metadata if isinstance(metadata, dict) else None


_POST_LOAD_REPLAY_WARNING = (
    "post_load hook completed before the sync failed; retry/replay may execute its "
    "side effects again (hooks are at-least-once)."
)


def _mark_post_load_replay_warning(
    exc: BaseException,
    result: SyncResult,
    observer: SyncObserver,
    sync_name: str,
) -> None:
    """Carry a completed hook's replay risk across a later raised failure."""
    if not getattr(result, "_post_load_hook_completed", False):
        return
    if _POST_LOAD_REPLAY_WARNING not in result.warnings:
        result.warnings.append(_POST_LOAD_REPLAY_WARNING)
        try:
            observer.on_warning(sync_name, _POST_LOAD_REPLAY_WARNING)
        except Exception:
            # The warning is advisory; never let a broken observer replace the
            # failure whose replay risk it is reporting.
            pass
    _attach_hook_failure_metadata(exc, result)


def execute_pre_extract_hook(
    *,
    sync: SyncConfig,
    source: Source,
    profile: ProfileConfigLike,
    query_tags: dict[str, str] | None,
    project_vars: dict[str, Any] | None,
    run_id: str,
    sync_run_id: str,
) -> list[HookStatementOutcome]:
    """Execute the source pre-hook once and return only safe outcomes.

    Apply uses this after the plan claim and before its second, hook-free
    verification. The normal engine path below uses the same executor and
    records the returned outcomes on the sync result.
    """
    statements = sync.sync.hooks.pre_extract if sync.sync.hooks is not None else None
    if not statements:
        return []
    phase: HookPhase = "pre_extract"
    if not is_sql_hook_capable(source):
        raise SqlHookExecutionError(
            HookStatementOutcome(phase, 1, "failed", 0.0, "unsupported_source_capability")
        ) from None

    rendered: list[HookExecutionStatement] = []
    for index, statement in enumerate(statements, start=1):
        try:
            sql = render_hook_sql(
                statement,
                phase,
                run_id=run_id,
                rows_synced=0,
                status="running",
                project_variables=project_vars,
                sync_name=sync.name,
                sync_run_id=sync_run_id,
            )
        except BaseException as exc:
            raise SqlHookExecutionError(
                HookStatementOutcome(phase, index, "failed", 0.0, f"render:{type(exc).__name__}")
            ) from None
        rendered.append(HookExecutionStatement(sql, statement.timeout_seconds))

    try:
        outcomes = source.execute_hook(rendered, profile, {"phase": phase}, query_tags)
    except SqlHookExecutionError as exc:
        raise SqlHookExecutionError(
            _sanitize_hook_exception_outcome(exc, phase=phase, index=1)
        ) from None
    except Exception as exc:
        raise SqlHookExecutionError(
            HookStatementOutcome(phase, 1, "failed", 0.0, type(exc).__name__)
        ) from None
    except BaseException:
        raise
    if not _valid_pre_extract_outcomes(outcomes, len(rendered), phase):
        raise SqlHookExecutionError(
            HookStatementOutcome(phase, 1, "failed", 0.0, "hook_outcome_invalid")
        ) from None
    return outcomes


def _run_pre_extract_hook(
    *,
    sync: SyncConfig,
    source: Source,
    profile: ProfileConfigLike,
    query_tags: dict[str, str] | None,
    project_vars: dict[str, Any] | None,
    dry_run: bool,
    exact: bool,
    skipped: bool,
    result: SyncResult,
    observer: SyncObserver,
) -> None:
    statements = sync.sync.hooks.pre_extract if sync.sync.hooks is not None else None
    if not statements:
        return

    phase: HookPhase = "pre_extract"
    if dry_run or exact or skipped:
        for index in range(1, len(statements) + 1):
            _record_hook_outcome(
                result,
                observer,
                sync.name,
                HookStatementOutcome(phase, index, "skipped", 0.0),
            )
        return

    try:
        outcomes = execute_pre_extract_hook(
            sync=sync,
            source=source,
            profile=profile,
            query_tags=query_tags,
            project_vars=project_vars,
            run_id=result.run_id or new_correlation_id(),
            sync_run_id=result.sync_run_id or new_correlation_id(),
        )
    except SqlHookExecutionError as exc:
        outcome = _sanitize_hook_exception_outcome(exc, phase=phase, index=1)
        _record_hook_outcome(result, observer, sync.name, outcome)
        raise SqlHookExecutionError(outcome) from None
    for outcome in outcomes:
        _record_hook_outcome(result, observer, sync.name, outcome)


def _run_post_load_hook(
    *,
    sync: SyncConfig,
    destination: Destination | StagedDestination,
    query_tags: dict[str, str] | None,
    project_vars: dict[str, Any] | None,
    dry_run: bool,
    skipped: bool,
    result: SyncResult,
    observer: SyncObserver,
) -> None:
    statements = sync.sync.hooks.post_load if sync.sync.hooks is not None else None
    if not statements:
        return

    phase: HookPhase = "post_load"
    if dry_run or skipped:
        for index in range(1, len(statements) + 1):
            _record_hook_outcome(
                result,
                observer,
                sync.name,
                HookStatementOutcome(phase, index, "skipped", 0.0),
            )
        return

    if not is_sql_hook_destination(destination):
        outcome = HookStatementOutcome(
            phase, 1, "failed", 0.0, "unsupported_destination_capability"
        )
        _record_hook_outcome(result, observer, sync.name, outcome)
        raise SqlHookExecutionError(outcome) from None

    status: Literal["success", "partial"] = "partial" if result.failed else "success"
    rendered: list[HookExecutionStatement] = []
    for index, statement in enumerate(statements, start=1):
        try:
            sql = render_hook_sql(
                statement,
                phase,
                run_id=result.run_id or new_correlation_id(),
                rows_synced=result.success,
                status=status,
                project_variables=project_vars,
                sync_name=sync.name,
                sync_run_id=result.sync_run_id or new_correlation_id(),
            )
        except BaseException as exc:
            outcome = HookStatementOutcome(
                phase, index, "failed", 0.0, f"render:{type(exc).__name__}"
            )
            _record_hook_outcome(result, observer, sync.name, outcome)
            raise SqlHookExecutionError(outcome) from None
        rendered.append(HookExecutionStatement(sql, statement.timeout_seconds))

    post_tags = query_tags
    if query_tags is not None and result.sync_run_id is not None:
        # The engine's execution id wins over a configured extra tag of the same
        # name: a mislabelled id would break joins to history and audit rows.
        post_tags = {**query_tags, "sync_run_id": result.sync_run_id}

    try:
        hook_context = {"phase": phase}
        outcomes = destination.execute_hook(rendered, sync.destination, hook_context, post_tags)
    except SqlHookExecutionError as exc:
        safe_outcome = _sanitize_hook_exception_outcome(exc, phase=phase, index=1)
        _record_hook_outcome(result, observer, sync.name, safe_outcome)
        raise SqlHookExecutionError(safe_outcome) from None
    except Exception as exc:
        outcome = HookStatementOutcome(phase, 1, "failed", 0.0, type(exc).__name__)
        _record_hook_outcome(result, observer, sync.name, outcome)
        raise SqlHookExecutionError(outcome) from None
    except BaseException:
        raise

    if not _valid_pre_extract_outcomes(outcomes, len(rendered), phase):
        outcome = HookStatementOutcome(phase, 1, "failed", 0.0, "hook_outcome_invalid")
        _record_hook_outcome(result, observer, sync.name, outcome)
        raise SqlHookExecutionError(outcome) from None
    for outcome in outcomes:
        _record_hook_outcome(result, observer, sync.name, outcome)


def _valid_pre_extract_outcomes(outcomes: object, statement_count: int, phase: HookPhase) -> bool:
    """Require a complete, ordered, all-success capability result."""
    if not isinstance(outcomes, list) or len(outcomes) != statement_count:
        return False
    for expected_index, outcome in enumerate(outcomes, start=1):
        if not isinstance(outcome, HookStatementOutcome):
            return False
        if (
            outcome.phase != phase
            or outcome.index != expected_index
            or outcome.status != "success"
            or outcome.error_code is not None
        ):
            return False
    return True


def _sanitize_hook_exception_outcome(
    exc: SqlHookExecutionError, *, phase: HookPhase, index: int
) -> HookStatementOutcome:
    """Copy a capability error into the engine-owned, content-free shape."""
    raw = getattr(exc, "outcome", None)
    if not isinstance(raw, HookStatementOutcome):
        return HookStatementOutcome(phase, index, "failed", 0.0, "hook_execution_failed")
    status = raw.status if raw.status in {"failed", "timeout", "unknown"} else "failed"
    safe_index = raw.index if isinstance(raw.index, int) and raw.index > 0 else index
    return SqlHookExecutionError(
        HookStatementOutcome(phase, safe_index, status, raw.duration_seconds, raw.error_code)
    ).outcome


def _run_sync_body(
    *,
    sync: SyncConfig,
    source: Source,
    destination: Destination | StagedDestination,
    profile: ProfileConfigLike,
    project_dir: Path,
    dry_run: bool,
    state_manager: StateStore | None,
    watermark_storage: WatermarkStorage | None,
    cursor_value_override: str | None,
    stop_event: threading.Event | None,
    compute_diff: bool,
    diff_limit: int,
    diff_fields: list[str] | None,
    started_at: str,
    t0: float,
    total_result: SyncResult,
    observer: SyncObserver,
    tracer: Any,
    extract_limit: int | None = None,
    vars: dict[str, Any] | None = None,
    project_vars: dict[str, Any] | None = None,
    query_tagging: QueryTaggingConfig | None = None,
    idempotency_ledger: IdempotencyLedger | None = None,
    audit_trail: ComplianceAuditTrail | None = None,
    audit_fields: list[str] | None = None,
    exact: bool = False,
    window_bounds: BackfillWindow | None = None,
    bypass_idempotency_filter: bool = False,
    renew_idempotency_marks: bool = False,
    notify_completion: bool = True,
    ai_client: AiClient | None = None,
    ai_client_owned: bool = False,
    ai_cache: AiCacheStore | None = None,
    ai_batch: AiBatchStore | None = None,
    ai_batch_clock: Callable[[], datetime] | None = None,
    ai_batch_sleep: Callable[[float], None] | None = None,
    group_summary_artifact_writer: Callable[..., str] | None = None,
    narrative_artifact_writer: Callable[..., str] | None = None,
    ai_preview: bool = False,
    allow_ai_execution: bool = False,
    generate_ai: bool = False,
    ai_entry_point: str = "library",
    ai_parent_context: Any = None,
    cache_warning_reporter: _AiCacheWarningReporter | None = None,
    pre_extract_hook_already_run: bool = False,
    pre_extract_hook_outcomes: list[HookStatementOutcome] | None = None,
) -> SyncResult:
    """Inner body of run_sync. Mutates `total_result` in place so the outer
    finally-block can read partial results when an exception propagates.
    """
    # Advanced-mode / match_policy fail-fast (#1042 / #757): a destination
    # that doesn't implement the configured behaviour must error loudly,
    # never silently ignore it. Pure capability checks — no I/O — so they stay
    # inside the engine boundary.
    _check_mode_supported(sync.sync.mode, destination)
    _check_match_policy_supported(sync.sync.match_policy, destination)
    _check_write_policy_supported(sync.sync, destination)
    # SyncOptions can be reused across invocations. Reset the private
    # finalize-time signals before extraction, then narrow them as the run
    # observes interruption or an incomplete/failed load.
    sync.sync._interrupted = False
    sync.sync._mirror_finalize_allowed = True

    # Load last cursor value for incremental syncs (fallback chain)
    # Exact replay consumes a destination-facing snapshot, not a source read.
    # Its rows may have had the source cursor renamed, masked, or removed, so
    # deriving a new source watermark from them is invalid. Keep cursor
    # resolution and tracking entirely off. The persisting observer still
    # records run status/counts, while preserving the prior cursor unchanged.
    cursor_field = sync.sync.cursor_field if sync.sync.mode == "incremental" and not exact else None
    last_cursor_value: str | None = None
    watermark_source: str | None = None  # "cli_override" | "storage" | "default_value"

    if cursor_field and window_bounds is not None:
        last_cursor_value = _stringify_cursor_value(window_bounds[0])
        watermark_source = "storage"
    elif cursor_field:
        # 1. CLI override (highest priority — backfill / recovery)
        if cursor_value_override is not None:
            last_cursor_value = cursor_value_override
            watermark_source = "cli_override"
            observer.on_watermark_resolved(sync.name, "cli_override", last_cursor_value)
        # 2. Watermark storage (GCS / BigQuery / local)
        elif watermark_storage:
            stored = watermark_storage.get(sync.name)
            if stored is not None:
                last_cursor_value = stored
                watermark_source = "storage"
                observer.on_watermark_resolved(sync.name, "storage", last_cursor_value)
        # 3. State manager fallback (local .drt/state.json)
        elif state_manager:
            prev = state_manager.get_last_sync(sync.name)
            if prev and prev.last_cursor_value is not None:
                last_cursor_value = prev.last_cursor_value
                watermark_source = "storage"

        # 4. default_value from watermark config
        wm = sync.sync.watermark
        if last_cursor_value is None and wm and wm.default_value is not None:
            last_cursor_value = wm.default_value
            watermark_source = "default_value"
            observer.on_watermark_resolved(sync.name, "default_value", last_cursor_value)

    # The durable watermark from BEFORE this run, ignoring any --cursor-value
    # override — used as the #1074 failure-path rollback target, never as
    # the extraction predicate. A CLI override is documented as a one-run
    # value ("backfill/recovery"); persisting it as durable state on a
    # *failed* run would silently replace the real watermark with the
    # override — a failed historical backfill could roll a recent watermark
    # back years (caught in Codex review on #1083). When no override is in
    # play, last_cursor_value already IS the durable value, so no extra read
    # is needed.
    # dry_run never persists (StatePersistingObserver.on_sync_completed
    # returns immediately on result.dry_run — #978), so this value is never
    # actually used for one; skip the read entirely rather than making a
    # preview depend on a remote watermark backend being reachable (round
    # 6, Codex review — a backfill/recovery *preview* using --cursor-value
    # previously needed no durable-storage access at all, and shouldn't
    # start needing it just because #1083 added a fallback target that a
    # dry run will never reach).
    durable_cursor_value: str | None
    if cursor_field and cursor_value_override is not None and not dry_run:
        durable_cursor_value = None
        if watermark_storage:
            durable_cursor_value = watermark_storage.get(sync.name)
        elif state_manager:
            prev = state_manager.get_last_sync(sync.name)
            durable_cursor_value = prev.last_cursor_value if prev else None
        if durable_cursor_value is None:
            wm_durable = sync.sync.watermark
            if wm_durable and wm_durable.default_value is not None:
                durable_cursor_value = wm_durable.default_value
    else:
        durable_cursor_value = last_cursor_value

    # Overlap window (#759): widen the *read* window by watermark.lag so
    # late-arriving rows are re-synced. Storage-sourced watermarks only —
    # CLI overrides are exact by contract and default_value already marks a
    # user-chosen start. Only the extraction predicate sees the lagged value;
    # new_cursor_value below seeds from the unlagged watermark, so the
    # persisted watermark can never regress (e.g. on an empty run).
    effective_cursor_value = last_cursor_value
    watermark_lag_applied: str | None = None
    wm_cfg = sync.sync.watermark
    if (
        last_cursor_value is not None
        and watermark_source == "storage"
        and window_bounds is None
        and wm_cfg is not None
        and wm_cfg.lag is not None
    ):
        effective_cursor_value = _apply_watermark_lag(last_cursor_value, wm_cfg.lag)
        if effective_cursor_value != last_cursor_value:
            watermark_lag_applied = str(wm_cfg.lag)
            observer.on_watermark_resolved(sync.name, "storage_lag", effective_cursor_value)

    if window_bounds is not None and is_sql_source_profile(profile):
        assert cursor_field is not None
        query = resolve_windowed_model_ref(
            sync.model,
            project_dir,
            profile,
            cursor_field,
            window_bounds[0],
            window_bounds[1],
            sync_name=sync.name,
            vars=vars,
            dbt_relation_name=sync._dbt_relation_name,
            dbt_manifest_resolved=sync._dbt_contract_resolved,
        )
    else:
        query = resolve_model_ref(
            sync.model,
            project_dir,
            profile,
            cursor_field,
            effective_cursor_value,
            vars=vars,
            dbt_relation_name=sync._dbt_relation_name,
            dbt_manifest_resolved=sync._dbt_contract_resolved,
            sync_name=sync.name if window_bounds is not None else None,
            windowed_backfill=window_bounds is not None,
        )

    # Query tagging (#768): cost attribution needs *some* way to tell one
    # sync's queries apart from another's in the warehouse's own query
    # history, and every query drt issues arrives anonymous without this.
    # ``query_tags`` carries the raw payload to connectors with a native
    # mechanism (BigQuery job labels, Snowflake QUERY_TAG, Databricks
    # session tags); the SQL comment is the universal fallback, baked
    # directly into ``query`` here so it works for every dialect with zero
    # per-connector support required. Pure string/dict work — no I/O — so
    # this stays inside the Rust-boundary-safe engine.
    #
    # Also stashed on ``sync.sync._query_tags`` (a ``SyncOptions`` private
    # attr, same smuggling pattern ``_sync_name`` already uses for tracked
    # mirror, #686) so the destination side can render the same payload —
    # the ``Destination`` Protocol only receives ``sync_options``, not this
    # local variable.
    query_tags: dict[str, str] | None = None
    if query_tagging is None or query_tagging.enabled:
        extra = query_tagging.extra if query_tagging else {}
        query_tags = build_query_tags(sync.name, new_run_id(), extra)
        query = f"{render_comment_header(query_tags)}\n{query}"
    sync.sync._query_tags = query_tags

    if not pre_extract_hook_already_run:
        _run_pre_extract_hook(
            sync=sync,
            source=source,
            profile=profile,
            query_tags=query_tags,
            project_vars=project_vars,
            dry_run=dry_run,
            exact=exact,
            skipped=window_bounds is not None,
            result=total_result,
            observer=observer,
        )

    # Source extraction wrapped via generator helper so exceptions raised
    # during iteration (not just the initial call) carry stage="source" (#544).
    # IncrementalSource capability (#767) receives the same lag-adjusted
    # cursor (#759) the SQL predicate uses — one effective read window.
    #
    # incremental_strategy: diff (#755) takes a structurally different path:
    # SnapshotDiffSource.extract_snapshot_diff() classifies rows up front
    # instead of the engine filtering a single stream by cursor. added +
    # changed are chained into one flat iterator so everything below this
    # point (batching, transforms, load) is unchanged; removed_keys is
    # drained eagerly (bounded by the removed set, not the table — see
    # SnapshotDiffResult) for SyncResult.diff_removed_keys and
    # mirror.strategy: diff's destination-side finalize pass.
    contract = sync.contract if sync.columns is not None else None
    contract_checked = False
    contract_failed = False
    diff_removed_keys: list[dict[str, Any]] | None = None
    if sync.sync.incremental_strategy == "diff":
        if not isinstance(source, SnapshotDiffSource):
            raise NotImplementedError(
                f"sync.incremental_strategy: diff is not supported by "
                f"{type(source).__name__} — supported sources are Postgres, "
                "Snowflake, Databricks, and BigQuery (#755/#1112/#1114/#1113)."
            )
        key_columns = getattr(sync.destination, "upsert_key", None)
        if not key_columns:
            raise ValueError(
                "sync.incremental_strategy: diff requires destination.upsert_key "
                "— it's the join key between this run's snapshot and the "
                "previous one, and the columns reported in diff_removed_keys."
            )
        assert sync.sync.diff is not None  # guaranteed by SyncOptions' validator
        with _stage_ctx("source"):
            diff_result = source.extract_snapshot_diff(
                query,
                profile,
                sync_name=sync.name,
                key_columns=key_columns,
                hash_columns=sync.sync.diff.hash_columns,
                query_tags=query_tags,
            )
            diff_records = chain(diff_result.added, diff_result.changed)
            # The added/changed streams do not contain unchanged rows. Check
            # the newly extracted full snapshot first so a removal-only diff
            # cannot bypass the contract and reach a destructive finalizer.
            if contract is not None and contract.enforced:
                snapshot_sample = list(getattr(diff_result, "snapshot_sample", None) or ())
                snapshot_columns = getattr(diff_result, "snapshot_columns", None)
                if not snapshot_sample and snapshot_columns is not None:
                    # An empty snapshot has no values to type-check, but its
                    # scratch table still has a schema. Nulls are compatible
                    # with every portable type, so this checks missing/extra
                    # names without inventing value types.
                    snapshot_sample = [dict.fromkeys(snapshot_columns)]
                if snapshot_sample:
                    assert sync.columns is not None
                    contract_check = check_contract(
                        snapshot_sample, sync.columns, contract.on_extra_columns
                    )
                    if not contract_check.passed:
                        contract_failed = True
                        total_result.failed += 1
                        total_result.errors.append(contract_check.message())
                elif snapshot_columns is None:
                    try:
                        first_diff_record = next(diff_records)
                    except StopIteration:
                        contract_failed = True
                        total_result.failed += 1
                        total_result.errors.append(
                            "Column contract validation failed closed: the diff source "
                            "returned no added or changed rows and provided neither "
                            "snapshot_sample nor snapshot_columns. Update the source to "
                            "return snapshot_columns or disable the contract."
                        )
                    else:
                        diff_records = chain((first_diff_record,), diff_records)

            # Masked before SyncResult.diff_removed_keys is populated below,
            # and before the _diff_removed_keys smuggle just underneath —
            # both the removed-keys observability result and
            # _finalize_mirror_diff's destination-side DELETE need the
            # masked value: mask (e.g. `upsert_key: [email]` + `mask: {email:
            # hash}`) means the destination stores the *masked* value for
            # that column, not the raw one these dicts come with straight
            # from the source snapshot comparison — deleting with the raw
            # value would never match the masked row actually sitting there,
            # permanently stranding it. field_mappings intentionally isn't
            # applied here: `key_columns` above is already `upsert_key`
            # (destination-facing) passed straight into the *source* query,
            # so a field_mappings rename of an upsert_key column doesn't fit
            # this strategy's extraction step either, independent of this.
            if not contract_failed:
                diff_removed_keys = apply_mask(list(diff_result.removed_keys), sync.sync.mask)
                # Smuggled to the destination side the same way _query_tags/
                # _sync_name already are (#1110) — mirror.strategy: diff reads
                # this in BaseSqlDestination._finalize_mirror_diff instead of
                # finalize_sync()'s duck-typed signature growing a parameter
                # every other dialect's implementation would have to ignore.
                sync.sync._diff_removed_keys = diff_removed_keys
        records_iter = _wrap_stage_ctx(
            diff_records if not contract_failed else iter(()),
            "source",
        )
    elif window_bounds is not None and not is_sql_source_profile(profile):
        if not is_window_capable(source):
            raise NotImplementedError(
                f"sync.backfill is not supported by {type(source).__name__}; non-SQL "
                "sources must implement synchronous extract_window(query, profile, low, high)."
            )
        low, high = window_bounds
        records_iter = _wrap_stage_ctx(
            source.extract_window(query, profile, low, high, query_tags=query_tags),
            "source",
        )
    else:
        records_iter = _staged_source_iter(
            source,
            query,
            profile,
            cursor_value=effective_cursor_value,
            incremental=cursor_field is not None,
            query_tags=query_tags,
        )

    def _reextract_for_ai() -> Iterator[dict[str, Any]]:
        """Create a fresh source stream after AI preflight consumes the first."""
        nonlocal diff_removed_keys
        if sync.sync.incremental_strategy == "diff":
            assert isinstance(source, SnapshotDiffSource)
            assert sync.sync.diff is not None
            key_columns = getattr(sync.destination, "upsert_key", None)
            assert key_columns
            with _stage_ctx("source"):
                diff_result = source.extract_snapshot_diff(
                    query,
                    profile,
                    sync_name=sync.name,
                    key_columns=key_columns,
                    hash_columns=sync.sync.diff.hash_columns,
                    query_tags=query_tags,
                )
            diff_removed_keys = apply_mask(list(diff_result.removed_keys), sync.sync.mask)
            return _wrap_stage_ctx(
                chain(diff_result.added, diff_result.changed),
                "source",
            )
        if window_bounds is not None and not is_sql_source_profile(profile):
            assert is_window_capable(source)
            low, high = window_bounds
            return _wrap_stage_ctx(
                source.extract_window(query, profile, low, high, query_tags=query_tags),
                "source",
            )
        return _staged_source_iter(
            source,
            query,
            profile,
            cursor_value=effective_cursor_value,
            incremental=cursor_field is not None,
            query_tags=query_tags,
        )

    # Sampling (#774): cap extraction engine-side — dialect-agnostic (works
    # for REST/file sources and avoids per-dialect LIMIT/TOP SQL rendering).
    if extract_limit is not None:
        records_iter = islice(records_iter, extract_limit)

    # A reviewed plan reads the source once: the rows that pass the checks are
    # exactly the rows the model sees, even if the source changes meanwhile.
    reviewed_rows: list[dict[str, Any]] | None = None
    if generate_ai and sync.sync.ai is not None:
        cap = sync.sync._plan_payload_max_rows or 10_000
        reviewed_rows = list(islice(records_iter, cap + 1))
        if len(reviewed_rows) > cap:
            raise ValueError(
                f"exact replay payload has more than {cap} rows; --max-payload-rows is "
                f"{cap}. No model call was made."
            )
        records_iter = iter(reviewed_rows)
    new_cursor_value: str | None = last_cursor_value
    is_staged = isinstance(destination, StagedDestination)
    staged_count = 0
    staged_records: list[dict[str, Any]] = []
    staged_pre_metadata_records: list[dict[str, Any] | None] = []
    staged_window_cursors: list[BackfillBound | None] = []
    staged_ai_cache_entries: list[AiCacheEntry | None] = []
    staged_ai_cache_identities: list[str | None] = []
    # Outcome-aware commit results use the same batch_index contract as load()
    # results. Keep the complete destination-facing record sequence so a
    # commit-time RowError can be routed to the DLQ after the load calls have
    # already returned.
    commit_records: list[dict[str, Any]] = []
    commit_pre_metadata_records: list[dict[str, Any] | None] = []
    commit_window_cursors: list[BackfillBound | None] = []
    commit_cursor_values: list[Any | None] = []
    commit_deferred_ledger_keys: list[str | None] = []
    commit_deferred_audit_entries: list[AuditEntry | None] = []
    batches_processed = 0
    # 0-based index of each batch handed to ``destination.load()`` — used as
    # the ``batch_index`` attribute on the per-batch ``drt.sync.load`` span.
    load_batch_index = 0
    # When dry_run + compute_diff, accumulate (post-lookup) records to feed
    # the diff engine after extraction completes (#413).
    dry_run_records: list[dict[str, Any]] = []
    narrative_snapshot_records: list[dict[str, Any]] = []
    narrative_snapshot_bytes = 2  # The opening and closing brackets of the canonical array.
    group_summary_records: list[dict[str, Any]] = []
    group_summary_capture_skip_reason: str | None = None
    narrative_capture_skip_reason: str | None = None
    # Exact replay (#1221) needs the full destination-facing snapshot. It is captured only
    # when the CLI planner opts in through this private in-memory signal.
    plan_payload_records: list[dict[str, Any]] | None = (
        [] if dry_run and compute_diff and sync.sync._capture_plan_payload else None
    )
    ai_config = sync.sync.ai
    ai_prompt_file_info: PromptFileInfo | None = None
    ai_prompt_template: str | None = None
    ai_prompt_source: dict[str, Any] | None = None
    ai_template_hash: str | None = None
    if ai_config is not None:
        ai_prompt_template = ai_config.prompt
        ai_prompt_metadata: dict[str, object] | None = (
            {"kind": "file"} if ai_config.prompt_file is not None else {"kind": "inline"}
        )
        if ai_config.narrative is not None:
            narrative_prompt_file = ai_config.narrative._prompt_file_info
            ai_prompt_metadata = (
                narrative_prompt_file.metadata
                if narrative_prompt_file is not None
                else {"kind": "inline"}
            )
    else:
        ai_prompt_metadata = None
    ai_identity_fields = _ai_identity_fields(ai_config, sync.destination) if ai_config else None
    ai_adapter: AiClient | None = None
    ai_spend_budget: _AiSpendBudget | None = None
    ai_batch_rows: list[PreparedAiBatchRow] = []
    ai_batch_resume = False
    ai_batch_lifecycle: AiBatchLifecycle | None = None
    ai_batch_lease_error: AiBatchLeaseError | None = None
    if ai_config is not None:
        input_token_limit_enabled = False
        if ai_config.narrative is None and ai_config.group_by is None:
            input_token_limit_enabled = _ai_input_token_limit_enabled(ai_config)
            ai_adapter = ai_client or get_ai_client(ai_config)
        elif ai_config.narrative is not None and allow_ai_execution and not dry_run:
            ai_adapter = ai_client or get_ai_client(ai_config)
        if ai_adapter is not None and allow_ai_execution and (not dry_run or generate_ai):
            ensure_available = getattr(ai_adapter, "ensure_available", None)
            if callable(ensure_available):
                ensure_available(ai_config)
    # Idempotency ledger (#1099) — resolve the dedup key template once, not
    # per batch. Two destination shapes are out of scope for the first cut,
    # both because a batch's reported success there isn't the same thing as
    # "actually delivered":
    #  - `is_staged` destinations: success is determined at finalize(), not
    #    per stage() call.
    #  - `mode: replace, replace_strategy: swap`: each batch's SQL writes to
    #    a shadow table (BaseSqlDestination._load_replace_swap), and the
    #    real cutover only happens in a *separate*, later finalize_sync()
    #    rename/swap call. Marking here would claim delivery for rows a
    #    failed rename never actually put in the real target table (caught
    #    in Codex review on #1100, which shares this gate).
    _swap_mode = sync.sync.mode == "replace" and sync.sync.replace_strategy == "swap"
    idempotency_key_template: str | None = (
        resolve_idempotency_key_template(sync)
        if idempotency_ledger is not None and not is_staged and not _swap_mode
        else None
    )

    # Compliance audit trail (#1100) — same exclusions as the ledger above,
    # for the same reason: a batch's reported success under `is_staged` or
    # swap-mode replace isn't the same thing as "actually delivered", and
    # this table's whole purpose is an accurate delivery record. DuckDB replace
    # writes the target in finalize_sync() whatever its replace_strategy is.
    _cutover_in_finalize = _swap_mode or (
        sync.sync.mode == "replace" and sync.destination.type == "duckdb"
    )
    _audit_enabled = (
        audit_trail is not None
        and bool(audit_fields)
        and not is_staged
        and not _cutover_in_finalize
    )

    # Build lookup maps (one query per lookup, before the batch loop).
    # The build_lookup_map() call hits the destination, so tag failures
    # accordingly (#544).
    lookup_maps: dict[str, tuple[LookupConfig, dict[tuple[Any, ...], Any]]] = {}
    lookups: dict[str, LookupConfig] | None = getattr(
        sync.destination,
        "lookups",
        None,
    )
    if lookups:
        for warning in detect_ambiguous_lookup_ordering(lookups):
            observer.on_warning(sync.name, warning)
        for col_name, lk_config in lookups.items():
            with _stage_ctx("destination"):
                mapping = build_lookup_map(sync.destination, lk_config)
            lookup_maps[col_name] = (lk_config, mapping)

    # A1 AI lookups are static source-side queries, executed once before the
    # preflight/second source pass.  They never interpolate row values.
    ai_lookup_maps: AiLookupMap = {}
    if ai_config is not None and ai_config.lookups:
        with _stage_ctx("source"):
            ai_lookup_maps = load_ai_lookup_maps(
                ai_config.lookups,
                source,
                profile,
                mask=sync.sync.mask,
                query_tags=query_tags,
            )

    # Source-extraction span (child of drt.sync.run). Extraction is
    # streamed and interleaved with loads, so this span temporally
    # envelops the per-batch drt.sync.load spans rather than preceding
    # them; both are direct children of drt.sync.run. start_span (not
    # start_as_current_span) keeps it off the active context so the load
    # spans parent to run, not to extract. The try/finally guarantees the
    # span is ended (and rows_extracted recorded) on every exit path —
    # clean completion, on_error=fail break, stop_event, or a raised
    # source/destination error.
    extract_span = safe_start_span(tracer, "drt.sync.extract")
    stream_consumed = True
    window_key_digests: set[bytes] = set()
    window_key_row_ordinal = 0
    window_keyless_dlq_ids: set[str] = set()
    window_keyless_row_ordinal = 0
    ai_watermark_ceiling: str | None = None
    ai_safe_cursor_value: str | None = last_cursor_value
    ai_cache_seen: set[str] = set()
    ai_preflight_cache_skipped: list[int] = []
    mask_fields_checked = False
    staged_finalize_ran = False
    window_upsert_key = (
        getattr(sync.destination, "upsert_key", None) if window_bounds is not None else None
    )
    try:
        if ai_config is not None:
            # The config loader has already validated and hashed the file. Read
            # it again at the preflight boundary so a working-tree change after
            # validation fails before any provider call or spend.
            narrative_config = ai_config.narrative
            if narrative_config is not None and narrative_config.prompt_file is not None:
                narrative_prompt_file_info = load_prompt_file(
                    project_dir,
                    narrative_config.prompt_file,
                    expected=narrative_config._prompt_file_info,
                )
                narrative_config._prompt_file_info = narrative_prompt_file_info
                ai_prompt_metadata = narrative_prompt_file_info.metadata
            elif ai_config.prompt_file is not None:
                ai_prompt_file_info = load_prompt_file(
                    project_dir,
                    ai_config.prompt_file,
                    expected=ai_config._prompt_file_info,
                )
                ai_prompt_template = ai_prompt_file_info.text
                ai_prompt_source = ai_prompt_file_info.descriptor
                ai_prompt_metadata = ai_prompt_file_info.metadata
            if ai_config.context:
                ai_config._context_info = load_context_blocks(
                    project_dir,
                    ai_config.context,
                    expected=ai_config._context_info or None,
                )
                ai_prompt_metadata = {
                    **(ai_prompt_metadata or {}),
                    "context": context_metadata(ai_config),
                }
            ai_template_hash = _ai_template_hash(ai_config, ai_prompt_template)
            if ai_config.mode == "batch" and ai_batch is not None:
                pending_batch = load_pending_batch(
                    ai_batch,
                    sync.name,
                    batch_config_fingerprint(
                        ai_config, ai_prompt_source, batch_delivery_scope(sync)
                    ),
                )
                if pending_batch is not None and dry_run:
                    total_result.warnings.append(
                        "An AI batch is pending: the next run finishes that batch and delivers "
                        "its results before it looks at new rows. This dry run submitted nothing."
                    )
                elif pending_batch is not None:
                    ai_batch_resume = True
                    total_result.warnings.append(
                        "Resumed the pending AI batch; no new batch was submitted. Rows that "
                        "changed since then are picked up by the next run."
                    )
            if narrative_config is None and ai_config.group_by is None:
                assert ai_adapter is not None
                (
                    records_iter,
                    ai_rows,
                    ai_tokens,
                    ai_previews,
                    preflight_contract_error,
                    preflight_extracted_rows,
                ) = (
                    (iter(()), 0, 0, [], None, 0)
                    if ai_batch_resume
                    else _preflight_ai(
                        records_iter,
                        sync,
                        ai_adapter,
                        lookup_maps,
                        ai_lookup_maps,
                        ai_preview=ai_preview and dry_run,
                        ai_cache=ai_cache,
                        identity_fields=ai_identity_fields,
                        prompt_template=ai_prompt_template,
                        prompt_source=ai_prompt_source,
                        cache_skipped=(
                            ai_preflight_cache_skipped if dry_run and not generate_ai else None
                        ),
                        cache_warning_reporter=cache_warning_reporter,
                    )
                )
                total_result.ai_rows = ai_rows
                total_result.ai_input_tokens_estimate = ai_tokens
                total_result.ai_prompt_previews = ai_previews
                total_result.ai_rows_skipped_unchanged = len(ai_preflight_cache_skipped)
                total_result.ai_prompt_source = ai_prompt_metadata
                if preflight_contract_error is not None:
                    stream_consumed = False
                    contract_failed = True
                    total_result.rows_extracted += preflight_extracted_rows
                    total_result.failed += 1
                    total_result.errors.append(preflight_contract_error)
                elif not contract_failed and not ai_batch_resume:
                    records_iter = (
                        iter(reviewed_rows) if reviewed_rows is not None else _reextract_for_ai()
                    )
                    if extract_limit is not None:
                        records_iter = islice(records_iter, extract_limit)
                if (not dry_run or generate_ai) and not ai_batch_resume:
                    ai_spend_budget = _AiSpendBudget(
                        ai_config.max_rows,
                        ai_config.max_input_tokens if input_token_limit_enabled else None,
                    )
            else:
                total_result.ai_prompt_source = ai_prompt_metadata

        # Narrative capture is best effort. Its limits must not change normal
        # extraction or destination delivery.
        for record_batch in batch(records_iter, sync.sync.batch_size):
            batch_window_cursors: list[BackfillBound | None] = [None] * len(record_batch)
            batch_cursor_values: list[Any | None] = [
                row.get(cursor_field) if cursor_field is not None else None for row in record_batch
            ]
            cursor_value_before_batch = new_cursor_value
            ai_batch_interrupted = False
            batch_pre_metadata_records: list[dict[str, Any] | None] = [None] * len(record_batch)
            # Cooperative shutdown — break before processing this batch.
            # Extraction is not ordered by cursor_field, so this unread batch may
            # hold a lower cursor than one already delivered. Same run-start
            # rollback as on_error: fail below (#1083): re-send, never lose rows.
            if stop_event is not None and stop_event.is_set():
                stream_consumed = False
                new_cursor_value = durable_cursor_value
                total_result.interrupted = True
                sync.sync._interrupted = True
                observer.on_interrupted(sync.name, batches_processed)
                break

            total_result.rows_extracted += len(record_batch)
            if ai_config is not None:
                _reject_reserved_ai_fields(
                    record_batch,
                    reserve_ai_failed=ai_config.on_failure == "deliver_without_ai",
                )

            if window_bounds is not None:
                assert cursor_field is not None
                valid_records: list[dict[str, Any]] = []
                range_errors = []
                range_failure: WindowCursorRangeError | None = None
                source_contract_indices: list[int] = []
                for index, row in enumerate(record_batch):
                    try:
                        row_error = validate_window_row(
                            row,
                            cursor_field,
                            window_bounds[0],
                            window_bounds[1],
                            batch_index=index,
                        )
                    except WindowCursorRangeError as exc:
                        range_failure = range_failure or exc
                        source_contract_indices.append(index)
                        continue
                    if row_error is None:
                        valid_records.append(row)
                    else:
                        range_errors.append(row_error)
                        source_contract_indices.append(index)
                # Source-contract dead letters always use the keyless identity
                # (no destination key exists for a row that failed validation),
                # so the collision guard applies on keyed destinations too.
                if source_contract_indices:
                    window_keyless_row_ordinal = validate_keyless_backfill_identities(
                        sync.name,
                        [record_batch[index] for index in source_contract_indices],
                        [None] * len(source_contract_indices),
                        low=window_bounds[0],
                        high=window_bounds[1],
                        seen_ids=window_keyless_dlq_ids,
                        row_ordinal=window_keyless_row_ordinal,
                    )
                if range_failure is not None:
                    raise range_failure
                if range_errors:
                    total_result.failed += len(range_errors)
                    total_result.row_errors.extend(range_errors)
                    observer.on_records_failed(
                        sync.name,
                        [
                            _dead_letter_for_record(
                                sync_name=sync.name,
                                record=record_batch[error.batch_index],
                                error_message=error.error_message,
                                http_status=error.http_status,
                                timestamp=error.timestamp,
                                sync_run_id=total_result.sync_run_id,
                                window_bounds=window_bounds,
                                row_cursor=None,
                                pre_metadata_record=record_batch[error.batch_index],
                            )
                            for error in range_errors
                        ],
                    )
                    record_batch = valid_records
                    # Source-contract violations can never be advanced past.
                    # ``on_error: skip`` governs destination row failures only.
                    stream_consumed = False
                    break
                batch_window_cursors = [
                    canonicalize_record_cursor(row, cursor_field, window_bounds[0])
                    for row in record_batch
                ]
                batch_cursor_values = list(batch_window_cursors)

            # Track max cursor value seen across all batches.
            # Stringify with tz-naive UTC normalization for tz-aware datetimes
            # to avoid #475 (re-emit-at-boundary when user SQL is tz-naive).
            # Sampled runs (#774) never advance the watermark — the rows a
            # --limit run skipped would otherwise fall behind the cursor.
            if cursor_field and extract_limit is None:
                for row in record_batch:
                    val = row.get(cursor_field)
                    if val is not None:
                        str_val = _stringify_cursor_value(val)
                        if ai_watermark_ceiling is not None and not _cursor_gt(
                            ai_watermark_ceiling, str_val
                        ):
                            continue
                        if new_cursor_value is None or _cursor_gt(str_val, new_cursor_value):
                            new_cursor_value = str_val

            # Opt-in model-output contract (#761). It sees the raw source
            # batch: destination lookups and payload transforms below are not
            # part of what the model emitted. Validation happens exactly once,
            # before the first destination write; a failure becomes a normal
            # failed SyncResult reported through the observer, not an exception.
            if contract is not None and contract.enforced and not contract_checked:
                contract_checked = True
                assert sync.columns is not None
                contract_check = check_contract(
                    record_batch, sync.columns, contract.on_extra_columns
                )
                if not contract_check.passed:
                    stream_consumed = False
                    contract_failed = True
                    total_result.failed += 1
                    total_result.errors.append(contract_check.message())
                    new_cursor_value = durable_cursor_value
                    break

            # ``drop`` is a payload policy, so it applies to every extracted
            # batch even though schema/type validation deliberately samples
            # only the first. Fresh dicts keep source-owned rows unmodified.
            if contract is not None and contract.enforced and contract.on_extra_columns == "drop":
                assert sync.columns is not None
                record_batch = drop_extra_columns(record_batch, sync.columns)

            # Apply destination lookups (FK resolution)
            lookup_fatal = False
            if lookup_maps:
                batch_len_before = len(record_batch)
                window_cursor_by_record = {
                    id(record): cursor
                    for record, cursor in zip(record_batch, batch_window_cursors, strict=True)
                }
                cursor_value_by_record = {
                    id(record): cursor
                    for record, cursor in zip(record_batch, batch_cursor_values, strict=True)
                }
                record_batch, lookup_errors, lookup_fatal = apply_lookups(
                    record_batch,
                    lookup_maps,
                    sync.sync.on_error,
                )
                total_result.row_errors.extend(lookup_errors)
                total_result.skipped += batch_len_before - len(record_batch)
                batch_window_cursors = [
                    window_cursor_by_record[id(record)] for record in record_batch
                ]
                batch_cursor_values = [
                    cursor_value_by_record[id(record)] for record in record_batch
                ]
                if lookup_fatal:
                    # A fatal (on_miss: fail) lookup miss under on_error:
                    # fail (#1084 / #1074 / #1083 review): apply_lookups
                    # stopped enriching immediately, so record_batch is
                    # only the prefix before the miss. Same watermark-
                    # safety hazard as a fatal destination.load() —
                    # cursor tracking above already covers every row in
                    # this batch, including the ones dropped here — so
                    # this counts as a failure and reverts the cursor
                    # the same way, whether or not any prefix survives to
                    # load. Watermark handling only, though: unlike a
                    # destination.load() failure, this RowError never
                    # becomes a DeadLetter (that conversion below is
                    # built from the destination's own result.row_errors,
                    # not total_result.row_errors), so the missed row
                    # doesn't reach the DLQ / `drt retry` — it comes back
                    # only via re-extraction once the watermark reverts.
                    total_result.failed += 1
                if not record_batch:
                    if lookup_fatal:
                        new_cursor_value = durable_cursor_value
                        break
                    continue

            # Declarative derived columns (#763). First of the three payload
            # transforms, so templates read source-side column names (and any
            # value lookups just resolved), and the rename + mask below then
            # apply to what it produced. Pure transform; no observer side
            # effects.
            if sync.sync.computed_fields:
                batch_len_before = len(record_batch)
                window_cursor_by_record = {
                    id(record): cursor
                    for record, cursor in zip(record_batch, batch_window_cursors, strict=True)
                }
                cursor_value_by_record = {
                    id(record): cursor
                    for record, cursor in zip(record_batch, batch_cursor_values, strict=True)
                }
                record_batch, computed_errors = apply_computed_fields(
                    record_batch,
                    sync.sync.computed_fields,
                    sync.sync.on_error,
                )
                total_result.row_errors.extend(computed_errors)
                total_result.skipped += batch_len_before - len(record_batch)
                batch_window_cursors = [
                    window_cursor_by_record[id(record)] for record in record_batch
                ]
                batch_cursor_values = [
                    cursor_value_by_record[id(record)] for record in record_batch
                ]
                if not record_batch:
                    continue

            # Declarative column rename (#415). Applied last — after cursor
            # tracking and lookups (both source-side) — so the mapped names
            # are what the destination, upsert_key, and the diff engine see.
            # Pure transform; no observer side effects.
            record_batch = apply_field_mappings(record_batch, sync.sync.field_mappings)
            if ai_config is not None:
                _reject_reserved_ai_fields(
                    record_batch,
                    reserve_ai_failed=ai_config.on_failure == "deliver_without_ai",
                )

            if not mask_fields_checked and record_batch:
                lookup_result_columns = {
                    column
                    for lookup, _mapping in ai_lookup_maps.values()
                    for column in lookup.columns
                }
                missing_mask_fields = _missing_mask_fields(
                    record_batch,
                    sync.sync.mask,
                    available_via_lookup=lookup_result_columns,
                )
                if missing_mask_fields:
                    if ai_config is not None:
                        raise ValueError(_ai_mask_field_error(missing_mask_fields))
                    observer.on_warning(sync.name, _mask_field_warning(missing_mask_fields))
                mask_fields_checked = True

            # PII masking (#427). Applied after field_mappings, so mask keys
            # reference the destination-facing (post-rename) field names.
            # Pure transform; no observer side effects.
            identity_records = record_batch
            record_batch = apply_mask(record_batch, sync.sync.mask)
            if ai_lookup_maps:
                record_batch = apply_ai_lookup_rows(record_batch, ai_lookup_maps)
            batch_ai_cache_entries: list[AiCacheEntry | None] = [None] * len(record_batch)
            batch_ai_cache_identities: list[str | None] = [None] * len(record_batch)
            batch_ai_provenance: list[AiProvenance | None] = [None] * len(record_batch)
            batch_ai_failed_flags: list[bool] = [False] * len(record_batch)

            if ai_config is not None and ai_config.narrative is not None:
                if narrative_capture_skip_reason is None:
                    for record in record_batch:
                        try:
                            if len(narrative_snapshot_records) >= ai_config.narrative.max_rows:
                                raise NarrativeSnapshotError(
                                    "max_rows budget exceeded; narrative capture stopped."
                                )
                            row_bytes = canonical_narrative_row_bytes(record)
                            next_bytes = (
                                narrative_snapshot_bytes
                                + row_bytes
                                + (1 if narrative_snapshot_records else 0)
                            )
                            if next_bytes > MAX_NARRATIVE_SNAPSHOT_BYTES:
                                raise NarrativeSnapshotError(
                                    "snapshot byte budget exceeded; narrative capture stopped."
                                )
                            narrative_snapshot_records.append(dict(record))
                            narrative_snapshot_bytes = next_bytes
                        except NarrativeSnapshotError as exc:
                            narrative_capture_skip_reason = str(exc)
                            break
                        except Exception:  # noqa: BLE001 - narrative capture is best effort
                            narrative_capture_skip_reason = (
                                "unexpected bounded capture failure; narrative capture stopped."
                            )
                            break

            if ai_config is not None and ai_config.group_by is not None:
                # Group-summary capture is best effort.  Its bounds only
                # control optional summaries; they never stop normal delivery.
                if group_summary_capture_skip_reason is None:
                    for record in record_batch:
                        if len(group_summary_records) >= ai_config.max_rows:
                            group_summary_capture_skip_reason = "capture budget exceeded"
                            break
                        group_summary_records.append(dict(record))

            # AI prompt rendering and guard evaluation happen in one complete
            # preflight before this loop, so no batch can spend past a limit.
            # Generation is deliberately after masking and before metadata or
            # the destination write.  A failed row is sent to the existing
            # observer/DLQ path with only a stable reference and category; its
            # prompt and model output never enter a result or dead letter.
            if (
                ai_config is not None
                and ai_config.narrative is None
                and ai_config.group_by is None
                and (not dry_run or generate_ai)
                and not exact
            ):
                assert ai_adapter is not None
                if ai_config.mode == "batch":
                    # Rows are only collected here. Nothing is durable, submitted or
                    # paid for until the whole source has been read successfully.
                    new_cursor_value = durable_cursor_value
                    if lookup_fatal:
                        stream_consumed = False
                        break
                    ai_batch_rows.extend(
                        PreparedAiBatchRow(
                            row=dict(record),
                            identity_record=dict(identity_records[index]),
                            # Sampled runs (--limit) never move the watermark.
                            cursor=(
                                None
                                if extract_limit is not None or batch_cursor_values[index] is None
                                else _stringify_cursor_value(batch_cursor_values[index])
                            ),
                        )
                        for index, record in enumerate(record_batch)
                    )
                    continue
                ai_input_records = [dict(record) for record in record_batch]
                ai_cache_candidates: list[tuple[dict[str, Any], str, AiCacheEntry]] = []
                ai_provenance_candidates: list[tuple[dict[str, Any], AiProvenance]] = []
                ai_cache_skipped: list[int] = []
                ai_successes, ai_failures, ai_cancelled_indices = _execute_ai_batch(
                    ai_input_records,
                    ai_config,
                    ai_adapter,
                    sync.sync,
                    ai_spend_budget,
                    sync_name=sync.name,
                    ai_cache=ai_cache,
                    identity_fields=ai_identity_fields,
                    identity_records=identity_records,
                    cache_candidates=ai_cache_candidates,
                    cache_skipped=ai_cache_skipped,
                    cache_seen=ai_cache_seen,
                    cancel_in_flight=ai_client_owned,
                    prompt_template=ai_prompt_template,
                    prompt_source=ai_prompt_source,
                    template_hash=ai_template_hash,
                    ai_provenance_candidates=ai_provenance_candidates,
                    shutdown_event=stop_event,
                    ai_parent_context=ai_parent_context,
                    cache_warning_reporter=cache_warning_reporter,
                )
                total_result.ai_rows_skipped_unchanged += len(ai_cache_skipped)
                cache_entries_by_record = {
                    id(record): (identity, entry) for record, identity, entry in ai_cache_candidates
                }
                provenance_by_record = {
                    id(record): provenance for record, provenance in ai_provenance_candidates
                }
                if ai_spend_budget is not None:
                    total_result.ai_rows = ai_spend_budget.rows
                    total_result.ai_input_tokens_estimate = ai_spend_budget.input_tokens
                if ai_failures:
                    if generate_ai:
                        raise ValueError(
                            "sync.ai generation failed; the plan is unavailable and no "
                            "partial AI output was retained."
                        )
                    total_result.failed += len(ai_failures)
                    ai_dead_letters: list[DeadLetter] = []
                    for failed_index, failed_record, outcome in ai_failures:
                        row_ref = _ai_row_ref(failed_record, ai_config.key)
                        message = _ai_failure_message(ai_config, outcome, row_ref=row_ref)
                        total_result.row_errors.append(
                            RowError(
                                batch_index=-1,
                                record_preview=f"row_ref={row_ref}",
                                http_status=None,
                                error_message=message,
                            )
                        )
                        ai_dead_letters.append(
                            _dead_letter_for_record(
                                sync_name=sync.name,
                                record=_ai_safe_record(failed_record, ai_config),
                                error_message=message,
                                http_status=None,
                                timestamp=datetime.now(timezone.utc).isoformat(),
                                sync_run_id=total_result.sync_run_id,
                                window_bounds=window_bounds,
                                row_cursor=batch_window_cursors[failed_index],
                                validated_upsert_key=window_upsert_key,
                                pre_metadata_record=_ai_safe_record(failed_record, ai_config),
                            )
                        )
                    observer.on_records_failed(sync.name, ai_dead_letters)

                    if sync.sync.on_error == "fail":
                        # Do not complete the run: completion is the observer
                        # boundary that persists state and watermarks. The
                        # already-built batch is not written, and the loop
                        # stops before reading another one.
                        stream_consumed = False
                        notify_completion = False
                        break

                    # Keep later batches eligible under on_error=skip, but
                    # never let them move the watermark past the lowest
                    # failed AI cursor. This is the same cursor ceiling a
                    # failed row establishes for the ordinary load path.
                    failed_cursor_value: str | None = None
                    for failed_index, _, _ in ai_failures:
                        cursor = batch_cursor_values[failed_index]
                        if cursor is None:
                            continue
                        candidate = _stringify_cursor_value(cursor)
                        if failed_cursor_value is None or _cursor_gt(
                            failed_cursor_value, candidate
                        ):
                            failed_cursor_value = candidate
                    if failed_cursor_value is not None:
                        previous_ceiling = ai_watermark_ceiling
                        if previous_ceiling is None or _cursor_gt(
                            previous_ceiling, failed_cursor_value
                        ):
                            ai_watermark_ceiling = failed_cursor_value
                            # A prior batch's maximum is enough when it is
                            # below the new ceiling. If the ceiling moves
                            # below that maximum, retain no history: the
                            # pre-run watermark is the safe O(1) fallback.
                            if cursor_value_before_batch is None or _cursor_gt(
                                ai_watermark_ceiling, cursor_value_before_batch
                            ):
                                ai_safe_cursor_value = cursor_value_before_batch
                            else:
                                ai_safe_cursor_value = last_cursor_value
                        elif ai_safe_cursor_value is None:
                            ai_safe_cursor_value = last_cursor_value

                        # The failed cursor is an exclusive ceiling: persisting
                        # it would skip the failed row for sources whose next
                        # extraction uses ``cursor > watermark``. Track only
                        # this batch's greatest successful cursor below the
                        # lowest failed cursor, then merge that scalar into the
                        # run-level safe candidate.
                        assert ai_watermark_ceiling is not None
                        failed_indices = {failed_index for failed_index, _, _ in ai_failures}
                        for index, cursor in enumerate(batch_cursor_values):
                            if index in failed_indices or cursor is None:
                                continue
                            candidate = _stringify_cursor_value(cursor)
                            if not _cursor_gt(ai_watermark_ceiling, candidate):
                                continue
                            if ai_safe_cursor_value is None or _cursor_gt(
                                candidate, ai_safe_cursor_value
                            ):
                                ai_safe_cursor_value = candidate
                        new_cursor_value = ai_safe_cursor_value

                cancelled_indices = set(ai_cancelled_indices)
                failed_indices = {failed_index for failed_index, _, _ in ai_failures}
                successful_original_indices = [
                    index
                    for index in range(len(record_batch))
                    if index not in failed_indices and index not in cancelled_indices
                ]
                matched_successes: list[dict[str, Any]] = []
                matched_original_indices: list[int] = []
                filtered_cache_entries: dict[str, AiCacheEntry] = {}
                for original_index, enriched in zip(
                    successful_original_indices, ai_successes, strict=True
                ):
                    if _ai_deliver_if_matches(enriched, ai_config):
                        matched_successes.append(enriched)
                        matched_original_indices.append(original_index)
                    else:
                        total_result.skipped += 1
                        total_result.skipped_ai_filter += 1
                        cache_candidate = cache_entries_by_record.get(id(enriched))
                        if cache_candidate is not None and cache_candidate[0] is not None:
                            filtered_cache_entries[cache_candidate[0]] = cache_candidate[1]
                # A fresh non-matching output is still a valid, reusable model
                # result. Cache it before the row leaves the delivery path;
                # matched outputs retain the existing post-load cache timing.
                if filtered_cache_entries and ai_config.skip_unchanged and ai_cache is not None:
                    try:
                        ai_cache.put_many(sync.name, filtered_cache_entries)
                    except Exception as exc:  # noqa: BLE001 - cache is best effort
                        if cache_warning_reporter is not None:
                            cache_warning_reporter.report("write", exc)
                record_batch = matched_successes
                batch_ai_failed_flags = [bool(record.get("ai_failed")) for record in record_batch]
                batch_ai_cache_entries = [
                    cache_entries_by_record.get(id(record), (None, None))[1]
                    for record in record_batch
                ]
                batch_ai_provenance = [
                    provenance_by_record.get(id(record)) for record in record_batch
                ]
                batch_ai_cache_identities = [
                    cache_entries_by_record.get(id(record), (None, None))[0]
                    for record in record_batch
                ]
                batch_window_cursors = [
                    batch_window_cursors[index] for index in matched_original_indices
                ]
                if cursor_field and extract_limit is None:
                    for index in matched_original_indices:
                        cursor = batch_cursor_values[index]
                        if cursor is None:
                            continue
                        candidate = _stringify_cursor_value(cursor)
                        if ai_watermark_ceiling is not None and not _cursor_gt(
                            ai_watermark_ceiling, candidate
                        ):
                            continue
                        if new_cursor_value is None or _cursor_gt(candidate, new_cursor_value):
                            new_cursor_value = candidate
                        if ai_watermark_ceiling is not None and (
                            ai_safe_cursor_value is None
                            or _cursor_gt(candidate, ai_safe_cursor_value)
                        ):
                            ai_safe_cursor_value = candidate
                    if ai_watermark_ceiling is not None:
                        new_cursor_value = ai_safe_cursor_value
                if isinstance(destination, OutcomeAwareFinalizer):
                    batch_cursor_values = [
                        batch_cursor_values[index] for index in successful_original_indices
                    ]
                if ai_cancelled_indices:
                    # Cancellation makes the run incomplete. Extraction is
                    # not guaranteed to be ordered by cursor_field, so neither
                    # the first cancelled index nor any cursor observed in this
                    # batch can prove that every lower cursor was delivered.
                    # Revert to the durable watermark from before this run,
                    # especially when --cursor-value supplied a one-run
                    # extraction override.
                    new_cursor_value = durable_cursor_value
                    ai_batch_interrupted = True
                    stream_consumed = False
                    total_result.interrupted = True
                    sync.sync._interrupted = True
                    observer.on_interrupted(sync.name, batches_processed)
                if not record_batch:
                    if ai_batch_interrupted:
                        break
                    continue

            # Context-only A1 values are model input, never destination data.
            # Strip them after prompt/generation/cache handling and before any
            # destination, result, audit, or DLQ boundary.
            if ai_config is not None and ai_lookup_maps:
                for record in record_batch:
                    strip_ai_lookup_context(record, ai_config.lookups)

            # Opt-in engine metadata columns (#762). Applied last — after
            # field_mappings and mask — since column names are already
            # destination-facing (chosen directly in metadata_columns
            # config) and values are engine bookkeeping, not source data
            # that a rename or masking rule should ever touch.
            if window_bounds is not None:
                # A keyless backfill-capable plugin may need the DLQ fallback
                # identity. Preserve the destination-shaped row before
                # engine-owned run metadata is injected; the persisted dead
                # letter still carries the final payload for retry.
                batch_pre_metadata_records = [dict(record) for record in record_batch]
            record_batch = apply_metadata_columns(
                record_batch,
                sync.sync.metadata_columns,
                synced_at=started_at,
                run_id=total_result.run_id,
                sync_name=sync.name,
                ai_provenance=batch_ai_provenance,
            )

            if window_bounds is not None:
                if window_upsert_key:
                    window_key_row_ordinal = validate_window_upsert_keys(
                        record_batch,
                        window_upsert_key,
                        destination_type=sync.destination.type,
                        sync_name=sync.name,
                        low=window_bounds[0],
                        high=window_bounds[1],
                        seen_key_digests=window_key_digests,
                        row_ordinal=window_key_row_ordinal,
                    )
                else:
                    window_keyless_row_ordinal = validate_keyless_backfill_identities(
                        sync.name,
                        [record for record in batch_pre_metadata_records if record is not None],
                        batch_window_cursors,
                        low=window_bounds[0],
                        high=window_bounds[1],
                        seen_ids=window_keyless_dlq_ids,
                        row_ordinal=window_keyless_row_ordinal,
                    )

            # Managed destination tables (#760): the check runs on the first
            # destination-facing batch, after every transform and before plan
            # capture or the first write. A source may expose cursor metadata
            # through an additive capability; otherwise the destination uses
            # its documented portable TEXT fallback.
            managed_fields = set(getattr(sync.destination, "model_fields_set", set()))
            managed_table_configured = bool(
                {"manage_table", "on_schema_change", "version_column"} & managed_fields
            )
            if (
                managed_table_configured
                and isinstance(destination, ManagedDestinationTableCapable)
                and not sync.sync._source_column_metadata_loaded
                and isinstance(source, SourceColumnMetadata)
            ):
                with _stage_ctx("source"):
                    metadata_types = source.source_column_types()
                metadata_types = destination_column_types(
                    metadata_types, sync.sync.field_mappings, sync.sync.mask
                )
                # Declarations are the stable public contract and win for
                # overlapping columns; metadata can still type undeclared
                # computed/plugin columns.
                sync.sync._source_column_types = {
                    **metadata_types,
                    **sync.sync._source_column_types,
                }
                sync.sync._source_column_metadata_loaded = True
            if isinstance(destination, ManagedDestinationTableCapable):
                with _stage_ctx("destination"):
                    preparation = destination.prepare_table(
                        record_batch,
                        sync.destination,
                        sync.sync,
                        dry_run=dry_run,
                    )
                record_batch = preparation.records
                total_result.ddl.extend(preparation.ddl)
                for warning in preparation.warnings:
                    observer.on_warning(sync.name, warning)

            if plan_payload_records is not None:
                # Exact verification re-diffs these rows directly. Capturing
                # after metadata injection preserves the original diff's row
                # classification when a matching destination row already
                # exists. The delivery run replaces these run-specific values
                # through the same metadata step before writing.
                plan_payload_records.extend(dict(record) for record in record_batch)

            if dry_run:
                total_result.success += len(record_batch)
                if compute_diff:
                    dry_run_records.extend(record_batch)
                continue

            # Warehouse-backed idempotency ledger (#1099) — check-then-mark,
            # never claim-then-send: ordinary runs filter out already-delivered
            # records *before* the destination call below. An explicit backfill
            # range bypasses only that filter so an operator can restore target
            # rows; both paths mark records that were part of a *successful*
            # load further down. Marking
            # before sending would leave a transient destination failure
            # permanently "delivered" in the ledger — silently skipped by
            # every future retry. See drt.state.idempotency for the full
            # contract. A read, not a mutation, so it's called directly here
            # like an IncrementalSource capability, not routed through an
            # observer.
            batch_idempotency_keys: list[str | None] = []
            if idempotency_key_template is not None and idempotency_ledger is not None:
                batch_len_before = len(record_batch)
                keyed_batch = [
                    (
                        row,
                        compute_idempotency_key(idempotency_key_template, row),
                        batch_window_cursors[index],
                        batch_cursor_values[index],
                        batch_pre_metadata_records[index],
                        batch_ai_cache_entries[index],
                        batch_ai_cache_identities[index],
                    )
                    for index, row in enumerate(record_batch)
                ]
                candidate_keys = {item[1] for item in keyed_batch if item[1] is not None}
                already: set[str] = set()
                if candidate_keys and not bypass_idempotency_filter:
                    with _stage_ctx("state"):
                        already = idempotency_ledger.already_delivered(sync.name, candidate_keys)
                kept = [item for item in keyed_batch if item[1] is None or item[1] not in already]
                record_batch = [row for row, _, _, _, _, _, _ in kept]
                batch_idempotency_keys = [key for _, key, _, _, _, _, _ in kept]
                batch_window_cursors = [cursor for _, _, cursor, _, _, _, _ in kept]
                batch_cursor_values = [cursor for _, _, _, cursor, _, _, _ in kept]
                batch_pre_metadata_records = [record for _, _, _, _, record, _, _ in kept]
                batch_ai_cache_entries = [entry for _, _, _, _, _, entry, _ in kept]
                batch_ai_cache_identities = [identity for _, _, _, _, _, _, identity in kept]
                total_result.skipped += batch_len_before - len(record_batch)
                total_result.skipped_duplicate += batch_len_before - len(record_batch)
                if not record_batch:
                    if ai_batch_interrupted:
                        break
                    continue

            if isinstance(destination, OutcomeAwareFinalizer):
                batch_cursor_by_record = {
                    id(record): cursor
                    for record, cursor in zip(record_batch, batch_cursor_values, strict=True)
                }
                commit_records.extend(record_batch)
                commit_pre_metadata_records.extend(batch_pre_metadata_records)
                commit_window_cursors.extend(batch_window_cursors)
                commit_cursor_values.extend(
                    batch_cursor_by_record[id(record)] for record in record_batch
                )

            if is_staged:
                assert isinstance(destination, StagedDestination)
                with _stage_ctx("destination"):
                    destination.stage(record_batch, sync.destination, sync.sync)
                staged_count += len(record_batch)
                staged_records.extend(record_batch)
                staged_pre_metadata_records.extend(batch_pre_metadata_records)
                staged_window_cursors.extend(batch_window_cursors)
                staged_ai_cache_entries.extend(batch_ai_cache_entries)
                staged_ai_cache_identities.extend(batch_ai_cache_identities)
            else:
                assert isinstance(destination, Destination)
                # Per-batch load span (child of drt.sync.run). Only the
                # ``destination.load()`` path is wrapped — staged destinations use
                # stage()/finalize() and are out of scope for this span (#619).
                with safe_start_as_current_span(tracer, "drt.sync.load") as load_span:
                    load_span.set_attribute("batch_index", load_batch_index)
                    load_span.set_attribute("batch_size", len(record_batch))
                    with _stage_ctx("destination"):
                        result = destination.load(record_batch, sync.destination, sync.sync)
                    load_span.set_attribute("load.success", result.success)
                    load_span.set_attribute("load.failed", result.failed)
                    load_span.set_attribute("load.skipped", result.skipped)
                    load_span.set_attribute("load.skipped_no_match", result.skipped_no_match)
                    load_span.set_attribute("load.kept_values", result.kept_values)
                if window_bounds is not None and result.total != len(record_batch):
                    raise RuntimeError(
                        f"Destination contract violation for sync '{sync.name}': load() "
                        f"reported {result.total} outcomes for {len(record_batch)} records."
                    )
                load_batch_index += 1
                total_result.success += result.success
                total_result.failed += result.failed
                total_result.skipped += result.skipped
                total_result.skipped_no_match += result.skipped_no_match
                total_result.kept_values += result.kept_values
                confirmed_indices = successful_indices(record_batch, result)
                total_result.ai_rows_delivered_without_ai += sum(
                    1 for index in confirmed_indices if batch_ai_failed_flags[index]
                )
                if ai_config is None:
                    total_result.errors.extend(result.errors)
                else:
                    total_result.errors.extend(
                        ["destination_error for AI-enriched batch"] * len(result.errors)
                    )
                destination_row_errors = getattr(result, "row_errors", [])
                if ai_config is not None:
                    for row_error in destination_row_errors:
                        if 0 <= row_error.batch_index < len(record_batch):
                            row_ref = _ai_row_ref(
                                record_batch[row_error.batch_index], ai_config.key
                            )
                            row_error.record_preview = f"row_ref={row_ref}"
                            row_error.error_message = (
                                f"destination_error for AI-enriched row; row_ref={row_ref}"
                            )
                total_result.row_errors.extend(destination_row_errors)

                if ai_config is not None and ai_config.skip_unchanged and ai_cache is not None:
                    cache_entries = {
                        identity: entry
                        for index in successful_indices(record_batch, result)
                        if (entry := batch_ai_cache_entries[index]) is not None
                        and (identity := batch_ai_cache_identities[index]) is not None
                    }
                    if cache_entries:
                        try:
                            ai_cache.put_many(sync.name, cache_entries)
                        except Exception as exc:  # noqa: BLE001 - cache is best effort
                            if cache_warning_reporter is not None:
                                cache_warning_reporter.report("write", exc)

                # Idempotency ledger mark (#1099) + compliance audit log
                # (#1100) — both only for records this load() call actually
                # reported success for. `successful_indices()`
                # (drt.state.idempotency) is the same correlation
                # `DeadLetter` construction below already relies on
                # (result.row_errors[*].batch_index indexes into the
                # record_batch just sent). Ordinary destinations write both
                # records here, keeping the crash-loses-data window scoped to
                # one batch. A PendingFlushCapable backfill destination only
                # queued these successes, so the window driver defers both
                # mutations until flush_pending() acknowledges durable target
                # acceptance.
                needs_delivered_at = (
                    idempotency_ledger is not None
                    and any(k is not None for k in batch_idempotency_keys)
                ) or _audit_enabled
                if needs_delivered_at:
                    delivered_keys = [
                        key
                        for i, key in enumerate(batch_idempotency_keys)
                        if key is not None and i in confirmed_indices
                    ]
                    audit_entries = (
                        _build_audit_entries(record_batch, confirmed_indices, audit_fields)
                        if _audit_enabled and audit_fields is not None
                        else []
                    )
                    defer_until_commit = isinstance(destination, OutcomeAwareFinalizer)
                    defer_until_flush = window_bounds is not None and isinstance(
                        destination, PendingFlushCapable
                    )
                    if defer_until_commit or defer_until_flush:
                        total_result._deferred_ledger_keys.extend(delivered_keys)
                        total_result._deferred_audit_entries.extend(audit_entries)
                        if defer_until_commit:
                            delivered_key_by_index = {
                                index: key
                                for index, key in enumerate(batch_idempotency_keys)
                                if key is not None and index in confirmed_indices
                            }
                            audit_entry_by_index = {}
                            if audit_entries:
                                confirmed_indices_ordered = [
                                    index
                                    for index in range(len(record_batch))
                                    if index in confirmed_indices
                                ]
                                audit_entry_by_index = dict(
                                    zip(confirmed_indices_ordered, audit_entries, strict=True)
                                )
                            commit_deferred_ledger_keys.extend(
                                delivered_key_by_index.get(index)
                                for index in range(len(record_batch))
                            )
                            commit_deferred_audit_entries.extend(
                                audit_entry_by_index.get(index)
                                for index in range(len(record_batch))
                            )
                    else:
                        delivered_at = datetime.now(timezone.utc).isoformat()
                        _record_confirmed_delivery(
                            idempotency_ledger=idempotency_ledger,
                            audit_trail=audit_trail,
                            sync_name=sync.name,
                            run_id=total_result.run_id,
                            sync_run_id=total_result.sync_run_id,
                            destination_type=sync.destination.type,
                            delivered_keys=delivered_keys,
                            audit_entries=audit_entries,
                            delivered_at=delivered_at,
                            renew_idempotency_marks=renew_idempotency_marks,
                        )
                    if isinstance(destination, OutcomeAwareFinalizer) and not defer_until_commit:
                        commit_deferred_ledger_keys.extend([None] * len(record_batch))
                        commit_deferred_audit_entries.extend([None] * len(record_batch))
                elif isinstance(destination, OutcomeAwareFinalizer):
                    commit_deferred_ledger_keys.extend([None] * len(record_batch))
                    commit_deferred_audit_entries.extend([None] * len(record_batch))

                # Dead Letter Queue (#278): hand the engine's full failed records
                # to the observer so a DlqObserver can persist them for `drt
                # retry`. Pure pairing of each RowError (which carries batch_index)
                # back to the record we sent — no I/O in the engine itself. Fired
                # only when the destination reported pinpointed per-record errors.
                if result.row_errors:
                    dead_letters = [
                        _dead_letter_for_record(
                            sync_name=sync.name,
                            record=_ai_safe_record(
                                record_batch[err.batch_index],
                                ai_config,
                            ),
                            error_message=err.error_message,
                            http_status=err.http_status,
                            timestamp=err.timestamp,
                            sync_run_id=total_result.sync_run_id,
                            window_bounds=window_bounds,
                            row_cursor=batch_window_cursors[err.batch_index],
                            validated_upsert_key=window_upsert_key,
                            pre_metadata_record=_ai_safe_optional_record(
                                batch_pre_metadata_records[err.batch_index],
                                ai_config,
                            ),
                        )
                        for err in result.row_errors
                        if 0 <= err.batch_index < len(record_batch)
                    ]
                    if dead_letters:
                        observer.on_records_failed(sync.name, dead_letters)

                if sync.sync.on_error == "fail" and result.failed > 0:
                    stream_consumed = False
                    # Roll the whole run's cursor progress back to where it
                    # started (#1074). A narrower, per-batch-local rollback
                    # was tried and rejected in review (Codex, #1083): drt
                    # does not guarantee extraction is ordered by
                    # cursor_field (no ORDER BY is injected — verified in
                    # drt/engine/resolver.py), and once this break stops
                    # consuming the source iterator, an unconsumed later
                    # batch could have contained a *lower* cursor value
                    # than what a batch-local check could see — no local
                    # heuristic can rule that out without reading batches
                    # the break specifically avoids reading. Reverting to
                    # the run's start is the only rollback that's safe
                    # regardless of extraction order: it guarantees every
                    # row this run saw is re-extracted on retry.
                    #
                    # Trade-off, accepted deliberately: retrying re-sends
                    # every row from batches that already succeeded earlier
                    # in this same run. For destinations without natural
                    # replay safety (e.g. Slack, email) that means a
                    # duplicate message/email, not just a duplicate
                    # warehouse upsert. Silently and permanently losing
                    # rows is judged the worse failure mode of the two.
                    #
                    # durable_cursor_value, not last_cursor_value: the
                    # latter is override-aware (--cursor-value), and a
                    # one-run override must never become durable state on
                    # failure (caught in Codex review on #1083).
                    new_cursor_value = durable_cursor_value
                    break

            if lookup_fatal:
                stream_consumed = False
                # The (possibly empty) prefix apply_lookups() salvaged was
                # already loaded normally above like any other batch —
                # those rows really did succeed. But this batch also hit a
                # fatal lookup miss, so the run as a whole must still stop
                # and revert, whether or not destination.load() itself
                # reported any failure for the prefix it did see.
                new_cursor_value = durable_cursor_value
                break

            batches_processed += 1
            if ai_batch_interrupted:
                break
    finally:
        total_result._stream_consumed = stream_consumed
        extract_span.set_attribute("extract.rows_extracted", total_result.rows_extracted)
        extract_span.end()

    # A removal-only snapshot diff has no added/changed records, so the batch
    # loop above never gets a chance to observe a shutdown request. Check once
    # more before any finalize hook: destructive mirror deletes and diff
    # baseline promotion must both remain off for an interrupted run, even
    # when there was no destination load batch at all.
    if stop_event is not None and stop_event.is_set() and not total_result.interrupted:
        total_result.interrupted = True
        sync.sync._interrupted = True
        observer.on_interrupted(sync.name, batches_processed)

    if (
        ai_config is not None
        and ai_config.mode == "batch"
        and not dry_run
        and stream_consumed
        and not contract_failed
        # A pending batch still checks for shutdown itself, before its first request.
        and (ai_batch_resume or not total_result.interrupted)
    ):
        assert ai_adapter is not None
        assert ai_batch is not None

        batch_limiter = _ai_limiter(ai_config, sync.sync)

        def deliver_batch_rows(
            execution: AiBatchExecution, lifecycle: AiBatchLifecycle | None
        ) -> _AiBatchDelivery:
            return _deliver_ai_batch_execution(
                execution,
                sync=sync,
                destination=destination,  # type: ignore[arg-type]
                observer=observer,
                total_result=total_result,
                ai_cache=ai_cache,
                started_at=started_at,
                durable_cursor_value=durable_cursor_value,
                sync_run_id=total_result.sync_run_id,
                window_bounds=window_bounds,
                window_upsert_key=window_upsert_key,
                cache_warning_reporter=cache_warning_reporter,
                lifecycle=lifecycle,
            )

        def deliver_cached_rows(cached: tuple[AiBatchOutputRow, ...]) -> tuple[bool, str | None]:
            # Never moves the watermark: rows with lower cursors may still be in the batch.
            delivery = deliver_batch_rows(AiBatchExecution(cached, ()), None)
            return delivery.completed, delivery.lowest_failed_cursor

        execution = AiBatchLifecycle(
            sync_name=sync.name,
            run_id=total_result.sync_run_id or new_correlation_id(),
            config=ai_config,
            adapter=ai_adapter,
            store=ai_batch,
            cache=ai_cache,
            retry_config=sync.sync.retry,
            identity_fields=ai_identity_fields,
            upsert_key=list(getattr(sync.destination, "upsert_key", [])),
            request_fingerprint=lambda request: _ai_request_fingerprint(
                ai_config, request, ai_prompt_source
            ),
            identity_digest=_ai_identity_digest,
            output_is_valid=_ai_output_is_valid,
            stop_event=stop_event,
            prompt_template=ai_prompt_template,
            prompt_source=ai_prompt_source,
            template_hash=ai_template_hash,
            delivery_scope=batch_delivery_scope(sync),
            estimate_tokens=lambda request: _estimate_ai_tokens_with_policy(
                ai_adapter, request, sync.sync.retry, batch_limiter
            ),
            clock=ai_batch_clock,
            sleep=ai_batch_sleep,
            cache_warning_reporter=(
                cache_warning_reporter.report if cache_warning_reporter is not None else None
            ),
            deliver_cached=deliver_cached_rows,
        ).execute(ai_batch_rows)
        if ai_batch_resume:
            total_result.rows_extracted = len(execution.successes) + len(execution.failures)
            total_result.ai_rows = total_result.rows_extracted
        interrupted = execution.interrupted
        if execution.halted or execution.interrupted:
            stream_consumed = False
        else:
            delivery = deliver_batch_rows(execution, execution.lifecycle)
            stream_consumed = delivery.completed
            new_cursor_value = delivery.cursor
            notify_completion = delivery.notify_completion
            ai_batch_lease_error = delivery.lease_error
            if delivery.consumed:
                ai_batch_lifecycle = execution.lifecycle
            interrupted = (
                not delivery.completed
                and not delivery.consumed
                and total_result.failed == 0
                and stop_event is not None
                and stop_event.is_set()
            )
        if interrupted:
            total_result.interrupted = True
            sync.sync._interrupted = True
            observer.on_interrupted(sync.name, batches_processed)

    # Finalize staged destinations (upload file, trigger job, poll).
    # finalize() is authoritative for staged success/failed counts —
    # stage() only buffers, so records aren't "successful" until finalize.
    if (
        is_staged
        and not dry_run
        and not isinstance(destination, OutcomeAwareFinalizer)
        and stream_consumed
        and (staged_count > 0 or window_bounds is not None)
    ):
        assert isinstance(destination, StagedDestination)
        staged_finalize_ran = True
        with _stage_ctx("destination"):
            if ai_batch_lifecycle is None:
                finalize_result = destination.finalize(sync.destination, sync.sync)
            else:
                with ai_batch_lifecycle.heartbeat():
                    finalize_result = destination.finalize(sync.destination, sync.sync)
        if window_bounds is not None and finalize_result.total != staged_count:
            raise RuntimeError(
                f"Destination contract violation for sync '{sync.name}': staged finalize() "
                f"reported {finalize_result.total} outcomes for {staged_count} staged records."
            )
        total_result.success += finalize_result.success
        total_result.failed += finalize_result.failed
        total_result.skipped += finalize_result.skipped
        total_result.skipped_no_match += finalize_result.skipped_no_match
        if ai_config is None:
            total_result.errors.extend(finalize_result.errors)
        else:
            total_result.errors.extend(
                ["destination_error for AI-enriched batch"] * len(finalize_result.errors)
            )
        finalize_row_errors = getattr(finalize_result, "row_errors", [])
        if ai_config is not None:
            for row_error in finalize_row_errors:
                if 0 <= row_error.batch_index < len(staged_records):
                    row_ref = _ai_row_ref(staged_records[row_error.batch_index], ai_config.key)
                    row_error.record_preview = f"row_ref={row_ref}"
                    row_error.error_message = (
                        f"destination_error for AI-enriched row; row_ref={row_ref}"
                    )
        total_result.row_errors.extend(finalize_row_errors)

        if ai_config is not None and ai_config.skip_unchanged and ai_cache is not None:
            cache_entries = {
                identity: entry
                for index in successful_indices(staged_records, finalize_result)
                if (entry := staged_ai_cache_entries[index]) is not None
                and (identity := staged_ai_cache_identities[index]) is not None
            }
            if cache_entries:
                try:
                    ai_cache.put_many(sync.name, cache_entries)
                except Exception as exc:  # noqa: BLE001 - cache is best effort
                    if cache_warning_reporter is not None:
                        cache_warning_reporter.report("write", exc)

        if finalize_result.row_errors:
            if (
                sync.destination.type == "salesforce_bulk"
                and finalize_result.failed > 0
                and not finalize_result.row_error_indices_trustworthy
            ):
                # Default Salesforce upserts retain row errors when the Bulk
                # failed-results CSV cannot distinguish identical or malformed
                # submissions. Their batch indices are diagnostics, not safe
                # DLQ identities: placing only the fallback index on the DLQ
                # could omit the record that actually failed. Retain every
                # staged record for a conservative replay instead.
                error = finalize_result.row_errors[0]
                message = (
                    "Salesforce failed-results output could not be uniquely attributed to "
                    f"one staged record; retaining this row for safe retry. Original error: "
                    f"{error.error_message}"
                )
                dead_letters = [
                    _dead_letter_for_record(
                        sync_name=sync.name,
                        record=_ai_safe_record(
                            record,
                            ai_config,
                        ),
                        error_message=(
                            "destination_error for AI-enriched batch"
                            if ai_config is not None
                            else message
                        ),
                        http_status=error.http_status,
                        timestamp=error.timestamp,
                        sync_run_id=total_result.sync_run_id,
                        window_bounds=window_bounds,
                        row_cursor=staged_window_cursors[index],
                        validated_upsert_key=window_upsert_key,
                        pre_metadata_record=_ai_safe_optional_record(
                            staged_pre_metadata_records[index],
                            ai_config,
                        ),
                    )
                    for index, record in enumerate(staged_records)
                ]
            else:
                dead_letters = [
                    _dead_letter_for_record(
                        sync_name=sync.name,
                        record=_ai_safe_record(
                            staged_records[error.batch_index],
                            ai_config,
                        ),
                        error_message=(
                            "destination_error for AI-enriched row"
                            if ai_config is not None
                            else error.error_message
                        ),
                        http_status=error.http_status,
                        timestamp=error.timestamp,
                        sync_run_id=total_result.sync_run_id,
                        window_bounds=window_bounds,
                        row_cursor=staged_window_cursors[error.batch_index],
                        validated_upsert_key=window_upsert_key,
                        pre_metadata_record=_ai_safe_optional_record(
                            staged_pre_metadata_records[error.batch_index],
                            ai_config,
                        ),
                    )
                    for error in finalize_result.row_errors
                    if 0 <= error.batch_index < len(staged_records)
                ]
            if dead_letters:
                observer.on_records_failed(sync.name, dead_letters)

        if sync.sync.on_error == "fail" and finalize_result.failed > 0:
            total_result._stream_consumed = False
            # The staged path has no per-batch break (stage() has no
            # per-batch result to fail on) — extraction and staging ran to
            # completion for every batch, and new_cursor_value above
            # already covers every extracted row. finalize() is the only
            # point that reports success/failure, and it's authoritative
            # for the *whole* staged set (#1074, staged path, caught in
            # Codex review on #1083): unlike the row-by-row destination.load()
            # path, nothing here was confirmed delivered, so — unlike that
            # path — there's no already-succeeded subset to narrow the
            # rollback around. Revert to the run's starting watermark —
            # durable_cursor_value, not last_cursor_value, for the same
            # --cursor-value reason as the non-staged branch above.
            new_cursor_value = durable_cursor_value

    # Keep the outcome-aware mirror path behind the same invariant as the
    # legacy finalizer.  This must be computed before commit_sync(): the old
    # assignment lived below the outcome-aware block, which let a skipped
    # source row reach the destructive commit first.
    mirror_finalize_allowed = _mirror_finalize_is_allowed(
        sync.sync,
        total_result,
        extract_limit=extract_limit,
        stream_consumed=stream_consumed,
        contract_failed=contract_failed,
    )
    if sync.sync.mode == "mirror":
        sync.sync._mirror_finalize_allowed = mirror_finalize_allowed

    # Duck-typed end-of-sync hook for non-staged destinations
    # (e.g. swap-finalize for replace_strategy=swap on Postgres/MySQL/ClickHouse/SQL Server).
    # The hook is intentionally NOT a Protocol — destinations opt in by simply
    # defining a finalize_sync() method.
    if (
        not dry_run
        and isinstance(destination, OutcomeAwareFinalizer)
        and (extract_limit is None or sync.sync.mode == "replace")
        and (sync.sync.mode != "mirror" or mirror_finalize_allowed)
        and _outcome_aware_run_complete(
            total_result,
            stream_consumed=stream_consumed,
            contract_failed=contract_failed,
            allow_failed_rows=(
                sync.destination.type == "duckdb"
                and sync.sync.mode == "replace"
                and sync.sync.on_error == "skip"
                and total_result.failed > 0
                and bool(total_result.row_errors)
            ),
            allow_interrupted=(
                sync.destination.type == "duckdb"
                and sync.sync.mode == "replace"
                and extract_limit is None
                and stream_consumed
                and total_result.failed == 0
            ),
        )
    ):
        sync.sync._outcome_aware_commit_attempted = True
        pre_commit_success = total_result.success
        try:
            with _stage_ctx("destination"):
                commit_result = destination.commit_sync(sync.destination, sync.sync)
        except BaseException:
            # load() successes on this capability are only staging outcomes;
            # an exception at the destructive boundary must not be reported as
            # delivered. Deferred ledger/audit entries are deliberately kept
            # out of the ledger until this boundary succeeds, but clear them
            # explicitly so a reused result cannot leak them to a later hook.
            total_result.success -= pre_commit_success
            total_result._deferred_ledger_keys.clear()
            total_result._deferred_audit_entries.clear()
            total_result._stream_consumed = False
            stream_consumed = False
            new_cursor_value = durable_cursor_value
            raise
        commit_has_errors = False
        commit_row_errors: list[RowError] = []
        commit_success_indices: set[int] = set()
        partial_commit = False
        if commit_result is not None:
            # A non-None commit result is authoritative: load() success was
            # only an acknowledgement that the destination staged the rows.
            # Adding both counts every row twice on a successful commit.
            total_result.success = commit_result.success
            total_result.failed += commit_result.failed
            total_result.skipped += commit_result.skipped
            total_result.skipped_no_match += commit_result.skipped_no_match
            total_result.kept_values += commit_result.kept_values
            total_result.errors.extend(commit_result.errors)
            commit_row_errors = list(getattr(commit_result, "row_errors", []))
            total_result.row_errors.extend(commit_row_errors)
            commit_has_errors = bool(commit_result.errors)
            commit_success_indices = successful_indices(commit_records, commit_result)
            if commit_result.failed > 0 or commit_has_errors or commit_row_errors:
                # A destination can report an error without populating its
                # row-level failed count. It is still a failed commit: do
                # not advance state or mark deliveries as confirmed.
                if commit_result.failed == 0:
                    total_result.failed += 1
                # A row-attributed partial result is the commit equivalent of
                # a load() result with row_errors: successful rows are
                # delivered, and only the failed rows need replay. If the
                # destination cannot account for the whole submitted set,
                # retain the conservative all-failed behavior.
                partial_commit = (
                    bool(commit_row_errors)
                    and not commit_has_errors
                    and commit_result.total == len(commit_records)
                    and commit_result.skipped == 0
                    and commit_result.skipped_no_match == 0
                    and len(commit_success_indices) == commit_result.success
                )
                if not partial_commit:
                    total_result.success = 0
                    total_result._deferred_ledger_keys.clear()
                    total_result._deferred_audit_entries.clear()
                elif commit_deferred_ledger_keys or commit_deferred_audit_entries:
                    total_result._deferred_ledger_keys = [
                        key
                        for index, key in enumerate(commit_deferred_ledger_keys)
                        if index in commit_success_indices and key is not None
                    ]
                    total_result._deferred_audit_entries = [
                        entry
                        for index, entry in enumerate(commit_deferred_audit_entries)
                        if index in commit_success_indices and entry is not None
                    ]
                total_result._stream_consumed = False
                stream_consumed = False
                if partial_commit and cursor_field is not None:
                    failed_cursor_values = [
                        commit_cursor_values[error.batch_index]
                        for error in commit_row_errors
                        if 0 <= error.batch_index < len(commit_cursor_values)
                        and commit_cursor_values[error.batch_index] is not None
                    ]
                    if len(failed_cursor_values) == len(commit_row_errors):
                        failed_cursor_ceiling = failed_cursor_values[0]
                        for cursor in failed_cursor_values[1:]:
                            if _cursor_gt(
                                _stringify_cursor_value(failed_cursor_ceiling),
                                _stringify_cursor_value(cursor),
                            ):
                                failed_cursor_ceiling = cursor
                        new_cursor_value = durable_cursor_value
                        failed_cursor_text = _stringify_cursor_value(failed_cursor_ceiling)
                        for index in commit_success_indices:
                            cursor = commit_cursor_values[index]
                            if cursor is None:
                                continue
                            candidate = _stringify_cursor_value(cursor)
                            if not _cursor_gt(failed_cursor_text, candidate):
                                continue
                            if new_cursor_value is None or _cursor_gt(candidate, new_cursor_value):
                                new_cursor_value = candidate
                    else:
                        new_cursor_value = durable_cursor_value
                else:
                    new_cursor_value = durable_cursor_value

                if commit_row_errors:
                    dead_letters = [
                        _dead_letter_for_record(
                            sync_name=sync.name,
                            record=_ai_safe_record(commit_records[error.batch_index], ai_config),
                            error_message=(
                                "destination_error for AI-enriched row"
                                if ai_config is not None
                                else error.error_message
                            ),
                            http_status=error.http_status,
                            timestamp=error.timestamp,
                            sync_run_id=total_result.sync_run_id,
                            window_bounds=window_bounds,
                            row_cursor=commit_window_cursors[error.batch_index],
                            validated_upsert_key=window_upsert_key,
                            pre_metadata_record=_ai_safe_optional_record(
                                commit_pre_metadata_records[error.batch_index],
                                ai_config,
                            ),
                        )
                        for error in commit_row_errors
                        if 0 <= error.batch_index < len(commit_records)
                    ]
                    if dead_letters:
                        observer.on_records_failed(sync.name, dead_letters)
        commit_succeeded = stream_consumed and total_result.failed == 0 and not commit_has_errors
        if commit_succeeded or partial_commit:
            if total_result._deferred_ledger_keys or total_result._deferred_audit_entries:
                delivered_at = datetime.now(timezone.utc).isoformat()
                _record_confirmed_delivery(
                    idempotency_ledger=idempotency_ledger,
                    audit_trail=audit_trail,
                    sync_name=sync.name,
                    run_id=total_result.run_id,
                    sync_run_id=total_result.sync_run_id,
                    destination_type=sync.destination.type,
                    delivered_keys=total_result._deferred_ledger_keys,
                    audit_entries=total_result._deferred_audit_entries,
                    delivered_at=delivered_at,
                    renew_idempotency_marks=renew_idempotency_marks,
                )
            if commit_succeeded:
                sync.sync._outcome_aware_commit_succeeded = True

    # Legacy destinations intentionally retain the exact finalize_sync()
    # trigger and result handling that predates OutcomeAwareFinalizer.
    if not is_staged and not dry_run and stream_consumed and not contract_failed:
        sync.sync._mirror_finalize_allowed = _mirror_finalize_is_allowed(
            sync.sync,
            total_result,
            extract_limit=extract_limit,
            stream_consumed=stream_consumed,
            contract_failed=contract_failed,
        )
    abort_mirror = getattr(destination, "abort_mirror", None)
    mirror_finalize_safe = sync.sync.mode != "mirror" or (
        extract_limit is None and total_result.failed == 0 and not total_result.interrupted
    )
    # DuckDB replace stages only rows accepted under ``on_error: skip`` and
    # its finalizer deliberately keeps the live table unchanged when the
    # staged snapshot is empty. Preserve that established compatibility path
    # for the legacy hook; other failed legacy replace runs stay behind the
    # ADR 0030 gate. ``stream_consumed`` below still blocks every incomplete
    # source run, including an interruption before the final batch.
    replace_finalize_safe = sync.sync.mode != "replace" or (
        total_result.failed == 0
        or (
            sync.destination.type == "duckdb"
            and sync.sync.on_error == "skip"
            and bool(total_result.row_errors)
        )
    )
    if not is_staged and not dry_run and sync.sync.mode == "mirror" and not mirror_finalize_safe:
        if callable(abort_mirror):
            with _stage_ctx("destination"):
                abort_mirror(sync.destination, sync.sync)
    if (
        not is_staged
        and not dry_run
        and not isinstance(destination, OutcomeAwareFinalizer)
        and stream_consumed
        and not contract_failed
        and mirror_finalize_safe
        and replace_finalize_safe
    ):
        finalizer = getattr(destination, "finalize_sync", None)
        if callable(finalizer):
            with _stage_ctx("destination"):
                finalize_result = finalizer(sync.destination, sync.sync)
            if finalize_result is not None:
                total_result.success += finalize_result.success
                total_result.failed += finalize_result.failed
                total_result.errors.extend(finalize_result.errors)
                total_result.row_errors.extend(getattr(finalize_result, "row_errors", []))
                if finalize_result.failed > 0:
                    total_result._stream_consumed = False

    # stage() only buffers. If an interruption stopped extraction before the
    # staged destination's finalize(), none of the buffered rows has a durable
    # delivery outcome, so the run must not advance its watermark. This covers
    # both cooperative shutdown between batches and AI cancellation inside a
    # batch; the latter deliberately uses the same run-start rollback as the
    # ordinary AI path above.
    if is_staged and not dry_run and staged_count > 0 and not staged_finalize_ran:
        new_cursor_value = durable_cursor_value

    if sync.sync._forced_guard_trips:
        total_result.guards = {
            "tripped": [trip.to_dict() for trip in sync.sync._forced_guard_trips],
            "forced": True,
        }

    # Destination post-load hooks run exactly once after every finalizer and
    # guard, but before diff-baseline promotion or observer state/watermark
    # persistence.  A skipped hook is recorded for previews and incomplete
    # loads; a real hook failure is attached to the raised exception below so
    # callers retain the destination counts without advancing state.
    post_load_skipped = (
        total_result.interrupted
        or contract_failed
        # --limit loads a prefix only; a hook that rebuilds or cleans up the
        # table would act on an incomplete load.
        or extract_limit is not None
        or not total_result._stream_consumed
        or (sync.sync.on_error == "fail" and total_result.failed > 0)
    )
    try:
        with _stage_ctx("destination"):
            _run_post_load_hook(
                sync=sync,
                destination=destination,
                query_tags=getattr(sync.sync, "_query_tags", None),
                project_vars=project_vars,
                dry_run=dry_run,
                skipped=post_load_skipped,
                result=total_result,
                observer=observer,
            )
        if any(
            outcome.get("phase") == "post_load" and outcome.get("status") == "success"
            for outcome in total_result.hook_outcomes
        ):
            total_result._post_load_hook_completed = True  # type: ignore[attr-defined]
    except SqlHookExecutionError as exc:
        _attach_hook_failure_metadata(exc, total_result)
        raise

    total_result.diff_removed_keys = diff_removed_keys

    if (
        ai_config is not None
        and ai_config.narrative is not None
        and dry_run
        and stream_consumed
        and not contract_failed
        and not total_result.interrupted
    ):
        if narrative_capture_skip_reason is not None:
            _record_narrative_skip(
                total_result,
                observer,
                sync.name,
                narrative_capture_skip_reason,
            )
        else:
            try:
                snapshot = materialize_narrative_snapshot(
                    narrative_snapshot_records, ai_config.narrative
                )
                total_result.ai_narrative = snapshot.metadata(ai_config.narrative)
            except NarrativeSnapshotError as exc:
                _record_narrative_skip(total_result, observer, sync.name, str(exc))
            except Exception:  # noqa: BLE001 - narrative is best effort
                _record_narrative_skip(
                    total_result,
                    observer,
                    sync.name,
                    "unexpected bounded failure; narrative capture was skipped.",
                )

    # Run-level narrative generation is deliberately after every destination
    # finalization and post-load hook. The in-process snapshot is the same
    # post-mask data that was loaded; no second source extraction is allowed.
    if (
        ai_config is not None
        and ai_config.narrative is not None
        and not dry_run
        and narrative_capture_skip_reason is not None
    ):
        _record_narrative_skip(
            total_result,
            observer,
            sync.name,
            narrative_capture_skip_reason,
        )
    elif (
        ai_config is not None
        and ai_config.narrative is not None
        and not dry_run
        and stream_consumed
        and not contract_failed
        and not total_result.interrupted
        and total_result.failed == 0
        and getattr(total_result, "_stream_consumed", True)
    ):
        narrative_config = ai_config.narrative
        try:
            assert ai_adapter is not None
            if narrative_artifact_writer is None:
                raise NarrativeEngineError(
                    "sync.ai.narrative requires an artifact writer before provider generation."
                )
            snapshot = materialize_narrative_snapshot(narrative_snapshot_records, narrative_config)
            narrative_run_id = total_result.sync_run_id or new_correlation_id()
            existing_artifact = read_narrative_artifact(
                project_dir,
                sync_name=sync.name,
                sync_run_id=narrative_run_id,
                ai_provider=ai_config.provider,
                ai_model=ai_config.model,
                narrative=narrative_config,
                snapshot=snapshot,
            )
            if existing_artifact is not None:
                artifact_path, payload = existing_artifact
                budget = payload["budget"]
                provider_calls = payload["provider_calls"]
                total_result.ai_narrative = {
                    "status": "delivered",
                    "input": narrative_config.input,
                    "row_count": snapshot.row_count,
                    "digest": snapshot.digest,
                    "order_by": list(snapshot.order_by),
                    "snapshot_key": snapshot.snapshot_key,
                    "delivery": "run_artifact",
                    "artifact_path": artifact_path,
                    "provider_calls": provider_calls,
                    "generation": "reused",
                    "budget": budget,
                }
            else:
                plan = build_narrative_request_plan(snapshot, sync, ai_adapter)
                narrative_execution = execute_narrative_request_plan(plan, sync, ai_adapter)
                artifact_path = narrative_artifact_writer(
                    project_dir,
                    sync_name=sync.name,
                    sync_run_id=narrative_run_id,
                    ai_provider=ai_config.provider,
                    ai_model=ai_config.model,
                    narrative=narrative_config,
                    snapshot=snapshot,
                    plan=plan,
                    execution=narrative_execution,
                )
                total_result.ai_narrative = {
                    "status": "delivered",
                    "input": narrative_config.input,
                    "row_count": snapshot.row_count,
                    "digest": snapshot.digest,
                    "order_by": list(snapshot.order_by),
                    "snapshot_key": snapshot.snapshot_key,
                    "delivery": "run_artifact",
                    "artifact_path": artifact_path,
                    "provider_calls": narrative_execution.calls,
                    "generation": "validated",
                    "budget": {
                        "rows": plan.reservation.rows,
                        "chunks": plan.reservation.chunks,
                        "calls": plan.reservation.calls,
                        "input_tokens": plan.reservation.input_tokens,
                        "output_tokens": plan.reservation.output_tokens,
                    },
                }
        except (NarrativeEngineError, NarrativeSnapshotError) as exc:
            reason = str(exc)
            _record_narrative_skip(total_result, observer, sync.name, reason)
        except Exception:  # noqa: BLE001 - never expose provider or filesystem text
            _record_narrative_skip(
                total_result,
                observer,
                sync.name,
                "unexpected bounded failure; narrative was skipped.",
            )
    elif ai_config is not None and ai_config.narrative is not None and not dry_run:
        total_result.ai_narrative = {
            "status": "skipped",
            "delivery": "run_artifact",
            "provider_calls": 0,
            "generation": "unavailable",
            "reason": "incomplete_run",
        }

    if (
        ai_config is not None
        and ai_config.group_by is not None
        and stream_consumed
        and not contract_failed
        and not total_result.interrupted
        and total_result.failed == 0
    ):
        if group_summary_capture_skip_reason is not None:
            _record_group_summary_skip(
                total_result,
                observer,
                sync.name,
                group_summary_capture_skip_reason,
            )
        else:
            try:
                group_snapshot = materialize_group_summary_snapshot(
                    group_summary_records, ai_config
                )
                total_result.ai_group_summary = {
                    "status": "dry_run" if dry_run else "complete",
                    "delivery": "run_artifact",
                    "group_by": list(ai_config.group_by),
                    "groups": len(group_snapshot.groups),
                    "rows": group_snapshot.row_count,
                    "digest": group_snapshot.digest,
                    "provider_calls": 0,
                }
                if not dry_run:
                    total_result.ai_group_summary.update(
                        deliver_group_summary(
                            project_dir,
                            sync_name=sync.name,
                            sync_run_id=total_result.sync_run_id,
                            config=ai_config,
                            snapshot=group_snapshot,
                            client=ai_client,
                            client_factory=lambda: get_ai_client(ai_config),
                            sync_config=sync,
                            prompt_template=ai_prompt_template,
                            artifact_writer=group_summary_artifact_writer,
                        )
                    )
            except GroupSummaryError:
                _record_group_summary_skip(
                    total_result,
                    observer,
                    sync.name,
                    "budget, preflight, provider, or schema error",
                )
            except Exception:  # noqa: BLE001 - optional artifact delivery is non-fatal
                _record_group_summary_skip(
                    total_result,
                    observer,
                    sync.name,
                    "artifact or unexpected bounded error",
                )
    elif ai_config is not None and ai_config.group_by is not None and not dry_run:
        total_result.ai_group_summary = {
            "status": "skipped",
            "delivery": "run_artifact",
            "provider_calls": 0,
            "generation": "unavailable",
            "reason": "incomplete_run",
        }

    # Promote this run's snapshot to be the next diff's baseline (#755) —
    # only after a run with zero row failures across extraction and any
    # destination finalize step above, and never for a dry or interrupted
    # run. On partial failure/interruption the baseline is deliberately left
    # stale, so the same rows are reclassified as added/changed/removed again
    # next run rather than risking a row or removal that never reached the
    # destination being treated as delivered — same conservative posture as
    # #920's/#955's reconcile-on-next-run fixes.
    # A --limit run delivers only a prefix of the diff, so promoting the full
    # snapshot would make the skipped rows look delivered on the next run.
    if (
        sync.sync.incremental_strategy == "diff"
        and not dry_run
        and total_result.failed == 0
        and not total_result.interrupted
        and extract_limit is None
        and isinstance(source, SnapshotDiffSource)
    ):
        with _stage_ctx("source"):
            source.commit_snapshot_diff(profile, sync.name)

    # A complete, failure-free full-source run is the only safe point to
    # remove identities that disappeared from the source. Incremental,
    # watermark, diff, and exact-replay runs see only a subset of the source.
    # A partial/failed run must leave them available for a later retry
    # (ADR 0028 / ADR 0030).
    if (
        ai_config is not None
        and ai_config.skip_unchanged
        and ai_cache is not None
        and not dry_run
        and stream_consumed
        and not total_result.interrupted
        and total_result.failed == 0
        and extract_limit is None
        and total_result.skipped == total_result.skipped_ai_filter
        and cursor_field is None
        and sync.sync.incremental_strategy == "cursor"
        and not exact
    ):
        try:
            ai_cache.prune(sync.name, ai_cache_seen)
        except Exception as exc:  # noqa: BLE001 - cache is best effort
            if cache_warning_reporter is not None:
                cache_warning_reporter.report("write", exc)

    # Compute the record-level diff after extraction completes (#413).
    # Only meaningful when dry_run is set; the engine collected all
    # post-lookup source records into dry_run_records during the loop.
    if dry_run and compute_diff and not contract_failed:
        from drt.engine.diff import compute_diff as _compute_diff

        total_result.diff = _compute_diff(
            dry_run_records,
            sync.destination,
            sync.sync,
            limit=diff_limit,
            diff_fields=diff_fields,
        )
        # Deliberately not a SyncResult field: row values must never leak into
        # normal JSON/run-results serialization. The planner reads and encrypts
        # this process-local attribute immediately.
        total_result._plan_payload_records = plan_payload_records  # type: ignore[attr-defined]

    total_result.duration_seconds = round(time.perf_counter() - t0, 3)
    total_result.watermark_source = watermark_source
    # The value the extraction predicate actually used — lag-adjusted when
    # watermark.lag applied (#759). The persisted watermark is new_cursor_value.
    total_result.cursor_value_used = effective_cursor_value
    total_result.watermark_lag = watermark_lag_applied
    total_result.limit_applied = extract_limit

    # State + watermark persistence is the observer's responsibility (#548).
    # The CLI composes ``LoggingObserver`` + ``StatePersistingObserver`` so
    # default user-facing behaviour is unchanged. total_result.dry_run (set
    # above) lets a persisting observer refuse to record a cursor/run for
    # data that was only previewed, never sent (#978) — new_cursor_value
    # above reflects rows *seen* during extraction regardless of dry_run,
    # since extraction itself is not skipped; only destination.load() is.
    if notify_completion:
        try:
            observer.on_sync_completed(
                sync.name, total_result, started_at, new_cursor_value, cursor_field
            )
        except BaseException as exc:
            _mark_post_load_replay_warning(exc, total_result, observer, sync.name)
            raise

    if ai_batch_lease_error is not None:
        # The destination result was already accounted for and the normal
        # observer persistence boundary ran. Do not apply the sidecar: another
        # worker may have acquired the lease while renewal was unavailable.
        raise ai_batch_lease_error

    if ai_batch_lifecycle is not None:
        # Last on purpose: a crash before this line redelivers the paid results
        # instead of losing them.
        ai_batch_lifecycle.apply()

    return total_result
