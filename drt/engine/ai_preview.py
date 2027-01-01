"""Explicit, terminal-only AI step previews.

This module deliberately does not call :func:`drt.engine.sync.run_sync`.  A
preview is allowed to read the source and destination lookup tables, but it
must not construct the normal observer/state/history/DLQ lifecycle or touch a
destination write surface.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from itertools import islice
from pathlib import Path
from typing import Any, Literal

from drt.ai import AiClient, AiOutcome, AiRequest, get_ai_client
from drt.config.ai_prompt import load_context_blocks, load_prompt_file
from drt.config.models import LookupConfig, SyncConfig
from drt.config.profiles import ProfileConfigLike
from drt.destinations.lookup import apply_lookups, build_lookup_map
from drt.engine.ai_lookups import (
    AiLookupMap,
    append_ai_lookup_context,
    apply_ai_lookup_rows,
    load_ai_lookup_maps,
)
from drt.engine.ai_output import ensure_ai_output_columns_available
from drt.engine.computed_fields import apply_computed_fields
from drt.engine.contract import check_contract, drop_extra_columns
from drt.engine.field_mappings import apply_field_mappings
from drt.engine.masking import apply_mask
from drt.engine.resolver import is_sql_source_profile, resolve_model_ref
from drt.engine.sync import (
    _ai_input_token_limit_enabled,
    _ai_limiter,
    _ai_mask_field_error,
    _ai_output_is_valid,
    _apply_watermark_lag,
    _estimate_ai_tokens_with_policy,
    _generate_ai_with_policy,
    _missing_mask_fields,
    _reject_reserved_ai_fields,
    _staged_source_iter,
    batch,
)
from drt.sources.base import IncrementalSource
from drt.state.manager import LocalStateManager, StateStore
from drt.state.watermark import WatermarkStorage
from drt.templates.renderer import render_sandboxed_template

AI_PREVIEW_DEFAULT_ROWS = 5
AI_PREVIEW_HARD_MAX_ROWS = 20
AiPreviewErrorStage = Literal["config", "source", "lookup", "provider"]


class AiPreviewError(ValueError):
    """A preview failure tagged with its fixed, safe output category."""

    def __init__(self, stage: AiPreviewErrorStage, message: str) -> None:
        self.stage = stage
        super().__init__(message)


@contextmanager
def _preview_stage(stage: AiPreviewErrorStage) -> Iterator[None]:
    try:
        yield
    except AiPreviewError:
        raise
    except Exception as exc:  # noqa: BLE001 - convert at the preview boundary
        raise AiPreviewError(stage, str(exc)) from exc


@dataclass(frozen=True)
class AiPreviewResult:
    """The only data returned by an AI preview; prompts and source rows stay local."""

    sync_name: str
    outputs: tuple[dict[str, Any], ...]
    input_tokens_estimate: int
    max_output_tokens: int


@dataclass(frozen=True)
class AiRequestPreflight:
    """Rendered requests and their bounded input-token estimate."""

    requests: tuple[AiRequest, ...]
    input_tokens: int


def preflight_ai_requests(
    ai_config: Any,
    adapter: AiClient,
    records: list[dict[str, Any]],
    prompt_template: str,
    *,
    retry_config: Any,
    limiter: Any,
    enforce_input_limit: bool = True,
) -> AiRequestPreflight:
    """Render and estimate requests before any generation call.

    This is shared by ``ai-preview`` and ``ai-compare`` so both commands use
    the same input-token guard and provider request construction.  Callers
    deliberately provide a retry configuration with one attempt, matching the
    preview command's no-retry spend boundary.
    """
    with _preview_stage("config"):
        input_limit_enabled = _ai_input_token_limit_enabled(ai_config)
    requests: list[AiRequest] = []
    input_tokens = 0
    for record in records:
        with _preview_stage("config"):
            prompt = append_ai_lookup_context(
                render_sandboxed_template(prompt_template, record), record
            )
            request = adapter.render_request(ai_config, prompt)
        request = replace(request, max_output_tokens=ai_config.max_output_tokens)
        if input_limit_enabled:
            with _preview_stage("provider"):
                estimate = _estimate_ai_tokens_with_policy(adapter, request, retry_config, limiter)
            if estimate < 0:
                raise AiPreviewError(
                    "provider",
                    "AI preview could not establish a safe input-token estimate; "
                    "no model call was made.",
                )
            input_tokens += estimate
            if enforce_input_limit and input_tokens > ai_config.max_input_tokens:
                raise AiPreviewError(
                    "config",
                    "sync.ai.max_input_tokens guard tripped before model spend: "
                    f"{input_tokens} estimated tokens exceeds "
                    f"max_input_tokens={ai_config.max_input_tokens}.",
                )
        requests.append(request)
    return AiRequestPreflight(tuple(requests), input_tokens)


def _prepare_ai_prompt_records(
    records: list[dict[str, Any]],
    sync_options: Any,
    *,
    check_mask_fields: bool = True,
    lookup_result_columns: set[str] | None = None,
) -> tuple[list[dict[str, Any]], list[Any]]:
    """Apply the pure row preparation that must precede AI prompt rendering."""
    record_batch = [dict(record) for record in records]
    _reject_reserved_ai_fields(record_batch)
    try:
        record_batch, errors = apply_computed_fields(
            record_batch, sync_options.computed_fields, sync_options.on_error
        )
    except Exception as exc:  # noqa: BLE001 - sanitize row-preparation failures at this boundary
        field_name = _computed_field_name_from_error(exc, sync_options.computed_fields)
        if field_name is None:
            raise
        raise AiPreviewError(
            "config", f"AI input preparation failed for computed field {field_name!r}."
        ) from None
    record_batch = apply_field_mappings(record_batch, sync_options.field_mappings)
    _reject_reserved_ai_fields(record_batch)
    if check_mask_fields:
        missing = _missing_mask_fields(
            record_batch,
            sync_options.mask,
            available_via_lookup=lookup_result_columns,
        )
        if missing:
            raise ValueError(_ai_mask_field_error(missing))
    return apply_mask(record_batch, sync_options.mask), errors


def _computed_field_name_from_error(
    exc: Exception, computed_fields: dict[str, str] | None
) -> str | None:
    """Extract only the configured computed-field name from its row error."""
    if not computed_fields:
        return None
    message = str(exc)
    for field_name in computed_fields:
        if message.startswith(f"computed_fields[{field_name!r}]:"):
            return field_name
    return None


def _post_transform_rows(
    sync: SyncConfig,
    source: Any,
    profile: ProfileConfigLike,
    project_dir: Path,
    vars: dict[str, Any] | None,
    rows: int,
    state_manager: StateStore | None,
    watermark_storage: WatermarkStorage | None,
) -> list[dict[str, Any]]:
    """Read at most ``rows`` records through the normal pre-AI transforms."""
    if sync.sync.ai is not None and sync.sync.ai.provider == "claude_code":
        raise ValueError(
            "AI preview does not support provider claude_code: its output cannot be capped "
            "per call, so the preview could not bound what it spends."
        )
    cursor_field: str | None = None
    cursor_value: str | None = None
    if sync.sync.mode == "incremental":
        if sync.sync.incremental_strategy != "cursor":
            raise ValueError(
                "AI preview refuses incremental_strategy: diff; use `drt run` because "
                "the snapshot diff cannot be reproduced without its normal run lifecycle."
            )
        if sync.sync.backfill is not None:
            raise ValueError(
                "AI preview refuses sync.backfill; use `drt run` because a partial "
                "windowed extraction is not a faithful incremental sample."
            )
        cursor_field = sync.sync.cursor_field
        if not cursor_field:
            raise ValueError(
                "AI preview cannot filter this incremental sync because sync.cursor_field "
                "is missing."
            )

        # Match drt run's read-only fallback chain.  The preview never receives
        # an observer and never calls save/delete on either backend.
        configured_storage = watermark_storage
        if configured_storage is None and sync.sync.watermark is not None:
            from drt.engine.invocation import get_watermark_storage

            configured_storage = get_watermark_storage(sync, project_dir)
        if configured_storage is not None:
            cursor_value = configured_storage.get(sync.name)
        else:
            read_state = state_manager or LocalStateManager(project_dir)
            previous = read_state.get_last_sync(sync.name)
            cursor_value = previous.last_cursor_value if previous is not None else None

        watermark_source = "storage" if cursor_value is not None else None
        if cursor_value is None and sync.sync.watermark is not None:
            cursor_value = sync.sync.watermark.default_value
            watermark_source = "default_value" if cursor_value is not None else None
        if (
            cursor_value is not None
            and watermark_source == "storage"
            and sync.sync.watermark is not None
            and sync.sync.watermark.lag is not None
        ):
            cursor_value = _apply_watermark_lag(cursor_value, sync.sync.watermark.lag)

        if not is_sql_source_profile(profile) and not isinstance(source, IncrementalSource):
            raise ValueError(
                f"AI preview cannot apply the incremental watermark to source "
                f"{type(source).__name__}; this source has no extract_incremental "
                "capability. Use `drt run` or a source with server-side incremental filtering."
            )

    with _preview_stage("config"):
        query = resolve_model_ref(
            sync.model,
            project_dir,
            profile,
            cursor_field=cursor_field,
            last_cursor_value=cursor_value,
            vars=vars,
            dbt_relation_name=sync._dbt_relation_name,
            dbt_manifest_resolved=sync._dbt_contract_resolved,
        )
    with _preview_stage("source"):
        if sync.sync.mode == "incremental":
            records_iter = _staged_source_iter(
                source,
                query,
                profile,
                cursor_value=cursor_value,
                incremental=True,
                query_tags=None,
            )
        else:
            records_iter = source.extract(query, profile, query_tags=None)

    lookup_maps: dict[str, tuple[LookupConfig, dict[tuple[Any, ...], Any]]] = {}
    lookups = getattr(sync.destination, "lookups", None)
    if lookups:
        with _preview_stage("lookup"):
            for column, config in lookups.items():
                lookup_maps[column] = (config, build_lookup_map(sync.destination, config))

    ai_lookup_maps: AiLookupMap = {}
    if sync.sync.ai is not None and sync.sync.ai.lookups:
        with _preview_stage("lookup"):
            ai_lookup_maps = load_ai_lookup_maps(
                sync.sync.ai.lookups,
                source,
                profile,
                mask=sync.sync.mask,
                query_tags=None,
            )

    contract = sync.contract if sync.columns is not None else None
    contract_checked = False
    mask_fields_checked = False
    transformed: list[dict[str, Any]] = []

    while len(transformed) < rows:
        # Bound the source iterator before batching.  ``batch`` alone would
        # consume the configured batch_size (often 100) before this command
        # noticed that it only needed a few rows.
        remaining = rows - len(transformed)
        with _preview_stage("source"):
            raw_batch = next(batch(islice(records_iter, remaining), sync.sync.batch_size), [])
        if not raw_batch:
            break
        record_batch = [dict(record) for record in raw_batch]
        _reject_reserved_ai_fields(record_batch)

        if contract is not None and contract.enforced and not contract_checked:
            contract_checked = True
            assert sync.columns is not None
            result = check_contract(record_batch, sync.columns, contract.on_extra_columns)
            if not result.passed:
                raise ValueError(result.message())
        if contract is not None and contract.enforced and contract.on_extra_columns == "drop":
            assert sync.columns is not None
            record_batch = drop_extra_columns(record_batch, sync.columns)

        if lookup_maps:
            with _preview_stage("lookup"):
                record_batch, _errors, lookup_fatal = apply_lookups(
                    record_batch, lookup_maps, sync.sync.on_error
                )
            if lookup_fatal:
                raise AiPreviewError(
                    "lookup",
                    "AI preview stopped because a destination lookup failed under on_error=fail.",
                )
            if not record_batch:
                continue

        prepared_batch, _errors = _prepare_ai_prompt_records(
            record_batch,
            sync.sync,
            check_mask_fields=not mask_fields_checked,
            lookup_result_columns={
                column for lookup, _mapping in ai_lookup_maps.values() for column in lookup.columns
            },
        )
        if not mask_fields_checked and prepared_batch:
            mask_fields_checked = True

        if ai_lookup_maps:
            with _preview_stage("lookup"):
                prepared_batch = apply_ai_lookup_rows(prepared_batch, ai_lookup_maps)

        if sync.sync.ai is not None:
            for record in prepared_batch:
                ensure_ai_output_columns_available(record, sync.sync.ai)
        transformed.extend(prepared_batch)
        if len(transformed) >= rows:
            return transformed[:rows]

    return transformed


def preview_ai(
    sync: SyncConfig,
    source: Any,
    profile: ProfileConfigLike,
    project_dir: Path,
    *,
    rows: int,
    vars: dict[str, Any] | None = None,
    ai_client: AiClient | None = None,
    state_manager: StateStore | None = None,
    watermark_storage: WatermarkStorage | None = None,
) -> AiPreviewResult:
    """Generate a bounded AI sample without any delivery or durable side effect."""
    ai_config = sync.sync.ai
    if ai_config is None:
        raise AiPreviewError("config", "AI preview requires a sync.ai configuration.")
    if ai_config.mode == "batch":
        raise AiPreviewError(
            "config",
            "AI preview supports only sync.ai.mode: realtime; batch mode is never submitted "
            "by `drt ai-preview`.",
        )
    if ai_config.lookups and not is_sql_source_profile(profile):
        raise AiPreviewError(
            "config",
            "sync.ai.lookups require a read-only SQL warehouse/database source; "
            f"source profile {profile.type!r} is not supported.",
        )
    if ai_config.narrative is not None:
        raise AiPreviewError(
            "config",
            "AI preview does not support sync.ai.narrative; narrative is a separate run-level "
            "capability and is not generated by this CLI-only command.",
        )
    if rows < 1:
        raise AiPreviewError("config", "--rows must be a positive integer.")
    if rows > AI_PREVIEW_HARD_MAX_ROWS:
        raise AiPreviewError(
            "config", f"--rows cannot exceed the hard maximum of {AI_PREVIEW_HARD_MAX_ROWS}."
        )
    if rows > ai_config.max_rows:
        raise AiPreviewError(
            "config",
            f"--rows {rows} exceeds sync.ai.max_rows={ai_config.max_rows}; "
            "lower --rows or raise the configured guard.",
        )

    with _preview_stage("config"):
        prompt_template = ai_config.prompt
        if ai_config.prompt_file is not None:
            prompt_template = load_prompt_file(
                project_dir,
                ai_config.prompt_file,
                expected=ai_config._prompt_file_info,
            ).text
        if ai_config.context:
            ai_config._context_info = load_context_blocks(
                project_dir,
                ai_config.context,
                expected=ai_config._context_info or None,
            )
    if prompt_template is None:
        raise AiPreviewError("config", "AI preview requires a prompt or prompt_file.")

    with _preview_stage("config"):
        prepared = _post_transform_rows(
            sync,
            source,
            profile,
            project_dir,
            vars,
            rows,
            state_manager,
            watermark_storage,
        )
    with _preview_stage("provider"):
        adapter = ai_client or get_ai_client(ai_config)
        ensure_available = getattr(adapter, "ensure_available", None)
        if callable(ensure_available):
            ensure_available(ai_config)

    if not prepared:
        return AiPreviewResult(sync.name, (), 0, ai_config.max_output_tokens)

    with _preview_stage("config"):
        limiter = _ai_limiter(ai_config, sync.sync)
    preview_retry = sync.sync.retry.model_copy(update={"max_attempts": 1})
    # This is a complete preflight: no generation happens until every selected
    # row has rendered and the aggregate input budget has passed.
    preflight = preflight_ai_requests(
        ai_config,
        adapter,
        prepared,
        prompt_template,
        retry_config=preview_retry,
        limiter=limiter,
    )

    outputs: list[dict[str, Any]] = []
    for index, request in enumerate(preflight.requests, start=1):
        with _preview_stage("provider"):
            outcome: AiOutcome = _generate_ai_with_policy(adapter, request, preview_retry, limiter)
        if outcome.kind != "success" or outcome.output is None:
            category = outcome.error_category or outcome.kind
            raise AiPreviewError("provider", f"AI preview row {index} failed: {category}.")
        if outcome.usage is not None and outcome.usage.output_tokens > ai_config.max_output_tokens:
            raise AiPreviewError(
                "provider",
                f"AI preview row {index} exceeded sync.ai.max_output_tokens="
                f"{ai_config.max_output_tokens}; no output was shown.",
            )
        if not _ai_output_is_valid(outcome.output, ai_config.output_schema):
            raise AiPreviewError(
                "provider", f"AI preview row {index} failed sync.ai.output_schema validation."
            )
        outputs.append(dict(outcome.output))

    return AiPreviewResult(
        sync.name,
        tuple(outputs),
        preflight.input_tokens,
        ai_config.max_output_tokens,
    )
