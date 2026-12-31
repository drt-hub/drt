"""Explicit, terminal-only AI step previews.

This module deliberately does not call :func:`drt.engine.sync.run_sync`.  A
preview is allowed to read the source and destination lookup tables, but it
must not construct the normal observer/state/history/DLQ lifecycle or touch a
destination write surface.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from drt.ai import AiClient, AiOutcome, AiRequest, get_ai_client
from drt.config.ai_prompt import load_context_blocks, load_prompt_file
from drt.config.models import LookupConfig, SyncConfig
from drt.config.profiles import ProfileConfigLike
from drt.destinations.lookup import apply_lookups, build_lookup_map
from drt.engine.computed_fields import apply_computed_fields
from drt.engine.contract import check_contract, drop_extra_columns
from drt.engine.field_mappings import apply_field_mappings
from drt.engine.masking import apply_mask
from drt.engine.resolver import resolve_model_ref
from drt.engine.sync import (
    _ai_input_token_limit_enabled,
    _ai_limiter,
    _ai_mask_field_error,
    _ai_output_is_valid,
    _estimate_ai_tokens_with_policy,
    _generate_ai_with_policy,
    _missing_mask_fields,
    _reject_reserved_ai_fields,
    batch,
)
from drt.templates.renderer import render_sandboxed_template

AI_PREVIEW_DEFAULT_ROWS = 5
AI_PREVIEW_HARD_MAX_ROWS = 20


@dataclass(frozen=True)
class AiPreviewResult:
    """The only data returned by an AI preview; prompts and source rows stay local."""

    sync_name: str
    outputs: tuple[dict[str, Any], ...]
    input_tokens_estimate: int
    max_output_tokens: int


def _post_transform_rows(
    sync: SyncConfig,
    source: Any,
    profile: ProfileConfigLike,
    project_dir: Path,
    vars: dict[str, Any] | None,
    rows: int,
) -> list[dict[str, Any]]:
    """Read at most ``rows`` records through the normal pre-AI transforms."""
    query = resolve_model_ref(
        sync.model,
        project_dir,
        profile,
        # The preview never reads or advances a watermark. Users can put an
        # explicit predicate in the model when they want a narrower sample.
        cursor_field=None,
        last_cursor_value=None,
        vars=vars,
        dbt_relation_name=sync._dbt_relation_name,
        dbt_manifest_resolved=sync._dbt_contract_resolved,
    )
    records_iter = source.extract(query, profile, query_tags=None)

    lookup_maps: dict[str, tuple[LookupConfig, dict[tuple[Any, ...], Any]]] = {}
    lookups = getattr(sync.destination, "lookups", None)
    if lookups:
        for column, config in lookups.items():
            lookup_maps[column] = (config, build_lookup_map(sync.destination, config))

    contract = sync.contract if sync.columns is not None else None
    contract_checked = False
    mask_fields_checked = False
    transformed: list[dict[str, Any]] = []

    for raw_batch in batch(records_iter, sync.sync.batch_size):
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
            record_batch, _errors, lookup_fatal = apply_lookups(
                record_batch, lookup_maps, sync.sync.on_error
            )
            if lookup_fatal:
                raise ValueError(
                    "AI preview stopped because a destination lookup failed under on_error=fail."
                )
            if not record_batch:
                continue

        record_batch, _errors = apply_computed_fields(
            record_batch, sync.sync.computed_fields, sync.sync.on_error
        )
        record_batch = apply_field_mappings(record_batch, sync.sync.field_mappings)
        _reject_reserved_ai_fields(record_batch)
        if not mask_fields_checked and record_batch:
            missing = _missing_mask_fields(record_batch, sync.sync.mask)
            if missing:
                raise ValueError(_ai_mask_field_error(missing))
            mask_fields_checked = True

        transformed.extend(apply_mask(record_batch, sync.sync.mask))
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
) -> AiPreviewResult:
    """Generate a bounded AI sample without any delivery or durable side effect."""
    ai_config = sync.sync.ai
    if ai_config is None:
        raise ValueError("AI preview requires a sync.ai configuration.")
    if ai_config.mode == "batch":
        raise ValueError(
            "AI preview supports only sync.ai.mode: realtime; batch mode is never submitted "
            "by `drt ai-preview`."
        )
    if ai_config.narrative is not None:
        raise ValueError(
            "AI preview does not support sync.ai.narrative; narrative is a separate run-level "
            "capability and is not generated by this CLI-only command."
        )
    if rows < 1:
        raise ValueError("--rows must be a positive integer.")
    if rows > AI_PREVIEW_HARD_MAX_ROWS:
        raise ValueError(f"--rows cannot exceed the hard maximum of {AI_PREVIEW_HARD_MAX_ROWS}.")
    if rows > ai_config.max_rows:
        raise ValueError(
            f"--rows {rows} exceeds sync.ai.max_rows={ai_config.max_rows}; "
            "lower --rows or raise the configured guard."
        )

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
    assert prompt_template is not None

    prepared = _post_transform_rows(sync, source, profile, project_dir, vars, rows)
    adapter = ai_client or get_ai_client(ai_config)
    ensure_available = getattr(adapter, "ensure_available", None)
    if callable(ensure_available):
        ensure_available(ai_config)

    if not prepared:
        return AiPreviewResult(sync.name, (), 0, ai_config.max_output_tokens)

    limiter = _ai_limiter(ai_config, sync.sync)
    input_limit_enabled = _ai_input_token_limit_enabled(ai_config)
    requests: list[AiRequest] = []
    input_tokens = 0
    # This is a complete preflight: no generation happens until every selected
    # row has rendered and the aggregate input budget has passed.
    for record in prepared:
        prompt = render_sandboxed_template(prompt_template, record)
        request = adapter.render_request(ai_config, prompt)
        request = replace(request, max_output_tokens=ai_config.max_output_tokens)
        if input_limit_enabled:
            estimate = _estimate_ai_tokens_with_policy(adapter, request, sync.sync.retry, limiter)
            if estimate < 0:
                raise ValueError(
                    "AI preview could not establish a safe input-token estimate; "
                    "no model call was made."
                )
            input_tokens += estimate
            if input_tokens > ai_config.max_input_tokens:
                raise ValueError(
                    "sync.ai.max_input_tokens guard tripped before model spend: "
                    f"{input_tokens} estimated tokens exceeds "
                    f"max_input_tokens={ai_config.max_input_tokens}."
                )
        requests.append(request)

    outputs: list[dict[str, Any]] = []
    for index, request in enumerate(requests, start=1):
        outcome: AiOutcome = _generate_ai_with_policy(adapter, request, sync.sync.retry, limiter)
        if outcome.kind != "success" or outcome.output is None:
            category = outcome.error_category or outcome.kind
            raise ValueError(f"AI preview row {index} failed: {category}.")
        if outcome.usage is not None and outcome.usage.output_tokens > ai_config.max_output_tokens:
            raise ValueError(
                f"AI preview row {index} exceeded sync.ai.max_output_tokens="
                f"{ai_config.max_output_tokens}; no output was shown."
            )
        if not _ai_output_is_valid(outcome.output, ai_config.output_schema):
            raise ValueError(f"AI preview row {index} failed sync.ai.output_schema validation.")
        outputs.append(dict(outcome.output))

    return AiPreviewResult(
        sync.name,
        tuple(outputs),
        input_tokens,
        ai_config.max_output_tokens,
    )
