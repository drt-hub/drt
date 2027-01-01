"""Bounded, provider-neutral group-summary planning and execution.

Group summaries deliberately do not calculate metrics. The rows presented to
the model are the post-mask rows selected by the source query; counts, sums,
and other authoritative facts remain SQL-owned inputs.
"""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from drt.ai.contract import AiClient, AiOutcome, AiRequest
from drt.config.ai import MAX_GROUP_SUMMARY_INPUT_BYTES, AiConfig
from drt.config.models import SyncConfig
from drt.state._atomic import atomic_write_json
from drt.templates.renderer import render_sandboxed_template_with_context


class GroupSummaryError(ValueError):
    """The group-summary input, budget, provider result, or delivery is unsafe."""


def _canonical(value: Any) -> str:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
    except (TypeError, ValueError) as exc:
        raise GroupSummaryError(
            "sync.ai.group_by could not canonicalize a post-mask row; no provider call was made."
        ) from exc


def _canonical_bytes(value: Any) -> int:
    return len(_canonical(value).encode("utf-8"))


@dataclass(frozen=True)
class GroupSummary:
    key: dict[str, Any]
    rows: tuple[dict[str, Any], ...] = field(repr=False)


@dataclass(frozen=True)
class GroupSummarySnapshot:
    groups: tuple[GroupSummary, ...] = field(repr=False)
    digest: str
    row_count: int


@dataclass(frozen=True)
class GroupSummaryRequest:
    index: int
    group: GroupSummary = field(repr=False)
    request: AiRequest = field(repr=False)
    input_bytes: int


@dataclass(frozen=True)
class GroupSummaryBudget:
    groups: int
    rows: int
    calls: int
    input_tokens: int
    output_tokens: int


@dataclass(frozen=True)
class GroupSummaryPlan:
    snapshot_digest: str
    requests: tuple[GroupSummaryRequest, ...] = field(repr=False)
    budget: GroupSummaryBudget
    output_schema: dict[str, Any] = field(repr=False)


@dataclass(frozen=True)
class GroupSummaryExecution:
    outputs: tuple[dict[str, Any], ...] = field(repr=False)
    calls: int


def materialize_group_summary_snapshot(
    records: list[dict[str, Any]], config: AiConfig
) -> GroupSummarySnapshot:
    """Group already-prepared rows in deterministic order, without aggregation."""
    assert config.group_by is not None
    if len(records) > config.max_rows:
        raise GroupSummaryError(
            "sync.ai.max_rows guard tripped before model spend: "
            f"{len(records)} rows exceeds max_rows={config.max_rows}."
        )

    grouped: dict[tuple[str, ...], tuple[dict[str, Any], list[dict[str, Any]]]] = {}
    for record in records:
        key_values: dict[str, Any] = {}
        key_parts: list[str] = []
        for field_name in config.group_by:
            if field_name not in record:
                raise GroupSummaryError(
                    "sync.ai.group_by field "
                    f"{field_name!r} is missing from a post-mask row; no provider call was made."
                )
            value = record[field_name]
            key_values[field_name] = value
            key_parts.append(_canonical(value))
        group_key = tuple(key_parts)
        if group_key not in grouped:
            grouped[group_key] = (key_values, [])
        rows = grouped[group_key][1]
        rows.append(deepcopy(record))
        if len(rows) > config.max_rows_per_group:
            raise GroupSummaryError(
                "sync.ai.max_rows_per_group guard tripped before model spend: "
                f"a group exceeds max_rows_per_group={config.max_rows_per_group}."
            )
        if len(grouped) > config.max_groups:
            raise GroupSummaryError(
                "sync.ai.max_groups guard tripped before model spend: "
                f"more than {config.max_groups} groups were found."
            )

    ordered: list[GroupSummary] = []
    for _key, (key_values, rows) in sorted(grouped.items(), key=lambda item: item[0]):
        rows.sort(key=_canonical)
        group = GroupSummary(key=key_values, rows=tuple(rows))
        group_bytes = _canonical_bytes({"group": group.key, "rows": group.rows})
        if group_bytes > min(config.max_group_input_bytes, MAX_GROUP_SUMMARY_INPUT_BYTES):
            raise GroupSummaryError(
                "sync.ai.max_group_input_bytes guard tripped before model spend: "
                f"one group is {group_bytes} bytes."
            )
        ordered.append(group)

    body = [{"group": group.key, "rows": group.rows} for group in ordered]
    digest = "sha256:" + hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest()
    return GroupSummarySnapshot(tuple(ordered), digest, len(records))


def _render_prompt(template: str, group: GroupSummary) -> str:
    rendered = render_sandboxed_template_with_context(
        template,
        group=group.key,
        rows=list(group.rows),
    )
    payload = {"group": group.key, "rows": list(group.rows)}
    return f"{rendered}\n\nDRT group summary input (JSON):\n{_canonical(payload)}"


def _validate_output(outcome: AiOutcome, schema: dict[str, Any]) -> dict[str, Any]:
    if outcome.kind != "success" or outcome.output is None:
        raise GroupSummaryError(
            "sync.ai.group_by provider result was not usable; no summary delivered."
        )
    try:
        json.dumps(outcome.output, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise GroupSummaryError("sync.ai.group_by provider result was not valid JSON.") from exc
    if not isinstance(outcome.output, dict) or not Draft202012Validator(schema).is_valid(
        outcome.output
    ):
        raise GroupSummaryError("sync.ai.group_by provider result failed output_schema validation.")
    return dict(outcome.output)


def build_group_summary_plan(
    snapshot: GroupSummarySnapshot,
    sync_config: SyncConfig,
    client: AiClient,
    *,
    prompt_template: str | None = None,
) -> GroupSummaryPlan:
    """Build and budget every group request before the first generation call."""
    ai_config = sync_config.sync.ai
    if ai_config is None or ai_config.group_by is None:
        raise GroupSummaryError("sync.ai.group_by is not configured.")
    template = prompt_template if prompt_template is not None else ai_config.prompt
    if template is None:
        raise GroupSummaryError("sync.ai.group_by requires a prompt.")
    if len(snapshot.groups) > ai_config.max_groups:
        raise GroupSummaryError(
            "sync.ai.max_groups guard tripped before model spend: "
            f"{len(snapshot.groups)} groups exceeds max_groups={ai_config.max_groups}."
        )
    for group in snapshot.groups:
        if len(group.rows) > ai_config.max_rows_per_group:
            raise GroupSummaryError(
                "sync.ai.max_rows_per_group guard tripped before model spend: "
                f"a group exceeds max_rows_per_group={ai_config.max_rows_per_group}."
            )
        group_bytes = _canonical_bytes({"group": group.key, "rows": group.rows})
        if group_bytes > min(ai_config.max_group_input_bytes, MAX_GROUP_SUMMARY_INPUT_BYTES):
            raise GroupSummaryError(
                "sync.ai.max_group_input_bytes guard tripped before model spend: "
                f"one group is {group_bytes} bytes."
            )

    requests: list[GroupSummaryRequest] = []
    input_tokens = 0
    from drt.engine.sync import _estimate_ai_tokens_with_policy

    for index, group in enumerate(snapshot.groups):
        try:
            prompt = _render_prompt(template, group)
            request = client.render_request(ai_config, prompt)
            request = replace(request, max_output_tokens=ai_config.max_output_tokens)
            estimate = _estimate_ai_tokens_with_policy(
                client, request, sync_config.sync.retry, _group_limiter(sync_config)
            )
        except GroupSummaryError:
            raise
        except Exception as exc:  # noqa: BLE001 - safe preflight boundary
            raise GroupSummaryError(
                "sync.ai.group_by preflight could not build a safe provider request; "
                "no provider call was made."
            ) from exc
        if estimate < 0:
            raise GroupSummaryError(
                "sync.ai.group_by could not establish a safe input-token estimate; "
                "no provider call was made."
            )
        input_tokens += estimate
        if input_tokens > ai_config.max_input_tokens:
            raise GroupSummaryError(
                "sync.ai.max_input_tokens guard tripped before model spend: "
                f"{input_tokens} estimated tokens exceeds max_input_tokens="
                f"{ai_config.max_input_tokens}."
            )
        requests.append(
            GroupSummaryRequest(
                index=index,
                group=group,
                request=request,
                input_bytes=_canonical_bytes({"group": group.key, "rows": group.rows}),
            )
        )

    output_tokens = len(requests) * ai_config.max_output_tokens
    if output_tokens > ai_config.max_total_output_tokens:
        raise GroupSummaryError(
            "sync.ai.max_total_output_tokens guard tripped before model spend: "
            f"{output_tokens} reserved tokens exceeds max_total_output_tokens="
            f"{ai_config.max_total_output_tokens}."
        )
    return GroupSummaryPlan(
        snapshot.digest,
        tuple(requests),
        GroupSummaryBudget(
            len(requests),
            snapshot.row_count,
            len(requests),
            input_tokens,
            output_tokens,
        ),
        ai_config.output_schema,
    )


def _group_limiter(sync_config: SyncConfig) -> Any:
    # Group planning is sequential. The provider-faithful estimator is still
    # called through the existing retry policy, but no generation can happen in
    # this function.
    from drt.engine.sync import _ai_limiter

    return _ai_limiter(sync_config.sync.ai, sync_config.sync)


def execute_group_summary_plan(
    plan: GroupSummaryPlan,
    sync_config: SyncConfig,
    client: AiClient,
) -> GroupSummaryExecution:
    """Generate one validated result per group using the existing retry policy."""
    ai_config = sync_config.sync.ai
    if ai_config is None or ai_config.group_by is None:
        raise GroupSummaryError("sync.ai.group_by is not configured.")
    outputs: list[dict[str, Any]] = []
    from drt.engine.sync import _generate_ai_with_policy

    for item in plan.requests:
        outcome = _generate_ai_with_policy(
            client,
            item.request,
            sync_config.sync.retry,
            _group_limiter(sync_config),
        )
        outputs.append(_validate_output(outcome, plan.output_schema))
    return GroupSummaryExecution(tuple(outputs), len(outputs))


def write_group_summary_artifact(
    project_dir: Path,
    path_template: str,
    *,
    sync_name: str,
    sync_run_id: str,
    snapshot: GroupSummarySnapshot,
    outputs: tuple[dict[str, Any], ...],
) -> Path:
    """Write only validated summaries to the explicit run-scoped artifact."""
    path = project_dir / path_template.format(sync_name=sync_name, sync_run_id=sync_run_id)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise GroupSummaryError(
            "sync.ai.group_summary artifact delivery failed before completion."
        ) from exc
    body = [
        {"group": group.key, "summary": output}
        for group, output in zip(snapshot.groups, outputs, strict=True)
    ]
    try:
        atomic_write_json(path, body)
    except OSError as exc:
        raise GroupSummaryError(
            "sync.ai.group_summary artifact delivery failed before completion."
        ) from exc
    return path
