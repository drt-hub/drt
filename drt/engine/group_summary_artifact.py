"""Atomic, content-safe delivery for group-summary run artifacts."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from drt.config.ai import AiConfig
from drt.engine.group_summary import (
    GroupSummaryError,
    GroupSummaryExecution,
    GroupSummaryPlan,
    GroupSummarySnapshot,
    build_group_summary_plan,
    execute_group_summary_plan,
)
from drt.state._atomic import atomic_write_json


class GroupSummaryArtifactError(ValueError):
    """The configured group-summary artifact is not safe to reuse or write."""


def _artifact_target(
    project_dir: Path,
    *,
    sync_name: str,
    sync_run_id: str,
    config: AiConfig,
) -> tuple[Path, str]:
    delivery = config.group_summary_delivery
    if delivery is None:
        raise GroupSummaryArtifactError(
            "sync.ai.group_by requires an artifact writer before provider generation."
        )
    relative = Path(delivery.path.format(sync_name=sync_name, sync_run_id=sync_run_id))
    root = project_dir.resolve()
    target = project_dir / relative
    if target.is_symlink():
        raise GroupSummaryArtifactError("group-summary artifact path must not be a symlink.")
    try:
        parent = target.parent.resolve()
    except OSError:
        raise GroupSummaryArtifactError(
            "group-summary artifact parent could not be resolved."
        ) from None
    if not parent.is_relative_to(root):
        raise GroupSummaryArtifactError(
            "group-summary artifact path must remain inside the project."
        )
    return target, relative.as_posix()


def _expected_metadata(
    *,
    sync_name: str,
    sync_run_id: str,
    config: AiConfig,
    snapshot: GroupSummarySnapshot,
    provider: str,
    model: str | None,
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "sync_name": sync_name,
        "sync_run_id": sync_run_id,
        "group_by": list(config.group_by or ()),
        "input_digest": snapshot.digest,
        "provider": provider,
        "model": model,
    }


def read_group_summary_artifact(
    project_dir: Path,
    *,
    sync_name: str,
    sync_run_id: str,
    config: AiConfig,
    snapshot: GroupSummarySnapshot,
    provider: str,
    model: str | None,
) -> tuple[str, dict[str, Any]] | None:
    """Return a valid matching artifact before generation, if one exists.

    This is an idempotency boundary for a run id, not a generation ledger:
    concurrent runs or a crash before the atomic write can still generate and
    pay twice.
    """
    target, relative = _artifact_target(
        project_dir,
        sync_name=sync_name,
        sync_run_id=sync_run_id,
        config=config,
    )
    if not target.exists():
        return None
    try:
        payload = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise GroupSummaryArtifactError(
            "existing group-summary artifact is unreadable; refusing to regenerate it."
        ) from None
    if not isinstance(payload, dict):
        raise GroupSummaryArtifactError("existing group-summary artifact has an invalid shape.")
    expected = _expected_metadata(
        sync_name=sync_name,
        sync_run_id=sync_run_id,
        config=config,
        snapshot=snapshot,
        provider=provider,
        model=model,
    )
    if any(payload.get(key) != value for key, value in expected.items()):
        raise GroupSummaryArtifactError(
            "existing group-summary artifact does not match this run; refusing to regenerate it."
        )
    summaries = payload.get("summaries")
    if not isinstance(summaries, list) or len(summaries) != len(snapshot.groups):
        raise GroupSummaryArtifactError("existing group-summary artifact has invalid summaries.")
    for group, item in zip(snapshot.groups, summaries, strict=True):
        if not isinstance(item, dict) or item.get("group") != group.key:
            raise GroupSummaryArtifactError("existing group-summary artifact has invalid groups.")
        summary = item.get("summary")
        if not isinstance(summary, dict) or not Draft202012Validator(config.output_schema).is_valid(
            summary
        ):
            raise GroupSummaryArtifactError(
                "existing group-summary artifact output failed its schema."
            )
    if not isinstance(payload.get("budget"), dict) or not isinstance(
        payload.get("provider_calls"), int
    ):
        raise GroupSummaryArtifactError(
            "existing group-summary artifact is missing bounded metadata."
        )
    return relative, payload


def write_group_summary_artifact(
    project_dir: Path,
    *,
    sync_name: str,
    sync_run_id: str,
    config: AiConfig,
    snapshot: GroupSummarySnapshot,
    plan: GroupSummaryPlan,
    execution: GroupSummaryExecution,
) -> str:
    """Write validated summaries without prompts or input rows."""
    target, relative = _artifact_target(
        project_dir,
        sync_name=sync_name,
        sync_run_id=sync_run_id,
        config=config,
    )
    payload: dict[str, Any] = {
        **_expected_metadata(
            sync_name=sync_name,
            sync_run_id=sync_run_id,
            config=config,
            snapshot=snapshot,
            provider=config.provider,
            model=config.model,
        ),
        "budget": asdict(plan.budget),
        "provider_calls": execution.calls,
        "summaries": [
            {"group": group.key, "summary": output}
            for group, output in zip(snapshot.groups, execution.outputs, strict=True)
        ],
    }
    if target.exists():
        try:
            existing = json.loads(target.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            raise GroupSummaryArtifactError(
                "existing group-summary artifact is unreadable; refusing to overwrite it."
            ) from None
        if existing == payload:
            return relative
        raise GroupSummaryArtifactError(
            "existing group-summary artifact differs for this run; refusing to overwrite it."
        )
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_json(target, payload)
    except OSError:
        raise GroupSummaryArtifactError(
            "group-summary artifact could not be written atomically."
        ) from None
    return relative


def deliver_group_summary(
    project_dir: Path,
    *,
    sync_name: str,
    sync_run_id: str | None,
    config: AiConfig,
    snapshot: GroupSummarySnapshot,
    client: Any | None,
    client_factory: Any,
    sync_config: Any,
    prompt_template: str | None,
    artifact_writer: Any,
) -> dict[str, Any]:
    """Reuse or generate one run artifact, with all spending after the checks."""
    if artifact_writer is None:
        raise GroupSummaryError(
            "sync.ai.group_by requires an artifact writer before provider generation."
        )
    if sync_run_id is None:
        raise GroupSummaryError(
            "sync.ai.group_by requires a sync run id before provider generation."
        )
    existing = read_group_summary_artifact(
        project_dir,
        sync_name=sync_name,
        sync_run_id=sync_run_id,
        config=config,
        snapshot=snapshot,
        provider=config.provider,
        model=config.model,
    )
    if existing is not None:
        artifact_path, payload = existing
        return {
            "artifact_path": artifact_path,
            "provider_calls": payload["provider_calls"],
            "generation": "reused",
            "budget": payload["budget"],
        }

    if client is None:
        client = client_factory()
    ensure_available = getattr(client, "ensure_available", None)
    if callable(ensure_available):
        ensure_available(config)
    plan = build_group_summary_plan(
        snapshot,
        sync_config,
        client,
        prompt_template=prompt_template,
    )
    execution = execute_group_summary_plan(plan, sync_config, client)
    artifact_path = artifact_writer(
        project_dir,
        sync_name=sync_name,
        sync_run_id=sync_run_id,
        config=config,
        snapshot=snapshot,
        plan=plan,
        execution=execution,
    )
    return {
        "artifact_path": artifact_path,
        "provider_calls": execution.calls,
        "input_tokens_estimate": plan.budget.input_tokens,
        "output_tokens_reserved": plan.budget.output_tokens,
        "generation": "validated",
    }
