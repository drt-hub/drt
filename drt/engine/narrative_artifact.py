"""Atomic, content-safe delivery for run-level narrative artifacts."""

from __future__ import annotations

import json
import os
from dataclasses import asdict
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from drt.config.ai import AiNarrativeConfig
from drt.engine.narrative import NarrativeExecution, NarrativeRequestPlan, NarrativeSnapshot


class NarrativeArtifactError(ValueError):
    """The configured run artifact could not be written safely."""


def _artifact_target(
    project_dir: Path,
    *,
    sync_name: str,
    sync_run_id: str,
    narrative: AiNarrativeConfig,
) -> tuple[Path, Path, str]:
    delivery = narrative.delivery
    if delivery is None:
        raise NarrativeArtifactError(
            "sync.ai.narrative requires an explicit run_artifact delivery for execution."
        )
    relative = Path(delivery.path.format(sync_name=sync_name, sync_run_id=sync_run_id))
    root = project_dir.resolve()
    target = project_dir / relative
    if target.is_symlink():
        raise NarrativeArtifactError("narrative artifact path must not be a symlink.")
    try:
        parent = target.parent.resolve()
    except OSError:
        raise NarrativeArtifactError("narrative artifact parent could not be resolved.") from None
    if not parent.is_relative_to(root):
        raise NarrativeArtifactError("narrative artifact path must remain inside the project.")
    return target, parent, relative.as_posix()


def read_narrative_artifact(
    project_dir: Path,
    *,
    sync_name: str,
    sync_run_id: str,
    ai_provider: str,
    ai_model: str | None,
    narrative: AiNarrativeConfig,
    snapshot: NarrativeSnapshot,
) -> tuple[str, dict[str, Any]] | None:
    """Read a valid run artifact before generation, if this run already has one.

    The artifact is the run-scoped idempotency boundary. It is intentionally
    not a durable generation ledger: if a process crashes after generation but
    before this file is atomically written, a later run may generate again.
    """
    target, _, relative = _artifact_target(
        project_dir,
        sync_name=sync_name,
        sync_run_id=sync_run_id,
        narrative=narrative,
    )
    if not target.exists():
        return None
    try:
        existing = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise NarrativeArtifactError(
            "existing narrative artifact is unreadable; refusing to regenerate it."
        ) from None
    if not isinstance(existing, dict):
        raise NarrativeArtifactError("existing narrative artifact has an invalid shape.")
    expected = {
        "schema_version": 1,
        "sync_name": sync_name,
        "sync_run_id": sync_run_id,
        "narrative_key": narrative.key,
        "input_digest": snapshot.digest,
        "provider": ai_provider,
        "model": ai_model,
    }
    if any(existing.get(key) != value for key, value in expected.items()):
        raise NarrativeArtifactError(
            "existing narrative artifact does not match this run; refusing to regenerate it."
        )
    output = existing.get("output")
    if not isinstance(output, dict) or not Draft202012Validator(narrative.output_schema).is_valid(
        output
    ):
        raise NarrativeArtifactError("existing narrative artifact output failed its schema.")
    if not isinstance(existing.get("budget"), dict) or not isinstance(
        existing.get("provider_calls"), int
    ):
        raise NarrativeArtifactError("existing narrative artifact is missing bounded metadata.")
    return relative, existing


def write_narrative_artifact(
    project_dir: Path,
    *,
    sync_name: str,
    sync_run_id: str,
    ai_provider: str,
    ai_model: str | None,
    narrative: AiNarrativeConfig,
    snapshot: NarrativeSnapshot,
    plan: NarrativeRequestPlan,
    execution: NarrativeExecution,
) -> str:
    """Atomically write one validated narrative, never its input or prompts.

    The run id makes the destination naturally idempotent for one run. If a
    caller retries with the same id, an identical existing artifact is reused;
    a different payload is rejected rather than overwritten.
    """
    target, parent, relative = _artifact_target(
        project_dir,
        sync_name=sync_name,
        sync_run_id=sync_run_id,
        narrative=narrative,
    )
    parent.mkdir(parents=True, exist_ok=True)

    payload: dict[str, Any] = {
        "schema_version": 1,
        "sync_name": sync_name,
        "sync_run_id": sync_run_id,
        "narrative_key": narrative.key,
        "input_digest": snapshot.digest,
        "provider": ai_provider,
        "model": ai_model,
        "budget": asdict(plan.reservation),
        "provider_calls": execution.calls,
        "output": execution.output,
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    if target.exists():
        if target.is_symlink():
            raise NarrativeArtifactError("narrative artifact path must not be a symlink.")
        try:
            existing = json.loads(target.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            raise NarrativeArtifactError(
                "existing narrative artifact is unreadable; refusing to overwrite it."
            ) from None
        if existing == payload:
            return relative
        raise NarrativeArtifactError(
            "existing narrative artifact differs for this run; refusing to overwrite it."
        )

    temporary = parent / f".{target.name}.{sync_run_id}.tmp"
    try:
        descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(encoded)
        temporary.replace(target)
    except FileExistsError:
        raise NarrativeArtifactError(
            "narrative artifact write is already in progress; refusing to replay it."
        ) from None
    except OSError:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass
        raise NarrativeArtifactError(
            "narrative artifact could not be written atomically."
        ) from None
    return relative
