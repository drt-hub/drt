"""CLI-only prompt-version comparison against labelled examples."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictStr, ValidationError

from drt.ai import AiClient, AiOutcome, get_ai_client
from drt.config.ai_prompt import load_context_blocks, load_prompt_file
from drt.config.models import SyncConfig
from drt.config.parser import _load_strict_yaml
from drt.engine.ai_preview import (
    AI_PREVIEW_HARD_MAX_ROWS,
    AiPreviewError,
    _preview_stage,
    preflight_ai_requests,
)
from drt.engine.sync import _ai_limiter, _ai_output_is_valid, _generate_ai_with_policy


class CompareExample(BaseModel):
    """One strict labelled example from the comparison file."""

    model_config = ConfigDict(extra="forbid")

    id: StrictStr | None = None
    input: dict[str, Any]
    expected: StrictStr = Field(min_length=1)


class CompareExamplesFile(BaseModel):
    """Versioned, strict comparison-file envelope."""

    model_config = ConfigDict(extra="forbid")

    version: Literal[1]
    examples: list[CompareExample] = Field(min_length=1)


@dataclass(frozen=True)
class AiCompareBucket:
    expected: str
    total: int
    correct: int
    incorrect: int


@dataclass(frozen=True)
class AiCompareVersionResult:
    name: str
    total: int
    correct: int
    incorrect: int
    by_expected: tuple[AiCompareBucket, ...]


@dataclass(frozen=True)
class AiCompareResult:
    sync_name: str
    versions: tuple[AiCompareVersionResult, ...]


def parse_examples(path: Path) -> tuple[CompareExample, ...]:
    """Load and strictly validate the labelled examples file."""
    try:
        raw = _load_strict_yaml(path)
        parsed = CompareExamplesFile.model_validate(raw)
    except (FileNotFoundError, OSError) as exc:
        raise AiPreviewError("config", f"could not read examples file: {path.name}.") from exc
    except ValidationError as exc:
        raise AiPreviewError(
            "config",
            "examples file must use version: 1 and strict examples with input and expected fields.",
        ) from exc
    return tuple(parsed.examples)


def _parse_versions(version_specs: list[str], project_dir: Path) -> list[tuple[str, str]]:
    if not version_specs:
        raise AiPreviewError("config", "at least one --version name=prompt_file is required.")
    versions: list[tuple[str, str]] = []
    seen: set[str] = set()
    for spec in version_specs:
        name, separator, prompt_file = spec.partition("=")
        if not separator or not name or not prompt_file:
            raise AiPreviewError("config", "each --version must use the form name=prompt_file.")
        if name in seen:
            raise AiPreviewError("config", f"duplicate prompt version name '{name}'.")
        seen.add(name)
        with _preview_stage("config"):
            load_prompt_file(project_dir, prompt_file)
        versions.append((name, prompt_file))
    return versions


def _validate_compare_config(sync: SyncConfig, value_field: str, row_count: int) -> None:
    ai_config = sync.sync.ai
    if ai_config is None:
        raise AiPreviewError("config", "AI compare requires a sync.ai configuration.")
    if ai_config.mode == "batch":
        raise AiPreviewError(
            "config",
            "AI compare supports only sync.ai.mode: realtime; batch mode is never submitted.",
        )
    if ai_config.narrative is not None:
        raise AiPreviewError(
            "config",
            "AI compare does not support sync.ai.narrative; use a per-row sync.ai configuration.",
        )
    if ai_config.provider == "claude_code":
        raise AiPreviewError(
            "config",
            "AI compare supports realtime API providers only; claude_code is not supported.",
        )
    if row_count > AI_PREVIEW_HARD_MAX_ROWS:
        raise AiPreviewError(
            "config",
            f"examples count {row_count} exceeds the hard maximum of "
            f"{AI_PREVIEW_HARD_MAX_ROWS}; examples are never truncated.",
        )
    if row_count > ai_config.max_rows:
        raise AiPreviewError(
            "config",
            f"examples count {row_count} exceeds sync.ai.max_rows={ai_config.max_rows}; "
            "examples are never truncated.",
        )
    properties = ai_config.output_schema.get("properties")
    if not isinstance(properties, dict) or value_field not in properties:
        raise AiPreviewError(
            "config",
            f"--value-field '{value_field}' must name a property in sync.ai.output_schema.",
        )


def _load_version_prompts(
    versions: list[tuple[str, str]], project_dir: Path
) -> list[tuple[str, str]]:
    loaded: list[tuple[str, str]] = []
    for name, prompt_file in versions:
        with _preview_stage("config"):
            prompt = load_prompt_file(project_dir, prompt_file).text
        loaded.append((name, prompt))
    return loaded


def compare_ai(
    sync: SyncConfig,
    project_dir: Path,
    *,
    examples_path: Path,
    version_specs: list[str],
    value_field: str,
    ai_client: AiClient | None = None,
) -> AiCompareResult:
    """Compare every prompt version against every labelled example.

    The complete request and token preflight runs for every version before the
    first generation call. This command has no source or destination object and
    performs no durable run lifecycle work.
    """
    examples = parse_examples(examples_path)
    _validate_compare_config(sync, value_field, len(examples))
    versions = _parse_versions(version_specs, project_dir)
    loaded_versions = _load_version_prompts(versions, project_dir)

    ai_config = sync.sync.ai
    assert ai_config is not None
    with _preview_stage("config"):
        if ai_config.context:
            ai_config._context_info = load_context_blocks(
                project_dir,
                ai_config.context,
                expected=ai_config._context_info or None,
            )
        adapter = ai_client or get_ai_client(ai_config)
        ensure_available = getattr(adapter, "ensure_available", None)
        if callable(ensure_available):
            ensure_available(ai_config)
        limiter = _ai_limiter(ai_config, sync.sync)
        retry_config = sync.sync.retry.model_copy(update={"max_attempts": 1})

    # Keep all rendered requests private until every version has passed its
    # independent row and input-token guards.
    preflighted: list[tuple[str, tuple[Any, ...]]] = []
    preflight_error: AiPreviewError | None = None
    for name, prompt_template in loaded_versions:
        try:
            preflight = preflight_ai_requests(
                ai_config,
                adapter,
                [example.input for example in examples],
                prompt_template,
                retry_config=retry_config,
                limiter=limiter,
            )
        except AiPreviewError as exc:
            # Finish the other version preflights before surfacing the first
            # error. No generation is allowed until every version has passed.
            if preflight_error is None:
                preflight_error = exc
            continue
        preflighted.append((name, preflight.requests))
    if preflight_error is not None:
        raise preflight_error

    results: list[AiCompareVersionResult] = []
    for name, requests in preflighted:
        counts: OrderedDict[str, list[int]] = OrderedDict()
        for example, request in zip(examples, requests, strict=True):
            with _preview_stage("provider"):
                outcome: AiOutcome = _generate_ai_with_policy(
                    adapter, request, retry_config, limiter
                )
            if outcome.kind != "success" or outcome.output is None:
                raise AiPreviewError("provider", "AI compare provider call failed.")
            if (
                outcome.usage is not None
                and outcome.usage.output_tokens > ai_config.max_output_tokens
            ):
                raise AiPreviewError("provider", "AI compare output exceeded the configured limit.")
            if not _ai_output_is_valid(outcome.output, ai_config.output_schema):
                raise AiPreviewError("provider", "AI compare output failed schema validation.")

            bucket = counts.setdefault(example.expected, [0, 0])
            bucket[0] += 1
            prediction = outcome.output.get(value_field)
            if isinstance(prediction, str) and prediction == example.expected:
                bucket[1] += 1

        buckets = tuple(
            AiCompareBucket(expected, total, correct, total - correct)
            for expected, (total, correct) in counts.items()
        )
        total = len(examples)
        correct = sum(bucket.correct for bucket in buckets)
        results.append(AiCompareVersionResult(name, total, correct, total - correct, buckets))

    return AiCompareResult(sync.name, tuple(results))
