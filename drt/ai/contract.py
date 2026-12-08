"""The internal provider adapter contract for the AI enrichment step.

Only request construction and dry-run token estimation are implemented for
PR 1. ``AnthropicAdapter`` is deliberately SDK-free; the later provider PR
will add the generation implementation behind this same contract.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

from drt._redaction import redact_error_text
from drt.config.ai import AiConfig
from drt.config.models import SyncConfig

AiOutcomeKind = Literal["success", "refusal", "invalid_output", "retryable", "delivery_unknown"]
AiErrorKind = Literal["retryable", "delivery_unknown", "invalid_output", "refusal"]


@dataclass(frozen=True)
class AiRequest:
    model: str
    prompt: str
    output_schema: dict[str, Any]
    system_prompt: str = ""


@dataclass(frozen=True)
class AiUsage:
    input_tokens: int = 0
    output_tokens: int = 0


@dataclass(frozen=True)
class AiOutcome:
    kind: AiOutcomeKind
    output: dict[str, Any] | None = None
    usage: AiUsage | None = None
    stop_reason: str | None = None
    error_category: str | None = None


class AiClient(Protocol):
    """Provider-neutral adapter surface consumed by the engine."""

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest: ...

    def output_schema(self, config: AiConfig) -> dict[str, Any]: ...

    def estimate_tokens(self, request: AiRequest) -> int: ...

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind: ...

    def report_usage(self, usage: AiUsage) -> None: ...

    def generate(self, request: AiRequest) -> AiOutcome: ...


class AnthropicAdapter:
    """SDK-free phase-one adapter placeholder."""

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest:
        return AiRequest(config.model, prompt, self.output_schema(config))

    def output_schema(self, config: AiConfig) -> dict[str, Any]:
        return config.output_schema

    def estimate_tokens(self, request: AiRequest) -> int:
        # PR 2 replaces this with Anthropic's count-tokens operation.
        request_input = json.dumps(
            {
                "system_prompt": request.system_prompt,
                "prompt": request.prompt,
                "output_schema": request.output_schema,
            },
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        return max(1, (len(request_input.encode("utf-8")) + 3) // 4)

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind:
        del error
        return "delivery_unknown" if request_sent else "retryable"

    def report_usage(self, usage: AiUsage) -> None:
        del usage

    def generate(self, request: AiRequest) -> AiOutcome:
        del request
        raise RuntimeError(
            "AI enrichment is not executed yet; install the PR 2 provider implementation."
        )


@dataclass
class FakeAiClient:
    """Deterministic client for unit and contract tests."""

    estimated_tokens: int = 7
    outcome: AiOutcome = field(default_factory=lambda: AiOutcome("success", output={}))
    requests: list[AiRequest] = field(default_factory=list)
    generated: int = 0
    reported_usage: list[AiUsage] = field(default_factory=list)

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest:
        request = AiRequest(config.model, prompt, self.output_schema(config))
        self.requests.append(request)
        return request

    def output_schema(self, config: AiConfig) -> dict[str, Any]:
        return config.output_schema

    def estimate_tokens(self, request: AiRequest) -> int:
        del request
        return self.estimated_tokens

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind:
        del error
        return "delivery_unknown" if request_sent else "retryable"

    def report_usage(self, usage: AiUsage) -> None:
        self.reported_usage.append(usage)

    def generate(self, request: AiRequest) -> AiOutcome:
        del request
        self.generated += 1
        return self.outcome


def ensure_ai_execution_allowed(
    sync: SyncConfig,
    *,
    dry_run: bool,
    entrypoint: str = "run",
) -> None:
    """Fail closed until generation is implemented in the next phase."""
    ai = getattr(getattr(sync, "sync", None), "ai", None)
    # A few extension-facing tests use lightweight MagicMock sync doubles;
    # only a parsed AiConfig can authorize this gate.
    if ai is None or not isinstance(ai, AiConfig):
        return
    if dry_run and entrypoint not in {"plan", "apply"}:
        return
    if entrypoint in {"plan", "apply"}:
        raise ValueError(
            "sync.ai is not executable by drt plan/apply yet; AI enrichment is dry-run only "
            "until PR 2."
        )
    raise ValueError(
        "sync.ai is not executed yet; AI enrichment is dry-run only until PR 2. "
        "Re-run with --dry-run to render prompts without calling a model."
    )


def redact_prompt_preview(prompt: str, *, max_chars: int = 500) -> str:
    """Return a bounded, explicitly requested local diagnostic preview."""
    preview = redact_error_text(prompt)
    return preview if len(preview) <= max_chars else preview[: max_chars - 1] + "…"


def get_ai_client(config: AiConfig) -> AiClient:
    """Return the SDK-free phase-one adapter for a configured provider."""
    if config.provider != "anthropic":  # defensive for callers bypassing Pydantic
        raise ValueError(f"Unsupported AI provider: {config.provider}")
    return AnthropicAdapter()
