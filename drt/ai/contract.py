"""The provider-neutral contract for the AI enrichment step.

Provider SDKs belong in ``drt.ai.providers`` and are imported lazily by the
factory.  Keeping this module SDK-free is what lets normal drt imports work
without installing the optional ``ai`` extra.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

from drt._redaction import redact_error_text
from drt.config.ai import AiConfig
from drt.config.models import SyncConfig

AiOutcomeKind = Literal["success", "refusal", "invalid_output", "retryable", "delivery_unknown"]
AiErrorKind = Literal["retryable", "delivery_unknown", "invalid_output", "refusal", "fatal"]


@dataclass(frozen=True)
class AiRequest:
    model: str
    prompt: str
    output_schema: dict[str, Any]
    system_prompt: str = ""
    max_output_tokens: int = 1024
    prompt_cache: bool = False
    api_key_env: str = "ANTHROPIC_API_KEY"
    provider_options: dict[str, Any] = field(default_factory=dict)


class AiProviderError(RuntimeError):
    """A provider operation failed with safe retry metadata."""

    def __init__(
        self,
        message: str,
        *,
        request_sent: bool,
        status_code: int | None = None,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(message)
        self.request_sent = request_sent
        self.status_code = status_code
        self.retry_after_seconds = retry_after_seconds


@dataclass(frozen=True)
class AiUsage:
    input_tokens: int = 0
    output_tokens: int = 0
    # Providers may expose a client-side estimate.  It is never a billing
    # assertion and is intentionally not rendered into logs or run results.
    total_cost_usd: float | None = None


@dataclass(frozen=True)
class AiOutcome:
    kind: AiOutcomeKind
    output: dict[str, Any] | None = None
    usage: AiUsage | None = None
    stop_reason: str | None = None
    error_category: str | None = None
    retry_after_seconds: float | None = None
    attempts: int = 1


class AiClient(Protocol):
    """Provider-neutral adapter surface consumed by the engine."""

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest: ...

    def output_schema(self, config: AiConfig) -> dict[str, Any]: ...

    def estimate_tokens(self, request: AiRequest) -> int: ...

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind: ...

    def report_usage(self, usage: AiUsage) -> None: ...

    def generate(self, request: AiRequest) -> AiOutcome: ...


@dataclass
class FakeAiClient:
    """Deterministic client for unit and contract tests."""

    estimated_tokens: int = 7
    outcome: AiOutcome = field(default_factory=lambda: AiOutcome("success", output={}))
    requests: list[AiRequest] = field(default_factory=list)
    generated: int = 0
    reported_usage: list[AiUsage] = field(default_factory=list)

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest:
        request = AiRequest(config.model or "", prompt, self.output_schema(config))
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
    entrypoint: str = "library",
    execution_enabled: bool = False,
) -> None:
    """Allow only the implemented realtime ``drt run`` execution path.

    ``run_sync()`` is a library API and therefore remains fail-closed by
    default.  The CLI explicitly opts into this gate after selecting the
    ordinary ``drt run`` entry point; MCP, serve, plan/apply, retry, test and
    build do not.
    """
    ai = getattr(getattr(sync, "sync", None), "ai", None)
    # A few extension-facing tests use lightweight MagicMock sync doubles;
    # only a parsed AiConfig can authorize this gate.
    if ai is None or not isinstance(ai, AiConfig):
        return
    if ai.skip_unchanged:
        raise ValueError(
            "sync.ai.skip_unchanged is not available yet; PR 2b must add durable AI state."
        )
    if entrypoint in {"plan", "apply"}:
        raise ValueError(
            "sync.ai is not executable by drt plan/apply; plan/apply never calls the model."
        )
    if entrypoint == "run":
        if dry_run or execution_enabled:
            return
        raise ValueError(
            "sync.ai is not executed yet by this entry point; realtime AI execution is only "
            "available through the `drt run` command."
        )
    if dry_run and entrypoint == "library":
        return
    raise ValueError(
        "sync.ai is not executed yet by this entry point; realtime AI execution is only "
        "available through the `drt run` command."
    )


def redact_prompt_preview(prompt: str, *, max_chars: int = 500) -> str:
    """Return a bounded, redacted, explicitly requested local preview."""
    preview = redact_error_text(prompt)
    return preview if len(preview) <= max_chars else preview[: max_chars - 1] + "…"


def get_ai_client(config: AiConfig) -> AiClient:
    """Return a provider adapter without importing an optional SDK eagerly."""
    if config.provider == "gemini":
        from drt.ai.providers.gemini import GeminiAdapter

        return GeminiAdapter()
    if config.provider == "anthropic":
        from drt.ai.providers.anthropic import AnthropicAdapter

        return AnthropicAdapter()
    if config.provider == "claude_code":
        from drt.ai.providers.claude_code import ClaudeCodeAdapter

        return ClaudeCodeAdapter()
    raise ValueError(f"Unsupported AI provider: {config.provider}")
