"""The provider-neutral contract for the AI enrichment step.

Provider SDKs belong in ``drt.ai.providers`` and are imported lazily by the
factory.  Keeping this module SDK-free is what lets normal drt imports work
without installing the optional ``ai`` extra.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Iterator
from dataclasses import dataclass, field
from typing import Any, Literal, NoReturn, Protocol, runtime_checkable

from drt._redaction import redact_error_text
from drt.config.ai import AiConfig, AiNarrativeConfig
from drt.config.ai_prompt import context_preamble
from drt.config.models import SyncConfig

AiOutcomeKind = Literal["success", "refusal", "invalid_output", "retryable", "delivery_unknown"]
AiErrorKind = Literal["retryable", "delivery_unknown", "invalid_output", "refusal", "fatal"]


def _reject_nonstandard_json_constant(value: str) -> NoReturn:
    """Reject Python's non-standard NaN and Infinity JSON extensions."""
    raise ValueError(f"non-standard JSON constant: {value}")


def parse_ai_output(text: str) -> Any:
    """Parse model output as standard JSON, not Python's permissive superset."""
    return json.loads(text, parse_constant=_reject_nonstandard_json_constant)


@dataclass(frozen=True)
class AiRequest:
    model: str
    prompt: str
    output_schema: dict[str, Any]
    system_prompt: str = ""
    max_output_tokens: int = 1024
    prompt_cache: bool = False
    api_key_env: str = "ANTHROPIC_API_KEY"
    base_url: str | None = None
    provider: str = "anthropic"
    allow_private_hosts: bool = False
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
        error_code: str | None = None,
    ) -> None:
        super().__init__(message)
        self.request_sent = request_sent
        self.status_code = status_code
        self.retry_after_seconds = retry_after_seconds
        self.error_code = error_code


@dataclass(frozen=True)
class AiUsage:
    input_tokens: int = 0
    output_tokens: int = 0
    cache_write_input_tokens: int | None = None
    cache_read_input_tokens: int | None = None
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
    response_model: str | None = None
    response_id: str | None = None
    # Provider adapters may return the runtime identity that actually served
    # the request.  The engine uses this for provider-specific cache writes;
    # it is intentionally not part of outcome equality or the generic wire
    # contract.
    runtime_fingerprint: dict[str, str | int | None] | None = field(
        default=None, compare=False, repr=False
    )
    # A provider may successfully serve a response whose runtime identity was
    # not stable for the whole call. Such output remains usable for this run,
    # but must not be persisted as a reusable cache entry.
    cacheable: bool = True


@dataclass(frozen=True)
class AiBatchHandle:
    """Provider-neutral handle returned after a batch is accepted."""

    batch_id: str


@dataclass(frozen=True)
class AiBatchStatus:
    """Provider-neutral status observed while polling a batch."""

    batch_id: str
    status: str


@dataclass(frozen=True)
class AiBatchResult:
    """One terminal result associated with its opaque custom ID."""

    custom_id: str
    outcome: AiOutcome


class AiClient(Protocol):
    """Provider-neutral adapter surface consumed by the engine."""

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest: ...

    def output_schema(self, config: AiConfig) -> dict[str, Any]: ...

    def estimate_tokens(self, request: AiRequest) -> int: ...

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind: ...

    def report_usage(self, usage: AiUsage) -> None: ...

    def generate(self, request: AiRequest) -> AiOutcome: ...


@runtime_checkable
class BatchCapableAiClient(AiClient, Protocol):
    """Optional capability for asynchronous provider batch execution.

    This is deliberately additive: the frozen ``AiClient`` surface and the
    frozen source/destination/state protocols do not change. PR 1 defines the
    seam only; the engine must still fail closed until a later PR implements
    the submission, polling, and result-application lifecycle.
    """

    def submit_batch(self, requests: list[tuple[str, AiRequest]]) -> AiBatchHandle: ...

    def retrieve_batch_status(self, batch_id: str) -> AiBatchStatus: ...

    def stream_batch_results(
        self, batch_id: str, custom_ids: Collection[str], output_schema: dict[str, Any]
    ) -> Iterator[AiBatchResult]: ...


@runtime_checkable
class NarrativeCapableAiClient(AiClient, Protocol):
    """Optional capability for the run-level narrative lifecycle.

    The seam is additive to the frozen ``AiClient`` contract. No current
    provider advertises it. The current lifecycle uses this additive seam for
    the explicit run-artifact target; other narrative delivery targets remain
    fail-closed.
    """

    def render_narrative_request(
        self, config: AiConfig, narrative: AiNarrativeConfig, prompt: str
    ) -> AiRequest: ...


@dataclass
class FakeAiClient:
    """Deterministic client for unit and contract tests."""

    estimated_tokens: int = 7
    outcome: AiOutcome = field(default_factory=lambda: AiOutcome("success", output={}))
    requests: list[AiRequest] = field(default_factory=list)
    generated: int = 0
    reported_usage: list[AiUsage] = field(default_factory=list)

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest:
        system_prompt = context_preamble(config)
        request = AiRequest(
            config.model or "",
            prompt,
            self.output_schema(config),
            system_prompt=system_prompt,
            provider=config.provider,
        )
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
    allow_plan_generation: bool = False,
) -> None:
    """Allow only the implemented realtime ``drt run`` execution path.

    ``run_sync()`` is a library API and therefore remains fail-closed by
    default. The CLI explicitly opts into this gate after selecting the
    ordinary ``drt run`` entry point. MCP and serve may use the same gate only
    when their server owner enables the process-level setting; plan/apply,
    retry, test, build and orchestrator integrations remain fail-closed.
    """
    ai = getattr(getattr(sync, "sync", None), "ai", None)
    # A few extension-facing tests use lightweight MagicMock sync doubles;
    # only a parsed AiConfig can authorize this gate.
    if ai is None or not isinstance(ai, AiConfig):
        return
    if ai.narrative is not None:
        if dry_run:
            return
        if getattr(ai.narrative, "delivery", None) is None:
            raise ValueError(
                "sync.ai.narrative execution is not implemented yet without an explicit "
                "run_artifact delivery; destination-row and Slack delivery are not supported yet."
            )
        # Same opt-in as row-level AI: library, retry, build, test, plan/apply and
        # servers without the owner's setting fail before extraction.
        if entrypoint != "run" or not execution_enabled:
            raise ValueError(
                "sync.ai.narrative is not executed by this entry point; use `drt run`, or "
                "enable AI execution on the server."
            )
        return
    if entrypoint == "plan" and allow_plan_generation:
        if ai.mode != "realtime":
            raise ValueError(
                "drt plan --generate-ai supports only sync.ai mode: realtime; "
                "batch and narrative plans remain unavailable."
            )
        return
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


def ensure_ai_provider_allowed_on_server(sync: SyncConfig, *, entrypoint: str) -> None:
    """Refuse ``claude_code`` on a server, even with ``--allow-ai-execution``.

    That provider spends the operator's own Claude login. A server's callers are
    not that person, and unattended automation must use an API key (ADR 0028).
    """
    ai = getattr(getattr(sync, "sync", None), "ai", None)
    if isinstance(ai, AiConfig) and ai.provider == "claude_code":
        raise ValueError(
            f"sync.ai provider 'claude_code' runs only through `drt run`, not {entrypoint}. "
            "Use an API-key provider such as 'anthropic' for a server."
        )


def redact_prompt_preview(prompt: str, *, max_chars: int = 500) -> str:
    """Return a bounded, redacted, explicitly requested local preview."""
    preview = redact_error_text(prompt)
    return preview if len(preview) <= max_chars else preview[: max_chars - 1] + "…"


def get_ai_client(config: AiConfig) -> AiClient:
    """Return a provider adapter without importing an optional SDK eagerly."""
    if config.provider in {"openai", "openai_compatible"}:
        from drt.ai.providers.openai import OpenAIAdapter

        return OpenAIAdapter()
    if config.provider == "gemini":
        from drt.ai.providers.gemini import GeminiAdapter

        return GeminiAdapter()
    if config.provider == "anthropic":
        from drt.ai.providers.anthropic import AnthropicAdapter

        if config.auth is None:
            raise ValueError("sync.ai.auth is required for provider 'anthropic'.")
        max_requests = (
            config.batch.max_requests if config.mode == "batch" and config.batch else 1000
        )
        return AnthropicAdapter(max_requests=max_requests, api_key_env=config.auth.api_key_env)
    if config.provider == "claude_code":
        from drt.ai.providers.claude_code import ClaudeCodeAdapter

        return ClaudeCodeAdapter()
    raise ValueError(f"Unsupported AI provider: {config.provider}")
