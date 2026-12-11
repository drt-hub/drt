"""Provider-neutral AI enrichment contracts used by the sync engine."""

from drt.ai.contract import (
    AiClient,
    AiErrorKind,
    AiOutcome,
    AiOutcomeKind,
    AiProviderError,
    AiRequest,
    AiUsage,
    FakeAiClient,
    ensure_ai_execution_allowed,
    get_ai_client,
    redact_prompt_preview,
)
from drt.ai.providers.anthropic import AnthropicAdapter

__all__ = [
    "AiClient",
    "AiErrorKind",
    "AiOutcome",
    "AiOutcomeKind",
    "AiProviderError",
    "AiRequest",
    "AiUsage",
    "AnthropicAdapter",
    "FakeAiClient",
    "ensure_ai_execution_allowed",
    "get_ai_client",
    "redact_prompt_preview",
]
