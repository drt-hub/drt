"""Provider-neutral AI enrichment contracts used by the sync engine."""

from drt.ai.contract import (
    AiBatchHandle,
    AiBatchResult,
    AiBatchStatus,
    AiClient,
    AiErrorKind,
    AiOutcome,
    AiOutcomeKind,
    AiProviderError,
    AiRequest,
    AiUsage,
    BatchCapableAiClient,
    FakeAiClient,
    NarrativeCapableAiClient,
    ensure_ai_execution_allowed,
    ensure_ai_provider_allowed_on_server,
    get_ai_client,
    redact_prompt_preview,
)
from drt.ai.providers.anthropic import AnthropicAdapter
from drt.ai.providers.claude_code import ClaudeCodeAdapter
from drt.ai.providers.gemini import GeminiAdapter
from drt.ai.providers.openai import OpenAIAdapter

__all__ = [
    "AiBatchHandle",
    "AiBatchResult",
    "AiBatchStatus",
    "AiClient",
    "AiErrorKind",
    "AiOutcome",
    "AiOutcomeKind",
    "AiProviderError",
    "AiRequest",
    "AiUsage",
    "BatchCapableAiClient",
    "NarrativeCapableAiClient",
    "AnthropicAdapter",
    "ClaudeCodeAdapter",
    "GeminiAdapter",
    "OpenAIAdapter",
    "FakeAiClient",
    "ensure_ai_execution_allowed",
    "ensure_ai_provider_allowed_on_server",
    "get_ai_client",
    "redact_prompt_preview",
]
