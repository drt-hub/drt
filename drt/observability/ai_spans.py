"""Metadata-only tracing for realtime AI generation calls.

The mappings in this module target the OpenTelemetry GenAI Development
conventions documented by ADR 0028 on 2026-12-19.  The version is deliberately
explicit because those conventions are not a stable contract yet.  This module
is the only place where provider-specific observability mappings live.

No prompt, context, output, row, key, header, URL, provider body, or exception
text is accepted by the span helpers.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from urllib.parse import urlsplit

from drt.ai.contract import AiOutcome, AiProviderError, AiRequest
from drt.observability.otel import (
    build_status,
    get_tracer,
    safe_start_as_current_span,
    warn_observability,
)

# Pinned documentation target, not emitted as a span attribute: the amendment's
# allowlist intentionally excludes schema/version attributes.
GEN_AI_CONVENTION_VERSION = "development-2026-12-19"

_PROVIDER_OPERATION: dict[str, tuple[str, str]] = {
    "anthropic": ("chat", "anthropic"),
    "openai": ("chat", "openai"),
    "openai_compatible": ("chat", "openai_compatible"),
    "gemini": ("generate_content", "gemini"),
}
_DEFAULT_ENDPOINTS: dict[str, tuple[str, int]] = {
    "anthropic": ("api.anthropic.com", 443),
    "openai": ("api.openai.com", 443),
    "gemini": ("generativelanguage.googleapis.com", 443),
}
_OFFICIAL_OPENAI_BASE_URL = "https://api.openai.com/v1"
_SAFE_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}\Z")
_SAFE_RESPONSE_ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}\Z")
_SAFE_RESPONSE_MODEL = re.compile(r"[A-Za-z0-9_.:/@-]{1,128}\Z")
_OUTCOMES = frozenset(
    {"success", "refusal", "invalid_output", "retryable_exhausted", "delivery_unknown", "fatal"}
)
_FINISH_REASONS: dict[str, frozenset[str]] = {
    "anthropic": frozenset(
        {
            "end_turn",
            "max_tokens",
            "stop_sequence",
            "tool_use",
            "pause_turn",
            "refusal",
            "model_context_window_exceeded",
        }
    ),
    "openai": frozenset(
        {"stop", "length", "tool_calls", "function_call", "content_filter", "refusal"}
    ),
    "openai_compatible": frozenset(
        {"stop", "length", "tool_calls", "function_call", "content_filter", "refusal"}
    ),
    "gemini": frozenset(
        {
            "STOP",
            "MAX_TOKENS",
            "SAFETY",
            "RECITATION",
            "BLOCKLIST",
            "PROHIBITED_CONTENT",
            "SPII",
            "MALFORMED_RESPONSE",
            "MALFORMED_FUNCTION_CALL",
            "IMAGE_SAFETY",
            "IMAGE_PROHIBITED_CONTENT",
            "IMAGE_RECITATION",
            "IMAGE_OTHER",
            "CONTENT_BLOCKED",
            "ESCALATION",
            "PUP_LIMITED_DISABLED",
            "LANGUAGE",
            "UNEXPECTED_TOOL_CALL",
            "MODEL_ARMOR",
            "OTHER",
        }
    ),
}
_ERROR_TYPES = {
    "retryable": "retryable",
    "rate_limit": "rate_limit",
    "delivery_unknown": "delivery_unknown",
    "invalid_output": "invalid_output",
    "refusal": "refusal",
    "fatal": "fatal",
    "prompt_render_error": "invalid_output",
    "cancelled": "delivery_unknown",
}


def capture_current_context() -> Any:
    """Capture the current OTel context, or ``None`` when OTel is absent."""
    try:
        from opentelemetry import context as context_api

        return context_api.get_current()
    except Exception:
        return None


def _safe_identifier(value: Any) -> str | None:
    if not isinstance(value, str) or not _SAFE_IDENTIFIER.fullmatch(value):
        return None
    return value


def _safe_response_id(value: Any) -> str | None:
    if not isinstance(value, str) or not _SAFE_RESPONSE_ID.fullmatch(value):
        return None
    return value


def _safe_response_model(value: Any) -> str | None:
    if not isinstance(value, str) or not _SAFE_RESPONSE_MODEL.fullmatch(value):
        return None
    return value


def _finish_reason(value: Any, provider: str | None) -> str | None:
    if not isinstance(value, str):
        return None
    known = _FINISH_REASONS.get(provider or "")
    if known is None:
        known = frozenset().union(*_FINISH_REASONS.values())
    return value if value in known else "other"


def _verified_provider_name(request: AiRequest) -> str | None:
    if request.provider in {"anthropic", "gemini"}:
        return request.provider
    if request.provider == "openai" and request.base_url in {
        None,
        _OFFICIAL_OPENAI_BASE_URL,
    }:
        return "openai"
    return None


def _endpoint(request: AiRequest) -> tuple[str, int] | None:
    if request.provider == "openai_compatible":
        if not isinstance(request.base_url, str):
            return None
        try:
            parsed = urlsplit(request.base_url)
        except ValueError:
            return None
        host = parsed.hostname
        if not host:
            return None
        try:
            port = parsed.port or (443 if parsed.scheme == "https" else 80)
        except ValueError:
            return None
        return host, port
    return _DEFAULT_ENDPOINTS.get(request.provider)


def _operation(request: AiRequest) -> tuple[str, str]:
    return _PROVIDER_OPERATION.get(request.provider, ("chat", "unknown"))


def span_name(request: AiRequest) -> str:
    operation, _provider = _operation(request)
    model = _safe_identifier(request.model) or "unknown"
    return f"{operation} {model}"


def mark_ai_provider_exception(error: BaseException) -> None:
    """Mark an exception for sanitized recording on the parent run span."""
    try:
        setattr(error, "_drt_ai_provider_exception", True)
    except Exception:
        return None


def is_ai_provider_exception(error: BaseException) -> bool:
    return isinstance(error, AiProviderError) or bool(
        getattr(error, "_drt_ai_provider_exception", False)
    )


def sanitized_exception(error: BaseException) -> BaseException:
    """Return a fixed exception for OTel recording, never provider text."""
    if is_ai_provider_exception(error):
        return RuntimeError("AI provider operation failed; details were redacted.")
    return error


def sanitized_description(error: BaseException) -> str:
    if is_ai_provider_exception(error):
        return "AI provider operation failed; details were redacted."
    return str(error)


def _exception_category(error: BaseException) -> str:
    status = getattr(error, "status_code", None)
    if status == 429:
        return "retryable"
    if isinstance(status, int) and 400 <= status < 500:
        return "fatal"
    if getattr(error, "request_sent", True) is False:
        return "retryable"
    if isinstance(error, (ImportError, ValueError)) and not getattr(error, "request_sent", False):
        return "configuration"
    return "delivery_unknown"


def _outcome_name(outcome: AiOutcome) -> str:
    if outcome.kind == "retryable":
        return "retryable_exhausted"
    if outcome.kind in _OUTCOMES:
        return outcome.kind
    return "fatal"


def _error_type(outcome: AiOutcome) -> str:
    category = outcome.error_category or outcome.kind
    return _ERROR_TYPES.get(category, "fatal")


def _set_common_attributes(span: Any, request: AiRequest) -> None:
    operation, _provider = _operation(request)
    span.set_attribute("gen_ai.operation.name", operation)
    provider = _verified_provider_name(request)
    if provider is not None:
        span.set_attribute("gen_ai.provider.name", provider)
    elif request.provider == "openai_compatible":
        span.set_attribute("drt.ai.provider", "openai_compatible")
    model = _safe_identifier(request.model)
    if model is not None:
        span.set_attribute("gen_ai.request.model", model)
    endpoint = _endpoint(request)
    if endpoint is not None:
        span.set_attribute("server.address", endpoint[0])
        span.set_attribute("server.port", endpoint[1])
    span.set_attribute("gen_ai.output.type", "json")
    if isinstance(request.max_output_tokens, int) and request.max_output_tokens >= 0:
        span.set_attribute("gen_ai.request.max_tokens", request.max_output_tokens)


def _set_outcome_attributes(span: Any, outcome: AiOutcome, provider: str | None = None) -> None:
    outcome_name = _outcome_name(outcome)
    span.set_attribute("drt.ai.outcome", outcome_name)
    if outcome_name != "success":
        span.set_attribute("error.type", _error_type(outcome))
    reason = _finish_reason(outcome.stop_reason, provider)
    if reason is not None:
        span.set_attribute("gen_ai.response.finish_reasons", [reason])
    response_model = _safe_response_model(outcome.response_model)
    if response_model is not None:
        span.set_attribute("gen_ai.response.model", response_model)
    response_id = _safe_response_id(outcome.response_id)
    if response_id is not None:
        span.set_attribute("gen_ai.response.id", response_id)
    usage = outcome.usage
    if usage is not None:
        if usage.input_tokens >= 0:
            span.set_attribute("gen_ai.usage.input_tokens", usage.input_tokens)
        if usage.output_tokens >= 0:
            span.set_attribute("gen_ai.usage.output_tokens", usage.output_tokens)
        if usage.cache_write_input_tokens is not None and usage.cache_write_input_tokens >= 0:
            span.set_attribute(
                "gen_ai.usage.cache_write.input_tokens", usage.cache_write_input_tokens
            )
        if usage.cache_read_input_tokens is not None and usage.cache_read_input_tokens >= 0:
            span.set_attribute(
                "gen_ai.usage.cache_read.input_tokens", usage.cache_read_input_tokens
            )


def set_generation_result(span: Any, outcome: AiOutcome, *, provider: str | None = None) -> None:
    """Attach the bounded metadata for a returned provider outcome."""
    try:
        _set_outcome_attributes(span, outcome, provider)
        span.set_status(build_status(ok=outcome.kind == "success"))
    except Exception:
        warn_observability("OTel AI outcome recording failed; continuing without tracing.")


def set_generation_error(span: Any, error: BaseException) -> None:
    """Attach only a bounded category for a propagating provider error."""
    category = _exception_category(error)
    span.set_attribute("error.type", category)
    span.set_attribute("drt.ai.outcome", "fatal" if category == "fatal" else "delivery_unknown")
    try:
        span.set_status(build_status(ok=False))
    except Exception:
        warn_observability("OTel AI error recording failed; continuing without tracing.")


@contextmanager
def generation_span(request: AiRequest, parent_context: Any = None) -> Iterator[Any]:
    """Yield a safe metadata-only span for one logical generation call."""
    try:
        tracer = get_tracer()
    except Exception:
        warn_observability("OTel tracer lookup failed; continuing without tracing.")
        tracer = None
    with safe_start_as_current_span(
        tracer,
        span_name(request),
        context=parent_context,
        record_exception=False,
        set_status_on_exception=False,
    ) as span:
        try:
            _set_common_attributes(span, request)
        except Exception:
            warn_observability("OTel AI metadata recording failed; continuing without tracing.")
        yield span
