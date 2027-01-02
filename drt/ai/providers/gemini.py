"""Plain-HTTP Google Gemini GenerateContent adapter.

This module intentionally uses no Google SDK.  The REST contract was checked
against the official documentation on 2026-12-12:

* the GenerateContent reference names ``responseJsonSchema`` and says,
  ``Use responseJsonSchema rather than this field``;
* the structured-output guide lists the constraints that are ignored by
  constrained decoding; and
* the troubleshooting guide documents ``429 RESOURCE_EXHAUSTED`` as a
  backoff case.

The older/client spelling ``responseSchema`` is not treated as interchangeable
because that equivalence is unverified.
"""

from __future__ import annotations

import json
import math
import os
import re
from dataclasses import dataclass, field
from typing import Any, Literal

import httpx
from jsonschema import Draft202012Validator

from drt.ai.contract import (
    AiClient,
    AiErrorKind,
    AiOutcome,
    AiProviderError,
    AiRequest,
    AiUsage,
    parse_ai_output,
)
from drt.ai.schema import provider_compatible_schema
from drt.config.ai import AiConfig
from drt.config.ai_prompt import context_preamble
from drt.destinations.retry import parse_retry_after

_BASE_URL = "https://generativelanguage.googleapis.com/v1beta"
_REFUSAL_REASONS = frozenset(
    {
        "SAFETY",
        "BLOCKLIST",
        "PROHIBITED_CONTENT",
        "SPII",
        "RECITATION",
        "LANGUAGE",
        "IMAGE_SAFETY",
        "IMAGE_PROHIBITED_CONTENT",
        "IMAGE_RECITATION",
        "IMAGE_OTHER",
        "CONTENT_BLOCKED",
        "ESCALATION",
        "PUP_LIMITED_DISABLED",
    }
)
_INVALID_REASONS = frozenset({"MAX_TOKENS", "CONTINUATION", "MALFORMED_RESPONSE"})
# The structured-output guide says: "minLength, maxLength, minProperties,
# maxProperties, uniqueItems, contains, minContains, and maxContains ... are
# not enforced ... and are ignored by the server." It also says those names'
# snake_case variants are ignored. ``pattern`` is not in the guide's supported
# string-property list (which does list ``format``), so reject it as outside
# the documented subset. Keep this table aligned with that documentation.
_UNENFORCED_SCHEMA_KEYS: dict[str, str] = {
    "minLength": "ignored by Gemini",
    "maxLength": "ignored by Gemini",
    "minProperties": "ignored by Gemini",
    "maxProperties": "ignored by Gemini",
    "uniqueItems": "ignored by Gemini",
    "contains": "ignored by Gemini",
    "minContains": "ignored by Gemini",
    "maxContains": "ignored by Gemini",
    "min_length": "ignored by Gemini",
    "max_length": "ignored by Gemini",
    "min_properties": "ignored by Gemini",
    "max_properties": "ignored by Gemini",
    "unique_items": "ignored by Gemini",
    "min_contains": "ignored by Gemini",
    "max_contains": "ignored by Gemini",
    "pattern": "not supported by Gemini's documented subset",
    "format": "not enforced locally",
    # ``default`` is an annotation that Gemini does not use to constrain
    # output; rejecting it keeps the preflight contract fail-closed.
    "default": "not enforced by Gemini",
}
_SUPPORTED_SCHEMA_KEYS = frozenset(
    {
        "$defs",
        "$ref",
        "additionalProperties",
        "anyOf",
        "description",
        "enum",
        "items",
        "maximum",
        "maxItems",
        "minimum",
        "minItems",
        "prefixItems",
        "properties",
        "required",
        "title",
        "type",
    }
)
_SCHEMA_MAP_KEYS = frozenset({"$defs", "properties"})
_SCHEMA_LIST_KEYS = frozenset({"anyOf", "prefixItems"})
_SCHEMA_SINGLE_KEYS = frozenset({"additionalProperties", "items"})
_RETRY_DURATION_RE = re.compile(r"(?:0|[1-9][0-9]*)(?:\.[0-9]{1,9})?s\Z")


def _scrub_error_text(text: str, key: str | None = None) -> str:
    """Scrub a key even if a future httpx/provider error includes request text."""
    if key:
        text = text.replace(key, "« redacted »")
    return text.replace("x-goog-api-key", "x-goog-api-key: « redacted »")


def _validate_schema(schema: dict[str, Any]) -> None:
    """Reject schema keywords outside Gemini's documented supported subset."""
    try:
        Draft202012Validator.check_schema(schema)
    except Exception:
        raise ValueError("sync.ai.output_schema must be a valid JSON Schema.") from None

    rejected: list[tuple[str, str]] = []
    boolean_subschemas: list[str] = []

    def visit(value: Any, path: str = "$") -> None:
        if isinstance(value, bool):
            boolean_subschemas.append(path)
            return
        if not isinstance(value, dict):
            return
        for key, child in value.items():
            child_path = f"{path}.{key}"
            if key not in _SUPPORTED_SCHEMA_KEYS or key in _UNENFORCED_SCHEMA_KEYS:
                rejected.append((key, child_path))
            if key in _SCHEMA_MAP_KEYS and isinstance(child, dict):
                for property_name, property_schema in child.items():
                    visit(property_schema, f"{child_path}.{property_name}")
            elif key in _SCHEMA_LIST_KEYS and isinstance(child, list):
                for index, schema_item in enumerate(child):
                    visit(schema_item, f"{child_path}[{index}]")
            elif key in _SCHEMA_SINGLE_KEYS:
                if key == "additionalProperties" and isinstance(child, bool):
                    continue
                visit(child, child_path)

    visit(schema)
    if boolean_subschemas:
        paths = ", ".join(boolean_subschemas)
        raise ValueError(
            "sync.ai.output_schema uses boolean JSON Schema subschema(s), which Gemini "
            f"cannot represent: {paths}. Replace them with object schemas."
        )
    if rejected:
        findings = ", ".join(f"{keyword} at {path}" for keyword, path in rejected)
        raise ValueError(
            "sync.ai.output_schema uses Gemini-unsupported or unenforced "
            f"keyword(s): {findings}. Remove them or enforce them after generation."
        )


class _GeminiHttpError(AiProviderError):
    """Safe provider error carrying classification for token-count retries."""

    def __init__(
        self,
        message: str,
        *,
        kind: AiErrorKind,
        status_code: int | None,
        retry_after_seconds: float | None,
    ) -> None:
        super().__init__(
            message,
            request_sent=True,
            status_code=status_code,
            retry_after_seconds=retry_after_seconds,
        )
        self.kind = kind


def _error_body(response: httpx.Response) -> dict[str, Any]:
    try:
        body = response.json()
    except (ValueError, json.JSONDecodeError):
        return {}
    return body if isinstance(body, dict) else {}


def _error_message(body: dict[str, Any]) -> str:
    error = body.get("error")
    message = error.get("message") if isinstance(error, dict) else None
    return message.lower() if isinstance(message, str) else ""


def _is_fatal_429(body: dict[str, Any]) -> bool:
    return _classify_429(body) == "fatal"


def _detail_type(detail: dict[str, Any]) -> str:
    value = detail.get("@type")
    return value.lower() if isinstance(value, str) else ""


def _quota_names(body: dict[str, Any]) -> list[str]:
    error = body.get("error")
    details = error.get("details") if isinstance(error, dict) else None
    if not isinstance(details, list):
        return []
    names: list[str] = []
    for detail in details:
        if not isinstance(detail, dict) or "quotafailure" not in _detail_type(detail):
            continue
        violations = detail.get("violations")
        if not isinstance(violations, list):
            continue
        for violation in violations:
            if not isinstance(violation, dict):
                continue
            for key in ("quotaId", "quotaMetric", "description"):
                value = violation.get(key)
                if isinstance(value, str):
                    names.append(value.lower())
    return names


def _classify_resource_exhausted(body: dict[str, Any]) -> AiErrorKind | None:
    """Classify documented RESOURCE_EXHAUSTED quota detail shapes.

    Gemini documents minute-based RPM/TPM limits separately from daily RPD
    quotas. A daily/billing name wins over RetryInfo: a reset delay does not
    make a quota that cannot succeed during this run retryable.
    """
    names = _quota_names(body)
    normalized = "".join(
        character for character in " ".join([*names, _error_message(body)]) if character.isalnum()
    )
    if any(
        marker in normalized
        for marker in (
            "perday",
            "daily",
            "dailylimit",
            "billing",
            "spendcap",
            "prepay",
            "credit",
            "quotaexhausted",
            "insufficientquota",
        )
    ):
        return "fatal"
    if any(marker in normalized for marker in ("perminute", "rpm", "tpm", "ratelimit")):
        return "retryable"
    return None


def _classify_429(body: dict[str, Any]) -> AiErrorKind:
    error = body.get("error")
    if not isinstance(error, dict):
        return "fatal"
    code = error.get("code")
    status = error.get("status")
    code_text = code.upper() if isinstance(code, str) else ""
    status_text = status.upper() if isinstance(status, str) else ""
    resource_classification = _classify_resource_exhausted(body)
    if resource_classification is not None:
        return resource_classification
    if code_text in {"RATE_LIMIT_EXCEEDED", "TOO_MANY_REQUESTS"}:
        return "retryable"
    if status_text == "RESOURCE_EXHAUSTED":
        return "fatal"
    return "fatal"


def _retry_info_delay(body: dict[str, Any]) -> float | None:
    error = body.get("error")
    details = error.get("details") if isinstance(error, dict) else None
    if not isinstance(details, list):
        return None
    for detail in details:
        if not isinstance(detail, dict) or "retryinfo" not in _detail_type(detail):
            continue
        retry_delay = detail.get("retryDelay")
        if not isinstance(retry_delay, str) or not _RETRY_DURATION_RE.fullmatch(retry_delay):
            continue
        seconds = float(retry_delay[:-1])
        if math.isfinite(seconds):
            return seconds
    return None


def _retry_after(response: httpx.Response, body: dict[str, Any]) -> float | None:
    hints = [
        parse_retry_after(response.headers.get("retry-after")),
        _retry_info_delay(body),
    ]
    valid_hints = [hint for hint in hints if hint is not None]
    return max(valid_hints) if valid_hints else None


def _pre_send_transport_failure(error: BaseException) -> bool:
    return isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout))


def _usage(response_body: dict[str, Any]) -> tuple[AiUsage, dict[str, Any]]:
    raw = response_body.get("usageMetadata")
    metadata = raw if isinstance(raw, dict) else {}

    def nonnegative_int(name: str) -> int:
        value = metadata.get(name, 0)
        return value if type(value) is int and value >= 0 else 0

    return (
        AiUsage(
            input_tokens=nonnegative_int("promptTokenCount"),
            output_tokens=nonnegative_int("candidatesTokenCount"),
            cache_read_input_tokens=(
                nonnegative_int("cachedContentTokenCount")
                if "cachedContentTokenCount" in metadata
                else None
            ),
        ),
        {"thoughtsTokenCount": nonnegative_int("thoughtsTokenCount")}
        if "thoughtsTokenCount" in metadata
        else {},
    )


def _text_from_candidate(candidate: dict[str, Any]) -> str | None:
    content = candidate.get("content")
    parts = content.get("parts") if isinstance(content, dict) else None
    if not isinstance(parts, list):
        return None
    for part in parts:
        if isinstance(part, dict) and part.get("thought") is not True:
            text = part.get("text")
            if isinstance(text, str):
                return text
    return None


@dataclass
class GeminiAdapter(AiClient):
    """Gemini GenerateContent adapter using one httpx request per operation."""

    transport: httpx.BaseTransport | None = None
    timeout: float = 60.0
    base_url: str = _BASE_URL
    usage_metadata: dict[str, Any] = field(default_factory=dict, init=False)

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest:
        if config.model is None:
            raise ValueError("sync.ai.model is required for provider 'gemini'.")
        if config.auth is None:
            raise ValueError("sync.ai.auth is required for provider 'gemini'.")
        schema = self.output_schema(config)
        return AiRequest(
            model=config.model,
            prompt=prompt,
            output_schema=schema,
            max_output_tokens=config.max_output_tokens,
            system_prompt=context_preamble(config),
            api_key_env=config.auth.api_key_env,
            provider=config.provider,
        )

    def output_schema(self, config: AiConfig) -> dict[str, Any]:
        schema = (
            provider_compatible_schema(config.provider, config.output_schema)
            if config.group_by is not None
            else config.output_schema
        )
        _validate_schema(schema)
        return schema

    def render_narrative_request(self, config: AiConfig, narrative: Any, prompt: str) -> AiRequest:
        if config.model is None:
            raise ValueError("sync.ai.model is required for provider 'gemini'.")
        if config.auth is None:
            raise ValueError("sync.ai.auth is required for provider 'gemini'.")
        narrative_schema = provider_compatible_schema(config.provider, narrative.output_schema)
        _validate_schema(narrative_schema)
        return AiRequest(
            model=config.model,
            prompt=prompt,
            output_schema=narrative_schema,
            system_prompt=context_preamble(config),
            max_output_tokens=narrative.max_output_tokens,
            api_key_env=config.auth.api_key_env,
            provider=config.provider,
        )

    @staticmethod
    def _generation_payload(request: AiRequest) -> dict[str, Any]:
        _validate_schema(request.output_schema)
        payload: dict[str, Any] = {
            "contents": [{"role": "user", "parts": [{"text": request.prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                # The current REST reference explicitly prefers this field.
                "responseJsonSchema": request.output_schema,
                "maxOutputTokens": request.max_output_tokens,
            },
        }
        if request.system_prompt:
            payload["systemInstruction"] = {
                "parts": [{"text": request.system_prompt}],
            }
        return payload

    def _key(self, request: AiRequest) -> str:
        key = os.environ.get(request.api_key_env)
        if not key:
            raise RuntimeError(
                f"AI provider 'gemini' could not find the API key in {request.api_key_env}; "
                "set that environment variable."
            )
        return key

    def _post(
        self,
        request: AiRequest,
        operation: Literal["countTokens", "generateContent"],
        body: dict[str, Any],
    ) -> httpx.Response:
        key = self._key(request)
        url = f"{self.base_url}/models/{request.model}:{operation}"
        try:
            with httpx.Client(transport=self.transport, timeout=self.timeout) as client:
                return client.post(
                    url,
                    headers={"x-goog-api-key": key, "content-type": "application/json"},
                    json=body,
                )
        except httpx.HTTPError as exc:
            sent = not _pre_send_transport_failure(exc)
            category: AiErrorKind = "delivery_unknown" if sent else "retryable"
            raise AiProviderError(
                _scrub_error_text(
                    f"Gemini {operation} transport failure; request outcome is {category}.", key
                ),
                request_sent=sent,
            ) from None
        except Exception:
            raise AiProviderError(
                "Gemini request failed without a safe provider response.", request_sent=True
            ) from None

    def _response_error(self, response: httpx.Response) -> AiOutcome | None:
        if response.is_success:
            return None
        status = response.status_code
        body = _error_body(response)
        retry_after = _retry_after(response, body)
        if status == 429:
            if not _is_fatal_429(body):
                # Only an identified per-minute/rate-limit rejection is safe
                # to retry; quota and billing exhaustion must stop the run.
                return AiOutcome(
                    "retryable", error_category="rate_limit", retry_after_seconds=retry_after
                )
        if status >= 500:
            return AiOutcome("delivery_unknown", error_category="server_error")
        raise _GeminiHttpError(
            "Gemini request was rejected; check model, credentials, quota, and "
            "request configuration.",
            kind="fatal",
            status_code=status,
            retry_after_seconds=retry_after,
        )

    def estimate_tokens(self, request: AiRequest) -> int:
        body = {
            "generateContentRequest": {
                "model": f"models/{request.model}",
                **self._generation_payload(request),
            }
        }
        try:
            response = self._post(request, "countTokens", body)
            outcome = self._response_error(response)
            if outcome is not None:
                if outcome.kind == "retryable":
                    kind: AiErrorKind = "retryable"
                elif outcome.kind == "delivery_unknown":
                    kind = "delivery_unknown"
                else:
                    kind = "fatal"
                raise _GeminiHttpError(
                    "Gemini token counting did not return a safe estimate.",
                    kind=kind,
                    status_code=response.status_code,
                    retry_after_seconds=outcome.retry_after_seconds,
                )
            result = response.json()
        except (AiProviderError, RuntimeError):
            raise
        except (ValueError, json.JSONDecodeError):
            raise RuntimeError(
                "Gemini input token counting returned no safe token estimate; "
                "refusing to spend model tokens."
            ) from None
        except Exception:
            raise RuntimeError(
                "Gemini input token counting failed; refusing to spend model tokens."
            ) from None
        count = result.get("totalTokens") if isinstance(result, dict) else None
        if type(count) is not int or count < 0:
            raise RuntimeError(
                "Gemini input token counting returned no safe token estimate; "
                "refusing to spend model tokens."
            )
        return count

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind:
        if isinstance(error, _GeminiHttpError):
            return error.kind
        if not request_sent:
            return "retryable"
        status = getattr(error, "status_code", None)
        if status == 429:
            return "retryable"
        if isinstance(status, int) and 400 <= status < 500:
            return "fatal"
        return "delivery_unknown"

    def report_usage(self, usage: AiUsage) -> None:
        del usage

    def generate(self, request: AiRequest) -> AiOutcome:
        _validate_schema(request.output_schema)
        try:
            response = self._post(request, "generateContent", self._generation_payload(request))
            http_outcome = self._response_error(response)
            if http_outcome is not None:
                return http_outcome
            response_body = response.json()
        except AiProviderError as exc:
            kind = self.classify_error(exc, request_sent=exc.request_sent)
            if kind == "fatal":
                raise
            return AiOutcome(
                kind,
                error_category=kind,
                retry_after_seconds=exc.retry_after_seconds,
            )
        except (RuntimeError, ImportError):
            raise
        except (ValueError, json.JSONDecodeError):
            return AiOutcome("invalid_output", error_category="malformed_response")

        usage, metadata = _usage(response_body if isinstance(response_body, dict) else {})
        self.usage_metadata = metadata
        if not isinstance(response_body, dict):
            return AiOutcome("invalid_output", usage=usage, error_category="invalid_output")

        response_model = response_body.get("modelVersion")
        response_id = response_body.get("responseId")
        response_model = response_model if isinstance(response_model, str) else None
        response_id = response_id if isinstance(response_id, str) else None

        def finish(outcome: AiOutcome) -> AiOutcome:
            return AiOutcome(
                kind=outcome.kind,
                output=outcome.output,
                usage=outcome.usage,
                stop_reason=outcome.stop_reason,
                error_category=outcome.error_category,
                retry_after_seconds=outcome.retry_after_seconds,
                attempts=outcome.attempts,
                response_model=response_model,
                response_id=response_id,
            )

        prompt_feedback = response_body.get("promptFeedback")
        block_reason = (
            prompt_feedback.get("blockReason") if isinstance(prompt_feedback, dict) else None
        )
        if isinstance(block_reason, str) and block_reason not in {"", "BLOCK_REASON_UNSPECIFIED"}:
            return finish(
                AiOutcome(
                    "refusal", usage=usage, stop_reason=block_reason, error_category="refusal"
                )
            )

        candidates = response_body.get("candidates")
        if (
            not isinstance(candidates, list)
            or not candidates
            or not isinstance(candidates[0], dict)
        ):
            return AiOutcome("invalid_output", usage=usage, error_category="missing_content")
        candidate = candidates[0]
        finish_reason = candidate.get("finishReason")
        if finish_reason in _REFUSAL_REASONS:
            return finish(
                AiOutcome(
                    "refusal", usage=usage, stop_reason=finish_reason, error_category="refusal"
                )
            )
        if finish_reason in _INVALID_REASONS or finish_reason != "STOP":
            return finish(
                AiOutcome(
                    "invalid_output",
                    usage=usage,
                    stop_reason=finish_reason if isinstance(finish_reason, str) else None,
                    error_category="invalid_output",
                )
            )
        text = _text_from_candidate(candidate)
        if text is None:
            return AiOutcome("invalid_output", usage=usage, error_category="missing_content")
        try:
            output = parse_ai_output(text)
        except (TypeError, ValueError, json.JSONDecodeError):
            return AiOutcome("invalid_output", usage=usage, error_category="malformed_json")
        if not isinstance(output, dict) or not Draft202012Validator(request.output_schema).is_valid(
            output
        ):
            return AiOutcome("invalid_output", usage=usage, error_category="schema_failure")
        return finish(AiOutcome("success", output=output, usage=usage, stop_reason="STOP"))

    def ensure_available(self, config: AiConfig) -> None:
        if config.narrative is not None:
            schema = provider_compatible_schema(config.provider, config.narrative.output_schema)
            _validate_schema(schema)
        else:
            schema = self.output_schema(config)
        if config.model is None:
            raise ValueError("sync.ai.model is required for provider 'gemini'.")
        if config.auth is None:
            raise ValueError("sync.ai.auth is required for provider 'gemini'.")
        request = AiRequest(
            model=config.model,
            prompt="",
            output_schema=schema,
            max_output_tokens=config.max_output_tokens,
            api_key_env=config.auth.api_key_env,
            provider=config.provider,
        )
        self._key(request)
