"""Anthropic Messages API adapter.

The SDK import is deliberately local.  API shapes in this module were checked
against the official Claude Platform documentation on 2026-12-08:

* structured JSON uses ``output_config.format``:
  https://platform.claude.com/docs/en/build-with-claude/structured-outputs
* preflight counting uses ``messages.count_tokens``:
  https://platform.claude.com/docs/en/api/beta/messages/count_tokens
* stable-prefix caching uses explicit ``cache_control`` blocks:
  https://platform.claude.com/docs/en/build-with-claude/prompt-caching
* stop reasons are response fields, not exceptions:
  https://platform.claude.com/docs/en/build-with-claude/handling-stop-reasons
* the SDK's own retries are disabled with ``max_retries=0`` and delegated to
  drt's bounded policy: https://platform.claude.com/docs/en/cli-sdks-libraries/sdks/python
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
import tempfile
from collections.abc import Collection, Iterator
from dataclasses import dataclass, replace
from typing import Any
from urllib.parse import urlsplit

import httpx
from jsonschema import Draft202012Validator

from drt._redaction import redact_error_text
from drt.ai.contract import (
    AiBatchHandle,
    AiBatchResult,
    AiBatchStatus,
    AiClient,
    AiErrorKind,
    AiOutcome,
    AiProviderError,
    AiRequest,
    AiUsage,
    parse_ai_output,
)
from drt.config.ai import AiConfig
from drt.config.ai_prompt import context_preamble
from drt.destinations.retry import parse_retry_after

_API_KEY_RE = re.compile(r"(?i)\b(?:sk-ant-[a-z0-9_-]+|sk-[a-z0-9_-]{20,})\b")
_AUTH_RE = re.compile(r"(?i)\b(?:bearer|x-api-key)\s*[:=]?\s+[^\s,;]+")
_ANTHROPIC_API_VERSION = "2026-10-21"
_ANTHROPIC_BASE_URL = "https://api.anthropic.com"
_MAX_BATCH_REQUESTS = 100_000
_MAX_BATCH_BODY_BYTES = 256 * 1024 * 1024
# Message Batch metadata responses are small JSON documents.  Read them only
# through a bounded stream so an error body cannot exhaust the process.
_MAX_BATCH_RESPONSE_BYTES = 1 * 1024 * 1024
# Maximum total bytes accepted from one streamed results response. This is an
# adapter-level safety bound; ``max_result_bytes`` may lower it per deployment.
_MAX_BATCH_RESULT_BYTES = 256 * 1024 * 1024
_MAX_BATCH_RESULT_LINE_BYTES = 8 * 1024 * 1024
_CUSTOM_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")


def _scrub_error_text(text: str, key: str | None = None) -> str:
    """Remove configured and recognizable API-key forms from provider text."""
    if key:
        text = text.replace(key, "« redacted »")
    text = _API_KEY_RE.sub("« redacted »", text)
    text = _AUTH_RE.sub(lambda match: match.group(0).split()[0] + " « redacted »", text)
    return redact_error_text(text)


def _missing_sdk_error() -> ImportError:
    return ImportError(
        "AI provider 'anthropic' requires the optional dependency; install it with "
        "`pip install 'drt-core[ai]'` (or `uv add 'drt-core[ai]'`)."
    )


def _validate_batch_base_url(base_url: str) -> None:
    """Keep batch API keys on TLS, except for explicit loopback test endpoints."""
    try:
        parsed = urlsplit(base_url)
        host = parsed.hostname
    except ValueError:
        host = None
        parsed = None
    if parsed is None or not host:
        raise ValueError("Anthropic batch base URL must be a valid URL with a host.")
    if parsed.scheme == "https":
        return
    if parsed.scheme == "http":
        normalized_host = host.rstrip(".").lower()
        is_loopback = normalized_host == "localhost"
        if not is_loopback:
            try:
                is_loopback = ipaddress.ip_address(normalized_host).is_loopback
            except ValueError:
                is_loopback = False
        if is_loopback:
            return
    raise ValueError(
        "Anthropic batch base URL must use https; plain http is allowed only for loopback hosts."
    )


def _load_sdk() -> Any:
    try:
        import anthropic
    except ModuleNotFoundError as exc:
        if exc.name == "anthropic" or (exc.name and exc.name.startswith("anthropic.")):
            raise _missing_sdk_error() from None
        raise
    return anthropic


def _stable_error_category(error: BaseException, *, request_sent: bool) -> AiErrorKind:
    """Classify without retaining or exposing provider exception text.

    A caller that can prove bytes were not sent may pass ``request_sent=False``
    and receives the safe-to-retry outcome.  The generate path derives that
    proof from the SDK's underlying connection exception; unknown transport
    and server failures remain delivery-unknown.
    """
    if not request_sent:
        return "retryable"
    status = getattr(error, "status_code", None)
    if status == 429:
        return "retryable"
    if isinstance(status, int) and 400 <= status < 500:
        return "fatal"
    return "delivery_unknown"


def _pre_send_connection_failure(error: BaseException) -> bool:
    """Return true only when the SDK proves the request never reached send."""
    if getattr(error, "request_sent", None) is False:
        return True
    cause: BaseException | None = error
    seen: set[int] = set()
    while cause is not None and id(cause) not in seen:
        seen.add(id(cause))
        if isinstance(cause, (httpx.ConnectError, httpx.ConnectTimeout)):
            return True
        cause = cause.__cause__ or cause.__context__
    return False


def _retry_after_seconds(error: BaseException) -> float | None:
    response = getattr(error, "response", None)
    headers = getattr(response, "headers", None)
    value = headers.get("retry-after") if headers is not None else None
    if value is None and headers is not None:
        value = headers.get("Retry-After")
    return parse_retry_after(value if isinstance(value, str) else None)


def _validate_result_contract(
    custom_ids: Collection[str], output_schema: dict[str, Any]
) -> set[str]:
    if not custom_ids:
        raise ValueError("Anthropic batch results require a non-empty custom-id manifest.")
    if not isinstance(output_schema, dict):
        raise ValueError("Anthropic batch results require one output schema from config.")
    try:
        Draft202012Validator.check_schema(output_schema)
    except Exception as exc:  # noqa: BLE001 - jsonschema exposes several schema errors
        raise ValueError("Anthropic batch results require a valid output schema.") from exc
    ids: set[str] = set()
    for count, custom_id in enumerate(custom_ids, start=1):
        if count > _MAX_BATCH_REQUESTS:
            raise ValueError("Anthropic batch results exceed the maximum request count.")
        if not isinstance(custom_id, str) or _CUSTOM_ID_RE.fullmatch(custom_id) is None:
            raise ValueError("Anthropic batch manifest contains an invalid custom_id.")
        if custom_id in ids:
            raise ValueError("Anthropic batch manifest contains duplicate custom_id values.")
        ids.add(custom_id)
    return ids


def _iter_bounded_lines(response: httpx.Response, *, limit: int, total_limit: int) -> Iterator[str]:
    pending = bytearray()
    total_bytes = 0
    for chunk in response.iter_bytes():
        total_bytes += len(chunk)
        if total_bytes > total_limit:
            raise ValueError(
                "Anthropic batch results exceed the total byte limit; no results were yielded."
            )
        start = 0
        while start < len(chunk):
            newline = chunk.find(b"\n", start)
            if newline == -1:
                pending.extend(chunk[start:])
                if len(pending) > limit:
                    raise ValueError("Anthropic batch result line exceeds the byte bound.")
                break
            pending.extend(chunk[start:newline])
            if len(pending) > limit:
                raise ValueError("Anthropic batch result line exceeds the byte bound.")
            try:
                yield bytes(pending).rstrip(b"\r").decode("utf-8")
            except UnicodeDecodeError:
                raise ValueError("Anthropic batch results contain invalid UTF-8.") from None
            pending.clear()
            start = newline + 1
    if pending:
        try:
            yield bytes(pending).rstrip(b"\r").decode("utf-8")
        except UnicodeDecodeError:
            raise ValueError("Anthropic batch results contain invalid UTF-8.") from None


def _invalid_batch_response(message: str) -> AiProviderError:
    return AiProviderError(message, request_sent=True, error_code="invalid_response")


def _build_sdk_client(sdk: Any, key: str, api_key_env: str) -> Any:
    try:
        # The official SDK's default retry count is two; max_retries=0 leaves
        # the single retry policy in drt, where delivery safety is visible.
        return sdk.Anthropic(api_key=key, max_retries=0)
    except Exception:  # noqa: BLE001 - SDK text may include credential context
        raise RuntimeError(
            f"Anthropic client setup failed; check the configured API key in {api_key_env}."
        ) from None


def _usage(response: Any) -> AiUsage:
    usage = getattr(response, "usage", None)

    def nonnegative_int(name: str) -> int | None:
        value = getattr(usage, name, None)
        return value if type(value) is int and value >= 0 else None

    return AiUsage(
        input_tokens=max(0, int(getattr(usage, "input_tokens", 0))),
        output_tokens=max(0, int(getattr(usage, "output_tokens", 0))),
        cache_write_input_tokens=nonnegative_int("cache_creation_input_tokens"),
        cache_read_input_tokens=nonnegative_int("cache_read_input_tokens"),
    )


def _text_content(response: Any) -> str | None:
    for block in getattr(response, "content", ()):
        if getattr(block, "type", None) == "text":
            text = getattr(block, "text", None)
            if isinstance(text, str):
                return text
    return None


def _safe_int(value: Any) -> int:
    return value if isinstance(value, int) and value >= 0 else 0


def _usage_from_mapping(value: Any) -> AiUsage:
    if not isinstance(value, dict):
        return AiUsage()
    return AiUsage(
        input_tokens=_safe_int(value.get("input_tokens")),
        output_tokens=_safe_int(value.get("output_tokens")),
    )


def _outcome_from_message(message: Any, output_schema: dict[str, Any]) -> AiOutcome:
    """Map a Messages API response without retaining provider error text."""
    if not isinstance(message, dict):
        return AiOutcome("invalid_output", error_category="invalid_output")
    stop_reason = message.get("stop_reason")
    safe_stop_reason = stop_reason if isinstance(stop_reason, str) else None
    response_model = message.get("model") if isinstance(message.get("model"), str) else None
    response_id = message.get("id") if isinstance(message.get("id"), str) else None
    usage = _usage_from_mapping(message.get("usage"))
    if safe_stop_reason == "refusal":
        return AiOutcome(
            "refusal",
            usage=usage,
            stop_reason=safe_stop_reason,
            error_category="refusal",
        )
    if safe_stop_reason in {"max_tokens", "model_context_window_exceeded"}:
        return AiOutcome(
            "invalid_output",
            usage=usage,
            stop_reason=safe_stop_reason,
            error_category="invalid_output",
        )
    if safe_stop_reason != "end_turn":
        return AiOutcome(
            "invalid_output",
            usage=usage,
            stop_reason=safe_stop_reason,
            error_category="invalid_output",
        )

    content = message.get("content")
    text: str | None = None
    if isinstance(content, list):
        for block in content:
            if isinstance(block, dict) and block.get("type") == "text":
                candidate = block.get("text")
                if isinstance(candidate, str):
                    text = candidate
                    break
    if text is None:
        return AiOutcome("invalid_output", usage=usage, error_category="invalid_output")
    try:
        output = parse_ai_output(text)
    except (TypeError, ValueError):
        return AiOutcome("invalid_output", usage=usage, error_category="invalid_output")
    if not isinstance(output, dict) or not Draft202012Validator(output_schema).is_valid(output):
        return AiOutcome("invalid_output", usage=usage, error_category="invalid_output")
    return AiOutcome(
        "success",
        output=output,
        usage=usage,
        stop_reason=safe_stop_reason,
        response_model=response_model,
        response_id=response_id,
    )


@dataclass
class AnthropicAdapter(AiClient):
    """Anthropic realtime SDK adapter plus isolated Message Batches HTTP calls."""

    # Tests inject a fake ``Anthropic``-shaped client.  Production clients are
    # constructed lazily per operation so no API key is kept by this adapter.
    client: Any | None = None
    transport: httpx.BaseTransport | None = None
    timeout: float = 60.0
    base_url: str | None = None
    api_key_env: str = "ANTHROPIC_API_KEY"
    max_requests: int = 1000
    max_body_bytes: int = _MAX_BATCH_BODY_BYTES
    max_result_bytes: int = _MAX_BATCH_RESULT_BYTES

    def __post_init__(self) -> None:
        if self.base_url is None:
            # Match the official SDK's endpoint resolution.  The batch API is
            # issued with raw httpx calls, so it must honor the same supported
            # ANTHROPIC_BASE_URL override as realtime Messages calls do.
            self.base_url = os.environ.get("ANTHROPIC_BASE_URL") or _ANTHROPIC_BASE_URL
        if not 0 < self.max_requests <= _MAX_BATCH_REQUESTS:
            raise ValueError("Anthropic batch max_requests must be between 1 and 100000.")
        if self.max_body_bytes <= 0 or self.max_body_bytes > _MAX_BATCH_BODY_BYTES:
            raise ValueError("Anthropic batch max_body_bytes must be positive and bounded.")
        if self.max_result_bytes <= 0 or self.max_result_bytes > _MAX_BATCH_RESULT_BYTES:
            raise ValueError("Anthropic batch max_result_bytes must be positive and bounded.")

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest:
        if config.model is None:
            raise ValueError("sync.ai.model is required for provider 'anthropic'.")
        auth = config.auth
        if auth is None:
            raise ValueError("sync.ai.auth is required for provider 'anthropic'.")
        system_parts = []
        if static_context := context_preamble(config):
            system_parts.append(static_context)
        if config.prompt_cache:
            system_parts.append(
                "Return exactly one JSON object that conforms to the configured output schema."
            )
        return AiRequest(
            model=config.model,
            prompt=prompt,
            output_schema=self.output_schema(config),
            system_prompt="\n\n".join(system_parts),
            max_output_tokens=config.max_output_tokens,
            prompt_cache=config.prompt_cache,
            api_key_env=auth.api_key_env,
            provider=config.provider,
        )

    def output_schema(self, config: AiConfig) -> dict[str, Any]:
        return config.output_schema

    def render_narrative_request(self, config: AiConfig, narrative: Any, prompt: str) -> AiRequest:
        return replace(
            self.render_request(config, prompt),
            output_schema=narrative.output_schema,
            max_output_tokens=narrative.max_output_tokens,
        )

    def _client_for(self, config: AiConfig) -> Any:
        if self.client is not None:
            return self.client
        auth = config.auth
        if auth is None:
            raise ValueError("sync.ai.auth is required for provider 'anthropic'.")
        key = os.environ.get(auth.api_key_env)
        if not key:
            raise RuntimeError(
                f"AI provider 'anthropic' could not find the API key in "
                f"{auth.api_key_env}; set that environment variable."
            )
        sdk = _load_sdk()
        return _build_sdk_client(sdk, key, auth.api_key_env)

    @staticmethod
    def _request_kwargs(request: AiRequest) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "model": request.model,
            "messages": [{"role": "user", "content": request.prompt}],
        }
        if request.system_prompt:
            system_block: dict[str, Any] = {"type": "text", "text": request.system_prompt}
            if request.prompt_cache:
                # Explicit block-level caching is used only for this stable
                # prefix; the per-row user message remains outside the cache.
                system_block["cache_control"] = {"type": "ephemeral"}
            kwargs["system"] = [system_block]
        return kwargs

    @staticmethod
    def _output_config(request: AiRequest) -> dict[str, Any]:
        return {
            "format": {
                "type": "json_schema",
                "schema": request.output_schema,
            }
        }

    def estimate_tokens(self, request: AiRequest) -> int:
        try:
            # The official count-tokens endpoint accepts the same model,
            # messages, system and output_config request concepts.  It counts
            # input without creating a generation.
            response = self._client_for_configless(request).messages.count_tokens(
                **self._request_kwargs(request),
                output_config=self._output_config(request),
            )
        except AiProviderError:
            raise
        except (ImportError, RuntimeError):
            raise
        except Exception as exc:  # noqa: BLE001 - provider text is secret-bearing
            request_sent = not _pre_send_connection_failure(exc)
            status_code = getattr(exc, "status_code", None)
            hint = (
                f" HTTP {status_code}: check the configured API key and its permissions."
                if status_code in (401, 403)
                else ""
            )
            raise AiProviderError(
                "Anthropic input token counting failed; refusing to spend model tokens." + hint,
                request_sent=request_sent,
                status_code=status_code,
                retry_after_seconds=_retry_after_seconds(exc),
            ) from None
        count = getattr(response, "input_tokens", None)
        if not isinstance(count, int) or count < 0:
            raise RuntimeError(
                "Anthropic input token counting returned no safe token estimate; "
                "refusing to spend model tokens."
            )
        return count

    def _client_for_configless(self, request: AiRequest) -> Any:
        """Resolve a client for count_tokens without duplicating config state."""
        if self.client is not None:
            return self.client
        key = os.environ.get(request.api_key_env)
        if not key:
            raise RuntimeError(
                f"AI provider 'anthropic' could not find the API key in {request.api_key_env}; "
                "set that environment variable."
            )
        sdk = _load_sdk()
        return _build_sdk_client(sdk, key, request.api_key_env)

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind:
        return _stable_error_category(error, request_sent=request_sent)

    def report_usage(self, usage: AiUsage) -> None:
        del usage

    def generate(self, request: AiRequest) -> AiOutcome:
        # ``generate`` has no raw exception escape path: the engine can then
        # route every provider failure through the same row-level DLQ policy.
        try:
            # Config-independent client resolution is safe here because the
            # engine validates the configured env key before execution and the
            # injected fake-client path does not need it.
            client = self._client_for_request(request)
            response = client.messages.create(
                **self._request_kwargs(request),
                max_tokens=request.max_output_tokens,
                output_config=self._output_config(request),
            )
        except (ImportError, RuntimeError):
            # Missing optional dependency and missing configured credentials
            # are actionable setup errors, not row-level provider outcomes.
            raise
        except Exception as exc:  # noqa: BLE001 - never expose SDK text
            request_sent = not _pre_send_connection_failure(exc)
            kind = self.classify_error(exc, request_sent=request_sent)
            if kind == "fatal":
                raise AiProviderError(
                    "Anthropic request rejected by the provider; check the configured "
                    "model, credentials, and request configuration.",
                    request_sent=request_sent,
                    status_code=getattr(exc, "status_code", None),
                    retry_after_seconds=_retry_after_seconds(exc),
                ) from None
            return AiOutcome(
                kind=kind,
                error_category="rate_limit" if getattr(exc, "status_code", None) == 429 else kind,
                retry_after_seconds=_retry_after_seconds(exc),
            )

        stop_reason = getattr(response, "stop_reason", None)
        usage = _usage(response)
        response_model = getattr(response, "model", None)
        response_id = getattr(response, "id", None)
        response_model = response_model if isinstance(response_model, str) else None
        response_id = response_id if isinstance(response_id, str) else None
        if stop_reason == "refusal":
            return AiOutcome(
                "refusal",
                usage=usage,
                stop_reason=stop_reason,
                error_category="refusal",
                response_model=response_model,
                response_id=response_id,
            )
        if stop_reason in {"max_tokens", "model_context_window_exceeded"}:
            return AiOutcome(
                "invalid_output",
                usage=usage,
                stop_reason=stop_reason,
                error_category="invalid_output",
                response_model=response_model,
                response_id=response_id,
            )
        if stop_reason != "end_turn":
            return AiOutcome(
                "invalid_output",
                usage=usage,
                stop_reason=str(stop_reason) if stop_reason is not None else None,
                error_category="invalid_output",
                response_model=response_model,
                response_id=response_id,
            )
        text = _text_content(response)
        if text is None:
            return AiOutcome(
                "invalid_output",
                usage=usage,
                error_category="invalid_output",
                response_model=response_model,
                response_id=response_id,
            )
        try:
            output = parse_ai_output(text)
        except (TypeError, ValueError):
            return AiOutcome(
                "invalid_output",
                usage=usage,
                error_category="invalid_output",
                response_model=response_model,
                response_id=response_id,
            )
        if not isinstance(output, dict) or not Draft202012Validator(request.output_schema).is_valid(
            output
        ):
            return AiOutcome(
                "invalid_output",
                usage=usage,
                error_category="invalid_output",
                response_model=response_model,
                response_id=response_id,
            )
        return AiOutcome(
            "success",
            output=output,
            usage=usage,
            stop_reason=stop_reason,
            response_model=response_model,
            response_id=response_id,
        )

    @staticmethod
    def _batch_params(request: AiRequest) -> dict[str, Any]:
        params = AnthropicAdapter._request_kwargs(request)
        params["max_tokens"] = request.max_output_tokens
        params["output_config"] = AnthropicAdapter._output_config(request)
        return params

    def _batch_key(self, request: AiRequest) -> str:
        key = os.environ.get(request.api_key_env)
        if not key:
            raise RuntimeError(
                f"AI provider 'anthropic' could not find the API key in {request.api_key_env}; "
                "set that environment variable."
            )
        return key

    @staticmethod
    def _batch_headers(key: str) -> dict[str, str]:
        return {
            # Uncompressed bodies keep the byte limits exact: one small gzip chunk can
            # inflate about 1000 times before a decoded-size check sees it.
            "accept-encoding": "identity",
            "x-api-key": key,
            "anthropic-version": _ANTHROPIC_API_VERSION,
            "content-type": "application/json",
        }

    def _batch_url(self, suffix: str) -> str:
        assert self.base_url is not None
        # Checked here, not at construction: realtime calls go through the SDK,
        # which keeps its own handling of ANTHROPIC_BASE_URL.
        _validate_batch_base_url(self.base_url)
        return f"{self.base_url.rstrip('/')}{suffix}"

    def _batch_http_error(
        self,
        response: httpx.Response,
        *,
        operation: str,
        creation: bool,
    ) -> AiProviderError:
        status = response.status_code
        retry_after = parse_retry_after(response.headers.get("retry-after"))
        if creation and status == 429:
            category = "retryable"  # rejected, so no batch exists (ADR 0028)
        elif creation and (status == 408 or status >= 500):
            category = "delivery_unknown"
        elif operation in {"status retrieval", "results retrieval"} and (
            status in {408, 429} or status >= 500
        ):
            category = "retryable"
        elif operation == "cancellation" and status >= 500:
            category = "retryable"
        else:
            category = "fatal"
        return AiProviderError(
            f"Anthropic batch {operation} failed; outcome category is {category}.",
            request_sent=True,
            status_code=status,
            retry_after_seconds=retry_after,
            error_code=category,
        )

    def _batch_call(
        self,
        method: str,
        url: str,
        *,
        key: str,
        operation: str,
        content: bytes | None = None,
        creation: bool = False,
    ) -> httpx.Response:
        try:
            with httpx.Client(
                transport=self.transport, timeout=self.timeout, follow_redirects=False
            ) as http:
                with http.stream(
                    method,
                    url,
                    headers=self._batch_headers(key),
                    content=content,
                ) as response:
                    if not response.is_success:
                        # Errors are classified from the status and headers alone.
                        return httpx.Response(
                            response.status_code,
                            headers={
                                name: value
                                for name, value in response.headers.items()
                                if name.lower() == "retry-after"
                            },
                        )
                    response_body = bytearray()
                    for chunk in response.iter_bytes():
                        response_body.extend(chunk)
                        if len(response_body) > _MAX_BATCH_RESPONSE_BYTES:
                            category = "delivery_unknown" if creation else "invalid_response"
                            raise AiProviderError(
                                f"Anthropic batch {operation} response exceeds the byte bound; "
                                f"outcome category is {category}.",
                                request_sent=True,
                                status_code=response.status_code,
                                error_code=category,
                            )
                    # The body is already decoded, so its encoding must not be applied again.
                    headers = httpx.Headers(response.headers)
                    headers.pop("content-encoding", None)
                    headers.pop("content-length", None)
                    return httpx.Response(
                        response.status_code,
                        headers=headers,
                        content=bytes(response_body),
                        request=response.request,
                        extensions=response.extensions,
                    )
        except AiProviderError:
            raise
        except httpx.HTTPError as exc:
            request_sent = not _pre_send_connection_failure(exc)
            if creation:
                category = "delivery_unknown" if request_sent else "retryable"
            else:
                category = "retryable"
            raise AiProviderError(
                f"Anthropic batch {operation} transport failure; outcome category is {category}.",
                request_sent=request_sent,
                error_code=category,
            ) from None
        except Exception:
            category = "delivery_unknown" if creation else "retryable"
            raise AiProviderError(
                f"Anthropic batch {operation} failed without a safe provider response; "
                f"outcome category is {category}.",
                request_sent=True,
                error_code=category,
            ) from None

    @staticmethod
    def _batch_json(response: httpx.Response, *, operation: str, creation: bool) -> dict[str, Any]:
        try:
            value = response.json()
        except (ValueError, json.JSONDecodeError):
            category = "delivery_unknown" if creation else "invalid_response"
            raise AiProviderError(
                f"Anthropic batch {operation} returned no safe JSON; "
                f"outcome category is {category}.",
                request_sent=True,
                error_code=category,
            ) from None
        if not isinstance(value, dict):
            category = "delivery_unknown" if creation else "invalid_response"
            raise AiProviderError(
                f"Anthropic batch {operation} returned an invalid response; "
                f"outcome category is {category}.",
                request_sent=True,
                error_code=category,
            )
        return value

    def submit_batch(self, requests: list[tuple[str, AiRequest]]) -> AiBatchHandle:
        """Create one bounded Anthropic Message Batch.

        The POST is deliberately issued once.  Any response or transport
        failure after request bytes may have left the process is surfaced as
        delivery-unknown so a caller cannot safely submit the same manifest a
        second time.
        """
        if not requests:
            raise ValueError("Anthropic batch must contain at least one request.")
        if len(requests) > self.max_requests or len(requests) > _MAX_BATCH_REQUESTS:
            raise ValueError("Anthropic batch request count exceeds the configured bound.")
        custom_ids: set[str] = set()
        body = bytearray(b'{"requests":[')
        body_limit = min(self.max_body_bytes, _MAX_BATCH_BODY_BYTES)
        for custom_id, request in requests:
            if not isinstance(custom_id, str) or _CUSTOM_ID_RE.fullmatch(custom_id) is None:
                raise ValueError("Anthropic batch custom_id does not match the provider format.")
            if custom_id in custom_ids:
                raise ValueError("Anthropic batch contains duplicate custom_id values.")
            if request.api_key_env != self.api_key_env:
                raise ValueError(
                    "Anthropic batch requests must use the adapter's API-key environment."
                )
            # Results are validated against one schema, so a batch may not mix them.
            if request.output_schema != requests[0][1].output_schema:
                raise ValueError("Anthropic batch requests must share one output schema.")
            custom_ids.add(custom_id)
            if len(custom_ids) > 1:
                body.extend(b",")
            body.extend(
                json.dumps(
                    {"custom_id": custom_id, "params": self._batch_params(request)},
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode("utf-8")
            )
            if len(body) + 2 > body_limit:
                raise ValueError("Anthropic batch request body exceeds the configured byte bound.")
        body.extend(b"]}")

        key = os.environ.get(self.api_key_env)
        if not key:
            raise RuntimeError(
                f"AI provider 'anthropic' could not find the API key in {self.api_key_env}; "
                "set that environment variable."
            )
        response = self._batch_call(
            "POST",
            self._batch_url("/v1/messages/batches"),
            key=key,
            operation="creation",
            content=bytes(body),
            creation=True,
        )
        if not response.is_success:
            raise self._batch_http_error(response, operation="creation", creation=True)
        payload = self._batch_json(response, operation="creation", creation=True)
        batch_id = payload.get("id")
        if not isinstance(batch_id, str) or not batch_id:
            raise AiProviderError(
                "Anthropic batch creation returned no batch ID; "
                "outcome category is delivery_unknown.",
                request_sent=True,
                error_code="delivery_unknown",
            )
        return AiBatchHandle(batch_id)

    def _batch_key_for_id(self, batch_id: str) -> str:
        del batch_id
        return self._batch_key(AiRequest("", "", {}, api_key_env=self.api_key_env))

    def _batch_id_url(self, batch_id: str, suffix: str = "") -> str:
        if not isinstance(batch_id, str) or not batch_id or "/" in batch_id or "\\" in batch_id:
            raise ValueError("Anthropic batch ID is invalid.")
        return self._batch_url(f"/v1/messages/batches/{batch_id}{suffix}")

    def retrieve_batch_status(self, batch_id: str) -> AiBatchStatus:
        key = self._batch_key_for_id(batch_id)
        response = self._batch_call(
            "GET",
            self._batch_id_url(batch_id),
            key=key,
            operation="status retrieval",
        )
        if not response.is_success:
            raise self._batch_http_error(response, operation="status retrieval", creation=False)
        payload = self._batch_json(response, operation="status retrieval", creation=False)
        status = payload.get("processing_status")
        if not isinstance(status, str) or not status:
            raise AiProviderError(
                "Anthropic batch status response has no safe processing status.",
                request_sent=True,
                error_code="invalid_response",
            )
        return AiBatchStatus(batch_id, status)

    def stream_batch_results(
        self, batch_id: str, custom_ids: Collection[str], output_schema: dict[str, Any]
    ) -> Iterator[AiBatchResult]:
        """Fetch, validate, and then replay a batch's JSONL results.

        The caller supplies the durable manifest keys and the one validated
        config schema because a result fetch may happen in a fresh process.
        Results are spooled as they are validated; none are yielded until the
        provider stream is complete and every manifest ID has appeared.
        """
        manifest_ids = _validate_result_contract(custom_ids, output_schema)
        key = self._batch_key_for_id(batch_id)
        results_url = self._batch_id_url(batch_id, "/results")
        seen: set[str] = set()
        result_file = tempfile.TemporaryFile(mode="w+b")
        try:
            try:
                with httpx.Client(
                    transport=self.transport, timeout=self.timeout, follow_redirects=False
                ) as http:
                    with http.stream(
                        "GET",
                        results_url,
                        headers=self._batch_headers(key),
                    ) as response:
                        if not response.is_success:
                            raise self._batch_http_error(
                                response, operation="results retrieval", creation=False
                            )
                        for line in _iter_bounded_lines(
                            response,
                            limit=min(self.max_body_bytes, _MAX_BATCH_RESULT_LINE_BYTES),
                            total_limit=self.max_result_bytes,
                        ):
                            if not line:
                                continue
                            try:
                                payload = json.loads(line)
                            except (TypeError, ValueError, json.JSONDecodeError):
                                raise _invalid_batch_response(
                                    "Anthropic batch results contain invalid JSONL."
                                ) from None
                            if not isinstance(payload, dict):
                                raise _invalid_batch_response(
                                    "Anthropic batch result entry is invalid."
                                )
                            custom_id = payload.get("custom_id")
                            if not isinstance(custom_id, str):
                                raise _invalid_batch_response(
                                    "Anthropic batch result is missing custom_id."
                                )
                            if custom_id in seen:
                                raise _invalid_batch_response(
                                    "Anthropic batch results contain duplicate custom_id values."
                                )
                            if custom_id not in manifest_ids:
                                raise _invalid_batch_response(
                                    "Anthropic batch results contain an unknown custom_id."
                                )
                            result = payload.get("result")
                            if not isinstance(result, dict) or not isinstance(
                                result.get("type"), str
                            ):
                                raise _invalid_batch_response(
                                    "Anthropic batch result has no safe result type."
                                )
                            result_type = result["type"]
                            if result_type == "succeeded":
                                outcome = _outcome_from_message(
                                    result.get("message"), output_schema
                                )
                            elif result_type in {"errored", "expired", "canceled"}:
                                outcome = AiOutcome(
                                    "delivery_unknown",
                                    error_category=f"batch_{result_type}",
                                )
                            else:
                                outcome = AiOutcome(
                                    "delivery_unknown", error_category="batch_unknown_result"
                                )
                            seen.add(custom_id)
                            result_file.write(
                                (
                                    json.dumps(
                                        {
                                            "custom_id": custom_id,
                                            "outcome": {
                                                "kind": outcome.kind,
                                                "output": outcome.output,
                                                "usage": (
                                                    {
                                                        "input_tokens": outcome.usage.input_tokens,
                                                        "output_tokens": (
                                                            outcome.usage.output_tokens
                                                        ),
                                                    }
                                                    if outcome.usage is not None
                                                    else None
                                                ),
                                                "stop_reason": outcome.stop_reason,
                                                "error_category": outcome.error_category,
                                                "retry_after_seconds": outcome.retry_after_seconds,
                                                "attempts": outcome.attempts,
                                                "response_model": outcome.response_model,
                                                "response_id": outcome.response_id,
                                            },
                                        },
                                        ensure_ascii=True,  # keeps a lone surrogate encodable
                                        separators=(",", ":"),
                                    )
                                    + "\n"
                                ).encode("utf-8")
                            )
                        result_file.flush()
            except AiProviderError:
                raise
            except ValueError as exc:
                raise _invalid_batch_response(str(exc)) from None
            except httpx.HTTPError:
                raise AiProviderError(
                    "Anthropic batch results transport failure; outcome category is retryable.",
                    request_sent=True,
                    error_code="retryable",
                ) from None
            for custom_id in manifest_ids:
                if custom_id not in seen:
                    raise _invalid_batch_response(
                        "Anthropic batch results are missing one or more custom_id values."
                    )
            result_file.seek(0)
            for spooled_line in result_file:
                payload = json.loads(spooled_line)
                outcome_value = payload["outcome"]
                usage_value = outcome_value.get("usage")
                usage = (
                    AiUsage(
                        input_tokens=usage_value["input_tokens"],
                        output_tokens=usage_value["output_tokens"],
                    )
                    if usage_value is not None
                    else None
                )
                yield AiBatchResult(
                    payload["custom_id"],
                    AiOutcome(
                        kind=outcome_value["kind"],
                        output=outcome_value.get("output"),
                        usage=usage,
                        stop_reason=outcome_value.get("stop_reason"),
                        error_category=outcome_value.get("error_category"),
                        retry_after_seconds=outcome_value.get("retry_after_seconds"),
                        attempts=outcome_value.get("attempts", 1),
                        response_model=outcome_value.get("response_model"),
                        response_id=outcome_value.get("response_id"),
                    ),
                )
        finally:
            result_file.close()

    def cancel_batch(self, batch_id: str) -> AiBatchStatus:
        """Request cancellation once; cancellation is not a create retry."""
        key = self._batch_key_for_id(batch_id)
        response = self._batch_call(
            "POST",
            self._batch_id_url(batch_id, "/cancel"),
            key=key,
            operation="cancellation",
        )
        if not response.is_success:
            raise self._batch_http_error(response, operation="cancellation", creation=False)
        payload = self._batch_json(response, operation="cancellation", creation=False)
        status = payload.get("processing_status", "canceled")
        if not isinstance(status, str) or not status:
            raise AiProviderError(
                "Anthropic batch cancellation returned no safe processing status.",
                request_sent=True,
                error_code="invalid_response",
            )
        return AiBatchStatus(batch_id, status)

    def _client_for_request(self, request: AiRequest) -> Any:
        if self.client is not None:
            return self.client
        # The engine's ``ensure_available`` validates custom auth before the
        # first source read.  This local lookup deliberately does not retain
        # the key after constructing the SDK client.
        key = os.environ.get(request.api_key_env)
        if not key:
            raise RuntimeError(
                f"AI provider 'anthropic' could not find the API key in {request.api_key_env}; "
                "set that environment variable."
            )
        sdk = _load_sdk()
        return _build_sdk_client(sdk, key, request.api_key_env)

    def ensure_available(self, config: AiConfig) -> None:
        """Check the optional SDK and configured key before source extraction."""
        if self.client is not None:
            return
        self._client_for(config)
