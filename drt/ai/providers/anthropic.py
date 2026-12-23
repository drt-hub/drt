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

import os
import re
from dataclasses import dataclass
from typing import Any

import httpx
from jsonschema import Draft202012Validator

from drt._redaction import redact_error_text
from drt.ai.contract import (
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


@dataclass
class AnthropicAdapter(AiClient):
    """Provider adapter backed by the official synchronous Anthropic SDK."""

    # Tests inject a fake ``Anthropic``-shaped client.  Production clients are
    # constructed lazily per operation so no API key is kept by this adapter.
    client: Any | None = None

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
