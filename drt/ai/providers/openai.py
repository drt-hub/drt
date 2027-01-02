"""Raw HTTP adapters for OpenAI Chat Completions and verified compatibles.

This module deliberately uses ``httpx`` rather than a vendor SDK.  The key is
looked up for each request, redirects are disabled, and provider response text
is never copied into an exception or outcome.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, replace
from typing import Any
from urllib.parse import urlsplit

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
from drt.config.ai import _OPENAI_BASE_URL, AiConfig, _validate_ai_base_url, _validate_openai_schema
from drt.config.ai_prompt import context_preamble
from drt.destinations.retry import parse_retry_after

_RATE_LIMIT_CODES = frozenset({"rate_limit_exceeded", "slow_down"})
_FATAL_QUOTA_CODES = frozenset(
    {
        "billing",
        "billing_error",
        "insufficient_quota",
        "credit_balance_exhausted",
        "project_spend_limit_exceeded",
        "organization_spend_limit_exceeded",
    }
)
_TOKEN_ESTIMATE_MIN_MARGIN = 32


def _pre_send_connection_failure(error: BaseException) -> bool:
    """Return true only for transport failures proven to precede request send."""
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


def _safe_int(value: Any) -> int:
    return value if isinstance(value, int) and value >= 0 else 0


def _usage(body: dict[str, Any]) -> AiUsage:
    usage = body.get("usage")
    if not isinstance(usage, dict):
        return AiUsage()
    prompt_details = usage.get("prompt_tokens_details")
    cached_tokens = (
        _safe_int(prompt_details.get("cached_tokens"))
        if isinstance(prompt_details, dict) and "cached_tokens" in prompt_details
        else None
    )
    return AiUsage(
        input_tokens=_safe_int(usage.get("prompt_tokens", usage.get("input_tokens", 0))),
        output_tokens=_safe_int(usage.get("completion_tokens", usage.get("output_tokens", 0))),
        cache_read_input_tokens=cached_tokens,
    )


_OUTPUT_LIMIT_MESSAGE = "Could not finish the message because max_tokens or model output limit"


def _hit_output_limit(response: httpx.Response) -> bool:
    """A 400 for an output cap too small to finish: one row's failure, not the run's.

    The response carries no error code, so the message prefix is the only signal
    (observed against api.openai.com, 2026-12-31).
    """
    if response.status_code != 400:
        return False
    try:
        message = response.json()["error"]["message"]
    except (ValueError, KeyError, TypeError):
        return False
    return isinstance(message, str) and message.startswith(_OUTPUT_LIMIT_MESSAGE)


def _response_error_fields(response: httpx.Response) -> tuple[str | None, str | None]:
    try:
        body = response.json()
    except (ValueError, json.JSONDecodeError):
        return None, None
    if not isinstance(body, dict):
        return None, None
    error = body.get("error")
    if not isinstance(error, dict):
        return None, None
    code = error.get("code")
    error_type = error.get("type")
    return (
        code if isinstance(code, str) else None,
        error_type if isinstance(error_type, str) else None,
    )


def _retry_after(response: httpx.Response) -> float | None:
    return parse_retry_after(response.headers.get("retry-after"))


def _safe_provider_error(
    message: str,
    *,
    request_sent: bool,
    response: httpx.Response | None = None,
    error_code: str | None = None,
) -> AiProviderError:
    return AiProviderError(
        message,
        request_sent=request_sent,
        status_code=response.status_code if response is not None else None,
        retry_after_seconds=_retry_after(response) if response is not None else None,
        error_code=error_code,
    )


def _join_endpoint(base_url: str, path: str) -> str:
    return base_url.rstrip("/") + path


def _redirect_changes_origin(response: httpx.Response, request_url: str) -> bool:
    location = response.headers.get("location")
    if not location:
        return False
    target = urlsplit(location)
    if not target.scheme and not target.netloc:
        return False
    source = urlsplit(request_url)
    return (target.scheme, target.hostname, target.port) != (
        source.scheme,
        source.hostname,
        source.port,
    )


def _http_status_kind(response: httpx.Response) -> AiErrorKind:
    code, error_type = _response_error_fields(response)
    if response.status_code == 429:
        signals = {code, error_type}
        if signals & _FATAL_QUOTA_CODES:
            return "fatal"
        if signals & _RATE_LIMIT_CODES:
            return "retryable"
        return "delivery_unknown"
    if response.status_code == 408 or response.status_code >= 500:
        return "delivery_unknown"
    if response.status_code in {400, 401, 403, 404, 422} or response.status_code >= 400:
        return "fatal"
    if 300 <= response.status_code < 400:
        return "fatal"
    return "fatal"


@dataclass
class OpenAIAdapter(AiClient):
    """OpenAI-shaped structured-output adapter for both supported providers."""

    client: httpx.Client | None = None
    timeout: float = 60.0

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest:
        self._validate_config(config)
        if config.model is None or config.auth is None:  # validated above; narrow for mypy
            raise ValueError("sync.ai.model and sync.ai.auth are required for OpenAI providers.")
        auth = config.auth
        return AiRequest(
            model=config.model,
            prompt=prompt,
            output_schema=self.output_schema(config),
            system_prompt=context_preamble(config),
            max_output_tokens=config.max_output_tokens,
            api_key_env=auth.api_key_env,
            base_url=self._base_url(config),
            provider=config.provider,
            allow_private_hosts=config.allow_private_hosts,
        )

    def output_schema(self, config: AiConfig) -> dict[str, Any]:
        self._validate_config(config)
        return config.output_schema

    def render_narrative_request(self, config: AiConfig, narrative: Any, prompt: str) -> AiRequest:
        return replace(
            self.render_request(config, prompt),
            output_schema=narrative.output_schema,
            max_output_tokens=narrative.max_output_tokens,
        )

    def estimate_tokens(self, request: AiRequest) -> int:
        if request.provider == "openai_compatible":
            raise RuntimeError(
                "OpenAI-compatible endpoints have no verified exact token counter; "
                "sync.ai.max_input_tokens fails closed before generation."
            )
        response = self._post(
            request,
            "/responses/input_tokens",
            self._input_token_count_payload(request),
        )
        if response.status_code != 200:
            self._raise_for_http_error(response, operation="input token counting")
        try:
            body = response.json()
        except (ValueError, json.JSONDecodeError):
            raise RuntimeError(
                "OpenAI input token counting returned invalid JSON; refusing to spend model tokens."
            ) from None
        count = body.get("input_tokens") if isinstance(body, dict) else None
        if not isinstance(count, int) or count < 0:
            raise RuntimeError(
                "OpenAI input token counting returned no safe token estimate; refusing to spend "
                "model tokens."
            )
        return count + max(_TOKEN_ESTIMATE_MIN_MARGIN, (count + 3) // 4)

    @staticmethod
    def _response_format(request: AiRequest) -> dict[str, Any]:
        return {
            "type": "json_schema",
            "json_schema": {
                "name": "drt_ai_output",
                "strict": True,
                "schema": request.output_schema,
            },
        }

    @staticmethod
    def _messages(request: AiRequest) -> list[dict[str, str]]:
        messages: list[dict[str, str]] = []
        if request.system_prompt:
            messages.append({"role": "system", "content": request.system_prompt})
        messages.append({"role": "user", "content": request.prompt})
        return messages

    @classmethod
    def _input_token_count_payload(cls, request: AiRequest) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": request.model,
            "input": request.prompt,
            "text": {
                "format": {
                    "type": "json_schema",
                    "name": "drt_ai_output",
                    "strict": True,
                    "schema": request.output_schema,
                }
            },
        }
        if request.system_prompt:
            payload["instructions"] = request.system_prompt
        return payload

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind:
        if not request_sent:
            return "retryable"
        status = getattr(error, "status_code", None)
        if status == 429:
            code = getattr(error, "error_code", None)
            if code in _FATAL_QUOTA_CODES:
                return "fatal"
            if code in _RATE_LIMIT_CODES:
                return "retryable"
            return "delivery_unknown"
        if isinstance(status, int) and 400 <= status < 500:
            return "fatal"
        return "delivery_unknown"

    def report_usage(self, usage: AiUsage) -> None:
        del usage

    def generate(self, request: AiRequest) -> AiOutcome:
        # OpenAI's newer models reject ``max_tokens``. Compatible servers keep it:
        # some ignore ``max_completion_tokens``, which would lift the output cap.
        token_limit_field = (
            "max_tokens" if request.provider == "openai_compatible" else "max_completion_tokens"
        )
        payload = {
            "model": request.model,
            "messages": self._messages(request),
            "response_format": self._response_format(request),
            token_limit_field: request.max_output_tokens,
        }
        try:
            response = self._post(request, "/chat/completions", payload)
        except AiProviderError as exc:
            kind = self.classify_error(exc, request_sent=exc.request_sent)
            if kind == "fatal":
                raise
            return AiOutcome(
                kind=kind,
                error_category="rate_limit" if kind == "retryable" else kind,
                retry_after_seconds=exc.retry_after_seconds,
            )

        if request.provider == "openai" and _hit_output_limit(response):
            return AiOutcome(
                "invalid_output", stop_reason="max_tokens", error_category="invalid_output"
            )
        if response.status_code != 200:
            return self._outcome_for_http_error(response)
        return self._outcome_for_success(response, request.output_schema)

    def ensure_available(self, config: AiConfig) -> None:
        """Validate capability, endpoint and just-in-time credential presence."""
        self._validate_config(config)
        if config.auth is None:  # validated above; narrow for mypy
            raise ValueError("sync.ai.auth is required for OpenAI providers.")
        auth = config.auth
        if not os.environ.get(auth.api_key_env):
            raise RuntimeError(
                f"AI provider '{config.provider}' could not find the API key in "
                f"{auth.api_key_env}; set that environment variable."
            )

    def _validate_config(self, config: AiConfig) -> None:
        if config.provider not in {"openai", "openai_compatible"}:
            raise ValueError(f"OpenAI adapter cannot serve provider {config.provider!r}.")
        if config.model is None:
            raise ValueError("sync.ai.model is required for OpenAI providers.")
        auth = config.auth
        if auth is None:
            raise ValueError("sync.ai.auth is required for OpenAI providers.")
        if config.provider == "openai_compatible":
            if not config.base_url:
                raise ValueError("sync.ai.base_url is required for provider openai_compatible.")
            if config.compatible_profile is None or not (
                config.compatible_profile.strict_json_schema
            ):
                raise ValueError(
                    "OpenAI-compatible endpoint strict structured-output capability is not "
                    "verified; set compatible_profile.strict_json_schema: true."
                )
            if auth.api_key_env == "OPENAI_API_KEY":
                raise ValueError(
                    "OpenAI-compatible providers must use an explicit auth environment "
                    "variable other than OPENAI_API_KEY."
                )
        elif config.base_url not in {None, _OPENAI_BASE_URL}:
            raise ValueError(
                "sync.ai.base_url for provider openai must be exactly "
                f"{_OPENAI_BASE_URL}; use provider openai_compatible for a custom endpoint."
            )
        if config.base_url is not None:
            _validate_ai_base_url(
                config.base_url,
                allow_private_hosts=config.allow_private_hosts,
            )
        _validate_openai_schema(config.output_schema)

    @staticmethod
    def _base_url(config: AiConfig) -> str:
        if config.provider == "openai_compatible":
            if not config.base_url:
                raise ValueError("sync.ai.base_url is required for provider openai_compatible.")
            return config.base_url
        return _OPENAI_BASE_URL

    @staticmethod
    def _request_base_url(request: AiRequest) -> str:
        if request.provider == "openai":
            if request.base_url not in {None, _OPENAI_BASE_URL}:
                raise ValueError(
                    "OpenAI provider requests must use the official OpenAI endpoint; "
                    "use openai_compatible for a custom endpoint."
                )
            return _OPENAI_BASE_URL
        if request.provider == "openai_compatible":
            if not request.base_url:
                raise ValueError("sync.ai.base_url is required for provider openai_compatible.")
            return request.base_url
        raise ValueError(f"OpenAI adapter cannot serve provider {request.provider!r}.")

    def _post(
        self,
        request: AiRequest,
        path: str,
        payload: dict[str, Any],
    ) -> httpx.Response:
        base_url = self._request_base_url(request)
        if request.provider == "openai_compatible" and request.api_key_env == "OPENAI_API_KEY":
            raise ValueError(
                "OpenAI-compatible provider requests must use an explicit auth environment "
                "variable other than OPENAI_API_KEY."
            )
        if request.provider == "openai_compatible" and not self._api_key_allowed(request, base_url):
            raise RuntimeError(
                "Refusing to send the AI API key to an unencrypted non-loopback "
                "OpenAI-compatible endpoint."
            )
        key = os.environ.get(request.api_key_env)
        if not key:
            raise RuntimeError(
                f"AI provider '{request.provider}' could not find the API key in "
                f"{request.api_key_env}; set that environment variable."
            )
        url = _join_endpoint(base_url, path)
        headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
        try:
            if self.client is not None:
                prepared = self.client.build_request("POST", url, headers=headers, json=payload)
                return self.client.send(prepared, follow_redirects=False)
            with httpx.Client(timeout=self.timeout, follow_redirects=False) as client:
                return client.post(url, headers=headers, json=payload)
        except AiProviderError as exc:
            # A custom transport/client may include request headers or body
            # text in its exception. Preserve only retry metadata so a key can
            # never escape through an exception string.
            raise AiProviderError(
                "OpenAI request failed; provider details were redacted.",
                request_sent=exc.request_sent,
                status_code=exc.status_code,
                retry_after_seconds=exc.retry_after_seconds,
                error_code=exc.error_code,
            ) from None
        except Exception as exc:  # noqa: BLE001 - provider text is never retained
            raise _safe_provider_error(
                "OpenAI request transport failed; no provider response was available.",
                request_sent=not _pre_send_connection_failure(exc),
            ) from None
        finally:
            del key, headers

    @staticmethod
    def _api_key_allowed(request: AiRequest, base_url: str) -> bool:
        parsed = urlsplit(base_url)
        if parsed.scheme == "https":
            return True
        host = (parsed.hostname or "").rstrip(".").lower()
        return request.allow_private_hosts and host in {"localhost", "127.0.0.1", "::1"}

    def _raise_for_http_error(self, response: httpx.Response, *, operation: str) -> None:
        code, error_type = _response_error_fields(response)
        raise _safe_provider_error(
            f"OpenAI {operation} was rejected with HTTP {response.status_code}; "
            "check provider configuration and quota.",
            request_sent=True,
            response=response,
            error_code=code or error_type,
        )

    def _outcome_for_http_error(self, response: httpx.Response) -> AiOutcome:
        kind = _http_status_kind(response)
        code, error_type = _response_error_fields(response)
        if 300 <= response.status_code < 400 and _redirect_changes_origin(
            response, str(response.request.url)
        ):
            kind = "fatal"
        if kind == "fatal":
            raise _safe_provider_error(
                f"OpenAI request was rejected with HTTP {response.status_code}; "
                "check provider configuration and quota.",
                request_sent=True,
                response=response,
                error_code=code or error_type,
            )
        retry_after = _retry_after(response)
        return AiOutcome(
            kind=kind,
            error_category="rate_limit" if kind == "retryable" else kind,
            retry_after_seconds=retry_after,
        )

    @staticmethod
    def _outcome_for_success(response: httpx.Response, output_schema: dict[str, Any]) -> AiOutcome:
        usage: AiUsage
        try:
            body = response.json()
        except (ValueError, json.JSONDecodeError):
            return AiOutcome("invalid_output", error_category="invalid_output")
        if not isinstance(body, dict):
            return AiOutcome("invalid_output", error_category="invalid_output")
        response_model = body.get("model") if isinstance(body.get("model"), str) else None
        response_id = body.get("id") if isinstance(body.get("id"), str) else None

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

        usage = _usage(body)
        choices = body.get("choices")
        if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
            return finish(AiOutcome("invalid_output", usage=usage, error_category="invalid_output"))
        choice = choices[0]
        message = choice.get("message")
        if not isinstance(message, dict):
            return finish(AiOutcome("invalid_output", usage=usage, error_category="invalid_output"))
        if "refusal" in message and message["refusal"] is not None:
            return finish(
                AiOutcome("refusal", usage=usage, stop_reason="refusal", error_category="refusal")
            )
        finish_reason = choice.get("finish_reason")
        if finish_reason in {"length", "content_filter"}:
            return finish(
                AiOutcome(
                    "invalid_output",
                    usage=usage,
                    stop_reason=finish_reason,
                    error_category="invalid_output",
                )
            )
        if finish_reason != "stop":
            return finish(
                AiOutcome(
                    "invalid_output",
                    usage=usage,
                    stop_reason=finish_reason if isinstance(finish_reason, str) else None,
                    error_category="invalid_output",
                )
            )
        content = message.get("content")
        if not isinstance(content, str):
            return finish(AiOutcome("invalid_output", usage=usage, error_category="invalid_output"))
        try:
            output = parse_ai_output(content)
        except (TypeError, ValueError, json.JSONDecodeError):
            return finish(AiOutcome("invalid_output", usage=usage, error_category="invalid_output"))
        if not isinstance(output, dict) or not Draft202012Validator(output_schema).is_valid(output):
            return finish(AiOutcome("invalid_output", usage=usage, error_category="invalid_output"))
        return finish(AiOutcome("success", output=output, usage=usage, stop_reason="stop"))
