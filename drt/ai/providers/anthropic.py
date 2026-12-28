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

For Message Batches, this adapter relies on the documented ``requests`` /
``custom_id`` / ``params`` envelope, ``processing_status`` field and JSONL
``custom_id`` / ``result`` envelope.  The SDK's exact batch namespace and typed
model classes, create idempotency, and resumable result offsets are unverified;
the adapter therefore accepts an injected client and maps only plain fields.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from itertools import chain
from typing import Any, TypeAlias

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

# The batch endpoint's documented limits are 100,000 requests and 256 MiB.
# Keep a one-MiB margin for the request framing that the service may add.  The
# caller can lower this bound for an operator-specific safety policy.
_MAX_BATCH_REQUESTS = 100_000
_MAX_BATCH_BODY_BYTES = 256 * 1024 * 1024
_DEFAULT_BATCH_BODY_BYTES = _MAX_BATCH_BODY_BYTES - 1024 * 1024
_CUSTOM_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
BatchRequest: TypeAlias = tuple[str, AiRequest]


class _BatchProtocolError(ValueError):
    """A safe, adapter-generated error for malformed batch responses."""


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


def _json_mapping(value: Any) -> dict[str, Any] | None:
    """Convert an SDK model or JSON object without retaining SDK error text."""
    if isinstance(value, Mapping):
        return dict(value)
    for method_name in ("model_dump", "to_dict", "dict"):
        method = getattr(value, method_name, None)
        if callable(method):
            try:
                result = method()
            except Exception:  # noqa: BLE001 - SDK text must not escape
                return None
            if isinstance(result, Mapping):
                return dict(result)
    try:
        attributes = vars(value)
    except TypeError:
        attributes = None
    if isinstance(attributes, dict):
        return dict(attributes)
    return None


def _safe_int(value: Any) -> int:
    return value if type(value) is int and value >= 0 else 0


def _batch_usage(value: Any) -> AiUsage:
    usage = _json_mapping(value)
    if usage is None:
        return AiUsage()
    return AiUsage(
        input_tokens=_safe_int(usage.get("input_tokens")),
        output_tokens=_safe_int(usage.get("output_tokens")),
    )


def _batch_outcome(message: Any, output_schema: dict[str, Any]) -> AiOutcome:
    """Map a successful Message response without exposing response content."""
    payload = _json_mapping(message)
    if payload is None:
        return AiOutcome("invalid_output", error_category="invalid_output")
    stop_reason = payload.get("stop_reason")
    safe_stop_reason = stop_reason if isinstance(stop_reason, str) else None
    usage = _batch_usage(payload.get("usage"))
    if safe_stop_reason == "refusal":
        return AiOutcome(
            "refusal", usage=usage, stop_reason=safe_stop_reason, error_category="refusal"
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

    content = payload.get("content")
    text: str | None = None
    if isinstance(content, list):
        for block in content:
            block_payload = _json_mapping(block)
            if block_payload is not None and block_payload.get("type") == "text":
                candidate = block_payload.get("text")
                if isinstance(candidate, str):
                    text = candidate
                    break
    if text is None:
        return AiOutcome("invalid_output", usage=usage, error_category="invalid_output")
    try:
        output = parse_ai_output(text)
        valid = isinstance(output, dict) and Draft202012Validator(output_schema).is_valid(output)
    except Exception:  # noqa: BLE001 - schema/provider text must not escape
        valid = False
        output = None
    if not valid:
        return AiOutcome("invalid_output", usage=usage, error_category="invalid_output")
    return AiOutcome("success", output=output, usage=usage, stop_reason=safe_stop_reason)


def _batch_item(custom_id: str, request: AiRequest) -> dict[str, Any]:
    params = AnthropicAdapter._request_kwargs(request)
    params["max_tokens"] = request.max_output_tokens
    params["output_config"] = AnthropicAdapter._output_config(request)
    return {"custom_id": custom_id, "params": params}


def _serialize_batch(items: list[dict[str, Any]]) -> bytes:
    return json.dumps({"requests": items}, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )


def partition_batch_requests(
    requests: Iterable[BatchRequest],
    *,
    max_requests: int = _MAX_BATCH_REQUESTS,
    max_body_bytes: int = _DEFAULT_BATCH_BODY_BYTES,
) -> list[list[BatchRequest]]:
    """Partition requests by count and exact UTF-8 JSON body size.

    This is pure planning: it performs no provider or SDK operation.  A
    single request that cannot fit is rejected before any batch can be
    submitted.  ``max_body_bytes`` defaults below Anthropic's documented 256
    MiB limit to leave room for provider-side framing.
    """
    if not 0 < max_requests <= _MAX_BATCH_REQUESTS:
        raise ValueError("Anthropic batch max_requests must be between 1 and 100000.")
    if not 0 < max_body_bytes <= _MAX_BATCH_BODY_BYTES:
        raise ValueError("Anthropic batch max_body_bytes is outside the provider bound.")

    partitions: list[list[BatchRequest]] = []
    current: list[BatchRequest] = []
    current_items: list[dict[str, Any]] = []
    seen: set[str] = set()
    for custom_id, request in requests:
        if not isinstance(custom_id, str) or _CUSTOM_ID_RE.fullmatch(custom_id) is None:
            raise ValueError("Anthropic batch custom_id does not match the provider format.")
        if custom_id in seen:
            raise ValueError("Anthropic batch contains duplicate custom_id values.")
        seen.add(custom_id)
        item = _batch_item(custom_id, request)
        single_size = len(_serialize_batch([item]))
        if single_size > max_body_bytes:
            raise ValueError("Anthropic batch contains a single request over the byte bound.")
        candidate_items = [*current_items, item]
        if current and (
            len(current) >= max_requests or len(_serialize_batch(candidate_items)) > max_body_bytes
        ):
            partitions.append(current)
            current = []
            current_items = []
            candidate_items = [item]
        current.append((custom_id, request))
        current_items.append(item)
    if current:
        partitions.append(current)
    return partitions


def _iter_jsonl_lines(chunks: Iterable[bytes | str]) -> Iterator[str]:
    pending = bytearray()
    for chunk in chunks:
        if isinstance(chunk, str):
            chunk_bytes = chunk.encode("utf-8")
        elif isinstance(chunk, bytes):
            chunk_bytes = chunk
        else:
            raise _BatchProtocolError("Anthropic batch results contain an invalid stream chunk.")
        pending.extend(chunk_bytes)
        while True:
            newline = pending.find(b"\n")
            if newline < 0:
                break
            line = bytes(pending[:newline]).rstrip(b"\r")
            del pending[: newline + 1]
            try:
                yield line.decode("utf-8")
            except UnicodeDecodeError:
                raise _BatchProtocolError(
                    "Anthropic batch results contain invalid UTF-8."
                ) from None
    if pending:
        try:
            yield bytes(pending).rstrip(b"\r").decode("utf-8")
        except UnicodeDecodeError:
            raise _BatchProtocolError("Anthropic batch results contain invalid UTF-8.") from None


@dataclass
class AnthropicAdapter(AiClient):
    """Provider adapter backed by the official synchronous Anthropic SDK.

    Batch methods deliberately use the same injected client seam as realtime
    methods.  The official client is created with ``max_retries=0``; batch
    creation is never retried by this adapter because a lost response is
    delivery-unknown.
    """

    # Tests inject a fake ``Anthropic``-shaped client.  Production clients are
    # constructed lazily per operation so no API key is kept by this adapter.
    client: Any | None = None
    api_key_env: str = "ANTHROPIC_API_KEY"
    max_requests: int = 1000
    max_body_bytes: int = _DEFAULT_BATCH_BODY_BYTES

    def __post_init__(self) -> None:
        if not 0 < self.max_requests <= _MAX_BATCH_REQUESTS:
            raise ValueError("Anthropic batch max_requests must be between 1 and 100000.")
        if not 0 < self.max_body_bytes <= _MAX_BATCH_BODY_BYTES:
            raise ValueError("Anthropic batch max_body_bytes is outside the provider bound.")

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

    def partition_batch_requests(
        self, requests: Iterable[BatchRequest]
    ) -> list[list[BatchRequest]]:
        """Plan bounded provider batches without making a provider call."""
        return partition_batch_requests(
            requests,
            max_requests=self.max_requests,
            max_body_bytes=self.max_body_bytes,
        )

    @staticmethod
    def _batch_api(client: Any) -> Any:
        messages = getattr(client, "messages", None)
        batches = getattr(messages, "batches", None)
        if batches is None:
            batches = getattr(client, "batches", None)
        if batches is None:
            raise RuntimeError("Anthropic client does not expose Message Batches operations.")
        return batches

    def _batch_client(self, request: AiRequest) -> Any:
        return self._batch_api(self._client_for_request(request))

    def _batch_error(
        self,
        error: BaseException,
        *,
        operation: str,
        creation: bool,
    ) -> AiProviderError:
        request_sent = not _pre_send_connection_failure(error)
        status_code = getattr(error, "status_code", None)
        status_code = status_code if type(status_code) is int else None
        category = (
            "retryable" if not request_sent else ("delivery_unknown" if creation else "retryable")
        )
        return AiProviderError(
            f"Anthropic batch {operation} failed; outcome category is {category}.",
            request_sent=request_sent,
            status_code=status_code,
            retry_after_seconds=_retry_after_seconds(error),
            error_code=category,
        )

    @staticmethod
    def _batch_value(value: Any, name: str) -> Any:
        payload = _json_mapping(value)
        if payload is None:
            raise ValueError("Anthropic batch response is not a JSON object.")
        return payload.get(name)

    def submit_batch(self, requests: list[BatchRequest]) -> AiBatchHandle:
        """Create exactly one already-partitioned Anthropic Message Batch."""
        if not requests:
            raise ValueError("Anthropic batch must contain at least one request.")
        partitions = self.partition_batch_requests(requests)
        if len(partitions) != 1:
            raise ValueError("Anthropic batch requests must be partitioned before submission.")
        api_key_env = requests[0][1].api_key_env
        if any(request.api_key_env != api_key_env for _, request in requests):
            raise ValueError("Anthropic batch requests must use one API-key environment.")
        schema = requests[0][1].output_schema
        if any(request.output_schema != schema for _, request in requests):
            # Results are validated against one schema, supplied again on resume.
            raise ValueError("Anthropic batch requests must use one output schema.")
        api = self._batch_api(self._client_for_request(requests[0][1]))
        try:
            response = api.create(
                requests=[_batch_item(custom_id, request) for custom_id, request in requests]
            )
        except Exception as exc:  # noqa: BLE001 - provider text is secret-bearing
            raise self._batch_error(exc, operation="creation", creation=True) from None
        try:
            batch_id = self._batch_value(response, "id")
        except ValueError:
            raise AiProviderError(
                "Anthropic batch creation returned an invalid response; "
                "outcome category is delivery_unknown.",
                request_sent=True,
                error_code="delivery_unknown",
            ) from None
        if not isinstance(batch_id, str) or not batch_id:
            raise AiProviderError(
                "Anthropic batch creation returned no batch ID; "
                "outcome category is delivery_unknown.",
                request_sent=True,
                error_code="delivery_unknown",
            )
        return AiBatchHandle(batch_id)

    def _request_for_batch_id(self, batch_id: str, *, api_key_env: str) -> AiRequest:
        if not isinstance(batch_id, str) or not batch_id or "/" in batch_id or "\\" in batch_id:
            raise ValueError("Anthropic batch ID is invalid.")
        if not isinstance(api_key_env, str) or not api_key_env:
            raise ValueError("Anthropic batch api_key_env must be a non-empty string.")
        return AiRequest("", "", {}, api_key_env=api_key_env)

    def retrieve_batch_status(self, batch_id: str, *, api_key_env: str) -> AiBatchStatus:
        request = self._request_for_batch_id(batch_id, api_key_env=api_key_env)
        try:
            response = self._batch_client(request).retrieve(batch_id)
        except Exception as exc:  # noqa: BLE001 - provider text is secret-bearing
            raise self._batch_error(exc, operation="status retrieval", creation=False) from None
        try:
            status = self._batch_value(response, "processing_status")
        except ValueError:
            raise AiProviderError(
                "Anthropic batch status response is invalid; outcome category is invalid_response.",
                request_sent=True,
                error_code="invalid_response",
            ) from None
        if not isinstance(status, str) or not status:
            raise AiProviderError(
                "Anthropic batch status response has no processing status; "
                "outcome category is invalid_response.",
                request_sent=True,
                error_code="invalid_response",
            )
        return AiBatchStatus(batch_id, status)

    def stream_batch_results(
        self,
        batch_id: str,
        *,
        output_schema: dict[str, Any],
        expected_custom_ids: Iterable[str],
        api_key_env: str,
    ) -> Iterator[AiBatchResult]:
        """Validate the complete JSONL stream before yielding any result."""
        expected = set(expected_custom_ids)
        if any(not isinstance(custom_id, str) for custom_id in expected):
            raise _BatchProtocolError("Anthropic batch expected custom IDs are invalid.")
        request = self._request_for_batch_id(batch_id, api_key_env=api_key_env)
        api = self._batch_client(request)
        seen: set[str] = set()
        results: list[AiBatchResult] = []
        try:
            stream = api.results(batch_id)
            for payload in self._batch_result_payloads(stream):
                custom_id = payload.get("custom_id")
                if not isinstance(custom_id, str):
                    raise _BatchProtocolError("Anthropic batch result is missing custom_id.")
                if custom_id in seen:
                    raise _BatchProtocolError(
                        "Anthropic batch results contain duplicate custom_id values."
                    )
                if custom_id not in expected:
                    raise _BatchProtocolError(
                        "Anthropic batch results contain an unknown custom_id."
                    )
                result = _json_mapping(payload.get("result"))
                if result is None or not isinstance(result.get("type"), str):
                    raise _BatchProtocolError("Anthropic batch result has no result type.")
                result_type = result["type"]
                if result_type == "succeeded":
                    outcome = _batch_outcome(result.get("message"), output_schema)
                elif result_type in {"errored", "expired", "canceled"}:
                    outcome = AiOutcome("delivery_unknown", error_category=f"batch_{result_type}")
                else:
                    raise _BatchProtocolError(
                        "Anthropic batch result has an unsupported result type."
                    )
                seen.add(custom_id)
                results.append(AiBatchResult(custom_id, outcome))
        except AiProviderError:
            raise
        except _BatchProtocolError:
            raise
        except ValueError:
            raise AiProviderError(
                "Anthropic batch results are invalid; outcome category is invalid_response.",
                request_sent=True,
                error_code="invalid_response",
            ) from None
        except Exception as exc:  # noqa: BLE001 - provider text is secret-bearing
            raise self._batch_error(exc, operation="results retrieval", creation=False) from None
        missing = expected - seen
        if missing:
            raise _BatchProtocolError(
                "Anthropic batch results are missing one or more custom_id values."
            )
        yield from results

    def _batch_result_payloads(self, stream: Any) -> Iterator[dict[str, Any]]:
        if hasattr(stream, "iter_lines"):
            lines = stream.iter_lines()
            for line in lines:
                yield self._decode_batch_result_line(line)
            return
        if hasattr(stream, "iter_bytes"):
            for line in _iter_jsonl_lines(stream.iter_bytes()):
                if line:
                    yield self._decode_batch_result_line(line)
            return
        if isinstance(stream, (bytes, str)):
            for line in _iter_jsonl_lines([stream]):
                if line:
                    yield self._decode_batch_result_line(line)
            return
        if isinstance(stream, list) and all(isinstance(item, (bytes, str)) for item in stream):
            for line in stream:
                if not line or line in {b"\n", "\n", b"\r\n", "\r\n"}:
                    continue
                yield self._decode_batch_result_line(line)
            return
        if not isinstance(stream, Iterable):
            raise _BatchProtocolError("Anthropic batch results are not a readable stream.")
        iterator = iter(stream)
        try:
            first = next(iterator)
        except StopIteration:
            return
        if isinstance(first, (bytes, str)):
            for line in _iter_jsonl_lines(chain((first,), iterator)):
                if line:
                    yield self._decode_batch_result_line(line)
            return
        for entry in chain((first,), iterator):
            payload = _json_mapping(entry)
            if payload is None:
                raise _BatchProtocolError("Anthropic batch result entry is invalid.")
            yield payload

    @staticmethod
    def _decode_batch_result_line(line: Any) -> dict[str, Any]:
        if isinstance(line, bytes):
            try:
                line = line.decode("utf-8")
            except UnicodeDecodeError:
                raise _BatchProtocolError(
                    "Anthropic batch results contain invalid UTF-8."
                ) from None
        if not isinstance(line, str):
            raise _BatchProtocolError("Anthropic batch result line is invalid.")
        try:
            payload = json.loads(line)
        except (TypeError, ValueError):
            raise _BatchProtocolError("Anthropic batch results contain invalid JSONL.") from None
        if not isinstance(payload, dict):
            raise _BatchProtocolError("Anthropic batch result entry is invalid.")
        return payload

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
