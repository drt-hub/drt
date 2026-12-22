"""MockTransport contract tests for Anthropic Message Batches."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from drt.ai import (
    AiBatchStatus,
    AiOutcome,
    AiProviderError,
    AiRequest,
    AnthropicAdapter,
    get_ai_client,
)
from drt.config.ai import AiConfig

_KEY_ENV = "TEST_ANTHROPIC_BATCH_KEY"
_SCHEMA = {
    "type": "object",
    "properties": {"label": {"type": "string"}},
    "required": ["label"],
}


def _request(prompt: str = "masked prompt") -> AiRequest:
    return AiRequest(
        "claude-test",
        prompt,
        _SCHEMA,
        api_key_env=_KEY_ENV,
        max_output_tokens=12,
    )


def _success_message(label: str) -> dict[str, Any]:
    return {
        "stop_reason": "end_turn",
        "content": [{"type": "text", "text": json.dumps({"label": label})}],
        "usage": {"input_tokens": 4, "output_tokens": 2},
    }


def test_batch_factory_passes_the_configured_request_bound_to_the_adapter() -> None:
    config = AiConfig.model_validate(
        {
            "provider": "anthropic",
            "mode": "batch",
            "model": "claude-test",
            "prompt": "classify {{ row.id }}",
            "output_schema": _SCHEMA,
            "batch": {"max_requests": 7},
        }
    )
    adapter = get_ai_client(config)
    assert isinstance(adapter, AnthropicAdapter)
    assert adapter.max_requests == 7
    assert adapter.api_key_env == "ANTHROPIC_API_KEY"


@pytest.fixture(autouse=True)
def _batch_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(_KEY_ENV, "batch-secret-key")


def test_batch_create_poll_stream_and_cancel_use_pinned_http_contract() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.method == "POST":
            return httpx.Response(
                200, json={"id": "msgbatch_1", "processing_status": "in_progress"}
            )
        if request.method == "GET" and request.url.path.endswith("/results"):
            body = "\n".join(
                [
                    json.dumps(
                        {
                            "custom_id": "row_b",
                            "result": {"type": "errored", "error": {"message": "secret"}},
                        }
                    ),
                    json.dumps(
                        {
                            "custom_id": "row_a",
                            "result": {"type": "succeeded", "message": _success_message("ok")},
                        }
                    ),
                ]
            )
            return httpx.Response(200, text=body)
        if request.method == "GET":
            return httpx.Response(200, json={"processing_status": "ended"})
        return httpx.Response(200, json={"processing_status": "canceled"})

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    handle = adapter.submit_batch([("row_a", _request()), ("row_b", _request("second"))])
    assert handle.batch_id == "msgbatch_1"
    assert adapter.retrieve_batch_status(handle.batch_id) == AiBatchStatus("msgbatch_1", "ended")

    results = list(adapter.stream_batch_results(handle.batch_id))
    assert [result.custom_id for result in results] == ["row_b", "row_a"]
    assert results[0].outcome == AiOutcome("delivery_unknown", error_category="batch_errored")
    assert results[1].outcome.kind == "success"
    assert results[1].outcome.output == {"label": "ok"}
    assert adapter.cancel_batch(handle.batch_id) == AiBatchStatus("msgbatch_1", "canceled")

    create = seen[0]
    assert create.url.path == "/v1/messages/batches"
    assert create.headers["anthropic-version"] == "2026-10-21"
    assert create.headers["x-api-key"] == "batch-secret-key"
    assert "batch-secret-key" not in str(create.url)
    payload = json.loads(create.content)
    assert [item["custom_id"] for item in payload["requests"]] == ["row_a", "row_b"]
    assert payload["requests"][0]["params"]["max_tokens"] == 12
    assert payload["requests"][0]["params"]["output_config"]["format"]["type"] == "json_schema"


@pytest.mark.parametrize(
    ("lines", "message"),
    [
        (
            [
                {
                    "custom_id": "row_a",
                    "result": {"type": "succeeded", "message": _success_message("a")},
                },
                {
                    "custom_id": "row_a",
                    "result": {"type": "succeeded", "message": _success_message("a")},
                },
            ],
            "duplicate custom_id",
        ),
        (
            [{"custom_id": "unknown", "result": {"type": "canceled"}}],
            "unknown custom_id",
        ),
        (
            [{"custom_id": "row_a", "result": {"type": "canceled"}}],
            "missing one or more custom_id",
        ),
    ],
)
def test_batch_results_reject_duplicate_unknown_and_missing_ids(
    lines: list[dict[str, Any]], message: str
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json={"id": "msgbatch_ids"})
        return httpx.Response(200, text="\n".join(json.dumps(line) for line in lines))

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    adapter.submit_batch([("row_a", _request()), ("row_b", _request())])
    with pytest.raises(ValueError, match=message):
        list(adapter.stream_batch_results("msgbatch_ids"))


@pytest.mark.parametrize("result_type", ["expired", "canceled"])
def test_batch_terminal_non_success_results_are_delivery_unknown(result_type: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json={"id": "msgbatch_terminal"})
        return httpx.Response(
            200,
            text=json.dumps({"custom_id": "row_a", "result": {"type": result_type}}),
        )

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    adapter.submit_batch([("row_a", _request())])
    outcome = next(adapter.stream_batch_results("msgbatch_terminal")).outcome
    assert outcome.kind == "delivery_unknown"
    assert outcome.error_category == f"batch_{result_type}"


def test_batch_creation_ambiguity_is_reported_once_and_never_retried() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ReadError("prompt output batch-secret-key")

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError, match="delivery_unknown") as error:
        adapter.submit_batch([("row_a", _request("private prompt"))])
    assert calls == 1
    assert error.value.request_sent is True
    assert "private prompt" not in str(error.value)
    assert "batch-secret-key" not in str(error.value)


def test_batch_pre_send_failure_is_retryable_but_adapter_does_not_retry() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError("private prompt batch-secret-key")

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError, match="retryable") as error:
        adapter.submit_batch([("row_a", _request())])
    assert calls == 1
    assert error.value.request_sent is False


def test_batch_request_count_and_body_bounds_fail_before_transport() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500)

    transport = httpx.MockTransport(handler)
    with pytest.raises(ValueError, match="request count"):
        AnthropicAdapter(transport=transport, max_requests=1).submit_batch(
            [("row_a", _request()), ("row_b", _request())]
        )
    with pytest.raises(ValueError, match="byte bound"):
        AnthropicAdapter(transport=transport, max_body_bytes=100).submit_batch(
            [("row_a", _request("x" * 1000))]
        )
    assert calls == 0


def test_batch_http_errors_never_copy_provider_body_into_errors() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            500,
            text="private prompt model output batch-secret-key",
            request=request,
        )

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        adapter.submit_batch([("row_a", _request("private prompt"))])
    assert error.value.error_code == "delivery_unknown"
    assert "private prompt" not in str(error.value)
    assert "model output" not in str(error.value)
    assert "batch-secret-key" not in str(error.value)
