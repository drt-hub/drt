"""MockTransport contract tests for Anthropic Message Batches."""

from __future__ import annotations

import json
import tempfile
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
from drt.state.ai_batch import (
    AiBatchManifestEntry,
    AiBatchRecord,
    LocalAiBatchStore,
    make_custom_id,
)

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
        "id": "msg_123",
        "model": "claude-served",
        "stop_reason": "end_turn",
        "content": [{"type": "text", "text": json.dumps({"label": label})}],
        "usage": {"input_tokens": 4, "output_tokens": 2},
    }


def test_batch_success_preserves_provider_reported_model_and_id() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/batches"):
            return httpx.Response(200, json={"id": "msgbatch_model"})
        if request.url.path.endswith("/msgbatch_model"):
            return httpx.Response(200, json={"processing_status": "ended"})
        return httpx.Response(
            200,
            content=(
                json.dumps(
                    {
                        "custom_id": "row_a",
                        "result": {"type": "succeeded", "message": _success_message("ok")},
                    }
                ).encode()
                + b"\n"
            ),
        )

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    adapter.submit_batch([("row_a", _request())])
    result = next(adapter.stream_batch_results("msgbatch_model", {"row_a"}, _SCHEMA))
    assert result.outcome.response_model == "claude-served"
    assert result.outcome.response_id == "msg_123"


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


def test_batch_uses_the_sdk_base_url_environment_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    endpoint = "https://batch-loopback.example.test"
    monkeypatch.setenv("ANTHROPIC_BASE_URL", endpoint)
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            200,
            json={"id": "msgbatch_1", "processing_status": "in_progress"},
            request=request,
        )

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    adapter.submit_batch([("row_a", _request())])

    assert seen[0].url == f"{endpoint}/v1/messages/batches"


def test_batch_rejects_non_loopback_http_override_before_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ANTHROPIC_BASE_URL", "http://anthropic.example.test")
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"id": "msgbatch_1"}, request=request)

    # Constructing is fine (realtime uses the SDK); any batch request is refused.
    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)

    with pytest.raises(ValueError, match="https.*loopback"):
        adapter.retrieve_batch_status("msgbatch_1")

    assert seen == []


@pytest.fixture(autouse=True)
def _batch_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(_KEY_ENV, "batch-secret-key")


def test_batch_create_poll_stream_and_cancel_use_pinned_http_contract() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.method == "POST" and request.url.path.endswith("/cancel"):
            return httpx.Response(200, json={"processing_status": "canceled"})
        if request.method == "POST":
            return httpx.Response(
                200, json={"id": "msgbatch_1", "processing_status": "in_progress"}
            )
        if request.method == "GET" and request.url.path.endswith("/results"):
            body = "\n".join(
                [
                    "",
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
        raise AssertionError(f"unexpected request: {request.method} {request.url}")

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    handle = adapter.submit_batch([("row_a", _request()), ("row_b", _request("second"))])
    assert handle.batch_id == "msgbatch_1"
    assert adapter.retrieve_batch_status(handle.batch_id) == AiBatchStatus("msgbatch_1", "ended")

    results = list(
        adapter.stream_batch_results(
            handle.batch_id,
            {"row_a", "row_b"},
            _SCHEMA,
        )
    )
    assert [result.custom_id for result in results] == ["row_b", "row_a"]
    assert results[0].outcome == AiOutcome("delivery_unknown", error_category="batch_errored")
    assert results[1].outcome.kind == "success"
    assert results[1].outcome.output == {"label": "ok"}
    assert adapter.cancel_batch(handle.batch_id) == AiBatchStatus("msgbatch_1", "canceled")

    assert [(request.method, request.url.path) for request in seen] == [
        ("POST", "/v1/messages/batches"),
        ("GET", "/v1/messages/batches/msgbatch_1"),
        ("GET", "/v1/messages/batches/msgbatch_1/results"),
        ("POST", "/v1/messages/batches/msgbatch_1/cancel"),
    ]

    create = seen[0]
    assert create.url.path == "/v1/messages/batches"
    assert create.headers["anthropic-version"] == "2026-10-21"
    assert create.headers["x-api-key"] == "batch-secret-key"
    assert create.headers["accept-encoding"] == "identity"
    assert "batch-secret-key" not in str(create.url)
    payload = json.loads(create.content)
    assert [item["custom_id"] for item in payload["requests"]] == ["row_a", "row_b"]
    assert payload["requests"][0]["params"]["max_tokens"] == 12
    assert payload["requests"][0]["params"]["output_config"]["format"]["type"] == "json_schema"


def test_batch_fresh_custom_api_key_env_covers_submit_status_results_and_cancel() -> None:
    seen_keys: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_keys.append(request.headers["x-api-key"])
        if request.method == "POST" and request.url.path.endswith("/cancel"):
            return httpx.Response(200, json={"processing_status": "canceled"})
        if request.method == "POST":
            return httpx.Response(200, json={"id": "msgbatch_custom_env"})
        if request.url.path.endswith("/results"):
            return httpx.Response(
                200,
                text=json.dumps(
                    {
                        "custom_id": "row_a",
                        "result": {
                            "type": "succeeded",
                            "message": _success_message("custom-env"),
                        },
                    }
                ),
            )
        return httpx.Response(200, json={"processing_status": "ended"})

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    handle = adapter.submit_batch([("row_a", _request())])
    assert adapter.retrieve_batch_status(handle.batch_id).status == "ended"
    assert next(
        adapter.stream_batch_results(handle.batch_id, {"row_a"}, _SCHEMA)
    ).outcome.output == {"label": "custom-env"}
    assert adapter.cancel_batch(handle.batch_id).status == "canceled"
    assert seen_keys == ["batch-secret-key"] * 4


def test_batch_submit_rejects_request_api_key_env_mismatch_before_transport() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"id": "unexpected"})

    mismatched = AiRequest("claude-test", "prompt", _SCHEMA, api_key_env="OTHER_ANTHROPIC_KEY")
    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(ValueError, match="adapter's API-key environment"):
        adapter.submit_batch([("row_a", mismatched)])
    assert calls == 0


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
        ([{"result": {"type": "canceled"}}], "missing custom_id"),
        ([{"custom_id": "row_a", "result": {}}], "no safe result type"),
        (["not an object"], "entry is invalid"),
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
    with pytest.raises(AiProviderError, match=message) as error:
        list(adapter.stream_batch_results("msgbatch_ids", {"row_a", "row_b"}, _SCHEMA))
    assert error.value.request_sent is True
    assert error.value.error_code == "invalid_response"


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
    outcome = next(adapter.stream_batch_results("msgbatch_terminal", {"row_a"}, _SCHEMA)).outcome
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
        AnthropicAdapter(
            transport=transport, api_key_env=_KEY_ENV, max_body_bytes=100
        ).submit_batch([("row_a", _request("x" * 1000))])
    assert calls == 0


def test_batch_submit_checks_the_cumulative_body_bound_after_each_request() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"id": "unexpected"})

    adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV, max_body_bytes=500
    )
    with pytest.raises(ValueError, match="byte bound"):
        adapter.submit_batch([("row_a", _request("x")), ("row_b", _request("x"))])
    assert calls == 0


@pytest.mark.parametrize("operation", ["creation", "status", "cancellation"])
@pytest.mark.parametrize("status", [200, 400, 429, 500])
def test_batch_metadata_response_body_cap_applies_to_success_and_error(
    operation: str, status: int
) -> None:
    body = b"private provider body " + b"x" * (1024 * 1024)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, content=body, headers={"Retry-After": "7"}, request=request)

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        if operation == "creation":
            adapter.submit_batch([("row_a", _request())])
        elif operation == "status":
            adapter.retrieve_batch_status("msgbatch_cap")
        else:
            adapter.cancel_batch("msgbatch_cap")
    # Only a 200 is subject to the cap; an error keeps the category of its status.
    creation = {200: "delivery_unknown", 400: "fatal", 429: "retryable", 500: "delivery_unknown"}
    status_read = {200: "invalid_response", 400: "fatal", 429: "retryable", 500: "retryable"}
    cancellation = {**status_read, 429: "fatal"}
    expected = {"creation": creation, "status": status_read, "cancellation": cancellation}
    assert error.value.error_code == expected[operation][status]
    assert error.value.retry_after_seconds == (None if status == 200 else 7.0)
    assert error.value.request_sent is True
    assert "private provider body" not in str(error.value)


def test_batch_result_contract_rejects_more_than_100000_custom_ids() -> None:
    custom_ids = [f"row_{index}" for index in range(100_001)]
    adapter = AnthropicAdapter(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, request=request)),
        api_key_env=_KEY_ENV,
    )
    with pytest.raises(ValueError, match="maximum request count"):
        list(adapter.stream_batch_results("msgbatch_too_many", custom_ids, _SCHEMA))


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


def test_batch_results_can_be_read_by_a_fresh_adapter_from_the_persisted_manifest() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json={"id": "msgbatch_fresh"})
        return httpx.Response(
            200,
            text=json.dumps(
                {
                    "custom_id": "row_a",
                    "result": {"type": "succeeded", "message": _success_message("fresh")},
                }
            ),
        )

    transport = httpx.MockTransport(handler)
    submitter = AnthropicAdapter(transport=transport, api_key_env=_KEY_ENV)
    submitter.submit_batch([("row_a", _request())])

    reader = AnthropicAdapter(transport=transport, api_key_env=_KEY_ENV)
    results = list(reader.stream_batch_results("msgbatch_fresh", {"row_a"}, _SCHEMA))
    assert results[0].outcome.output == {"label": "fresh"}


def test_batch_results_use_reloaded_local_sidecar_keys_and_config_schema(tmp_path: Any) -> None:
    custom_id = make_custom_id("run-1", 0, "sidecar-secret")
    record = AiBatchRecord(
        sync_name="enrich",
        run_id="run-1",
        config_fingerprint="fp-1",
        state="prepared",
        created_at="2026-12-20T00:00:00+00:00",
        expires_at="2026-12-23T00:00:00+00:00",
        custom_id_manifest={
            custom_id: AiBatchManifestEntry(
                custom_id=custom_id,
                post_mask_row={"customer_id": "a" * 64},
                cursor=None,
                identity_hash="sha256:" + "b" * 64,
            )
        },
        custom_id_secret="sidecar-secret",
    )
    LocalAiBatchStore(tmp_path).create_prepared(record)
    reloaded = LocalAiBatchStore(tmp_path).get("enrich", config_fingerprint="fp-1")
    assert reloaded is not None

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text=json.dumps(
                {
                    "custom_id": custom_id,
                    "result": {
                        "type": "succeeded",
                        "message": _success_message("not-an-integer"),
                    },
                }
            ),
            request=request,
        )

    # The schema comes from the validated config, while the IDs come from the
    # reloaded durable sidecar rather than an adapter-local cache.
    results = list(
        AnthropicAdapter(
            transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV
        ).stream_batch_results("msgbatch_reloaded", reloaded.custom_id_manifest.keys(), _SCHEMA)
    )
    assert results[0].custom_id == custom_id
    assert results[0].outcome.kind == "success"


def test_batch_result_that_violates_the_config_schema_is_invalid_output(tmp_path: Any) -> None:
    custom_id = make_custom_id("run-1", 0, "sidecar-secret")
    record = AiBatchRecord(
        sync_name="enrich",
        run_id="run-1",
        config_fingerprint="fp-1",
        state="prepared",
        created_at="2026-12-20T00:00:00+00:00",
        expires_at="2026-12-23T00:00:00+00:00",
        custom_id_manifest={
            custom_id: AiBatchManifestEntry(
                custom_id, {"customer_id": "a" * 64}, None, "sha256:" + "b" * 64
            )
        },
        custom_id_secret="sidecar-secret",
    )
    LocalAiBatchStore(tmp_path).create_prepared(record)
    reloaded = LocalAiBatchStore(tmp_path).get("enrich", config_fingerprint="fp-1")
    assert reloaded is not None

    invalid_schema_message = _success_message("valid string")
    invalid_schema_message["content"] = [{"type": "text", "text": json.dumps({"label": 42})}]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text=json.dumps(
                {
                    "custom_id": custom_id,
                    "result": {"type": "succeeded", "message": invalid_schema_message},
                }
            ),
            request=request,
        )

    result = next(
        AnthropicAdapter(
            transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV
        ).stream_batch_results(
            "msgbatch_invalid_output", reloaded.custom_id_manifest.keys(), _SCHEMA
        )
    )
    assert result.outcome.kind == "invalid_output"
    assert result.outcome.error_category == "invalid_output"


@pytest.mark.parametrize(
    ("status", "category"),
    [
        (400, "fatal"),
        (401, "fatal"),
        (403, "fatal"),
        (404, "fatal"),
        (413, "fatal"),
        (408, "delivery_unknown"),
        (429, "retryable"),
        (500, "delivery_unknown"),
        (529, "delivery_unknown"),
    ],
)
def test_batch_creation_fault_matrix(status: int, category: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, request=request)

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        adapter.submit_batch([("row_a", _request())])
    assert error.value.error_code == category
    assert error.value.request_sent is True


@pytest.mark.parametrize(
    ("transport_error", "category", "request_sent"),
    [
        (httpx.ConnectError("connect failed"), "retryable", False),
        (httpx.ReadError("connection reset"), "delivery_unknown", True),
        (httpx.ReadTimeout("read timed out"), "delivery_unknown", True),
    ],
)
def test_batch_creation_transport_fault_matrix(
    transport_error: httpx.HTTPError, category: str, request_sent: bool
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise transport_error

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        adapter.submit_batch([("row_a", _request())])
    assert error.value.error_code == category
    assert error.value.request_sent is request_sent


@pytest.mark.parametrize("operation", ["status", "results", "cancel"])
@pytest.mark.parametrize(
    "transport_error", [httpx.ConnectError("connect"), httpx.ReadError("read")]
)
def test_non_creation_transport_faults_are_retryable(
    operation: str, transport_error: httpx.HTTPError
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise transport_error

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        if operation == "status":
            adapter.retrieve_batch_status("msgbatch_fault")
        elif operation == "results":
            list(adapter.stream_batch_results("msgbatch_fault", {"row_a"}, _SCHEMA))
        else:
            adapter.cancel_batch("msgbatch_fault")
    assert error.value.error_code == "retryable"


@pytest.mark.parametrize("operation", ["status", "results"])
@pytest.mark.parametrize(
    ("status", "category"),
    [(408, "retryable"), (429, "retryable"), (500, "retryable"), (529, "retryable")],
)
def test_status_and_results_http_faults_are_retryable(
    operation: str, status: int, category: str
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, request=request)

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        if operation == "status":
            adapter.retrieve_batch_status("msgbatch_fault")
        else:
            list(adapter.stream_batch_results("msgbatch_fault", {"row_a"}, _SCHEMA))
    assert error.value.error_code == category


@pytest.mark.parametrize("operation", ["status", "results"])
@pytest.mark.parametrize("status", [400, 401, 403, 404, 413])
def test_status_and_results_client_faults_are_fatal(operation: str, status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, request=request)

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        if operation == "status":
            adapter.retrieve_batch_status("msgbatch_fault")
        else:
            list(adapter.stream_batch_results("msgbatch_fault", {"row_a"}, _SCHEMA))
    assert error.value.error_code == "fatal"


@pytest.mark.parametrize("status", [408, 429, 400, 401, 403, 404])
def test_cancel_faults_are_fatal_except_server_errors(status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, request=request)

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        adapter.cancel_batch("msgbatch_fault")
    assert error.value.error_code == "fatal"


@pytest.mark.parametrize("status", [500, 529])
def test_cancel_server_faults_are_retryable(status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, request=request)

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        adapter.cancel_batch("msgbatch_fault")
    assert error.value.error_code == "retryable"


def test_batch_results_total_byte_limit_yields_nothing_and_leaves_no_file(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["accept-encoding"] == "identity"
        return httpx.Response(200, content=b"x" * 11, request=request)

    adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV, max_result_bytes=10
    )
    with pytest.raises(AiProviderError, match="total byte limit; no results were yielded") as error:
        list(adapter.stream_batch_results("msgbatch_total_bound", {"row_a"}, _SCHEMA))
    assert error.value.request_sent is True
    assert error.value.error_code == "invalid_response"
    assert list(tmp_path.iterdir()) == []


def test_batch_result_limit_is_positive_and_cannot_exceed_the_default() -> None:
    with pytest.raises(ValueError, match="max_result_bytes"):
        AnthropicAdapter(max_result_bytes=0)
    with pytest.raises(ValueError, match="max_result_bytes"):
        AnthropicAdapter(max_result_bytes=257 * 1024 * 1024)


def test_non_http_batch_transport_failure_is_retryable_for_reads() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise RuntimeError("private provider detail")

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        adapter.retrieve_batch_status("msgbatch_runtime_failure")
    assert error.value.error_code == "retryable"


class _ChunkedStream(httpx.SyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks

    def __iter__(self) -> Any:
        yield from self._chunks

    def close(self) -> None:
        return None


def test_batch_results_spool_until_complete_and_cleanup_on_malformed_stream(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    valid = json.dumps(
        {
            "custom_id": "row_a",
            "result": {"type": "succeeded", "message": _success_message("a")},
        }
    ).encode()
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            stream = _ChunkedStream([valid[:20], valid[20:] + b"\n", b"not-json"])
        else:
            stream = _ChunkedStream([valid])
        return httpx.Response(200, stream=stream, request=request)

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError, match="invalid JSONL") as error:
        next(adapter.stream_batch_results("msgbatch_spool", {"row_a"}, _SCHEMA))
    assert error.value.request_sent is True
    assert error.value.error_code == "invalid_response"
    assert list(tmp_path.iterdir()) == []

    results = list(adapter.stream_batch_results("msgbatch_spool", {"row_a"}, _SCHEMA))
    assert results[0].custom_id == "row_a"
    assert list(tmp_path.iterdir()) == []


def test_batch_result_spool_is_anonymous_and_result_lines_are_bounded(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"x" * 65 + b"\n", request=request)

    adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV, max_body_bytes=64
    )
    with pytest.raises(AiProviderError, match="line exceeds") as error:
        list(adapter.stream_batch_results("msgbatch_bound", {"row_a"}, _SCHEMA))
    assert error.value.request_sent is True
    assert error.value.error_code == "invalid_response"
    assert list(tmp_path.iterdir()) == []


def test_batch_results_http_error_is_retryable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, request=request)

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        list(adapter.stream_batch_results("msgbatch_http_error", {"row_a"}, _SCHEMA))
    assert error.value.error_code == "retryable"


def test_batch_results_unknown_result_type_is_delivery_unknown() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text=json.dumps({"custom_id": "row_a", "result": {"type": "new_type"}}),
            request=request,
        )

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    result = next(adapter.stream_batch_results("msgbatch_unknown", {"row_a"}, _SCHEMA))
    assert result.outcome == AiOutcome("delivery_unknown", error_category="batch_unknown_result")


def test_batch_results_stream_transport_error_is_retryable() -> None:
    class FailingStream(httpx.SyncByteStream):
        def __iter__(self) -> Any:
            raise httpx.ReadTimeout("read timed out")
            yield b"unreachable"

        def close(self) -> None:
            return None

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=FailingStream(), request=request)

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError) as error:
        list(adapter.stream_batch_results("msgbatch_stream_error", {"row_a"}, _SCHEMA))
    assert error.value.error_code == "retryable"


@pytest.mark.parametrize(
    ("custom_ids", "schema", "message"),
    [
        (set(), _SCHEMA, "non-empty custom-id manifest"),
        ({"bad id"}, _SCHEMA, "invalid custom_id"),
        (["row_a", "row_a"], _SCHEMA, "duplicate custom_id"),
        ({"row_a"}, [], "one output schema"),
        ({"row_a"}, {"type": "not-a-schema"}, "valid output schema"),
    ],
)
def test_batch_results_reject_invalid_result_contract(
    custom_ids: Any, schema: Any, message: str
) -> None:
    adapter = AnthropicAdapter(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, request=request)),
        api_key_env=_KEY_ENV,
    )
    with pytest.raises(ValueError, match=message):
        list(adapter.stream_batch_results("msgbatch_manifest", custom_ids, schema))


@pytest.mark.parametrize("line", [b"\xff\n", b"\xff"])
def test_batch_results_reject_invalid_utf8(line: bytes) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=line, request=request)

    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)
    with pytest.raises(AiProviderError, match="invalid UTF-8") as error:
        list(adapter.stream_batch_results("msgbatch_utf8", {"row_a"}, _SCHEMA))
    assert error.value.request_sent is True
    assert error.value.error_code == "invalid_response"


def test_batch_lifecycle_over_real_http_with_gzip(monkeypatch: pytest.MonkeyPatch) -> None:
    """A mock transport hides framing: real responses are compressed, and the
    request must carry its length. Model output may also hold a lone surrogate."""
    import gzip
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    seen: list[tuple[str, str, str | None, str | None]] = []
    message = {
        "content": [{"type": "text", "text": json.dumps({"label": "\ud800"})}],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }
    line = {"custom_id": "row-1", "result": {"type": "succeeded", "message": message}}

    class Handler(BaseHTTPRequestHandler):
        def _reply(self) -> None:
            length = self.headers.get("Content-Length")
            seen.append((self.command, self.path, length, self.headers.get("Transfer-Encoding")))
            if length is not None:
                self.rfile.read(int(length))
            body = {"id": "msgbatch_1", "processing_status": "ended"}
            payload = line if self.path.endswith("/results") else body
            data = gzip.compress(json.dumps(payload).encode())
            self.send_response(200)
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = _reply

        def log_message(self, *args: Any) -> None:
            pass

    try:
        server = HTTPServer(("127.0.0.1", 0), Handler)
    except PermissionError:
        pytest.skip("the test environment does not permit local sockets")
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv(_KEY_ENV, "test-key")
    try:
        adapter = AnthropicAdapter(
            api_key_env=_KEY_ENV, base_url=f"http://127.0.0.1:{server.server_port}"
        )
        handle = adapter.submit_batch([("row-1", _request())])
        assert handle.batch_id == "msgbatch_1"
        assert adapter.retrieve_batch_status(handle.batch_id).status == "ended"
        results = list(adapter.stream_batch_results(handle.batch_id, ["row-1"], _SCHEMA))
    finally:
        server.shutdown()
        server.server_close()

    assert [result.outcome.output for result in results] == [{"label": "\ud800"}]
    method, _path, length, transfer_encoding = seen[0]
    assert method == "POST"
    assert length is not None and int(length) > 0
    assert transfer_encoding is None


def test_batch_submit_rejects_mixed_output_schemas_before_transport() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        pytest.fail("a mixed-schema batch must not reach the provider")

    other = AiRequest("claude-test", "prompt", {"type": "object"}, api_key_env=_KEY_ENV)
    adapter = AnthropicAdapter(transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV)

    with pytest.raises(ValueError, match="one output schema"):
        adapter.submit_batch([("row_a", _request()), ("row_b", other)])


def test_batch_factory_binds_a_configured_api_key_env_for_resume() -> None:
    config = AiConfig.model_validate(
        {
            "provider": "anthropic",
            "mode": "batch",
            "model": "claude-test",
            "prompt": "classify {{ row.id }}",
            "output_schema": _SCHEMA,
            "auth": {"api_key_env": _KEY_ENV},
            "batch": {"max_requests": 7},
        }
    )
    adapter = get_ai_client(config)

    assert isinstance(adapter, AnthropicAdapter)
    assert adapter.api_key_env == _KEY_ENV
