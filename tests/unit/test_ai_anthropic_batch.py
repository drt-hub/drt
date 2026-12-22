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
    with pytest.raises(ValueError, match=message):
        list(adapter.stream_batch_results("msgbatch_ids", {"row_a", "row_b"}, _SCHEMA))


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
        (429, "delivery_unknown"),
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
        return httpx.Response(200, content=b"x" * 11, request=request)

    adapter = AnthropicAdapter(
        transport=httpx.MockTransport(handler), api_key_env=_KEY_ENV, max_result_bytes=10
    )
    with pytest.raises(ValueError, match="total byte limit; no results were yielded"):
        list(adapter.stream_batch_results("msgbatch_total_bound", {"row_a"}, _SCHEMA))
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
    with pytest.raises(ValueError, match="invalid JSONL"):
        next(adapter.stream_batch_results("msgbatch_spool", {"row_a"}, _SCHEMA))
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
    with pytest.raises(ValueError, match="line exceeds"):
        list(adapter.stream_batch_results("msgbatch_bound", {"row_a"}, _SCHEMA))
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
    with pytest.raises(ValueError, match="invalid UTF-8"):
        list(adapter.stream_batch_results("msgbatch_utf8", {"row_a"}, _SCHEMA))
