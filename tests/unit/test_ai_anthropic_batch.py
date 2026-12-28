"""Offline contract tests for the Anthropic Message Batches adapter.

The adapter assumptions verified here are deliberately limited to the
documented request envelope, status field, result JSONL envelope and result
types.  SDK namespace stability, create idempotency, resumable byte offsets,
and provider-side transactionality remain unverified and are not simulated.
"""

from __future__ import annotations

import json
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, cast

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
from drt.ai.providers.anthropic import partition_batch_requests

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
        api_key_env="TEST_ANTHROPIC_KEY",
        max_output_tokens=12,
    )


def _success_message(label: str) -> dict[str, Any]:
    return {
        "stop_reason": "end_turn",
        "content": [{"type": "text", "text": json.dumps({"label": label})}],
        "usage": {"input_tokens": 4, "output_tokens": 2},
    }


class _FakeBatches:
    def __init__(self) -> None:
        self.created: list[list[dict[str, Any]]] = []
        self.create_response: Any = SimpleNamespace(
            id="msgbatch_1", processing_status="in_progress"
        )
        self.retrieve_response: Any = SimpleNamespace(id="msgbatch_1", processing_status="ended")
        self.results_value: Any | None = None
        self.result_lines: list[bytes | str] = [
            json.dumps(
                {
                    "custom_id": "row_b",
                    "result": {"type": "errored", "error": {"message": "secret"}},
                }
            ).encode(),
            b"\n",
            json.dumps(
                {
                    "custom_id": "row_a",
                    "result": {"type": "succeeded", "message": _success_message("ok")},
                }
            ).encode(),
        ]

    def create(self, *, requests: list[dict[str, Any]]) -> Any:
        self.created.append(requests)
        return self.create_response

    def retrieve(self, batch_id: str) -> Any:
        assert batch_id == "msgbatch_1"
        return self.retrieve_response

    def results(self, batch_id: str) -> Any:
        assert batch_id == "msgbatch_1"
        return self.results_value if self.results_value is not None else self.result_lines


def _adapter(fake: _FakeBatches) -> AnthropicAdapter:
    return AnthropicAdapter(client=SimpleNamespace(messages=SimpleNamespace(batches=fake)))


def test_batch_create_retrieve_and_stream_results_use_fakeable_client() -> None:
    fake = _FakeBatches()
    adapter = _adapter(fake)

    handle = adapter.submit_batch([("row_a", _request()), ("row_b", _request("second"))])
    assert handle.batch_id == "msgbatch_1"
    restarted = _adapter(fake)
    assert restarted.retrieve_batch_status(
        handle.batch_id, api_key_env="TEST_ANTHROPIC_KEY"
    ) == AiBatchStatus("msgbatch_1", "ended")

    results = list(
        restarted.stream_batch_results(
            handle.batch_id,
            output_schema=_SCHEMA,
            expected_custom_ids=["row_a", "row_b"],
            api_key_env="TEST_ANTHROPIC_KEY",
        )
    )
    assert [result.custom_id for result in results] == ["row_b", "row_a"]
    assert results[0].outcome == AiOutcome("delivery_unknown", error_category="batch_errored")
    assert results[1].outcome.output == {"label": "ok"}
    assert fake.created[0][0]["params"]["max_tokens"] == 12
    assert fake.created[0][0]["params"]["output_config"]["format"]["type"] == "json_schema"


def test_partitioning_respects_count_and_serialized_utf8_body_size() -> None:
    requests = [(f"row_{index}", _request("x" * index)) for index in range(3)]
    partitions = partition_batch_requests(requests, max_requests=2, max_body_bytes=1000)
    assert [[custom_id for custom_id, _ in part] for part in partitions] == [
        ["row_0", "row_1"],
        ["row_2"],
    ]
    assert partition_batch_requests([], max_requests=2, max_body_bytes=1000) == []


def test_partitioning_rejects_one_request_that_cannot_fit() -> None:
    with pytest.raises(ValueError, match="single request"):
        partition_batch_requests([("row_a", _request("x" * 1000))], max_body_bytes=100)


@pytest.mark.parametrize(
    ("lines", "message"),
    [
        (
            [
                {"custom_id": "row_a", "result": {"type": "canceled"}},
                {"custom_id": "row_a", "result": {"type": "canceled"}},
            ],
            "duplicate custom_id",
        ),
        ([{"custom_id": "unknown", "result": {"type": "canceled"}}], "unknown custom_id"),
        ([{"custom_id": "row_a", "result": {"type": "canceled"}}], "missing one or more"),
    ],
)
def test_batch_results_reject_duplicate_unknown_and_missing_ids(
    lines: list[dict[str, Any]], message: str
) -> None:
    fake = _FakeBatches()
    fake.result_lines = [json.dumps(line) for line in lines]
    adapter = _adapter(fake)
    adapter.submit_batch([("row_a", _request()), ("row_b", _request())])
    with pytest.raises(ValueError, match=message):
        list(
            adapter.stream_batch_results(
                "msgbatch_1",
                output_schema=_SCHEMA,
                expected_custom_ids=["row_a", "row_b"],
                api_key_env="TEST_ANTHROPIC_KEY",
            )
        )


def test_truncated_batch_results_yield_nothing_before_missing_id_error() -> None:
    fake = _FakeBatches()
    fake.result_lines = [json.dumps({"custom_id": "row_a", "result": {"type": "canceled"}})]
    adapter = _adapter(fake)

    results: list[Any] = []
    with pytest.raises(ValueError, match="missing one or more"):
        for result in adapter.stream_batch_results(
            "msgbatch_1",
            output_schema=_SCHEMA,
            expected_custom_ids=["row_a", "row_b"],
            api_key_env="TEST_ANTHROPIC_KEY",
        ):
            results.append(result)
    assert results == []


def test_batch_create_failure_is_safe_and_never_retried() -> None:
    calls = 0

    class _FailingBatches(_FakeBatches):
        def create(self, *, requests: list[dict[str, Any]]) -> Any:
            nonlocal calls
            calls += 1
            raise RuntimeError("private prompt and provider response")

    adapter = _adapter(_FailingBatches())
    with pytest.raises(AiProviderError, match="delivery_unknown") as error:
        adapter.submit_batch([("row_a", _request("private prompt"))])
    assert calls == 1
    assert error.value.request_sent is True
    assert "private prompt" not in str(error.value)
    assert "provider response" not in str(error.value)


def test_proven_pre_send_failure_is_retryable_but_not_retried_here() -> None:
    calls = 0

    class _FailingBatches(_FakeBatches):
        def create(self, *, requests: list[dict[str, Any]]) -> Any:
            nonlocal calls
            calls += 1
            raise httpx.ConnectError("private prompt and provider response")

    adapter = _adapter(_FailingBatches())
    with pytest.raises(AiProviderError, match="retryable") as error:
        adapter.submit_batch([("row_a", _request("private prompt"))])
    assert calls == 1
    assert error.value.request_sent is False
    assert "private prompt" not in str(error.value)


def test_sdk_client_construction_disables_sdk_retries() -> None:
    from drt.ai.providers import anthropic as provider

    class _SdkClient:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    sdk = SimpleNamespace(Anthropic=_SdkClient)
    client = provider._build_sdk_client(sdk, "test-key", "TEST_ANTHROPIC_KEY")
    assert client.kwargs == {"api_key": "test-key", "max_retries": 0}


def test_batch_rejects_mixed_output_schemas_before_creating_anything() -> None:
    fake = _FakeBatches()
    first = _request()
    second = replace(first, output_schema={"type": "object", "properties": {}})

    with pytest.raises(ValueError, match="one output schema"):
        _adapter(fake).submit_batch([("row-1", first), ("row-2", second)])

    assert fake.created == []


@pytest.mark.parametrize(
    ("max_requests", "max_body_bytes", "message"),
    [
        (0, 1000, "max_requests"),
        (100_001, 1000, "max_requests"),
        (1, 0, "max_body_bytes"),
        (1, 256 * 1024 * 1024 + 1, "max_body_bytes"),
    ],
)
def test_partition_limits_are_rejected_before_planning(
    max_requests: int, max_body_bytes: int, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        partition_batch_requests(
            [("row_a", _request())],
            max_requests=max_requests,
            max_body_bytes=max_body_bytes,
        )


def test_partitioning_uses_body_limit_and_validates_custom_ids() -> None:
    requests = [("row_a", _request()), ("row_b", _request())]
    partitions = partition_batch_requests(requests, max_requests=100, max_body_bytes=400)
    assert [[custom_id for custom_id, _ in part] for part in partitions] == [
        ["row_a"],
        ["row_b"],
    ]

    with pytest.raises(ValueError, match="custom_id"):
        partition_batch_requests([("row/a", _request())])
    with pytest.raises(ValueError, match="duplicate"):
        partition_batch_requests([("row_a", _request()), ("row_a", _request())])


def test_adapter_rejects_invalid_limits_and_unpartitioned_submission() -> None:
    with pytest.raises(ValueError, match="max_requests"):
        AnthropicAdapter(max_requests=0)
    with pytest.raises(ValueError, match="max_body_bytes"):
        AnthropicAdapter(max_body_bytes=0)

    adapter = _adapter(_FakeBatches())
    with pytest.raises(ValueError, match="at least one"):
        adapter.submit_batch([])

    limited = AnthropicAdapter(
        client=SimpleNamespace(messages=SimpleNamespace(batches=_FakeBatches())),
        max_requests=1,
    )
    with pytest.raises(ValueError, match="partitioned"):
        limited.submit_batch([("row_a", _request()), ("row_b", _request())])


def test_batch_submission_requires_one_key_environment_and_maps_invalid_ids() -> None:
    fake = _FakeBatches()
    adapter = _adapter(fake)
    with pytest.raises(ValueError, match="one API-key"):
        adapter.submit_batch(
            [("row_a", _request()), ("row_b", replace(_request(), api_key_env="OTHER_KEY"))]
        )

    for batch_id in ("", "nested/id", "nested\\id"):
        with pytest.raises(ValueError, match="batch ID"):
            adapter.retrieve_batch_status(batch_id, api_key_env="TEST_ANTHROPIC_KEY")
    with pytest.raises(ValueError, match="api_key_env"):
        adapter.retrieve_batch_status("msgbatch_1", api_key_env="")


@pytest.mark.parametrize("response", [SimpleNamespace(), SimpleNamespace(id=123), 123])
def test_batch_creation_rejects_invalid_responses(response: Any) -> None:
    fake = _FakeBatches()
    fake.create_response = response
    with pytest.raises(AiProviderError, match="delivery_unknown") as error:
        _adapter(fake).submit_batch([("row_a", _request())])
    assert error.value.request_sent is True


def test_batch_response_models_are_mapped_without_sdk_dependencies() -> None:
    class _Model:
        def model_dump(self) -> dict[str, Any]:
            return {"id": "msgbatch_model"}

    fake = _FakeBatches()
    fake.create_response = _Model()
    assert _adapter(fake).submit_batch([("row_a", _request())]).batch_id == "msgbatch_model"

    class _FallbackModel:
        def model_dump(self) -> list[str]:
            return []

        def to_dict(self) -> dict[str, Any]:
            return {"id": "msgbatch_fallback"}

    fake.create_response = _FallbackModel()
    assert _adapter(fake).submit_batch([("row_a", _request())]).batch_id == "msgbatch_fallback"

    class _BrokenModel:
        def model_dump(self) -> dict[str, Any]:
            raise RuntimeError("provider text")

    fake.create_response = _BrokenModel()
    with pytest.raises(AiProviderError, match="delivery_unknown"):
        _adapter(fake).submit_batch([("row_a", _request())])


def test_batch_api_supports_top_level_namespace_and_rejects_missing_operations() -> None:
    fake = _FakeBatches()
    adapter = AnthropicAdapter(client=SimpleNamespace(batches=fake))
    assert adapter.submit_batch([("row_a", _request())]).batch_id == "msgbatch_1"

    with pytest.raises(AiProviderError, match="retryable") as error:
        AnthropicAdapter(client=SimpleNamespace()).retrieve_batch_status(
            "msgbatch_1", api_key_env="TEST_ANTHROPIC_KEY"
        )
    assert error.value.request_sent is True


@pytest.mark.parametrize(
    "status_response", [SimpleNamespace(), SimpleNamespace(processing_status=3), 123]
)
def test_batch_status_rejects_invalid_responses(status_response: Any) -> None:
    fake = _FakeBatches()
    fake.retrieve_response = status_response
    with pytest.raises(AiProviderError, match="invalid_response"):
        _adapter(fake).retrieve_batch_status("msgbatch_1", api_key_env="TEST_ANTHROPIC_KEY")


class _ProviderFailure(Exception):
    def __init__(self, message: str, *, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.response = SimpleNamespace(headers={"retry-after": "3"})


def test_batch_status_failure_maps_safe_retry_metadata() -> None:
    class _FailingBatches(_FakeBatches):
        def retrieve(self, batch_id: str) -> Any:
            del batch_id
            raise _ProviderFailure("private provider response", status_code=503)

    with pytest.raises(AiProviderError, match="retryable") as error:
        _adapter(_FailingBatches()).retrieve_batch_status(
            "msgbatch_1", api_key_env="TEST_ANTHROPIC_KEY"
        )
    assert error.value.error_code == "retryable"
    assert error.value.status_code == 503
    assert error.value.retry_after_seconds == 3
    assert "private provider response" not in str(error.value)


def test_batch_status_connect_failure_is_retryable_without_request_sent() -> None:
    class _FailingBatches(_FakeBatches):
        def retrieve(self, batch_id: str) -> Any:
            del batch_id
            raise httpx.ConnectTimeout("private response")

    with pytest.raises(AiProviderError) as error:
        _adapter(_FailingBatches()).retrieve_batch_status(
            "msgbatch_1", api_key_env="TEST_ANTHROPIC_KEY"
        )
    assert error.value.error_code == "retryable"
    assert error.value.request_sent is False


@pytest.mark.parametrize(
    ("message", "kind", "category", "stop_reason"),
    [
        (_success_message("ok"), "success", None, "end_turn"),
        (
            {**_success_message("ignored"), "stop_reason": "refusal"},
            "refusal",
            "refusal",
            "refusal",
        ),
        (
            {**_success_message("ignored"), "stop_reason": "max_tokens"},
            "invalid_output",
            "invalid_output",
            "max_tokens",
        ),
        (
            {**_success_message("ignored"), "stop_reason": "model_context_window_exceeded"},
            "invalid_output",
            "invalid_output",
            "model_context_window_exceeded",
        ),
        (
            {**_success_message("ignored"), "stop_reason": "tool_use"},
            "invalid_output",
            "invalid_output",
            "tool_use",
        ),
        ({**_success_message("ignored"), "content": []}, "invalid_output", "invalid_output", None),
        (
            {**_success_message("ignored"), "content": [{"type": "text", "text": "not-json"}]},
            "invalid_output",
            "invalid_output",
            None,
        ),
        (
            {**_success_message("ignored"), "content": [{"type": "text", "text": '{"label": 7}'}]},
            "invalid_output",
            "invalid_output",
            None,
        ),
        ({"content": {}, "usage": None}, "invalid_output", "invalid_output", None),
        (
            {"stop_reason": "end_turn", "content": [{"type": "text", "text": "{}"}]},
            "invalid_output",
            "invalid_output",
            None,
        ),
        (
            {
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": '{"label":"ok"}'}],
                "usage": {"input_tokens": -1, "output_tokens": "bad"},
            },
            "success",
            None,
            "end_turn",
        ),
        (None, "invalid_output", "invalid_output", None),
    ],
)
def test_succeeded_batch_messages_map_to_safe_outcomes(
    message: dict[str, Any] | None, kind: str, category: str | None, stop_reason: str | None
) -> None:
    fake = _FakeBatches()
    fake.result_lines = [
        json.dumps({"custom_id": "row_a", "result": {"type": "succeeded", "message": message}})
    ]
    [result] = list(
        _adapter(fake).stream_batch_results(
            "msgbatch_1",
            output_schema=_SCHEMA,
            expected_custom_ids=["row_a"],
            api_key_env="TEST_ANTHROPIC_KEY",
        )
    )
    assert result.outcome.kind == kind
    assert result.outcome.error_category == category
    assert result.outcome.stop_reason == stop_reason
    if message is None:
        assert result.outcome.usage is None
        return
    assert result.outcome.usage is not None
    if message.get("usage") is None:
        assert result.outcome.usage.input_tokens == 0
    elif message.get("usage", {}).get("input_tokens") == -1:
        assert result.outcome.usage.input_tokens == 0
    else:
        assert result.outcome.usage.input_tokens == 4


def test_succeeded_batch_message_with_invalid_schema_is_invalid_output() -> None:
    fake = _FakeBatches()
    fake.result_lines = [
        json.dumps(
            {
                "custom_id": "row_a",
                "result": {"type": "succeeded", "message": _success_message("ok")},
            }
        )
    ]
    [result] = list(
        _adapter(fake).stream_batch_results(
            "msgbatch_1",
            output_schema={"type": 7},
            expected_custom_ids=["row_a"],
            api_key_env="TEST_ANTHROPIC_KEY",
        )
    )
    assert result.outcome.kind == "invalid_output"
    assert result.outcome.error_category == "invalid_output"


@pytest.mark.parametrize(
    ("result_type", "category"),
    [("errored", "batch_errored"), ("expired", "batch_expired"), ("canceled", "batch_canceled")],
)
def test_terminal_batch_result_types_map_to_delivery_unknown(
    result_type: str, category: str
) -> None:
    fake = _FakeBatches()
    fake.result_lines = [json.dumps({"custom_id": "row_a", "result": {"type": result_type}})]
    [result] = list(
        _adapter(fake).stream_batch_results(
            "msgbatch_1",
            output_schema=_SCHEMA,
            expected_custom_ids=["row_a"],
            api_key_env="TEST_ANTHROPIC_KEY",
        )
    )
    assert result.outcome == AiOutcome("delivery_unknown", error_category=category)


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ({"custom_id": "row_a", "result": {"type": "unknown"}}, "unsupported"),
        ({"custom_id": "row_a", "result": {}}, "no result type"),
        ({"custom_id": "row_a"}, "no result type"),
        ({"result": {"type": "canceled"}}, "missing custom_id"),
    ],
)
def test_batch_results_reject_invalid_result_envelopes(
    payload: dict[str, Any], message: str
) -> None:
    fake = _FakeBatches()
    fake.result_lines = [json.dumps(payload)]
    with pytest.raises(ValueError, match=message):
        list(
            _adapter(fake).stream_batch_results(
                "msgbatch_1",
                output_schema=_SCHEMA,
                expected_custom_ids=["row_a"],
                api_key_env="TEST_ANTHROPIC_KEY",
            )
        )


@pytest.mark.parametrize(
    "stream",
    [
        SimpleNamespace(
            iter_lines=lambda: [json.dumps({"custom_id": "row_a", "result": {"type": "canceled"}})]
        ),
        SimpleNamespace(
            iter_bytes=lambda: [
                b'{"custom_id":"row_a",',
                b'"result":{"type":"canceled"}}\n',
            ]
        ),
        json.dumps({"custom_id": "row_a", "result": {"type": "canceled"}}).encode(),
        [json.dumps({"custom_id": "row_a", "result": {"type": "canceled"}}).encode(), b"\n"],
        iter(
            [
                json.dumps({"custom_id": "row_a", "result": {"type": "canceled"}}),
                "\n",
            ]
        ),
        iter([{"custom_id": "row_a", "result": {"type": "canceled"}}]),
    ],
)
def test_batch_result_stream_shapes_are_supported(stream: Any) -> None:
    fake = _FakeBatches()
    fake.results_value = stream
    [result] = list(
        _adapter(fake).stream_batch_results(
            "msgbatch_1",
            output_schema=_SCHEMA,
            expected_custom_ids=["row_a"],
            api_key_env="TEST_ANTHROPIC_KEY",
        )
    )
    assert result.outcome.error_category == "batch_canceled"


def test_batch_result_stream_rejects_non_string_expected_ids() -> None:
    with pytest.raises(ValueError, match="expected custom IDs"):
        list(
            _adapter(_FakeBatches()).stream_batch_results(
                "msgbatch_1",
                output_schema=_SCHEMA,
                expected_custom_ids=cast(Any, ["row_a", 3]),
                api_key_env="TEST_ANTHROPIC_KEY",
            )
        )


def test_empty_batch_result_stream_is_valid_when_no_ids_are_expected() -> None:
    fake = _FakeBatches()
    fake.results_value = iter(())
    assert (
        list(
            _adapter(fake).stream_batch_results(
                "msgbatch_1",
                output_schema=_SCHEMA,
                expected_custom_ids=[],
                api_key_env="TEST_ANTHROPIC_KEY",
            )
        )
        == []
    )


@pytest.mark.parametrize(
    ("stream", "message"),
    [
        (123, "not a readable stream"),
        (SimpleNamespace(iter_lines=lambda: [bytes([255])]), "invalid UTF-8"),
        (SimpleNamespace(iter_lines=lambda: [object()]), "line is invalid"),
        (SimpleNamespace(iter_bytes=lambda: [bytes([255])]), "invalid UTF-8"),
        (SimpleNamespace(iter_bytes=lambda: [bytes([255, 10])]), "invalid UTF-8"),
        (SimpleNamespace(iter_bytes=lambda: [object()]), "invalid stream chunk"),
        (["not-json"], "invalid JSONL"),
        (["[]"], "entry is invalid"),
        ([object()], "entry is invalid"),
        (iter([b"", object()]), "invalid stream chunk"),
    ],
)
def test_batch_result_stream_rejects_malformed_streams(stream: Any, message: str) -> None:
    fake = _FakeBatches()
    fake.results_value = stream
    with pytest.raises(ValueError, match=message):
        list(
            _adapter(fake).stream_batch_results(
                "msgbatch_1",
                output_schema=_SCHEMA,
                expected_custom_ids=["row_a"],
                api_key_env="TEST_ANTHROPIC_KEY",
            )
        )


def test_batch_result_provider_failure_is_retryable_and_redacted() -> None:
    class _FailingBatches(_FakeBatches):
        def results(self, batch_id: str) -> Any:
            del batch_id
            raise _ProviderFailure("secret provider response", status_code=502)

    with pytest.raises(AiProviderError, match="retryable") as error:
        list(
            _adapter(_FailingBatches()).stream_batch_results(
                "msgbatch_1",
                output_schema=_SCHEMA,
                expected_custom_ids=["row_a"],
                api_key_env="TEST_ANTHROPIC_KEY",
            )
        )
    assert error.value.request_sent is True
    assert error.value.status_code == 502
    assert "secret provider response" not in str(error.value)


def test_batch_result_error_mapping_preserves_provider_error_and_classifies_value_error() -> None:
    class _AiErrorBatches(_FakeBatches):
        def results(self, batch_id: str) -> Any:
            del batch_id
            raise AiProviderError("safe", request_sent=True, error_code="already_safe")

    with pytest.raises(AiProviderError) as error:
        list(
            _adapter(_AiErrorBatches()).stream_batch_results(
                "msgbatch_1",
                output_schema=_SCHEMA,
                expected_custom_ids=[],
                api_key_env="TEST_ANTHROPIC_KEY",
            )
        )
    assert error.value.error_code == "already_safe"

    class _ValueErrorBatches(_FakeBatches):
        def results(self, batch_id: str) -> Any:
            del batch_id
            raise ValueError("provider response")

    with pytest.raises(AiProviderError, match="invalid_response"):
        list(
            _adapter(_ValueErrorBatches()).stream_batch_results(
                "msgbatch_1",
                output_schema=_SCHEMA,
                expected_custom_ids=[],
                api_key_env="TEST_ANTHROPIC_KEY",
            )
        )


def test_factory_applies_batch_request_limit_without_retaining_auth_state() -> None:
    from drt.config.ai import AiConfig

    config = AiConfig.model_validate(
        {
            "provider": "anthropic",
            "mode": "batch",
            "model": "claude-test",
            "prompt": "{{ row.name }}",
            "output_schema": _SCHEMA,
            "auth": {"api_key_env": "CUSTOM_ANTHROPIC_KEY"},
            "batch": {"max_requests": 17},
        }
    )
    adapter = get_ai_client(config)
    assert isinstance(adapter, AnthropicAdapter)
    assert adapter.max_requests == 17
