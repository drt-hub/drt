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
from typing import Any

import httpx
import pytest

from drt.ai import AiBatchStatus, AiOutcome, AiProviderError, AiRequest, AnthropicAdapter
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
        return SimpleNamespace(id="msgbatch_1", processing_status="in_progress")

    def retrieve(self, batch_id: str) -> Any:
        assert batch_id == "msgbatch_1"
        return SimpleNamespace(id=batch_id, processing_status="ended")

    def results(self, batch_id: str) -> Any:
        assert batch_id == "msgbatch_1"
        return self.result_lines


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
