"""Privacy and failure-isolation tests for ADR 0028 metadata-only AI spans."""

from __future__ import annotations

import builtins
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import drt.engine.sync as sync_mod
import drt.observability.ai_spans as ai_spans
from drt.ai import AiOutcome, AiProviderError, AiRequest, AiUsage, FakeAiClient
from drt.engine.sync import run_sync
from tests.unit.test_ai import _ai, _Destination, _Source, _sync
from tests.unit.test_engine import _make_profile
from tests.unit.test_engine_tracing import _RecSpan, _RecTracer

_ALLOWED = {
    "gen_ai.operation.name",
    "gen_ai.provider.name",
    "gen_ai.request.model",
    "gen_ai.response.model",
    "server.address",
    "server.port",
    "gen_ai.output.type",
    "gen_ai.request.max_tokens",
    "gen_ai.response.finish_reasons",
    "gen_ai.response.id",
    "gen_ai.usage.input_tokens",
    "gen_ai.usage.output_tokens",
    "gen_ai.usage.cache_write.input_tokens",
    "gen_ai.usage.cache_read.input_tokens",
    "error.type",
    "drt.ai.outcome",
    "drt.ai.provider",
}


def _run_with_tracer(
    monkeypatch: pytest.MonkeyPatch,
    tracer: _RecTracer,
    tmp_path: Path,
    client: FakeAiClient,
    *,
    rows: list[dict[str, Any]] | None = None,
) -> Any:
    monkeypatch.setattr(sync_mod, "get_tracer", lambda: tracer)
    monkeypatch.setattr(ai_spans, "get_tracer", lambda: tracer)
    return run_sync(
        _sync(**_ai(prompt="prompt {{ row.secret }}", key="id", skip_unchanged=True)),
        _Source(rows or [{"id": "customer-canary", "secret": "prompt-canary"}]),
        _Destination(),
        _make_profile(),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )


def test_generation_span_is_child_and_contains_only_allowlisted_metadata(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tracer = _RecTracer()
    client = FakeAiClient(
        outcome=AiOutcome(
            "success",
            output={"result": "output-canary"},
            usage=AiUsage(
                input_tokens=12,
                output_tokens=4,
                cache_write_input_tokens=2,
                cache_read_input_tokens=3,
            ),
            stop_reason="end_turn",
            response_model="claude-sonnet-test",
            response_id="msg_123",
        )
    )

    _run_with_tracer(monkeypatch, tracer, tmp_path, client)

    generation = tracer.one("chat claude-sonnet-test")
    run = tracer.one("drt.sync.run")
    assert generation.parent is run
    assert set(generation.attributes) <= _ALLOWED
    assert generation.attributes == {
        "gen_ai.operation.name": "chat",
        "gen_ai.provider.name": "anthropic",
        "gen_ai.request.model": "claude-sonnet-test",
        "server.address": "api.anthropic.com",
        "server.port": 443,
        "gen_ai.output.type": "json",
        "gen_ai.request.max_tokens": 1024,
        "drt.ai.outcome": "success",
        "gen_ai.response.finish_reasons": ["stop"],
        "gen_ai.response.model": "claude-sonnet-test",
        "gen_ai.response.id": "msg_123",
        "gen_ai.usage.input_tokens": 12,
        "gen_ai.usage.output_tokens": 4,
        "gen_ai.usage.cache_write.input_tokens": 2,
        "gen_ai.usage.cache_read.input_tokens": 3,
    }
    rendered = repr(generation.attributes)
    assert all(
        canary not in rendered for canary in ("prompt-canary", "output-canary", "customer-canary")
    )


def test_cache_hit_emits_no_generation_span(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tracer = _RecTracer()
    first = FakeAiClient(outcome=AiOutcome("success", output={"result": "safe"}))
    _run_with_tracer(monkeypatch, tracer, tmp_path, first)
    second = FakeAiClient(outcome=AiOutcome("refusal"))
    _run_with_tracer(monkeypatch, tracer, tmp_path, second)

    assert len(tracer.by_name("chat claude-sonnet-test")) == 1
    assert first.generated == 1
    assert second.generated == 0


def test_untrusted_response_metadata_is_dropped_or_normalized() -> None:
    span = _RecordingSpan()
    ai_spans.set_generation_result(
        span,
        AiOutcome(
            "success",
            stop_reason="provider injected\ncontent",
            response_model="gpt-4o\nleaked-content",
            response_id="resp/with-untrusted-content",
        ),
        provider="openai",
    )

    assert "gen_ai.response.model" not in span.attributes
    assert "gen_ai.response.id" not in span.attributes
    assert span.attributes["gen_ai.response.finish_reasons"] == ["other"]

    too_long = _RecordingSpan()
    ai_spans.set_generation_result(
        too_long,
        AiOutcome("success", response_model="m" * 129, response_id="i" * 129),
        provider="openai",
    )
    assert "gen_ai.response.model" not in too_long.attributes
    assert "gen_ai.response.id" not in too_long.attributes


def test_response_metadata_uses_the_provider_specific_safe_shapes() -> None:
    span = _RecordingSpan()
    ai_spans.set_generation_result(
        span,
        AiOutcome(
            "success",
            stop_reason="stop",
            response_model="gpt-4o@vendor/v1",
            response_id="resp:abc_123-xyz",
        ),
        provider="openai",
    )

    assert span.attributes["gen_ai.response.model"] == "gpt-4o@vendor/v1"
    assert span.attributes["gen_ai.response.id"] == "resp:abc_123-xyz"
    assert span.attributes["gen_ai.response.finish_reasons"] == ["stop"]
    assert ai_spans._finish_reason("stop", "unrecognised-provider") == "stop"


def test_openai_compatible_response_strings_are_never_recorded() -> None:
    span = _RecordingSpan()
    ai_spans.set_generation_result(
        span,
        AiOutcome(
            "invalid_output",
            output={"result": "output-canary"},
            usage=AiUsage(
                input_tokens=12,
                output_tokens=4,
                cache_write_input_tokens=2,
                cache_read_input_tokens=3,
            ),
            stop_reason="stop-canary",
            error_category="error-canary",
            response_model="model-canary",
            response_id="id-canary",
        ),
        provider="openai_compatible",
    )

    assert span.attributes == {
        "drt.ai.outcome": "invalid_output",
        "error.type": "fatal",
        "gen_ai.response.finish_reasons": ["other"],
        "gen_ai.usage.input_tokens": 12,
        "gen_ai.usage.output_tokens": 4,
        "gen_ai.usage.cache_write.input_tokens": 2,
        "gen_ai.usage.cache_read.input_tokens": 3,
    }
    assert all(
        canary not in repr(span.attributes)
        for canary in (
            "output-canary",
            "stop-canary",
            "error-canary",
            "model-canary",
            "id-canary",
        )
    )


@pytest.mark.parametrize("provider", ("anthropic", "openai", "openai_compatible", "gemini"))
@pytest.mark.parametrize(
    ("raw_reason", "expected"),
    (
        ("end_turn", "stop"),
        ("MAX_TOKENS", "length"),
        ("tool_calls", "tool_call"),
        ("SAFETY", "content_filter"),
        ("refusal", "refusal"),
        ("provider-canary", "other"),
    ),
)
def test_finish_reasons_are_mapped_to_a_fixed_enum(
    provider: str, raw_reason: str, expected: str
) -> None:
    assert ai_spans._finish_reason(raw_reason, provider) == expected


def test_openai_compatible_does_not_claim_openai_provider_identity() -> None:
    span = _RecordingSpan()
    request = AiRequest(
        model="model/test",
        prompt="prompt",
        output_schema={},
        provider="openai_compatible",
        base_url="https://llm.example.test/v1",
    )

    ai_spans._set_common_attributes(span, request)

    assert "gen_ai.provider.name" not in span.attributes
    assert span.attributes["drt.ai.provider"] == "openai_compatible"


def test_openai_provider_identity_requires_the_official_endpoint() -> None:
    official = _RecordingSpan()
    ai_spans._set_common_attributes(
        official,
        AiRequest("model", "prompt", {}, provider="openai"),
    )
    assert official.attributes["gen_ai.provider.name"] == "openai"

    custom = _RecordingSpan()
    ai_spans._set_common_attributes(
        custom,
        AiRequest("model", "prompt", {}, provider="openai", base_url="https://proxy.test/v1"),
    )
    assert "gen_ai.provider.name" not in custom.attributes


class _RaisingTracer:
    def start_as_current_span(self, *_args: object, **_kwargs: object) -> Any:
        raise RuntimeError("exporter canary")

    def start_span(self, *_args: object, **_kwargs: object) -> Any:
        raise RuntimeError("exporter canary")


class _RecordingSpan:
    def __init__(self) -> None:
        self.attributes: dict[str, Any] = {}

    def set_attribute(self, key: str, value: Any) -> None:
        self.attributes[key] = value

    def set_status(self, _status: Any) -> None:
        pass


class _RaisingStatusSpan(_RecSpan):
    def set_status(self, _status: Any, *_args: object, **_kwargs: object) -> None:
        raise RuntimeError("status exporter canary")


@contextmanager
def _raw_raising_status_span(
    tracer: _RecTracer, name: str, *_args: object, **_kwargs: object
) -> Any:
    span = _RaisingStatusSpan(name, tracer)
    tracer.spans.append(span)
    tracer._active.append(span)
    try:
        yield span
    finally:
        assert tracer._active.pop() is span
        span.ended = True


def test_span_status_failure_cannot_change_successful_ai_sync(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tracer = _RecTracer()
    monkeypatch.setattr(sync_mod, "safe_start_as_current_span", _raw_raising_status_span)
    client = FakeAiClient(outcome=AiOutcome("success", output={"result": "safe"}))

    result = _run_with_tracer(monkeypatch, tracer, tmp_path, client)

    assert result.success == 1
    assert client.generated == 1


def test_tracer_failure_cannot_change_successful_sync(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tracer = _RaisingTracer()
    monkeypatch.setattr(sync_mod, "get_tracer", lambda: tracer)
    monkeypatch.setattr(ai_spans, "get_tracer", lambda: tracer)
    client = FakeAiClient(outcome=AiOutcome("success", output={"result": "safe"}))

    result = run_sync(
        _sync(**_ai(prompt="prompt {{ row.secret }}")),
        _Source([{"id": 1, "secret": "canary"}]),
        _Destination(),
        _make_profile(),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.success == 1
    assert client.generated == 1


def test_provider_error_is_bounded_on_parent_and_child_spans(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    class _FatalClient(FakeAiClient):
        def classify_error(self, error: BaseException, *, request_sent: bool) -> str:
            del error, request_sent
            return "fatal"

        def generate(self, request: Any) -> AiOutcome:
            del request
            raise AiProviderError(
                "provider body prompt-canary output-canary key-canary",
                request_sent=True,
                status_code=401,
            )

    tracer = _RecTracer()
    with pytest.raises(AiProviderError):
        _run_with_tracer(monkeypatch, tracer, tmp_path, _FatalClient())

    generation = tracer.one("chat claude-sonnet-test")
    run = tracer.one("drt.sync.run")
    assert generation.attributes["error.type"] == "fatal"
    assert generation.attributes["drt.ai.outcome"] == "fatal"
    assert generation.exceptions == []
    assert len(run.exceptions) == 1
    assert "prompt-canary" not in str(run.exceptions[0])
    assert "output-canary" not in str(run.exceptions[0])
    assert "key-canary" not in str(run.exceptions[0])


def test_ai_span_mapping_and_bounded_error_categories(monkeypatch: pytest.MonkeyPatch) -> None:
    request = AiRequest(
        model="model/test",
        prompt="prompt-canary",
        output_schema={},
        provider="openai_compatible",
        base_url="https://llm.example.test/v1?secret=canary",
        max_output_tokens=-1,
    )
    assert ai_spans.span_name(request) == "chat model/test"
    assert ai_spans._endpoint(request) == ("llm.example.test", 443)
    assert ai_spans._endpoint(AiRequest("m", "p", {})) == (
        "api.anthropic.com",
        443,
    )
    assert ai_spans._endpoint(replace(request, base_url=None)) is None
    assert ai_spans._endpoint(replace(request, base_url="https:///missing")) is None
    assert ai_spans._endpoint(replace(request, base_url="https://[bad")) is None
    assert ai_spans._endpoint(replace(request, base_url="https://example.test:bad")) is None

    assert (
        ai_spans._exception_category(AiProviderError("x", request_sent=True, status_code=429))
        == "retryable"
    )
    assert (
        ai_spans._exception_category(AiProviderError("x", request_sent=True, status_code=400))
        == "fatal"
    )
    assert ai_spans._exception_category(SimpleNamespace(request_sent=False)) == "retryable"
    assert ai_spans._exception_category(ValueError("x")) == "configuration"
    assert ai_spans._exception_category(RuntimeError("x")) == "delivery_unknown"
    assert ai_spans._outcome_name(AiOutcome("retryable")) == "retryable_exhausted"
    assert ai_spans._outcome_name(AiOutcome("success")) == "success"
    assert ai_spans._outcome_name(AiOutcome("invalid_output")) == "invalid_output"
    assert ai_spans._outcome_name(AiOutcome("bogus")) == "fatal"  # type: ignore[arg-type]
    assert ai_spans._error_type(AiOutcome("retryable", error_category="rate_limit")) == "rate_limit"
    assert ai_spans._error_type(AiOutcome("refusal")) == "refusal"
    assert ai_spans._error_type(AiOutcome("invalid_output", error_category="unknown")) == "fatal"
    assert ai_spans._nonnegative_int(0) == 0
    assert ai_spans._nonnegative_int(-1) is None
    assert ai_spans._nonnegative_int(True) is None
    assert ai_spans._nonnegative_int(1.0) is None

    ordinary = RuntimeError("ordinary")
    assert ai_spans.sanitized_exception(ordinary) is ordinary
    assert ai_spans.sanitized_description(ordinary) == "ordinary"
    ai_spans.mark_ai_provider_exception(object())

    monkeypatch.setattr(ai_spans, "get_tracer", lambda: (_ for _ in ()).throw(RuntimeError("x")))
    with ai_spans.generation_span(request):
        pass


def test_capture_current_context_is_best_effort(monkeypatch: pytest.MonkeyPatch) -> None:
    real_import = builtins.__import__

    def fail_otel_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "opentelemetry":
            raise RuntimeError("context exporter failure")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fail_otel_import)
    assert ai_spans.capture_current_context() is None


def test_ai_span_recording_failures_are_swallowed(monkeypatch: pytest.MonkeyPatch) -> None:
    class _BadSpan:
        def __init__(self) -> None:
            self.attributes: dict[str, Any] = {}

        def set_attribute(self, key: str, value: Any) -> None:
            self.attributes[key] = value

        def set_status(self, _status: Any) -> None:
            raise RuntimeError("exporter canary")

    span = _BadSpan()
    ai_spans.set_generation_result(span, AiOutcome("success"))
    ai_spans.set_generation_result(span, AiOutcome("refusal", error_category="refusal"))
    ai_spans.set_generation_error(span, RuntimeError("provider canary"))
    monkeypatch.setattr(
        ai_spans,
        "_set_common_attributes",
        lambda *_args: (_ for _ in ()).throw(RuntimeError("x")),
    )
    request = AiRequest("model", "prompt", {}, provider="anthropic")
    with ai_spans.generation_span(request):
        pass


def test_in_memory_exporter_sees_ai_span_under_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    pytest.importorskip("opentelemetry.sdk.trace")
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    provider = TracerProvider()
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("drt.observability")
    client = FakeAiClient(
        outcome=AiOutcome("success", output={"result": "safe"}, usage=AiUsage(2, 1))
    )
    monkeypatch.setattr(sync_mod, "get_tracer", lambda: tracer)
    monkeypatch.setattr(ai_spans, "get_tracer", lambda: tracer)
    try:
        run_sync(
            _sync(**_ai(prompt="prompt {{ row.secret }}", key="id", skip_unchanged=True)),
            _Source([{"id": 1, "secret": "privacy-canary"}]),
            _Destination(),
            _make_profile(),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
            # The engine's tracer lookup is replaced locally so this test does
            # not mutate the process-global provider configured by other tests.
            observer=None,
        )
    finally:
        provider.shutdown()

    spans = exporter.get_finished_spans()
    run = next(span for span in spans if span.name == "drt.sync.run")
    generation = next(span for span in spans if span.name == "chat claude-sonnet-test")
    assert generation.parent is not None
    assert generation.parent.span_id == run.context.span_id
    assert set(generation.attributes) <= _ALLOWED
    assert "privacy-canary" not in repr(generation.attributes)
