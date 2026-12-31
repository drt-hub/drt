"""MockTransport contract tests for the OpenAI adapters."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from drt.ai import AiProviderError, AiRequest, AiUsage, OpenAIAdapter
from drt.ai.providers.openai import (
    _http_status_kind,
    _pre_send_connection_failure,
    _redirect_changes_origin,
    _response_error_fields,
)
from drt.config.ai import (
    AiAuthConfig,
    AiConfig,
    _validate_ai_base_url,
    _validate_openai_schema,
)


def _schema(**property_overrides: Any) -> dict[str, Any]:
    properties = {name: value for name, value in property_overrides.items()}
    return {
        "type": "object",
        "properties": properties,
        "required": list(properties),
        "additionalProperties": False,
    }


def _config(provider: str = "openai", **overrides: Any) -> AiConfig:
    value: dict[str, Any] = {
        "provider": provider,
        "model": "gpt-test",
        "prompt": "classify {{ row.name }}",
        "output_schema": _schema(label={"type": "string"}),
    }
    if provider == "openai_compatible":
        value.update(
            base_url="https://llm.example.test/v1",
            compatible_profile={"strict_json_schema": True},
            auth={"api_key_env": "OPENAI_COMPATIBLE_API_KEY"},
        )
    value.update(overrides)
    return AiConfig.model_validate(value)


def _client(handler: Any) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=True)


def _completion(
    *, finish_reason: str = "stop", content: str = '{"label":"ok"}', **message: Any
) -> dict[str, Any]:
    message.setdefault("content", content)
    return {
        "choices": [{"finish_reason": finish_reason, "message": message}],
        "usage": {"prompt_tokens": 11, "completion_tokens": 3},
    }


def test_openai_request_shape_and_success_without_key_in_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=_completion(), request=request)

    monkeypatch.setenv("OPENAI_API_KEY", "test-secret-key")
    config = _config()
    assert config.auth.api_key_env == "OPENAI_API_KEY"
    adapter = OpenAIAdapter(client=_client(handler))
    request = adapter.render_request(config, "masked prompt")
    outcome = adapter.generate(request)

    assert outcome.kind == "success"
    assert outcome.output == {"label": "ok"}
    assert outcome.usage is not None
    assert outcome.usage.input_tokens == 11
    assert seen[0].url.host == "api.openai.com"
    assert seen[0].url.path == "/v1/chat/completions"
    assert "test-secret-key" not in str(seen[0].url)
    assert seen[0].headers["authorization"] == "Bearer test-secret-key"
    body = json.loads(seen[0].content)
    assert body["max_completion_tokens"] == config.max_output_tokens
    assert "max_tokens" not in body
    assert "temperature" not in body
    assert body["response_format"] == {
        "type": "json_schema",
        "json_schema": {
            "name": "drt_ai_output",
            "strict": True,
            "schema": config.output_schema,
        },
    }


@pytest.mark.parametrize(
    ("finish_reason", "message", "expected"),
    [
        ("stop", {"content": "not-json"}, "invalid_output"),
        ("length", {"content": '{"label":"ok"}'}, "invalid_output"),
        ("content_filter", {"content": '{"label":"ok"}'}, "invalid_output"),
        ("stop", {"content": '{"wrong":true}'}, "invalid_output"),
        ("unknown", {"content": '{"label":"ok"}'}, "invalid_output"),
        ("stop", {"refusal": "not shared", "content": None}, "refusal"),
    ],
)
def test_openai_response_outcomes(
    monkeypatch: pytest.MonkeyPatch,
    finish_reason: str,
    message: dict[str, Any],
    expected: str,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=_completion(finish_reason=finish_reason, **message),
            request=request,
        )

    outcome = OpenAIAdapter(client=_client(handler)).generate(
        AiRequest(
            "gpt-test",
            "prompt",
            _schema(label={"type": "string"}),
            api_key_env="OPENAI_API_KEY",
            provider="openai",
        )
    )
    assert outcome.kind == expected
    assert "not shared" not in repr(outcome)


@pytest.mark.parametrize("constant", ["NaN", "Infinity", "-Infinity"])
def test_openai_nonstandard_json_constants_are_invalid_output(
    monkeypatch: pytest.MonkeyPatch, constant: str
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    request = AiRequest(
        "gpt-test",
        "prompt",
        _schema(value={"type": "number"}),
        api_key_env="OPENAI_API_KEY",
        provider="openai",
    )

    def handler(http_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=_completion(content=f'{{"value": {constant}}}'),
            request=http_request,
        )

    outcome = OpenAIAdapter(client=_client(handler)).generate(request)
    assert outcome.kind == "invalid_output"
    assert outcome.error_category == "invalid_output"


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        ("rate_limit_exceeded", "retryable"),
        ("slow_down", "retryable"),
        ("insufficient_quota", "fatal"),
        ("credit_balance_exhausted", "fatal"),
        ("unrecognised", "delivery_unknown"),
    ],
)
def test_openai_429_body_codes_and_retry_after(
    monkeypatch: pytest.MonkeyPatch, code: str, expected: str
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            429,
            headers={"Retry-After": "7"},
            json={"error": {"type": "rate_limit_error", "code": code}},
            request=request,
        )

    adapter = OpenAIAdapter(client=_client(handler))
    request = AiRequest(
        "gpt-test",
        "prompt",
        _schema(label={"type": "string"}),
        api_key_env="OPENAI_API_KEY",
        provider="openai",
    )
    if expected == "fatal":
        with pytest.raises(AiProviderError) as exc_info:
            adapter.generate(request)
        assert exc_info.value.error_code == code
    else:
        outcome = adapter.generate(request)
        assert outcome.kind == expected
        assert outcome.retry_after_seconds == 7


def test_openai_server_and_commit_then_drop_are_delivery_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "super-secret")

    def server_error(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            503, json={"error": {"code": "server_is_overloaded"}}, request=request
        )

    request = AiRequest(
        "gpt-test",
        "prompt",
        _schema(label={"type": "string"}),
        api_key_env="OPENAI_API_KEY",
        provider="openai",
    )
    assert OpenAIAdapter(client=_client(server_error)).generate(request).kind == "delivery_unknown"

    def dropped(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadError("super-secret response dropped", request=request)

    outcome = OpenAIAdapter(client=_client(dropped)).generate(request)
    assert outcome.kind == "delivery_unknown"
    assert "super-secret" not in repr(outcome)


def test_openai_count_tokens_is_exact_and_count_failure_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    paths: list[str] = []
    payloads: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        payloads.append(json.loads(request.content))
        if request.url.path.endswith("input_tokens"):
            return httpx.Response(200, json={"input_tokens": 23}, request=request)
        return httpx.Response(500, json={}, request=request)

    adapter = OpenAIAdapter(client=_client(handler))
    request = adapter.render_request(_config(), "prompt")
    assert adapter.estimate_tokens(request) == 55
    assert paths == ["/v1/responses/input_tokens"]
    assert payloads[0]["input"] == "prompt"
    assert payloads[0]["text"]["format"]["schema"] == request.output_schema

    def failed_count(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={}, request=request)

    with pytest.raises(AiProviderError):
        OpenAIAdapter(client=_client(failed_count)).estimate_tokens(request)


def test_openai_token_preflight_counts_system_message_and_margin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    seen: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(json.loads(request.content))
        return httpx.Response(200, json={"input_tokens": 100}, request=request)

    request = AiRequest(
        "gpt-test",
        "prompt",
        _schema(label={"type": "string"}),
        system_prompt="Return JSON.",
        api_key_env="OPENAI_API_KEY",
        provider="openai",
    )
    assert OpenAIAdapter(client=_client(handler)).estimate_tokens(request) == 132
    assert seen[0]["input"] == "prompt"
    assert seen[0]["instructions"] == "Return JSON."
    assert seen[0]["text"]["format"]["schema"] == request.output_schema


def test_openai_429_type_field_controls_retry_classification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            429,
            json={"error": {"type": "insufficient_quota"}},
            request=request,
        )

    request = AiRequest(
        "gpt-test",
        "prompt",
        _schema(label={"type": "string"}),
        api_key_env="OPENAI_API_KEY",
        provider="openai",
    )
    with pytest.raises(AiProviderError):
        OpenAIAdapter(client=_client(handler)).generate(request)

    def rate_limited(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            429,
            json={"error": {"type": "rate_limit_exceeded"}},
            request=request,
        )

    assert OpenAIAdapter(client=_client(rate_limited)).generate(request).kind == "retryable"

    def billing(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, json={"error": {"type": "billing"}}, request=request)

    with pytest.raises(AiProviderError):
        OpenAIAdapter(client=_client(billing)).generate(request)


def test_openai_http_error_keeps_status_in_safe_error_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    request = AiRequest(
        "gpt-test",
        "prompt",
        _schema(label={"type": "string"}),
        api_key_env="OPENAI_API_KEY",
        provider="openai",
    )

    def handler(http_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            json={"error": {"type": "authentication_error", "message": "secret detail"}},
            request=http_request,
        )

    with pytest.raises(AiProviderError, match="HTTP 401") as exc_info:
        OpenAIAdapter(client=_client(handler)).generate(request)
    assert "secret detail" not in str(exc_info.value)


@pytest.mark.parametrize(
    "response_body",
    [b"not-json", json.dumps({}).encode(), json.dumps({"input_tokens": -1}).encode()],
)
def test_openai_count_tokens_rejects_unusable_counts(
    monkeypatch: pytest.MonkeyPatch, response_body: bytes
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=response_body, request=request)

    adapter = OpenAIAdapter(client=_client(handler))
    with pytest.raises(RuntimeError, match="refusing to spend"):
        adapter.estimate_tokens(adapter.render_request(_config(), "prompt"))


def test_openai_error_and_transport_classification_branches() -> None:
    adapter = OpenAIAdapter()
    assert adapter.classify_error(RuntimeError(), request_sent=False) == "retryable"
    assert (
        adapter.classify_error(
            AiProviderError("x", request_sent=True, status_code=429, error_code="slow_down"),
            request_sent=True,
        )
        == "retryable"
    )
    assert (
        adapter.classify_error(
            AiProviderError(
                "x", request_sent=True, status_code=429, error_code="insufficient_quota"
            ),
            request_sent=True,
        )
        == "fatal"
    )
    assert (
        adapter.classify_error(
            AiProviderError("x", request_sent=True, status_code=429), request_sent=True
        )
        == "delivery_unknown"
    )
    assert (
        adapter.classify_error(
            AiProviderError("x", request_sent=True, status_code=401), request_sent=True
        )
        == "fatal"
    )
    assert (
        adapter.classify_error(
            AiProviderError("x", request_sent=True, status_code=503), request_sent=True
        )
        == "delivery_unknown"
    )
    assert _http_status_kind(httpx.Response(408)) == "delivery_unknown"
    assert _http_status_kind(httpx.Response(400)) == "fatal"
    assert _http_status_kind(httpx.Response(302, headers={"Location": "/same"})) == "fatal"
    assert _response_error_fields(httpx.Response(200, content=b"not-json")) == (None, None)
    assert _response_error_fields(httpx.Response(200, json=[])) == (None, None)
    assert _pre_send_connection_failure(httpx.ConnectError("connect"))
    assert _pre_send_connection_failure(AiProviderError("x", request_sent=False))
    assert not _pre_send_connection_failure(httpx.ReadError("read"))

    redirected = httpx.Response(
        302,
        headers={"Location": "https://other.example/v1"},
        request=httpx.Request("POST", "https://origin.example/v1/chat/completions"),
    )
    assert _redirect_changes_origin(redirected, str(redirected.request.url))
    same_origin = httpx.Response(
        302,
        headers={"Location": "/same"},
        request=httpx.Request("POST", "https://origin.example/v1/chat/completions"),
    )
    assert not _redirect_changes_origin(same_origin, str(same_origin.request.url))
    assert _redirect_changes_origin(
        httpx.Response(
            302,
            headers={"Location": "https://other.example/v1"},
            request=httpx.Request("POST", "https://origin.example/v1"),
        ),
        "https://origin.example/v1",
    )


def test_openai_missing_usage_and_missing_signals_are_invalid_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"choices": [{"message": {}}]}, request=request)

    outcome = OpenAIAdapter(client=_client(handler)).generate(
        AiRequest(
            "gpt-test",
            "prompt",
            _schema(label={"type": "string"}),
            api_key_env="OPENAI_API_KEY",
            provider="openai",
        )
    )
    assert outcome.kind == "invalid_output"
    assert outcome.usage == AiUsage()


def test_openai_provider_setup_and_error_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    import drt.ai.providers.openai as provider

    adapter = OpenAIAdapter()
    with pytest.raises(RuntimeError, match="OPENAI_API_KEY"):
        adapter.ensure_available(_config())
    with pytest.raises(ValueError, match="cannot serve"):
        adapter._validate_config(_config("openai").model_copy(update={"provider": "anthropic"}))
    compatible = _config("openai_compatible")
    with pytest.raises(ValueError, match="required"):
        adapter._validate_config(compatible.model_copy(update={"base_url": None}))
    with pytest.raises(ValueError, match="verified"):
        adapter._validate_config(compatible.model_copy(update={"compatible_profile": None}))

    class _FakeClient:
        def __enter__(self) -> _FakeClient:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def post(self, *args: Any, **kwargs: Any) -> httpx.Response:
            del args, kwargs
            return httpx.Response(200, json=_completion())

    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    monkeypatch.setattr(provider.httpx, "Client", lambda **kwargs: _FakeClient())
    request = adapter.render_request(_config(), "prompt")
    assert adapter.generate(request).kind == "success"


def test_openai_generate_handles_fatal_transport_and_malformed_responses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    request = AiRequest(
        "gpt-test",
        "prompt",
        _schema(label={"type": "string"}),
        api_key_env="OPENAI_API_KEY",
        provider="openai",
    )

    adapter = OpenAIAdapter()
    adapter._post = lambda *args, **kwargs: (_ for _ in ()).throw(  # type: ignore[method-assign]
        AiProviderError("safe", request_sent=True, status_code=401)
    )
    with pytest.raises(AiProviderError):
        adapter.generate(request)

    class _LeakyClient:
        def build_request(self, *args: Any, **kwargs: Any) -> object:
            del args, kwargs
            return object()

        def send(self, request: object, **kwargs: Any) -> httpx.Response:
            del request, kwargs
            raise AiProviderError("provider echoed test-key", request_sent=True, status_code=401)

    with pytest.raises(AiProviderError) as exc_info:
        OpenAIAdapter(client=_LeakyClient()).generate(request)  # type: ignore[arg-type]
    assert "test-key" not in str(exc_info.value)

    responses = [
        httpx.Response(200, content=b"not-json"),
        httpx.Response(200, json=[]),
        httpx.Response(200, json={"choices": []}),
        httpx.Response(200, json={"choices": [{"message": []}]}),
        httpx.Response(200, json={"choices": [{"message": {}, "finish_reason": "stop"}]}),
    ]
    for response in responses:
        adapter = OpenAIAdapter(client=_client(lambda request, response=response: response))
        response.request = httpx.Request("POST", "https://example.test/v1/chat/completions")
        assert adapter.generate(request).kind == "invalid_output"


def test_openai_compatible_requires_verified_profile_and_fails_closed_on_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    with pytest.raises(ValueError, match="strict_json_schema"):
        _config("openai_compatible", compatible_profile={"strict_json_schema": False})
    adapter = OpenAIAdapter(client=_client(lambda request: httpx.Response(500, request=request)))
    request = adapter.render_request(_config("openai_compatible"), "prompt")
    with pytest.raises(RuntimeError, match="verified exact token counter"):
        adapter.estimate_tokens(request)


def test_openai_compatible_runtime_request_requires_base_url_before_transport(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "compatible-secret")
    requests = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal requests
        requests += 1
        return httpx.Response(200, json=_completion(), request=request)

    request = AiRequest(
        "gpt-test",
        "prompt",
        _schema(label={"type": "string"}),
        api_key_env="OPENAI_COMPATIBLE_API_KEY",
        provider="openai_compatible",
    )
    with pytest.raises(ValueError, match="base_url is required"):
        OpenAIAdapter(client=_client(handler)).generate(request)
    assert requests == 0


def test_openai_runtime_request_without_base_url_uses_official_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "openai-secret")
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=_completion(), request=request)

    request = AiRequest(
        "gpt-test",
        "prompt",
        _schema(label={"type": "string"}),
        api_key_env="OPENAI_API_KEY",
        provider="openai",
    )
    assert OpenAIAdapter(client=_client(handler)).generate(request).kind == "success"
    assert seen[0].url == "https://api.openai.com/v1/chat/completions"


def test_openai_config_rejects_missing_compatible_endpoint_and_bad_urls() -> None:
    with pytest.raises(ValueError, match="base_url"):
        _config("openai_compatible", base_url=None)
    for url in ["ftp://example.test/v1", "https://example.test:bad/v1", "example.test/v1"]:
        with pytest.raises(ValueError, match="base_url"):
            _config("openai_compatible", base_url=url)


def test_openai_provider_rejects_custom_endpoint_and_compatible_rejects_default_key() -> None:
    with pytest.raises(ValueError, match="exactly https://api.openai.com/v1"):
        _config(base_url="https://attacker.example/v1")
    assert _config(base_url="https://api.openai.com/v1").base_url == ("https://api.openai.com/v1")
    with pytest.raises(ValueError, match="not OPENAI_API_KEY"):
        _config(
            "openai_compatible",
            auth={"api_key_env": "OPENAI_API_KEY"},
        )


@pytest.mark.parametrize(
    ("provider", "endpoint", "api_key_env", "message"),
    [
        (
            "openai",
            "https://attacker.example/v1",
            "OPENAI_API_KEY",
            "official OpenAI endpoint",
        ),
        (
            "openai_compatible",
            "https://llm.example.test/v1",
            "OPENAI_API_KEY",
            "other than OPENAI_API_KEY",
        ),
    ],
)
def test_openai_post_rejects_unsafe_hand_built_requests(
    monkeypatch: pytest.MonkeyPatch,
    provider: str,
    endpoint: str,
    api_key_env: str,
    message: str,
) -> None:
    from drt.ai.contract import AiRequest

    monkeypatch.setenv("OPENAI_API_KEY", "must-not-leave-openai")
    request = AiRequest(
        "gpt-test",
        "prompt",
        _schema(label={"type": "string"}),
        api_key_env=api_key_env,
        base_url=endpoint,
        provider=provider,
    )
    with pytest.raises(ValueError, match=message):
        OpenAIAdapter().generate(request)


@pytest.mark.parametrize(
    "schema",
    [
        {
            "type": "object",
            "properties": {"x": {"type": "string"}},
            "required": ["x"],
            "additionalProperties": False,
            "anyOf": [],
        },
        {
            "type": "object",
            "properties": {"x": {"type": "string"}},
            "required": ["x"],
            "additionalProperties": False,
            "$defs": [],
        },
        {
            "type": "object",
            "properties": {"x": {"type": "string"}},
            "required": ["x"],
            "additionalProperties": False,
            "unknown": True,
        },
        {
            "type": "object",
            "properties": {"x": {"type": "string"}},
            "required": [],
            "additionalProperties": False,
        },
    ],
)
def test_openai_schema_rejects_strict_capability_edge_cases(schema: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        _config(output_schema=schema)


def test_openai_schema_rejects_enum_limit_and_invalid_nodes() -> None:
    too_many = _schema(x={"type": "string", "enum": list(map(str, range(1001)))})
    with pytest.raises(ValueError, match="enum"):
        _config(output_schema=too_many)
    invalid_type = _schema(x={"type": 1})
    with pytest.raises(ValueError, match="valid JSON|type"):
        _config(output_schema=invalid_type)


def test_openai_schema_validator_covers_provider_unsupported_shapes() -> None:
    for schema in [
        {"type": "object", "properties": {}, "required": [], "additionalProperties": False},
        {
            "type": "object",
            "properties": {},
            "required": [],
            "additionalProperties": False,
            "items": {"type": "string"},
        },
        {
            "type": "object",
            "properties": {"x": {"anyOf": [{"type": "string"}]}},
            "required": ["x"],
            "additionalProperties": False,
        },
        {
            "type": "object",
            "properties": {},
            "required": [],
            "additionalProperties": False,
            "$defs": {"x": {"type": "string"}},
        },
    ]:
        _validate_openai_schema(schema)
    invalid_shapes = [
        {"type": "string", "properties": {}},
        {"type": "object", "properties": [], "required": [], "additionalProperties": False},
        {
            "type": "object",
            "properties": {},
            "required": [],
            "additionalProperties": False,
            "anyOf": [],
        },
        {
            "type": "object",
            "properties": {},
            "required": [],
            "additionalProperties": False,
            "anyOf": "x",
        },
        {
            "type": "object",
            "properties": {},
            "required": [],
            "additionalProperties": False,
            "$defs": [],
        },
        {
            "type": "object",
            "properties": {},
            "required": [],
            "additionalProperties": False,
            "items": [],
        },
    ]
    for schema in invalid_shapes:
        with pytest.raises(ValueError):
            _validate_openai_schema(schema)


def test_openai_config_auth_url_and_schema_limits() -> None:
    assert AiConfig._provider_auth_default(None) is None
    assert AiConfig._provider_auth_default({"provider": "openai", "auth": {}})["auth"] == {
        "api_key_env": "OPENAI_API_KEY"
    }
    defaults = {
        "anthropic": "ANTHROPIC_API_KEY",
        "openai": "OPENAI_API_KEY",
    }
    for provider, expected in defaults.items():
        config = AiConfig.model_validate(
            {
                "provider": provider,
                "model": "m",
                "prompt": "x",
                "output_schema": _schema(),
            }
        )
        assert config.auth.api_key_env == expected
    assert AiAuthConfig().api_key_env == "ANTHROPIC_API_KEY"
    with pytest.raises(ValueError, match="api_key_env is required"):
        AiConfig._provider_auth_default({"provider": "openai_compatible", "auth": {}})
    with pytest.raises(ValueError, match="api_key_env is required"):
        AiConfig.model_validate(
            {
                "provider": "openai_compatible",
                "model": "m",
                "prompt": "x",
                "output_schema": {"type": "object"},
                "base_url": "https://example.test",
                "compatible_profile": {"strict_json_schema": True},
            }
        )
    with pytest.raises(ValueError, match="only valid"):
        AiConfig.model_validate(
            {
                "provider": "anthropic",
                "model": "m",
                "prompt": "x",
                "output_schema": {"type": "object"},
                "base_url": "https://example.test",
            }
        )
    with pytest.raises(ValueError, match="valid URL"):
        _validate_ai_base_url("https://[broken")
    with pytest.raises(ValueError, match="too large"):
        _validate_openai_schema(
            {
                "type": "object",
                "properties": {"x" * 120_001: {"type": "string"}},
                "required": ["x" * 120_001],
                "additionalProperties": False,
            }
        )


@pytest.mark.parametrize(
    "url",
    [
        "http://api.example.test/v1",
        "https://user:pass@example.test/v1",
        "https://example.test/v1?key=secret",
        "https://example.test/v1#secret",
        "https://10.0.0.1/v1",
        "https://169.254.169.254/latest",
        "https://metadata.google.internal/computeMetadata/v1",
    ],
)
def test_compatible_base_url_ssrf_validation(url: str) -> None:
    with pytest.raises(ValueError):
        _config("openai_compatible", base_url=url)


@pytest.mark.parametrize(
    "url", ["http://localhost:11434/v1", "http://127.0.0.1:8000/v1", "http://[::1]:8000/v1"]
)
def test_local_compatible_base_url_is_allowed(url: str) -> None:
    with pytest.raises(ValueError, match="allow_private_hosts"):
        _config("openai_compatible", base_url=url)
    assert _config("openai_compatible", base_url=url, allow_private_hosts=True).base_url == url


def test_private_compatible_base_url_requires_opt_in_and_key_is_not_sent_over_http(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(ValueError, match="allow_private_hosts"):
        _config("openai_compatible", base_url="https://10.0.0.2/v1")
    config = _config(
        "openai_compatible",
        base_url="https://10.0.0.2/v1",
        allow_private_hosts=True,
    )
    assert config.allow_private_hosts

    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "must-not-be-sent")
    requests = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal requests
        requests += 1
        return httpx.Response(200, json=_completion(), request=request)

    request = AiRequest(
        "model",
        "prompt",
        config.output_schema,
        api_key_env="OPENAI_COMPATIBLE_API_KEY",
        base_url="http://10.0.0.2/v1",
        provider="openai_compatible",
        allow_private_hosts=True,
    )
    with pytest.raises(RuntimeError, match="unencrypted"):
        OpenAIAdapter(client=_client(handler)).generate(request)
    assert requests == 0


@pytest.mark.parametrize(
    "schema",
    [
        {"type": "object", "properties": {"x": {"type": "string"}}, "required": ["x"]},
        {
            "type": "object",
            "properties": {"x": {"type": "string", "pattern": "x"}},
            "required": ["x"],
            "additionalProperties": False,
        },
        {
            "type": "object",
            "properties": {"x": {"type": "string"}},
            "required": ["x"],
            "additionalProperties": False,
            "allOf": [],
        },
    ],
)
def test_openai_schema_capability_rejection(schema: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="OpenAI|additionalProperties|unsupported|valid JSON"):
        _config(output_schema=schema)


@pytest.mark.parametrize(
    ("provider", "sent", "absent"),
    [
        ("openai", "max_completion_tokens", "max_tokens"),
        ("openai_compatible", "max_tokens", "max_completion_tokens"),
    ],
)
def test_output_token_limit_field_per_provider(provider: str, sent: str, absent: str) -> None:
    bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json={})

    adapter = OpenAIAdapter(client=httpx.Client(transport=httpx.MockTransport(handler)))
    adapter._post = lambda request, path, payload: adapter.client.post(  # type: ignore[method-assign,union-attr]
        "https://example.invalid" + path, json=payload
    )
    adapter.generate(
        AiRequest(
            model="m",
            prompt="p",
            output_schema={"type": "object"},
            system_prompt=None,
            max_output_tokens=7,
            api_key_env="UNUSED",
            base_url="https://example.invalid",
            provider=provider,
            allow_private_hosts=False,
        )
    )
    assert bodies[0][sent] == 7
    assert absent not in bodies[0]


@pytest.mark.parametrize(
    ("message", "row_failure"),
    [
        (
            "Could not finish the message because max_tokens or model output limit was "
            "reached. Please try again with higher max_tokens.",
            True,
        ),
        ("Unknown parameter: 'foo'.", False),
    ],
)
def test_output_limit_400_fails_the_row_not_the_run(message: str, row_failure: bool) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        error = {"type": "invalid_request_error", "code": None, "message": message}
        return httpx.Response(400, json={"error": error})

    adapter = OpenAIAdapter(client=httpx.Client(transport=httpx.MockTransport(handler)))
    adapter._post = lambda request, path, payload: adapter.client.post(  # type: ignore[method-assign,union-attr]
        "https://example.invalid" + path, json=payload
    )
    request = AiRequest(
        model="m",
        prompt="p",
        output_schema={"type": "object"},
        system_prompt=None,
        max_output_tokens=1,
        api_key_env="UNUSED",
        base_url="https://example.invalid",
        provider="openai",
        allow_private_hosts=False,
    )

    if row_failure:
        outcome = adapter.generate(request)
        assert (outcome.kind, outcome.stop_reason) == ("invalid_output", "max_tokens")
    else:
        with pytest.raises(AiProviderError):
            adapter.generate(request)


def test_output_limit_400_remains_fatal_for_openai_compatible() -> None:
    message = (
        "Could not finish the message because max_tokens or model output limit was "
        "reached. Please try again with higher max_tokens."
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            400,
            json={
                "error": {
                    "type": "invalid_request_error",
                    "code": None,
                    "message": message,
                }
            },
            request=request,
        )

    adapter = OpenAIAdapter(client=httpx.Client(transport=httpx.MockTransport(handler)))
    client = adapter.client
    assert client is not None
    setattr(
        adapter,
        "_post",
        lambda request, path, payload: client.post("https://example.invalid" + path, json=payload),
    )
    request = AiRequest(
        model="m",
        prompt="p",
        output_schema={"type": "object"},
        system_prompt=None,
        max_output_tokens=1,
        api_key_env="UNUSED",
        base_url="https://example.invalid",
        provider="openai_compatible",
        allow_private_hosts=False,
    )

    with pytest.raises(AiProviderError):
        adapter.generate(request)


def test_output_limit_check_ignores_unreadable_bodies() -> None:
    from drt.ai.providers.openai import _hit_output_limit

    for body in (b"not json", b"[]", b'{"error": {}}', b'{"error": {"message": 1}}'):
        assert _hit_output_limit(httpx.Response(400, content=body)) is False
