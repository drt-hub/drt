"""Contract tests for the plain-HTTP Gemini adapter."""

from __future__ import annotations

import json
import re
from typing import Any

import httpx
import pytest

from drt.ai import GeminiAdapter, get_ai_client
from drt.ai.contract import AiProviderError, AiRequest, AiUsage
from drt.ai.schema import provider_compatible_schema
from drt.config.ai import AiConfig, AiNarrativeConfig


def _config(**overrides: Any) -> AiConfig:
    value: dict[str, Any] = {
        "provider": "gemini",
        "mode": "realtime",
        "model": "gemini-test",
        "prompt": "Classify {{ row.name }}",
        "output_schema": {
            "type": "object",
            "properties": {"label": {"type": "string"}},
            "required": ["label"],
        },
    }
    value.update(overrides)
    return AiConfig.model_validate(value)


def _request(config: AiConfig | None = None) -> AiRequest:
    config = config or _config()
    return GeminiAdapter().render_request(config, "Classify Ada")


def _response(payload: dict[str, Any], status_code: int = 200, **headers: str) -> httpx.Response:
    return httpx.Response(status_code, json=payload, headers=headers)


@pytest.fixture(autouse=True)
def _gemini_test_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini-key")


def test_gemini_config_uses_provider_default_and_preserves_explicit_key_env() -> None:
    assert _config().auth.api_key_env == "GEMINI_API_KEY"
    assert _config(auth={"api_key_env": "CUSTOM_GEMINI_KEY"}).auth.api_key_env == (
        "CUSTOM_GEMINI_KEY"
    )


def test_gemini_dispatches_without_a_vendor_sdk() -> None:
    assert isinstance(get_ai_client(_config()), GeminiAdapter)


def test_gemini_request_uses_header_and_full_count_request(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "gemini-secret")
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path.endswith(":countTokens"):
            return _response({"totalTokens": 17})
        return _response(
            {
                "candidates": [
                    {
                        "finishReason": "STOP",
                        "content": {"parts": [{"text": '{"label":"ok"}'}]},
                    }
                ],
                "usageMetadata": {
                    "promptTokenCount": 11,
                    "candidatesTokenCount": 4,
                    "thoughtsTokenCount": 9,
                },
            }
        )

    adapter = GeminiAdapter(transport=httpx.MockTransport(handler))
    request = _request()
    assert adapter.estimate_tokens(request) == 17
    outcome = adapter.generate(request)
    assert outcome.kind == "success"
    assert outcome.output == {"label": "ok"}
    assert outcome.usage is not None
    assert outcome.usage.input_tokens == 11
    assert outcome.usage.output_tokens == 4
    assert adapter.usage_metadata == {"thoughtsTokenCount": 9}
    assert len(seen) == 2
    assert all(item.headers["x-goog-api-key"] == "gemini-secret" for item in seen)
    assert all("gemini-secret" not in str(item.url) for item in seen)
    count_body = json.loads(seen[0].read())
    assert count_body == {
        "generateContentRequest": {
            "model": "models/gemini-test",
            "contents": [{"role": "user", "parts": [{"text": "Classify Ada"}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "responseJsonSchema": {
                    "type": "object",
                    "properties": {"label": {"type": "string"}},
                    "required": ["label"],
                },
                "maxOutputTokens": 1024,
            },
        }
    }
    generated_body = json.loads(seen[1].read())
    expected_generation_body = dict(count_body["generateContentRequest"])
    expected_generation_body.pop("model")
    assert generated_body == expected_generation_body


def test_gemini_bounded_summary_requests_strip_locally_enforced_keywords() -> None:
    bounded_schema = {
        "type": "object",
        "properties": {
            "summary": {"type": "string", "maxLength": 8},
            "labels": {"type": "array", "items": {"type": "string"}, "maxItems": 1},
        },
        "required": ["summary", "labels"],
    }
    adapter = GeminiAdapter()
    group_request = adapter.render_request(
        _config(
            group_by=["segment"],
            group_summary_delivery={
                "type": "run_artifact",
                "path": "summaries/{sync_name}/{sync_run_id}.json",
            },
            output_schema=bounded_schema,
        ),
        "group prompt",
    )
    narrative = AiNarrativeConfig.model_validate(
        {
            "prompt": "narrative prompt",
            "output_schema": bounded_schema,
            "order_by": ["id"],
            "key": "summary",
        }
    )
    narrative_request = adapter.render_narrative_request(_config(), narrative, "narrative prompt")

    for request in (group_request, narrative_request):
        schema = request.output_schema
        assert "maxLength" not in schema["properties"]["summary"]
        assert "maxItems" not in schema["properties"]["labels"]

    adapter.ensure_available(
        _config(
            group_by=["segment"],
            group_summary_delivery={
                "type": "run_artifact",
                "path": "summaries/{sync_name}/{sync_run_id}.json",
            },
            output_schema=bounded_schema,
        )
    )


def test_gemini_schema_adaptation_preserves_property_names_that_match_bounds_keywords() -> None:
    schema = {
        "type": "object",
        "properties": {
            "maxLength": {"type": "string", "maxLength": 8},
            "maxItems": {"type": "array", "items": {"type": "string", "maxItems": 1}},
        },
        "required": ["maxLength", "maxItems"],
    }

    adapted = provider_compatible_schema("gemini", schema)

    assert set(adapted["properties"]) == {"maxLength", "maxItems"}
    assert "maxLength" not in adapted["properties"]["maxLength"]
    assert "maxItems" not in adapted["properties"]["maxItems"]["items"]


def test_gemini_narrative_preflight_uses_narrative_schema_not_unused_row_schema() -> None:
    narrative = {
        "prompt": "Summarize",
        "output_schema": {
            "type": "object",
            "properties": {"summary": {"type": "string", "maxLength": 8}},
            "required": ["summary"],
        },
        "order_by": ["id"],
        "key": "summary",
    }
    config = _config(
        output_schema={"type": "object", "maxLength": 1},
        narrative=narrative,
    )
    assert config.narrative is not None

    adapter = GeminiAdapter()
    request = adapter.render_narrative_request(config, config.narrative, "narrative prompt")
    adapter.ensure_available(config)

    assert request.output_schema == {
        "type": "object",
        "properties": {"summary": {"type": "string"}},
        "required": ["summary"],
    }


def test_gemini_count_request_includes_system_instruction_exactly_as_generation() -> None:
    seen: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(json.loads(request.read()))
        return _response({"totalTokens": 17})

    request = AiRequest(
        "gemini-test",
        "Classify Ada",
        {"type": "object", "properties": {"label": {"type": "string"}}},
        system_prompt="Return JSON only.",
        api_key_env="GEMINI_API_KEY",
    )
    adapter = GeminiAdapter(transport=httpx.MockTransport(handler))
    assert adapter.estimate_tokens(request) == 17
    assert seen == [
        {
            "generateContentRequest": {
                "model": "models/gemini-test",
                "systemInstruction": {"parts": [{"text": "Return JSON only."}]},
                "contents": [{"role": "user", "parts": [{"text": "Classify Ada"}]}],
                "generationConfig": {
                    "responseMimeType": "application/json",
                    "responseJsonSchema": {
                        "type": "object",
                        "properties": {"label": {"type": "string"}},
                    },
                    "maxOutputTokens": 1024,
                },
            }
        }
    ]


@pytest.mark.parametrize(
    "keyword",
    [
        "minLength",
        "maxLength",
        "minProperties",
        "maxProperties",
        "uniqueItems",
        "contains",
        "minContains",
        "maxContains",
        "pattern",
        "min_length",
        "max_length",
        "min_properties",
        "max_properties",
        "unique_items",
        "min_contains",
        "max_contains",
        "default",
    ],
)
def test_gemini_rejects_ignored_schema_keywords_before_spend(keyword: str) -> None:
    schema = {"type": "object", "properties": {"value": {"type": "string", keyword: 1}}}
    with pytest.raises(ValueError, match=keyword):
        GeminiAdapter().render_request(_config(output_schema=schema), "prompt")


@pytest.mark.parametrize("property_name", ["default", "additionalProperties"])
def test_gemini_allows_schema_property_names_that_match_keywords(property_name: str) -> None:
    schema = {
        "type": "object",
        "properties": {property_name: {"type": "string"}},
        "required": [property_name],
    }
    GeminiAdapter().render_request(_config(output_schema=schema), "prompt")


@pytest.mark.parametrize(
    ("schema", "path"),
    [
        (
            {
                "type": "object",
                "properties": {
                    "default": True,
                    "additionalProperties": {"type": "string"},
                },
            },
            "$.properties.default",
        ),
        (
            {
                "type": "object",
                "properties": {"items": {"type": "array", "items": True}},
            },
            "$.properties.items.items",
        ),
    ],
)
def test_gemini_rejects_boolean_schema_subschemas(schema: dict[str, Any], path: str) -> None:
    with pytest.raises(ValueError, match=re.escape(path)):
        GeminiAdapter().render_request(_config(output_schema=schema), "prompt")


@pytest.mark.parametrize(
    ("path", "schema"),
    [
        (
            "properties.payload.items.minLength",
            {
                "type": "object",
                "properties": {
                    "payload": {"type": "array", "items": {"type": "string", "minLength": 1}}
                },
            },
        ),
        (
            "properties.choice.anyOf[0].maxProperties",
            {
                "type": "object",
                "properties": {
                    "choice": {"anyOf": [{"type": "object", "maxProperties": 1}, {"type": "null"}]}
                },
            },
        ),
        (
            "properties.choice.anyOf[0].uniqueItems",
            {
                "type": "object",
                "properties": {"choice": {"anyOf": [{"type": "array", "uniqueItems": True}]}},
            },
        ),
        (
            "$defs.Payload.maxLength",
            {
                "type": "object",
                "$defs": {"Payload": {"type": "string", "maxLength": 3}},
                "properties": {"payload": {"$ref": "#/$defs/Payload"}},
            },
        ),
        (
            "$defs.Payload.contains",
            {
                "type": "object",
                "$defs": {"Payload": {"type": "array", "contains": {"type": "string"}}},
                "properties": {"payload": {"$ref": "#/$defs/Payload"}},
            },
        ),
        (
            "properties.payload.additionalProperties.minProperties",
            {
                "type": "object",
                "properties": {
                    "payload": {
                        "type": "object",
                        "additionalProperties": {"type": "object", "minProperties": 1},
                    }
                },
            },
        ),
        (
            "properties.payload.prefixItems[0].maxContains",
            {
                "type": "object",
                "properties": {
                    "payload": {
                        "type": "array",
                        "prefixItems": [{"type": "array", "maxContains": 1}],
                    }
                },
            },
        ),
    ],
)
def test_gemini_rejects_nested_unsupported_schema_keyword_with_path(
    path: str, schema: dict[str, Any]
) -> None:
    with pytest.raises(ValueError, match=re.escape(path)):
        GeminiAdapter().render_request(_config(output_schema=schema), "prompt")


def test_gemini_rejects_format_keyword_at_config_validation() -> None:
    schema = {"type": "object", "properties": {"date": {"type": "string", "format": "date"}}}
    with pytest.raises(ValueError, match="format"):
        _config(output_schema=schema)


@pytest.mark.parametrize("additional_properties", [True, False])
def test_gemini_accepts_boolean_additional_properties_schema(
    additional_properties: bool,
) -> None:
    schema = {"type": "object", "additionalProperties": additional_properties}
    GeminiAdapter().render_request(_config(output_schema=schema), "prompt")


def test_gemini_rejects_unknown_schema_keyword_before_provider_call() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return _response({})

    request = AiRequest(
        "gemini-test",
        "Classify Ada",
        {"type": "object", "properties": {}, "x-unknown": True},
        api_key_env="GEMINI_API_KEY",
    )
    with pytest.raises(ValueError, match="x-unknown"):
        GeminiAdapter(transport=httpx.MockTransport(handler)).generate(request)
    assert calls == 0


@pytest.mark.parametrize("finish_reason", ["SAFETY", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII"])
def test_gemini_policy_finish_reasons_are_refusals(finish_reason: str) -> None:
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response(
                {
                    "candidates": [{"finishReason": finish_reason}],
                }
            )
        )
    )
    outcome = adapter.generate(_request())
    assert outcome.kind == "refusal"
    assert outcome.stop_reason == finish_reason


def test_gemini_prompt_block_is_refusal() -> None:
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response({"promptFeedback": {"blockReason": "SAFETY"}})
        )
    )
    assert adapter.generate(_request()).kind == "refusal"


@pytest.mark.parametrize(
    "finish_reason", ["MAX_TOKENS", "CONTINUATION", "MALFORMED_RESPONSE", "OTHER"]
)
def test_gemini_incomplete_or_unknown_finish_reasons_are_invalid(finish_reason: str) -> None:
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response(
                {
                    "candidates": [
                        {
                            "finishReason": finish_reason,
                            "content": {"parts": [{"text": '{"label":"ok"}'}]},
                        }
                    ]
                }
            )
        )
    )
    outcome = adapter.generate(_request())
    assert outcome.kind == "invalid_output"
    assert outcome.stop_reason == finish_reason


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"candidates": [{"finishReason": "STOP"}]},
        {"candidates": [{"finishReason": "STOP", "content": {"parts": [{"text": "no"}]}}]},
        {
            "candidates": [
                {"finishReason": "STOP", "content": {"parts": [{"text": '{"label": 3}'}]}}
            ]
        },
    ],
)
def test_gemini_missing_malformed_and_schema_invalid_output_is_not_success(
    payload: dict[str, Any],
) -> None:
    adapter = GeminiAdapter(transport=httpx.MockTransport(lambda request: _response(payload)))
    assert adapter.generate(_request()).kind == "invalid_output"


@pytest.mark.parametrize("constant", ["NaN", "Infinity", "-Infinity"])
def test_gemini_nonstandard_json_constants_are_invalid_output(constant: str) -> None:
    config = _config(output_schema={"type": "object", "properties": {"value": {"type": "number"}}})
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response(
                {
                    "candidates": [
                        {
                            "finishReason": "STOP",
                            "content": {"parts": [{"text": f'{{"value": {constant}}}'}]},
                        }
                    ]
                }
            )
        )
    )

    outcome = adapter.generate(_request(config))
    assert outcome.kind == "invalid_output"
    assert outcome.error_category == "malformed_json"


def test_gemini_ignores_thought_parts_when_extracting_output() -> None:
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response(
                {
                    "candidates": [
                        {
                            "finishReason": "STOP",
                            "content": {
                                "parts": [
                                    {"thought": True, "text": '{"label":"thought"}'},
                                    {"text": '{"label":"answer"}'},
                                ]
                            },
                        }
                    ]
                }
            )
        )
    )
    outcome = adapter.generate(_request())
    assert outcome.kind == "success"
    assert outcome.output == {"label": "answer"}


def test_gemini_thought_only_response_is_invalid_output() -> None:
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response(
                {
                    "candidates": [
                        {
                            "finishReason": "STOP",
                            "content": {
                                "parts": [{"thought": True, "text": '{"label":"thought"}'}]
                            },
                        }
                    ]
                }
            )
        )
    )
    outcome = adapter.generate(_request())
    assert outcome.kind == "invalid_output"
    assert outcome.error_category == "missing_content"


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (
            {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "rate limit"}},
            "retryable",
        ),
        (
            {"error": {"code": "rate_limit_exceeded", "message": "slow down"}},
            "retryable",
        ),
        (
            {"error": {"code": 429, "message": "Billing account required for this request."}},
            "fatal",
        ),
        (
            {"error": {"code": 429, "message": "Daily limit exceeded."}},
            "fatal",
        ),
        (
            {
                "error": {
                    "code": 429,
                    "status": "RESOURCE_EXHAUSTED",
                    "message": "Quota exceeded for a daily quota.",
                    "details": [
                        {
                            "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                            "violations": [
                                {
                                    "quotaId": "GenerateRequestsPerDayPerProjectPerModel-FreeTier",
                                    "quotaMetric": (
                                        "generativelanguage.googleapis.com/"
                                        "generate_content_free_tier_requests"
                                    ),
                                }
                            ],
                        },
                        {
                            "@type": "type.googleapis.com/google.rpc.RetryInfo",
                            "retryDelay": "45s",
                        },
                    ],
                }
            },
            "fatal",
        ),
        (
            {
                "error": {
                    "code": 429,
                    "status": "RESOURCE_EXHAUSTED",
                    "message": "Quota exceeded for a per-minute quota.",
                    "details": [
                        {
                            "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                            "violations": [
                                {
                                    "quotaId": (
                                        "GenerateContentInputTokensPerModelPerMinute-FreeTier"
                                    ),
                                    "quotaMetric": (
                                        "generativelanguage.googleapis.com/"
                                        "generate_content_free_tier_input_token_count"
                                    ),
                                }
                            ],
                        }
                    ],
                }
            },
            "retryable",
        ),
        (
            {
                "error": {
                    "code": 429,
                    "status": "RESOURCE_EXHAUSTED",
                    "message": "Resource has been exhausted.",
                    "details": [
                        {
                            "@type": "type.googleapis.com/google.rpc.RetryInfo",
                            "retryDelay": "1s",
                        }
                    ],
                }
            },
            "fatal",
        ),
        ({"message": "429"}, "fatal"),
    ],
)
def test_gemini_429_body_classification(
    monkeypatch: pytest.MonkeyPatch,
    payload: dict[str, Any],
    expected: str,
) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "key")
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response(payload, 429, **{"Retry-After": "7"})
        )
    )
    if expected == "fatal":
        with pytest.raises(AiProviderError):
            adapter.generate(_request())
    else:
        outcome = adapter.generate(_request())
        assert outcome.kind == expected
        assert outcome.retry_after_seconds == 7


def test_gemini_429_retry_info_delay_is_returned_and_http_hint_cannot_shorten_it() -> None:
    payload = {
        "error": {
            "code": 429,
            "status": "RESOURCE_EXHAUSTED",
            "details": [
                {
                    "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                    "violations": [{"quotaId": "GenerateContentPerMinute"}],
                },
                {
                    "@type": "type.googleapis.com/google.rpc.RetryInfo",
                    "retryDelay": "45.250s",
                },
            ],
        }
    }
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response(payload, 429, **{"Retry-After": "7"})
        )
    )
    outcome = adapter.generate(_request())
    assert outcome.kind == "retryable"
    assert outcome.retry_after_seconds == 45.25


def test_gemini_unclassified_429_is_fatal() -> None:
    adapter = GeminiAdapter(transport=httpx.MockTransport(lambda request: _response({}, 429)))

    with pytest.raises(AiProviderError):
        adapter.generate(_request())


def test_gemini_invalid_retry_info_delay_falls_back_to_backoff() -> None:
    payload = {
        "error": {
            "code": 429,
            "status": "RESOURCE_EXHAUSTED",
            "details": [
                {
                    "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                    "violations": [{"quotaId": "GenerateContentPerMinute"}],
                },
                {
                    "@type": "type.googleapis.com/google.rpc.RetryInfo",
                    "retryDelay": "45",
                },
            ],
        }
    }
    adapter = GeminiAdapter(transport=httpx.MockTransport(lambda request: _response(payload, 429)))
    outcome = adapter.generate(_request())
    assert outcome.kind == "retryable"
    assert outcome.retry_after_seconds is None


def test_gemini_retry_info_delay_is_honored_but_capped_by_retry_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from drt.engine.sync import _generate_ai_with_policy

    responses = iter(
        [
            _response(
                {
                    "error": {
                        "code": 429,
                        "status": "RESOURCE_EXHAUSTED",
                        "details": [
                            {
                                "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                                "violations": [{"quotaId": "GenerateContentPerMinute"}],
                            },
                            {
                                "@type": "type.googleapis.com/google.rpc.RetryInfo",
                                "retryDelay": "45s",
                            },
                        ],
                    }
                },
                429,
            ),
            _response(
                {
                    "candidates": [
                        {
                            "finishReason": "STOP",
                            "content": {"parts": [{"text": '{"label":"ok"}'}]},
                        }
                    ]
                }
            ),
        ]
    )
    adapter = GeminiAdapter(transport=httpx.MockTransport(lambda request: next(responses)))
    sleeps: list[float] = []
    monkeypatch.setattr("drt.engine.sync.time.sleep", sleeps.append)

    class _Limiter:
        def acquire(self) -> None:
            pass

    retry = SimpleNamespace(
        max_attempts=2,
        initial_backoff=1.0,
        backoff_multiplier=2.0,
        max_backoff=10.0,
    )
    outcome = _generate_ai_with_policy(adapter, _request(), retry, _Limiter())
    assert outcome.kind == "success"
    assert sleeps == [10.0]


def test_gemini_daily_quota_is_not_retried_by_engine(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from drt.engine.sync import _generate_ai_with_policy

    calls = 0
    payload = {
        "error": {
            "code": 429,
            "status": "RESOURCE_EXHAUSTED",
            "message": "Quota exceeded for a daily limit.",
            "details": [
                {
                    "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                    "violations": [{"quotaId": "GenerateRequestsPerDayPerProject"}],
                },
                {
                    "@type": "type.googleapis.com/google.rpc.RetryInfo",
                    "retryDelay": "1s",
                },
            ],
        }
    }

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return _response(payload, 429)

    class _Limiter:
        def acquire(self) -> None:
            pass

    retry = SimpleNamespace(
        max_attempts=3,
        initial_backoff=1.0,
        backoff_multiplier=2.0,
        max_backoff=10.0,
    )
    monkeypatch.setattr("drt.engine.sync.time.sleep", lambda _: None)
    adapter = GeminiAdapter(transport=httpx.MockTransport(handler))
    with pytest.raises(AiProviderError):
        _generate_ai_with_policy(adapter, _request(), retry, _Limiter())
    assert calls == 1


def test_gemini_usage_metadata_does_not_accept_bool_token_counts() -> None:
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response(
                {
                    "candidates": [
                        {
                            "finishReason": "STOP",
                            "content": {"parts": [{"text": '{"label":"ok"}'}]},
                        }
                    ],
                    "usageMetadata": {
                        "promptTokenCount": True,
                        "candidatesTokenCount": False,
                        "thoughtsTokenCount": True,
                    },
                }
            )
        )
    )
    outcome = adapter.generate(_request())
    assert outcome.kind == "success"
    assert outcome.usage == AiUsage()
    assert adapter.usage_metadata == {"thoughtsTokenCount": 0}


@pytest.mark.parametrize("status_code", [400, 401, 403, 404, 402])
def test_gemini_client_and_billing_errors_are_fatal(status_code: int) -> None:
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(lambda request: _response({}, status_code))
    )
    with pytest.raises(AiProviderError):
        adapter.generate(_request())


def test_gemini_5xx_is_delivery_unknown() -> None:
    adapter = GeminiAdapter(transport=httpx.MockTransport(lambda request: _response({}, 503)))
    outcome = adapter.generate(_request())
    assert outcome.kind == "delivery_unknown"


def test_gemini_count_failure_fails_closed_and_does_not_generate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "key")
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return _response({"notTotalTokens": 12})

    with pytest.raises(RuntimeError, match="refusing to spend"):
        GeminiAdapter(transport=httpx.MockTransport(handler)).estimate_tokens(_request())
    assert calls == 1


@pytest.mark.parametrize("count", [True, False, 1.0, -1, "12", None])
def test_gemini_malformed_token_counts_fail_closed(count: Any) -> None:
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(lambda request: _response({"totalTokens": count}))
    )
    with pytest.raises(RuntimeError, match="refusing to spend"):
        adapter.estimate_tokens(_request())


def test_gemini_count_malformed_json_fails_closed() -> None:
    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, content=b"not-json", request=request)
    )
    with pytest.raises(RuntimeError, match="refusing to spend"):
        GeminiAdapter(transport=transport).estimate_tokens(_request())


def test_gemini_count_rate_limit_is_classifiable_for_engine_retry() -> None:
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response(
                {"error": {"code": "TOO_MANY_REQUESTS", "message": "slow down"}}, 429
            )
        )
    )
    with pytest.raises(AiProviderError) as error:
        adapter.estimate_tokens(_request())
    assert adapter.classify_error(error.value, request_sent=True) == "retryable"


def test_gemini_transport_boundaries_classify_pre_send_and_response_lost() -> None:
    pre_send = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: (_ for _ in ()).throw(httpx.ConnectError("key should not leak"))
        )
    )
    pre_outcome = pre_send.generate(_request())
    assert pre_outcome.kind == "retryable"
    assert pre_send.classify_error(httpx.ConnectError("safe"), request_sent=False) == "retryable"

    response_lost = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: (_ for _ in ()).throw(httpx.ReadTimeout("key should not leak"))
        )
    )
    outcome = response_lost.generate(_request())
    assert outcome.kind == "delivery_unknown"
    assert "key should not leak" not in str(outcome)


def test_gemini_unexpected_transport_exception_is_safe_delivery_unknown() -> None:
    adapter = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: (_ for _ in ()).throw(RuntimeError("provider key leaked"))
        )
    )
    outcome = adapter.generate(_request())
    assert outcome.kind == "delivery_unknown"
    assert "provider key leaked" not in str(outcome)


def test_gemini_key_scrubbing_and_missing_key(monkeypatch: pytest.MonkeyPatch) -> None:
    from drt.ai.providers.gemini import _scrub_error_text

    assert "secret-key" not in _scrub_error_text("secret-key in exception", "secret-key")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    with pytest.raises(RuntimeError, match="GEMINI_API_KEY"):
        GeminiAdapter().generate(_request())


def test_gemini_classify_error_is_conservative() -> None:
    adapter = GeminiAdapter()
    assert adapter.classify_error(RuntimeError(), request_sent=False) == "retryable"
    assert adapter.classify_error(RuntimeError(), request_sent=True) == "delivery_unknown"
    assert (
        adapter.classify_error(
            AiProviderError("safe", request_sent=True, status_code=429), request_sent=True
        )
        == "retryable"
    )
    fatal = AiProviderError("safe", request_sent=True, status_code=401)
    assert adapter.classify_error(fatal, request_sent=True) == "fatal"
    adapter.report_usage(AiUsage(input_tokens=1, output_tokens=2))


def test_gemini_ensure_available_validates_key_and_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "key")
    GeminiAdapter().ensure_available(_config())
    with pytest.raises(ValueError, match="minLength"):
        GeminiAdapter().ensure_available(_config(output_schema={"type": "object", "minLength": 1}))


def test_gemini_schema_and_response_edge_cases() -> None:
    from drt.ai.providers.gemini import _validate_schema

    with pytest.raises(ValueError, match="valid JSON Schema"):
        _validate_schema({"type": "not-a-schema-type"})

    no_text = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: _response(
                {
                    "candidates": [
                        {
                            "finishReason": "STOP",
                            "content": {"parts": [{"inlineData": {"data": "x"}}]},
                        }
                    ]
                }
            )
        )
    )
    assert no_text.generate(_request()).error_category == "missing_content"

    malformed_response = GeminiAdapter(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, content=b"not-json", request=request)
        )
    )
    assert malformed_response.generate(_request()).error_category == "malformed_response"

    non_object_response = GeminiAdapter(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[]))
    )
    assert non_object_response.generate(_request()).error_category == "invalid_output"
