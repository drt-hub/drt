"""Unit tests for the Pipedrive destination (#1183).

Pipedrive has no native upsert, so the destination searches first
(GET /persons/search with exact_match) and then PATCHes the match or POSTs a
new person. A local HTTP server stands in for Pipedrive: no network, no real token.
"""

from __future__ import annotations

import json
import logging
from typing import Any

import httpx
import pytest
from pytest_httpserver import HTTPServer

from drt.config.models import (
    PipedriveDestinationConfig,
    RateLimitConfig,
    RetryConfig,
    SyncOptions,
)
from drt.destinations.base import MatchPolicyCapable
from drt.destinations.pipedrive import PipedriveDestination, _build_non_person_payload
from tests.http_fault_injection import (
    BlindCreateFaultHarness,
    FaultMode,
    install_mock_transport,
)

_RECORD = {"name": "Ada Lovelace", "email": "ada@example.com"}
_SEARCH = "/api/v2/persons/search"
_PERSONS = "/api/v2/persons"


def _config(**overrides: Any) -> PipedriveDestinationConfig:
    data: dict[str, Any] = {"type": "pipedrive", "api_token": "test-token"}
    data.update(overrides)
    return PipedriveDestinationConfig(**data)


def _options(match_policy: str = "upsert", **overrides: Any) -> SyncOptions:
    data: dict[str, Any] = {
        "match_policy": match_policy,
        "rate_limit": RateLimitConfig(requests_per_second=0),
        "retry": RetryConfig(max_attempts=1, initial_backoff=0.0, backoff_multiplier=1.0),
        "on_error": "skip",
    }
    data.update(overrides)
    return SyncOptions(**data)


def _use_server(httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch) -> None:
    import drt.destinations.pipedrive as pipedrive_module

    monkeypatch.setattr(pipedrive_module, "_PIPEDRIVE_API", httpserver.url_for("/api/v2"))


def _search_result(*ids: int) -> dict[str, Any]:
    return {
        "success": True,
        "data": {
            "items": [{"result_score": 1.0, "item": {"id": i, "type": "person"}} for i in ids]
        },
    }


def _calls(httpserver: HTTPServer) -> list[tuple[str, str]]:
    return [(request.method, request.path) for request, _response in httpserver.log]


def _fault_search_response(
    request: httpx.Request, harness: BlindCreateFaultHarness
) -> httpx.Response:
    if request.method == "GET" and request.url.path == "/api/v2/persons/search":
        term = request.url.params["term"]
        ids = [
            int(person["id"])
            for person in harness.remote_objects
            if person.get("emails", [{}])[0].get("value") == term
        ]
        return httpx.Response(200, json=_search_result(*ids), request=request)
    if request.method == "PATCH" and request.url.path.startswith("/api/v2/persons/"):
        return httpx.Response(200, json={"success": True, "data": {}}, request=request)
    raise AssertionError(f"unexpected request: {request.method} {request.url}")


def _fault_harness(mode: FaultMode) -> BlindCreateFaultHarness:
    return BlindCreateFaultHarness(
        "/api/v2/persons",
        mode=mode,
        fallback=_fault_search_response,
        create_response=lambda request, object_id: httpx.Response(
            201,
            json={"success": True, "data": {"id": object_id}},
            request=request,
        ),
    )


def test_pipedrive_declares_match_policy_capability() -> None:
    dest = PipedriveDestination()
    assert isinstance(dest, MatchPolicyCapable)
    assert dest.supported_match_policies() == frozenset({"upsert", "update_only", "create_only"})


def test_empty_batch_sends_nothing(httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch) -> None:
    _use_server(httpserver, monkeypatch)
    result = PipedriveDestination().load([], _config(), _options())
    assert (result.success, result.skipped, result.failed) == (0, 0, 0)
    assert httpserver.log == []


def test_missing_token_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PIPEDRIVE_TEST_UNSET_TOKEN", raising=False)
    config = _config(api_token=None, api_token_env="PIPEDRIVE_TEST_UNSET_TOKEN")
    with pytest.raises(ValueError, match="Pipedrive"):
        PipedriveDestination().load([_RECORD], config, _options())


def test_search_uses_exact_match_and_the_token_header(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    _use_server(httpserver, monkeypatch)

    PipedriveDestination().load([_RECORD], _config(), _options())

    search_request, _ = httpserver.log[0]
    assert search_request.args["term"] == "ada@example.com"
    assert search_request.args["fields"] == "email"
    assert search_request.args["exact_match"] == "true"
    assert search_request.headers["x-api-token"] == "test-token"


def test_creates_person_when_search_finds_nothing(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([_RECORD], _config(), _options())

    assert (result.success, result.skipped, result.failed) == (1, 0, 0)
    assert _calls(httpserver) == [("GET", _SEARCH), ("POST", _PERSONS)]


@pytest.mark.parametrize("mode", ["commit-then-drop", "commit-then-5xx"])
@pytest.mark.parametrize("match_policy", ["upsert", "create_only"])
def test_create_commit_then_failure_reconciles_without_duplicate(
    monkeypatch: pytest.MonkeyPatch, mode: FaultMode, match_policy: str
) -> None:
    harness = _fault_harness(mode)
    install_mock_transport(monkeypatch, harness)
    seen = _spy_limiters(monkeypatch)

    result = PipedriveDestination().load(
        [_RECORD],
        _config(base_url="https://fault.test/api/v2"),
        _options(
            match_policy,
            retry=RetryConfig(max_attempts=2, initial_backoff=0.0),
        ),
    )

    assert (result.success, result.skipped, result.failed) == (1, 0, 0)
    assert result.row_errors == []
    assert harness.create_attempts == 1
    assert len(harness.remote_objects) == 1
    expected_requests = [
        ("GET", "/api/v2/persons/search"),
        ("POST", "/api/v2/persons"),
        ("GET", "/api/v2/persons/search"),
    ]
    if match_policy == "upsert":
        expected_requests.append(("PATCH", "/api/v2/persons/1"))
    assert [(request.method, request.url.path) for request in harness.requests] == expected_requests
    assert seen["search"].acquired == 2  # initial lookup and reconciliation lookup
    assert seen["write"].acquired == (2 if match_policy == "upsert" else 1)


@pytest.mark.parametrize(
    ("mode", "expected_status"),
    [("commit-then-drop", None), ("commit-then-5xx", 503)],
)
def test_create_reconciliation_miss_fails_closed_with_one_remote_person(
    monkeypatch: pytest.MonkeyPatch,
    mode: FaultMode,
    expected_status: int | None,
) -> None:
    harness = _fault_harness(mode)

    def search_stays_stale(
        request: httpx.Request, _harness: BlindCreateFaultHarness
    ) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        raise AssertionError(f"unexpected request: {request.method} {request.url}")

    harness.fallback = search_stays_stale
    install_mock_transport(monkeypatch, harness)

    result = PipedriveDestination().load(
        [_RECORD],
        _config(base_url="https://fault.test/api/v2"),
        _options(retry=RetryConfig(max_attempts=3, initial_backoff=0.0)),
    )

    assert (result.success, result.skipped, result.failed) == (0, 0, 1)
    assert result.row_errors[0].http_status == expected_status
    assert "delivery is unknown" in result.row_errors[0].error_message
    assert "refused a second POST" in result.row_errors[0].error_message
    assert harness.create_attempts == 1
    assert len(harness.remote_objects) == 1


@pytest.mark.parametrize(
    ("on_error", "expected_success", "expected_creates"),
    [("skip", 1, 2), ("fail", 0, 1)],
)
def test_delivery_unknown_row_error_honors_on_error_without_skip_credit(
    monkeypatch: pytest.MonkeyPatch,
    on_error: str,
    expected_success: int,
    expected_creates: int,
) -> None:
    harness = _fault_harness("commit-then-drop")

    def search_stays_stale(
        request: httpx.Request, _harness: BlindCreateFaultHarness
    ) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        raise AssertionError(f"unexpected request: {request.method} {request.url}")

    harness.fallback = search_stays_stale
    install_mock_transport(monkeypatch, harness)
    records = [_RECORD, {"name": "Grace Hopper", "email": "grace@example.com"}]

    result = PipedriveDestination().load(
        records,
        _config(base_url="https://fault.test/api/v2"),
        _options(
            on_error=on_error,
            retry=RetryConfig(max_attempts=2, initial_backoff=0.0),
        ),
    )

    assert (result.success, result.skipped, result.failed) == (expected_success, 0, 1)
    assert len(result.row_errors) == 1
    assert harness.create_attempts == expected_creates
    assert len(harness.remote_objects) == expected_creates


def test_retry_creates_true_restores_blind_replay_with_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    harness = _fault_harness("commit-then-drop")

    def search_stays_stale(
        request: httpx.Request, _harness: BlindCreateFaultHarness
    ) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        raise AssertionError(f"unexpected request: {request.method} {request.url}")

    harness.fallback = search_stays_stale
    install_mock_transport(monkeypatch, harness)
    caplog.set_level(logging.WARNING, logger="drt.destinations.pipedrive")

    result = PipedriveDestination().load(
        [_RECORD],
        _config(base_url="https://fault.test/api/v2", retry_creates=True),
        _options(retry=RetryConfig(max_attempts=2, initial_backoff=0.0)),
    )

    assert (result.success, result.skipped, result.failed) == (1, 0, 0)
    assert harness.create_attempts == 2
    assert len(harness.remote_objects) == 2
    assert "duplicate person risk" in caplog.text


def test_multiple_matches_during_reconciliation_are_a_clear_row_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = _fault_harness("commit-then-drop")
    searches = 0

    def duplicate_after_commit(
        request: httpx.Request, state: BlindCreateFaultHarness
    ) -> httpx.Response:
        nonlocal searches
        if request.method != "GET":
            raise AssertionError(f"unexpected request: {request.method} {request.url}")
        searches += 1
        if searches == 1:
            return httpx.Response(200, json=_search_result(), request=request)
        state.remote_objects.append({"id": 99, "emails": [{"value": "ada@example.com"}]})
        return httpx.Response(200, json=_search_result(1, 99), request=request)

    harness.fallback = duplicate_after_commit
    install_mock_transport(monkeypatch, harness)

    result = PipedriveDestination().load(
        [_RECORD],
        _config(base_url="https://fault.test/api/v2"),
        _options(retry=RetryConfig(max_attempts=3, initial_backoff=0.0)),
    )

    assert (result.success, result.skipped, result.failed) == (0, 0, 1)
    assert "multiple persons" in result.row_errors[0].error_message
    assert "[1, 99]" in result.row_errors[0].error_message
    assert harness.create_attempts == 1


def test_429_on_create_is_retried_without_reconciliation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[httpx.Request] = []
    create_attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal create_attempts
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        create_attempts += 1
        if create_attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "0"}, request=request)
        return httpx.Response(201, json={"success": True, "data": {"id": 1}}, request=request)

    install_mock_transport(monkeypatch, handler)
    seen = _spy_limiters(monkeypatch)
    result = PipedriveDestination().load(
        [_RECORD],
        _config(base_url="https://fault.test/api/v2"),
        _options(retry=RetryConfig(max_attempts=2, initial_backoff=0.0)),
    )

    assert (result.success, result.failed) == (1, 0)
    assert create_attempts == 2
    assert [request.method for request in requests] == ["GET", "POST", "POST"]
    assert (seen["search"].acquired, seen["write"].acquired) == (1, 2)


def test_updates_person_when_search_finds_a_match(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result(42))
    httpserver.expect_request(f"{_PERSONS}/42", method="PATCH").respond_with_json(
        {"success": True, "data": {"id": 42}}
    )
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([_RECORD], _config(), _options())

    assert (result.success, result.skipped, result.failed) == (1, 0, 0)
    assert _calls(httpserver) == [("GET", _SEARCH), ("PATCH", f"{_PERSONS}/42")]


def test_update_only_skips_when_no_match_and_never_creates(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([_RECORD], _config(), _options("update_only"))

    assert (result.success, result.skipped, result.failed) == (0, 1, 0)
    assert result.skipped_no_match == 1
    assert _calls(httpserver) == [("GET", _SEARCH)]


def test_create_only_skips_existing_person_and_never_updates(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result(42))
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([_RECORD], _config(), _options("create_only"))

    assert (result.success, result.skipped, result.failed) == (0, 1, 0)
    assert result.skipped_no_match == 1
    assert _calls(httpserver) == [("GET", _SEARCH)]


def test_repeated_match_value_in_one_batch_is_searched_only_once(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    httpserver.expect_request(f"{_PERSONS}/11", method="PATCH").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    _use_server(httpserver, monkeypatch)

    records = [_RECORD, {"name": "Ada L.", "email": "ada@example.com"}]
    result = PipedriveDestination().load(records, _config(), _options())

    assert (result.success, result.skipped, result.failed) == (2, 0, 0)
    assert _calls(httpserver) == [
        ("GET", _SEARCH),
        ("POST", _PERSONS),
        ("PATCH", f"{_PERSONS}/11"),
    ]


@pytest.mark.parametrize(
    ("object_type", "match_field", "record", "path"),
    [
        ("person", "email", {"name": "Ada", "email": "ada@example.com"}, "persons"),
        ("organization", "name", {"name": "Acme"}, "organizations"),
        ("deal", "title", {"title": "Renewal"}, "deals"),
    ],
)
def test_delivery_unknown_key_blocks_a_later_duplicate_without_researching(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    record: dict[str, Any],
    path: str,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        if request.method == "POST":
            raise httpx.ReadError("response dropped after remote commit", request=request)
        raise AssertionError(f"unexpected request: {request.method} {request.url}")

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [record, record.copy()],
        _config(
            base_url="https://fault.test/api/v2",
            object=object_type,
            match_field=match_field,
        ),
        _options(on_error="skip"),
    )

    assert (result.success, result.failed) == (0, 2)
    assert "unknown delivery" in result.row_errors[1].error_message
    assert [(request.method, request.url.path) for request in requests] == [
        ("GET", f"/api/v2/{path}/search"),
        ("POST", f"/api/v2/{path}"),
        ("GET", f"/api/v2/{path}/search"),
    ]


@pytest.mark.parametrize(
    ("object_type", "match_field", "record", "path"),
    [
        ("person", "email", {"name": "Ada", "email": "ada@example.com"}, "persons"),
        ("organization", "name", {"name": "Acme"}, "organizations"),
        ("deal", "title", {"title": "Renewal"}, "deals"),
    ],
)
def test_reconciliation_failure_latches_key_without_a_second_post(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    record: dict[str, Any],
    path: str,
) -> None:
    requests: list[httpx.Request] = []
    searches = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal searches
        requests.append(request)
        if request.method == "GET":
            searches += 1
            if searches == 1:
                return httpx.Response(200, json=_search_result(), request=request)
            raise httpx.ReadError("reconciliation GET failed", request=request)
        if request.method == "POST":
            raise httpx.ReadError("response dropped after remote commit", request=request)
        raise AssertionError(f"unexpected request: {request.method} {request.url}")

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [record, record.copy()],
        _config(
            base_url="https://fault.test/api/v2",
            object=object_type,
            match_field=match_field,
        ),
        _options(retry=RetryConfig(max_attempts=1, initial_backoff=0.0)),
    )

    assert (result.success, result.failed) == (0, 2)
    assert "delivery is unknown" in result.row_errors[0].error_message
    assert "unknown delivery" in result.row_errors[1].error_message
    assert [(request.method, request.url.path) for request in requests] == [
        ("GET", f"/api/v2/{path}/search"),
        ("POST", f"/api/v2/{path}"),
        ("GET", f"/api/v2/{path}/search"),
    ]


@pytest.mark.parametrize(
    ("object_type", "match_field", "record", "path"),
    [
        ("person", "email", {"name": "Ada", "email": "ada@example.com"}, "persons"),
        ("organization", "name", {"name": "Acme"}, "organizations"),
        ("deal", "title", {"title": "Renewal"}, "deals"),
    ],
)
def test_non_retryable_create_4xx_clears_key_for_a_later_retry(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    record: dict[str, Any],
    path: str,
) -> None:
    requests: list[httpx.Request] = []
    creates = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal creates
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        if request.method == "POST":
            creates += 1
            if creates == 1:
                return httpx.Response(400, json={"error": "invalid field"}, request=request)
            return httpx.Response(201, json={"success": True, "data": {"id": 7}}, request=request)
        raise AssertionError(f"unexpected request: {request.method} {request.url}")

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [record, record.copy()],
        _config(
            base_url="https://fault.test/api/v2",
            object=object_type,
            match_field=match_field,
        ),
        _options(retry=RetryConfig(max_attempts=1, initial_backoff=0.0)),
    )

    assert (result.success, result.failed) == (1, 1)
    assert result.row_errors[0].http_status == 400
    assert creates == 2
    assert [(request.method, request.url.path) for request in requests] == [
        ("GET", f"/api/v2/{path}/search"),
        ("POST", f"/api/v2/{path}"),
        ("GET", f"/api/v2/{path}/search"),
        ("POST", f"/api/v2/{path}"),
    ]


@pytest.mark.parametrize(
    ("on_error", "expected_failed", "expected_calls"),
    [("skip", 2, 6), ("fail", 1, 3)],
)
def test_write_failure_becomes_a_row_error(
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
    on_error: str,
    expected_failed: int,
    expected_calls: int,
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": False, "error": "boom"}, status=500
    )
    _use_server(httpserver, monkeypatch)

    records = [_RECORD, {"name": "Grace Hopper", "email": "grace@example.com"}]
    result = PipedriveDestination().load(records, _config(), _options(on_error=on_error))

    assert (result.success, result.failed) == (0, expected_failed)
    assert all(error.http_status == 500 for error in result.row_errors)
    assert len(httpserver.log) == expected_calls


def test_row_error_keeps_only_bounded_documented_pipedrive_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        return httpx.Response(
            400,
            json={
                "success": False,
                "error": "Invalid person",
                "error_info": "See docs",
                "code": "x" * 600,
                "rejected_value": "ada.private@example.com",
            },
            request=request,
        )

    install_mock_transport(monkeypatch, handler)

    result = PipedriveDestination().load(
        [_RECORD], _config(base_url="https://fault.test/api/v2"), _options()
    )

    message = result.row_errors[0].error_message
    assert message.startswith("error: Invalid person; error_info: See docs; code: ")
    assert len(message) == 500
    assert "ada.private@example.com" not in message
    assert "rejected_value" not in message


def test_non_json_error_body_is_not_copied_to_the_row_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, text="proxy rejected ada.private@example.com", request=request)

    install_mock_transport(monkeypatch, handler)

    result = PipedriveDestination().load(
        [_RECORD], _config(base_url="https://fault.test/api/v2"), _options()
    )

    assert result.row_errors[0].error_message == "Pipedrive API request failed (HTTP 400)."


def _body(httpserver: HTTPServer, index: int) -> dict[str, Any]:
    request, _ = httpserver.log[index]
    return json.loads(request.get_data(as_text=True))  # type: ignore[no-any-return]


def test_create_payload_maps_columns_to_pipedrive_fields(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    _use_server(httpserver, monkeypatch)

    record = {"name": "Ada", "email": "ada@example.com", "phone": "555", "abc123": "gold"}
    PipedriveDestination().load([record], _config(), _options())

    assert _body(httpserver, 1) == {
        "name": "Ada",
        "emails": [{"value": "ada@example.com", "primary": True}],
        "phones": [{"value": "555", "primary": True}],
        "custom_fields": {"abc123": "gold"},
    }


def test_update_payload_leaves_out_the_match_field(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result(42))
    httpserver.expect_request(f"{_PERSONS}/42", method="PATCH").respond_with_json(
        {"success": True, "data": {"id": 42}}
    )
    _use_server(httpserver, monkeypatch)

    PipedriveDestination().load([_RECORD], _config(), _options())

    assert _body(httpserver, 1) == {"name": "Ada Lovelace"}


def test_ambiguous_match_is_a_row_error_and_writes_nothing(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result(42, 43))
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([_RECORD], _config(), _options())

    assert (result.success, result.failed) == (0, 1)
    assert "more than one person" in result.row_errors[0].error_message
    assert _calls(httpserver) == [("GET", _SEARCH)]


def test_create_without_a_name_is_a_row_error(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([{"email": "ada@example.com"}], _config(), _options())

    assert (result.success, result.failed) == (0, 1)
    assert "'name' is required" in result.row_errors[0].error_message
    assert _calls(httpserver) == [("GET", _SEARCH)]


def test_record_without_the_match_value_is_a_row_error(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([{"name": "No Email"}], _config(), _options())

    assert (result.success, result.failed) == (0, 1)
    assert httpserver.log == []


def test_unknown_custom_field_key_is_a_row_error_from_the_api(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": False, "error": "Unknown custom field key: bogus_key"}, status=400
    )
    _use_server(httpserver, monkeypatch)

    record = {"name": "Ada", "email": "ada@example.com", "bogus_key": "x"}
    result = PipedriveDestination().load([record], _config(), _options())

    assert (result.success, result.failed) == (0, 1)
    assert result.row_errors[0].http_status == 400
    assert "Unknown custom field key" in result.row_errors[0].error_message
    assert _body(httpserver, 1)["custom_fields"] == {"bogus_key": "x"}  # sent, not dropped


@pytest.mark.parametrize(
    ("on_error", "expected_failed", "expected_calls"), [("skip", 2, 2), ("fail", 1, 1)]
)
def test_ambiguous_match_follows_on_error(
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
    on_error: str,
    expected_failed: int,
    expected_calls: int,
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result(42, 43))
    _use_server(httpserver, monkeypatch)

    records = [_RECORD, {"name": "Grace", "email": "grace@example.com"}]
    result = PipedriveDestination().load(records, _config(), _options(on_error=on_error))

    assert (result.success, result.failed) == (0, expected_failed)
    assert len(httpserver.log) == expected_calls
    assert {method for method, _ in _calls(httpserver)} == {"GET"}  # nothing was written


def test_base_url_override_is_used_and_the_token_stays_out_of_the_url(
    httpserver: HTTPServer,
) -> None:
    httpserver.expect_request("/custom/v2/persons/search", method="GET").respond_with_json(
        _search_result()
    )
    httpserver.expect_request("/custom/v2/persons", method="POST").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    config = _config(base_url=httpserver.url_for("/custom/v2/"))  # trailing slash is tolerated

    result = PipedriveDestination().load([_RECORD], config, _options())

    assert (result.success, result.failed) == (1, 0)
    assert _calls(httpserver) == [
        ("GET", "/custom/v2/persons/search"),
        ("POST", "/custom/v2/persons"),
    ]
    for request, _response in httpserver.log:
        assert request.headers["x-api-token"] == "test-token"
        assert "api_token" not in request.args


def test_create_response_without_an_id_blocks_a_repeat_row(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": True, "data": {}}
    )
    _use_server(httpserver, monkeypatch)

    records = [_RECORD, {"name": "Ada L.", "email": "ADA@example.com"}]
    result = PipedriveDestination().load(records, _config(), _options())

    assert (result.success, result.failed) == (1, 1)
    assert "unknown delivery" in result.row_errors[0].error_message
    assert _calls(httpserver) == [("GET", _SEARCH), ("POST", _PERSONS)]  # no duplicate create


def test_unreadable_search_response_is_a_row_error_and_writes_nothing(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(
        {"success": True, "data": {}}
    )
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([_RECORD], _config(), _options())

    assert (result.success, result.failed) == (0, 1)
    assert "no usable data.items" in result.row_errors[0].error_message
    assert _calls(httpserver) == [("GET", _SEARCH)]


def test_search_item_without_an_id_is_a_row_error_and_writes_nothing(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(
        {"success": True, "data": {"items": [{"result_score": 1.0, "item": {"type": "person"}}]}}
    )
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([_RECORD], _config(), _options())

    assert (result.success, result.failed) == (0, 1)
    assert "invalid item" in result.row_errors[0].error_message
    assert _calls(httpserver) == [("GET", _SEARCH)]


def test_update_with_nothing_but_the_match_column_is_skipped(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result(42))
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([{"email": "ada@example.com"}], _config(), _options())

    assert (result.success, result.skipped, result.failed) == (0, 1, 0)
    assert result.skipped_no_match == 0
    assert _calls(httpserver) == [("GET", _SEARCH)]  # no PATCH was sent


def test_list_valued_phones_drop_empty_entries_and_mark_the_first_primary(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    _use_server(httpserver, monkeypatch)

    record = {"name": "Ada", "email": "ada@example.com", "phones": ["555", "", None, "666"]}
    PipedriveDestination().load([record], _config(), _options())

    assert _body(httpserver, 1)["phones"] == [
        {"value": "555", "primary": True},
        {"value": "666"},
    ]


def test_update_never_sends_contact_lists(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result(42))
    httpserver.expect_request(f"{_PERSONS}/42", method="PATCH").respond_with_json(
        {"success": True, "data": {"id": 42}}
    )
    _use_server(httpserver, monkeypatch)

    record = {
        "name": "Ada",
        "email": "ada@example.com",
        "phone": "555",
        "phones": ["666"],
        "abc123": "gold",
    }
    result = PipedriveDestination().load([record], _config(), _options())

    assert (result.success, result.failed) == (1, 0)
    assert _body(httpserver, 1) == {"name": "Ada", "custom_fields": {"abc123": "gold"}}


@pytest.mark.parametrize(
    ("raw", "expected_term"),
    [
        ([{"value": " Ada@Example.com ", "primary": True}], "Ada@Example.com"),
        (
            [{"value": "first@example.com"}, {"value": "main@example.com", "primary": True}],
            "main@example.com",
        ),
        (["one@example.com", "two@example.com"], "one@example.com"),
        ({"value": "ada@example.com", "primary": True}, "ada@example.com"),
        ("  ada@example.com  ", "ada@example.com"),
    ],
)
def test_structured_match_values_are_reduced_to_one_scalar(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch, raw: Any, expected_term: str
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([{"name": "Ada", "email": raw}], _config(), _options())

    assert (result.success, result.failed) == (1, 0)
    search_request, _ = httpserver.log[0]
    assert search_request.args["term"] == expected_term
    assert _body(httpserver, 1)["emails"] == [{"value": expected_term, "primary": True}]


@pytest.mark.parametrize("raw", [[], [None, ""], {}, {"value": None}, "   "])
def test_empty_structured_match_value_is_a_row_error(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch, raw: Any
) -> None:
    _use_server(httpserver, monkeypatch)

    result = PipedriveDestination().load([{"name": "Ada", "email": raw}], _config(), _options())

    assert (result.success, result.failed) == (0, 1)
    assert httpserver.log == []


def test_known_people_are_remembered_across_load_calls(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    httpserver.expect_request(f"{_PERSONS}/11", method="PATCH").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    _use_server(httpserver, monkeypatch)

    destination = PipedriveDestination()
    first = destination.load([_RECORD], _config(), _options())
    second = destination.load(
        [{"name": "Ada L.", "email": "ADA@example.com"}], _config(), _options()
    )

    assert (first.success, second.success) == (1, 1)
    assert _calls(httpserver) == [
        ("GET", _SEARCH),
        ("POST", _PERSONS),
        ("PATCH", f"{_PERSONS}/11"),
    ]


def test_reset_write_state_forgets_known_people(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    _use_server(httpserver, monkeypatch)

    destination = PipedriveDestination()
    destination.load([_RECORD], _config(), _options())
    destination.reset_write_state(None, None)
    destination.load([_RECORD], _config(), _options())

    assert _calls(httpserver) == [
        ("GET", _SEARCH),
        ("POST", _PERSONS),
        ("GET", _SEARCH),
        ("POST", _PERSONS),
    ]


def test_known_people_are_scoped_by_match_field(
    httpserver: HTTPServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    httpserver.expect_request(_SEARCH, method="GET").respond_with_json(_search_result())
    httpserver.expect_request(_PERSONS, method="POST").respond_with_json(
        {"success": True, "data": {"id": 11}}
    )
    _use_server(httpserver, monkeypatch)

    destination = PipedriveDestination()
    destination.load([_RECORD], _config(), _options())
    destination.load([_RECORD], _config(match_field="name"), _options())

    assert _calls(httpserver) == [
        ("GET", _SEARCH),
        ("POST", _PERSONS),
        ("GET", _SEARCH),
        ("POST", _PERSONS),
    ]


@pytest.mark.parametrize(
    ("object_type", "match_field", "path", "record"),
    [
        (
            "person",
            "email",
            "persons",
            {
                "name": "Ada",
                "email": " ada@example.com ",
            },
        ),
        (
            "organization",
            "name",
            "organizations",
            {"name": " Acme Inc ", "website": "https://acme.example"},
        ),
        (
            "deal",
            "title",
            "deals",
            {"title": " Renewal 2027 ", "status": "open"},
        ),
    ],
)
def test_known_ids_are_scoped_by_resolved_token(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    path: str,
    record: dict[str, Any],
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        return httpx.Response(201, json={"success": True, "data": {"id": 17}}, request=request)

    install_mock_transport(monkeypatch, handler)
    destination = PipedriveDestination()
    base_url = "https://fault.test/api/v2"
    config = _config(base_url=base_url, object=object_type, match_field=match_field)
    destination.load([record], config, _options())
    destination.load(
        [record], config.model_copy(update={"api_token": "different-account-token"}), _options()
    )

    assert [request.method for request in requests] == ["GET", "POST", "GET", "POST"]
    assert [request.url.path for request in requests] == [
        f"/api/v2/{path}/search",
        f"/api/v2/{path}",
        f"/api/v2/{path}/search",
        f"/api/v2/{path}",
    ]


class _CountingLimiter:
    def __init__(self) -> None:
        self.acquired = 0

    def acquire(self) -> None:
        self.acquired += 1


def _spy_limiters(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Replace the shared-limiter lookup so each bucket (and its ceiling) can be observed."""
    import drt.destinations.pipedrive as pipedrive_module

    seen: dict[str, Any] = {"write": _CountingLimiter(), "search": _CountingLimiter(), "calls": []}

    def fake(config: Any, sync_options: Any, **kwargs: Any) -> _CountingLimiter:
        seen["calls"].append(kwargs)
        return seen["search"] if kwargs.get("key_override") else seen["write"]

    monkeypatch.setattr(pipedrive_module, "resolve_rate_limiter", fake)
    return seen


def test_searches_and_writes_have_separate_documented_ceiling_buckets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _spy_limiters(monkeypatch)

    def handler(request: httpx.Request) -> httpx.Response:
        body = _search_result() if request.method == "GET" else {"data": {"id": 9}}
        return httpx.Response(200, json=body, request=request)

    install_mock_transport(monkeypatch, handler)

    result = PipedriveDestination().load(
        [_RECORD], _config(base_url="https://fault.test/api/v2"), _options()
    )

    assert result.success == 1
    search_kwargs = [k for k in seen["calls"] if k.get("key_override")]
    write_kwargs = [k for k in seen["calls"] if not k.get("key_override")]
    assert len(search_kwargs) == 1
    assert len(write_kwargs) == 1
    assert search_kwargs[0]["max_requests_per_second"] <= 5  # 10 requests / 2 s
    assert write_kwargs[0]["max_requests_per_second"] <= 10  # Lite: 20 requests / 2 s
    assert search_kwargs[0]["key_override"].endswith(":search")
    assert (seen["search"].acquired, seen["write"].acquired) == (1, 1)


def test_every_retry_attempt_spends_a_limiter_slot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _spy_limiters(monkeypatch)
    attempts = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            attempts["n"] += 1
            if attempts["n"] == 1:
                return httpx.Response(503, text="busy", request=request)
            return httpx.Response(200, json=_search_result(7), request=request)
        return httpx.Response(200, json={"data": {}}, request=request)

    install_mock_transport(monkeypatch, handler)
    options = _options(
        retry=RetryConfig(max_attempts=2, initial_backoff=0.0, backoff_multiplier=1.0)
    )

    result = PipedriveDestination().load(
        [{**_RECORD, "name": "Ada"}],
        _config(base_url="https://fault.test/api/v2"),
        options,
    )

    assert result.success == 1
    assert attempts["n"] == 2
    assert seen["search"].acquired == 2  # the failed attempt and the retry


@pytest.mark.parametrize(
    ("object_type", "match_field", "term", "path"),
    [
        ("organization", "name", "Acme Inc", "organizations"),
        ("deal", "title", "Renewal 2027", "deals"),
    ],
)
def test_organizations_and_deals_search_then_create_with_documented_fields(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    term: str,
    path: str,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        assert request.method == "POST"
        return httpx.Response(201, json={"success": True, "data": {"id": 17}}, request=request)

    install_mock_transport(monkeypatch, handler)
    record: dict[str, Any]
    if object_type == "organization":
        record = {
            "name": term,
            "owner_id": 3,
            "website": "https://acme.example",
            "custom_hash": "gold",
        }
    else:
        record = {
            "title": term,
            "org_id": 8,
            "stage_id": 4,
            "value": 1200,
            "currency": "USD",
            "custom_hash": "gold",
        }
    config = _config(
        base_url="https://fault.test/api/v2", object=object_type, match_field=match_field
    )

    result = PipedriveDestination().load([record], config, _options())

    assert (result.success, result.failed) == (1, 0)
    assert [request.url.path for request in requests] == [
        f"/api/v2/{path}/search",
        f"/api/v2/{path}",
    ]
    assert requests[0].url.params["fields"] == match_field
    assert requests[0].url.params["exact_match"] == "true"
    payload = json.loads(requests[1].content)
    assert payload[match_field] == term
    assert payload["custom_fields"] == {"custom_hash": "gold"}


@pytest.mark.parametrize(
    ("object_type", "match_field", "path", "raw", "expected"),
    [
        (
            "organization",
            "name",
            "organizations",
            [{"value": " Acme Inc ", "primary": True}],
            "Acme Inc",
        ),
        (
            "organization",
            "name",
            "organizations",
            {"value": " Acme Inc ", "primary": True},
            "Acme Inc",
        ),
        ("deal", "title", "deals", [{"value": " Renewal 2027 ", "primary": True}], "Renewal 2027"),
        ("deal", "title", "deals", {"value": " Renewal 2027 ", "primary": True}, "Renewal 2027"),
    ],
)
def test_non_person_create_payload_uses_normalized_match_value(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    path: str,
    raw: Any,
    expected: str,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        return httpx.Response(201, json={"success": True, "data": {"id": 17}}, request=request)

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [{match_field: raw}],
        _config(base_url="https://fault.test/api/v2", object=object_type, match_field=match_field),
        _options(),
    )

    assert (result.success, result.failed) == (1, 0)
    assert requests[0].url.params["term"] == expected
    assert json.loads(requests[1].content)[match_field] == expected


def test_deal_update_is_addressed_and_does_not_send_the_match_field(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(42), request=request)
        return httpx.Response(200, json={"success": True, "data": {"id": 42}}, request=request)

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [{"title": "Renewal 2027", "status": "won", "value": 900}],
        _config(base_url="https://fault.test/api/v2", object="deal", match_field="title"),
        _options(),
    )

    assert (result.success, result.failed) == (1, 0)
    assert requests[1].method == "PATCH"
    assert requests[1].url.path == "/api/v2/deals/42"
    assert json.loads(requests[1].content) == {"status": "won", "value": 900}


@pytest.mark.parametrize(
    ("object_type", "match_field", "record", "path", "expected_update"),
    [
        (
            "organization",
            "name",
            {"name": "Secret Organization", "website": "https://example.test"},
            "organizations",
            {"website": "https://example.test"},
        ),
        (
            "deal",
            "title",
            {"title": "Secret Deal", "status": "won", "value": 900},
            "deals",
            {"status": "won", "value": 900},
        ),
    ],
)
def test_non_person_ambiguous_create_reconciles_without_a_duplicate(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    record: dict[str, Any],
    path: str,
    expected_update: dict[str, Any],
) -> None:
    searches = 0
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal searches
        requests.append(request)
        if request.method == "GET":
            searches += 1
            return httpx.Response(
                200,
                json=_search_result() if searches == 1 else _search_result(22),
                request=request,
            )
        if request.method == "POST":
            return httpx.Response(503, json={"error": "temporary"}, request=request)
        return httpx.Response(200, json={"success": True, "data": {"id": 22}}, request=request)

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [record],
        _config(base_url="https://fault.test/api/v2", object=object_type, match_field=match_field),
        _options(retry=RetryConfig(max_attempts=1, initial_backoff=0.0)),
    )

    assert (result.success, result.failed) == (1, 0)
    assert [request.method for request in requests] == ["GET", "POST", "GET", "PATCH"]
    assert requests[-1].url.path == f"/api/v2/{path}/22"
    assert json.loads(requests[-1].content) == expected_update
    assert result.row_errors == []


@pytest.mark.parametrize(
    ("object_type", "match_field", "record", "label"),
    [
        ("organization", "name", {"name": "Stale Organization"}, "organization"),
        ("deal", "title", {"title": "Stale Deal"}, "deal"),
    ],
)
def test_non_person_create_failure_is_reported_after_reconciliation_miss(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    record: dict[str, Any],
    label: str,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        return httpx.Response(503, json={"error": "temporary"}, request=request)

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [record],
        _config(base_url="https://fault.test/api/v2", object=object_type, match_field=match_field),
        _options(retry=RetryConfig(max_attempts=1, initial_backoff=0.0)),
    )

    assert (result.success, result.failed) == (0, 1)
    assert result.row_errors[0].http_status == 503
    assert f"no {label}" in result.row_errors[0].error_message
    assert [request.method for request in requests] == ["GET", "POST", "GET"]


@pytest.mark.parametrize(
    ("object_type", "match_field", "record", "label"),
    [
        ("organization", "name", {"name": "Duplicate Organization"}, "organization"),
        ("deal", "title", {"title": "Duplicate Deal"}, "deal"),
    ],
)
def test_non_person_ambiguous_reconciliation_fails_without_a_second_create(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    record: dict[str, Any],
    label: str,
) -> None:
    requests: list[httpx.Request] = []
    searches = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal searches
        requests.append(request)
        if request.method == "GET":
            searches += 1
            ids = () if searches == 1 else (22, 23)
            return httpx.Response(200, json=_search_result(*ids), request=request)
        return httpx.Response(503, json={"error": "temporary"}, request=request)

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [record],
        _config(base_url="https://fault.test/api/v2", object=object_type, match_field=match_field),
        _options(retry=RetryConfig(max_attempts=1, initial_backoff=0.0)),
    )

    assert (result.success, result.failed) == (0, 1)
    assert f"multiple {label}s" in result.row_errors[0].error_message
    assert [request.method for request in requests] == ["GET", "POST", "GET"]


@pytest.mark.parametrize(
    ("object_type", "match_field", "record"),
    [
        ("organization", "name", {"website": "https://example.test"}),
        ("deal", "title", {"status": "won"}),
    ],
)
def test_non_person_missing_match_value_is_a_row_error(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    record: dict[str, Any],
) -> None:
    requests: list[httpx.Request] = []
    install_mock_transport(
        monkeypatch,
        lambda request: requests.append(request) or httpx.Response(500, request=request),
    )

    result = PipedriveDestination().load(
        [record],
        _config(base_url="https://fault.test/api/v2", object=object_type, match_field=match_field),
        _options(),
    )

    assert (result.success, result.failed) == (0, 1)
    assert f"match_field '{match_field}'" in result.row_errors[0].error_message
    assert requests == []


@pytest.mark.parametrize(
    ("object_type", "match_field", "policy", "ids"),
    [
        ("organization", "name", "update_only", ()),
        ("deal", "title", "update_only", ()),
        ("organization", "name", "create_only", (22,)),
        ("deal", "title", "create_only", (22,)),
    ],
)
def test_non_person_match_policy_skips_without_writing(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    policy: str,
    ids: tuple[int, ...],
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.method == "GET"
        return httpx.Response(200, json=_search_result(*ids), request=request)

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [{match_field: "Policy row"}],
        _config(base_url="https://fault.test/api/v2", object=object_type, match_field=match_field),
        _options(policy),
    )

    assert (result.success, result.skipped, result.skipped_no_match, result.failed) == (0, 1, 1, 0)
    assert [request.method for request in requests] == ["GET"]


@pytest.mark.parametrize(
    ("object_type", "match_field", "path"),
    [
        ("organization", "name", "organizations"),
        ("deal", "title", "deals"),
    ],
)
def test_non_person_ambiguous_existing_match_fails_before_writing(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    path: str,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=_search_result(22, 23), request=request)

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [{match_field: "Ambiguous row"}],
        _config(base_url="https://fault.test/api/v2", object=object_type, match_field=match_field),
        _options(),
    )

    assert (result.success, result.failed) == (0, 1)
    assert "Refusing to guess" in result.row_errors[0].error_message
    assert requests[0].url.path == f"/api/v2/{path}/search"
    assert len(requests) == 1


@pytest.mark.parametrize(
    ("object_type", "match_field", "path"),
    [
        ("organization", "name", "organizations"),
        ("deal", "title", "deals"),
    ],
)
def test_non_person_update_with_only_match_field_is_skipped(
    monkeypatch: pytest.MonkeyPatch,
    object_type: str,
    match_field: str,
    path: str,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=_search_result(22), request=request)

    install_mock_transport(monkeypatch, handler)
    result = PipedriveDestination().load(
        [{match_field: "No changes"}],
        _config(base_url="https://fault.test/api/v2", object=object_type, match_field=match_field),
        _options(),
    )

    assert (result.success, result.skipped, result.failed) == (0, 1, 0)
    assert requests[0].url.path == f"/api/v2/{path}/search"
    assert len(requests) == 1


@pytest.mark.parametrize(
    ("object_type", "match_field"),
    [("organization", "name"), ("deal", "title")],
)
def test_non_person_missing_create_id_blocks_a_repeat_row(
    monkeypatch: pytest.MonkeyPatch, object_type: str, match_field: str
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "GET":
            return httpx.Response(200, json=_search_result(), request=request)
        return httpx.Response(201, json={"success": True, "data": {}}, request=request)

    install_mock_transport(monkeypatch, handler)
    record = {match_field: "No response id"}
    result = PipedriveDestination().load(
        [record, record],
        _config(base_url="https://fault.test/api/v2", object=object_type, match_field=match_field),
        _options(),
    )

    assert (result.success, result.failed) == (1, 1)
    assert "unknown delivery" in result.row_errors[0].error_message
    assert [request.method for request in requests] == ["GET", "POST"]


@pytest.mark.parametrize(("object_type", "required"), [("organization", "name"), ("deal", "title")])
def test_non_person_create_payload_validates_required_entity_field(
    object_type: str, required: str
) -> None:
    with pytest.raises(ValueError, match=f"{required!r}.*required"):
        _build_non_person_payload({}, object_type, creating=True)
