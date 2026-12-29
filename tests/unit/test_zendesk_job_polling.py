"""Zendesk asynchronous bulk-user job polling (#1373)."""

from __future__ import annotations

import json
import threading
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from drt.config.models import (
    RateLimitConfig,
    RetryConfig,
    SyncOptions,
    ZendeskDestinationConfig,
)
from drt.destinations.zendesk import ZendeskDestination
from tests.http_fault_injection import install_mock_transport

_USERS_PATH = "/api/v2/users/create_or_update_many.json"
_ORGANIZATIONS_PATH = "/api/v2/organizations/create_or_update.json"
_JOB_PATH = "/api/v2/job_statuses/job-1.json"


class _AcquireOnlyRateLimiter:
    """A backend implementing only the frozen RateLimiterBackend Protocol."""

    def __init__(self) -> None:
        self.acquire_calls = 0

    def acquire(self) -> None:
        self.acquire_calls += 1

    def tighten_to(self, requests_per_second: float, burst: int | None) -> None:
        del requests_per_second, burst


class _TryAcquireRateLimiter(_AcquireOnlyRateLimiter):
    def __init__(self) -> None:
        super().__init__()
        self.try_acquire_calls = 0

    def try_acquire(self, *, max_wait: float) -> bool:
        assert max_wait > 0
        self.try_acquire_calls += 1
        return True


def _config(**overrides: object) -> ZendeskDestinationConfig:
    data: dict[str, object] = {
        "type": "zendesk",
        "subdomain": "demo",
        "email": "bot@example.com",
        "api_token": "token-123",
    }
    data.update(overrides)
    return ZendeskDestinationConfig(**data)


def _options(on_error: str = "skip") -> SyncOptions:
    return SyncOptions(
        on_error=on_error,
        retry=RetryConfig(max_attempts=2, initial_backoff=0.0, backoff_multiplier=1.0),
        rate_limit=RateLimitConfig(requests_per_second=0),
    )


def _records(count: int) -> list[dict[str, str]]:
    return [
        {
            "name": f"Sensitive User {index}",
            "email": f"private-{index}@example.com",
            "external_id": f"secret-{index}",
        }
        for index in range(count)
    ]


def _blind_records(count: int) -> list[dict[str, str]]:
    return [{"name": f"Blind User {index}"} for index in range(count)]


def _results(count: int, *, failed_at: int | None = None) -> list[dict[str, Any]]:
    return [
        {
            "action": "update",
            "id": 1000 + index,
            "status": "Updated" if index != failed_at else "Failed",
            "success": index != failed_at,
        }
        for index in range(count)
    ]


def _job_response(
    request: httpx.Request,
    status: str,
    *,
    results: list[dict[str, Any]] | None = None,
    include_url: bool = False,
) -> httpx.Response:
    job_status: dict[str, Any] = {
        "id": "job-1",
        "status": status,
        "progress": len(results or []),
        "total": len(results or []),
    }
    if results is not None:
        job_status["results"] = results
    if include_url:
        job_status["url"] = "https://demo.zendesk.com/api/v2/job_statuses/job-1.json"
    return httpx.Response(200, json={"job_status": job_status}, request=request)


@pytest.fixture(autouse=True)
def _no_poll_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("drt.destinations.zendesk.time.sleep", lambda _seconds: None)


def test_poll_timeout_config_defaults_and_validates() -> None:
    assert _config().poll_timeout_seconds == 120
    with pytest.raises(ValidationError, match="poll_timeout_seconds"):
        _config(poll_timeout_seconds=0)


def test_immediate_completed_job_is_verified_without_polling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.method == "POST"
        return _job_response(request, "completed", results=_results(2))

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(2), _config(), _options())

    assert (result.success, result.failed) == (2, 0)
    assert [request.method for request in requests] == ["POST"]


def test_queued_job_polls_fallback_url_until_completed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    poll_statuses = ["working", "completed"]
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "POST":
            return _job_response(request, "queued")
        assert request.url.path == _JOB_PATH
        status = poll_statuses.pop(0)
        return _job_response(
            request,
            status,
            results=_results(2) if status == "completed" else None,
        )

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(2), _config(), _options())

    assert (result.success, result.failed) == (2, 0)
    assert [request.method for request in requests] == ["POST", "GET", "GET"]


@pytest.mark.parametrize("on_error", ["skip", "fail"])
def test_frozen_rate_limiter_fails_closed_before_post_without_threads(
    monkeypatch: pytest.MonkeyPatch,
    on_error: str,
) -> None:
    limiter = _AcquireOnlyRateLimiter()
    monkeypatch.setattr(
        "drt.destinations.zendesk.resolve_rate_limiter",
        lambda *_args, **_kwargs: limiter,
    )
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        raise AssertionError("a frozen rate limiter must be rejected before any POST")

    install_mock_transport(monkeypatch, handler)
    records = _records(2)
    thread_count = threading.active_count()
    result = ZendeskDestination().load(records, _config(), _options(on_error))

    assert threading.active_count() == thread_count
    assert limiter.acquire_calls == 0
    assert requests == []
    assert result.success == 0
    assert result.failed == (2 if on_error == "skip" else 1)
    assert result.skipped == (0 if on_error == "skip" else 1)
    assert result.unattempted == ([] if on_error == "skip" else [1])
    assert {error.error_message for error in result.row_errors} == {
        "Zendesk user polling requires the optional DeadlineAwareRateLimiter.try_acquire "
        "capability; use the built-in limiter or implement try_acquire on the custom "
        "rate-limiter backend."
    }


def test_polling_supports_custom_deadline_aware_rate_limiter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    limiter = _TryAcquireRateLimiter()
    monkeypatch.setattr(
        "drt.destinations.zendesk.resolve_rate_limiter",
        lambda *_args, **_kwargs: limiter,
    )
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "POST":
            return _job_response(request, "queued", include_url=True)
        return _job_response(request, "completed", results=_results(1))

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(1), _config(), _options())

    assert (result.success, result.failed) == (1, 0)
    assert limiter.acquire_calls == 1
    assert limiter.try_acquire_calls == 1
    assert [request.method for request in requests] == ["POST", "GET"]


def test_failed_job_fails_the_whole_chunk(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return _job_response(request, "failed")

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(3), _config(), _options())

    assert (result.success, result.failed) == (0, 3)
    assert {error.http_status for error in result.row_errors} == {None}
    assert all("status failed" in error.error_message for error in result.row_errors)
    assert all("cannot be attributed" in error.error_message for error in result.row_errors)


def test_one_failed_result_fails_all_one_hundred_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return _job_response(request, "completed", results=_results(100, failed_at=47))

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(100), _config(), _options())

    assert (result.success, result.failed) == (0, 100)
    assert len(result.row_errors) == 100
    assert len({error.error_message for error in result.row_errors}) == 1
    assert "contained a failed result" in result.row_errors[0].error_message
    assert all("delivery is unknown" not in error.error_message for error in result.row_errors)


def test_blind_chunk_with_a_failed_result_is_delivery_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return _job_response(request, "completed", results=_results(2, failed_at=1))

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_blind_records(2), _config(), _options())

    assert (result.success, result.failed) == (0, 2)
    assert requests and [request.method for request in requests] == ["POST"]
    assert all("delivery is unknown" in error.error_message for error in result.row_errors)
    assert all("rows may already exist" in error.error_message for error in result.row_errors)
    assert all(
        "must be verified before manual replay" in error.error_message
        for error in result.row_errors
    )
    assert all(
        "destination.retry_creates: true" in error.error_message for error in result.row_errors
    )


def test_blind_chunk_with_a_failed_job_is_delivery_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return _job_response(request, "failed")

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_blind_records(2), _config(), _options())

    assert (result.success, result.failed) == (0, 2)
    assert [request.method for request in requests] == ["POST"]
    assert all("delivery is unknown" in error.error_message for error in result.row_errors)
    assert all("rows may already exist" in error.error_message for error in result.row_errors)


@pytest.mark.parametrize("result_count", [0, 1])
def test_blind_chunk_with_missing_or_short_results_is_delivery_unknown(
    monkeypatch: pytest.MonkeyPatch,
    result_count: int,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        results = None if result_count == 0 else _results(result_count)
        return _job_response(request, "completed", results=results)

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_blind_records(2), _config(), _options())

    assert (result.success, result.failed) == (0, 2)
    assert all("delivery is unknown" in error.error_message for error in result.row_errors)


def test_retry_creates_restores_blind_terminal_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return _job_response(request, "completed", results=_results(2, failed_at=1))

    install_mock_transport(monkeypatch, handler)
    caplog.set_level("WARNING")
    result = ZendeskDestination().load(_blind_records(2), _config(retry_creates=True), _options())

    assert (result.success, result.failed) == (0, 2)
    assert all("contained a failed result" in error.error_message for error in result.row_errors)
    assert all("delivery is unknown" not in error.error_message for error in result.row_errors)
    assert "retry_creates=true" in caplog.text


@pytest.mark.parametrize("result_count", [0, 1])
def test_missing_or_short_results_are_unverifiable(
    monkeypatch: pytest.MonkeyPatch,
    result_count: int,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        results = None if result_count == 0 else _results(result_count)
        return _job_response(request, "completed", results=results)

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(2), _config(), _options())

    assert (result.success, result.failed) == (0, 2)
    assert all("results were unverifiable" in error.error_message for error in result.row_errors)


@pytest.mark.parametrize(
    "malformed_item",
    [
        {},
        {"success": True},
        {"action": "update", "id": "1000", "status": "Updated", "success": True},
        {"action": "update", "id": True, "status": "Updated", "success": True},
        {"action": "update", "id": 0, "status": "Updated", "success": True},
        {"action": "update", "id": -1, "status": "Updated", "success": True},
        {"id": 1000, "status": "Updated", "success": True},
        {"action": "update", "id": 1000, "success": True},
        {"action": "", "id": 1000, "status": "Updated", "success": True},
        {"action": 1, "id": 1000, "status": "Updated", "success": True},
        {"action": "update", "id": 1000, "status": "   ", "success": True},
        {"action": "update", "id": 1000, "status": 1, "success": True},
        ["not", "a", "result"],
        "not a result",
        None,
        {"action": "update", "id": 1000, "status": "Updated", "success": "true"},
        {"action": "update", "id": 1000, "status": "Updated", "success": 1},
    ],
    ids=[
        "empty-dict",
        "success-only",
        "string-id",
        "bool-id",
        "zero-id",
        "negative-id",
        "missing-action",
        "missing-status",
        "empty-action",
        "integer-action",
        "blank-status",
        "integer-status",
        "list-item",
        "string-item",
        "null-item",
        "string-success",
        "integer-success",
    ],
)
def test_malformed_result_item_makes_the_whole_chunk_unverifiable(
    monkeypatch: pytest.MonkeyPatch,
    malformed_item: Any,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return _job_response(request, "completed", results=[_results(1)[0], malformed_item])

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(1), _config(), _options())

    assert (result.success, result.failed) == (0, 1)
    assert len({error.error_message for error in result.row_errors}) == 1
    assert all("results were unverifiable" in error.error_message for error in result.row_errors)


def test_poll_timeout_is_delivery_unknown_and_does_not_repost(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [0.0]
    monkeypatch.setattr("drt.destinations.zendesk.time.monotonic", lambda: clock[0])
    monkeypatch.setattr(
        "drt.destinations.zendesk.time.sleep",
        lambda seconds: clock.__setitem__(0, clock[0] + seconds),
    )
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return _job_response(request, "queued", include_url=True)

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(
        _records(2),
        _config(poll_timeout_seconds=1),
        _options(),
    )

    assert (result.success, result.failed) == (0, 2)
    assert [request.method for request in requests] == ["POST"]
    assert all("delivery is unknown" in error.error_message for error in result.row_errors)
    assert all("not re-posted" in error.error_message for error in result.row_errors)


def test_rate_limiter_wait_cannot_outlive_poll_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [100.0]
    monkeypatch.setattr("drt.destinations.zendesk.time.monotonic", lambda: clock[0])
    monkeypatch.setattr(
        "drt.destinations.zendesk.time.sleep",
        lambda seconds: clock.__setitem__(0, clock[0] + seconds),
    )
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return _job_response(request, "queued", include_url=True)

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(
        _records(1),
        _config(poll_timeout_seconds=2),
        SyncOptions(
            on_error="skip",
            retry=RetryConfig(max_attempts=10, initial_backoff=1.0),
            rate_limit=RateLimitConfig(requests_per_second=0.01),
        ),
    )

    assert (result.success, result.failed) == (0, 1)
    assert [request.method for request in requests] == ["POST"]
    assert clock[0] == 101.0
    assert "polling timed out" in result.row_errors[0].error_message


def test_poll_retries_stop_before_backoff_would_exceed_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [100.0]
    monkeypatch.setattr("drt.destinations.zendesk.time.monotonic", lambda: clock[0])
    monkeypatch.setattr(
        "drt.destinations.zendesk.time.sleep",
        lambda seconds: clock.__setitem__(0, clock[0] + seconds),
    )
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "POST":
            return _job_response(request, "queued", include_url=True)
        raise httpx.ReadError("persistent poll failure", request=request)

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(
        _records(1),
        _config(poll_timeout_seconds=3),
        SyncOptions(
            on_error="skip",
            retry=RetryConfig(
                max_attempts=100,
                initial_backoff=1.0,
                backoff_multiplier=2.0,
                max_backoff=60.0,
            ),
            rate_limit=RateLimitConfig(requests_per_second=0),
        ),
    )

    assert (result.success, result.failed) == (0, 1)
    assert [request.method for request in requests] == ["POST", "GET", "GET"]
    assert clock[0] == 102.0
    assert "polling timed out" in result.row_errors[0].error_message


def test_poll_response_arriving_after_deadline_is_not_accepted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [100.0]
    monkeypatch.setattr("drt.destinations.zendesk.time.monotonic", lambda: clock[0])
    monkeypatch.setattr(
        "drt.destinations.zendesk.time.sleep",
        lambda seconds: clock.__setitem__(0, clock[0] + seconds),
    )
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "POST":
            return _job_response(request, "queued", include_url=True)
        clock[0] += 2.0
        return _job_response(request, "completed", results=_results(1))

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(
        _records(1),
        _config(poll_timeout_seconds=2),
        _options(),
    )

    assert (result.success, result.failed) == (0, 1)
    assert [request.method for request in requests] == ["POST", "GET"]
    assert "polling timed out" in result.row_errors[0].error_message


def test_poll_transport_error_retries_the_idempotent_get(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[httpx.Request] = []
    poll_attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal poll_attempts
        requests.append(request)
        if request.method == "POST":
            return _job_response(request, "queued", include_url=True)
        poll_attempts += 1
        if poll_attempts == 1:
            raise httpx.ReadError("temporary poll failure", request=request)
        return _job_response(request, "completed", results=_results(2))

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(2), _config(), _options())

    assert (result.success, result.failed) == (2, 0)
    assert [request.method for request in requests] == ["POST", "GET", "GET"]


def test_exhausted_poll_transport_error_is_delivery_unknown_without_repost(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "POST":
            return _job_response(request, "queued", include_url=True)
        raise httpx.ReadError("persistent poll failure", request=request)

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(2), _config(), _options())

    assert (result.success, result.failed) == (0, 2)
    assert [request.method for request in requests] == ["POST", "GET", "GET"]
    assert all("polling failed" in error.error_message for error in result.row_errors)
    assert all("delivery is unknown" in error.error_message for error in result.row_errors)
    assert all("not re-posted" in error.error_message for error in result.row_errors)


@pytest.mark.parametrize(
    ("on_error", "expected_posts", "expected_success", "expected_skipped", "unattempted"),
    [
        ("fail", 1, 0, 1, [100]),
        ("skip", 2, 1, 0, []),
    ],
)
def test_chunk_failure_honors_on_error_across_multiple_chunks(
    monkeypatch: pytest.MonkeyPatch,
    on_error: str,
    expected_posts: int,
    expected_success: int,
    expected_skipped: int,
    unattempted: list[int],
) -> None:
    post_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal post_count
        assert request.method == "POST"
        post_count += 1
        if post_count == 1:
            return _job_response(request, "failed")
        submitted = json.loads(request.content)["users"]
        return _job_response(request, "completed", results=_results(len(submitted)))

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(101), _config(), _options(on_error))

    assert post_count == expected_posts
    assert (result.failed, result.success, result.skipped) == (
        100,
        expected_success,
        expected_skipped,
    )
    assert result.unattempted == unattempted


def test_job_error_messages_never_include_user_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    records = _records(2)

    def handler(request: httpx.Request) -> httpx.Response:
        return _job_response(request, "completed", results=_results(2, failed_at=0))

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(records, _config(), _options())

    for error in result.row_errors:
        for record in records:
            assert record["name"] not in error.error_message
            assert record["email"] not in error.error_message
            assert record["external_id"] not in error.error_message


def test_post_403_keeps_existing_http_error_handling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, text="bulk import not enabled", request=request)

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(2), _config(), _options())

    assert (result.success, result.failed) == (0, 2)
    assert [error.http_status for error in result.row_errors] == [403, 403]
    assert all(error.error_message == "bulk import not enabled" for error in result.row_errors)


def test_organization_path_remains_synchronous(monkeypatch: pytest.MonkeyPatch) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.url.path == _ORGANIZATIONS_PATH
        return httpx.Response(200, json={"organization": {"id": 1}}, request=request)

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(
        [{"name": "Acme", "external_id": "org-1"}],
        _config(object="organization"),
        _options(),
    )

    assert (result.success, result.failed) == (1, 0)
    assert [(request.method, request.url.path) for request in requests] == [
        ("POST", _ORGANIZATIONS_PATH)
    ]


def test_poll_url_on_another_origin_is_never_followed_with_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        if request.method == "POST":
            response = _job_response(request, "queued")
            body = response.json()
            body["job_status"]["url"] = "https://attacker.example/api/v2/job_statuses/job-1.json"
            return httpx.Response(200, json=body, request=request)
        assert request.url.path == _JOB_PATH
        return _job_response(request, "completed", results=_results(2))

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(2), _config(), _options())

    assert (result.success, result.failed) == (2, 0)
    assert set(hosts) == {"demo.zendesk.com"}


@pytest.mark.parametrize(
    "poll_url",
    [
        "https://demo.zendesk.com:badport/api/v2/job_statuses/job-1.json",
        "https://user:password@demo.zendesk.com/api/v2/job_statuses/job-1.json",
        "ftp://demo.zendesk.com/api/v2/job_statuses/job-1.json",
        "//demo.zendesk.com/api/v2/job_statuses/job-1.json",
        "https://demo.zendesk.com/api/v2/users/job-1.json",
        "https://demo.zendesk．com/api/v2/job_statuses/job-1.json",
        None,
    ],
    ids=[
        "malformed-port",
        "userinfo",
        "wrong-scheme",
        "scheme-relative",
        "wrong-path",
        "unicode-host",
        "none",
    ],
)
def test_unusable_same_origin_poll_url_falls_back_without_reposting(
    monkeypatch: pytest.MonkeyPatch, poll_url: str | None
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "POST":
            response = _job_response(request, "queued")
            body = response.json()
            if poll_url is not None:
                body["job_status"]["url"] = poll_url
            return httpx.Response(200, json=body, request=request)
        assert request.url.path == _JOB_PATH
        return _job_response(request, "completed", results=_results(2))

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(2), _config(), _options())

    assert (result.success, result.failed) == (2, 0)
    assert [request.method for request in requests] == ["POST", "GET"]


def test_unusable_poll_url_without_a_job_id_is_delivery_unknown_without_reposting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        response = _job_response(request, "queued")
        body = response.json()
        body["job_status"] = {
            "id": "not a safe id",
            "status": "queued",
            "url": "https://demo.zendesk.com:badport/api/v2/job_statuses/job-1.json",
        }
        return httpx.Response(200, json=body, request=request)

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(2), _config(), _options())

    assert (result.success, result.failed) == (0, 2)
    assert [request.method for request in requests] == ["POST"]
    assert all("delivery is unknown" in error.error_message for error in result.row_errors)


@pytest.mark.parametrize(
    "job_status",
    [
        {"status": "queued"},
        {"id": "", "status": "queued"},
        {"id": "../../users", "status": "queued"},
        {"id": "job 1", "status": "working", "url": "https://attacker.example/x"},
        {"id": None, "status": "queued", "url": "https://attacker.example/x"},
    ],
    ids=["no-id", "blank-id", "path-traversal-id", "unsafe-id-cross-origin", "none-id"],
)
def test_accepted_job_that_cannot_be_polled_is_delivery_unknown_and_never_reposted(
    monkeypatch: pytest.MonkeyPatch, job_status: dict[str, Any]
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.method == "POST"
        return httpx.Response(200, json={"job_status": job_status}, request=request)

    install_mock_transport(monkeypatch, handler)
    result = ZendeskDestination().load(_records(2), _config(), _options())

    assert (result.success, result.failed) == (0, 2)
    assert [request.method for request in requests] == ["POST"]
    message = result.row_errors[0].error_message
    assert "delivery is unknown" in message
    assert "not re-posted" in message or "was not re-posted" in message
    assert "Sensitive User" not in message and "private-" not in message
