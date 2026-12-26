"""Commit-then-drop coverage for the ADR 0023 create paths (#1307).

The transport records the remote side effect before raising ``ReadError``.  This
is deliberately different from a mock that raises before the request reaches a
server: it exercises the ambiguous-success window the retry policy is meant to
protect.
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from drt.config.models import (
    BearerAuth,
    IntercomDestinationConfig,
    JiraDestinationConfig,
    KlaviyoDestinationConfig,
    LinearDestinationConfig,
    NotionDestinationConfig,
    PipedriveDestinationConfig,
    RateLimitConfig,
    RetryConfig,
    SyncOptions,
    ZendeskDestinationConfig,
)
from drt.destinations.intercom import IntercomDestination
from drt.destinations.jira import JiraDestination
from drt.destinations.klaviyo import KlaviyoDestination
from drt.destinations.linear import LinearDestination
from drt.destinations.notion import NotionDestination
from drt.destinations.pipedrive import PipedriveDestination
from drt.destinations.zendesk import ZendeskDestination
from tests.http_fault_injection import install_mock_transport


def _options() -> SyncOptions:
    return SyncOptions(
        match_policy="upsert",
        on_error="skip",
        retry=RetryConfig(max_attempts=2, initial_backoff=0.0, backoff_multiplier=1.0),
        rate_limit=RateLimitConfig(requests_per_second=0),
    )


def _case(name: str) -> tuple[Any, Any, dict[str, Any], str, str]:
    if name == "notion":
        return (
            NotionDestination(),
            NotionDestinationConfig(
                type="notion",
                database_id="db-1",
                auth=BearerAuth(type="bearer", token="token"),
            ),
            {"name": "Ada"},
            "/v1/pages",
            "blind",
        )
    if name == "linear":
        return (
            LinearDestination(),
            LinearDestinationConfig(
                type="linear",
                team_id="team-1",
                title_template="Issue for {{ row.name }}",
                description_template="Body for {{ row.name }}",
                auth=BearerAuth(type="bearer", token="token"),
            ),
            {"name": "Ada"},
            "/graphql",
            "blind",
        )
    if name == "jira":
        return (
            JiraDestination(),
            JiraDestinationConfig(
                type="jira",
                base_url_env="FAULT_JIRA_BASE_URL",
                email_env="FAULT_JIRA_EMAIL",
                token_env="FAULT_JIRA_TOKEN",
                project_key="OPS",
                summary_template="Issue for {{ row.name }}",
                description_template="Body for {{ row.name }}",
            ),
            {"name": "Ada"},
            "/rest/api/3/issue",
            "blind",
        )
    if name == "zendesk":
        return (
            ZendeskDestination(),
            ZendeskDestinationConfig(
                type="zendesk",
                subdomain="demo",
                email="bot@example.com",
                api_token="token",
            ),
            {"name": "Ada"},
            "/api/v2/users/create_or_update_many.json",
            "blind",
        )
    if name == "intercom":
        return (
            IntercomDestination(),
            IntercomDestinationConfig(
                type="intercom",
                auth=BearerAuth(type="bearer", token="token"),
                properties_template='{"email": "{{ row.email }}", "name": "{{ row.name }}"}',
            ),
            {"email": "ada@example.com", "name": "Ada"},
            "/contacts",
            "reconcile",
        )
    if name == "klaviyo":
        return (
            KlaviyoDestination(),
            KlaviyoDestinationConfig(type="klaviyo", api_key="token"),
            {"email": "ada@example.com"},
            "/api/profiles/",
            "reconcile",
        )
    if name == "pipedrive":
        return (
            PipedriveDestination(),
            PipedriveDestinationConfig(
                type="pipedrive",
                api_token="token",
                base_url="https://fault.test/api/v2",
            ),
            {"name": "Ada", "email": "ada@example.com"},
            "/api/v2/persons",
            "reconcile",
        )
    raise AssertionError(f"unknown destination: {name}")


@pytest.fixture(autouse=True)
def _jira_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FAULT_JIRA_BASE_URL", "https://fault.test")
    monkeypatch.setenv("FAULT_JIRA_EMAIL", "ops@example.com")
    monkeypatch.setenv("FAULT_JIRA_TOKEN", "token")


@pytest.mark.parametrize("name", ["notion", "jira", "linear", "zendesk"])
def test_blind_create_stops_after_a_remote_commit(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination, config, record, path, _ = _case(name)
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        assert request.url.path == path
        attempts += 1
        raise httpx.ReadError("response dropped after remote commit", request=request)

    install_mock_transport(monkeypatch, handler)
    result = destination.load([record], config, _options())

    assert (result.success, result.failed) == (0, 1)
    assert attempts == 1
    assert "delivery is unknown" in result.row_errors[0].error_message


@pytest.mark.parametrize("name", ["intercom", "klaviyo", "pipedrive"])
def test_reconcilable_create_searches_instead_of_posting_again(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination, config, record, create_path, _ = _case(name)
    requests: list[tuple[str, str]] = []
    create_attempts = 0
    committed = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal committed, create_attempts
        path = request.url.path
        requests.append((request.method, path))

        if name == "intercom":
            if request.method == "POST" and path == "/contacts":
                create_attempts += 1
                committed = True
                raise httpx.ReadError("response dropped after remote commit", request=request)
            if request.method == "POST" and path == "/contacts/search":
                return httpx.Response(
                    200,
                    json={"data": [{"id": "contact-1"}] if committed else []},
                    request=request,
                )
            if request.method == "PUT" and path == "/contacts/contact-1":
                return httpx.Response(200, json={"id": "contact-1"}, request=request)
        elif name == "klaviyo":
            if request.method == "POST" and path == "/api/profiles/":
                create_attempts += 1
                committed = True
                raise httpx.ReadError("response dropped after remote commit", request=request)
            if request.method == "GET" and path == "/api/profiles/":
                return httpx.Response(
                    200,
                    json={"data": ([{"type": "profile", "id": "profile-1"}] if committed else [])},
                    request=request,
                )
        else:
            if request.method == "GET" and path == "/api/v2/persons/search":
                return httpx.Response(
                    200,
                    json={"data": {"items": ([{"item": {"id": 1}}] if committed else [])}},
                    request=request,
                )
            if request.method == "POST" and path == create_path:
                create_attempts += 1
                committed = True
                raise httpx.ReadError("response dropped after remote commit", request=request)
            if request.method == "PATCH" and path == "/api/v2/persons/1":
                return httpx.Response(200, json={"success": True}, request=request)
        raise AssertionError(f"unexpected request: {request.method} {request.url}")

    if name == "klaviyo":
        config = config.model_copy(update={"endpoint": "profile"})
        options = _options().model_copy(update={"match_policy": "create_only"})
    else:
        options = _options()
    install_mock_transport(monkeypatch, handler)
    result = destination.load([record], config, options)

    assert (result.success, result.failed) == (1, 0)
    assert create_attempts == 1
    assert requests.count(("POST", create_path)) == 1
    expected = {
        "intercom": [
            ("POST", "/contacts"),
            ("POST", "/contacts/search"),
            ("PUT", "/contacts/contact-1"),
        ],
        "klaviyo": [("POST", "/api/profiles/"), ("GET", "/api/profiles/")],
        "pipedrive": [
            ("GET", "/api/v2/persons/search"),
            ("POST", "/api/v2/persons"),
            ("GET", "/api/v2/persons/search"),
            ("PATCH", "/api/v2/persons/1"),
        ],
    }
    assert requests == expected[name]
