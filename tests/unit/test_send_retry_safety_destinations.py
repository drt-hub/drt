"""ADR 0023 coverage for the remaining non-idempotent destination sends."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from drt.config.models import (
    RateLimitConfig,
    RetryConfig,
    SalesforceBulkDestinationConfig,
    SyncConfig,
    SyncOptions,
)
from drt.destinations.discord import DiscordDestination
from drt.destinations.github_actions import GitHubActionsDestination
from drt.destinations.salesforce_bulk import SalesforceBulkDestination
from drt.destinations.sendgrid import SendGridDestination
from drt.destinations.slack import SlackDestination
from drt.destinations.teams import TeamsDestination
from drt.destinations.twilio import TwilioDestination
from tests.http_fault_injection import (
    BlindCreateFaultHarness,
    install_mock_transport,
)


def _options() -> SyncOptions:
    return SyncOptions(
        on_error="skip",
        retry=RetryConfig(max_attempts=2, initial_backoff=0.0, backoff_multiplier=1.0),
        rate_limit=RateLimitConfig(requests_per_second=0),
    )


def _success_response(request: httpx.Request, object_id: int) -> httpx.Response:
    return httpx.Response(
        201,
        json={"id": object_id, "sid": f"SM{object_id}"},
        request=request,
    )


def _unexpected(request: httpx.Request, _harness: BlindCreateFaultHarness) -> httpx.Response:
    raise AssertionError(f"unexpected request: {request.method} {request.url}")


def _decode_form(request: httpx.Request) -> dict[str, Any]:
    from urllib.parse import parse_qs

    return {key: values[0] for key, values in parse_qs(request.content.decode()).items()}


def _http_case(
    name: str,
) -> tuple[Any, dict[str, Any], dict[str, Any], str, Any]:
    common = {"retry_creates": False}
    if name == "slack":
        return (
            SlackDestination(),
            {"type": "slack", "webhook_url": "https://fault.test/slack", **common},
            {"name": "Ada"},
            "/slack",
            lambda request: {"text": request.content.decode()},
        )
    if name == "discord":
        return (
            DiscordDestination(),
            {"type": "discord", "webhook_url": "https://fault.test/discord", **common},
            {"name": "Ada"},
            "/discord",
            lambda request: {"content": request.content.decode()},
        )
    if name == "teams":
        return (
            TeamsDestination(),
            {"type": "teams", "webhook_url": "https://fault.test/teams", **common},
            {"name": "Ada"},
            "/teams",
            lambda request: {"text": request.content.decode()},
        )
    if name == "twilio":
        return (
            TwilioDestination(),
            {
                "type": "twilio",
                "account_sid": "AC123",
                "auth_token": "token",
                "from_number": "+15551234567",
                "to_template": "{{ row.phone }}",
                "message_template": "Hello {{ row.name }}",
                **common,
            },
            {"name": "Ada", "phone": "+15557654321"},
            "/2010-04-01/Accounts/AC123/Messages.json",
            _decode_form,
        )
    if name == "sendgrid":
        return (
            SendGridDestination(),
            {
                "type": "sendgrid",
                "from_email": "noreply@example.com",
                "subject_template": "Hello {{ row.name }}",
                "body_template": "Body for {{ row.name }}",
                "auth": {"type": "bearer", "token": "test-key"},
                **common,
            },
            {"name": "Ada", "email": "ada@example.com"},
            "/v3/mail/send",
            lambda request: {"body": request.content.decode()},
        )
    if name == "github_actions":
        return (
            GitHubActionsDestination(),
            {
                "type": "github_actions",
                "owner": "acme",
                "repo": "app",
                "workflow_id": "deploy.yml",
                "auth": {"type": "bearer", "token": "test-token"},
                **common,
            },
            {"name": "Ada"},
            "/repos/acme/app/actions/workflows/deploy.yml/dispatches",
            lambda request: {"body": request.content.decode()},
        )
    raise AssertionError(f"unknown destination: {name}")


@pytest.mark.parametrize(
    "name", ["slack", "discord", "teams", "twilio", "sendgrid", "github_actions"]
)
def test_commit_then_lost_response_is_not_replayed(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination, config_data, record, path, decoder = _http_case(name)
    config = SyncConfig.model_validate(
        {"name": "retry_safety", "model": "events", "destination": config_data}
    ).destination
    harness = BlindCreateFaultHarness(
        path,
        mode="commit-then-drop",
        fallback=_unexpected,
        create_response=_success_response,
        decode_request=decoder,
    )
    install_mock_transport(monkeypatch, harness)

    result = destination.load([record], config, _options())

    assert (result.success, result.failed) == (0, 1)
    assert harness.create_attempts == 1
    assert len(harness.remote_objects) == 1
    assert "delivery is unknown" in result.row_errors[0].error_message
    assert "do not auto-resend" in result.row_errors[0].error_message


def _salesforce_config() -> SalesforceBulkDestinationConfig:
    return SalesforceBulkDestinationConfig(
        type="salesforce_bulk",
        instance_url="https://fault.test",
        object_name="Contact",
        operation="upsert",
        external_id_field="External_Id__c",
        client_id_env="SF_CLIENT_ID",
        client_secret_env="SF_CLIENT_SECRET",
        username_env="SF_USERNAME",
        password_env="SF_PASSWORD",
    )


def test_salesforce_ingest_job_lost_response_is_not_replayed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name, value in {
        "SF_CLIENT_ID": "client",
        "SF_CLIENT_SECRET": "secret",
        "SF_USERNAME": "user@example.com",
        "SF_PASSWORD": "password",
    }.items():
        monkeypatch.setenv(name, value)

    ingest_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/services/oauth2/token":
            return httpx.Response(200, json={"access_token": "token"}, request=request)
        if request.method == "POST" and request.url.path == "/services/data/v58.0/jobs/ingest":
            ingest_requests.append(request)
            raise httpx.ReadError("response dropped after remote commit", request=request)
        raise AssertionError(f"unexpected Salesforce request: {request.method} {request.url}")

    install_mock_transport(monkeypatch, handler)
    destination = SalesforceBulkDestination()
    config = _salesforce_config()
    destination.stage([{"Name": "Ada"}], config, _options())

    with pytest.raises(httpx.ReadError, match="response dropped after remote commit"):
        destination.finalize(config, _options())

    assert len(ingest_requests) == 1
