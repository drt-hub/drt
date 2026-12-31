"""Batch create for HubSpot association writes."""

from __future__ import annotations

from typing import Any
from unittest.mock import patch

import httpx
import pytest

from drt.config.models import HubSpotDestinationConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.destinations.hubspot import HubSpotDestination

_URL = "https://api.hubapi.com/crm/v4/associations/contacts/companies/batch/associate/default"


def _config(**extra: Any) -> HubSpotDestinationConfig:
    return HubSpotDestinationConfig.model_validate(
        {
            "type": "hubspot",
            "object_type": "associations",
            "from": {"object_type": "contacts", "id": "{{ row.contact_id }}"},
            "to": {"object_type": "companies", "id": "{{ row.company_id }}"},
            "only_if_none": False,
            "auth": {"type": "bearer", "token_env": "HUBSPOT_TOKEN"},
            **extra,
        }
    )


def _response(status: int = 200, body: dict[str, Any] | None = None) -> httpx.Response:
    return httpx.Response(status, json=body or {}, request=httpx.Request("POST", _URL))


def _load(records: list[dict[str, Any]], **options: Any) -> SyncResult:
    return HubSpotDestination().load(records, _config(), SyncOptions(**options))


@pytest.fixture(autouse=True)
def _token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HUBSPOT_TOKEN", "test-token")


def _rows(count: int) -> list[dict[str, Any]]:
    return [{"contact_id": i + 1, "company_id": 900} for i in range(count)]


def test_creates_links_in_batches() -> None:
    with patch("httpx.Client.post", return_value=_response()) as post:
        result = _load(_rows(101))

    assert result.success == 101
    assert post.call_count == 2
    assert post.call_args_list[0].args[0] == _URL
    assert post.call_args_list[0].kwargs["json"]["inputs"][0] == {
        "from": {"id": "1"},
        "to": {"id": "900"},
    }


def test_bad_id_fails_only_that_row() -> None:
    rows = _rows(2)
    rows[0]["company_id"] = "acme.com"
    with patch("httpx.Client.post", return_value=_response()) as post:
        result = _load(rows, on_error="skip")

    assert (result.success, result.failed) == (1, 1)
    assert result.row_errors[0].batch_index == 0
    assert len(post.call_args.kwargs["json"]["inputs"]) == 1


@pytest.mark.parametrize(
    "response",
    [_response(400), _response(207, {"errors": [{"message": "nope"}]})],
)
def test_rejected_batch_is_not_counted_as_written(response: httpx.Response) -> None:
    with patch("httpx.Client.post", return_value=response):
        result = _load(_rows(2), on_error="skip")

    assert (result.success, result.failed) == (0, 2)


@pytest.mark.parametrize("extra", [{"only_if_none": True}, {"association_type": 1}])
def test_unfinished_options_are_refused(extra: dict[str, Any]) -> None:
    with patch("httpx.Client.post") as post, pytest.raises(ValueError, match="not supported yet"):
        HubSpotDestination().load(_rows(1), _config(**extra), SyncOptions())

    post.assert_not_called()
