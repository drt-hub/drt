"""Batch create for HubSpot association writes."""

from __future__ import annotations

from typing import Any
from unittest.mock import patch

import httpx
import pytest

from drt.config.models import HubSpotDestinationConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.destinations.hubspot import HubSpotDestination

_URL = "https://api.hubapi.com/crm/associations/2026-09/contacts/companies/batch/associate/default"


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


def _echo(url: str, **kwargs: Any) -> httpx.Response:
    """Answer a write the way HubSpot does, confirming every requested pair."""
    inputs = kwargs["json"]["inputs"]
    return _response(200, {"status": "COMPLETE", "results": inputs})


def _load(records: list[dict[str, Any]], **options: Any) -> SyncResult:
    return HubSpotDestination().load(records, _config(), SyncOptions(**options))


@pytest.fixture(autouse=True)
def _token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HUBSPOT_TOKEN", "test-token")


def _rows(count: int) -> list[dict[str, Any]]:
    return [{"contact_id": i + 1, "company_id": 900} for i in range(count)]


def test_creates_links_in_batches() -> None:
    with patch("httpx.Client.post", side_effect=_echo) as post:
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
    with patch("httpx.Client.post", side_effect=_echo) as post:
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


def test_association_type_uses_the_labelled_endpoint() -> None:
    body = {
        "status": "COMPLETE",
        "results": [{"fromObjectId": 1, "toObjectId": 900}],
        "errors": [{"message": "x"}],
    }
    none_linked = {
        "status": "COMPLETE",
        "results": [{"from": {"id": i}, "to": []} for i in ("1", "2")],
    }
    responses = [_response(200, none_linked), _response(207, body)]
    with patch("httpx.Client.post", side_effect=responses) as post:
        result = HubSpotDestination().load(
            _rows(2),
            _config(association_type=36, association_category="USER_DEFINED", only_if_none=True),
            SyncOptions(on_error="skip"),
        )

    assert (result.success, result.failed) == (1, 1)
    assert post.call_args.args[0].endswith("/contacts/companies/batch/create")
    assert post.call_args.kwargs["json"]["inputs"][0]["types"] == [
        {"associationCategory": "USER_DEFINED", "associationTypeId": 36}
    ]


def test_category_without_a_type_is_rejected() -> None:
    with pytest.raises(ValueError, match="requires association_type"):
        _config(association_category="USER_DEFINED")


def _written(source: str, target: str) -> httpx.Response:
    results = [{"from": {"id": source}, "to": {"id": target}}]
    return _response(200, {"status": "COMPLETE", "results": results})


_NO_LINKS = {
    "subCategory": "crm.associations.NO_ASSOCIATIONS_FOUND",
    "context": {"fromObjectId": ["2"]},
}
_READ = {
    "status": "COMPLETE",
    "results": [{"from": {"id": "1"}, "to": [{"toObjectId": "5"}]}],
    "errors": [_NO_LINKS],
}


def _load_only_if_none(records: list[dict[str, Any]]) -> SyncResult:
    config = _config(only_if_none=True)
    return HubSpotDestination().load(records, config, SyncOptions(on_error="skip"))


def test_only_if_none_leaves_linked_records_alone() -> None:
    responses = [_response(207, _READ), _written("2", "900")]
    with patch("httpx.Client.post", side_effect=responses) as post:
        result = _load_only_if_none(_rows(2))

    assert (result.success, result.skipped, result.failed) == (1, 1, 0)
    assert post.call_args_list[0].args[0].endswith("/batch/read")
    assert post.call_args_list[1].kwargs["json"]["inputs"] == [
        {"from": {"id": "2"}, "to": {"id": "900"}}
    ]


def test_only_if_none_writes_one_link_per_source() -> None:
    rows = [{"contact_id": 2, "company_id": 900}, {"contact_id": 2, "company_id": 901}]
    responses = [_response(207, _READ), _written("2", "900")]
    with patch("httpx.Client.post", side_effect=responses):
        result = _load_only_if_none(rows)

    assert (result.success, result.skipped) == (1, 1)


def test_only_if_none_does_not_write_when_the_read_is_unclear() -> None:
    unclear = _response(
        207, {"status": "COMPLETE", "results": [], "errors": [{"subCategory": "SOMETHING_ELSE"}]}
    )
    with patch("httpx.Client.post", return_value=unclear) as post:
        result = _load_only_if_none(_rows(2))

    assert (result.success, result.failed) == (0, 2)
    assert post.call_count == 1


def test_partial_failure_fails_only_the_unwritten_row() -> None:
    body = {
        "status": "COMPLETE",
        "results": [{"from": {"id": "1"}, "to": {"id": "900"}}],
        "errors": [{"message": "no such contact", "context": {"fromObjectId": ["2"]}}],
    }
    with patch("httpx.Client.post", return_value=_response(207, body)):
        result = _load(_rows(2), on_error="skip")

    assert (result.success, result.failed) == (1, 1)
    assert result.row_errors[0].batch_index == 1
    assert result.row_errors[0].http_status == 207
    assert "no such contact" in result.row_errors[0].error_message


@pytest.mark.parametrize(
    "response",
    [
        _response(200),
        _response(200, {"status": "PENDING", "results": []}),
        _response(200, {"status": "COMPLETE", "results": []}),
        _response(202, {"status": "COMPLETE", "results": []}),
    ],
)
def test_unconfirmed_2xx_is_not_counted_as_written(response: httpx.Response) -> None:
    with patch("httpx.Client.post", return_value=response):
        result = _load(_rows(2), on_error="skip")

    assert (result.success, result.failed) == (0, 2)


def test_association_type_needs_only_if_none() -> None:
    with pytest.raises(ValueError, match="existing labels"):
        _config(association_type=36, only_if_none=False)


def _none_linked(source: str) -> httpx.Response:
    results = [{"from": {"id": source}, "to": []}]
    return _response(200, {"status": "COMPLETE", "results": results})


def test_next_row_for_a_source_is_tried_when_the_first_fails() -> None:
    rows = [{"contact_id": 2, "company_id": 900}, {"contact_id": 2, "company_id": 901}]
    responses = [_none_linked("2"), _response(400), _none_linked("2"), _written("2", "901")]
    with patch("httpx.Client.post", side_effect=responses) as post:
        result = _load_only_if_none(rows)

    assert (result.success, result.failed, result.skipped) == (1, 1, 0)
    assert result.row_errors[0].batch_index == 0
    assert post.call_args.kwargs["json"]["inputs"] == [{"from": {"id": "2"}, "to": {"id": "901"}}]


def test_next_row_is_skipped_if_the_failed_write_did_create_a_link() -> None:
    rows = [{"contact_id": 2, "company_id": 900}, {"contact_id": 2, "company_id": 901}]
    now_linked = _response(
        200,
        {"status": "COMPLETE", "results": [{"from": {"id": "2"}, "to": [{"toObjectId": "900"}]}]},
    )
    responses = [_none_linked("2"), _response(200), now_linked]
    with patch("httpx.Client.post", side_effect=responses) as post:
        result = _load_only_if_none(rows)

    assert (result.success, result.failed, result.skipped) == (0, 1, 1)
    assert post.call_count == 3
