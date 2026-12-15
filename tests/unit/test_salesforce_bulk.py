"""Unit tests for SalesforceBulkDestination (Bulk API 2.0)."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import httpx
import pytest
from pytest_httpserver import HTTPServer

from drt.config.models import (
    RateLimitConfig,
    RetryConfig,
    SalesforceBulkDestinationConfig,
    SyncOptions,
)
from drt.destinations.base import MatchPolicyCapable
from drt.destinations.retry import DeliveryUnknownTimeout
from drt.destinations.salesforce_bulk import (
    SalesforceBulkDestination,
    _authenticate,
    _build_external_id_query,
    _failed_result_batch_indices,
    _job_id,
    _normalize_salesforce_id,
    _partition_match_policy_records,
    _record_query_match,
    _soql_string_literal,
    _soql_value_chunks,
    _SubmittedRecord,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _config(instance_url: str = "https://test.salesforce.com") -> SalesforceBulkDestinationConfig:
    return SalesforceBulkDestinationConfig(
        type="salesforce_bulk",
        instance_url=instance_url,
        object_name="Contact",
        operation="upsert",
        external_id_field="External_Id__c",
        poll_timeout_seconds=60,
        poll_interval_seconds=0,  # no sleep in tests
        client_id_env="SF_CLIENT_ID",
        client_secret_env="SF_CLIENT_SECRET",
        username_env="SF_USERNAME",
        password_env="SF_PASSWORD",
    )


def _sync_options() -> SyncOptions:
    return SyncOptions(
        batch_size=100,
        rate_limit=RateLimitConfig(requests_per_second=1000),
        on_error="skip",
    )


def _make_response(status_code: int, json_body: dict | None = None, text: str = "") -> MagicMock:
    resp = MagicMock(spec=httpx.Response)
    resp.status_code = status_code
    resp.text = text
    resp.headers = {}
    resp.json.return_value = json_body or {}
    return resp


def _query_results(text: str, locator: str = "null") -> MagicMock:
    response = _make_response(200, text=text)
    response.headers = {"Sforce-Locator": locator}
    return response


def _completed_job(processed: int, failed: int = 0) -> MagicMock:
    return _make_response(
        200,
        {
            "state": "JobComplete",
            "numberRecordsProcessed": processed,
            "numberRecordsFailed": failed,
        },
    )


def _match_options(policy: str) -> SyncOptions:
    return SyncOptions(
        batch_size=100,
        match_policy=policy,
        rate_limit=RateLimitConfig(requests_per_second=1000),
        on_error="skip",
    )


def _set_sf_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SF_CLIENT_ID", "test_client_id")
    monkeypatch.setenv("SF_CLIENT_SECRET", "test_client_secret")
    monkeypatch.setenv("SF_USERNAME", "test@example.com")
    monkeypatch.setenv("SF_PASSWORD", "testpassword")


# ---------------------------------------------------------------------------
# Test 1: stage() accumulates records without making HTTP calls
# ---------------------------------------------------------------------------


def test_stage_accumulates_records() -> None:
    dest = SalesforceBulkDestination()
    config = _config()
    options = _sync_options()

    dest.stage([{"id": "1", "name": "Alice"}, {"id": "2", "name": "Bob"}], config, options)
    dest.stage([{"id": "3", "name": "Carol"}, {"id": "4", "name": "Dave"}], config, options)

    assert len(dest._records) == 4


# ---------------------------------------------------------------------------
# Test 2: finalize() full lifecycle — all records succeed
# ---------------------------------------------------------------------------


def test_finalize_full_lifecycle_success(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config()
    options = _sync_options()

    dest.stage([{"id": "1", "name": "Alice"}, {"id": "2", "name": "Bob"}], config, options)

    mock_client = MagicMock()
    # POST /oauth2/token
    mock_client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    # PUT /batches
    mock_client.put.return_value = _make_response(201, {})
    # PATCH /close
    mock_client.patch.return_value = _make_response(200, {})
    # GET /poll
    mock_client.get.return_value = _make_response(
        200,
        {
            "state": "JobComplete",
            "numberRecordsProcessed": 2,
            "numberRecordsFailed": 0,
        },
    )

    with patch("httpx.Client") as mock_client_cls:
        mock_client_cls.return_value.__enter__.return_value = mock_client
        result = dest.finalize(config, options)

    assert result.success == 2
    assert result.failed == 0
    assert result.rows_extracted == 2
    assert result.row_errors == []
    csv_body = mock_client.put.call_args.kwargs["content"].decode("utf-8")
    assert csv_body.splitlines() == ["id,name", "1,Alice", "2,Bob"]


def test_finalize_csv_does_not_drop_a_field_appearing_only_in_a_later_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#1134: the CSV fieldnames used to be derived from self._records[0]
    alone, so csv.DictWriter's default extrasaction='raise' failed the
    whole ingest job the moment it reached a record with a field
    self._records[0] didn't have -- rather than any record silently
    losing data. Every record's keys must contribute to the column set,
    in first-seen order, with a blank cell for a record missing a given
    column."""
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config()
    options = _sync_options()

    dest.stage(
        [
            {"id": "1", "name": "Alice"},
            {"id": "2", "note": "flagged"},
        ],
        config,
        options,
    )

    mock_client = MagicMock()
    mock_client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    mock_client.put.return_value = _make_response(201, {})
    mock_client.patch.return_value = _make_response(200, {})
    mock_client.get.return_value = _make_response(
        200,
        {
            "state": "JobComplete",
            "numberRecordsProcessed": 2,
            "numberRecordsFailed": 0,
        },
    )

    with patch("httpx.Client") as mock_client_cls:
        mock_client_cls.return_value.__enter__.return_value = mock_client
        result = dest.finalize(config, options)

    assert result.success == 2
    assert result.failed == 0
    csv_body = mock_client.put.call_args.kwargs["content"].decode("utf-8")
    lines = csv_body.splitlines()
    assert lines[0] == "id,name,note"
    assert lines[1] == "1,Alice,"
    assert lines[2] == "2,,flagged"


# ---------------------------------------------------------------------------
# Test 3: finalize() with failed records — row_errors populated
# ---------------------------------------------------------------------------


def test_finalize_with_failed_records(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config()
    options = _sync_options()

    dest.stage([{"id": "1", "name": "Alice"}, {"id": "2", "name": "Bad"}], config, options)

    failed_csv = "sf__Id,sf__Error,id,name\n002,FIELD_ERROR,2,Bad\n"

    mock_client = MagicMock()
    mock_client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    mock_client.put.return_value = _make_response(201, {})
    mock_client.patch.return_value = _make_response(200, {})

    poll_resp = _make_response(
        200,
        {
            "state": "JobComplete",
            "numberRecordsProcessed": 2,
            "numberRecordsFailed": 1,
        },
    )
    failed_resp = MagicMock(spec=httpx.Response)
    failed_resp.status_code = 200
    failed_resp.text = failed_csv

    mock_client.get.side_effect = [poll_resp, failed_resp]

    with patch("httpx.Client") as mock_client_cls:
        mock_client_cls.return_value.__enter__.return_value = mock_client
        result = dest.finalize(config, options)

    assert result.failed == 1
    assert len(result.row_errors) == 1
    assert result.row_errors[0].batch_index == 1
    assert result.row_errors[0].error_message == "FIELD_ERROR"


def test_finalize_keeps_incomplete_failed_results_for_fail_closed_dlq(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    config = _config()
    destination.stage([{"id": "1", "name": "Bad"}], config, _sync_options())
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    client.put.return_value = _make_response(201, {})
    client.patch.return_value = _make_response(200, {})
    client.get.side_effect = [
        _completed_job(1, failed=1),
        _query_results("sf__Id,sf__Error,id,name\n"),
    ]

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = destination.finalize(config, _sync_options())

    assert result.failed == 1
    assert result.row_error_indices_trustworthy is False
    assert [error.batch_index for error in result.row_errors] == [-1]
    assert "reported failed count" in result.row_errors[0].error_message


# ---------------------------------------------------------------------------
# Test 4: finalize() raises RuntimeError when job state is "Failed"
# ---------------------------------------------------------------------------


def test_finalize_job_failed_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config()
    options = _sync_options()

    dest.stage([{"id": "1", "name": "Alice"}], config, options)

    mock_client = MagicMock()
    mock_client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    mock_client.put.return_value = _make_response(201, {})
    mock_client.patch.return_value = _make_response(200, {})
    mock_client.get.return_value = _make_response(200, {"state": "Failed"})

    with patch("httpx.Client") as mock_client_cls:
        mock_client_cls.return_value.__enter__.return_value = mock_client
        with pytest.raises(RuntimeError, match="Failed"):
            dest.finalize(config, options)


# ---------------------------------------------------------------------------
# Test 5: finalize() with no staged records returns early — no HTTP calls
# ---------------------------------------------------------------------------


def test_empty_records_returns_early() -> None:
    dest = SalesforceBulkDestination()
    config = _config()
    options = _sync_options()

    # No stage() calls — _records is empty
    with patch("httpx.Client") as mock_client_cls:
        result = dest.finalize(config, options)
        mock_client_cls.assert_not_called()

    assert result.rows_extracted == 0


def test_status_poll_retries_transient_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config()
    options = SyncOptions(
        retry=RetryConfig(max_attempts=2, initial_backoff=0.0, max_backoff=0.0),
        rate_limit=RateLimitConfig(requests_per_second=0),
    )
    dest.stage([{"id": "1", "name": "Alice"}], config, options)

    mock_client = MagicMock()
    mock_client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    mock_client.put.return_value = _make_response(201, {})
    mock_client.patch.return_value = _make_response(200, {})
    transient = httpx.Response(
        503,
        request=httpx.Request(
            "GET", "https://test.salesforce.com/services/data/v58.0/jobs/ingest/job001"
        ),
    )
    complete = _make_response(
        200,
        {
            "state": "JobComplete",
            "numberRecordsProcessed": 1,
            "numberRecordsFailed": 0,
        },
    )
    mock_client.get.side_effect = [transient, complete]

    with patch("httpx.Client") as mock_client_cls:
        mock_client_cls.return_value.__enter__.return_value = mock_client
        result = dest.finalize(config, options)

    assert result.success == 1
    assert mock_client.get.call_count == 2


def test_status_poll_retry_acquires_rate_limiter_per_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config()
    options = SyncOptions(
        retry=RetryConfig(max_attempts=2, initial_backoff=0.0, max_backoff=0.0),
        rate_limit=RateLimitConfig(requests_per_second=0),
    )
    dest.stage([{"id": "1", "name": "Alice"}], config, options)

    mock_client = MagicMock()
    mock_client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    mock_client.put.return_value = _make_response(201, {})
    mock_client.patch.return_value = _make_response(200, {})
    mock_client.get.side_effect = [
        httpx.Response(
            503,
            request=httpx.Request(
                "GET", "https://test.salesforce.com/services/data/v58.0/jobs/ingest/job001"
            ),
        ),
        _make_response(
            200,
            {
                "state": "JobComplete",
                "numberRecordsProcessed": 1,
                "numberRecordsFailed": 0,
            },
        ),
    ]
    limiter = MagicMock()

    with (
        patch("httpx.Client") as mock_client_cls,
        patch(
            "drt.destinations.salesforce_bulk.resolve_rate_limiter",
            return_value=limiter,
        ),
    ):
        mock_client_cls.return_value.__enter__.return_value = mock_client
        result = dest.finalize(config, options)

    assert result.success == 1
    assert mock_client.get.call_count == 2
    assert limiter.acquire.call_count == 2


def test_status_poll_retry_success_after_deadline_raises_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config().model_copy(update={"poll_timeout_seconds": 1})
    options = SyncOptions(
        retry=RetryConfig(max_attempts=2, initial_backoff=60.0, max_backoff=60.0),
        rate_limit=RateLimitConfig(requests_per_second=0),
    )
    dest.stage([{"id": "1", "name": "Alice"}], config, options)

    mock_client = MagicMock()
    mock_client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    mock_client.put.return_value = _make_response(201, {})
    mock_client.patch.return_value = _make_response(200, {})
    mock_client.get.side_effect = [
        httpx.Response(
            503,
            request=httpx.Request(
                "GET", "https://test.salesforce.com/services/data/v58.0/jobs/ingest/job001"
            ),
        ),
        _make_response(200, {"state": "JobComplete"}),
    ]
    clock = {"now": 0.0}
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock["now"] += seconds + 0.01

    monkeypatch.setattr("drt.destinations.salesforce_bulk.time.monotonic", lambda: clock["now"])
    monkeypatch.setattr("drt.destinations.retry.time.sleep", fake_sleep)

    with (
        patch("httpx.Client") as mock_client_cls,
        patch(
            "drt.destinations.salesforce_bulk.resolve_rate_limiter",
            return_value=MagicMock(),
        ),
    ):
        mock_client_cls.return_value.__enter__.return_value = mock_client
        with pytest.raises(TimeoutError, match="did not complete within 1s"):
            dest.finalize(config, options)

    assert sleeps == [1.0]
    assert mock_client.get.call_count == 2


def test_status_poll_clamps_retry_backoff_to_remaining_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config().model_copy(update={"poll_timeout_seconds": 5})
    retry_config = RetryConfig(
        max_attempts=4,
        initial_backoff=2.0,
        backoff_multiplier=3.0,
        max_backoff=60.0,
        retryable_status_codes=(429, 503),
    )
    options = SyncOptions(retry=retry_config)
    dest.stage([{"id": "1", "name": "Alice"}], config, options)

    mock_client = MagicMock()
    mock_client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    mock_client.put.return_value = _make_response(201, {})
    mock_client.patch.return_value = _make_response(200, {})
    complete = _make_response(
        200,
        {
            "state": "JobComplete",
            "numberRecordsProcessed": 1,
            "numberRecordsFailed": 0,
        },
    )

    with (
        patch("httpx.Client") as mock_client_cls,
        patch(
            "drt.destinations.salesforce_bulk.time.monotonic",
            side_effect=[100.0, 101.0, 101.0],
        ),
        patch("drt.destinations.salesforce_bulk.with_retry", return_value=complete) as retry_call,
        patch(
            "drt.destinations.salesforce_bulk.resolve_rate_limiter",
            return_value=MagicMock(),
        ),
    ):
        mock_client_cls.return_value.__enter__.return_value = mock_client
        result = dest.finalize(config, options)

    clamped = retry_call.call_args.args[1]
    assert result.success == 1
    assert clamped is not retry_config
    assert clamped.max_backoff == 4.0
    assert clamped.max_attempts == retry_config.max_attempts
    assert clamped.initial_backoff == retry_config.initial_backoff
    assert clamped.backoff_multiplier == retry_config.backoff_multiplier
    assert clamped.retryable_status_codes == retry_config.retryable_status_codes
    assert retry_config.max_backoff == 60.0


def test_status_poll_clamps_request_timeout_to_fresh_remaining_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config().model_copy(update={"poll_timeout_seconds": 5})
    options = SyncOptions(retry=RetryConfig())
    dest.stage([{"id": "1", "name": "Alice"}], config, options)

    mock_client = MagicMock()
    mock_client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    mock_client.put.return_value = _make_response(201, {})
    mock_client.patch.return_value = _make_response(200, {})
    mock_client.get.return_value = _make_response(
        200,
        {
            "state": "JobComplete",
            "numberRecordsProcessed": 1,
            "numberRecordsFailed": 0,
        },
    )

    with (
        patch("httpx.Client") as mock_client_cls,
        patch(
            "drt.destinations.salesforce_bulk.time.monotonic",
            side_effect=[100.0, 101.0, 102.0, 102.0],
        ),
        patch(
            "drt.destinations.salesforce_bulk.with_retry",
            side_effect=lambda operation, _config: operation(),
        ),
        patch(
            "drt.destinations.salesforce_bulk.resolve_rate_limiter",
            return_value=MagicMock(),
        ),
    ):
        mock_client_cls.return_value.__enter__.return_value = mock_client
        result = dest.finalize(config, options)

    assert result.success == 1
    assert mock_client.get.call_args.kwargs["timeout"] == 3.0


def test_status_poll_acquires_rate_limiter_per_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config()
    options = _sync_options()
    dest.stage([{"id": "1", "name": "Alice"}], config, options)

    mock_client = MagicMock()
    mock_client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    mock_client.put.return_value = _make_response(201, {})
    mock_client.patch.return_value = _make_response(200, {})
    mock_client.get.side_effect = [
        _make_response(200, {"state": "InProgress"}),
        _make_response(
            200,
            {
                "state": "JobComplete",
                "numberRecordsProcessed": 1,
                "numberRecordsFailed": 0,
            },
        ),
    ]
    limiter = MagicMock()

    with (
        patch("httpx.Client") as mock_client_cls,
        patch(
            "drt.destinations.salesforce_bulk.resolve_rate_limiter",
            return_value=limiter,
        ) as resolve_limiter,
    ):
        mock_client_cls.return_value.__enter__.return_value = mock_client
        result = dest.finalize(config, options)

    assert result.success == 1
    resolve_limiter.assert_called_once()
    assert limiter.acquire.call_count == 2


def test_ingest_upload_timeout_is_delivery_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config()
    dest.stage([{"id": "1", "name": "Alice"}], config, _sync_options())

    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "job001"}),
    ]
    client.put.side_effect = httpx.ReadTimeout("response timed out")

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        with pytest.raises(DeliveryUnknownTimeout):
            dest.finalize(config, _sync_options())


def test_match_lookup_timeout_is_not_delivery_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_sf_env(monkeypatch)
    dest = SalesforceBulkDestination()
    config = _config()
    options = _match_options("update_only").model_copy(
        update={"retry": RetryConfig(max_attempts=1, initial_backoff=0.0)}
    )
    dest.stage([{"External_Id__c": "existing", "Name": "Alice"}], config, options)

    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "query001"}),
    ]
    client.get.side_effect = httpx.ReadTimeout("response timed out")

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        with pytest.raises(httpx.ReadTimeout) as raised:
            dest.finalize(config, options)

    from drt.engine.sync import _commit_failure_is_delivery_unknown

    assert not isinstance(raised.value, DeliveryUnknownTimeout)
    assert not _commit_failure_is_delivery_unknown(raised.value)


# ---------------------------------------------------------------------------
# #757: match_policy preflight — Bulk Query then one narrowed ingest job
# ---------------------------------------------------------------------------


def test_salesforce_bulk_declares_match_policy_capability() -> None:
    destination = SalesforceBulkDestination()

    assert isinstance(destination, MatchPolicyCapable)
    assert destination.supported_match_policies() == frozenset(
        {"upsert", "update_only", "create_only"}
    )


@pytest.mark.parametrize(
    ("policy", "query_rows", "expected_operation", "expected_csv", "expected_skipped"),
    [
        (
            "update_only",
            "Id,External_Id__c\n003,existing\n",
            "update",
            "External_Id__c,Name,Id\nexisting,Ada,003\n",
            1,
        ),
        (
            "create_only",
            "Id,External_Id__c\n003,existing\n",
            "insert",
            "External_Id__c,Name\nmissing,Bea\n",
            1,
        ),
    ],
)
def test_match_policy_partitions_rows_before_the_ingest_job(
    monkeypatch: pytest.MonkeyPatch,
    policy: str,
    query_rows: str,
    expected_operation: str,
    expected_csv: str,
    expected_skipped: int,
) -> None:
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    destination.stage(
        [
            {"External_Id__c": "existing", "Name": "Ada"},
            {"External_Id__c": "missing", "Name": "Bea"},
        ],
        _config(),
        _match_options(policy),
    )
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "query001"}),
        _make_response(200, {"id": "ingest001"}),
    ]
    client.get.side_effect = [
        _completed_job(0),
        _query_results(query_rows),
        _completed_job(1),
    ]
    client.put.return_value = _make_response(201, {})
    client.patch.return_value = _make_response(200, {})

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = destination.finalize(_config(), _match_options(policy))

    query_payload = client.post.call_args_list[1].kwargs["json"]
    ingest_payload = client.post.call_args_list[2].kwargs["json"]
    assert query_payload == {
        "operation": "query",
        "query": (
            "SELECT Id, External_Id__c FROM Contact WHERE External_Id__c IN ('existing', 'missing')"
        ),
        "contentType": "CSV",
    }
    assert ingest_payload["operation"] == expected_operation
    assert "externalIdFieldName" not in ingest_payload
    assert client.put.call_args.kwargs["content"].decode("utf-8") == expected_csv
    assert (result.rows_extracted, result.success, result.skipped, result.skipped_no_match) == (
        2,
        1,
        expected_skipped,
        expected_skipped,
    )


def test_update_only_bulk_query_and_ingest_lifecycle_uses_real_http(
    httpserver: HTTPServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise the policy flow through HTTP rather than a mocked client."""
    _set_sf_env(monkeypatch)
    query = "SELECT Id, External_Id__c FROM Contact WHERE External_Id__c IN ('existing', 'missing')"
    base_url = httpserver.url_for("").rstrip("/")

    httpserver.expect_ordered_request("/services/oauth2/token", method="POST").respond_with_json(
        {"access_token": "tok123"}
    )
    httpserver.expect_ordered_request(
        "/services/data/v58.0/jobs/query",
        method="POST",
        json={"operation": "query", "query": query, "contentType": "CSV"},
    ).respond_with_json({"id": "query001"})
    httpserver.expect_ordered_request(
        "/services/data/v58.0/jobs/query/query001", method="GET"
    ).respond_with_json({"state": "JobComplete"})
    httpserver.expect_ordered_request(
        "/services/data/v58.0/jobs/query/query001/results", method="GET"
    ).respond_with_data(
        "Id,External_Id__c\n003,existing\n",
        headers={"Sforce-Locator": "null"},
        content_type="text/csv",
    )
    httpserver.expect_ordered_request(
        "/services/data/v58.0/jobs/ingest",
        method="POST",
        json={
            "object": "Contact",
            "operation": "update",
            "contentType": "CSV",
            "lineEnding": "LF",
        },
    ).respond_with_json({"id": "ingest001"})
    httpserver.expect_ordered_request(
        "/services/data/v58.0/jobs/ingest/ingest001/batches",
        method="PUT",
        data="External_Id__c,Name,Id\nexisting,Ada,003\n",
    ).respond_with_data(status=201)
    httpserver.expect_ordered_request(
        "/services/data/v58.0/jobs/ingest/ingest001",
        method="PATCH",
        json={"state": "UploadComplete"},
    ).respond_with_json({})
    httpserver.expect_ordered_request(
        "/services/data/v58.0/jobs/ingest/ingest001", method="GET"
    ).respond_with_json(
        {"state": "JobComplete", "numberRecordsProcessed": 1, "numberRecordsFailed": 0}
    )

    destination = SalesforceBulkDestination()
    config = _config(base_url)
    options = _match_options("update_only")
    destination.stage(
        [
            {"External_Id__c": "existing", "Name": "Ada"},
            {"External_Id__c": "missing", "Name": "Bea"},
        ],
        config,
        options,
    )

    result = destination.finalize(config, options)

    assert (result.rows_extracted, result.success, result.skipped, result.skipped_no_match) == (
        2,
        1,
        1,
        1,
    )


def test_match_policy_failed_result_keeps_the_full_staged_record_index(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    destination.stage(
        [
            {"External_Id__c": "missing", "Name": "Not sent"},
            {"External_Id__c": "existing", "Name": "Bad"},
        ],
        _config(),
        _match_options("update_only"),
    )
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "query001"}),
        _make_response(200, {"id": "ingest001"}),
    ]
    client.get.side_effect = [
        _completed_job(0),
        _query_results("Id,External_Id__c\n003,existing\n"),
        _completed_job(1, failed=1),
        _query_results(
            "sf__Id,sf__Error,External_Id__c,Name,Id\n003,FIELD_ERROR,existing,Bad,003\n"
        ),
    ]
    client.put.return_value = _make_response(201, {})
    client.patch.return_value = _make_response(200, {})

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = destination.finalize(_config(), _match_options("update_only"))

    assert result.failed == 1
    assert result.skipped == result.skipped_no_match == 1
    assert result.row_errors[0].batch_index == 1


def test_match_policy_multiple_failed_rows_keep_full_staged_record_indices(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    destination.stage(
        [
            {"External_Id__c": "missing", "Name": "Not sent"},
            {"External_Id__c": "existing-a", "Name": "Bad A"},
            {"External_Id__c": "existing-b", "Name": "Bad B"},
        ],
        _config(),
        _match_options("update_only"),
    )
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "query001"}),
        _make_response(200, {"id": "ingest001"}),
    ]
    client.get.side_effect = [
        _completed_job(0),
        _query_results("Id,External_Id__c\n003a,existing-a\n003b,existing-b\n"),
        _completed_job(2, failed=2),
        _query_results(
            "sf__Id,sf__Error,External_Id__c,Name,Id\n"
            "003b,FIELD_ERROR,existing-b,Bad B,003b\n"
            "003a,FIELD_ERROR,existing-a,Bad A,003a\n"
        ),
    ]
    client.put.return_value = _make_response(201, {})
    client.patch.return_value = _make_response(200, {})

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = destination.finalize(_config(), _match_options("update_only"))

    assert result.failed == 2
    assert result.skipped == result.skipped_no_match == 1
    assert [error.batch_index for error in result.row_errors] == [2, 1]
    assert result.row_error_indices_trustworthy is True


def test_failed_result_refuses_ambiguous_record_attribution() -> None:
    submitted = [
        _SubmittedRecord(2, {"External_Id__c": "duplicate", "Name": "Ada"}),
        _SubmittedRecord(5, {"External_Id__c": "duplicate", "Name": "Ada"}),
    ]

    with pytest.raises(RuntimeError, match="cannot be unambiguously attributed"):
        _failed_result_batch_indices(
            [
                {
                    "sf__Id": "003",
                    "sf__Error": "FIELD_ERROR",
                    "External_Id__c": "duplicate",
                    "Name": "Ada",
                }
            ],
            submitted,
            strict=True,
        )


def test_default_upsert_duplicate_failed_rows_remain_row_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default upserts may submit duplicate CSV rows; that must not abort the run."""
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    records = [
        {"External_Id__c": "duplicate", "Name": "Ada"},
        {"External_Id__c": "duplicate", "Name": "Ada"},
    ]
    destination.stage(records, _config(), _sync_options())
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "ingest001"}),
    ]
    client.get.side_effect = [
        _completed_job(2, failed=2),
        _query_results(
            "sf__Id,sf__Error,External_Id__c,Name\n"
            ",FIELD_ERROR,duplicate,Ada\n"
            ",FIELD_ERROR,duplicate,Ada\n"
        ),
    ]
    client.put.return_value = _make_response(201, {})
    client.patch.return_value = _make_response(200, {})

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = destination.finalize(_config(), _sync_options())

    assert result.failed == 2
    assert [error.batch_index for error in result.row_errors] == [0, 1]
    assert result.row_error_indices_trustworthy is False


def test_failed_result_attribution_distinguishes_sparse_csv_rows() -> None:
    submitted = [
        _SubmittedRecord(2, {"External_Id__c": "customer-a"}),
        _SubmittedRecord(5, {"External_Id__c": "customer-a", "Name": "Ada"}),
    ]

    attribution = _failed_result_batch_indices(
        [
            {
                "sf__Id": "003",
                "sf__Error": "FIELD_ERROR",
                "External_Id__c": "customer-a",
                "Name": "Ada",
            }
        ],
        submitted,
        strict=True,
    )

    assert attribution.batch_indices == [5]
    assert attribution.is_unambiguous is True


def test_failed_result_attribution_refuses_missing_csv_columns_for_match_policies() -> None:
    submitted = [_SubmittedRecord(2, {"External_Id__c": "customer-a", "Name": "Ada"})]

    with pytest.raises(RuntimeError, match="cannot be unambiguously attributed"):
        _failed_result_batch_indices(
            [{"sf__Id": "003", "sf__Error": "FIELD_ERROR", "External_Id__c": "customer-a"}],
            submitted,
            strict=True,
        )


def test_default_upsert_keeps_an_unattributable_failed_row_as_a_row_error() -> None:
    submitted = [_SubmittedRecord(2, {"External_Id__c": "customer-a", "Name": "Ada"})]

    attribution = _failed_result_batch_indices(
        [{"sf__Id": "003", "sf__Error": "FIELD_ERROR", "External_Id__c": "customer-a"}],
        submitted,
        strict=False,
    )

    assert attribution.batch_indices == [2]
    assert attribution.is_unambiguous is False


def test_failed_result_attribution_treats_truncated_csv_cells_as_ambiguous() -> None:
    submitted = [_SubmittedRecord(2, {"External_Id__c": "customer-a", "Name": ""})]
    truncated_row = {
        "sf__Id": "003",
        "sf__Error": "FIELD_ERROR",
        "External_Id__c": "customer-a",
        # csv.DictReader uses None for a physical row that ends before this
        # header, unlike a present-but-empty CSV cell which is an empty string.
        "Name": None,
    }

    attribution = _failed_result_batch_indices([truncated_row], submitted, strict=False)

    assert attribution.batch_indices == [2]
    assert attribution.is_unambiguous is False
    with pytest.raises(RuntimeError, match="cannot be unambiguously attributed"):
        _failed_result_batch_indices([truncated_row], submitted, strict=True)


def test_default_upsert_marks_truncated_failed_results_as_untrustworthy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed failed-results row must never certify a DLQ index as exact."""
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    destination.stage(
        [
            {"External_Id__c": "customer-a", "Name": "Ada"},
            {"External_Id__c": "customer-b", "Name": ""},
        ],
        _config(),
        _sync_options(),
    )
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "ingest001"}),
    ]
    client.put.return_value = _make_response(201, {})
    client.patch.return_value = _make_response(200, {})
    client.get.side_effect = [
        _completed_job(2, failed=1),
        _query_results("sf__Id,sf__Error,External_Id__c,Name\n,FIELD_ERROR,customer-b\n"),
    ]

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = destination.finalize(_config(), _sync_options())

    assert result.failed == 1
    assert len(result.row_errors) == 1
    assert result.row_error_indices_trustworthy is False


def test_default_upsert_marks_a_unique_failed_row_as_unambiguous() -> None:
    submitted = [
        _SubmittedRecord(2, {"External_Id__c": "customer-a", "Name": "Ada"}),
        _SubmittedRecord(5, {"External_Id__c": "customer-b", "Name": "Bea"}),
    ]

    attribution = _failed_result_batch_indices(
        [
            {
                "sf__Id": "003",
                "sf__Error": "FIELD_ERROR",
                "External_Id__c": "customer-b",
                "Name": "Bea",
            }
        ],
        submitted,
        strict=False,
    )

    assert attribution.batch_indices == [5]
    assert attribution.is_unambiguous is True


def test_failed_result_attribution_scales_linearly_for_large_batches() -> None:
    records = [
        _SubmittedRecord(index, {"External_Id__c": f"customer-{index}"}) for index in range(8_000)
    ]
    failed_rows = [
        {
            "sf__Id": "",
            "sf__Error": "FIELD_ERROR",
            "External_Id__c": f"customer-{index}",
        }
        for index in reversed(range(8_000))
    ]

    attribution = _failed_result_batch_indices(failed_rows, records, strict=True)

    assert attribution.batch_indices == list(reversed(range(8_000)))
    assert attribution.is_unambiguous is True


@pytest.mark.parametrize(
    ("policy", "query_rows"),
    [
        ("update_only", "Id,External_Id__c\n"),
        ("create_only", "Id,External_Id__c\n003,existing\n"),
    ],
)
def test_match_policy_all_skips_does_not_create_an_ingest_job(
    monkeypatch: pytest.MonkeyPatch, policy: str, query_rows: str
) -> None:
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    destination.stage(
        [{"External_Id__c": "existing", "Name": "Ada"}], _config(), _match_options(policy)
    )
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "query001"}),
    ]
    client.get.side_effect = [_completed_job(0), _query_results(query_rows)]

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = destination.finalize(_config(), _match_options(policy))

    assert result.rows_extracted == 1
    assert result.success == 0
    assert result.skipped == result.skipped_no_match == 1
    assert client.post.call_count == 2  # auth + query; no ingest job
    client.put.assert_not_called()
    client.patch.assert_not_called()
    assert destination._records == []


def test_match_policy_reads_every_query_result_page_before_partitioning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    destination.stage(
        [
            {"External_Id__c": "first", "Name": "Ada"},
            {"External_Id__c": "second", "Name": "Bea"},
        ],
        _config(),
        _match_options("create_only"),
    )
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "query001"}),
    ]
    client.get.side_effect = [
        _completed_job(0),
        _query_results("Id,External_Id__c\n001,first\n", locator="next-page"),
        _query_results("Id,External_Id__c\n002,second\n"),
    ]

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = destination.finalize(_config(), _match_options("create_only"))

    assert result.skipped == result.skipped_no_match == 2
    assert client.get.call_args_list[2].kwargs["params"] == {"locator": "next-page"}
    client.put.assert_not_called()


@pytest.mark.parametrize(
    ("query_response", "message"),
    [
        (
            _query_results("Id,External_Id__c\n001,existing\n", locator=""),
            "repeated a result locator",
        ),
        (_make_response(200, {"id": "query001"}), "omitted the Sforce-Locator"),
    ],
)
def test_match_policy_refuses_incomplete_query_results(
    monkeypatch: pytest.MonkeyPatch,
    query_response: MagicMock,
    message: str,
) -> None:
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    destination.stage(
        [{"External_Id__c": "existing", "Name": "Ada"}],
        _config(),
        _match_options("update_only"),
    )
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "query001"}),
    ]
    client.get.side_effect = [_completed_job(0), query_response, query_response]

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        with pytest.raises(ValueError, match=message):
            destination.finalize(_config(), _match_options("update_only"))

    client.put.assert_not_called()


def test_match_policy_rejects_query_job_creation_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    destination.stage(
        [{"External_Id__c": "existing", "Name": "Ada"}],
        _config(),
        _match_options("update_only"),
    )
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(400, text="bad SOQL"),
    ]

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        with pytest.raises(RuntimeError, match="match-policy query job"):
            destination.finalize(_config(), _match_options("update_only"))

    client.get.assert_not_called()


def test_match_policy_query_matches_case_variant_to_unambiguous_input(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    destination.stage(
        [{"External_Id__c": "customer-a", "Name": "Ada"}],
        _config(),
        _match_options("update_only"),
    )
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "query001"}),
        _make_response(200, {"id": "ingest001"}),
    ]
    client.get.side_effect = [
        _completed_job(0),
        _query_results("Id,External_Id__c\n003,CUSTOMER-A\n"),
        _completed_job(1),
    ]
    client.put.return_value = _make_response(201, {})
    client.patch.return_value = _make_response(200, {})

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = destination.finalize(_config(), _match_options("update_only"))

    assert result.success == 1
    assert client.put.call_args.kwargs["content"].decode("utf-8") == (
        "External_Id__c,Name,Id\ncustomer-a,Ada,003\n"
    )


def test_update_only_normalizes_15_and_18_character_salesforce_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    identifier_15 = "001000000000001"
    identifier_18 = _normalize_salesforce_id(identifier_15)
    config = _config().model_copy(update={"external_id_field": "Id"})
    destination = SalesforceBulkDestination()
    destination.stage([{"Id": identifier_15, "Name": "Ada"}], config, _match_options("update_only"))
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "query001"}),
        _make_response(200, {"id": "ingest001"}),
    ]
    client.get.side_effect = [
        _completed_job(0),
        _query_results(f"Id\n{identifier_18}\n"),
        _completed_job(1),
    ]
    client.put.return_value = _make_response(201, {})
    client.patch.return_value = _make_response(200, {})

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        result = destination.finalize(config, _match_options("update_only"))

    assert result.success == 1
    assert identifier_18 in client.post.call_args_list[1].kwargs["json"]["query"]
    assert client.put.call_args.kwargs["content"].decode("utf-8") == (
        f"Id,Name\n{identifier_18},Ada\n"
    )


def test_native_salesforce_id_aliases_are_rejected_before_authentication() -> None:
    identifier_15 = "001000000000001"
    config = _config().model_copy(update={"external_id_field": "Id"})
    destination = SalesforceBulkDestination()
    destination.stage(
        [
            {"Id": identifier_15},
            {"Id": _normalize_salesforce_id(identifier_15)},
        ],
        config,
        _match_options("update_only"),
    )

    with patch("httpx.Client") as client_cls:
        with pytest.raises(ValueError, match="same Salesforce Id"):
            destination.finalize(config, _match_options("update_only"))

    client_cls.assert_not_called()


@pytest.mark.parametrize("policy", ["update_only", "create_only"])
def test_duplicate_custom_external_ids_are_rejected_before_authentication(policy: str) -> None:
    destination = SalesforceBulkDestination()
    destination.stage(
        [
            {"External_Id__c": "customer-a", "Name": "Ada"},
            {"External_Id__c": "customer-a", "Name": "Bea"},
        ],
        _config(),
        _match_options(policy),
    )

    with patch("httpx.Client") as client_cls:
        with pytest.raises(ValueError, match="same external ID"):
            destination.finalize(_config(), _match_options(policy))

    client_cls.assert_not_called()


def test_native_salesforce_id_normalization_validates_and_restores_case() -> None:
    mixed_case_15 = "001A00000000001"
    mixed_case_18 = _normalize_salesforce_id(mixed_case_15)

    assert _normalize_salesforce_id(mixed_case_18.lower()) == mixed_case_18

    with pytest.raises(ValueError, match="15 or 18 alphanumeric"):
        _normalize_salesforce_id("not-an-id")
    with pytest.raises(ValueError, match="invalid checksum suffix"):
        _normalize_salesforce_id(mixed_case_15 + "666")
    with pytest.raises(ValueError, match="invalid checksum suffix"):
        _normalize_salesforce_id("001000000000001BAA")


def test_match_policy_rejects_ambiguous_target_external_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    destination = SalesforceBulkDestination()
    destination.stage(
        [{"External_Id__c": "duplicate", "Name": "Ada"}],
        _config(),
        _match_options("update_only"),
    )
    client = MagicMock()
    client.post.side_effect = [
        _make_response(200, {"access_token": "tok123"}),
        _make_response(200, {"id": "query001"}),
    ]
    client.get.side_effect = [
        _completed_job(0),
        _query_results("Id,External_Id__c\n001,duplicate\n002,duplicate\n"),
    ]

    with patch("httpx.Client") as client_cls:
        client_cls.return_value.__enter__.return_value = client
        with pytest.raises(ValueError, match="multiple records"):
            destination.finalize(_config(), _match_options("update_only"))

    client.put.assert_not_called()


def test_stage_rejects_match_policy_without_upsert_before_extracting() -> None:
    destination = SalesforceBulkDestination()
    config = _config().model_copy(update={"operation": "insert"})

    with pytest.raises(ValueError, match="operation: upsert"):
        destination.stage(
            [{"External_Id__c": "new", "Name": "Ada"}], config, _match_options("create_only")
        )

    assert destination._records == []


def test_stage_rejects_create_only_with_native_id_before_extracting() -> None:
    destination = SalesforceBulkDestination()
    config = _config().model_copy(update={"external_id_field": "Id"})

    with pytest.raises(ValueError, match="writable custom external_id_field"):
        destination.stage([{"Id": "003x"}], config, _match_options("create_only"))

    assert destination._records == []


def test_match_policy_validation_still_runs_at_finalize_for_direct_staged_records() -> None:
    destination = SalesforceBulkDestination()
    config = _config().model_copy(update={"operation": "insert"})
    destination._records = [{"External_Id__c": "new", "Name": "Ada"}]

    with patch("httpx.Client") as client_cls:
        with pytest.raises(ValueError, match="operation: upsert"):
            destination.finalize(config, _match_options("create_only"))

    client_cls.assert_not_called()


def test_match_policy_rejects_missing_external_id_before_authentication() -> None:
    destination = SalesforceBulkDestination()
    destination.stage([{"Name": "Ada"}], _config(), _match_options("update_only"))

    with patch("httpx.Client") as client_cls:
        with pytest.raises(ValueError, match="non-empty 'External_Id__c'"):
            destination.finalize(_config(), _match_options("update_only"))

    client_cls.assert_not_called()


def test_match_policy_rejects_case_ambiguous_external_ids_before_authentication() -> None:
    destination = SalesforceBulkDestination()
    destination.stage(
        [
            {"External_Id__c": "customer-a"},
            {"External_Id__c": "CUSTOMER-A"},
        ],
        _config(),
        _match_options("update_only"),
    )

    with patch("httpx.Client") as client_cls:
        with pytest.raises(ValueError, match="differ only by case"):
            destination.finalize(_config(), _match_options("update_only"))

    client_cls.assert_not_called()


def test_match_policy_escapes_soql_literals_and_chunks_by_rendered_length(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    values = ["one", "O'Reilly", r"path\\name"]
    query = _build_external_id_query("Contact", "External_Id__c", ("O'Reilly", r"path\\name"))
    assert query.endswith("IN ('O\\'Reilly', 'path\\\\\\\\name')")

    one_value_limit = max(
        len(_build_external_id_query("Contact", "External_Id__c", (value,))) for value in values
    )
    monkeypatch.setattr("drt.destinations.salesforce_bulk._MAX_SOQL_QUERY_CHARS", one_value_limit)
    chunks = _soql_value_chunks(values, "Contact", "External_Id__c")

    assert chunks == [("one",), ("O'Reilly",), (r"path\\name",)]
    assert all(
        len(_build_external_id_query("Contact", "External_Id__c", chunk)) <= one_value_limit
        for chunk in chunks
    )


def test_match_policy_soql_chunk_boundary_counts_the_full_separator() -> None:
    values = [f"{index:04x}" for index in range(2_562)]
    chunks = _soql_value_chunks(values, "Contact", "External_Id__c")
    rendered = [_build_external_id_query("Contact", "External_Id__c", chunk) for chunk in chunks]

    assert len(chunks) == 2
    assert [value for chunk in chunks for value in chunk] == values
    assert all(len(query) <= 18_000 for query in rendered)


def test_match_policy_refuses_invalid_identifiers_and_unsafe_query_values() -> None:
    destination = SalesforceBulkDestination()
    invalid_config = _config().model_copy(update={"object_name": "Contact WHERE Name = 'x'"})

    with pytest.raises(ValueError, match="object_name must be a Salesforce API identifier"):
        destination.stage(
            [{"External_Id__c": "customer-a"}], invalid_config, _match_options("update_only")
        )

    assert destination._records == []

    with pytest.raises(ValueError, match="control characters"):
        _soql_string_literal("customer\n-a")


def test_match_policy_refuses_an_external_id_that_cannot_fit_a_safe_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("drt.destinations.salesforce_bulk._MAX_SOQL_QUERY_CHARS", 10)

    with pytest.raises(ValueError, match="too long"):
        _soql_value_chunks(["customer-a"], "Contact", "External_Id__c")


def test_match_policy_refuses_an_unexpected_or_ambiguous_query_result() -> None:
    with pytest.raises(ValueError, match="cannot be matched"):
        _record_query_match(
            {},
            {"customer-a"},
            {"customer-a": ["customer-a"]},
            {"Id": "003", "External_Id__c": "different"},
            "External_Id__c",
        )

    with pytest.raises(ValueError, match="Unsupported Salesforce match policy"):
        _partition_match_policy_records(
            [{"External_Id__c": "customer-a"}],
            "External_Id__c",
            "unexpected",
            {},
        )


def test_update_only_replaces_a_case_variant_source_id_column() -> None:
    selected, skipped = _partition_match_policy_records(
        [{"id": "untrusted", "External_Id__c": "customer-a", "Name": "Ada"}],
        "External_Id__c",
        "update_only",
        {"customer-a": "003000000000001AAA"},
    )

    assert skipped == 0
    assert selected == [
        _SubmittedRecord(
            0,
            {
                "External_Id__c": "customer-a",
                "Name": "Ada",
                "Id": "003000000000001AAA",
            },
        )
    ]


@pytest.mark.parametrize(
    ("job_status", "upload_status", "close_status", "message"),
    [
        (400, None, None, "Failed to create Salesforce job"),
        (200, 400, None, "Failed to upload Salesforce CSV"),
        (200, 201, 400, "Failed to close Salesforce job"),
    ],
)
def test_ingest_job_rejects_failures_at_every_write_step(
    job_status: int,
    upload_status: int | None,
    close_status: int | None,
    message: str,
) -> None:
    destination = SalesforceBulkDestination()
    client = MagicMock()
    client.post.return_value = _make_response(job_status, {"id": "ingest001"})
    if upload_status is not None:
        client.put.return_value = _make_response(upload_status)
    if close_status is not None:
        client.patch.return_value = _make_response(close_status)

    with pytest.raises(RuntimeError, match=message):
        destination._run_ingest_job(
            client,
            "https://test.salesforce.com",
            {"Authorization": "Bearer token"},
            _config(),
            [_SubmittedRecord(0, {"External_Id__c": "customer-a"})],
            "insert",
            RetryConfig(),
            MagicMock(),
        )


def test_salesforce_helpers_fail_closed_for_malformed_api_responses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_sf_env(monkeypatch)
    auth_client = MagicMock()
    auth_client.post.return_value = _make_response(401, text="unauthorized")
    with pytest.raises(RuntimeError, match="Salesforce auth failed"):
        _authenticate(auth_client, _config(), "https://test.salesforce.com")

    auth_client.post.return_value = _make_response(200, {})
    with pytest.raises(ValueError, match="missing access_token"):
        _authenticate(auth_client, _config(), "https://test.salesforce.com")

    with pytest.raises(ValueError, match="response is missing id"):
        _job_id(_make_response(200, {}), "query")

    with pytest.raises(ValueError, match="missing Id"):
        _record_query_match(
            {},
            {"customer-a"},
            {"customer-a": ["customer-a"]},
            {"External_Id__c": "customer-a"},
            "External_Id__c",
        )

    with pytest.raises(ValueError, match="missing Id"):
        _record_query_match(
            {},
            {"customer-a"},
            {"customer-a": ["customer-a"]},
            {"Id": "003"},
            "External_Id__c",
        )


def test_status_poll_rejects_timeout_and_non_object_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _config().model_copy(update={"poll_timeout_seconds": 1})
    client = MagicMock()

    timeout_clock = iter([0.0, 1.0])
    monkeypatch.setattr(
        "drt.destinations.salesforce_bulk.time.monotonic", lambda: next(timeout_clock)
    )
    with pytest.raises(TimeoutError, match="query job did not complete within 1s"):
        SalesforceBulkDestination._wait_for_job(
            client,
            "https://test.salesforce.com/query",
            {},
            config,
            RetryConfig(),
            MagicMock(),
            "query",
        )

    bad_status = _make_response(200)
    bad_status.json.return_value = []
    client.get.return_value = bad_status
    monkeypatch.setattr("drt.destinations.salesforce_bulk.time.monotonic", lambda: 0.0)
    with pytest.raises(ValueError, match="status is not a JSON object"):
        SalesforceBulkDestination._wait_for_job(
            client,
            "https://test.salesforce.com/query",
            {},
            config,
            RetryConfig(),
            MagicMock(),
            "query",
        )
