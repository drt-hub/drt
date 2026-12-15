"""Salesforce Bulk API 2.0 destination.

Implements the StagedDestination protocol: records are accumulated via
``stage()``, then uploaded as a single CSV job in ``finalize()``. Normal
``upsert`` writes retain that direct path. ``update_only`` and ``create_only``
first run a Bulk Query for the configured external IDs, then submit only the
matching update or missing insert subset (#757).
"""

from __future__ import annotations

import csv
import io
import re
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any

import httpx

from drt.config.credentials import resolve_env
from drt.config.models import (
    DestinationConfig,
    RetryConfig,
    SalesforceBulkDestinationConfig,
    SyncOptions,
)
from drt.destinations.base import SyncResult
from drt.destinations.rate_limiter import RateLimiter, RateLimiterBackend, resolve_rate_limiter
from drt.destinations.retry import DeliveryUnknownTimeout, resolve_retry, with_retry
from drt.destinations.row_errors import RowError

_API_VERSION = "v58.0"
# Salesforce limits a SOQL request to 20,000 characters. Leave headroom for
# the SELECT/WHERE shape and escaping rather than hoping a count of IDs happens
# to fit for every external-ID value length.
_MAX_SOQL_QUERY_CHARS = 18_000
_SOQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")
_SALESFORCE_ID_RE = re.compile(r"^[A-Za-z0-9]{15}(?:[A-Za-z0-9]{3})?$")
_SALESFORCE_ID_SUFFIX_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"


@dataclass(frozen=True)
class _SubmittedRecord:
    """One ingest row together with its index in the full staged input."""

    batch_index: int
    record: dict[str, Any]


@dataclass(frozen=True)
class _FailedResultAttribution:
    """Failed-results row positions and whether every position is exact."""

    batch_indices: list[int]
    is_unambiguous: bool


class SalesforceBulkDestination:
    """Upload records to Salesforce via Bulk API 2.0."""

    def __init__(self) -> None:
        self._records: list[dict[str, Any]] = []

    def stage(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Accumulate records for later bulk upload — no HTTP calls here."""
        assert isinstance(config, SalesforceBulkDestinationConfig)
        _validate_match_policy_config(config, sync_options)
        self._records.extend(records)

    def finalize(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Flush staged rows through Salesforce Bulk API 2.0.

        Non-default match policies require an ``operation: upsert``
        configuration. Salesforce accepts an external ID only for an upsert
        job; it requires the internal ``Id`` for ``update`` and an ``insert``
        job cannot describe an existing row as a normal skip. A Bulk Query
        therefore resolves the external IDs first, and only the allowed
        subset is sent to one ingest job.
        """
        assert isinstance(config, SalesforceBulkDestinationConfig)
        policy = sync_options.match_policy
        _validate_match_policy_config(config, sync_options)
        if not self._records:
            return SyncResult(rows_extracted=0)

        record_count = len(self._records)
        external_ids: list[str] = []
        if policy != "upsert":
            external_ids = _external_id_values(self._records, config.external_id_field, policy)

        instance_url = (resolve_env(config.instance_url, config.instance_url_env) or "").rstrip("/")
        retry_config = resolve_retry(config.retry, sync_options)
        rate_limiter = resolve_rate_limiter(config, sync_options, limiter_factory=RateLimiter)

        with httpx.Client(timeout=30.0) as client:
            auth_headers = _authenticate(client, config, instance_url)
            skipped_no_match = 0
            if policy == "upsert":
                records_to_write = [
                    _SubmittedRecord(batch_index=index, record=record)
                    for index, record in enumerate(self._records)
                ]
                operation = config.operation
            else:
                existing = self._lookup_existing_ids(
                    client,
                    instance_url,
                    auth_headers,
                    config,
                    external_ids,
                    retry_config,
                    rate_limiter,
                )
                records_to_write, skipped_no_match = _partition_match_policy_records(
                    self._records,
                    config.external_id_field,
                    policy,
                    existing,
                )
                operation = "update" if policy == "update_only" else "insert"

            if not records_to_write:
                self._records.clear()
                return SyncResult(
                    rows_extracted=record_count,
                    skipped=skipped_no_match,
                    skipped_no_match=skipped_no_match,
                )

            result = self._run_ingest_job(
                client,
                instance_url,
                auth_headers,
                config,
                records_to_write,
                operation,
                retry_config,
                rate_limiter,
                strict_failure_attribution=policy != "upsert",
            )

        self._records.clear()
        result.rows_extracted = record_count
        result.skipped += skipped_no_match
        result.skipped_no_match += skipped_no_match
        return result

    def _lookup_existing_ids(
        self,
        client: httpx.Client,
        instance_url: str,
        auth_headers: dict[str, str],
        config: SalesforceBulkDestinationConfig,
        external_ids: list[str],
        retry_config: RetryConfig,
        rate_limiter: RateLimiterBackend,
    ) -> dict[str, str]:
        """Return the Salesforce record ID for every matching external ID.

        Results are fetched page by page until Salesforce returns the required
        ``Sforce-Locator: null`` sentinel. Missing or repeated locators fail
        closed: treating a truncated response as "no match" could cause a
        forbidden create or skip a required update.
        """
        existing: dict[str, str] = {}
        for values in _soql_value_chunks(
            external_ids, config.object_name, config.external_id_field
        ):
            query = _build_external_id_query(config.object_name, config.external_id_field, values)
            rate_limiter.acquire()
            response = client.post(
                f"{instance_url}/services/data/{_API_VERSION}/jobs/query",
                headers={**auth_headers, "Content-Type": "application/json"},
                json={"operation": "query", "query": query, "contentType": "CSV"},
            )
            if response.status_code != 200:
                raise RuntimeError(
                    "Failed to create Salesforce match-policy query job "
                    f"({response.status_code}): {response.text}"
                )
            query_job_id = _job_id(response, "match-policy query")
            self._wait_for_job(
                client,
                f"{instance_url}/services/data/{_API_VERSION}/jobs/query/{query_job_id}",
                auth_headers,
                config,
                retry_config,
                rate_limiter,
                "query",
            )

            requested = set(values)
            requested_casefolded: dict[str, list[str]] = {}
            for value in values:
                requested_casefolded.setdefault(value.casefold(), []).append(value)
            seen_locators: set[str] = set()
            locator: str | None = None
            while True:
                params = {"locator": locator} if locator is not None else None

                def _get_results() -> httpx.Response:
                    rate_limiter.acquire()
                    result = client.get(
                        f"{instance_url}/services/data/{_API_VERSION}/jobs/query/{query_job_id}/results",
                        headers={**auth_headers, "Accept": "text/csv"},
                        params=params,
                    )
                    result.raise_for_status()
                    return result

                results = with_retry(_get_results, retry_config)
                for row in csv.DictReader(io.StringIO(results.text)):
                    _record_query_match(
                        existing,
                        requested,
                        requested_casefolded,
                        row,
                        config.external_id_field,
                    )

                next_locator = results.headers.get("Sforce-Locator")
                if next_locator is None:
                    raise ValueError(
                        "Salesforce match-policy query response omitted the Sforce-Locator header."
                    )
                if next_locator.lower() == "null":
                    break
                if next_locator in seen_locators:
                    raise ValueError(
                        "Salesforce match-policy query repeated a result locator; refusing "
                        "to treat an incomplete result as a no-match."
                    )
                seen_locators.add(next_locator)
                locator = next_locator
        return existing

    def _run_ingest_job(
        self,
        client: httpx.Client,
        instance_url: str,
        auth_headers: dict[str, str],
        config: SalesforceBulkDestinationConfig,
        records: list[_SubmittedRecord],
        operation: str,
        retry_config: RetryConfig,
        rate_limiter: RateLimiterBackend,
        strict_failure_attribution: bool = False,
    ) -> SyncResult:
        """Submit one homogeneous Bulk API ingest job and collect its result."""
        job_payload: dict[str, str] = {
            "object": config.object_name,
            "operation": operation,
            "contentType": "CSV",
            "lineEnding": "LF",
        }
        if operation == "upsert":
            job_payload["externalIdFieldName"] = config.external_id_field

        try:
            job_response = client.post(
                f"{instance_url}/services/data/{_API_VERSION}/jobs/ingest",
                headers={**auth_headers, "Content-Type": "application/json"},
                json=job_payload,
            )
        except (httpx.ReadTimeout, httpx.WriteTimeout) as error:
            raise DeliveryUnknownTimeout("Salesforce ingest job creation", cause=error) from error
        if job_response.status_code != 200:
            raise RuntimeError(
                f"Failed to create Salesforce job ({job_response.status_code}): {job_response.text}"
            )
        job_id = _job_id(job_response, "ingest")

        try:
            upload_response = client.put(
                f"{instance_url}/services/data/{_API_VERSION}/jobs/ingest/{job_id}/batches",
                headers={**auth_headers, "Content-Type": "text/csv"},
                content=_records_csv([submitted.record for submitted in records]).encode("utf-8"),
            )
        except (httpx.ReadTimeout, httpx.WriteTimeout) as error:
            raise DeliveryUnknownTimeout("Salesforce ingest upload", cause=error) from error
        if upload_response.status_code != 201:
            raise RuntimeError(
                f"Failed to upload Salesforce CSV ({upload_response.status_code}): "
                f"{upload_response.text}"
            )

        try:
            close_response = client.patch(
                f"{instance_url}/services/data/{_API_VERSION}/jobs/ingest/{job_id}",
                headers={**auth_headers, "Content-Type": "application/json"},
                json={"state": "UploadComplete"},
            )
        except (httpx.ReadTimeout, httpx.WriteTimeout) as error:
            raise DeliveryUnknownTimeout("Salesforce ingest job trigger", cause=error) from error
        if close_response.status_code != 200:
            raise RuntimeError(
                f"Failed to close Salesforce job ({close_response.status_code}): "
                f"{close_response.text}"
            )

        final_state = self._wait_for_job(
            client,
            f"{instance_url}/services/data/{_API_VERSION}/jobs/ingest/{job_id}",
            auth_headers,
            config,
            retry_config,
            rate_limiter,
            "ingest",
        )
        records_processed = int(final_state.get("numberRecordsProcessed", 0))
        records_failed = int(final_state.get("numberRecordsFailed", 0))

        row_errors: list[RowError] = []
        row_error_indices_trustworthy = False
        if records_failed > 0:
            failed_response = client.get(
                f"{instance_url}/services/data/{_API_VERSION}/jobs/ingest/{job_id}/failedResults",
                headers=auth_headers,
            )
            failed_response.raise_for_status()
            failed_rows = list(csv.DictReader(io.StringIO(failed_response.text)))
            if len(failed_rows) != records_failed:
                # The ingest job has already completed, so raising here would
                # leave a partially accepted strict-policy job with no DLQ
                # record. Emit an untrusted diagnostic instead; the engine
                # retains the full staged set for a fail-closed replay.
                row_errors.append(
                    RowError(
                        batch_index=-1,
                        record_preview="<unattributed Salesforce failed-results response>",
                        http_status=None,
                        error_message=(
                            "Salesforce failed-results response count does not match the ingest "
                            "job's reported failed count; unable to attribute failed records."
                        ),
                    )
                )
            else:
                try:
                    attribution = _failed_result_batch_indices(
                        failed_rows,
                        records,
                        strict=strict_failure_attribution,
                    )
                except RuntimeError as error:
                    # Non-default policies demand exact original-row indices,
                    # but a malformed Bulk response arrives after Salesforce
                    # may have committed other rows. Carry an untrusted result
                    # to the engine rather than dropping the whole failure
                    # outside its DLQ path.
                    row_errors.append(
                        RowError(
                            batch_index=-1,
                            record_preview="<unattributed Salesforce failed-results response>",
                            http_status=None,
                            error_message=str(error),
                        )
                    )
                else:
                    row_error_indices_trustworthy = attribution.is_unambiguous
                    for row, batch_index in zip(
                        failed_rows, attribution.batch_indices, strict=True
                    ):
                        row_errors.append(
                            RowError(
                                batch_index=batch_index,
                                record_preview=str(row)[:200],
                                http_status=None,
                                error_message=row.get("sf__Error", "unknown error"),
                            )
                        )

        return SyncResult(
            rows_extracted=len(records),
            success=records_processed - records_failed,
            failed=records_failed,
            row_errors=row_errors,
            row_error_indices_trustworthy=row_error_indices_trustworthy,
        )

    @staticmethod
    def _wait_for_job(
        client: httpx.Client,
        job_url: str,
        auth_headers: dict[str, str],
        config: SalesforceBulkDestinationConfig,
        retry_config: RetryConfig,
        rate_limiter: RateLimiterBackend,
        job_kind: str,
    ) -> dict[str, Any]:
        """Poll one Bulk query or ingest job within its configured deadline."""
        deadline = time.monotonic() + config.poll_timeout_seconds
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timeout = TimeoutError(
                    f"Salesforce {job_kind} job did not complete within "
                    f"{config.poll_timeout_seconds}s"
                )
                if job_kind == "ingest":
                    raise DeliveryUnknownTimeout(
                        "Salesforce ingest job poll", cause=timeout
                    ) from timeout
                raise timeout

            def _poll_status() -> httpx.Response:
                rate_limiter.acquire()
                request_remaining = deadline - time.monotonic()
                response = client.get(
                    job_url,
                    headers=auth_headers,
                    timeout=max(0.1, min(30.0, request_remaining)),
                )
                response.raise_for_status()
                return response

            poll_retry_config = retry_config.model_copy(
                update={"max_backoff": min(retry_config.max_backoff, remaining)}
            )
            try:
                poll_response = with_retry(_poll_status, poll_retry_config)
            except (httpx.TimeoutException, TimeoutError) as error:
                if job_kind == "ingest":
                    raise DeliveryUnknownTimeout(
                        "Salesforce ingest job poll", cause=error
                    ) from error
                raise
            if time.monotonic() > deadline:
                timeout = TimeoutError(
                    f"Salesforce {job_kind} job did not complete within "
                    f"{config.poll_timeout_seconds}s"
                )
                if job_kind == "ingest":
                    raise DeliveryUnknownTimeout(
                        "Salesforce ingest job poll", cause=timeout
                    ) from timeout
                raise timeout
            raw_state = poll_response.json()
            if not isinstance(raw_state, dict):
                raise ValueError(f"Salesforce {job_kind} job status is not a JSON object.")
            state: dict[str, Any] = {str(key): value for key, value in raw_state.items()}
            state_name = state.get("state", "")
            if state_name == "JobComplete":
                return state
            if state_name in ("Failed", "Aborted"):
                raise RuntimeError(f"Salesforce {job_kind} job ended with state: {state_name}")
            time.sleep(config.poll_interval_seconds)

    def supported_match_policies(self) -> frozenset[str]:
        """Salesforce Bulk supports all match policies for upsert configurations."""
        return frozenset({"upsert", "update_only", "create_only"})


def _authenticate(
    client: httpx.Client,
    config: SalesforceBulkDestinationConfig,
    instance_url: str,
) -> dict[str, str]:
    response = client.post(
        f"{instance_url}/services/oauth2/token",
        data={
            "grant_type": "password",
            "client_id": resolve_env(None, config.client_id_env),
            "client_secret": resolve_env(None, config.client_secret_env),
            "username": resolve_env(None, config.username_env),
            "password": resolve_env(None, config.password_env),
        },
    )
    if response.status_code != 200:
        raise RuntimeError(f"Salesforce auth failed ({response.status_code}): {response.text}")
    access_token = response.json().get("access_token")
    if not isinstance(access_token, str) or not access_token:
        raise ValueError("Salesforce auth response is missing access_token.")
    return {"Authorization": f"Bearer {access_token}"}


def _job_id(response: httpx.Response, job_kind: str) -> str:
    job_id = response.json().get("id")
    if not isinstance(job_id, str) or not job_id:
        raise ValueError(f"Salesforce {job_kind} job response is missing id.")
    return job_id


def _records_csv(records: list[dict[str, Any]]) -> str:
    """Serialize every first-seen record key, including sparse later fields (#1134)."""
    fieldnames = _record_fieldnames(records)
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=fieldnames, lineterminator="\n")
    writer.writeheader()
    writer.writerows(records)
    return buffer.getvalue()


def _record_fieldnames(records: list[dict[str, Any]]) -> list[str]:
    """Return the stable union of CSV columns used for an ingest job."""
    fieldnames: list[str] = []
    seen: set[str] = set()
    for record in records:
        for key in record:
            if key not in seen:
                seen.add(key)
                fieldnames.append(key)

    return fieldnames


def _validate_match_policy_config(
    config: SalesforceBulkDestinationConfig, sync_options: SyncOptions
) -> None:
    """Reject unsupported match-policy configuration before rows are staged."""
    policy = sync_options.match_policy
    if policy == "upsert":
        return
    if config.operation != "upsert":
        raise ValueError(
            "Salesforce Bulk destination: sync.match_policy requires "
            "destination.operation: upsert. Remove match_policy when using "
            f"operation: {config.operation}."
        )
    if policy == "create_only" and config.external_id_field == "Id":
        raise ValueError(
            "Salesforce Bulk destination: sync.match_policy: create_only requires "
            "a writable custom external_id_field, not the read-only Salesforce Id."
        )
    _validate_soql_identifier(config.object_name, "destination.object_name")
    _validate_soql_identifier(config.external_id_field, "destination.external_id_field")


def _validate_soql_identifier(value: str, field_name: str) -> None:
    if not _SOQL_IDENTIFIER_RE.fullmatch(value):
        raise ValueError(
            f"Salesforce Bulk destination: {field_name} must be a Salesforce API identifier "
            "when sync.match_policy is update_only or create_only."
        )


def _external_id_values(records: list[dict[str, Any]], field_name: str, policy: str) -> list[str]:
    """Read one non-empty external ID per record in stable first-seen order."""
    values: list[str] = []
    seen: set[str] = set()
    casefolded_values: dict[str, str] = {}
    for index, record in enumerate(records):
        value = record.get(field_name)
        if value is None or not str(value).strip():
            raise ValueError(
                f"Salesforce Bulk destination: sync.match_policy: {policy} requires every "
                f"record to contain a non-empty {field_name!r} external ID (row {index + 1})."
            )
        if field_name == "Id":
            normalized = _normalize_salesforce_id(value)
            if normalized in seen:
                raise ValueError(
                    "Salesforce Bulk destination: sync.match_policy cannot safely classify "
                    "multiple staged rows for the same Salesforce Id."
                )
            seen.add(normalized)
            values.append(normalized)
            continue
        text = str(value)
        if text in seen:
            raise ValueError(
                "Salesforce Bulk destination: sync.match_policy cannot safely classify "
                "multiple staged rows for the same external ID."
            )
        same_casefold = casefolded_values.get(text.casefold())
        if same_casefold is not None and same_casefold != text:
            raise ValueError(
                "Salesforce Bulk destination: sync.match_policy cannot safely classify "
                "external IDs that differ only by case in one batch."
            )
        casefolded_values[text.casefold()] = text
        seen.add(text)
        values.append(text)
    return values


def _soql_value_chunks(
    values: list[str], object_name: str, external_id_field: str
) -> list[tuple[str, ...]]:
    """Chunk values so every generated SOQL query stays below Salesforce's limit."""
    select_fields = "Id" if external_id_field == "Id" else f"Id, {external_id_field}"
    query_prefix = f"SELECT {select_fields} FROM {object_name} WHERE {external_id_field} IN ("
    chunks: list[tuple[str, ...]] = []
    current: list[str] = []
    current_length = len(query_prefix) + 1  # closing ')'
    for value in values:
        literal_length = len(_soql_string_literal(value))
        addition = literal_length + (2 if current else 0)
        if current and current_length + addition > _MAX_SOQL_QUERY_CHARS:
            chunks.append(tuple(current))
            current = []
            current_length = len(query_prefix) + 1
            addition = literal_length
        if current_length + addition > _MAX_SOQL_QUERY_CHARS:
            raise ValueError(
                "Salesforce Bulk destination: an external ID is too long for a safe "
                "match-policy query."
            )
        current.append(value)
        current_length += addition
    if current:
        chunks.append(tuple(current))
    return chunks


def _build_external_id_query(
    object_name: str, external_id_field: str, values: tuple[str, ...]
) -> str:
    select_fields = "Id" if external_id_field == "Id" else f"Id, {external_id_field}"
    literals = ", ".join(_soql_string_literal(value) for value in values)
    return f"SELECT {select_fields} FROM {object_name} WHERE {external_id_field} IN ({literals})"


def _soql_string_literal(value: str) -> str:
    if any(ord(character) < 32 for character in value):
        raise ValueError(
            "Salesforce Bulk destination: external IDs used by sync.match_policy must not "
            "contain control characters."
        )
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _record_query_match(
    existing: dict[str, str],
    requested: set[str],
    requested_casefolded: dict[str, list[str]],
    row: dict[str | None, str | None],
    external_id_field: str,
) -> None:
    record_id = row.get("Id")
    if not isinstance(record_id, str) or not record_id:
        raise ValueError(
            "Salesforce match-policy query result is missing Id or the configured external ID."
        )
    external_id = (
        _normalize_salesforce_id(record_id)
        if external_id_field == "Id"
        else row.get(external_id_field)
    )
    if not isinstance(external_id, str):
        raise ValueError(
            "Salesforce match-policy query result is missing Id or the configured external ID."
        )

    source_external_id = external_id
    if source_external_id not in requested:
        casefolded = requested_casefolded.get(source_external_id.casefold(), [])
        if len(casefolded) != 1:
            raise ValueError(
                "Salesforce match-policy query returned an external ID that cannot be matched "
                "unambiguously to the staged input."
            )
        source_external_id = casefolded[0]

    previous = existing.get(source_external_id)
    if previous is not None and previous != record_id:
        raise ValueError(
            "Salesforce match-policy query found multiple records for one external ID; "
            "refusing to update or classify it as new."
        )
    existing[source_external_id] = record_id


def _partition_match_policy_records(
    records: list[dict[str, Any]],
    external_id_field: str,
    policy: str,
    existing: dict[str, str],
) -> tuple[list[_SubmittedRecord], int]:
    """Return writeable records and the count safely skipped by match policy."""
    selected: list[_SubmittedRecord] = []
    skipped = 0
    for index, record in enumerate(records):
        source_external_id = record[external_id_field]
        key = (
            _normalize_salesforce_id(source_external_id)
            if external_id_field == "Id"
            else str(source_external_id)
        )
        destination_id = existing.get(key)
        if policy == "update_only":
            if destination_id is None:
                skipped += 1
                continue
            # Salesforce's update job requires the internal Id. It is
            # authoritative over an accidental source-side Id column.
            updated_record = {
                key: destination_id if key == "Id" else value
                for key, value in record.items()
                if key.casefold() != "id" or key == "Id"
            }
            if "Id" not in updated_record:
                updated_record["Id"] = destination_id
            selected.append(
                _SubmittedRecord(
                    index,
                    updated_record,
                )
            )
        elif policy == "create_only":
            if destination_id is not None:
                skipped += 1
                continue
            selected.append(_SubmittedRecord(index, dict(record)))
        else:  # Defensive: callers only reach this helper for non-default policies.
            raise ValueError(f"Unsupported Salesforce match policy {policy!r}.")
    return selected, skipped


def _normalize_salesforce_id(value: Any) -> str:
    """Return a canonical 18-character Salesforce record ID.

    A 15-character ID is case-sensitive, while its three-character suffix
    encodes that case in the 18-character form. Result files always use the
    latter, so match-policy lookups must normalize before deduplicating or
    joining source and Salesforce values.
    """
    text = str(value)
    if not _SALESFORCE_ID_RE.fullmatch(text):
        raise ValueError(
            "Salesforce Bulk destination: native Id values used by sync.match_policy "
            "must be 15 or 18 alphanumeric characters."
        )
    if len(text) == 15:
        return text + _salesforce_id_suffix(text)

    suffix = text[15:].upper()
    if any(character not in _SALESFORCE_ID_SUFFIX_ALPHABET for character in suffix):
        raise ValueError(
            "Salesforce Bulk destination: native 18-character Id has an invalid checksum suffix."
        )
    prefix: list[str] = []
    for index, character in enumerate(text[:15]):
        mask = _SALESFORCE_ID_SUFFIX_ALPHABET.index(suffix[index // 5])
        if character.isalpha():
            prefix.append(character.upper() if mask & (1 << (index % 5)) else character.lower())
        else:
            prefix.append(character)
    canonical_prefix = "".join(prefix)
    if _salesforce_id_suffix(canonical_prefix) != suffix:
        raise ValueError(
            "Salesforce Bulk destination: native 18-character Id has an invalid checksum suffix."
        )
    return canonical_prefix + suffix


def _salesforce_id_suffix(identifier: str) -> str:
    suffix = ""
    for offset in range(0, 15, 5):
        mask = 0
        for bit, character in enumerate(identifier[offset : offset + 5]):
            if "A" <= character <= "Z":
                mask |= 1 << bit
        suffix += _SALESFORCE_ID_SUFFIX_ALPHABET[mask]
    return suffix


def _failed_result_batch_indices(
    rows: list[dict[str | None, str | None]],
    records: list[_SubmittedRecord],
    *,
    strict: bool,
) -> _FailedResultAttribution:
    """Map failed-result rows to staged indices in linear time.

    Bulk API failed-results responses include the submitted CSV fields but do
    not preserve upload order. The index uses every cell from the CSV row,
    including blank cells for omitted sparse fields, so a sparse source record
    cannot match a different, wider record. Non-default match policies have
    unique external IDs and must be attributed exactly; a malformed response
    therefore fails closed. Ordinary upserts retain their historic best-effort
    row errors for duplicate submitted CSV rows, which Salesforce cannot
    distinguish in failed-results output.
    """
    fieldnames = _record_fieldnames([submitted.record for submitted in records])
    indices_by_csv_row: defaultdict[tuple[str, ...], deque[int]] = defaultdict(deque)
    for submitted in records:
        indices_by_csv_row[_record_csv_signature(submitted.record, fieldnames)].append(
            submitted.batch_index
        )

    expected_fields = {"sf__Id", "sf__Error", *fieldnames}
    batch_indices: list[int] = []
    is_unambiguous = True
    for fallback_position, row in enumerate(rows):
        # Failed-results rows must retain Salesforce's two metadata columns and
        # every submitted CSV field. DictReader stores overflow cells under
        # None, while malformed values can also arrive from a non-CSV client;
        # neither is safe to use for strict attribution.
        if set(row) == expected_fields and all(
            isinstance(row[field_name], str) for field_name in expected_fields
        ):
            matching_indices = indices_by_csv_row.get(
                tuple(_csv_cell(row[field_name]) for field_name in fieldnames)
            )
        else:
            matching_indices = None

        if matching_indices:
            if strict and len(matching_indices) != 1:
                raise RuntimeError(
                    "Salesforce failed-results row cannot be unambiguously attributed to one "
                    "staged record; refusing to create a misdirected dead letter."
                )
            if len(matching_indices) != 1:
                is_unambiguous = False
            batch_indices.append(matching_indices.popleft())
            continue

        if strict:
            raise RuntimeError(
                "Salesforce failed-results row cannot be unambiguously attributed to one "
                "staged record; refusing to create a misdirected dead letter."
            )

        # The default upsert path permits duplicate source rows. Salesforce's
        # failed-results CSV cannot distinguish identical submissions, but it
        # must still surface a row error instead of turning a completed job
        # into a run-level failure. Use a stable best-effort source index.
        is_unambiguous = False
        batch_indices.append(records[min(fallback_position, len(records) - 1)].batch_index)
    return _FailedResultAttribution(
        batch_indices=batch_indices,
        is_unambiguous=is_unambiguous,
    )


def _record_csv_signature(record: dict[str, Any], fieldnames: list[str]) -> tuple[str, ...]:
    """Return the cells exactly as :func:`_records_csv` serializes one record."""
    return tuple(_csv_cell(record.get(field_name)) for field_name in fieldnames)


def _csv_cell(value: Any) -> str:
    """Mirror ``csv.DictWriter``'s scalar representation for result matching."""
    return "" if value is None else str(value)
