"""HubSpot association writes (``object_type: associations``).

Links existing records by HubSpot record ID through HubSpot's date-based
(2026-09) batch endpoints.
Creates the default link, or the type named by ``association_type``. Never deletes.

With ``only_if_none`` a source record that already has any link to the target
object type is skipped, and at most one link is written per source record in a
``load()`` call. This is best effort, not a guarantee: it is a read followed by
a write, so overlapping runs or a person editing in between can still add a
link, and a typed write can then replace that pair's label.

A row counts as written only when HubSpot returns the expected status and lists
its pair in ``results``.
"""

from __future__ import annotations

import json
from typing import Any

import httpx

from drt.config.models import HubSpotDestinationConfig, RetryConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.destinations.rate_limiter import RateLimiterBackend
from drt.destinations.retry import OperationSafety, with_retry
from drt.destinations.row_errors import record_row_error
from drt.templates.renderer import render_template

_ASSOCIATIONS_API = "https://api.hubapi.com/crm/associations/2026-09"
# Kept well under HubSpot's per-request limit for batch association writes.
_BATCH_SIZE = 100


def _render_id(template: str, record: dict[str, Any]) -> str:
    """Render a record ID and reject anything that is not a HubSpot ID."""
    value = render_template(template, record).strip()
    if not (value.isascii() and value.isdigit()):
        raise ValueError(f"expected a numeric HubSpot record ID, got {value!r}")
    return value


def _complete_body(response: httpx.Response, expected_status: int) -> dict[str, Any]:
    """Return the body of a finished batch response, or raise if it is not one."""
    if response.status_code not in (expected_status, 207):
        raise ValueError(f"unexpected HubSpot status {response.status_code}")
    body = response.json()
    if (
        not isinstance(body, dict)
        or body.get("status") != "COMPLETE"
        or not isinstance(body.get("results"), list)
    ):
        raise ValueError(f"unusable HubSpot batch response: {response.text[:400]}")
    return body


def _linked_sources(response: httpx.Response, source_ids: list[str]) -> tuple[set[str], set[str]]:
    """Split a batch read into sources that have a link and sources that have none.

    HubSpot answers 207 for records without links and lists them under
    ``errors`` as NO_ASSOCIATIONS_FOUND. A source in neither set is unknown,
    and the caller must not write to it.
    """
    body = _complete_body(response, 200)

    linked: set[str] = set()
    unlinked: set[str] = set()
    for item in body["results"]:
        (linked if item["to"] else unlinked).add(str(item["from"]["id"]))
    for error in body.get("errors") or []:
        if str(error.get("subCategory", "")).endswith("NO_ASSOCIATIONS_FOUND"):
            found = (error.get("context") or {}).get("fromObjectId") or []
            unlinked.update(str(value) for value in found)
    return linked, unlinked & set(source_ids)


def _written_pairs(
    response: httpx.Response, expected_status: int
) -> tuple[set[tuple[str, str]], list[Any]]:
    """Return the pairs a batch write confirmed, plus its errors."""
    body = _complete_body(response, expected_status)
    pairs: set[tuple[str, str]] = set()
    for item in body["results"]:
        # The default endpoint nests the IDs; batch/create returns them flat.
        if "fromObjectId" in item:
            pairs.add((str(item["fromObjectId"]), str(item["toObjectId"])))
        else:
            pairs.add((str(item["from"]["id"]), str(item["to"]["id"])))
    return pairs, body.get("errors") or []


def _error_for(source: str, target: str, errors: list[Any]) -> str:
    """Pick the errors that name this row's IDs, or all of them if none does."""
    if not errors:
        return "HubSpot did not list this pair in the response results"
    matching = []
    for error in errors:
        context = error.get("context") or {}
        named = {str(value) for values in context.values() for value in values}
        if source in named or target in named:
            matching.append(error)
    return json.dumps(matching or errors, default=str)[:500]


def load_associations(
    records: list[dict[str, Any]],
    config: HubSpotDestinationConfig,
    sync_options: SyncOptions,
    headers: dict[str, str],
    rate_limiter: RateLimiterBackend,
    retry_config: RetryConfig,
) -> SyncResult:
    """Create one association per record, in batches."""
    assert config.from_ is not None and config.to is not None  # config validation
    base_url = f"{_ASSOCIATIONS_API}/{config.from_.object_type}/{config.to.object_type}"
    write_path = "batch/associate/default"
    write_status = 200
    extra: dict[str, Any] = {}
    if config.association_type is not None:
        write_path = "batch/create"
        write_status = 201
        extra["types"] = [
            {
                "associationCategory": config.association_category,
                "associationTypeId": config.association_type,
            }
        ]
    result = SyncResult()
    # Sources already written in this load, so a later row cannot add a second link.
    written: set[str] = set()

    def fail(
        index: int,
        error: Exception,
        http_status: int | None = None,
        message: str | None = None,
    ) -> None:
        record_row_error(
            result,
            index,
            json.dumps(records[index], default=str)[:200],
            error,
            http_status=http_status,
            error_message=message,
        )

    with httpx.Client(timeout=30.0) as client:

        def post(path: str, inputs: list[Any]) -> httpx.Response:
            def send() -> httpx.Response:
                response = client.post(
                    f"{base_url}/{path}", json={"inputs": inputs}, headers=headers
                )
                response.raise_for_status()
                return response

            rate_limiter.acquire()
            # A read changes nothing, and creating a link that already exists
            # changes nothing, so a replay after a lost response is safe.
            return with_retry(send, retry_config, operation=OperationSafety.IDEMPOTENT)

        def fail_all(indexes: list[int], error: Exception) -> None:
            status = None
            message = None
            if isinstance(error, httpx.HTTPStatusError):
                status = error.response.status_code
                message = error.response.text[:500]
            for index in indexes:
                fail(index, error, status, message)

        for start in range(0, len(records), _BATCH_SIZE):
            rows: list[tuple[int, str, str]] = []
            stop = False
            for index in range(start, min(start + _BATCH_SIZE, len(records))):
                try:
                    source = _render_id(config.from_.id, records[index])
                    target = _render_id(config.to.id, records[index])
                except ValueError as e:
                    fail(index, e)
                    if sync_options.on_error == "fail":
                        stop = True
                        break
                    continue
                rows.append((index, source, target))

            if stop:
                break

            # One pass, unless only_if_none holds back later rows for a source:
            # those get a turn if the earlier row was not confirmed.
            while rows and not stop:
                later: list[tuple[int, str, str]] = []

                if config.only_if_none:
                    pending = [row for row in rows if row[1] not in written]
                    result.skipped += len(rows) - len(pending)
                    if not pending:
                        break
                    # Read again on every pass: a write that looked like a
                    # failure may still have created the link.
                    source_ids = list(dict.fromkeys(source for _, source, _ in pending))
                    try:
                        response = post("batch/read", [{"id": value} for value in source_ids])
                        linked, unlinked = _linked_sources(response, source_ids)
                    except Exception as e:
                        fail_all([index for index, _, _ in pending], e)
                        stop = sync_options.on_error == "fail"
                        break

                    rows = []
                    chosen: set[str] = set()
                    for index, source, target in pending:
                        if source in linked:
                            result.skipped += 1
                        elif source not in unlinked:
                            fail(index, ValueError(f"could not read existing links for {source}"))
                            if sync_options.on_error == "fail":
                                stop = True
                                break
                        elif source in chosen:
                            later.append((index, source, target))
                        else:
                            chosen.add(source)
                            rows.append((index, source, target))
                    if stop or not rows:
                        break

                try:
                    response = post(
                        write_path,
                        [
                            {"from": {"id": source}, "to": {"id": target}, **extra}
                            for _, source, target in rows
                        ],
                    )
                    confirmed, errors = _written_pairs(response, write_status)
                except Exception as e:
                    fail_all([index for index, _, _ in rows], e)
                    stop = sync_options.on_error == "fail"
                else:
                    for index, source, target in rows:
                        if (source, target) in confirmed:
                            result.success += 1
                            written.add(source)
                        else:
                            message = _error_for(source, target, errors)
                            fail(index, ValueError(message), response.status_code, message)
                            stop = sync_options.on_error == "fail"
                rows = later

            if stop:
                break

    return result
