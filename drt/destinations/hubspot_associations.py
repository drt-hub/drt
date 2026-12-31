"""HubSpot association writes (``object_type: associations``).

Links existing records by HubSpot record ID through the v4 batch endpoint.
Creates default (unlabelled) links only and never deletes.

With ``only_if_none`` a source record that already has any link to the target
object type is skipped, and at most one link is written per source record.
This is a read followed by a write, not an atomic operation: a link that
someone adds between the two calls is not seen.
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

_ASSOCIATIONS_API = "https://api.hubapi.com/crm/v4/associations"
# Kept well under HubSpot's per-request limit for batch association writes.
_BATCH_SIZE = 100


def _render_id(template: str, record: dict[str, Any]) -> str:
    """Render a record ID and reject anything that is not a HubSpot ID."""
    value = render_template(template, record).strip()
    if not (value.isascii() and value.isdigit()):
        raise ValueError(f"expected a numeric HubSpot record ID, got {value!r}")
    return value


def _linked_sources(response: httpx.Response, source_ids: list[str]) -> tuple[set[str], set[str]]:
    """Split a batch read into sources that have a link and sources that have none.

    HubSpot answers 207 for records without links and lists them under
    ``errors`` as NO_ASSOCIATIONS_FOUND. A source in neither set is unknown,
    and the caller must not write to it.
    """
    body = response.json()
    if not isinstance(body, dict) or not isinstance(body.get("results"), list):
        raise ValueError("HubSpot association read has no usable results list")

    linked: set[str] = set()
    unlinked: set[str] = set()
    for item in body["results"]:
        (linked if item["to"] else unlinked).add(str(item["from"]["id"]))
    for error in body.get("errors") or []:
        if str(error.get("subCategory", "")).endswith("NO_ASSOCIATIONS_FOUND"):
            found = (error.get("context") or {}).get("fromObjectId") or []
            unlinked.update(str(value) for value in found)
    return linked, unlinked & set(source_ids)


def load_associations(
    records: list[dict[str, Any]],
    config: HubSpotDestinationConfig,
    sync_options: SyncOptions,
    headers: dict[str, str],
    rate_limiter: RateLimiterBackend,
    retry_config: RetryConfig,
) -> SyncResult:
    """Create one default association per record, in batches."""
    assert config.from_ is not None and config.to is not None  # config validation
    if config.association_type is not None:
        raise ValueError("HubSpot associations: association_type is not supported yet.")

    base_url = f"{_ASSOCIATIONS_API}/{config.from_.object_type}/{config.to.object_type}"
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

            if config.only_if_none and rows:
                source_ids = list(dict.fromkeys(source for _, source, _ in rows))
                try:
                    response = post("batch/read", [{"id": value} for value in source_ids])
                    linked, unlinked = _linked_sources(response, source_ids)
                except Exception as e:
                    fail_all([index for index, _, _ in rows], e)
                    if sync_options.on_error == "fail":
                        break
                    continue

                allowed: list[tuple[int, str, str]] = []
                claimed: set[str] = set()
                for index, source, target in rows:
                    if source in linked or source in written or source in claimed:
                        result.skipped += 1
                    elif source in unlinked:
                        claimed.add(source)
                        allowed.append((index, source, target))
                    else:
                        fail(index, ValueError(f"could not read existing links for {source}"))
                        stop = sync_options.on_error == "fail"
                        if stop:
                            break
                if stop:
                    break
                rows = allowed

            if not rows:
                continue

            indexes = [index for index, _, _ in rows]
            try:
                response = post(
                    "batch/associate/default",
                    [{"from": {"id": source}, "to": {"id": target}} for _, source, target in rows],
                )
                body = response.json()
                if response.status_code == 207 or body.get("errors"):
                    # Which rows failed is not worked out yet, so report the
                    # whole batch rather than count a failed link as written.
                    raise ValueError(f"HubSpot partial failure: {response.text[:400]}")
            except Exception as e:
                fail_all(indexes, e)
                if sync_options.on_error == "fail":
                    break
                continue

            result.success += len(rows)
            written.update(source for _, source, _ in rows)

    return result
