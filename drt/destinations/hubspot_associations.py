"""HubSpot association writes (``object_type: associations``).

Links existing records by HubSpot record ID through the v4 batch endpoint.
Creates default (unlabelled) links only and never deletes.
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
    if config.only_if_none:
        raise ValueError("HubSpot associations: only_if_none: true is not supported yet.")
    if config.association_type is not None:
        raise ValueError("HubSpot associations: association_type is not supported yet.")

    url = (
        f"{_ASSOCIATIONS_API}/{config.from_.object_type}/{config.to.object_type}"
        "/batch/associate/default"
    )
    result = SyncResult()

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
        for start in range(0, len(records), _BATCH_SIZE):
            indexes: list[int] = []
            inputs: list[dict[str, dict[str, str]]] = []
            stop = False
            for index in range(start, min(start + _BATCH_SIZE, len(records))):
                try:
                    pair = {
                        "from": {"id": _render_id(config.from_.id, records[index])},
                        "to": {"id": _render_id(config.to.id, records[index])},
                    }
                except ValueError as e:
                    fail(index, e)
                    if sync_options.on_error == "fail":
                        stop = True
                        break
                    continue
                indexes.append(index)
                inputs.append(pair)

            if stop:
                break
            if not inputs:
                continue

            def post() -> httpx.Response:
                response = client.post(url, json={"inputs": inputs}, headers=headers)
                response.raise_for_status()
                return response

            rate_limiter.acquire()
            try:
                # Creating a link that already exists changes nothing, so a
                # replay after a lost response is safe.
                response = with_retry(post, retry_config, operation=OperationSafety.IDEMPOTENT)
                body = response.json()
                if response.status_code == 207 or body.get("errors"):
                    # Which rows failed is not worked out yet, so report the
                    # whole batch rather than count a failed link as written.
                    raise ValueError(f"HubSpot partial failure: {response.text[:400]}")
            except httpx.HTTPStatusError as e:
                for index in indexes:
                    fail(index, e, e.response.status_code, e.response.text[:500])
            except Exception as e:
                for index in indexes:
                    fail(index, e)
            else:
                result.success += len(indexes)
                continue

            if sync_options.on_error == "fail":
                break

    return result
