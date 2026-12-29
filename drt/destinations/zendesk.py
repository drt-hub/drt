"""Zendesk destination — users and organizations upsert.

Syncs rows into Zendesk Support through the Ticketing API.

Example sync YAML — users:

    destination:
      type: zendesk
      subdomain_env: ZENDESK_SUBDOMAIN
      email_env: ZENDESK_EMAIL
      api_token_env: ZENDESK_API_TOKEN
      object: user
      id_field: zendesk_user_id
      custom_fields_template: |
        {
          "health_score": "{{ row.health_score }}",
          "plan": "{{ row.plan }}"
        }

Example sync YAML — organizations:

    destination:
      type: zendesk
      subdomain: example
      email_env: ZENDESK_EMAIL
      api_token_env: ZENDESK_API_TOKEN
      object: organization
      id_field: zendesk_organization_id
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Callable, Iterator
from typing import Any
from urllib.parse import urlsplit

import httpx

from drt.config.credentials import resolve_env
from drt.config.models import DestinationConfig, RetryConfig, SyncOptions, ZendeskDestinationConfig
from drt.destinations.base import SyncResult
from drt.destinations.rate_limiter import (
    DeadlineAwareRateLimiter,
    RateLimiter,
    RateLimiterBackend,
    resolve_rate_limiter,
)
from drt.destinations.retry import (
    DeliveryUnknownError,
    OperationSafety,
    RetryDeadlineExceeded,
    RetryDirective,
    handle_blind_delivery_unknown,
    resolve_retry,
    with_retry,
)
from drt.destinations.row_errors import record_row_error
from drt.templates.renderer import render_template

logger = logging.getLogger(__name__)

_ZENDESK_API_TEMPLATE = "https://{subdomain}.zendesk.com/api/v2"
_ZENDESK_MAX_USER_BATCH_SIZE = 100
_ZENDESK_MAX_REQUESTS_PER_SECOND = 11
_ZENDESK_INITIAL_POLL_BACKOFF_SECONDS = 1.0
_ZENDESK_POLL_BACKOFF_MULTIPLIER = 1.5
_ZENDESK_MAX_POLL_BACKOFF_SECONDS = 10.0
_DEADLINE_AWARE_LIMITER_REQUIRED_MESSAGE = (
    "Zendesk user polling requires the optional "
    "DeadlineAwareRateLimiter.try_acquire capability; use the built-in limiter or "
    "implement try_acquire on the custom rate-limiter backend."
)
_USER_CUSTOM_FIELDS_KEY = "user_fields"
_ORGANIZATION_CUSTOM_FIELDS_KEY = "organization_fields"
_CANONICAL_ID_FIELDS = {"id", "external_id"}


class _ZendeskJobFailure(RuntimeError):
    """A safe, content-free failure for a whole asynchronous user chunk."""


class _ZendeskPollUnknown(_ZendeskJobFailure):
    """The submitted user job may have completed, but polling could not prove it."""


class _ZendeskPollDeadline(TimeoutError):
    """The absolute polling deadline was reached before delivery was proven."""


class ZendeskDestination:
    """Upsert Zendesk users or organizations from sync records."""

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, ZendeskDestinationConfig)

        credentials = _resolve_credentials(config)
        base_url = _base_url(credentials["subdomain"])
        auth = httpx.BasicAuth(
            username=f"{credentials['email']}/token",
            password=credentials["api_token"],
        )
        headers = {"Content-Type": "application/json"}
        retry_config = resolve_retry(config.retry, sync_options)
        # The vendor ceiling is passed as a cap so it clamps the resolved rate
        # before the shared bucket is created; _load_users / _load_organizations
        # receive that already-capped limiter as a parameter, unchanged.
        rate_limiter = resolve_rate_limiter(
            config,
            sync_options,
            max_requests_per_second=_ZENDESK_MAX_REQUESTS_PER_SECOND,
            limiter_factory=RateLimiter,
        )
        result = SyncResult()

        with httpx.Client(timeout=30.0) as client:
            if config.object == "user":
                self._load_users(
                    records,
                    client=client,
                    config=config,
                    sync_options=sync_options,
                    base_url=base_url,
                    auth=auth,
                    headers=headers,
                    rate_limiter=rate_limiter,
                    result=result,
                    retry_config=retry_config,
                )
            else:
                self._load_organizations(
                    records,
                    client=client,
                    config=config,
                    sync_options=sync_options,
                    base_url=base_url,
                    auth=auth,
                    headers=headers,
                    rate_limiter=rate_limiter,
                    result=result,
                    retry_config=retry_config,
                )

        return result

    def _load_users(
        self,
        records: list[dict[str, Any]],
        *,
        client: httpx.Client,
        config: ZendeskDestinationConfig,
        sync_options: SyncOptions,
        base_url: str,
        auth: httpx.BasicAuth,
        headers: dict[str, str],
        rate_limiter: RateLimiterBackend,
        result: SyncResult,
        retry_config: RetryConfig,
    ) -> None:
        if not records:
            return
        if not isinstance(rate_limiter, DeadlineAwareRateLimiter):
            if sync_options.on_error == "fail":
                _add_row_error(
                    result,
                    0,
                    records[0],
                    None,
                    _DEADLINE_AWARE_LIMITER_REQUIRED_MESSAGE,
                )
                result.skipped += len(records) - 1
                result.unattempted.extend(range(1, len(records)))
            else:
                for index, record in enumerate(records):
                    _add_row_error(
                        result,
                        index,
                        record,
                        None,
                        _DEADLINE_AWARE_LIMITER_REQUIRED_MESSAGE,
                    )
            return

        indexed_payloads: list[tuple[int, dict[str, Any], dict[str, Any]]] = []
        for index, record in enumerate(records):
            try:
                payload = _build_zendesk_object(record, config, _USER_CUSTOM_FIELDS_KEY)
                indexed_payloads.append((index, record, payload))
            except Exception as exc:
                _add_row_error(result, index, record, None, str(exc))
                if sync_options.on_error == "fail":
                    result.skipped += len(records) - 1
                    result.unattempted.extend(i for i in range(len(records)) if i != index)
                    return

        url = f"{base_url}/users/create_or_update_many.json"
        for chunk_start, chunk in enumerate(
            _chunks(indexed_payloads, _ZENDESK_MAX_USER_BATCH_SIZE)
        ):
            users = [payload for _, _, payload in chunk]
            remaining = len(indexed_payloads) - (
                chunk_start * _ZENDESK_MAX_USER_BATCH_SIZE + len(chunk)
            )
            remaining_payloads = indexed_payloads[
                chunk_start * _ZENDESK_MAX_USER_BATCH_SIZE + len(chunk) :
            ]

            def do_post(_users: list[dict[str, Any]] = users) -> httpx.Response:
                response = client.post(
                    url,
                    json={"users": _users},
                    auth=auth,
                    headers=headers,
                )
                response.raise_for_status()
                return response

            operation, on_unknown = _replay_policy(
                users,
                _has_user_identity,
                config,
                retry_config,
                "user create-or-update",
                "email or external_id",
            )
            try:
                rate_limiter.acquire()
                response = with_retry(
                    do_post,
                    retry_config,
                    operation=operation,
                    on_delivery_unknown=on_unknown,
                )
                job_status = _extract_job_status(response)
                if job_status.get("status") not in {"completed", "failed"}:
                    job_status = _poll_user_job(
                        initial_job_status=job_status,
                        client=client,
                        config=config,
                        base_url=base_url,
                        auth=auth,
                        headers=headers,
                        rate_limiter=rate_limiter,
                        retry_config=retry_config,
                    )
                _verify_user_job(job_status, expected_results=len(chunk))
                result.success += len(chunk)
            except _ZendeskJobFailure as exc:
                if operation is OperationSafety.BLIND_CREATE and not config.retry_creates:
                    unknown = _blind_terminal_job_delivery_unknown(exc)
                    for index, record, _ in chunk:
                        _add_row_error(result, index, record, unknown.http_status, str(unknown))
                    if sync_options.on_error == "fail":
                        result.skipped += remaining
                        result.unattempted.extend(index for index, _, _ in remaining_payloads)
                        break
                    continue
                if operation is OperationSafety.BLIND_CREATE and config.retry_creates:
                    logger.warning(
                        "Zendesk retry_creates=true: retaining a replayable failure after a "
                        "partial or unverifiable terminal user job; duplicate user risk."
                    )
                for index, record, _ in chunk:
                    _add_row_error(result, index, record, None, str(exc))
                if sync_options.on_error == "fail":
                    result.skipped += remaining
                    result.unattempted.extend(index for index, _, _ in remaining_payloads)
                    break
            except DeliveryUnknownError as exc:
                for index, record, _ in chunk:
                    _add_row_error(result, index, record, exc.http_status, str(exc))
                if sync_options.on_error == "fail":
                    result.skipped += remaining
                    result.unattempted.extend(index for index, _, _ in remaining_payloads)
                    break
            except httpx.HTTPStatusError as exc:
                for index, record, _ in chunk:
                    _add_row_error(
                        result,
                        index,
                        record,
                        exc.response.status_code,
                        exc.response.text[:500],
                    )
                if sync_options.on_error == "fail":
                    result.skipped += remaining
                    result.unattempted.extend(index for index, _, _ in remaining_payloads)
                    break
            except Exception as exc:
                for index, record, _ in chunk:
                    _add_row_error(result, index, record, None, str(exc))
                if sync_options.on_error == "fail":
                    result.skipped += remaining
                    result.unattempted.extend(index for index, _, _ in remaining_payloads)
                    break

    def _load_organizations(
        self,
        records: list[dict[str, Any]],
        *,
        client: httpx.Client,
        config: ZendeskDestinationConfig,
        sync_options: SyncOptions,
        base_url: str,
        auth: httpx.BasicAuth,
        headers: dict[str, str],
        rate_limiter: RateLimiterBackend,
        result: SyncResult,
        retry_config: RetryConfig,
    ) -> None:
        url = f"{base_url}/organizations/create_or_update.json"
        for index, record in enumerate(records):
            try:
                organization = _build_zendesk_object(
                    record,
                    config,
                    _ORGANIZATION_CUSTOM_FIELDS_KEY,
                )
            except Exception as exc:
                _add_row_error(result, index, record, None, str(exc))
                if sync_options.on_error == "fail":
                    result.skipped += len(records) - index - 1
                    result.unattempted.extend(range(index + 1, len(records)))
                    break
                continue

            def do_post(_organization: dict[str, Any] = organization) -> httpx.Response:
                response = client.post(
                    url,
                    json={"organization": _organization},
                    auth=auth,
                    headers=headers,
                )
                response.raise_for_status()
                return response

            operation, on_unknown = _replay_policy(
                [organization],
                _has_organization_identity,
                config,
                retry_config,
                "organization create-or-update",
                "id or external_id",
            )
            try:
                rate_limiter.acquire()
                with_retry(
                    do_post,
                    retry_config,
                    operation=operation,
                    on_delivery_unknown=on_unknown,
                )
                result.success += 1
            except DeliveryUnknownError as exc:
                _add_row_error(result, index, record, exc.http_status, str(exc))
                if sync_options.on_error == "fail":
                    result.skipped += len(records) - index - 1
                    result.unattempted.extend(range(index + 1, len(records)))
                    break
            except httpx.HTTPStatusError as exc:
                _add_row_error(
                    result,
                    index,
                    record,
                    exc.response.status_code,
                    exc.response.text[:500],
                )
                if sync_options.on_error == "fail":
                    result.skipped += len(records) - index - 1
                    result.unattempted.extend(range(index + 1, len(records)))
                    break
            except Exception as exc:
                _add_row_error(result, index, record, None, str(exc))
                if sync_options.on_error == "fail":
                    result.skipped += len(records) - index - 1
                    result.unattempted.extend(range(index + 1, len(records)))
                    break


def _extract_job_status(response: httpx.Response) -> dict[str, Any]:
    """Return Zendesk's job_status object without surfacing response content."""
    try:
        payload = response.json()
    except (TypeError, ValueError):
        return {}
    if not isinstance(payload, dict):
        return {}
    job_status = payload.get("job_status")
    return dict(job_status) if isinstance(job_status, dict) else {}


def _poll_user_job(
    *,
    initial_job_status: dict[str, Any],
    client: httpx.Client,
    config: ZendeskDestinationConfig,
    base_url: str,
    auth: httpx.BasicAuth,
    headers: dict[str, str],
    rate_limiter: DeadlineAwareRateLimiter,
    retry_config: RetryConfig,
) -> dict[str, Any]:
    """Poll an accepted user bulk job without ever replaying its POST."""
    try:
        return _poll_user_job_impl(
            initial_job_status=initial_job_status,
            client=client,
            config=config,
            base_url=base_url,
            auth=auth,
            headers=headers,
            rate_limiter=rate_limiter,
            retry_config=retry_config,
        )
    except _ZendeskPollUnknown:
        raise
    except Exception as exc:
        raise _ZendeskPollUnknown(
            _poll_unknown_message(
                job_id=_safe_job_label(initial_job_status.get("id")),
                status=_job_status_label(initial_job_status),
                reason="polling failed",
            )
        ) from exc


def _poll_user_job_impl(
    *,
    initial_job_status: dict[str, Any],
    client: httpx.Client,
    config: ZendeskDestinationConfig,
    base_url: str,
    auth: httpx.BasicAuth,
    headers: dict[str, str],
    rate_limiter: DeadlineAwareRateLimiter,
    retry_config: RetryConfig,
) -> dict[str, Any]:
    """Poll an accepted user bulk job after the outer delivery-unknown boundary."""
    job_status = initial_job_status
    job_id = _safe_job_label(job_status.get("id"))
    poll_url = _validated_poll_url(job_status.get("url"), base_url)
    if poll_url is None:
        if job_id == "unknown":
            # The POST was accepted but cannot be polled: the job may have completed, so
            # this is delivery-unknown (never an ordinary row failure that a DLQ replay
            # would re-POST).
            raise _ZendeskPollUnknown(
                _poll_unknown_message(
                    job_id=job_id,
                    status=_job_status_label(job_status),
                    reason="could not be polled (no usable job id or same-origin url)",
                )
            )
        poll_url = f"{base_url}/job_statuses/{job_id}.json"

    deadline = time.monotonic() + config.poll_timeout_seconds
    backoff = _ZENDESK_INITIAL_POLL_BACKOFF_SECONDS
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise _ZendeskPollUnknown(
                _poll_unknown_message(
                    job_id=job_id,
                    status=_job_status_label(job_status),
                    reason="polling timed out",
                )
            )
        time.sleep(min(backoff, remaining))
        if time.monotonic() >= deadline:
            raise _ZendeskPollUnknown(
                _poll_unknown_message(
                    job_id=job_id,
                    status=_job_status_label(job_status),
                    reason="polling timed out",
                )
            )

        def do_get() -> httpx.Response:
            request_remaining = deadline - time.monotonic()
            if request_remaining <= 0:
                raise _ZendeskPollDeadline
            if not rate_limiter.try_acquire(max_wait=request_remaining):
                raise _ZendeskPollDeadline
            request_remaining = deadline - time.monotonic()
            if request_remaining <= 0:
                raise _ZendeskPollDeadline
            response = client.get(
                poll_url,
                auth=auth,
                headers=headers,
                timeout=min(30.0, request_remaining),
            )
            if time.monotonic() >= deadline:
                raise _ZendeskPollDeadline
            response.raise_for_status()
            return response

        retry_remaining = deadline - time.monotonic()
        if retry_remaining <= 0:
            raise _ZendeskPollUnknown(
                _poll_unknown_message(
                    job_id=job_id,
                    status=_job_status_label(job_status),
                    reason="polling timed out",
                )
            )
        poll_retry_config = retry_config.model_copy(
            update={"max_backoff": min(retry_config.max_backoff, retry_remaining)}
        )
        try:
            response = with_retry(
                do_get,
                poll_retry_config,
                operation=OperationSafety.IDEMPOTENT,
                deadline=deadline,
            )
        except (_ZendeskPollDeadline, RetryDeadlineExceeded) as exc:
            raise _ZendeskPollUnknown(
                _poll_unknown_message(
                    job_id=job_id,
                    status=_job_status_label(job_status),
                    reason="polling timed out",
                )
            ) from exc
        except Exception as exc:
            raise _ZendeskPollUnknown(
                _poll_unknown_message(
                    job_id=job_id,
                    status=_job_status_label(job_status),
                    reason="polling failed",
                )
            ) from exc

        if time.monotonic() >= deadline:
            raise _ZendeskPollUnknown(
                _poll_unknown_message(
                    job_id=job_id,
                    status=_job_status_label(job_status),
                    reason="polling timed out",
                )
            )
        polled_status = _extract_job_status(response)
        if not polled_status:
            raise _ZendeskPollUnknown(
                _poll_unknown_message(
                    job_id=job_id,
                    status=_job_status_label(job_status),
                    reason="polling returned an unverifiable response",
                )
            )
        job_status = {**job_status, **polled_status}
        job_id = _safe_job_label(job_status.get("id"))
        if job_status.get("status") in {"completed", "failed"}:
            return job_status
        backoff = min(
            backoff * _ZENDESK_POLL_BACKOFF_MULTIPLIER,
            _ZENDESK_MAX_POLL_BACKOFF_SECONDS,
        )


def _validated_poll_url(value: Any, base_url: str) -> str | None:
    """Accept only a same-origin Zendesk job-status URL from the POST response."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        polled = urlsplit(value)
        base = urlsplit(base_url)
        polled_host = polled.hostname
        base_host = base.hostname
        polled_port = polled.port
        base_port = base.port
    except ValueError:
        return None

    if (
        polled.scheme not in {"http", "https"}
        or polled.scheme != base.scheme
        or polled.username is not None
        or polled.password is not None
        or polled_host is None
        or base_host is None
        or polled_host.lower() != base_host.lower()
        or polled_port != base_port
        or not polled.path.startswith("/api/v2/job_statuses/")
        or polled.path == "/api/v2/job_statuses/"
    ):
        return None
    return value


def _verify_user_job(job_status: dict[str, Any], *, expected_results: int) -> None:
    """Require positive proof for every user without guessing row attribution."""
    job_id = _safe_job_label(job_status.get("id"))
    status = _job_status_label(job_status)
    if status == "failed":
        raise _ZendeskJobFailure(
            f"Zendesk user bulk job {job_id} ended with status failed; Zendesk does not "
            "document a mapping from results to input rows, so individual failures cannot "
            "be attributed and the whole chunk failed."
        )
    if status != "completed":
        raise _ZendeskJobFailure(_unverifiable_job_message(job_id=job_id, status=status))

    results = job_status.get("results")
    if not isinstance(results, list) or not results or len(results) < expected_results:
        raise _ZendeskJobFailure(_unverifiable_job_message(job_id=job_id, status=status))
    if any(not _is_verifiable_user_result(item) for item in results):
        raise _ZendeskJobFailure(_unverifiable_job_message(job_id=job_id, status=status))
    if any(item.get("success") is not True for item in results):
        raise _ZendeskJobFailure(
            f"Zendesk user bulk job {job_id} ended with status completed and contained a "
            "failed result; Zendesk does not document a mapping from results to input rows, "
            "so individual failures cannot be attributed and the whole chunk failed."
        )


def _is_verifiable_user_result(item: Any) -> bool:
    if not isinstance(item, dict):
        return False
    success = item.get("success")
    item_id = item.get("id")
    action = item.get("action")
    result_status = item.get("status")
    return (
        isinstance(success, bool)
        and isinstance(item_id, int)
        and not isinstance(item_id, bool)
        and item_id > 0
        and isinstance(action, str)
        and bool(action.strip())
        and isinstance(result_status, str)
        and bool(result_status.strip())
    )


_SAFE_JOB_ID = re.compile(r"[A-Za-z0-9_-]{1,100}")


def _safe_job_label(value: Any) -> str:
    """A job id usable in messages and in a URL path, or ``"unknown"``."""
    if isinstance(value, (str, int)) and not isinstance(value, bool):
        text = str(value).strip()
        if _SAFE_JOB_ID.fullmatch(text):
            return text
    return "unknown"


def _job_status_label(job_status: dict[str, Any]) -> str:
    value = job_status.get("status")
    if isinstance(value, str) and value in {"queued", "working", "failed", "completed"}:
        return value
    return "unknown"


def _unverifiable_job_message(*, job_id: str, status: str) -> str:
    return (
        f"Zendesk user bulk job {job_id} ended with status {status}, but its results were "
        "unverifiable; Zendesk does not document a mapping from results to input rows, so "
        "individual failures cannot be attributed and the whole chunk failed."
    )


def _poll_unknown_message(*, job_id: str, status: str, reason: str) -> str:
    return (
        f"Zendesk user bulk job {job_id} {reason} with last status {status}; delivery is "
        "unknown because the submitted POST may have been processed. The chunk was not "
        "re-posted, and individual failures cannot be attributed."
    )


def _blind_terminal_job_delivery_unknown(error: _ZendeskJobFailure) -> DeliveryUnknownError:
    """Prevent blind replay after a terminal job outcome that proves only part of a chunk."""
    return DeliveryUnknownError(
        "Zendesk user bulk job delivery is unknown: its terminal outcome was partial or "
        "unverifiable, so rows may already exist and must be verified before manual replay. "
        "The chunk was not re-posted; destination.retry_creates: true restores ordinary "
        "replay with duplicate risk.",
        cause=error,
        attempt=1,
    )


def _resolve_credentials(config: ZendeskDestinationConfig) -> dict[str, str]:
    subdomain = resolve_env(config.subdomain, config.subdomain_env)
    email = resolve_env(config.email, config.email_env)
    api_token = resolve_env(config.api_token, config.api_token_env)
    missing = []
    if not subdomain:
        missing.append("ZENDESK_SUBDOMAIN")
    if not email:
        missing.append("ZENDESK_EMAIL")
    if not api_token:
        missing.append("ZENDESK_API_TOKEN")
    if missing:
        raise ValueError(
            "Zendesk destination: provide subdomain/email/api_token "
            f"or set env vars: {', '.join(missing)}."
        )
    assert subdomain is not None
    assert email is not None
    assert api_token is not None
    return {
        "subdomain": subdomain.strip(),
        "email": email,
        "api_token": api_token,
    }


def _base_url(subdomain: str) -> str:
    return _ZENDESK_API_TEMPLATE.format(subdomain=subdomain).rstrip("/")


def _build_zendesk_object(
    record: dict[str, Any],
    config: ZendeskDestinationConfig,
    custom_fields_key: str,
) -> dict[str, Any]:
    payload = dict(record)
    if config.id_field:
        id_value = record.get(config.id_field)
        should_copy_to_id = (
            _is_zendesk_id(id_value)
            and "id" not in payload
            and config.id_field not in _CANONICAL_ID_FIELDS
        )
        if should_copy_to_id:
            payload["id"] = id_value
        if config.id_field not in _CANONICAL_ID_FIELDS:
            payload.pop(config.id_field, None)

    custom_fields = _render_custom_fields(config, record)
    if custom_fields:
        existing = payload.get(custom_fields_key)
        if isinstance(existing, dict):
            payload[custom_fields_key] = {**existing, **custom_fields}
        else:
            payload[custom_fields_key] = custom_fields

    return payload


def _render_custom_fields(
    config: ZendeskDestinationConfig,
    record: dict[str, Any],
) -> dict[str, Any]:
    if not config.custom_fields_template:
        return {}

    rendered = render_template(config.custom_fields_template, record)
    data = json.loads(rendered)
    if not isinstance(data, dict):
        raise ValueError("custom_fields_template must render a JSON object.")
    return data


def _replay_policy(
    payloads: list[dict[str, Any]],
    has_identity: Callable[[dict[str, Any]], bool],
    config: ZendeskDestinationConfig,
    retry_config: RetryConfig,
    operation_label: str,
    identity_label: str,
) -> tuple[OperationSafety, Callable[[Exception, int], RetryDirective] | None]:
    """Keyed when every payload carries an identity Zendesk matches on, else blind."""
    if all(has_identity(payload) for payload in payloads):
        return OperationSafety.KEYED, None

    def on_delivery_unknown(error: Exception, attempt: int) -> RetryDirective:
        return handle_blind_delivery_unknown(
            error,
            attempt,
            retry_creates=config.retry_creates,
            max_attempts=retry_config.max_attempts,
            destination="Zendesk",
            operation=f"{operation_label} without valid {identity_label}",
            logger=logger,
        )

    return OperationSafety.BLIND_CREATE, on_delivery_unknown


def _has_non_blank_string(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _is_zendesk_id(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value > 0
    if isinstance(value, str):
        stripped = value.strip()
        return stripped.isdecimal() and int(stripped) > 0
    return False


def _has_user_identity(payload: dict[str, Any]) -> bool:
    # create_or_update_many documents only email and external_id as match keys.
    return _has_non_blank_string(payload.get("email")) or _has_non_blank_string(
        payload.get("external_id")
    )


def _has_organization_identity(payload: dict[str, Any]) -> bool:
    # create_or_update documents id and external_id, but explicitly not name.
    return _is_zendesk_id(payload.get("id")) or _has_non_blank_string(payload.get("external_id"))


def _chunks(
    records: list[tuple[int, dict[str, Any], dict[str, Any]]],
    size: int,
) -> Iterator[list[tuple[int, dict[str, Any], dict[str, Any]]]]:
    for start in range(0, len(records), size):
        yield records[start : start + size]


def _add_row_error(
    result: SyncResult,
    index: int,
    record: dict[str, Any],
    http_status: int | None,
    message: str,
) -> None:
    record_row_error(
        result,
        index,
        json.dumps(record, default=str)[:200],
        Exception(message),
        http_status=http_status,
        error_message=message,
    )
