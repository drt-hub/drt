"""Pipedrive destination: search by match_field, then create or update (#1183).

Pipedrive has no native upsert, so each record is looked up first
(``GET /<object>/search`` with ``exact_match``) and then PATCHed when found or
POSTed when not found. Persons retain their original mapping and retry behavior;
organizations and deals use only documented v2 fields.

Row -> payload mapping (columns arrive already renamed by ``sync.field_mappings``):
- ``name``, ``owner_id``, ``org_id``, ``visible_to``, ``label_ids`` pass through;
- ``email`` / ``phone`` become Pipedrive's ``emails`` / ``phones`` lists, but only when a
  person is created: Pipedrive replaces whole contact lists on update, so sending them
  would wipe the person's other addresses and numbers;
- every other column goes into ``custom_fields``, so ``field_mappings`` must rename it to
  Pipedrive's 40-character field key. An unknown key is rejected by Pipedrive and surfaces
  as a per-row error carrying the API's message; nothing is silently dropped.

A structured match value (a list of emails, or a ``{value, primary}`` object) is reduced to
one trimmed scalar, the primary entry or else the first, and that scalar is used for the
search, the cache key and the create.

The token is sent in the ``x-api-token`` header, never in the URL, so it cannot end up in
request logs. Each row spends about 20 API tokens on the search plus 5 on the write.
Match values are remembered for the whole sync (the destination instance keeps them until
the engine calls ``reset_write_state``): a later row with the same key, even in a later
batch, updates the person found or created earlier instead of creating a duplicate. A key
whose create ended delivery-unknown is also remembered and fails closed without another
search or create.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import httpx

from drt.config.credentials import resolve_env
from drt.config.models import (
    DestinationConfig,
    PipedriveDestinationConfig,
    RetryConfig,
    SyncOptions,
)
from drt.destinations.base import SyncResult
from drt.destinations.rate_limiter import RateLimiterBackend, resolve_rate_limiter
from drt.destinations.retry import (
    DeliveryUnknownError,
    OperationSafety,
    RetryDirective,
    resolve_retry,
    with_retry,
)
from drt.destinations.row_errors import record_preview, record_row_error

_PIPEDRIVE_API = "https://api.pipedrive.com/api/v2"
# Official Pipedrive docs, read 2026-11-22:
# https://pipedrive.readme.io/docs/core-api-concepts-rate-limiting
# https://developers.pipedrive.com/changelog/post/announcing-search-api-rate-limit
# Search has a separate 10 requests / rolling 2 seconds limit; API-token traffic starts
# at 20 / 2 seconds on Lite. Keep separate buckets, pace search conservatively below its
# 5/s average, and cap writes at the lowest plan's 10/s average (#1306).
_SEARCH_REQUESTS_PER_SECOND = 4.0
_WRITE_REQUESTS_PER_SECOND = 10.0
_ERROR_MESSAGE_MAX_LENGTH = 500

_PASSTHROUGH_KEYS = frozenset({"name", "owner_id", "org_id", "visible_to", "label_ids"})
_CONTACT_KEYS = {"email": "emails", "emails": "emails", "phone": "phones", "phones": "phones"}
_OBJECT_PATHS = {"person": "persons", "organization": "organizations", "deal": "deals"}
_OBJECT_LABELS = {"person": "person", "organization": "organization", "deal": "deal"}
_ORGANIZATION_KEYS = frozenset(
    {
        "name",
        "owner_id",
        "visible_to",
        "label_ids",
        "address",
        "website",
        "linkedin",
        "industry",
        "annual_revenue",
        "employee_count",
    }
)
_DEAL_KEYS = frozenset(
    {
        "title",
        "owner_id",
        "person_id",
        "org_id",
        "pipeline_id",
        "stage_id",
        "value",
        "currency",
        "is_archived",
        "archive_time",
        "status",
        "probability",
        "lost_reason",
        "visible_to",
        "close_time",
        "won_time",
        "lost_time",
        "expected_close_date",
        "label_ids",
        "channel",
        "channel_id",
        "origin_id",
    }
)
_PipedriveScope = tuple[str, str, str, str]
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _CreateOutcome:
    person_id: int | None
    reconciled: bool


def _match_value(raw: Any) -> str:
    """Reduce a match column to one trimmed scalar (empty string when there is none).

    Warehouses often hold emails as structured values such as
    ``[{"value": "a@example.com", "primary": True}]``. ``str()`` of that would never match
    anything in Pipedrive, so every run would create a duplicate. Pick the primary entry,
    or the first one.
    """
    if isinstance(raw, (list, tuple)):
        entries = [item for item in raw if item is not None and item != ""]
        if not entries:
            return ""
        primary = [item for item in entries if isinstance(item, dict) and item.get("primary")]
        return _match_value((primary or entries)[0])
    if isinstance(raw, dict):
        return _match_value(raw.get("value"))
    return "" if raw is None else str(raw).strip()


def _contact_list(value: Any) -> list[dict[str, Any]]:
    """Turn 'a@b.com' (or a list of them) into Pipedrive's [{value, primary}] shape."""
    values = value if isinstance(value, list) else [value]
    contacts = [
        item if isinstance(item, dict) else {"value": str(item)}
        for item in values
        if item is not None and item != ""
    ]
    if contacts and not any(contact.get("primary") for contact in contacts):
        contacts[0] = {**contacts[0], "primary": True}
    return contacts


def _build_payload(
    record: dict[str, Any], *, creating: bool, skip_field: str | None = None
) -> dict[str, Any]:
    """Map one warehouse row to a Pipedrive person payload.

    On update the contact lists (``emails`` / ``phones``) are never sent: Pipedrive replaces
    the whole list, which would wipe the person's other addresses and numbers. The match
    field itself is also left out because it already matches.
    """
    payload: dict[str, Any] = {}
    custom_fields: dict[str, Any] = {}
    for key, value in record.items():
        if key == skip_field:
            continue
        if key in _PASSTHROUGH_KEYS:
            payload[key] = value
        elif key in _CONTACT_KEYS:
            if not creating:
                continue
            contacts = _contact_list(value)
            if contacts:
                payload[_CONTACT_KEYS[key]] = contacts
        else:
            custom_fields[key] = value
    if custom_fields:
        payload["custom_fields"] = custom_fields
    if creating and not payload.get("name"):
        raise ValueError("Pipedrive: 'name' is required to create a person; map a column to name.")
    return payload


def _pipedrive_error_message(response: httpx.Response) -> str:
    """Return only Pipedrive's documented error fields, never the raw response body."""
    try:
        body = response.json()
    except ValueError:
        body = None
    parts = []
    if isinstance(body, dict):
        for field in ("error", "error_info", "code"):
            value = body.get(field)
            if isinstance(value, str) and value:
                parts.append(f"{field}: {value}")
    message = "; ".join(parts) or f"Pipedrive API request failed (HTTP {response.status_code})."
    return message[:_ERROR_MESSAGE_MAX_LENGTH]


class _PipedriveApi:
    """Thin HTTP wrapper: token header, rate limiting and retries in one place."""

    def __init__(
        self,
        client: httpx.Client,
        base_url: str,
        headers: dict[str, str],
        limiter: RateLimiterBackend,
        retry_config: RetryConfig,
        search_limiter: RateLimiterBackend | None = None,
    ) -> None:
        self._client = client
        self._base_url = base_url
        self._headers = headers
        self._limiter = limiter
        self._search_limiter = search_limiter or limiter
        self._retry = retry_config

    def _request(
        self, method: str, path: str, *, limiter: RateLimiterBackend | None = None, **kwargs: Any
    ) -> httpx.Response:
        bucket = limiter or self._limiter

        def send() -> httpx.Response:
            # Every attempt spends a slot: a retry is a real request against the quota.
            bucket.acquire()
            response = self._client.request(
                method, f"{self._base_url}{path}", headers=self._headers, **kwargs
            )
            response.raise_for_status()
            return response

        return with_retry(send, self._retry)

    def search(self, term: str, field: str, object_type: str = "person") -> list[int]:
        """Ids whose documented search field exactly equals ``term``."""
        path = _OBJECT_PATHS[object_type]
        response = self._request(
            "GET",
            f"/{path}/search",
            limiter=self._search_limiter,
            params={"term": term, "fields": field, "exact_match": "true", "limit": 2},
        )
        body = response.json()
        data = body.get("data") if isinstance(body, dict) else None
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            raise ValueError(
                "Pipedrive search response has no usable data.items list; "
                "not writing, to avoid creating a duplicate."
            )
        ids: list[int] = []
        for entry in items:
            item = entry.get("item") if isinstance(entry, dict) else None
            if not isinstance(item, dict) or "id" not in item:
                raise ValueError("Pipedrive search response contains an invalid item.")
            ids.append(int(item["id"]))
        return ids

    def create(
        self,
        payload: dict[str, Any],
        *,
        match_term: str,
        match_field: str,
        retry_creates: bool,
        object_type: str = "person",
    ) -> _CreateOutcome:
        """Create once, reconciling an ambiguous response before any replay."""
        path = _OBJECT_PATHS[object_type]
        label = _OBJECT_LABELS[object_type]

        def send() -> _CreateOutcome:
            self._limiter.acquire()
            response = self._client.request(
                "POST", f"{self._base_url}/{path}", headers=self._headers, json=payload
            )
            response.raise_for_status()
            body = response.json()
            data = body.get("data") if isinstance(body, dict) else None
            person_id = data.get("id") if isinstance(data, dict) else None
            return _CreateOutcome(
                person_id=int(person_id) if person_id is not None else None,
                reconciled=False,
            )

        def reconcile(error: Exception, attempt: int) -> _CreateOutcome | RetryDirective:
            try:
                matches = self.search(match_term, match_field, object_type)
            except Exception as reconciliation_error:
                raise DeliveryUnknownError(
                    f"Pipedrive create delivery is unknown: reconciliation failed while "
                    f"searching for the {label} by {match_field}; drt refused a second POST. "
                    "Verify Pipedrive before manual replay.",
                    cause=reconciliation_error,
                    attempt=attempt,
                ) from reconciliation_error
            if len(matches) > 1:
                if object_type == "person":
                    raise ValueError(
                        f"Pipedrive: create delivery is unknown and reconciliation found "
                        f"multiple persons for {match_field}; matching person ids: {matches}. "
                        "Refusing to guess or create another person."
                    ) from error
                raise ValueError(
                    f"Pipedrive: create delivery is unknown and reconciliation found "
                    f"multiple {label}s; matching {label} ids: {matches}. Refusing to "
                    f"guess or create another {label}."
                ) from error
            if matches:
                return _CreateOutcome(person_id=matches[0], reconciled=True)
            if retry_creates and attempt < self._retry.max_attempts:
                logger.warning(
                    "Pipedrive retry_creates=true: retrying delivery-unknown POST /%s "
                    "after reconciliation found no match (attempt %d/%d); duplicate %s risk.",
                    path,
                    attempt,
                    self._retry.max_attempts,
                    label,
                )
                return RetryDirective.RETRY
            if object_type == "person":
                message = (
                    "Pipedrive create delivery is unknown: the request may have committed, but "
                    f"an exact reconciliation search by {match_field} found no person. Search "
                    "indexes may lag, so drt refused a second POST. Verify Pipedrive before "
                    "manual replay; destination.retry_creates: true restores blind retries "
                    "with duplicate risk."
                )
            else:
                message = (
                    "Pipedrive create delivery is unknown: the request may have committed, but "
                    f"an exact reconciliation search by {match_field} found no {label}. Search "
                    "indexes may lag, so drt refused a second POST. Verify Pipedrive before "
                    "manual replay; destination.retry_creates: true restores blind retries "
                    f"with duplicate-{label} risk."
                )
            raise DeliveryUnknownError(message, cause=error, attempt=attempt) from error

        return with_retry(
            send,
            self._retry,
            operation=OperationSafety.RECONCILIABLE_CREATE,
            on_delivery_unknown=reconcile,
        )

    def update(self, entity_id: int, payload: dict[str, Any], object_type: str = "person") -> None:
        path = _OBJECT_PATHS[object_type]
        self._request("PATCH", f"/{path}/{entity_id}", json=payload)

    def is_definitive_rejection(self, error: Exception) -> bool:
        """Whether a failed create was rejected before it could create an object."""
        if not isinstance(error, httpx.HTTPStatusError):
            return False
        status = error.response.status_code
        return 400 <= status < 500 and status not in self._retry.retryable_status_codes


class PipedriveDestination:
    """Create or update Pipedrive persons, matched by an exact search."""

    def __init__(self) -> None:
        # (base URL, object, match field, token hash) -> case-folded match value -> entity id.
        # Lives on the instance, i.e. for the whole sync (one instance serves one sync with one
        # token, and reset_write_state clears it): the engine calls load() once per batch, and
        # Pipedrive's search index may not show a person created in an earlier batch yet.
        # The unresolved-key cache blocks another search/create after anything other than
        # an ID-bearing success or a definitive (non-retryable 4xx) rejection.
        self._known_ids: dict[_PipedriveScope, dict[str, int]] = {}
        self._unresolved_keys: dict[_PipedriveScope, set[str]] = {}

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, PipedriveDestinationConfig)
        if not records:
            return SyncResult()

        token = resolve_env(config.api_token, config.api_token_env)
        if not token:
            raise ValueError(
                "Pipedrive destination: set the PIPEDRIVE_API_TOKEN env var "
                "(or the variable named by api_token_env)."
            )

        result = SyncResult()
        base_url = (config.base_url or _PIPEDRIVE_API).rstrip("/")
        # Per account: IDs learned with one token must never be written with another.
        # In memory only, never logged or persisted.
        scope = (base_url, config.object, config.match_field, token)
        known_ids = self._known_ids.setdefault(scope, {})
        unresolved_keys = self._unresolved_keys.setdefault(scope, set())
        with httpx.Client(timeout=30.0) as client:
            api = _PipedriveApi(
                client,
                base_url,
                {"x-api-token": token, "Accept": "application/json"},
                resolve_rate_limiter(
                    config,
                    sync_options,
                    max_requests_per_second=_WRITE_REQUESTS_PER_SECOND,
                ),
                resolve_retry(config.retry, sync_options),
                search_limiter=resolve_rate_limiter(
                    config,
                    sync_options,
                    max_requests_per_second=_SEARCH_REQUESTS_PER_SECOND,
                    key_override=f"{config.rate_limit_key()}:search",
                ),
            )
            for index, record in enumerate(records):
                try:
                    self._load_one(
                        api,
                        config,
                        sync_options.match_policy,
                        record,
                        known_ids,
                        unresolved_keys,
                        result,
                    )
                except DeliveryUnknownError as exc:
                    record_row_error(
                        result,
                        index,
                        record_preview(record),
                        exc,
                        http_status=exc.http_status,
                        error_message=str(exc),
                    )
                    if sync_options.on_error == "fail":
                        break
                except httpx.HTTPStatusError as exc:
                    record_row_error(
                        result,
                        index,
                        record_preview(record),
                        exc,
                        http_status=exc.response.status_code,
                        error_message=_pipedrive_error_message(exc.response),
                    )
                    if sync_options.on_error == "fail":
                        break
                except Exception as exc:  # noqa: BLE001 - one bad row must not stop the batch
                    record_row_error(result, index, record_preview(record), exc)
                    if sync_options.on_error == "fail":
                        break
        return result

    def reset_write_state(
        self, config: DestinationConfig | None, sync_options: SyncOptions | None
    ) -> None:
        """The engine calls this after every run, including raised exits."""
        self._known_ids.clear()
        self._unresolved_keys.clear()

    @staticmethod
    def _load_one(
        api: _PipedriveApi,
        config: PipedriveDestinationConfig,
        policy: str,
        record: dict[str, Any],
        known_ids: dict[str, int],
        unresolved_keys: set[str],
        result: SyncResult,
    ) -> None:
        if config.object != "person":
            PipedriveDestination._load_non_person(
                api, config, policy, record, known_ids, unresolved_keys, result
            )
            return

        term = _match_value(record.get(config.match_field))
        if not term:
            raise ValueError(
                f"Pipedrive: record has no value for match_field {config.match_field!r}."
            )
        cache_key = term.casefold()
        if cache_key in unresolved_keys:
            raise ValueError(
                "Pipedrive: an earlier create for this person has unknown delivery; "
                "not searching or creating again. Reset the destination before retrying."
            )

        person_id: int | None = None
        if cache_key in known_ids:
            person_id = known_ids[cache_key]
        else:
            matches = api.search(term, config.match_field)
            if len(matches) > 1:
                raise ValueError(
                    f"Pipedrive: more than one person matches {config.match_field} {term!r}; "
                    f"matching person ids: {matches}. Refusing to guess which one to update."
                )
            if matches:
                person_id = matches[0]
                known_ids[cache_key] = person_id

        if person_id is None:
            if policy == "update_only":
                result.skipped += 1
                result.skipped_no_match += 1
                return
            create_record = {**record, config.match_field: term}
            create_outcome = PipedriveDestination._create_and_cache(
                api,
                config,
                _build_payload(create_record, creating=True),
                term,
                cache_key,
                known_ids,
                unresolved_keys,
            )
            if (
                create_outcome.reconciled
                and create_outcome.person_id is not None
                and policy != "create_only"
            ):
                payload = _build_payload(record, creating=False, skip_field=config.match_field)
                if payload:
                    api.update(create_outcome.person_id, payload)
        else:
            if policy == "create_only":
                result.skipped += 1
                result.skipped_no_match += 1
                return
            payload = _build_payload(record, creating=False, skip_field=config.match_field)
            if not payload:
                result.skipped += 1  # nothing to change besides the match field and contacts
                return
            api.update(person_id, payload)
        result.success += 1

    @staticmethod
    def _load_non_person(
        api: _PipedriveApi,
        config: PipedriveDestinationConfig,
        policy: str,
        record: dict[str, Any],
        known_ids: dict[str, int],
        unresolved_keys: set[str],
        result: SyncResult,
    ) -> None:
        """Load organizations and deals using their documented entity fields."""
        term = _match_value(record.get(config.match_field))
        label = _OBJECT_LABELS[config.object]
        if not term:
            raise ValueError(
                f"Pipedrive: record has no value for match_field {config.match_field!r}."
            )
        cache_key = term.casefold()
        if cache_key in unresolved_keys:
            raise ValueError(
                f"Pipedrive: an earlier create for this {label} has unknown delivery; "
                "not searching or creating again. Reset the destination before retrying."
            )
        entity_id = known_ids.get(cache_key)
        if cache_key not in known_ids:
            matches = api.search(term, config.match_field, config.object)
            if len(matches) > 1:
                raise ValueError(
                    f"Pipedrive: more than one {label} matches {config.match_field}; "
                    f"matching {label} ids: {matches}. Refusing to guess which one to update."
                )
            if matches:
                entity_id = matches[0]
                known_ids[cache_key] = entity_id
        if entity_id is None:
            if policy == "update_only":
                result.skipped += 1
                result.skipped_no_match += 1
                return
            create_record = {**record, config.match_field: term}
            payload = _build_non_person_payload(create_record, config.object, creating=True)
            outcome = PipedriveDestination._create_and_cache(
                api,
                config,
                payload,
                term,
                cache_key,
                known_ids,
                unresolved_keys,
            )
            if outcome.reconciled and outcome.person_id is not None and policy != "create_only":
                update_payload = _build_non_person_payload(
                    record, config.object, creating=False, skip_field=config.match_field
                )
                if update_payload:
                    api.update(outcome.person_id, update_payload, config.object)
        else:
            if policy == "create_only":
                result.skipped += 1
                result.skipped_no_match += 1
                return
            payload = _build_non_person_payload(
                record, config.object, creating=False, skip_field=config.match_field
            )
            if not payload:
                result.skipped += 1
                return
            api.update(entity_id, payload, config.object)
        result.success += 1

    @staticmethod
    def _create_and_cache(
        api: _PipedriveApi,
        config: PipedriveDestinationConfig,
        payload: dict[str, Any],
        term: str,
        cache_key: str,
        known_ids: dict[str, int],
        unresolved_keys: set[str],
    ) -> _CreateOutcome:
        """Create once and resolve the key only when the outcome is safe to replay."""
        unresolved_keys.add(cache_key)
        try:
            outcome = api.create(
                payload,
                match_term=term,
                match_field=config.match_field,
                retry_creates=config.retry_creates,
                object_type=config.object,
            )
        except httpx.HTTPStatusError as exc:
            if api.is_definitive_rejection(exc):
                unresolved_keys.discard(cache_key)
            raise

        if outcome.person_id is not None:
            known_ids[cache_key] = outcome.person_id
            unresolved_keys.discard(cache_key)
        return outcome

    def supported_match_policies(self) -> frozenset[str]:
        """Search-first design: all three ``match_policy`` values are natural (#757)."""
        return frozenset({"upsert", "update_only", "create_only"})


def _build_non_person_payload(
    record: dict[str, Any],
    object_type: str,
    *,
    creating: bool,
    skip_field: str | None = None,
) -> dict[str, Any]:
    """Map documented organization/deal fields; put the rest in custom_fields."""
    standard = _ORGANIZATION_KEYS if object_type == "organization" else _DEAL_KEYS
    payload: dict[str, Any] = {}
    custom_fields: dict[str, Any] = {}
    for key, value in record.items():
        if key == skip_field:
            continue
        if key in standard:
            payload[key] = value
        else:
            custom_fields[key] = value
    if custom_fields:
        payload["custom_fields"] = custom_fields
    required = "name" if object_type == "organization" else "title"
    if creating and not payload.get(required):
        raise ValueError(
            f"Pipedrive: {required!r} is required to create a {_OBJECT_LABELS[object_type]}; "
            f"map a column to {required}."
        )
    return payload
