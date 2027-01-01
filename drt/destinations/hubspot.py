"""HubSpot destination — Contacts, Deals, Companies upsert.

Upserts records into HubSpot CRM objects using the HubSpot v3 API.
Deduplicates by a configurable ID property (default: email for contacts).

Requires: HUBSPOT_TOKEN (Private App token with CRM write scope).

Example sync YAML — contacts:

    destination:
      type: hubspot
      object_type: contacts
      id_property: email
      properties_template: |
        {
          "email": "{{ row.email }}",
          "firstname": "{{ row.first_name }}",
          "lastname": "{{ row.last_name }}",
          "company": "{{ row.company }}",
          "lifecyclestage": "lead"
        }
      auth:
        type: bearer
        token_env: HUBSPOT_TOKEN

Example sync YAML — deals:

    destination:
      type: hubspot
      object_type: deals
      id_property: dealname
      properties_template: |
        {
          "dealname": "{{ row.deal_name }}",
          "amount": "{{ row.amount }}",
          "dealstage": "{{ row.stage }}"
        }
      auth:
        type: bearer
        token_env: HUBSPOT_TOKEN
"""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from enum import Enum
from typing import Any

import httpx

from drt.config.credentials import resolve_env
from drt.config.models import DestinationConfig, HubSpotDestinationConfig, RetryConfig, SyncOptions
from drt.destinations.base import ApiReadLimitExceeded, SyncResult
from drt.destinations.rate_limiter import RateLimiterBackend, resolve_rate_limiter
from drt.destinations.retry import (
    DeliveryUnknownError,
    OperationSafety,
    RetryDirective,
    resolve_retry,
    with_retry,
)
from drt.destinations.row_errors import record_row_error
from drt.templates.renderer import render_template

_HUBSPOT_API = "https://api.hubapi.com/crm/v3/objects"
_HUBSPOT_PROPERTIES_API = "https://api.hubapi.com/crm/v3/properties"

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _CreateOutcome:
    skipped: bool = False
    update_url: str | None = None
    reconciled: bool = False


class _WriteOutcome(Enum):
    WRITTEN = "written"
    # A match-policy skip: update_only found no object, or create_only found one.
    NO_MATCH = "no_match"
    # An update had nothing to send beyond id_property, so no request was made.
    NOTHING_TO_UPDATE = "nothing_to_update"


def _is_empty(value: Any) -> bool:
    """Match the engine diff's fill-empty rule for HubSpot property values."""
    return value is None or (isinstance(value, str) and value.strip(" ") == "")


class HubSpotDestination:
    """Upsert records into HubSpot CRM via the v3 Objects API."""

    identifiers_case_insensitive = False

    def __init__(self) -> None:
        # ``None`` means the best-effort lookup was unavailable or unusable, so
        # later engine batches do not repeatedly call or warn for the same
        # object type and resolved token. The token itself is never retained.
        self._property_names: dict[tuple[str, str], frozenset[str] | None] = {}

    @staticmethod
    def _patch_object(
        client: httpx.Client,
        url: str,
        headers: dict[str, str],
        properties: dict[str, Any],
        retry_config: RetryConfig,
        *,
        missing_is_skip: bool = False,
    ) -> bool:
        """Retry an update addressed to one fixed HubSpot object."""

        def update() -> bool:
            response = client.patch(url, json={"properties": properties}, headers=headers)
            if missing_is_skip and response.status_code == 404:
                return False
            response.raise_for_status()
            return True

        return with_retry(update, retry_config, operation=OperationSafety.IDEMPOTENT)

    @staticmethod
    def _search_object_ids(
        client: httpx.Client,
        search_url: str,
        headers: dict[str, str],
        id_property: str,
        id_value: Any,
        rate_limiter: RateLimiterBackend,
        retry_config: RetryConfig,
    ) -> list[str]:
        """Find up to two objects by exact property equality for reconciliation."""

        def search() -> httpx.Response:
            response = client.post(
                search_url,
                json={
                    "filterGroups": [
                        {
                            "filters": [
                                {
                                    "propertyName": id_property,
                                    "operator": "EQ",
                                    "value": str(id_value),
                                }
                            ]
                        }
                    ],
                    "properties": [id_property],
                    "limit": 2,
                },
                headers=headers,
            )
            response.raise_for_status()
            return response

        rate_limiter.acquire()
        response = with_retry(search, retry_config, operation=OperationSafety.IDEMPOTENT)
        try:
            results = response.json()["results"]
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("HubSpot search response has no usable results list") from exc
        if not isinstance(results, list):
            raise ValueError("HubSpot search response 'results' is not a list")

        object_ids: list[str] = []
        for item in results:
            if not isinstance(item, dict) or item.get("id") in (None, ""):
                raise ValueError("HubSpot search result is missing an object id")
            object_id = str(item["id"])
            if object_id not in object_ids:
                object_ids.append(object_id)
        return object_ids

    def _write_object(
        self,
        client: httpx.Client,
        upsert_url: str,
        headers: dict[str, str],
        payload: dict[str, Any],
        config: HubSpotDestinationConfig,
        policy: str,
        rate_limiter: RateLimiterBackend,
        retry_config: RetryConfig,
        *,
        known_exists: bool = False,
        fill_create_race_is_error: bool = False,
    ) -> _WriteOutcome:
        """Write one object without replaying an ambiguous create blindly."""
        properties = payload["properties"]
        id_value = properties.get(config.id_property)
        property_url = f"{upsert_url}/{id_value}?idProperty={config.id_property}"
        # Every update is addressed by the id (``idProperty`` in the URL, or the
        # object ID found by reconciliation), so its body leaves id_property out.
        # HubSpot rejects read-only properties in an update body, and
        # ``hs_object_id`` — the natural key for companies and deals — is
        # read-only. A create still sends every rendered property.
        update_properties = {
            name: value for name, value in properties.items() if name != config.id_property
        }

        if known_exists or policy == "update_only":
            if not update_properties:
                return _WriteOutcome.NOTHING_TO_UPDATE
            found = self._patch_object(
                client,
                property_url,
                headers,
                update_properties,
                retry_config,
                missing_is_skip=not known_exists,
            )
            return _WriteOutcome.WRITTEN if found else _WriteOutcome.NO_MATCH

        def create() -> _CreateOutcome:
            response = client.post(upsert_url, json=payload, headers=headers)
            if response.status_code == 409:
                if policy == "create_only":
                    return _CreateOutcome(skipped=True)
                if fill_create_race_is_error:
                    raise ValueError(
                        "HubSpot fill_empty: record appeared between read and write; re-run"
                    )
                return _CreateOutcome(update_url=property_url)
            response.raise_for_status()
            return _CreateOutcome()

        has_reconciliation_key = id_value not in (None, "")

        def reconcile(error: Exception, attempt: int) -> _CreateOutcome | RetryDirective:
            if has_reconciliation_key:
                object_ids = self._search_object_ids(
                    client,
                    f"{upsert_url}/search",
                    headers,
                    config.id_property,
                    id_value,
                    rate_limiter,
                    retry_config,
                )
                if len(object_ids) > 1:
                    raise ValueError(
                        "HubSpot destination: create delivery is unknown and reconciliation "
                        f"matched multiple {config.object_type} objects; matching object ids: "
                        f"{object_ids}. Refusing to guess or create another object."
                    ) from error
                if object_ids:
                    update_url = f"{upsert_url}/{object_ids[0]}" if policy == "upsert" else None
                    return _CreateOutcome(update_url=update_url, reconciled=True)

            if config.retry_creates and attempt < retry_config.max_attempts:
                retry_reason = (
                    "after reconciliation found no match"
                    if has_reconciliation_key
                    else "without a reconciliation key"
                )
                logger.warning(
                    "HubSpot retry_creates=true: retrying delivery-unknown POST for %s %s "
                    "(attempt %d/%d); duplicate object risk.",
                    config.object_type,
                    retry_reason,
                    attempt,
                    retry_config.max_attempts,
                )
                return RetryDirective.RETRY

            searched = (
                f"an exact {config.id_property!r} reconciliation search found no object"
                if has_reconciliation_key
                else f"the payload had no non-empty {config.id_property!r} reconciliation key"
            )
            raise DeliveryUnknownError(
                "HubSpot create delivery is unknown: the request may have committed, but "
                f"{searched}. HubSpot search indexing can lag for a few moments, so drt "
                "refused a second POST. Verify HubSpot before manual replay; "
                "destination.retry_creates: true restores blind retries with duplicate risk.",
                cause=error,
                attempt=attempt,
            ) from error

        operation = (
            OperationSafety.RECONCILIABLE_CREATE
            if has_reconciliation_key
            else OperationSafety.BLIND_CREATE
        )
        outcome = with_retry(
            create,
            retry_config,
            operation=operation,
            on_delivery_unknown=reconcile,
        )
        if outcome.skipped:
            return _WriteOutcome.NO_MATCH
        # After a 409 or a reconciled create the object exists. A record with
        # nothing beyond id_property has nothing left to apply, so the create
        # attempt completes the write and no empty PATCH is sent.
        if outcome.update_url is not None and update_properties:
            if outcome.reconciled:
                rate_limiter.acquire()
            self._patch_object(client, outcome.update_url, headers, update_properties, retry_config)
        return _WriteOutcome.WRITTEN

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, HubSpotDestinationConfig)
        token = resolve_env(config.auth.token, config.auth.token_env)
        if not token:
            raise ValueError(
                "HubSpot destination: set HUBSPOT_TOKEN env var "
                "or provide auth.token_env in the sync config."
            )

        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }
        upsert_url = f"{_HUBSPOT_API}/{config.object_type}"
        batch_read_url = f"{upsert_url}/batch/read"
        policy = sync_options.match_policy
        result = SyncResult()
        rate_limiter = resolve_rate_limiter(config, sync_options, max_requests_per_second=9)
        retry_config = resolve_retry(config.retry, sync_options)

        with httpx.Client(timeout=30.0) as client:
            if not sync_options.uses_fill_empty:
                # Preserve the original path exactly: acquire and render each
                # record in sequence, so an earlier fatal HTTP error prevents a
                # later record's template from being evaluated.
                for i, record in enumerate(records):
                    rate_limiter.acquire()
                    if config.properties_template:
                        try:
                            rendered = render_template(config.properties_template, record)
                            properties = json.loads(rendered)
                        except (ValueError, json.JSONDecodeError) as e:
                            record_row_error(
                                result,
                                i,
                                json.dumps(record, default=str)[:200],
                                e,
                                error_message=f"properties_template error: {e}",
                            )
                            continue
                    else:
                        properties = record

                    payload = {"properties": properties, "idProperty": config.id_property}

                    try:
                        outcome = self._write_object(
                            client,
                            upsert_url,
                            headers,
                            payload,
                            config,
                            policy,
                            rate_limiter,
                            retry_config,
                        )
                        if outcome is _WriteOutcome.NO_MATCH:
                            result.skipped += 1
                            result.skipped_no_match += 1
                        elif outcome is _WriteOutcome.NOTHING_TO_UPDATE:
                            result.skipped += 1
                        else:
                            result.success += 1
                    except DeliveryUnknownError as e:
                        record_row_error(
                            result,
                            i,
                            json.dumps(record, default=str)[:200],
                            e,
                            http_status=e.http_status,
                            error_message=str(e),
                        )
                        if sync_options.on_error == "fail":
                            break
                    except httpx.HTTPStatusError as e:
                        record_row_error(
                            result,
                            i,
                            json.dumps(record, default=str)[:200],
                            e,
                            http_status=e.response.status_code,
                            error_message=e.response.text[:500],
                        )
                        if sync_options.on_error == "fail":
                            break
                    except Exception as e:
                        record_row_error(result, i, json.dumps(record, default=str)[:200], e)
                        if sync_options.on_error == "fail":
                            break
                return result

            self._validate_write_policy_overrides(
                client,
                headers,
                config,
                sync_options,
                rate_limiter,
                retry_config,
                hashlib.sha256(token.encode("utf-8")).hexdigest(),
            )

            stop = False
            # Preserve successful writes across this load's 100-record read
            # chunks. Separate engine batches necessarily rely on HubSpot's next
            # read observing the preceding write.
            written_current_by_id: dict[str, dict[str, Any]] = {}
            for chunk_start in range(0, len(records), 100):
                chunk: list[tuple[int, dict[str, Any], dict[str, Any]]] = []
                for offset, record in enumerate(records[chunk_start : chunk_start + 100]):
                    i = chunk_start + offset
                    if config.properties_template:
                        try:
                            rendered = render_template(config.properties_template, record)
                            properties = json.loads(rendered)
                            if not isinstance(properties, dict):
                                raise ValueError("properties_template must render a JSON object")
                        except (ValueError, json.JSONDecodeError) as e:
                            record_row_error(
                                result,
                                i,
                                json.dumps(record, default=str)[:200],
                                e,
                                error_message=f"properties_template error: {e}",
                            )
                            if sync_options.on_error == "fail":
                                stop = True
                                break
                            continue
                    else:
                        properties = record
                    chunk.append((i, record, properties))

                if stop:
                    break
                if not chunk:
                    continue

                fill_properties = sorted(
                    {
                        property_name
                        for _, _, properties in chunk
                        for property_name in sync_options.fill_empty_columns(properties)
                        if property_name != config.id_property
                    }
                )
                current_by_id: dict[str, dict[str, Any]] = {}
                if fill_properties:
                    rate_limiter.acquire()
                    try:
                        current_by_id = with_retry(
                            lambda: self._read_current_properties(
                                client,
                                batch_read_url,
                                headers,
                                config.id_property,
                                fill_properties,
                                [properties.get(config.id_property) for _, _, properties in chunk],
                            ),
                            retry_config,
                        )
                    except Exception as e:
                        http_status = (
                            e.response.status_code if isinstance(e, httpx.HTTPStatusError) else None
                        )
                        error_message = (
                            e.response.text[:500] if isinstance(e, httpx.HTTPStatusError) else None
                        )
                        failed_rows = chunk[:1] if sync_options.on_error == "fail" else chunk
                        for i, record, _ in failed_rows:
                            record_row_error(
                                result,
                                i,
                                json.dumps(record, default=str)[:200],
                                e,
                                http_status=http_status,
                                error_message=error_message,
                            )
                        if sync_options.on_error == "fail":
                            break
                        continue

                    chunk_id_keys = {
                        str(properties.get(config.id_property)) for _, _, properties in chunk
                    }
                    for id_key, written_properties in written_current_by_id.items():
                        if id_key in chunk_id_keys:
                            current_by_id.setdefault(id_key, {}).update(written_properties)

                for i, record, properties in chunk:
                    id_key = str(properties.get(config.id_property))
                    exists = id_key in current_by_id if fill_properties else False
                    write_properties = properties
                    if fill_properties and exists:
                        if policy == "create_only":
                            result.skipped += 1
                            result.skipped_no_match += 1
                            continue

                        fill_for_record = sync_options.fill_empty_columns(properties) - {
                            config.id_property
                        }
                        kept = (
                            fill_for_record
                            if id_key in written_current_by_id
                            else {
                                property_name
                                for property_name in fill_for_record
                                if not _is_empty(current_by_id[id_key].get(property_name))
                            }
                        )
                        result.kept_values += len(kept)
                        if kept:
                            write_properties = {
                                name: value
                                for name, value in properties.items()
                                if name not in kept
                            }
                        if set(write_properties) <= {config.id_property}:
                            result.skipped += 1
                            continue
                    elif fill_properties and not exists and policy == "update_only":
                        result.skipped += 1
                        result.skipped_no_match += 1
                        continue

                    payload = {
                        "properties": write_properties,
                        "idProperty": config.id_property,
                    }
                    rate_limiter.acquire()

                    try:
                        outcome = self._write_object(
                            client,
                            upsert_url,
                            headers,
                            payload,
                            config,
                            policy,
                            rate_limiter,
                            retry_config,
                            known_exists=exists,
                            fill_create_race_is_error=bool(fill_properties),
                        )
                        if outcome is _WriteOutcome.NO_MATCH:
                            result.skipped += 1
                            result.skipped_no_match += 1
                        elif outcome is _WriteOutcome.NOTHING_TO_UPDATE:
                            result.skipped += 1
                        else:
                            result.success += 1
                            written_current_by_id.setdefault(id_key, {}).update(write_properties)
                            if fill_properties:
                                current_by_id.setdefault(id_key, {}).update(write_properties)
                    except DeliveryUnknownError as e:
                        record_row_error(
                            result,
                            i,
                            json.dumps(record, default=str)[:200],
                            e,
                            http_status=e.http_status,
                            error_message=str(e),
                        )
                        if sync_options.on_error == "fail":
                            stop = True
                            break
                    except httpx.HTTPStatusError as e:
                        record_row_error(
                            result,
                            i,
                            json.dumps(record, default=str)[:200],
                            e,
                            http_status=e.response.status_code,
                            error_message=e.response.text[:500],
                        )
                        if sync_options.on_error == "fail":
                            stop = True
                            break
                    except Exception as e:
                        record_row_error(result, i, json.dumps(record, default=str)[:200], e)
                        if sync_options.on_error == "fail":
                            stop = True
                            break
                if stop:
                    break

        return result

    def _validate_write_policy_overrides(
        self,
        client: httpx.Client,
        headers: dict[str, str],
        config: HubSpotDestinationConfig,
        sync_options: SyncOptions,
        rate_limiter: RateLimiterBackend,
        retry_config: RetryConfig,
        token_digest: str,
    ) -> None:
        """Validate override names once per object type and token when schemas are exposed."""
        if not sync_options.write_policy_overrides:
            return

        object_type = config.object_type
        cache_key = (object_type, token_digest)
        if cache_key not in self._property_names:
            rate_limiter.acquire()

            def fetch_properties() -> frozenset[str]:
                response = client.get(f"{_HUBSPOT_PROPERTIES_API}/{object_type}", headers=headers)
                response.raise_for_status()
                body = response.json()
                if not isinstance(body, dict) or not isinstance(body.get("results"), list):
                    raise ValueError("HubSpot properties response has no usable results list")
                names: list[str] = []
                for item in body["results"]:
                    if (
                        not isinstance(item, dict)
                        or not isinstance(item.get("name"), str)
                        or not item["name"]
                    ):
                        raise ValueError("HubSpot properties response contains an invalid property")
                    names.append(item["name"])
                if not names:
                    raise ValueError("HubSpot properties response contains no properties")
                return frozenset(names)

            try:
                self._property_names[cache_key] = with_retry(fetch_properties, retry_config)
            except Exception as exc:
                self._property_names[cache_key] = None
                logger.warning(
                    "HubSpot property-name validation skipped for %s: %s", object_type, exc
                )

        property_names = self._property_names[cache_key]
        if property_names is None:
            return
        unseen = sync_options.unseen_write_policy_overrides(property_names)
        if unseen:
            raise ValueError(
                f"sync.write_policy_overrides names property/properties {unseen} that are not "
                f"properties of the HubSpot {object_type} object; check the spelling."
            )

    @staticmethod
    def _read_current_properties(
        client: httpx.Client,
        url: str,
        headers: dict[str, Any],
        id_property: str,
        property_names: list[str],
        id_values: list[Any],
    ) -> dict[str, dict[str, Any]]:
        """Read current fill-policy values for at most 100 HubSpot objects.

        The request/response boundary is kept in one helper so a future
        propertiesWithHistory preservation policy (#1237) can extend the same
        batch read. HTTP 207 is a successful partial result only when every
        missing input has a correlated ``OBJECT_NOT_FOUND`` error.
        """
        if len(id_values) > 100:
            raise ValueError("HubSpot batch read accepts at most 100 inputs")
        response = client.post(
            url,
            json={
                "idProperty": id_property,
                # The id property is requested too: HubSpot answers a custom
                # ``idProperty`` lookup with the internal object ID in ``id``, so
                # the returned property value is what ties a result to its input.
                "properties": sorted({*property_names, id_property}),
                "propertiesWithHistory": [],
                "inputs": [{"id": value} for value in id_values],
            },
            headers=headers,
        )
        if response.status_code not in {200, 207}:
            response.raise_for_status()
            raise httpx.HTTPStatusError(
                f"Unexpected HubSpot batch read status {response.status_code}",
                request=response.request,
                response=response,
            )
        body = response.json()
        if not isinstance(body, dict):
            raise ValueError("HubSpot batch read response must be an object")
        if body.get("status") != "COMPLETE":
            raise ValueError("HubSpot batch read response status must be COMPLETE")
        results = body.get("results")
        if not isinstance(results, list):
            raise ValueError("HubSpot batch read response must contain a 'results' list")
        requested_ids = {str(value) for value in id_values}
        # HubSpot normalises some identifiers (emails come back lower-cased), so
        # fall back to a case-insensitive match, but only where it is unambiguous.
        folded: dict[str, str | None] = {}
        for requested in requested_ids:
            key = requested.casefold()
            folded[key] = requested if key not in folded else None
        current: dict[str, dict[str, Any]] = {}
        for item in results:
            if not isinstance(item, dict) or "id" not in item:
                raise ValueError("HubSpot batch read returned an invalid result")
            properties = item.get("properties", {})
            if not isinstance(properties, dict):
                raise ValueError("HubSpot batch read result 'properties' must be an object")
            # HubSpot object responses conventionally expose the internal
            # object ID in ``id`` even when the request used a custom unique
            # ``idProperty``. Prefer that property's returned value when it is
            # present, while retaining the documented/requested-ID response
            # shape supported by existing accounts and mocks. If neither can
            # be correlated, fail closed rather than treating an existing
            # record as new and POSTing an unfiltered payload.
            property_id = properties.get(id_property)
            candidates = [property_id, item["id"]]
            matched_id = next(
                (str(candidate) for candidate in candidates if str(candidate) in requested_ids),
                None,
            )
            if matched_id is None:
                matched_id = next(
                    (
                        folded[str(candidate).casefold()]
                        for candidate in candidates
                        if candidate is not None and folded.get(str(candidate).casefold())
                    ),
                    None,
                )
            if matched_id is None:
                raise ValueError(
                    "HubSpot batch read result could not be correlated to its requested "
                    f"{id_property!r} value"
                )
            if matched_id in current:
                raise ValueError("HubSpot batch read returned duplicate results for one input")
            current[matched_id] = properties

        errors = body.get("errors", [])
        if not isinstance(errors, list):
            raise ValueError("HubSpot batch read response 'errors' must be a list")
        num_errors = body.get("numErrors", len(errors))
        if not isinstance(num_errors, int) or isinstance(num_errors, bool):
            raise ValueError("HubSpot batch read response 'numErrors' must be an integer")
        if num_errors != len(errors):
            raise ValueError("HubSpot batch read response error count is inconsistent")

        missing_ids: set[str] = set()
        for error in errors:
            if not isinstance(error, dict) or error.get("category") != "OBJECT_NOT_FOUND":
                raise ValueError("HubSpot batch read reported an error other than OBJECT_NOT_FOUND")
            context = error.get("context")
            context_ids = context.get("ids") if isinstance(context, dict) else None
            if not isinstance(context_ids, list) or not context_ids:
                raise ValueError(
                    "HubSpot OBJECT_NOT_FOUND error must identify at least one requested input"
                )
            for context_id in context_ids:
                requested = str(context_id)
                if requested not in requested_ids:
                    requested = folded.get(requested.casefold()) or ""
                if requested not in requested_ids:
                    raise ValueError(
                        "HubSpot OBJECT_NOT_FOUND error references an unrequested input"
                    )
                if requested in current:
                    raise ValueError("HubSpot batch read response has conflicting input outcomes")
                missing_ids.add(requested)

        unresolved = requested_ids - set(current) - missing_ids
        if unresolved:
            raise ValueError(
                "HubSpot batch read omitted requested inputs without OBJECT_NOT_FOUND errors"
            )
        return current

    def supported_match_policies(self) -> frozenset[str]:
        """HubSpot honours all three ``match_policy`` values (#757).

        The v3 Objects API's POST-409 / PATCH-404 responses map exactly onto
        create-only / update-only, so skips are detected without a separate
        existence lookup. Declaring this makes the engine's
        ``MatchPolicyCapable`` guard accept a non-default policy here.
        """
        return frozenset({"upsert", "update_only", "create_only"})

    def supported_write_policies(self) -> frozenset[str]:
        """HubSpot honours ``fill_empty`` through a fail-closed batch read (#1238)."""
        return frozenset({"overwrite", "fill_empty"})

    # ------------------------------------------------------------------
    # KeyedReadDestination (#472, ADR 0018): plan by exact-key batch reads.
    # ------------------------------------------------------------------

    def plan_key_columns(self, config: DestinationConfig) -> list[str]:
        assert isinstance(config, HubSpotDestinationConfig)
        return [config.id_property]

    def plan_rows(
        self, records: list[dict[str, Any]], config: DestinationConfig
    ) -> list[dict[str, Any]]:
        """The HubSpot properties each record would be written as."""
        assert isinstance(config, HubSpotDestinationConfig)
        if not config.properties_template:
            return [dict(record) for record in records]
        rows: list[dict[str, Any]] = []
        for index, record in enumerate(records):
            try:
                properties = json.loads(render_template(config.properties_template, record))
            except (ValueError, json.JSONDecodeError) as exc:
                raise ValueError(
                    f"properties_template error on source row {index}: {type(exc).__name__}"
                ) from exc
            if not isinstance(properties, dict):
                raise ValueError(
                    f"properties_template must render a JSON object (source row {index})"
                )
            rows.append(properties)
        return rows

    def max_read_batch(self, config: DestinationConfig) -> int:
        return 100  # HubSpot's batch read limit

    def read_current(
        self,
        config: DestinationConfig,
        keys: list[tuple[Any, ...]],
        columns: list[str],
        sync_options: SyncOptions,
        max_calls: int,
    ) -> tuple[list[dict[str, Any]], int]:
        """Current property values of the HubSpot objects whose ``id_property`` is in ``keys``.

        Reuses the fail-closed batch read behind ``fill_empty`` (#1238): an uncorrelated
        result, an incomplete batch or a 207 with an unexplained error raises, so the
        plan is unavailable rather than guessed.
        """
        assert isinstance(config, HubSpotDestinationConfig)
        token = resolve_env(config.auth.token, config.auth.token_env)
        if not token:
            raise ValueError(
                "HubSpot destination: set HUBSPOT_TOKEN env var "
                "or provide auth.token_env in the sync config."
            )
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        url = f"{_HUBSPOT_API}/{config.object_type}/batch/read"
        limiter = resolve_rate_limiter(config, sync_options, max_requests_per_second=9)
        retry_config = resolve_retry(config.retry, sync_options)
        batch = self.max_read_batch(config)
        id_values = [key[0] for key in keys]
        found: list[dict[str, Any]] = []
        calls = 0
        with httpx.Client(timeout=30.0) as client:
            for start in range(0, len(id_values), batch):
                chunk = id_values[start : start + batch]

                def read(_chunk: list[Any] = chunk) -> dict[str, dict[str, Any]]:
                    nonlocal calls

                    if calls >= max_calls:
                        raise ApiReadLimitExceeded
                    limiter.acquire()
                    calls += 1
                    return self._read_current_properties(
                        client, url, headers, config.id_property, columns, _chunk
                    )

                current = with_retry(read, retry_config)
                for requested_id, properties in current.items():
                    # ``item['id']`` is a valid correlation fallback for internal-ID
                    # reads even when HubSpot omits ``id_property`` from properties.
                    # Preserve that correlated key in the row consumed by the diff.
                    row = dict(properties)
                    row.setdefault(config.id_property, requested_id)
                    found.append(row)
        return found, calls

    def normalize_for_compare(self, column: str, value: Any) -> Any:
        """HubSpot stores every property as a string; ``None`` and ``""`` are both empty."""
        if value is None:
            return ""
        if isinstance(value, bool):
            return "true" if value else "false"
        return str(value)

    def normalize_key_for_compare(self, column: str, value: Any) -> Any:
        """Match HubSpot's case-insensitive email/domain identifier correlation."""
        normalized = self.normalize_for_compare(column, value)
        return normalized.casefold() if column in {"email", "domain"} else normalized
