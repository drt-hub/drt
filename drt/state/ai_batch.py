"""Durable recovery records for Anthropic Message Batches.

This module is deliberately separate from :mod:`drt.state.manager` and from
the AI result cache.  A batch record is a recovery checkpoint for a
non-idempotent provider create, not a change to the frozen state protocol and
not a cache entry.  Only local files and conditional object stores should
construct these stores; warehouse backends do not currently prove the needed
compare-and-swap semantics.
"""

from __future__ import annotations

import json
import math
import re
import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, Protocol, TypeVar, runtime_checkable
from urllib.parse import quote

from drt.state._atomic import atomic_write_json
from drt.state._filelock import advisory_lock

BatchState = Literal[
    "prepared",
    "submitting",
    "accepted",
    "in_progress",
    "ended",
    "applied",
    "submission_unknown",
]

_BATCH_STATES = {
    "prepared",
    "submitting",
    "accepted",
    "in_progress",
    "ended",
    "applied",
    "submission_unknown",
}
_TRANSITIONS: dict[BatchState, set[BatchState]] = {
    "prepared": {"submitting"},
    "submitting": {"accepted", "submission_unknown"},
    "accepted": {"in_progress"},
    "in_progress": {"ended"},
    "ended": {"applied"},
    "applied": set(),
    "submission_unknown": set(),
}
_CUSTOM_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_SENSITIVE_FIELD = re.compile(
    r"(?:api[_-]?key|access[_-]?token|authorization|password|secret|prompt|raw[_-]?error|exception)",
    re.IGNORECASE,
)
_ResultT = TypeVar("_ResultT")


class AiBatchSidecarError(RuntimeError):
    """Base error for fail-closed batch recovery operations."""


class AiBatchAlreadyExistsError(AiBatchSidecarError):
    """A sync already has a pending or terminal batch record."""


class AiBatchNotFoundError(AiBatchSidecarError):
    """The requested sync has no durable batch record."""


class AiBatchCorruptError(AiBatchSidecarError):
    """A record exists but cannot be safely decoded or validated."""


class AiBatchFingerprintMismatchError(AiBatchSidecarError):
    """A run tried to resume a record created with another configuration."""


class AiBatchLeaseError(AiBatchSidecarError):
    """A batch is actively claimed by another process or has no valid claim."""


class AiBatchInvalidTransitionError(AiBatchSidecarError):
    """The requested state transition is not part of the one-way lifecycle."""


@dataclass(frozen=True)
class AiBatchManifestEntry:
    """The safe recovery data for one submitted request.

    ``post_mask_row`` is intentionally named for the contract it represents:
    callers must construct the manifest after the normal masking step.  The
    sidecar has no prompt, output, credential, or raw-error field.
    """

    custom_id: str
    post_mask_row: dict[str, Any]
    cursor: Any
    identity_hash: str


@dataclass(frozen=True)
class AiBatchLease:
    """A short-lived exclusive claim on a pending record."""

    owner: str
    expires_at: str


@dataclass(frozen=True)
class AiBatchRecord:
    """One sync-scoped durable batch recovery record."""

    sync_name: str
    run_id: str
    config_fingerprint: str
    state: BatchState
    created_at: str
    expires_at: str
    custom_id_manifest: dict[str, AiBatchManifestEntry]
    batch_id: str | None = None
    updated_at: str | None = None
    lease: AiBatchLease | None = None


_Update = Callable[[AiBatchRecord | None], tuple[AiBatchRecord, _ResultT]]


@runtime_checkable
class AiBatchStore(Protocol):
    """Atomic capability for one pending batch record per sync."""

    def get(
        self, sync_name: str, *, config_fingerprint: str | None = None
    ) -> AiBatchRecord | None: ...

    def create_prepared(self, record: AiBatchRecord) -> AiBatchRecord: ...

    def claim(
        self,
        sync_name: str,
        *,
        owner: str,
        lease_seconds: float,
        config_fingerprint: str,
        now: datetime | None = None,
    ) -> AiBatchRecord: ...

    def update(
        self,
        sync_name: str,
        *,
        to_state: BatchState,
        owner: str,
        config_fingerprint: str,
        batch_id: str | None = None,
        now: datetime | None = None,
    ) -> AiBatchRecord: ...

    def transition(
        self,
        sync_name: str,
        *,
        to_state: BatchState,
        owner: str,
        config_fingerprint: str,
        batch_id: str | None = None,
        now: datetime | None = None,
    ) -> AiBatchRecord: ...

    def cleanup(self, sync_name: str, *, config_fingerprint: str) -> AiBatchRecord: ...


def _utc_now(now: datetime | None = None) -> datetime:
    value = now or datetime.now(timezone.utc)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def _parse_timestamp(value: Any, field: str) -> datetime:
    if not isinstance(value, str):
        raise AiBatchCorruptError(f"batch sidecar field '{field}' is invalid")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise AiBatchCorruptError(f"batch sidecar field '{field}' is invalid") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _validate_json_value(value: Any, *, field: str) -> Any:
    try:
        encoded = json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise AiBatchCorruptError(f"batch sidecar field '{field}' is not JSON-safe") from exc
    return json.loads(encoded)


def _validate_manifest_entry(entry: AiBatchManifestEntry) -> AiBatchManifestEntry:
    if not isinstance(entry.custom_id, str) or not _CUSTOM_ID.fullmatch(entry.custom_id):
        raise AiBatchCorruptError("batch custom_id is invalid")
    if not isinstance(entry.post_mask_row, dict):
        raise AiBatchCorruptError("batch post_mask_row must be an object")

    def contains_sensitive_field(value: Any) -> bool:
        if isinstance(value, dict):
            return any(
                _SENSITIVE_FIELD.search(str(key)) or contains_sensitive_field(child)
                for key, child in value.items()
            )
        if isinstance(value, list):
            return any(contains_sensitive_field(child) for child in value)
        return False

    if contains_sensitive_field(entry.post_mask_row):
        raise AiBatchCorruptError("batch post_mask_row contains a prohibited sensitive field")
    if not isinstance(entry.identity_hash, str) or not entry.identity_hash:
        raise AiBatchCorruptError("batch identity_hash is invalid")
    if isinstance(entry.cursor, (dict, list)):
        raise AiBatchCorruptError("batch cursor metadata must be a scalar")
    row = _validate_json_value(entry.post_mask_row, field="post_mask_row")
    cursor = _validate_json_value(entry.cursor, field="cursor")
    return AiBatchManifestEntry(entry.custom_id, row, cursor, entry.identity_hash)


def _validate_record(record: AiBatchRecord) -> AiBatchRecord:
    if not record.sync_name or not record.run_id or not record.config_fingerprint:
        raise AiBatchCorruptError("batch identity or config fingerprint is missing")
    if record.state not in _BATCH_STATES:
        raise AiBatchCorruptError("batch state is invalid")
    created = _parse_timestamp(record.created_at, "created_at")
    expires = _parse_timestamp(record.expires_at, "expires_at")
    if expires < created:
        raise AiBatchCorruptError("batch expiry precedes creation")
    manifest: dict[str, AiBatchManifestEntry] = {}
    for custom_id, entry in record.custom_id_manifest.items():
        if custom_id != entry.custom_id:
            raise AiBatchCorruptError("batch custom_id manifest key does not match entry")
        manifest[custom_id] = _validate_manifest_entry(entry)
    if record.state == "accepted" or record.state in {"in_progress", "ended", "applied"}:
        if not record.batch_id or not isinstance(record.batch_id, str):
            raise AiBatchCorruptError("accepted batch is missing batch_id")
    if record.state in {"prepared", "submitting", "submission_unknown"} and record.batch_id:
        raise AiBatchCorruptError("unaccepted batch contains batch_id")
    if record.lease is not None:
        if not record.lease.owner:
            raise AiBatchCorruptError("batch lease owner is missing")
        _parse_timestamp(record.lease.expires_at, "lease.expires_at")
    return AiBatchRecord(
        sync_name=record.sync_name,
        run_id=record.run_id,
        config_fingerprint=record.config_fingerprint,
        state=record.state,
        created_at=_timestamp(created),
        expires_at=_timestamp(expires),
        custom_id_manifest=manifest,
        batch_id=record.batch_id,
        updated_at=(
            _timestamp(_parse_timestamp(record.updated_at, "updated_at"))
            if record.updated_at is not None
            else None
        ),
        lease=record.lease,
    )


def _record_to_json(record: AiBatchRecord) -> dict[str, Any]:
    record = _validate_record(record)
    return {
        "sync_name": record.sync_name,
        "run_id": record.run_id,
        "config_fingerprint": record.config_fingerprint,
        "state": record.state,
        "created_at": record.created_at,
        "expires_at": record.expires_at,
        "updated_at": record.updated_at,
        "batch_id": record.batch_id,
        "lease": (
            {"owner": record.lease.owner, "expires_at": record.lease.expires_at}
            if record.lease is not None
            else None
        ),
        "custom_id_manifest": {
            custom_id: {
                "custom_id": entry.custom_id,
                "post_mask_row": entry.post_mask_row,
                "cursor": entry.cursor,
                "identity_hash": entry.identity_hash,
            }
            for custom_id, entry in record.custom_id_manifest.items()
        },
    }


def _record_from_json(value: Any) -> AiBatchRecord:
    if not isinstance(value, dict):
        raise AiBatchCorruptError("batch sidecar root is not an object")
    allowed = {
        "sync_name",
        "run_id",
        "config_fingerprint",
        "state",
        "created_at",
        "expires_at",
        "updated_at",
        "batch_id",
        "lease",
        "custom_id_manifest",
    }
    if set(value) != allowed:
        raise AiBatchCorruptError("batch sidecar contains unsupported or missing fields")
    raw_manifest = value["custom_id_manifest"]
    if not isinstance(raw_manifest, dict):
        raise AiBatchCorruptError("batch custom_id_manifest is invalid")
    manifest: dict[str, AiBatchManifestEntry] = {}
    for custom_id, raw_entry in raw_manifest.items():
        if not isinstance(raw_entry, dict) or set(raw_entry) != {
            "custom_id",
            "post_mask_row",
            "cursor",
            "identity_hash",
        }:
            raise AiBatchCorruptError("batch manifest entry is invalid")
        manifest[str(custom_id)] = AiBatchManifestEntry(
            custom_id=raw_entry["custom_id"],
            post_mask_row=raw_entry["post_mask_row"],
            cursor=raw_entry["cursor"],
            identity_hash=raw_entry["identity_hash"],
        )
    raw_lease = value["lease"]
    lease = None
    if raw_lease is not None:
        if not isinstance(raw_lease, dict) or set(raw_lease) != {"owner", "expires_at"}:
            raise AiBatchCorruptError("batch lease is invalid")
        lease = AiBatchLease(raw_lease["owner"], raw_lease["expires_at"])
    return _validate_record(
        AiBatchRecord(
            sync_name=value["sync_name"],
            run_id=value["run_id"],
            config_fingerprint=value["config_fingerprint"],
            state=value["state"],
            created_at=value["created_at"],
            expires_at=value["expires_at"],
            custom_id_manifest=manifest,
            batch_id=value["batch_id"],
            updated_at=value["updated_at"],
            lease=lease,
        )
    )


def _assert_fingerprint(record: AiBatchRecord, fingerprint: str | None) -> None:
    if fingerprint is not None and record.config_fingerprint != fingerprint:
        raise AiBatchFingerprintMismatchError(
            f"batch record for '{record.sync_name}' has a different config fingerprint"
        )


def _replace_record(
    record: AiBatchRecord,
    *,
    state: BatchState | None = None,
    batch_id: str | None = None,
    lease: AiBatchLease | None = None,
    now: datetime,
    manifest: dict[str, AiBatchManifestEntry] | None = None,
) -> AiBatchRecord:
    next_batch_id = record.batch_id if batch_id is None else batch_id
    if state in {"prepared", "submitting", "submission_unknown"}:
        next_batch_id = None
    return AiBatchRecord(
        sync_name=record.sync_name,
        run_id=record.run_id,
        config_fingerprint=record.config_fingerprint,
        state=state or record.state,
        created_at=record.created_at,
        expires_at=record.expires_at,
        custom_id_manifest=manifest if manifest is not None else record.custom_id_manifest,
        batch_id=next_batch_id,
        updated_at=_timestamp(now),
        lease=lease,
    )


class _BatchStoreMixin:
    """Shared lifecycle checks for local and conditional object stores."""

    def _get_loaded(self, sync_name: str) -> AiBatchRecord | None:
        raise NotImplementedError

    def _atomic_update(
        self,
        sync_name: str,
        update: _Update[_ResultT],
    ) -> _ResultT:
        raise NotImplementedError

    def get(self, sync_name: str, *, config_fingerprint: str | None = None) -> AiBatchRecord | None:
        record = self._get_loaded(sync_name)
        if record is not None:
            _assert_fingerprint(record, config_fingerprint)
        return record

    def create_prepared(self, record: AiBatchRecord) -> AiBatchRecord:
        record = _validate_record(record)
        if record.state != "prepared" or record.batch_id is not None or record.lease is not None:
            raise AiBatchInvalidTransitionError("new batch records must start in prepared state")

        def create(current: AiBatchRecord | None) -> tuple[AiBatchRecord, AiBatchRecord]:
            if current is not None:
                raise AiBatchAlreadyExistsError(
                    f"sync '{record.sync_name}' already has a batch recovery record"
                )
            return record, record

        return self._atomic_update(record.sync_name, create)

    def claim(
        self,
        sync_name: str,
        *,
        owner: str,
        lease_seconds: float,
        config_fingerprint: str,
        now: datetime | None = None,
    ) -> AiBatchRecord:
        if not owner or not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise AiBatchLeaseError("batch lease owner and positive duration are required")
        timestamp = _utc_now(now)

        def claim_record(current: AiBatchRecord | None) -> tuple[AiBatchRecord, AiBatchRecord]:
            if current is None:
                raise AiBatchNotFoundError(f"no batch recovery record for '{sync_name}'")
            _assert_fingerprint(current, config_fingerprint)
            if current.state in {"submission_unknown", "applied"}:
                raise AiBatchInvalidTransitionError(
                    f"batch state '{current.state}' is blocked or terminal and cannot be claimed"
                )
            if current.lease is not None:
                lease_expires = _parse_timestamp(current.lease.expires_at, "lease.expires_at")
                if lease_expires > timestamp and current.lease.owner != owner:
                    raise AiBatchLeaseError(
                        "batch recovery record is actively claimed by another process"
                    )
            updated = _replace_record(
                current,
                now=timestamp,
                lease=AiBatchLease(owner, _timestamp(timestamp + timedelta(seconds=lease_seconds))),
            )
            return updated, updated

        return self._atomic_update(sync_name, claim_record)

    def update(
        self,
        sync_name: str,
        *,
        to_state: BatchState,
        owner: str,
        config_fingerprint: str,
        batch_id: str | None = None,
        now: datetime | None = None,
    ) -> AiBatchRecord:
        timestamp = _utc_now(now)

        def move(current: AiBatchRecord | None) -> tuple[AiBatchRecord, AiBatchRecord]:
            if current is None:
                raise AiBatchNotFoundError(f"no batch recovery record for '{sync_name}'")
            _assert_fingerprint(current, config_fingerprint)
            if current.lease is None or current.lease.owner != owner:
                raise AiBatchLeaseError("batch transition requires the current lease owner")
            if _parse_timestamp(current.lease.expires_at, "lease.expires_at") <= timestamp:
                raise AiBatchLeaseError("batch lease has expired")
            if to_state not in _TRANSITIONS[current.state]:
                raise AiBatchInvalidTransitionError(
                    f"batch cannot transition from '{current.state}' to '{to_state}'"
                )
            if to_state == "accepted" and (not batch_id or not isinstance(batch_id, str)):
                raise AiBatchInvalidTransitionError("accepted state requires a batch_id")
            if to_state != "accepted" and batch_id is not None:
                raise AiBatchInvalidTransitionError("batch_id may only be supplied when accepting")
            if to_state == "submission_unknown" and current.batch_id is not None:
                raise AiBatchInvalidTransitionError(
                    "a known batch cannot become submission_unknown"
                )
            updated = _replace_record(
                current,
                state=to_state,
                batch_id=batch_id if to_state == "accepted" else None,
                lease=None if to_state == "applied" else current.lease,
                now=timestamp,
                manifest={} if to_state == "applied" else None,
            )
            return updated, updated

        return self._atomic_update(sync_name, move)

    def transition(
        self,
        sync_name: str,
        *,
        to_state: BatchState,
        owner: str,
        config_fingerprint: str,
        batch_id: str | None = None,
        now: datetime | None = None,
    ) -> AiBatchRecord:
        return self.update(
            sync_name,
            to_state=to_state,
            owner=owner,
            config_fingerprint=config_fingerprint,
            batch_id=batch_id,
            now=now,
        )

    def cleanup(self, sync_name: str, *, config_fingerprint: str) -> AiBatchRecord:
        """Scrub the recovery manifest after terminal application.

        The object-store primitive intentionally has no unconditional delete;
        replacing an applied record with this minimal tombstone gives the same
        privacy guarantee without weakening its conditional-write contract.
        """

        def scrub(current: AiBatchRecord | None) -> tuple[AiBatchRecord, AiBatchRecord]:
            if current is None:
                raise AiBatchNotFoundError(f"no batch recovery record for '{sync_name}'")
            _assert_fingerprint(current, config_fingerprint)
            if current.state != "applied":
                raise AiBatchInvalidTransitionError("only an applied batch can be cleaned up")
            updated = _replace_record(
                current,
                now=_utc_now(),
                manifest={},
                lease=None,
            )
            return updated, updated

        return self._atomic_update(sync_name, scrub)


class LocalAiBatchStore(_BatchStoreMixin):
    """Atomic batch records under ``.drt/state/ai-batch``."""

    def __init__(self, project_dir: Path = Path(".")) -> None:
        self._directory = project_dir / ".drt" / "state" / "ai-batch"
        self._lock = threading.Lock()

    def _path(self, sync_name: str) -> Path:
        return self._directory / f"{quote(sync_name, safe='-_.~')}.json"

    def _get_loaded(self, sync_name: str) -> AiBatchRecord | None:
        path = self._path(sync_name)
        with self._lock:
            if not path.exists():
                return None
            try:
                with path.open(encoding="utf-8") as handle:
                    return _record_from_json(json.load(handle))
            except AiBatchCorruptError:
                raise
            except (
                OSError,
                json.JSONDecodeError,
                UnicodeDecodeError,
                TypeError,
                ValueError,
            ) as exc:
                raise AiBatchCorruptError(f"batch sidecar '{path.name}' is corrupt") from exc

    def _atomic_update(self, sync_name: str, update: _Update[_ResultT]) -> _ResultT:
        path = self._path(sync_name)
        with advisory_lock(path):
            with self._lock:
                current = None
                if path.exists():
                    try:
                        with path.open(encoding="utf-8") as handle:
                            current = _record_from_json(json.load(handle))
                    except AiBatchCorruptError:
                        raise
                    except (
                        OSError,
                        json.JSONDecodeError,
                        UnicodeDecodeError,
                        TypeError,
                        ValueError,
                    ) as exc:
                        raise AiBatchCorruptError(
                            f"batch sidecar '{path.name}' is corrupt"
                        ) from exc
                    if current.sync_name != sync_name:
                        raise AiBatchCorruptError("batch sidecar sync name does not match its path")
                record, result = update(current)
                atomic_write_json(path, _record_to_json(record))
                return result
