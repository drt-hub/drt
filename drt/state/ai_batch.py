"""Durable recovery records for Anthropic Message Batches.

This module is deliberately separate from :mod:`drt.state.manager` and from
the AI result cache.  A batch record is a recovery checkpoint for a
non-idempotent provider create, not a change to the frozen state protocol and
not a cache entry.  Only local files and conditional object stores should
construct these stores; warehouse backends do not currently prove the needed
compare-and-swap semantics.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import re
import secrets
import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, Protocol, TypeAlias, TypeVar, runtime_checkable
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
    "expired",
]

_BATCH_STATES = {
    "prepared",
    "submitting",
    "accepted",
    "in_progress",
    "ended",
    "applied",
    "submission_unknown",
    "expired",
}
_TRANSITIONS: dict[BatchState, set[BatchState]] = {
    "prepared": {"submitting"},
    "submitting": {"accepted", "submission_unknown"},
    "accepted": {"in_progress"},
    "in_progress": {"ended"},
    "ended": {"applied"},
    "applied": set(),
    "submission_unknown": set(),
    "expired": set(),
}
_CUSTOM_ID = re.compile(r"^drt_[0-9a-f]{32}$")
_IDENTITY_HASH = re.compile(r"^(?:sha256:)?[a-f0-9]{16,64}$")
_LEASE_OWNER = re.compile(r"^.+\|epoch=(?P<epoch>[1-9][0-9]*)\|token=(?P<token>[0-9a-f]{32})$")
_IDENTITY_FRAGMENT_LENGTH = 8
_MAX_AUDIT_ENTRIES = 8
_MAX_JSON_DEPTH = 64
_MAX_CURSOR_STRING_LENGTH = 1024
_MAX_OPERATOR_REFERENCE_LENGTH = 256
_MAX_BATCH_ID_LENGTH = 256
_PROVIDER_RESULT_RETENTION = timedelta(days=29)
_ResultT = TypeVar("_ResultT")
_Clock = Callable[[], datetime]

JsonScalar: TypeAlias = None | bool | int | float | str
JsonValue: TypeAlias = JsonScalar | list["JsonValue"] | dict[str, "JsonValue"]
CursorValue: TypeAlias = None | str | int | float
AiBatchPostMaskRow: TypeAlias = dict[str, JsonValue]
_EMPTY_IDENTITY_DIGEST = "sha256:" + hashlib.sha256(b"").hexdigest()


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
class AiBatchAuditEntry:
    """Immutable summary of a retired batch generation."""

    generation: int
    run_id: str
    state: BatchState
    created_at: str
    expires_at: str
    updated_at: str | None
    batch_id: str | None
    last_applied_run_id: str | None
    last_applied_at: str | None
    last_applied_batch_id: str | None
    last_applied_identity_count: int
    last_applied_identity_digest: str
    event: Literal["terminal", "cleanup", "reconciliation"] = "terminal"
    event_at: str | None = None
    actor: str | None = None
    reason: str | None = None


@dataclass(frozen=True)
class AiBatchManifestEntry:
    """Recovery data for one request, including its complete post-mask row.

    ``post_mask_row`` is the user's full row after the normal ``sync.mask``
    step. Masking transforms only the configured fields, so every other column
    is retained verbatim and may be persisted in the local
    ``.drt/state/ai-batch/<sync>.json`` file or the equivalent conditional GCS/
    S3 object. This is only a caller assertion: the sidecar can validate the
    shape and identity boundaries but cannot prove that masking happened. The
    engine must establish that boundary. This type has no prompt, output,
    credential, header, or raw-error field; callers cannot use the sidecar
    record as a generic payload container.
    """

    custom_id: str
    post_mask_row: AiBatchPostMaskRow
    cursor: CursorValue
    identity_hash: str
    batch_ordinal: int = 0


_MANIFEST_ENTRY_FIELDS = frozenset(
    {"custom_id", "post_mask_row", "cursor", "identity_hash", "batch_ordinal"}
)
_LEASE_FIELDS = frozenset({"owner", "expires_at"})
_AUDIT_ENTRY_FIELDS = frozenset(
    {
        "generation",
        "run_id",
        "state",
        "created_at",
        "expires_at",
        "updated_at",
        "batch_id",
        "last_applied_run_id",
        "last_applied_at",
        "last_applied_batch_id",
        "last_applied_identity_count",
        "last_applied_identity_digest",
        "event",
        "event_at",
        "actor",
        "reason",
    }
)


def make_custom_id(sync_run_id: str, batch_ordinal: int, secret: str | bytes) -> str:
    """Create a record-bound opaque identifier for one provider request."""
    if not isinstance(sync_run_id, str) or not sync_run_id:
        raise ValueError("sync_run_id must be a non-empty string")
    if not isinstance(batch_ordinal, int) or isinstance(batch_ordinal, bool) or batch_ordinal < 0:
        raise ValueError("batch_ordinal must be a non-negative integer")
    if not isinstance(secret, (str, bytes)) or not secret:
        raise ValueError("secret must be non-empty text or bytes")
    secret_bytes = secret.encode("utf-8") if isinstance(secret, str) else secret
    payload = f"{sync_run_id}:{batch_ordinal}".encode()
    digest = hmac.new(secret_bytes, payload, hashlib.sha256).hexdigest()[:32]
    return f"drt_{digest}"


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
    fencing_token: int = 0
    batch_id: str | None = None
    updated_at: str | None = None
    lease: AiBatchLease | None = None
    last_applied_run_id: str | None = None
    last_applied_at: str | None = None
    last_applied_batch_id: str | None = None
    last_applied_identity_count: int = 0
    last_applied_identity_digest: str = _EMPTY_IDENTITY_DIGEST
    custom_id_secret: str = field(default_factory=lambda: secrets.token_hex(32))
    audit_trail: tuple[AiBatchAuditEntry, ...] = ()
    schema_version: int = 1

    @property
    def epoch(self) -> int:
        """Compatibility name for the fencing token used by lease holders."""
        return self.fencing_token


_RECORD_FIELDS = frozenset(
    {
        "sync_name",
        "run_id",
        "config_fingerprint",
        "state",
        "created_at",
        "expires_at",
        "custom_id_manifest",
        "fencing_token",
        "batch_id",
        "updated_at",
        "lease",
        "last_applied_run_id",
        "last_applied_at",
        "last_applied_batch_id",
        "last_applied_identity_count",
        "last_applied_identity_digest",
        "custom_id_secret",
        "audit_trail",
        "schema_version",
    }
)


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
        fencing_token: int,
        now: datetime | None = None,
    ) -> AiBatchRecord: ...

    def renew(
        self,
        sync_name: str,
        *,
        owner: str,
        lease_seconds: float,
        config_fingerprint: str,
        fencing_token: int,
        now: datetime | None = None,
    ) -> AiBatchRecord: ...

    def update(
        self,
        sync_name: str,
        *,
        to_state: BatchState,
        owner: str,
        config_fingerprint: str,
        fencing_token: int,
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
        fencing_token: int,
        batch_id: str | None = None,
        now: datetime | None = None,
    ) -> AiBatchRecord: ...

    def reconcile_submission_unknown(
        self,
        sync_name: str,
        *,
        resolution: Literal["accepted", "never_submitted"],
        actor: str,
        reason: str,
        config_fingerprint: str,
        fencing_token: int,
        provider_batch_id: str | None = None,
        now: datetime | None = None,
        lease_owner: str | None = None,
    ) -> AiBatchRecord: ...

    def cleanup(
        self,
        sync_name: str,
        *,
        config_fingerprint: str,
        fencing_token: int,
        provider_batch_terminal: bool = False,
    ) -> AiBatchRecord: ...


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


def _validate_json_value(value: Any, *, field: str) -> JsonValue:
    """Validate and normalize one strict JSON value.

    ``json.dumps`` accepts Python tuples and several other container-like
    objects.  The sidecar deliberately accepts only the JSON data model so a
    cursor cannot bypass the same recursive validation as a row snapshot.
    """

    active: set[int] = set()

    def visit(candidate: Any, path: str) -> JsonValue:
        # ``active`` holds the open containers, so its size is the nesting depth.
        if len(active) > _MAX_JSON_DEPTH:
            raise AiBatchCorruptError(
                f"batch sidecar field '{field}' is nested deeper than {_MAX_JSON_DEPTH} levels"
            )
        candidate_type = type(candidate)
        if candidate is None:
            return None
        if candidate_type is bool:
            return bool(candidate)
        if candidate_type is int:
            return int(candidate)
        if candidate_type is str:
            return str(candidate)
        if candidate_type is float:
            if not math.isfinite(candidate):
                raise AiBatchCorruptError(f"batch sidecar field '{path}' is not JSON-safe")
            return float(candidate)
        if candidate_type is list:
            marker = id(candidate)
            if marker in active:
                raise AiBatchCorruptError(f"batch sidecar field '{path}' is cyclic")
            active.add(marker)
            try:
                return [visit(child, f"{path}[{index}]") for index, child in enumerate(candidate)]
            finally:
                active.remove(marker)
        if candidate_type is dict:
            marker = id(candidate)
            if marker in active:
                raise AiBatchCorruptError(f"batch sidecar field '{path}' is cyclic")
            active.add(marker)
            try:
                normalized: dict[str, JsonValue] = {}
                for key, child in candidate.items():
                    if type(key) is not str:
                        raise AiBatchCorruptError(
                            f"batch sidecar field '{path}' has a non-string object key"
                        )
                    normalized[key] = visit(child, f"{path}.{key}")
                return normalized
            finally:
                active.remove(marker)
        raise AiBatchCorruptError(
            f"batch sidecar field '{path}' contains unsupported value type "
            f"{candidate_type.__name__}"
        )

    return visit(value, field)


def _validate_cursor(value: Any, *, field: str = "cursor") -> CursorValue:
    if value is None:
        return None
    value_type = type(value)
    if value_type is str:
        if len(value) > _MAX_CURSOR_STRING_LENGTH:
            raise AiBatchCorruptError(
                f"batch sidecar field '{field}' exceeds the "
                f"{_MAX_CURSOR_STRING_LENGTH}-character cursor limit"
            )
        return str(value)
    if value_type is int:
        return int(value)
    if value_type is float and math.isfinite(value):
        return float(value)
    raise AiBatchCorruptError(
        f"batch sidecar field '{field}' must be null, a bounded string, integer, or finite float"
    )


def _identity_summary(identity_hashes: list[str] | tuple[str, ...]) -> tuple[int, str]:
    canonical = "\n".join(sorted(identity_hashes)).encode("utf-8")
    return len(identity_hashes), "sha256:" + hashlib.sha256(canonical).hexdigest()


def _bounded_audit_trail(entries: tuple[AiBatchAuditEntry, ...]) -> tuple[AiBatchAuditEntry, ...]:
    return entries[-_MAX_AUDIT_ENTRIES:]


def _operator_reference(value: str, field: str) -> str:
    if (
        not isinstance(value, str)
        or not value.strip()
        or len(value) > _MAX_OPERATOR_REFERENCE_LENGTH
    ):
        raise AiBatchInvalidTransitionError(
            f"{field} must be a non-empty reference of at most "
            f"{_MAX_OPERATOR_REFERENCE_LENGTH} characters"
        )
    return value


def _provider_batch_id(value: str, field: str = "provider_batch_id") -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > _MAX_BATCH_ID_LENGTH:
        raise AiBatchInvalidTransitionError(
            f"{field} must be a non-empty provider batch ID of at most "
            f"{_MAX_BATCH_ID_LENGTH} characters"
        )
    return value


def _validate_manifest_entry(entry: AiBatchManifestEntry) -> AiBatchManifestEntry:
    if set(vars(entry)) != _MANIFEST_ENTRY_FIELDS:
        raise AiBatchCorruptError("batch manifest entry contains unsupported or missing fields")
    if not isinstance(entry.custom_id, str) or not _CUSTOM_ID.fullmatch(entry.custom_id):
        raise AiBatchCorruptError("batch custom_id is invalid")
    if not isinstance(entry.post_mask_row, dict):
        raise AiBatchCorruptError("batch post_mask_row must be an object")
    if not isinstance(entry.identity_hash, str) or not _IDENTITY_HASH.fullmatch(
        entry.identity_hash
    ):
        raise AiBatchCorruptError("batch identity_hash is invalid")
    if (
        not isinstance(entry.batch_ordinal, int)
        or isinstance(entry.batch_ordinal, bool)
        or entry.batch_ordinal < 0
    ):
        raise AiBatchCorruptError("batch ordinal is invalid")
    identity_values = [entry.identity_hash.removeprefix("sha256:")]

    def collect_strings(value: Any) -> None:
        if isinstance(value, dict):
            for child in value.values():
                collect_strings(child)
        elif isinstance(value, (list, tuple, set, frozenset)):
            for child in value:
                collect_strings(child)
        elif isinstance(value, str):
            identity_values.append(value)

    row = _validate_json_value(entry.post_mask_row, field="post_mask_row")
    if not isinstance(row, dict):
        raise AiBatchCorruptError("batch post_mask_row must be an object")
    collect_strings(row)
    for identity in identity_values:
        if identity and identity in entry.custom_id:
            raise AiBatchCorruptError("batch custom_id contains the row identity")
        if len(identity) >= _IDENTITY_FRAGMENT_LENGTH and any(
            identity[offset : offset + _IDENTITY_FRAGMENT_LENGTH] in entry.custom_id
            for offset in range(len(identity) - _IDENTITY_FRAGMENT_LENGTH + 1)
        ):
            raise AiBatchCorruptError("batch custom_id contains a row identity fragment")
    cursor = _validate_cursor(entry.cursor)
    return AiBatchManifestEntry(
        entry.custom_id, row, cursor, entry.identity_hash, entry.batch_ordinal
    )


def _validate_record(record: AiBatchRecord) -> AiBatchRecord:
    if set(vars(record)) != _RECORD_FIELDS:
        raise AiBatchCorruptError("batch record contains unsupported or missing fields")
    if type(record.schema_version) is not int or record.schema_version != 1:
        raise AiBatchCorruptError(
            "unsupported AI batch sidecar schema_version; expected 1 and "
            "no migrations are available"
        )
    if (
        not isinstance(record.sync_name, str)
        or not isinstance(record.run_id, str)
        or not isinstance(record.config_fingerprint, str)
        or not record.sync_name
        or not record.run_id
        or not record.config_fingerprint
    ):
        raise AiBatchCorruptError("batch identity or config fingerprint is missing")
    if not isinstance(record.state, str) or record.state not in _BATCH_STATES:
        raise AiBatchCorruptError("batch state is invalid")
    if not isinstance(record.fencing_token, int) or isinstance(record.fencing_token, bool):
        raise AiBatchCorruptError("batch fencing_token is invalid")
    if record.fencing_token < 0:
        raise AiBatchCorruptError("batch fencing_token cannot be negative")
    if not isinstance(record.custom_id_secret, str) or not record.custom_id_secret:
        raise AiBatchCorruptError("batch custom_id_secret is invalid")
    for value in (record.last_applied_run_id, record.last_applied_batch_id):
        if value is not None and (not isinstance(value, str) or not value):
            raise AiBatchCorruptError("batch applied audit is invalid")
    if record.last_applied_at is not None:
        _parse_timestamp(record.last_applied_at, "last_applied_at")
    if (
        not isinstance(record.last_applied_identity_count, int)
        or isinstance(record.last_applied_identity_count, bool)
        or record.last_applied_identity_count < 0
    ):
        raise AiBatchCorruptError("batch applied identity audit is invalid")
    if not isinstance(record.last_applied_identity_digest, str) or not re.fullmatch(
        r"sha256:[a-f0-9]{64}", record.last_applied_identity_digest
    ):
        raise AiBatchCorruptError("batch applied identity audit is invalid")
    if not isinstance(record.audit_trail, (tuple, list)):
        raise AiBatchCorruptError("batch audit trail is invalid")
    if len(record.audit_trail) > _MAX_AUDIT_ENTRIES:
        raise AiBatchCorruptError(f"batch audit trail exceeds the {_MAX_AUDIT_ENTRIES}-entry limit")
    audit_trail: list[AiBatchAuditEntry] = []
    for audit_entry in record.audit_trail:
        if (
            not isinstance(audit_entry, AiBatchAuditEntry)
            or audit_entry.state not in _BATCH_STATES
            or not isinstance(audit_entry.event, str)
            or audit_entry.event not in {"terminal", "cleanup", "reconciliation"}
            or not isinstance(audit_entry.generation, int)
            or isinstance(audit_entry.generation, bool)
            or not isinstance(audit_entry.run_id, str)
        ):
            raise AiBatchCorruptError("batch audit trail entry is invalid")
        if set(vars(audit_entry)) != _AUDIT_ENTRY_FIELDS:
            raise AiBatchCorruptError("batch audit trail entry contains unsupported fields")
        if audit_entry.generation < 0 or not audit_entry.run_id:
            raise AiBatchCorruptError("batch audit trail entry is invalid")
        if audit_entry.event in {"terminal", "cleanup"} and audit_entry.state not in {
            "applied",
            "ended",
            "expired",
        }:
            raise AiBatchCorruptError("batch audit trail entry is invalid")
        if audit_entry.event == "reconciliation" and audit_entry.state not in {
            "accepted",
            "expired",
        }:
            raise AiBatchCorruptError("batch reconciliation audit entry is invalid")
        _parse_timestamp(audit_entry.created_at, "audit_trail.created_at")
        _parse_timestamp(audit_entry.expires_at, "audit_trail.expires_at")
        if audit_entry.updated_at is not None:
            _parse_timestamp(audit_entry.updated_at, "audit_trail.updated_at")
        if audit_entry.batch_id is not None and (
            not isinstance(audit_entry.batch_id, str)
            or not audit_entry.batch_id.strip()
            or len(audit_entry.batch_id) > _MAX_BATCH_ID_LENGTH
        ):
            raise AiBatchCorruptError("batch audit trail entry is invalid")
        for value in (audit_entry.last_applied_run_id, audit_entry.last_applied_batch_id):
            if value is not None and (not isinstance(value, str) or not value):
                raise AiBatchCorruptError("batch audit trail entry is invalid")
        if audit_entry.last_applied_at is not None:
            _parse_timestamp(audit_entry.last_applied_at, "audit_trail.last_applied_at")
        if audit_entry.event_at is not None:
            _parse_timestamp(audit_entry.event_at, "audit_trail.event_at")
        if audit_entry.event == "cleanup" and audit_entry.event_at is None:
            raise AiBatchCorruptError("batch audit trail cleanup event is invalid")
        if (
            not isinstance(audit_entry.last_applied_identity_count, int)
            or isinstance(audit_entry.last_applied_identity_count, bool)
            or audit_entry.last_applied_identity_count < 0
            or not isinstance(audit_entry.last_applied_identity_digest, str)
            or re.fullmatch(r"sha256:[a-f0-9]{64}", audit_entry.last_applied_identity_digest)
            is None
        ):
            raise AiBatchCorruptError("batch audit trail entry is invalid")
        for value, reference_field in (
            (audit_entry.actor, "actor"),
            (audit_entry.reason, "reason"),
        ):
            if value is not None:
                try:
                    _operator_reference(value, reference_field)
                except AiBatchInvalidTransitionError as exc:
                    raise AiBatchCorruptError("batch audit trail entry is invalid") from exc
        if audit_entry.event == "reconciliation" and (
            audit_entry.actor is None or audit_entry.reason is None or audit_entry.event_at is None
        ):
            raise AiBatchCorruptError("batch reconciliation audit entry is invalid")
        audit_trail.append(
            AiBatchAuditEntry(
                generation=audit_entry.generation,
                run_id=audit_entry.run_id,
                state=audit_entry.state,
                created_at=_timestamp(
                    _parse_timestamp(audit_entry.created_at, "audit_trail.created_at")
                ),
                expires_at=_timestamp(
                    _parse_timestamp(audit_entry.expires_at, "audit_trail.expires_at")
                ),
                updated_at=(
                    _timestamp(_parse_timestamp(audit_entry.updated_at, "audit_trail.updated_at"))
                    if audit_entry.updated_at is not None
                    else None
                ),
                batch_id=audit_entry.batch_id,
                last_applied_run_id=audit_entry.last_applied_run_id,
                last_applied_at=(
                    _timestamp(
                        _parse_timestamp(audit_entry.last_applied_at, "audit_trail.last_applied_at")
                    )
                    if audit_entry.last_applied_at is not None
                    else None
                ),
                last_applied_batch_id=audit_entry.last_applied_batch_id,
                last_applied_identity_count=audit_entry.last_applied_identity_count,
                last_applied_identity_digest=audit_entry.last_applied_identity_digest,
                event=audit_entry.event,
                event_at=(
                    _timestamp(_parse_timestamp(audit_entry.event_at, "audit_trail.event_at"))
                    if audit_entry.event_at is not None
                    else None
                ),
                actor=audit_entry.actor,
                reason=audit_entry.reason,
            )
        )
    created = _parse_timestamp(record.created_at, "created_at")
    expires = _parse_timestamp(record.expires_at, "expires_at")
    if expires < created:
        raise AiBatchCorruptError("batch expiry precedes creation")
    if not isinstance(record.custom_id_manifest, dict):
        raise AiBatchCorruptError("batch custom_id_manifest is invalid")
    manifest: dict[str, AiBatchManifestEntry] = {}
    for custom_id, entry in record.custom_id_manifest.items():
        if not isinstance(entry, AiBatchManifestEntry):
            raise AiBatchCorruptError("batch manifest entry is invalid")
        if custom_id != entry.custom_id:
            raise AiBatchCorruptError("batch custom_id manifest key does not match entry")
        validated_entry = _validate_manifest_entry(entry)
        expected_custom_id = make_custom_id(
            record.run_id, validated_entry.batch_ordinal, record.custom_id_secret
        )
        if not hmac.compare_digest(validated_entry.custom_id, expected_custom_id):
            raise AiBatchCorruptError("batch custom_id does not match the record secret")
        manifest[custom_id] = validated_entry
    if record.batch_id is not None and (
        not isinstance(record.batch_id, str)
        or not record.batch_id.strip()
        or len(record.batch_id) > _MAX_BATCH_ID_LENGTH
    ):
        raise AiBatchCorruptError("batch_id is invalid")
    if record.state == "accepted" or record.state in {"in_progress", "ended", "applied"}:
        if not record.batch_id or not isinstance(record.batch_id, str):
            raise AiBatchCorruptError("accepted batch is missing batch_id")
    if record.state in {"prepared", "submitting", "submission_unknown"} and record.batch_id:
        raise AiBatchCorruptError("unaccepted batch contains batch_id")
    if record.lease is not None:
        if set(vars(record.lease)) != _LEASE_FIELDS:
            raise AiBatchCorruptError("batch lease contains unsupported or missing fields")
        lease_match = _LEASE_OWNER.fullmatch(record.lease.owner)
        if lease_match is None:
            raise AiBatchCorruptError("batch lease owner is invalid")
        if int(lease_match["epoch"]) != record.fencing_token:
            raise AiBatchCorruptError("batch lease owner epoch is invalid")
        _parse_timestamp(record.lease.expires_at, "lease.expires_at")
    return AiBatchRecord(
        sync_name=record.sync_name,
        run_id=record.run_id,
        config_fingerprint=record.config_fingerprint,
        state=record.state,
        created_at=_timestamp(created),
        expires_at=_timestamp(expires),
        custom_id_manifest=manifest,
        custom_id_secret=record.custom_id_secret,
        fencing_token=record.fencing_token,
        batch_id=record.batch_id,
        updated_at=(
            _timestamp(_parse_timestamp(record.updated_at, "updated_at"))
            if record.updated_at is not None
            else None
        ),
        lease=record.lease,
        last_applied_run_id=record.last_applied_run_id,
        last_applied_at=(
            _timestamp(_parse_timestamp(record.last_applied_at, "last_applied_at"))
            if record.last_applied_at is not None
            else None
        ),
        last_applied_batch_id=record.last_applied_batch_id,
        last_applied_identity_count=record.last_applied_identity_count,
        last_applied_identity_digest=record.last_applied_identity_digest,
        audit_trail=tuple(audit_trail),
        schema_version=record.schema_version,
    )


def _record_to_json(record: AiBatchRecord) -> dict[str, Any]:
    record = _validate_record(record)
    return {
        "schema_version": record.schema_version,
        "sync_name": record.sync_name,
        "run_id": record.run_id,
        "config_fingerprint": record.config_fingerprint,
        "state": record.state,
        "created_at": record.created_at,
        "expires_at": record.expires_at,
        "fencing_token": record.fencing_token,
        "custom_id_secret": record.custom_id_secret,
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
                "batch_ordinal": entry.batch_ordinal,
            }
            for custom_id, entry in record.custom_id_manifest.items()
        },
        "last_applied_run_id": record.last_applied_run_id,
        "last_applied_at": record.last_applied_at,
        "last_applied_batch_id": record.last_applied_batch_id,
        "last_applied_identity_count": record.last_applied_identity_count,
        "last_applied_identity_digest": record.last_applied_identity_digest,
        "audit_trail": [
            {
                "generation": entry.generation,
                "run_id": entry.run_id,
                "state": entry.state,
                "created_at": entry.created_at,
                "expires_at": entry.expires_at,
                "updated_at": entry.updated_at,
                "batch_id": entry.batch_id,
                "last_applied_run_id": entry.last_applied_run_id,
                "last_applied_at": entry.last_applied_at,
                "last_applied_batch_id": entry.last_applied_batch_id,
                "last_applied_identity_count": entry.last_applied_identity_count,
                "last_applied_identity_digest": entry.last_applied_identity_digest,
                "event": entry.event,
                "event_at": entry.event_at,
                "actor": entry.actor,
                "reason": entry.reason,
            }
            for entry in record.audit_trail
        ],
    }


def _record_from_json(value: Any) -> AiBatchRecord:
    if not isinstance(value, dict):
        raise AiBatchCorruptError("batch sidecar root is not an object")
    if "schema_version" not in value:
        raise AiBatchCorruptError(
            "AI batch sidecar is missing schema_version; expected 1 and no migrations are available"
        )
    if type(value["schema_version"]) is not int or value["schema_version"] != 1:
        raise AiBatchCorruptError(
            "unsupported AI batch sidecar schema_version; expected 1 and "
            "no migrations are available"
        )
    allowed = {
        "schema_version",
        "sync_name",
        "run_id",
        "config_fingerprint",
        "state",
        "created_at",
        "expires_at",
        "fencing_token",
        "custom_id_secret",
        "updated_at",
        "batch_id",
        "lease",
        "custom_id_manifest",
        "last_applied_run_id",
        "last_applied_at",
        "last_applied_batch_id",
        "last_applied_identity_count",
        "last_applied_identity_digest",
        "audit_trail",
    }
    if set(value) != allowed:
        raise AiBatchCorruptError("batch sidecar contains unsupported or missing fields")
    raw_manifest = value["custom_id_manifest"]
    if not isinstance(raw_manifest, dict):
        raise AiBatchCorruptError("batch custom_id_manifest is invalid")
    manifest: dict[str, AiBatchManifestEntry] = {}
    for custom_id, raw_entry in raw_manifest.items():
        if not isinstance(raw_entry, dict) or set(raw_entry) != _MANIFEST_ENTRY_FIELDS:
            raise AiBatchCorruptError("batch manifest entry is invalid")
        if not isinstance(custom_id, str):
            raise AiBatchCorruptError("batch custom_id manifest key is invalid")
        manifest[custom_id] = AiBatchManifestEntry(
            custom_id=raw_entry["custom_id"],
            post_mask_row=raw_entry["post_mask_row"],
            cursor=raw_entry["cursor"],
            identity_hash=raw_entry["identity_hash"],
            batch_ordinal=raw_entry["batch_ordinal"],
        )
    raw_audit_trail = value["audit_trail"]
    if not isinstance(raw_audit_trail, list):
        raise AiBatchCorruptError("batch audit trail is invalid")
    audit_trail: list[AiBatchAuditEntry] = []
    for raw_entry in raw_audit_trail:
        if not isinstance(raw_entry, dict) or set(raw_entry) != _AUDIT_ENTRY_FIELDS:
            raise AiBatchCorruptError("batch audit trail entry is invalid")
        audit_trail.append(
            AiBatchAuditEntry(
                generation=raw_entry["generation"],
                run_id=raw_entry["run_id"],
                state=raw_entry["state"],
                created_at=raw_entry["created_at"],
                expires_at=raw_entry["expires_at"],
                updated_at=raw_entry["updated_at"],
                batch_id=raw_entry["batch_id"],
                last_applied_run_id=raw_entry["last_applied_run_id"],
                last_applied_at=raw_entry["last_applied_at"],
                last_applied_batch_id=raw_entry["last_applied_batch_id"],
                last_applied_identity_count=raw_entry["last_applied_identity_count"],
                last_applied_identity_digest=raw_entry["last_applied_identity_digest"],
                event=raw_entry["event"],
                event_at=raw_entry["event_at"],
                actor=raw_entry["actor"],
                reason=raw_entry["reason"],
            )
        )
    raw_lease = value["lease"]
    lease = None
    if raw_lease is not None:
        if not isinstance(raw_lease, dict) or set(raw_lease) != {"owner", "expires_at"}:
            raise AiBatchCorruptError("batch lease is invalid")
        lease = AiBatchLease(raw_lease["owner"], raw_lease["expires_at"])
    return _validate_record(
        AiBatchRecord(
            schema_version=value["schema_version"],
            sync_name=value["sync_name"],
            run_id=value["run_id"],
            config_fingerprint=value["config_fingerprint"],
            state=value["state"],
            created_at=value["created_at"],
            expires_at=value["expires_at"],
            custom_id_manifest=manifest,
            fencing_token=value["fencing_token"],
            custom_id_secret=value["custom_id_secret"],
            batch_id=value["batch_id"],
            updated_at=value["updated_at"],
            lease=lease,
            last_applied_run_id=value["last_applied_run_id"],
            last_applied_at=value["last_applied_at"],
            last_applied_batch_id=value["last_applied_batch_id"],
            last_applied_identity_count=value["last_applied_identity_count"],
            last_applied_identity_digest=value["last_applied_identity_digest"],
            audit_trail=tuple(audit_trail),
        )
    )


def _assert_fingerprint(record: AiBatchRecord, fingerprint: str | None) -> None:
    if fingerprint is not None and record.config_fingerprint != fingerprint:
        raise AiBatchFingerprintMismatchError(
            f"batch record for '{record.sync_name}' has a different config fingerprint"
        )


def _assert_fencing_token(record: AiBatchRecord, fencing_token: int) -> None:
    if (
        not isinstance(fencing_token, int)
        or isinstance(fencing_token, bool)
        or fencing_token != record.fencing_token
    ):
        raise AiBatchLeaseError("batch fencing token is stale")


def _make_lease_owner(owner: str, fencing_token: int) -> str:
    return f"{owner}|epoch={fencing_token}|token={uuid.uuid4().hex}"


def _replace_record(
    record: AiBatchRecord,
    *,
    state: BatchState | None = None,
    batch_id: str | None = None,
    lease: AiBatchLease | None = None,
    now: datetime,
    expires_at: str | None = None,
    manifest: dict[str, AiBatchManifestEntry] | None = None,
    fencing_token: int | None = None,
    last_applied_run_id: str | None = None,
    last_applied_at: str | None = None,
    last_applied_batch_id: str | None = None,
    last_applied_identity_count: int | None = None,
    last_applied_identity_digest: str | None = None,
    audit_trail: tuple[AiBatchAuditEntry, ...] | None = None,
    update_timestamp: bool = True,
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
        expires_at=record.expires_at if expires_at is None else expires_at,
        custom_id_manifest=manifest if manifest is not None else record.custom_id_manifest,
        custom_id_secret=record.custom_id_secret,
        fencing_token=record.fencing_token if fencing_token is None else fencing_token,
        batch_id=next_batch_id,
        updated_at=_timestamp(now) if update_timestamp else record.updated_at,
        lease=lease,
        last_applied_run_id=(
            record.last_applied_run_id if last_applied_run_id is None else last_applied_run_id
        ),
        last_applied_at=record.last_applied_at if last_applied_at is None else last_applied_at,
        last_applied_batch_id=(
            record.last_applied_batch_id if last_applied_batch_id is None else last_applied_batch_id
        ),
        last_applied_identity_count=(
            record.last_applied_identity_count
            if last_applied_identity_count is None
            else last_applied_identity_count
        ),
        last_applied_identity_digest=(
            record.last_applied_identity_digest
            if last_applied_identity_digest is None
            else last_applied_identity_digest
        ),
        audit_trail=record.audit_trail if audit_trail is None else audit_trail,
        schema_version=record.schema_version,
    )


def _audit_entry(record: AiBatchRecord) -> AiBatchAuditEntry:
    state: Literal["applied", "expired"]
    if record.state == "applied":
        state = "applied"
    elif record.state == "expired":
        state = "expired"
    else:
        raise AiBatchInvalidTransitionError("only an applied or expired batch can be recycled")
    return AiBatchAuditEntry(
        generation=record.fencing_token,
        run_id=record.run_id,
        state=state,
        created_at=record.created_at,
        expires_at=record.expires_at,
        updated_at=record.updated_at,
        batch_id=record.batch_id,
        last_applied_run_id=record.last_applied_run_id,
        last_applied_at=record.last_applied_at,
        last_applied_batch_id=record.last_applied_batch_id,
        last_applied_identity_count=record.last_applied_identity_count,
        last_applied_identity_digest=record.last_applied_identity_digest,
    )


def _cleanup_audit_entry(
    record: AiBatchRecord, timestamp: datetime, *, reason: str | None = None
) -> AiBatchAuditEntry:
    """Record scrubbing without changing the terminal generation snapshot."""
    state: Literal["applied", "expired", "ended"]
    if record.state == "applied":
        state = "applied"
    elif record.state == "expired":
        state = "expired"
    elif record.state == "ended":
        state = "ended"
    else:
        raise AiBatchInvalidTransitionError(
            "only an applied, ended, or expired batch can be cleaned up"
        )
    return AiBatchAuditEntry(
        generation=record.fencing_token,
        run_id=record.run_id,
        state=state,
        created_at=record.created_at,
        expires_at=record.expires_at,
        updated_at=record.updated_at,
        batch_id=record.batch_id,
        last_applied_run_id=record.last_applied_run_id,
        last_applied_at=record.last_applied_at,
        last_applied_batch_id=record.last_applied_batch_id,
        last_applied_identity_count=record.last_applied_identity_count,
        last_applied_identity_digest=record.last_applied_identity_digest,
        event="cleanup",
        event_at=_timestamp(timestamp),
        reason=reason,
    )


def _reconciliation_audit_entry(
    record: AiBatchRecord,
    *,
    resolution: Literal["accepted", "never_submitted"],
    actor: str,
    reason: str,
    batch_id: str | None,
    timestamp: datetime,
    expires_at: str | None = None,
) -> AiBatchAuditEntry:
    return AiBatchAuditEntry(
        generation=record.fencing_token,
        run_id=record.run_id,
        state="accepted" if resolution == "accepted" else "expired",
        created_at=record.created_at,
        expires_at=record.expires_at if expires_at is None else expires_at,
        updated_at=_timestamp(timestamp),
        batch_id=batch_id,
        last_applied_run_id=record.last_applied_run_id,
        last_applied_at=record.last_applied_at,
        last_applied_batch_id=record.last_applied_batch_id,
        last_applied_identity_count=record.last_applied_identity_count,
        last_applied_identity_digest=record.last_applied_identity_digest,
        event="reconciliation",
        event_at=_timestamp(timestamp),
        actor=actor,
        reason=reason,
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

    def _now(self, now: datetime | None = None) -> datetime:
        clock = getattr(self, "_clock", lambda: datetime.now(timezone.utc))
        return _utc_now(now if now is not None else clock())

    def get(self, sync_name: str, *, config_fingerprint: str | None = None) -> AiBatchRecord | None:
        record = self._get_loaded(sync_name)
        if record is not None:
            if record.sync_name != sync_name:
                raise AiBatchCorruptError("batch sidecar sync name does not match its path")
            _assert_fingerprint(record, config_fingerprint)
        return record

    def create_prepared(self, record: AiBatchRecord) -> AiBatchRecord:
        record = _validate_record(record)
        if record.state != "prepared" or record.batch_id is not None or record.lease is not None:
            raise AiBatchInvalidTransitionError("new batch records must start in prepared state")

        def create(current: AiBatchRecord | None) -> tuple[AiBatchRecord, AiBatchRecord]:
            if current is not None and current.state == "prepared":
                # A prepared record has never reached the provider. Replace it
                # atomically so a process crash between create_prepared() and
                # submission cannot strand every later run behind stale rows.
                # An unexpired lease still belongs to a live worker and must
                # not be overwritten.
                if (
                    current.lease is not None
                    and _parse_timestamp(current.lease.expires_at, "lease.expires_at") > self._now()
                ):
                    raise AiBatchLeaseError(
                        "prepared batch recovery record is actively claimed by another process"
                    )
                reusable = _replace_record(
                    record,
                    now=self._now(),
                    fencing_token=current.fencing_token + 1,
                    last_applied_run_id=current.last_applied_run_id,
                    last_applied_at=current.last_applied_at,
                    last_applied_batch_id=current.last_applied_batch_id,
                    last_applied_identity_count=current.last_applied_identity_count,
                    last_applied_identity_digest=current.last_applied_identity_digest,
                    audit_trail=current.audit_trail,
                )
                return reusable, reusable
            if current is not None and current.state not in {"applied", "expired"}:
                raise AiBatchAlreadyExistsError(
                    f"sync '{record.sync_name}' already has a batch recovery record"
                )
            if (
                current is not None
                and current.state == "expired"
                and current.batch_id is not None
                and not any(
                    entry.event == "cleanup"
                    and entry.reason == "provider_batch_terminal=True"
                    and entry.generation == current.fencing_token
                    for entry in current.audit_trail
                )
            ):
                raise AiBatchInvalidTransitionError(
                    "expired batch has provider batch_id; confirm that provider batch is "
                    "terminal, then call cleanup(provider_batch_terminal=True)"
                )
            if current is not None and current.state == "expired" and current.custom_id_manifest:
                raise AiBatchInvalidTransitionError(
                    "expired batch recovery records require explicit cleanup"
                )
            if current is None:
                return record, record
            reusable = _replace_record(
                record,
                now=self._now(),
                fencing_token=current.fencing_token + 1,
                last_applied_run_id=current.last_applied_run_id,
                last_applied_at=current.last_applied_at,
                last_applied_batch_id=current.last_applied_batch_id,
                last_applied_identity_count=current.last_applied_identity_count,
                last_applied_identity_digest=current.last_applied_identity_digest,
                audit_trail=_bounded_audit_trail(current.audit_trail + (_audit_entry(current),)),
            )
            return reusable, reusable

        return self._atomic_update(record.sync_name, create)

    def claim(
        self,
        sync_name: str,
        *,
        owner: str,
        lease_seconds: float,
        config_fingerprint: str,
        fencing_token: int,
        now: datetime | None = None,
    ) -> AiBatchRecord:
        """Claim a record for one worker.

        The caller must persist a ``submitting`` transition before making the
        provider create request. This claim only grants the lease; it is not
        permission to submit directly from ``prepared``.
        """
        if (
            not isinstance(owner, str)
            or not owner
            or not math.isfinite(lease_seconds)
            or lease_seconds <= 0
        ):
            raise AiBatchLeaseError("batch lease owner and positive duration are required")
        timestamp = self._now(now)

        def claim_record(current: AiBatchRecord | None) -> tuple[AiBatchRecord, AiBatchRecord]:
            if current is None:
                raise AiBatchNotFoundError(f"no batch recovery record for '{sync_name}'")
            _assert_fingerprint(current, config_fingerprint)
            _assert_fencing_token(current, fencing_token)
            if current.state in {"submission_unknown", "applied", "expired"}:
                raise AiBatchInvalidTransitionError(
                    f"batch state '{current.state}' is blocked or terminal and cannot be claimed"
                )
            if current.lease is not None:
                lease_expires = _parse_timestamp(current.lease.expires_at, "lease.expires_at")
                lease_expired = lease_expires <= timestamp
            else:
                lease_expired = True
            record_expired = _parse_timestamp(current.expires_at, "expires_at") <= timestamp
            if current.state == "submitting" and (lease_expired or record_expired):
                unknown = _replace_record(
                    current, state="submission_unknown", now=timestamp, lease=None
                )
                return unknown, unknown
            if record_expired:
                expired = _replace_record(current, state="expired", now=timestamp, lease=None)
                return expired, expired
            if current.lease is not None and not lease_expired:
                raise AiBatchLeaseError(
                    "batch recovery record is actively claimed by another process"
                )
            next_fencing_token = current.fencing_token + 1
            updated = _replace_record(
                current,
                now=timestamp,
                fencing_token=next_fencing_token,
                lease=AiBatchLease(
                    _make_lease_owner(owner, next_fencing_token),
                    _timestamp(timestamp + timedelta(seconds=lease_seconds)),
                ),
            )
            return updated, updated

        claimed = self._atomic_update(sync_name, claim_record)
        if claimed.state == "expired":
            raise AiBatchInvalidTransitionError(
                "batch recovery record has expired and requires explicit cleanup"
            )
        if claimed.state == "submission_unknown":
            raise AiBatchInvalidTransitionError(
                "expired submitting lease moved the batch to submission_unknown"
            )
        return claimed

    def renew(
        self,
        sync_name: str,
        *,
        owner: str,
        lease_seconds: float,
        config_fingerprint: str,
        fencing_token: int,
        now: datetime | None = None,
    ) -> AiBatchRecord:
        """Extend the current lease with an atomic fencing check.

        Renewal never changes the fencing token or lease owner.  A worker that
        misses its lease deadline, or loses a compare-and-swap race to a new
        claimant, therefore cannot revive the old generation.
        """
        if (
            not isinstance(owner, str)
            or not owner
            or not math.isfinite(lease_seconds)
            or lease_seconds <= 0
        ):
            raise AiBatchLeaseError("batch lease owner and positive duration are required")
        timestamp = self._now(now)

        def extend(current: AiBatchRecord | None) -> tuple[AiBatchRecord, AiBatchRecord]:
            if current is None:
                raise AiBatchNotFoundError(f"no batch recovery record for '{sync_name}'")
            _assert_fingerprint(current, config_fingerprint)
            _assert_fencing_token(current, fencing_token)
            if current.lease is None or current.lease.owner != owner:
                raise AiBatchLeaseError("batch renewal requires the current lease owner")
            lease_expired = (
                _parse_timestamp(current.lease.expires_at, "lease.expires_at") <= timestamp
            )
            record_expired = _parse_timestamp(current.expires_at, "expires_at") <= timestamp
            if lease_expired or record_expired:
                terminal_state: BatchState = (
                    "submission_unknown" if current.state == "submitting" else "expired"
                )
                lost = _replace_record(current, state=terminal_state, now=timestamp, lease=None)
                return lost, lost
            renewed = _replace_record(
                current,
                lease=AiBatchLease(
                    owner,
                    _timestamp(timestamp + timedelta(seconds=lease_seconds)),
                ),
                now=timestamp,
            )
            return renewed, renewed

        renewed = self._atomic_update(sync_name, extend)
        if renewed.lease is None:
            raise AiBatchLeaseError("batch lease expired before it could be renewed")
        return renewed

    def update(
        self,
        sync_name: str,
        *,
        to_state: BatchState,
        owner: str,
        config_fingerprint: str,
        fencing_token: int,
        batch_id: str | None = None,
        now: datetime | None = None,
    ) -> AiBatchRecord:
        timestamp = self._now(now)

        def move(current: AiBatchRecord | None) -> tuple[AiBatchRecord, AiBatchRecord]:
            if current is None:
                raise AiBatchNotFoundError(f"no batch recovery record for '{sync_name}'")
            _assert_fingerprint(current, config_fingerprint)
            _assert_fencing_token(current, fencing_token)
            if current.state == "expired":
                raise AiBatchInvalidTransitionError(
                    "batch recovery record has expired and requires explicit cleanup"
                )
            if (
                current.state != "submission_unknown"
                and _parse_timestamp(current.expires_at, "expires_at") <= timestamp
            ):
                # The provider may already hold a batch created while submitting.
                # Expiring it would allow recycling and a second paid submission.
                late = _replace_record(
                    current,
                    state="submission_unknown" if current.state == "submitting" else "expired",
                    now=timestamp,
                    lease=None,
                )
                return late, late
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
            if to_state == "applied":
                identity_hashes = tuple(
                    entry.identity_hash for entry in current.custom_id_manifest.values()
                )
                identity_count, identity_digest = _identity_summary(identity_hashes)
                updated = _replace_record(
                    current,
                    state=to_state,
                    batch_id=None,
                    lease=None,
                    now=timestamp,
                    manifest={},
                    last_applied_run_id=current.run_id,
                    last_applied_at=_timestamp(timestamp),
                    last_applied_batch_id=current.batch_id,
                    last_applied_identity_count=identity_count,
                    last_applied_identity_digest=identity_digest,
                )
            else:
                updated = _replace_record(
                    current,
                    state=to_state,
                    batch_id=batch_id if to_state == "accepted" else None,
                    lease=current.lease,
                    now=timestamp,
                    expires_at=(
                        _timestamp(timestamp + _PROVIDER_RESULT_RETENTION)
                        if to_state == "ended"
                        else None
                    ),
                )
            return updated, updated

        updated = self._atomic_update(sync_name, move)
        if updated.state == "expired":
            raise AiBatchInvalidTransitionError(
                "batch recovery record has expired and requires explicit cleanup"
            )
        if updated.state == "submission_unknown" and to_state != "submission_unknown":
            raise AiBatchInvalidTransitionError(
                "batch recovery record expired while submitting; it moved to "
                "submission_unknown and requires operator reconciliation"
            )
        return updated

    def transition(
        self,
        sync_name: str,
        *,
        to_state: BatchState,
        owner: str,
        config_fingerprint: str,
        fencing_token: int,
        batch_id: str | None = None,
        now: datetime | None = None,
    ) -> AiBatchRecord:
        return self.update(
            sync_name,
            to_state=to_state,
            owner=owner,
            config_fingerprint=config_fingerprint,
            fencing_token=fencing_token,
            batch_id=batch_id,
            now=now,
        )

    def reconcile_submission_unknown(
        self,
        sync_name: str,
        *,
        resolution: Literal["accepted", "never_submitted"],
        actor: str,
        reason: str,
        config_fingerprint: str,
        fencing_token: int,
        provider_batch_id: str | None = None,
        now: datetime | None = None,
        lease_owner: str | None = None,
    ) -> AiBatchRecord:
        """Apply one owner-recorded resolution to ``submission_unknown``.

        This is deliberately the only recovery path for an ambiguous create.
        The conditional object-store write and local advisory lock both run
        through ``_atomic_update``; the fencing token is the operator's CAS
        precondition and an active lease can only be reconciled by its holder.
        """

        if resolution not in {"accepted", "never_submitted"}:
            raise AiBatchInvalidTransitionError(
                "submission_unknown reconciliation requires accepted or never_submitted"
            )
        checked_actor = _operator_reference(actor, "actor")
        checked_reason = _operator_reference(reason, "reason")
        if resolution == "accepted":
            checked_batch_id = _provider_batch_id(provider_batch_id or "")
        elif provider_batch_id is not None:
            raise AiBatchInvalidTransitionError(
                "provider_batch_id is only valid when reconciliation confirms accepted"
            )
        else:
            checked_batch_id = None
        timestamp = self._now(now)

        def reconcile(current: AiBatchRecord | None) -> tuple[AiBatchRecord, AiBatchRecord]:
            if current is None:
                raise AiBatchNotFoundError(f"no batch recovery record for '{sync_name}'")
            _assert_fingerprint(current, config_fingerprint)
            _assert_fencing_token(current, fencing_token)
            if (
                current.lease is not None
                and _parse_timestamp(current.lease.expires_at, "lease.expires_at") > timestamp
                and current.lease.owner != lease_owner
            ):
                raise AiBatchLeaseError(
                    "batch recovery record is actively claimed by another process"
                )
            if current.state != "submission_unknown":
                raise AiBatchInvalidTransitionError(
                    "submission_unknown reconciliation is only valid for that state"
                )
            restored_expires_at: str | None = None
            if resolution == "accepted":
                original_duration = _parse_timestamp(
                    current.expires_at, "expires_at"
                ) - _parse_timestamp(current.created_at, "created_at")
                restored_expires_at = _timestamp(timestamp + original_duration)
            updated = _replace_record(
                current,
                state="accepted" if resolution == "accepted" else "expired",
                batch_id=checked_batch_id,
                lease=None,
                now=timestamp,
                expires_at=restored_expires_at,
                audit_trail=_bounded_audit_trail(
                    current.audit_trail
                    + (
                        _reconciliation_audit_entry(
                            current,
                            resolution=resolution,
                            actor=checked_actor,
                            reason=checked_reason,
                            batch_id=checked_batch_id,
                            timestamp=timestamp,
                            expires_at=restored_expires_at,
                        ),
                    )
                ),
            )
            return updated, updated

        return self._atomic_update(sync_name, reconcile)

    def cleanup(
        self,
        sync_name: str,
        *,
        config_fingerprint: str,
        fencing_token: int,
        provider_batch_terminal: bool = False,
    ) -> AiBatchRecord:
        """Scrub the recovery manifest after application or explicit discard.

        The object-store primitive intentionally has no unconditional delete;
        replacing an applied record with this minimal tombstone gives the same
        privacy guarantee without weakening its conditional-write contract. An
        ``ended`` record additionally requires an explicit confirmation that
        the provider batch is terminal before permanently abandoning rows. The
        expected fencing token and an inactive lease are checked in the same
        compare-and-swap as the scrub.
        """

        timestamp = self._now()

        def scrub(current: AiBatchRecord | None) -> tuple[AiBatchRecord, AiBatchRecord]:
            if current is None:
                raise AiBatchNotFoundError(f"no batch recovery record for '{sync_name}'")
            _assert_fingerprint(current, config_fingerprint)
            _assert_fencing_token(current, fencing_token)
            if (
                current.lease is not None
                and _parse_timestamp(current.lease.expires_at, "lease.expires_at") > timestamp
            ):
                raise AiBatchLeaseError(
                    "batch recovery record is actively claimed by another process"
                )
            if current.state not in {"applied", "ended", "expired"}:
                raise AiBatchInvalidTransitionError(
                    "only an applied, ended, or expired batch can be cleaned up"
                )
            if current.state == "ended" and not provider_batch_terminal:
                raise AiBatchInvalidTransitionError(
                    "ended batch cleanup requires confirmation that the provider batch is terminal"
                )
            if (
                current.state == "expired"
                and current.batch_id is not None
                and not provider_batch_terminal
            ):
                raise AiBatchInvalidTransitionError(
                    "expired batch has provider batch_id; confirm that provider batch is "
                    "terminal, then retry with provider_batch_terminal=True"
                )
            updated = _replace_record(
                current,
                state="expired" if current.state == "ended" else None,
                now=timestamp,
                manifest={},
                lease=None,
                audit_trail=_bounded_audit_trail(
                    current.audit_trail
                    + (
                        _cleanup_audit_entry(
                            current,
                            timestamp,
                            reason=(
                                "provider_batch_terminal=True"
                                if current.state in {"ended", "expired"}
                                and current.batch_id is not None
                                else None
                            ),
                        ),
                    )
                ),
                update_timestamp=False,
            )
            return updated, updated

        return self._atomic_update(sync_name, scrub)


class LocalAiBatchStore(_BatchStoreMixin):
    """Atomic batch records under ``.drt/state/ai-batch``."""

    def __init__(self, project_dir: Path = Path("."), *, clock: _Clock | None = None) -> None:
        self._directory = project_dir / ".drt" / "state" / "ai-batch"
        self._lock = threading.Lock()
        self._clock = clock or (lambda: datetime.now(timezone.utc))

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
                RecursionError,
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
                        RecursionError,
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
