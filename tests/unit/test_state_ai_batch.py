"""Tests for the fail-closed durable Anthropic batch sidecar."""

from __future__ import annotations

import hashlib
import json
import math
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest

from drt.state._objectstore import ObjectPreconditionError, ObjectStoreAiBatchStore
from drt.state.ai_batch import (
    _MAX_AUDIT_ENTRIES,
    _MAX_CURSOR_STRING_LENGTH,
    AiBatchAlreadyExistsError,
    AiBatchCorruptError,
    AiBatchFingerprintMismatchError,
    AiBatchInvalidTransitionError,
    AiBatchLease,
    AiBatchLeaseError,
    AiBatchManifestEntry,
    AiBatchNotFoundError,
    AiBatchRecord,
    BatchState,
    LocalAiBatchStore,
    make_custom_id,
)

_SECRET = "s" * 64


class _FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz: object = None) -> datetime:
        return datetime(2026, 12, 20, 0, 0, 1, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _frozen_store_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Records below use fixed dates, so the store's default clock must be fixed too."""
    monkeypatch.setattr("drt.state.ai_batch.datetime", _FrozenDatetime)
    monkeypatch.setattr("drt.state._objectstore.datetime", _FrozenDatetime)


def _custom_id(sync_run_id: str, batch_ordinal: int) -> str:
    return make_custom_id(sync_run_id, batch_ordinal, _SECRET)


class MemoryObjectClient:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.generations: dict[str, int] = {}

    def read_for_update(self, key: str) -> tuple[bytes | None, int]:
        return self.objects.get(key), self.generations.get(key, 0)

    def write_if(self, key: str, body: bytes, token: int) -> int:
        if token != self.generations.get(key, 0):
            raise ObjectPreconditionError("stale")
        self.generations[key] = token + 1
        self.objects[key] = body
        return token + 1

    def list_keys(self, prefix: str) -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))


@dataclass(frozen=True)
class _RecordWithUnknownField(AiBatchRecord):
    unknown: str = "must-not-be-serialized"


def _record(run_id: str = "run-1") -> AiBatchRecord:
    custom_id = _custom_id(run_id, 0)
    return AiBatchRecord(
        sync_name="enrich",
        run_id=run_id,
        config_fingerprint="fp-1",
        state="prepared",
        created_at="2026-12-20T00:00:00+00:00",
        expires_at="2026-12-23T00:00:00+00:00",
        custom_id_manifest={
            custom_id: AiBatchManifestEntry(
                custom_id=custom_id,
                post_mask_row={"customer_id": "a" * 64, "email": "[REDACTED]"},
                cursor="2026-12-20T00:00:00+00:00",
                identity_hash="sha256:" + "b" * 64,
            )
        },
        custom_id_secret=_SECRET,
    )


def _stores(tmp_path: Path):
    yield LocalAiBatchStore(tmp_path)
    yield ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team")


def _lease_owner(record: AiBatchRecord) -> str:
    assert record.lease is not None
    return record.lease.owner


def _to_submission_unknown(store) -> AiBatchRecord:
    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
    )
    submitting = store.transition(
        "enrich",
        to_state="submitting",
        owner=_lease_owner(claimed),
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
    )
    with pytest.raises(AiBatchInvalidTransitionError, match="submission_unknown"):
        store.claim(
            "enrich",
            owner="recovery",
            lease_seconds=60,
            config_fingerprint="fp-1",
            fencing_token=submitting.fencing_token,
            now=datetime(2026, 12, 20, 0, 2, 0, tzinfo=timezone.utc),
        )
    unknown = store.get("enrich", config_fingerprint="fp-1")
    assert unknown is not None and unknown.state == "submission_unknown"
    return unknown


@pytest.mark.parametrize("store_factory", ["local", "object"])
def test_full_state_machine_scrubs_manifest_on_application(
    tmp_path: Path, store_factory: str
) -> None:
    store = (
        LocalAiBatchStore(tmp_path)
        if store_factory == "local"
        else ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team")
    )
    store.create_prepared(_record())

    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    claimed = store.claim(
        "enrich",
        owner="worker-a",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=datetime(2026, 12, 20, tzinfo=timezone.utc),
    )
    assert claimed.state == "prepared"
    for state in ("submitting", "accepted", "in_progress", "ended", "applied"):
        claimed = store.transition(
            "enrich",
            to_state=state,  # type: ignore[arg-type]
            owner=_lease_owner(claimed),
            config_fingerprint="fp-1",
            fencing_token=claimed.fencing_token,
            batch_id="msgbatch_123" if state == "accepted" else None,
            now=datetime(2026, 12, 20, 0, 0, 1, tzinfo=timezone.utc),
        )
        assert claimed.state == state
        if state in {"accepted", "in_progress", "ended", "applied"}:
            assert claimed.batch_id == "msgbatch_123"
    assert claimed.custom_id_manifest == {}
    assert claimed.lease is None

    # The applied tombstone contains operational metadata only, not the
    # post-mask recovery payload or any provider-sensitive content.
    recovered = store.get("enrich", config_fingerprint="fp-1")
    assert recovered is not None
    assert recovered.custom_id_manifest == {}
    assert "[REDACTED]" not in json.dumps(recovered.__dict__)
    assert "prompt" not in json.dumps(recovered.__dict__)
    assert "api_key" not in json.dumps(recovered.__dict__)
    assert (
        store.cleanup(
            "enrich", config_fingerprint="fp-1", fencing_token=claimed.fencing_token
        ).custom_id_manifest
        == {}
    )


def test_local_prepared_record_can_be_replaced_after_a_new_store_instance(
    tmp_path: Path,
) -> None:
    store = LocalAiBatchStore(tmp_path)
    created = store.create_prepared(_record())
    resumed = LocalAiBatchStore(tmp_path).get("enrich", config_fingerprint="fp-1")
    assert resumed is not None
    assert next(iter(resumed.custom_id_manifest.values())).post_mask_row["email"] == "[REDACTED]"
    replaced = LocalAiBatchStore(tmp_path).create_prepared(_record())
    assert replaced.state == "prepared"
    assert replaced.fencing_token == created.fencing_token + 1


def test_custom_ids_are_random_salted_and_bounded() -> None:
    first = make_custom_id("run-1", 0, _SECRET)
    second = make_custom_id("run-1", 1, _SECRET)

    assert first != second
    assert len(first) == 36
    assert first.startswith("drt_")
    assert all(character in "0123456789abcdef" for character in first[4:])
    assert "customer-1" not in first


@pytest.mark.parametrize(
    ("sync_run_id", "batch_ordinal"),
    [(None, 0), ("", 0), ("run-1", True), ("run-1", -1)],
)
def test_custom_id_rejects_invalid_inputs(sync_run_id: object, batch_ordinal: object) -> None:
    with pytest.raises(ValueError):
        make_custom_id(sync_run_id, batch_ordinal, _SECRET)  # type: ignore[arg-type]


def test_custom_id_must_verify_against_the_record_secret(tmp_path: Path) -> None:
    wrong_secret_id = make_custom_id("run-1", 0, "different-secret")
    record = replace(
        _record(),
        custom_id_manifest={
            wrong_secret_id: AiBatchManifestEntry(
                wrong_secret_id,
                {"customer_id": "a" * 64, "email": "[REDACTED]"},
                None,
                "sha256:" + "b" * 64,
            )
        },
    )
    with pytest.raises(AiBatchCorruptError, match="record secret"):
        LocalAiBatchStore(tmp_path).create_prepared(record)


def _record_with_entry(
    post_mask_row: object,
    *,
    cursor: object = None,
    identity_hash: str = "sha256:" + "c" * 64,
    custom_id: str | None = None,
) -> AiBatchRecord:
    entry_id = custom_id or _custom_id("run-1", 0)
    row = post_mask_row if isinstance(post_mask_row, dict) else post_mask_row
    return replace(
        _record(),
        custom_id_manifest={
            entry_id: AiBatchManifestEntry(entry_id, row, cursor, identity_hash)  # type: ignore[arg-type]
        },
    )


def test_manifest_validation_rejects_bad_shapes_and_unsupported_values(
    tmp_path: Path,
) -> None:
    store = LocalAiBatchStore(tmp_path)
    invalid_records = [
        _record_with_entry("not-an-object"),
        _record_with_entry({}, identity_hash="not-a-hash"),
        _record_with_entry({}, cursor=("tuple",)),
        _record_with_entry({"value": {1, 2}}),
        _record_with_entry({"value": object()}),
    ]
    for invalid in invalid_records:
        with pytest.raises(AiBatchCorruptError):
            store.create_prepared(invalid)


def test_manifest_validation_accepts_nested_json_values(
    tmp_path: Path,
) -> None:
    store = LocalAiBatchStore(tmp_path)
    safe = _record_with_entry({"nested": ["safe"]})
    assert store.create_prepared(safe).custom_id_manifest


def test_manifest_validation_rejects_identity_embedded_in_custom_id(tmp_path: Path) -> None:
    identity = "a" * 16
    record = _record_with_entry(
        {},
        identity_hash=identity,
        custom_id="x" + identity,
    )
    with pytest.raises(AiBatchCorruptError, match="custom_id"):
        LocalAiBatchStore(tmp_path).create_prepared(record)


def test_stale_lease_can_be_reclaimed_but_active_lease_refuses_second_owner(
    tmp_path: Path,
) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    first = datetime(2026, 12, 20, tzinfo=timezone.utc)
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    first_claim = store.claim(
        "enrich",
        owner="first",
        lease_seconds=10,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=first,
    )
    with pytest.raises(AiBatchLeaseError):
        store.claim(
            "enrich",
            owner="first",
            lease_seconds=10,
            config_fingerprint="fp-1",
            fencing_token=first_claim.fencing_token,
            now=first + timedelta(seconds=5),
        )
    with pytest.raises(AiBatchLeaseError):
        store.claim(
            "enrich",
            owner="second",
            lease_seconds=10,
            config_fingerprint="fp-1",
            fencing_token=first_claim.fencing_token,
            now=first + timedelta(seconds=5),
        )
    reclaimed = store.claim(
        "enrich",
        owner="second",
        lease_seconds=10,
        config_fingerprint="fp-1",
        fencing_token=first_claim.fencing_token,
        now=first + timedelta(seconds=11),
    )
    assert reclaimed.lease is not None
    assert reclaimed.lease.owner.startswith("second|epoch=2|token=")
    assert reclaimed.lease.expires_at == "2026-12-20T00:00:21+00:00"


@pytest.mark.parametrize("store_factory", ["local", "object"])
def test_renew_keeps_a_long_run_owned_and_fences_late_renewal(
    tmp_path: Path, store_factory: str
) -> None:
    start = datetime(2026, 12, 20, tzinfo=timezone.utc)
    clock = [start]
    store = (
        LocalAiBatchStore(tmp_path, clock=lambda: clock[0])
        if store_factory == "local"
        else ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team", clock=lambda: clock[0])
    )
    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=5,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=start,
    )
    submitting = store.transition(
        "enrich",
        to_state="submitting",
        owner=_lease_owner(claimed),
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
        now=start,
    )

    # A run that lasts longer than its original five-second lease remains the
    # same fenced owner as long as it renews before each deadline.
    clock[0] = start + timedelta(seconds=4)
    renewed = store.renew(
        "enrich",
        owner=_lease_owner(submitting),
        lease_seconds=5,
        config_fingerprint="fp-1",
        fencing_token=submitting.fencing_token,
    )
    assert renewed.fencing_token == submitting.fencing_token
    assert renewed.lease is not None
    assert renewed.lease.owner == _lease_owner(submitting)
    assert renewed.lease.expires_at == "2026-12-20T00:00:09+00:00"

    clock[0] = start + timedelta(seconds=8)
    renewed_again = store.renew(
        "enrich",
        owner=renewed.lease.owner,
        lease_seconds=5,
        config_fingerprint="fp-1",
        fencing_token=renewed.fencing_token,
    )
    assert renewed_again.lease is not None
    assert renewed_again.lease.expires_at == "2026-12-20T00:00:13+00:00"

    # Once the lease is missed, renewal closes submitting as ambiguous in the
    # same CAS rather than reviving the old worker.
    clock[0] = start + timedelta(seconds=14)
    with pytest.raises(AiBatchLeaseError, match="expired"):
        store.renew(
            "enrich",
            owner=renewed_again.lease.owner,
            lease_seconds=5,
            config_fingerprint="fp-1",
            fencing_token=renewed_again.fencing_token,
        )
    saved = store.get("enrich", config_fingerprint="fp-1")
    assert saved is not None and saved.state == "submission_unknown" and saved.lease is None


@pytest.mark.parametrize("store_factory", ["local", "object"])
def test_never_submitted_reconciliation_cannot_race_a_renewed_worker(
    tmp_path: Path, store_factory: str
) -> None:
    start = datetime(2026, 12, 20, tzinfo=timezone.utc)
    clock = [start]
    store = (
        LocalAiBatchStore(tmp_path, clock=lambda: clock[0])
        if store_factory == "local"
        else ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team", clock=lambda: clock[0])
    )
    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    claimed = store.claim(
        "enrich",
        owner="worker-1",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=start,
    )
    submitting = store.transition(
        "enrich",
        to_state="submitting",
        owner=_lease_owner(claimed),
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
        now=start,
    )
    unknown = store.transition(
        "enrich",
        to_state="submission_unknown",
        owner=_lease_owner(submitting),
        config_fingerprint="fp-1",
        fencing_token=submitting.fencing_token,
        now=start,
    )
    assert unknown.lease is not None

    # Simulate the run heartbeat winning immediately before the operator's
    # --never-submitted CAS. The operator must not be able to scrub ownership
    # or the manifest out from under that run.
    clock[0] = start
    renewed = store.renew(
        "enrich",
        owner=_lease_owner(unknown),
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=unknown.fencing_token,
        now=start,
    )
    with pytest.raises(AiBatchLeaseError, match="actively claimed"):
        store.reconcile_submission_unknown(
            "enrich",
            resolution="never_submitted",
            actor="operator/alice",
            reason="verified in provider console",
            config_fingerprint="fp-1",
            fencing_token=renewed.fencing_token,
            now=start,
        )
    current = store.get("enrich", config_fingerprint="fp-1")
    assert current is not None and current.lease is not None
    assert current.lease.owner == _lease_owner(renewed)


@pytest.mark.parametrize("store_factory", ["local", "object"])
def test_expired_batch_is_terminal_until_explicitly_cleaned_up(
    tmp_path: Path, store_factory: str
) -> None:
    store = (
        LocalAiBatchStore(tmp_path)
        if store_factory == "local"
        else ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team")
    )
    record = replace(_record(), expires_at="2026-12-20T00:00:01+00:00")
    store.create_prepared(record)
    start = datetime(2026, 12, 20, tzinfo=timezone.utc)
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=start,
    )
    submitting = store.transition(
        "enrich",
        to_state="submitting",
        owner=_lease_owner(claimed),
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
        now=start,
    )
    accepted = store.transition(
        "enrich",
        to_state="accepted",
        owner=_lease_owner(submitting),
        config_fingerprint="fp-1",
        fencing_token=submitting.fencing_token,
        batch_id="batch-1",
        now=start,
    )

    with pytest.raises(AiBatchInvalidTransitionError, match="expired"):
        store.claim(
            "enrich",
            owner="recovery",
            lease_seconds=60,
            config_fingerprint="fp-1",
            fencing_token=accepted.fencing_token,
            now=start + timedelta(seconds=2),
        )
    expired = store.get("enrich", config_fingerprint="fp-1")
    assert expired is not None
    assert expired.state == "expired"
    assert expired.batch_id == "batch-1"
    with pytest.raises(AiBatchInvalidTransitionError, match="expired"):
        store.create_prepared(_record("run-2"))

    before_cleanup = store.get("enrich", config_fingerprint="fp-1")
    assert before_cleanup == expired
    with pytest.raises(AiBatchInvalidTransitionError, match="provider_batch_terminal=True"):
        store.cleanup(
            "enrich", config_fingerprint="fp-1", fencing_token=before_cleanup.fencing_token
        )
    assert store.get("enrich", config_fingerprint="fp-1") == before_cleanup

    cleaned = store.cleanup(
        "enrich",
        config_fingerprint="fp-1",
        fencing_token=before_cleanup.fencing_token,
        provider_batch_terminal=True,
    )
    assert cleaned.state == "expired"
    assert cleaned.custom_id_manifest == {}
    assert cleaned.audit_trail[-1].reason == "provider_batch_terminal=True"
    recycled = store.create_prepared(_record("run-2"))
    assert recycled.run_id == "run-2"
    assert recycled.last_applied_run_id is None
    assert recycled.audit_trail[-1].state == "expired"
    assert recycled.audit_trail[-1].run_id == "run-1"
    assert recycled.audit_trail[-1].batch_id == "batch-1"
    assert recycled.audit_trail[-1].last_applied_run_id is None


@pytest.mark.parametrize("store_factory", ["local", "object"])
def test_ended_batch_uses_provider_retention_window_for_recovery(
    tmp_path: Path, store_factory: str
) -> None:
    store = (
        LocalAiBatchStore(tmp_path)
        if store_factory == "local"
        else ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team")
    )
    start = datetime(2026, 12, 20, tzinfo=timezone.utc)
    store.create_prepared(_record())
    current = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=store.get("enrich").fencing_token,  # type: ignore[union-attr]
        now=start,
    )
    for state, batch_id in (
        ("submitting", None),
        ("accepted", "batch-1"),
        ("in_progress", None),
        ("ended", None),
    ):
        current = store.transition(
            "enrich",
            to_state=state,  # type: ignore[arg-type]
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            batch_id=batch_id,
            now=start,
        )

    assert current.expires_at == "2027-01-18T00:00:00+00:00"
    resumed = store.claim(
        "enrich",
        owner="recovery",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=current.fencing_token,
        now=datetime(2026, 12, 23, tzinfo=timezone.utc),
    )
    assert resumed.state == "ended"
    assert resumed.batch_id == "batch-1"


@pytest.mark.parametrize("store_factory", ["local", "object"])
def test_claimed_prepared_record_cannot_skip_submitting(tmp_path: Path, store_factory: str) -> None:
    store = (
        LocalAiBatchStore(tmp_path)
        if store_factory == "local"
        else ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team")
    )
    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
    )

    with pytest.raises(AiBatchInvalidTransitionError, match="prepared"):
        store.transition(
            "enrich",
            to_state="accepted",
            owner=_lease_owner(claimed),
            config_fingerprint="fp-1",
            fencing_token=claimed.fencing_token,
            batch_id="provider-batch-1",
        )
    assert store.get("enrich", config_fingerprint="fp-1") == claimed


@pytest.mark.parametrize("store_factory", ["local", "object"])
def test_accepted_reconciliation_restores_original_polling_window(
    tmp_path: Path, store_factory: str
) -> None:
    store = (
        LocalAiBatchStore(tmp_path)
        if store_factory == "local"
        else ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team")
    )
    store.create_prepared(
        replace(
            _record(),
            created_at="2026-12-01T00:00:00+00:00",
            expires_at="2026-12-04T00:00:00+00:00",
        )
    )
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=datetime(2026, 12, 1, tzinfo=timezone.utc),
    )
    submitting = store.transition(
        "enrich",
        to_state="submitting",
        owner=_lease_owner(claimed),
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
        now=datetime(2026, 12, 1, tzinfo=timezone.utc),
    )
    unknown = store.transition(
        "enrich",
        to_state="submission_unknown",
        owner=_lease_owner(submitting),
        config_fingerprint="fp-1",
        fencing_token=submitting.fencing_token,
        now=datetime(2026, 12, 1, tzinfo=timezone.utc),
    )

    resolved = store.reconcile_submission_unknown(
        "enrich",
        resolution="accepted",
        actor="operator/alice",
        reason="verified in provider console",
        config_fingerprint="fp-1",
        fencing_token=unknown.fencing_token,
        provider_batch_id="msgbatch_recovered",
        now=datetime(2026, 12, 10, tzinfo=timezone.utc),
    )

    assert resolved.expires_at == "2026-12-13T00:00:00+00:00"
    assert resolved.audit_trail[-1].expires_at == resolved.expires_at
    polled = store.claim(
        "enrich",
        owner="poller",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=resolved.fencing_token,
        now=datetime(2026, 12, 12, tzinfo=timezone.utc),
    )
    assert polled.state == "accepted"


@pytest.mark.parametrize(
    ("from_state", "to_state"),
    [
        ("submitting", "accepted"),
        ("accepted", "in_progress"),
        ("in_progress", "ended"),
        ("ended", "applied"),
    ],
)
def test_every_transition_fails_closed_after_record_expiry(
    tmp_path: Path, from_state: str, to_state: str
) -> None:
    clock = [datetime(2026, 12, 20, tzinfo=timezone.utc)]
    store = LocalAiBatchStore(tmp_path, clock=lambda: clock[0])
    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    current = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
    )
    if from_state in {"submitting", "accepted", "in_progress", "ended"}:
        current = store.transition(
            "enrich",
            to_state="submitting",
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
        )
    if from_state in {"accepted", "in_progress", "ended"}:
        current = store.transition(
            "enrich",
            to_state="accepted",
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            batch_id="batch-1",
        )
    if from_state in {"in_progress", "ended"}:
        current = store.transition(
            "enrich",
            to_state="in_progress",
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
        )
    if from_state == "ended":
        current = store.transition(
            "enrich",
            to_state="ended",
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
        )

    clock[0] = (
        datetime(2027, 1, 19, tzinfo=timezone.utc)
        if from_state == "ended"
        else datetime(2026, 12, 23, tzinfo=timezone.utc)
    )
    with pytest.raises(AiBatchInvalidTransitionError, match="expired"):
        store.transition(
            "enrich",
            to_state=to_state,  # type: ignore[arg-type]
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            batch_id="batch-1" if to_state == "accepted" else None,
        )
    expired = store.get("enrich", config_fingerprint="fp-1")
    assert expired is not None
    # An unresolved submission stays blocked instead of becoming recyclable.
    ambiguous = from_state == "submitting"
    assert expired.state == ("submission_unknown" if ambiguous else "expired")


def test_expired_holder_cannot_accept_after_fencing_takeover(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    start = datetime(2026, 12, 20, tzinfo=timezone.utc)
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    first = store.claim(
        "enrich",
        owner="first",
        lease_seconds=1,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=start,
    )
    submitting = store.transition(
        "enrich",
        to_state="submitting",
        owner=_lease_owner(first),
        config_fingerprint="fp-1",
        fencing_token=first.fencing_token,
        now=start,
    )
    with pytest.raises(AiBatchInvalidTransitionError, match="submission_unknown"):
        store.claim(
            "enrich",
            owner="second",
            lease_seconds=30,
            config_fingerprint="fp-1",
            fencing_token=submitting.fencing_token,
            now=start + timedelta(seconds=2),
        )
    unknown = store.get("enrich", config_fingerprint="fp-1")
    assert unknown is not None
    assert unknown.state == "submission_unknown"
    assert unknown.lease is None


@pytest.mark.parametrize(
    "state",
    [
        "prepared",
        "submitting",
        "accepted",
        "in_progress",
        "ended",
        "applied",
        "submission_unknown",
        "expired",
    ],
)
def test_expired_lease_takeover_is_safe_from_every_state(tmp_path: Path, state: str) -> None:
    start = datetime(2026, 12, 20, tzinfo=timezone.utc)
    record = _record()
    if state == "expired":
        record = replace(record, expires_at="2026-12-20T00:00:01+00:00")
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(record)
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None

    if state == "expired":
        with pytest.raises(AiBatchInvalidTransitionError, match="expired"):
            store.claim(
                "enrich",
                owner="recovery",
                lease_seconds=30,
                config_fingerprint="fp-1",
                fencing_token=prepared.fencing_token,
                now=start + timedelta(seconds=2),
            )
        current = store.get("enrich", config_fingerprint="fp-1")
        assert current is not None
        assert current.state == "expired"
        return

    current = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=1,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=start,
    )
    target_state = "submitting" if state == "submission_unknown" else state
    for next_state in ("submitting", "accepted", "in_progress", "ended", "applied"):
        if target_state not in {"submitting", "accepted", "in_progress", "ended", "applied"}:
            break
        current = store.transition(
            "enrich",
            to_state=next_state,  # type: ignore[arg-type]
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            batch_id="batch-1" if next_state == "accepted" else None,
            now=start,
        )
        if next_state == target_state:
            break
    if state == "submission_unknown":
        current = store.transition(
            "enrich",
            to_state="submission_unknown",
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            now=start,
        )

    if state in {"prepared", "accepted", "in_progress", "ended"}:
        reclaimed = store.claim(
            "enrich",
            owner="recovery",
            lease_seconds=30,
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            now=start + timedelta(seconds=2),
        )
        assert reclaimed.state == state
        assert reclaimed.lease is not None
    elif state == "submitting":
        with pytest.raises(AiBatchInvalidTransitionError, match="submission_unknown"):
            store.claim(
                "enrich",
                owner="recovery",
                lease_seconds=30,
                config_fingerprint="fp-1",
                fencing_token=current.fencing_token,
                now=start + timedelta(seconds=2),
            )
        current = store.get("enrich", config_fingerprint="fp-1")
        assert current is not None
        assert current.state == "submission_unknown"
        assert current.lease is None
    else:
        with pytest.raises(AiBatchInvalidTransitionError):
            store.claim(
                "enrich",
                owner="recovery",
                lease_seconds=30,
                config_fingerprint="fp-1",
                fencing_token=current.fencing_token,
                now=start + timedelta(seconds=2),
            )
        unchanged = store.get("enrich", config_fingerprint="fp-1")
        assert unchanged is not None
        assert unchanged.state == state


def test_applied_record_is_reusable_and_retains_pruning_audit(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
    )
    for state in ("submitting", "accepted", "in_progress", "ended", "applied"):
        claimed = store.transition(
            "enrich",
            to_state=state,  # type: ignore[arg-type]
            owner=_lease_owner(claimed),
            config_fingerprint="fp-1",
            fencing_token=claimed.fencing_token,
            batch_id="batch-1" if state == "accepted" else None,
        )
    assert claimed.last_applied_run_id == "run-1"
    assert claimed.last_applied_batch_id == "batch-1"
    assert claimed.last_applied_identity_count == 1
    assert claimed.last_applied_identity_digest.startswith("sha256:")

    next_run = replace(
        _record("run-2"),
        created_at="2026-12-22T00:00:00+00:00",
        expires_at="2026-12-23T00:00:00+00:00",
    )
    reusable = store.create_prepared(next_run)
    assert reusable.state == "prepared"
    assert reusable.run_id == "run-2"
    assert reusable.fencing_token == claimed.fencing_token + 1
    assert reusable.last_applied_run_id == "run-1"
    assert reusable.custom_id_manifest


@pytest.mark.parametrize("store_factory", ["local", "object"])
def test_cleanup_scrubs_manifest_without_rewriting_terminal_audit(
    tmp_path: Path, store_factory: str
) -> None:
    cleanup_time = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
    store = (
        LocalAiBatchStore(tmp_path, clock=lambda: cleanup_time)
        if store_factory == "local"
        else ObjectStoreAiBatchStore(
            MemoryObjectClient(), prefix="team", clock=lambda: cleanup_time
        )
    )
    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    current = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc),
    )
    for state in ("submitting", "accepted", "in_progress", "ended", "applied"):
        current = store.transition(
            "enrich",
            to_state=state,  # type: ignore[arg-type]
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            batch_id="batch-1" if state == "accepted" else None,
            now=datetime(2026, 12, 20, 12, 0, 1, tzinfo=timezone.utc),
        )
    terminal = current

    cleaned = store.cleanup(
        "enrich", config_fingerprint="fp-1", fencing_token=terminal.fencing_token
    )

    assert cleaned.updated_at == terminal.updated_at
    assert cleaned.last_applied_run_id == terminal.last_applied_run_id
    assert cleaned.last_applied_at == terminal.last_applied_at
    assert cleaned.last_applied_batch_id == terminal.last_applied_batch_id
    assert cleaned.last_applied_identity_count == terminal.last_applied_identity_count
    assert cleaned.last_applied_identity_digest == terminal.last_applied_identity_digest
    assert cleaned.audit_trail[:-1] == terminal.audit_trail
    cleanup_event = cleaned.audit_trail[-1]
    assert cleanup_event.event == "cleanup"
    assert cleanup_event.event_at == "2026-12-21T12:00:00+00:00"
    assert cleanup_event.updated_at == terminal.updated_at
    assert cleaned.custom_id_manifest == {}


@pytest.mark.parametrize("store_factory", ["local", "object"])
def test_cleanup_refuses_a_live_lease_and_stale_fencing_token(
    tmp_path: Path, store_factory: str
) -> None:
    start = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
    clock = [start]
    store = (
        LocalAiBatchStore(tmp_path, clock=lambda: clock[0])
        if store_factory == "local"
        else ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team", clock=lambda: clock[0])
    )
    store.create_prepared(_record())
    current = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=0,
        now=start,
    )
    for state, batch_id in (
        ("submitting", None),
        ("accepted", "batch-live"),
        ("in_progress", None),
        ("ended", None),
    ):
        current = store.transition(
            "enrich",
            to_state=cast("BatchState", state),
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            batch_id=batch_id,
            now=start,
        )

    with pytest.raises(AiBatchLeaseError, match="actively claimed"):
        store.cleanup(
            "enrich",
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            provider_batch_terminal=True,
        )
    assert store.get("enrich", config_fingerprint="fp-1") == current

    with pytest.raises(AiBatchLeaseError, match="stale"):
        store.cleanup(
            "enrich",
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token - 1,
            provider_batch_terminal=True,
        )
    assert store.get("enrich", config_fingerprint="fp-1") == current

    clock[0] = start + timedelta(seconds=61)
    cleaned = store.cleanup(
        "enrich",
        config_fingerprint="fp-1",
        fencing_token=current.fencing_token,
        provider_batch_terminal=True,
    )
    assert cleaned.state == "expired"
    assert cleaned.custom_id_manifest == {}


@pytest.mark.parametrize("store_factory", ["local", "object"])
def test_reconcile_refuses_a_live_lease_inside_the_cas(tmp_path: Path, store_factory: str) -> None:
    start = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
    store = (
        LocalAiBatchStore(tmp_path, clock=lambda: start)
        if store_factory == "local"
        else ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team", clock=lambda: start)
    )
    store.create_prepared(_record())
    current = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=0,
        now=start,
    )
    current = store.transition(
        "enrich",
        to_state="submitting",
        owner=_lease_owner(current),
        config_fingerprint="fp-1",
        fencing_token=current.fencing_token,
        now=start,
    )
    current = store.transition(
        "enrich",
        to_state="submission_unknown",
        owner=_lease_owner(current),
        config_fingerprint="fp-1",
        fencing_token=current.fencing_token,
        now=start,
    )

    with pytest.raises(AiBatchLeaseError, match="actively claimed"):
        store.reconcile_submission_unknown(
            "enrich",
            resolution="never_submitted",
            actor="operator/alice",
            reason="verified in provider console",
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            now=start,
        )
    assert store.get("enrich", config_fingerprint="fp-1") == current


def test_ended_cleanup_requires_explicit_provider_terminal_confirmation(tmp_path: Path) -> None:
    store = LocalAiBatchStore(
        tmp_path, clock=lambda: datetime(2026, 12, 20, 0, 2, tzinfo=timezone.utc)
    )
    store.create_prepared(_record())
    prepared = store.get("enrich")
    assert prepared is not None
    current = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=datetime(2026, 12, 20, tzinfo=timezone.utc),
    )
    for state, batch_id in (
        ("submitting", None),
        ("accepted", "batch-ended"),
        ("in_progress", None),
        ("ended", None),
    ):
        current = store.transition(
            "enrich",
            to_state=cast("BatchState", state),
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            batch_id=batch_id,
            now=datetime(2026, 12, 20, tzinfo=timezone.utc),
        )

    before = store.get("enrich", config_fingerprint="fp-1")
    assert before is not None and before.state == "ended"
    with pytest.raises(AiBatchInvalidTransitionError, match="terminal"):
        store.cleanup("enrich", config_fingerprint="fp-1", fencing_token=before.fencing_token)
    assert store.get("enrich", config_fingerprint="fp-1") == before

    cleaned = store.cleanup(
        "enrich",
        config_fingerprint="fp-1",
        fencing_token=before.fencing_token,
        provider_batch_terminal=True,
    )
    assert cleaned.state == "expired"
    assert cleaned.custom_id_manifest == {}


def test_submission_unknown_cannot_be_reused_by_create_prepared(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
    )
    submitting = store.transition(
        "enrich",
        to_state="submitting",
        owner=_lease_owner(claimed),
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
    )
    unknown = store.transition(
        "enrich",
        to_state="submission_unknown",
        owner=_lease_owner(submitting),
        config_fingerprint="fp-1",
        fencing_token=submitting.fencing_token,
    )
    with pytest.raises(AiBatchAlreadyExistsError):
        store.create_prepared(_record("run-2"))
    assert unknown.state == "submission_unknown"


@pytest.mark.parametrize("store_factory", ["local", "object"])
@pytest.mark.parametrize("resolution", ["accepted", "never_submitted"])
def test_submission_unknown_reconciliation_is_operator_only_and_shared(
    tmp_path: Path, store_factory: str, resolution: str
) -> None:
    store = (
        LocalAiBatchStore(tmp_path)
        if store_factory == "local"
        else ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team")
    )
    unknown = _to_submission_unknown(store)

    with pytest.raises(AiBatchLeaseError, match="stale"):
        store.reconcile_submission_unknown(
            "enrich",
            resolution="accepted" if resolution == "accepted" else "never_submitted",
            actor="operator/alice",
            reason="stale decision",
            config_fingerprint="fp-1",
            fencing_token=unknown.fencing_token - 1,
            provider_batch_id="msgbatch_recovered" if resolution == "accepted" else None,
        )

    resolved = store.reconcile_submission_unknown(
        "enrich",
        resolution="accepted" if resolution == "accepted" else "never_submitted",
        actor="operator/alice",
        reason="verified in provider console",
        config_fingerprint="fp-1",
        fencing_token=unknown.fencing_token,
        provider_batch_id="msgbatch_recovered" if resolution == "accepted" else None,
    )
    assert resolved.state == ("accepted" if resolution == "accepted" else "expired")
    assert resolved.batch_id == ("msgbatch_recovered" if resolution == "accepted" else None)
    assert resolved.audit_trail[-1].event == "reconciliation"
    assert resolved.audit_trail[-1].actor == "operator/alice"
    assert resolved.audit_trail[-1].reason == "verified in provider console"
    assert resolved.custom_id_manifest

    with pytest.raises(AiBatchInvalidTransitionError, match="only valid"):
        store.reconcile_submission_unknown(
            "enrich",
            resolution="never_submitted",
            actor="operator/alice",
            reason="second decision",
            config_fingerprint="fp-1",
            fencing_token=resolved.fencing_token,
        )
    if resolution == "never_submitted":
        cleaned = store.cleanup(
            "enrich", config_fingerprint="fp-1", fencing_token=resolved.fencing_token
        )
        assert cleaned.state == "expired"
        assert cleaned.custom_id_manifest == {}
        assert store.create_prepared(_record("run-2")).run_id == "run-2"


def test_submission_unknown_reconciliation_requires_bounded_references_and_batch_id(
    tmp_path: Path,
) -> None:
    store = LocalAiBatchStore(tmp_path)
    unknown = _to_submission_unknown(store)
    common = {
        "config_fingerprint": "fp-1",
        "fencing_token": unknown.fencing_token,
    }
    with pytest.raises(AiBatchInvalidTransitionError, match="actor"):
        store.reconcile_submission_unknown(
            "enrich", resolution="never_submitted", actor=" ", reason="reason", **common
        )
    with pytest.raises(AiBatchInvalidTransitionError, match="reason"):
        store.reconcile_submission_unknown(
            "enrich", resolution="never_submitted", actor="operator", reason="", **common
        )
    with pytest.raises(AiBatchInvalidTransitionError, match="provider batch ID"):
        store.reconcile_submission_unknown(
            "enrich", resolution="accepted", actor="operator", reason="reason", **common
        )
    with pytest.raises(AiBatchInvalidTransitionError, match="only valid"):
        store.reconcile_submission_unknown(
            "enrich",
            resolution="never_submitted",
            actor="operator",
            reason="reason",
            provider_batch_id="must-not-be-supplied",
            **common,
        )


def test_submission_unknown_reconciliation_is_rejected_from_other_states(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    with pytest.raises(AiBatchInvalidTransitionError, match="only valid"):
        store.reconcile_submission_unknown(
            "enrich",
            resolution="never_submitted",
            actor="operator",
            reason="not unknown",
            config_fingerprint="fp-1",
            fencing_token=prepared.fencing_token,
        )


def test_audit_trail_and_identity_summary_remain_bounded_over_generations(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    for generation in range(_MAX_AUDIT_ENTRIES + 5):
        record = _record(f"run-{generation}")
        store.create_prepared(record)
        prepared = store.get("enrich", config_fingerprint="fp-1")
        assert prepared is not None
        current = store.claim(
            "enrich",
            owner="worker",
            lease_seconds=60,
            config_fingerprint="fp-1",
            fencing_token=prepared.fencing_token,
        )
        for state in ("submitting", "accepted", "in_progress", "ended", "applied"):
            current = store.transition(
                "enrich",
                to_state=state,  # type: ignore[arg-type]
                owner=_lease_owner(current),
                config_fingerprint="fp-1",
                fencing_token=current.fencing_token,
                batch_id=f"batch-{generation}" if state == "accepted" else None,
            )
    assert len(current.audit_trail) == _MAX_AUDIT_ENTRIES
    assert current.last_applied_identity_count == 1
    assert current.last_applied_identity_digest.startswith("sha256:")
    saved = json.loads((tmp_path / ".drt/state/ai-batch/enrich.json").read_text())
    assert "last_applied_identity_hashes" not in json.dumps(saved)
    assert len(saved["audit_trail"]) == _MAX_AUDIT_ENTRIES


def test_schema_version_is_required_and_unknown_versions_fail_closed(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    path = tmp_path / ".drt/state/ai-batch/enrich.json"
    saved = json.loads(path.read_text())
    del saved["schema_version"]
    path.write_text(json.dumps(saved))
    with pytest.raises(AiBatchCorruptError, match="missing schema_version") as missing:
        store.get("enrich")
    assert "customer_id" not in str(missing.value)

    saved["schema_version"] = {"secret": "must not echo"}
    path.write_text(json.dumps(saved))
    with pytest.raises(AiBatchCorruptError, match="schema_version") as unknown:
        store.get("enrich")
    assert "must not echo" not in str(unknown.value)


def test_fingerprint_mismatch_is_a_hard_recovery_failure(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    with pytest.raises(AiBatchFingerprintMismatchError):
        store.get("enrich", config_fingerprint="changed")
    with pytest.raises(AiBatchFingerprintMismatchError):
        store.claim(
            "enrich",
            owner="worker",
            lease_seconds=30,
            config_fingerprint="changed",
            fencing_token=0,
        )


def test_submission_unknown_is_blocking_and_never_reinterpreted(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
    )
    unknown = store.transition(
        "enrich",
        to_state="submitting",
        owner=_lease_owner(claimed),
        config_fingerprint="fp-1",
        fencing_token=claimed.fencing_token,
    )
    assert unknown.state == "submitting"
    unknown = store.transition(
        "enrich",
        to_state="submission_unknown",
        owner=_lease_owner(unknown),
        config_fingerprint="fp-1",
        fencing_token=unknown.fencing_token,
    )
    assert unknown.state == "submission_unknown"
    with pytest.raises(AiBatchInvalidTransitionError):
        store.claim(
            "enrich",
            owner="recovery",
            lease_seconds=60,
            config_fingerprint="fp-1",
            fencing_token=unknown.fencing_token,
        )
    with pytest.raises(AiBatchInvalidTransitionError):
        store.transition(
            "enrich",
            to_state="accepted",
            owner=_lease_owner(unknown),
            config_fingerprint="fp-1",
            fencing_token=unknown.fencing_token,
            batch_id="must-not-be-created",
        )


def test_corrupt_record_blocks_reads_and_cannot_be_overwritten(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    path = tmp_path / ".drt/state/ai-batch/enrich.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"state": "accepted", "batch_id": "maybe"}))
    with pytest.raises(AiBatchCorruptError):
        store.get("enrich")
    with pytest.raises(AiBatchCorruptError):
        store.create_prepared(_record())


def test_unknown_record_fields_are_rejected_on_write(tmp_path: Path) -> None:
    base = _record()
    with pytest.raises(AiBatchCorruptError, match="unsupported or missing fields"):
        LocalAiBatchStore(tmp_path).create_prepared(_RecordWithUnknownField(**base.__dict__))


def test_unknown_record_fields_are_rejected_on_read(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    path = tmp_path / ".drt/state/ai-batch/enrich.json"
    saved = json.loads(path.read_text())
    saved["headers"] = {"Authorization": "must-not-be-stored"}
    path.write_text(json.dumps(saved))
    with pytest.raises(AiBatchCorruptError, match="unsupported or missing fields"):
        store.get("enrich")


def test_post_mask_row_is_a_named_contract_not_a_sensitive_name_denylist(
    tmp_path: Path,
) -> None:
    store = LocalAiBatchStore(tmp_path)
    masked_id = _custom_id("run-1", 0)
    post_masked = replace(
        _record(),
        custom_id_manifest={
            masked_id: AiBatchManifestEntry(
                masked_id,
                {"api_key": "[REDACTED]", "nested": {"authorization": "[REDACTED]"}},
                None,
                "sha256:" + "a" * 64,
            )
        },
    )
    assert store.create_prepared(post_masked).custom_id_manifest

    invalid = _record()
    invalid = AiBatchRecord(
        **{
            **invalid.__dict__,
            "custom_id_manifest": {
                "not valid": AiBatchManifestEntry("not valid", {}, None, "sha256:" + "a" * 64)
            },
        }
    )
    with pytest.raises(AiBatchCorruptError):
        store.create_prepared(invalid)


def test_raw_custom_id_and_unmasked_snapshot_value_are_rejected(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    raw_id = replace(
        _record(),
        custom_id_manifest={
            "customer-123": AiBatchManifestEntry(
                "customer-123",
                {"customer_id": "a" * 64, "email": "[REDACTED]"},
                None,
                "sha256:" + "a" * 64,
            )
        },
    )
    with pytest.raises(AiBatchCorruptError, match="custom_id"):
        store.create_prepared(raw_id)

    identity_fragment = replace(
        _record(),
        custom_id_manifest={
            "xxdeadbeefyy1234": AiBatchManifestEntry(
                "xxdeadbeefyy1234",
                {"customer_id": "deadbeef" * 8, "email": "[REDACTED]"},
                None,
                "sha256:" + "c" * 64,
            )
        },
    )
    with pytest.raises(AiBatchCorruptError, match="custom_id"):
        store.create_prepared(identity_fragment)


def test_get_rejects_a_record_under_the_wrong_sync_path(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    path = tmp_path / ".drt/state/ai-batch/enrich.json"
    saved = json.loads(path.read_text())
    saved["sync_name"] = "other-sync"
    path.write_text(json.dumps(saved))
    with pytest.raises(AiBatchCorruptError, match="does not match"):
        store.get("enrich")


def test_local_store_returns_none_for_a_missing_record_and_guards_cleanup(
    tmp_path: Path,
) -> None:
    store = LocalAiBatchStore(tmp_path)
    assert store.get("missing") is None
    with pytest.raises(AiBatchNotFoundError):
        store.cleanup("missing", config_fingerprint="fp-1", fencing_token=0)

    store.create_prepared(_record())
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    with pytest.raises(AiBatchInvalidTransitionError, match="only an applied"):
        store.cleanup("enrich", config_fingerprint="fp-1", fencing_token=prepared.fencing_token)


def test_local_store_rejects_invalid_initial_state_and_record_shapes(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    with pytest.raises(AiBatchInvalidTransitionError, match="start in prepared"):
        store.create_prepared(replace(_record(), state="submitting"))
    with pytest.raises(AiBatchCorruptError, match="missing batch_id"):
        store.create_prepared(replace(_record(), state="accepted"))
    with pytest.raises(AiBatchCorruptError, match="lease owner epoch"):
        store.create_prepared(
            replace(
                _record(),
                lease=AiBatchLease(
                    "worker|epoch=2|token=" + "a" * 32,
                    "2026-12-21T00:00:00+00:00",
                ),
            )
        )


def test_local_store_rejects_malformed_json_during_read_and_update(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    path = tmp_path / ".drt/state/ai-batch/enrich.json"
    path.parent.mkdir(parents=True)
    path.write_text("{")
    with pytest.raises(AiBatchCorruptError, match="is corrupt"):
        store.get("enrich")
    with pytest.raises(AiBatchCorruptError, match="is corrupt"):
        store.create_prepared(_record())


def test_record_json_rejects_invalid_audit_shapes(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    path = tmp_path / ".drt/state/ai-batch/enrich.json"
    saved = json.loads(path.read_text())

    saved["last_applied_identity_count"] = "not-an-int"
    path.write_text(json.dumps(saved))
    with pytest.raises(AiBatchCorruptError, match="identity audit"):
        store.get("enrich")


def test_object_store_get_rejects_a_record_under_the_wrong_sync_path() -> None:
    client = MemoryObjectClient()
    store = ObjectStoreAiBatchStore(client, prefix="team")
    store.create_prepared(_record())
    key = "team/state/ai-batch/enrich.json"
    saved = json.loads(client.objects[key].decode())
    saved["sync_name"] = "other-sync"
    client.objects[key] = json.dumps(saved).encode()
    with pytest.raises(AiBatchCorruptError, match="does not match"):
        store.get("enrich")


def test_concurrent_claim_has_one_winner(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())

    def claim(owner: str) -> str:
        try:
            store.claim(
                "enrich",
                owner=owner,
                lease_seconds=60,
                config_fingerprint="fp-1",
                fencing_token=0,
            )
        except AiBatchLeaseError:
            return "refused"
        return "claimed"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(claim, ("worker-a", "worker-b")))
    assert sorted(results) == ["claimed", "refused"]


def test_record_validation_rejects_unsafe_or_inconsistent_shapes(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    invalid_records = [
        replace(_record(), sync_name=""),
        replace(_record(), config_fingerprint=""),
        replace(_record(), state="not-a-state"),  # type: ignore[arg-type]
        replace(_record(), created_at="not-a-time"),
        replace(_record(), expires_at="2026-12-19T00:00:00+00:00"),
        replace(_record(), batch_id="unexpected"),
        replace(
            _record(),
            custom_id_manifest={
                "different": AiBatchManifestEntry(
                    _custom_id("different", 0), {}, None, "sha256:" + "a" * 64
                )
            },
        ),
        replace(
            _record(),
            custom_id_manifest={
                _custom_id("list", 0): AiBatchManifestEntry(
                    _custom_id("list", 0), {}, [], "sha256:" + "a" * 64
                )
            },
        ),
        replace(
            _record(),
            custom_id_manifest={
                _custom_id("empty", 0): AiBatchManifestEntry(_custom_id("empty", 0), {}, None, "")
            },
        ),
        replace(_record(), lease=AiBatchLease("", "2026-12-21T00:00:00+00:00")),
    ]
    for invalid in invalid_records:
        with pytest.raises(AiBatchCorruptError):
            store.create_prepared(invalid)


def test_record_validation_rejects_fencing_contract_and_audit_shapes(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    invalid_records = [
        replace(_record(), fencing_token=-1),
        replace(_record(), fencing_token=True),  # type: ignore[arg-type]
        replace(_record(), last_applied_run_id=""),
        replace(_record(), last_applied_at="not-a-time"),
        replace(_record(), last_applied_identity_count=-1),
        replace(
            _record(),
            custom_id_manifest={
                _custom_id("json", 0): AiBatchManifestEntry(
                    _custom_id("json", 0), {"email": {1, 2}}, None, "sha256:" + "a" * 64
                )
            },
        ),
    ]
    for invalid in invalid_records:
        with pytest.raises(AiBatchCorruptError):
            store.create_prepared(invalid)


@pytest.mark.parametrize(
    "unsupported",
    [
        ("tuple", ("cursor",)),
        ("set", {"value"}),
        ("bytes", b"value"),
        ("object", object()),
        ("decimal", Decimal("1.0")),
    ],
)
def test_post_mask_rows_and_cursors_reject_non_json_types(
    tmp_path: Path, unsupported: tuple[str, object]
) -> None:
    label, value = unsupported
    row = {"nested": value} if label != "tuple" else {}
    cursor = value if label == "tuple" else None
    with pytest.raises(AiBatchCorruptError, match="unsupported|JSON-safe|bounded string"):
        LocalAiBatchStore(tmp_path).create_prepared(_record_with_entry(row, cursor=cursor))


@pytest.mark.parametrize(
    "cursor",
    [
        True,
        False,
        ["two", "values"],
        {"low": 1, "high": 2},
        math.nan,
        math.inf,
        "x" * (_MAX_CURSOR_STRING_LENGTH + 1),
    ],
)
def test_cursor_is_only_a_bounded_watermark_scalar(tmp_path: Path, cursor: object) -> None:
    with pytest.raises(AiBatchCorruptError, match="cursor"):
        LocalAiBatchStore(tmp_path).create_prepared(_record_with_entry({}, cursor=cursor))


@pytest.mark.parametrize("cursor", [None, "watermark", 42, 1.25])
def test_cursor_accepts_watermark_scalar_types(tmp_path: Path, cursor: object) -> None:
    created = LocalAiBatchStore(tmp_path).create_prepared(_record_with_entry({}, cursor=cursor))
    assert next(iter(created.custom_id_manifest.values())).cursor == cursor


def test_epoch_alias_and_naive_timestamps_are_normalized(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    record = replace(
        _record(),
        created_at="2026-12-20T00:00:00",
        expires_at="2026-12-21T00:00:00",
    )
    store.create_prepared(record)
    prepared = store.get("enrich", config_fingerprint="fp-1")
    assert prepared is not None
    assert prepared.epoch == prepared.fencing_token
    store.claim(
        "enrich",
        owner="worker",
        lease_seconds=60,
        config_fingerprint="fp-1",
        fencing_token=prepared.fencing_token,
        now=datetime(2026, 12, 20),
    )


def test_missing_records_and_transition_guards_fail_closed(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    with pytest.raises(AiBatchNotFoundError):
        store.claim(
            "missing",
            owner="worker",
            lease_seconds=1,
            config_fingerprint="fp-1",
            fencing_token=0,
        )
    with pytest.raises(AiBatchNotFoundError):
        store.update(
            "missing",
            to_state="submitting",
            owner="worker",
            config_fingerprint="fp-1",
            fencing_token=0,
        )
    store.create_prepared(_record())
    with pytest.raises(AiBatchLeaseError):
        store.claim(
            "enrich",
            owner="",
            lease_seconds=1,
            config_fingerprint="fp-1",
            fencing_token=0,
        )
    with pytest.raises(AiBatchLeaseError):
        store.claim(
            "enrich",
            owner="worker",
            lease_seconds=0,
            config_fingerprint="fp-1",
            fencing_token=0,
        )
    with pytest.raises(AiBatchLeaseError):
        store.claim(
            "enrich",
            owner="worker",
            lease_seconds=float("nan"),
            config_fingerprint="fp-1",
            fencing_token=0,
        )
    with pytest.raises(AiBatchLeaseError):
        store.update(
            "enrich",
            to_state="submitting",
            owner="worker",
            config_fingerprint="fp-1",
            fencing_token=0,
        )
    claimed = store.claim(
        "enrich",
        owner="worker",
        lease_seconds=1,
        config_fingerprint="fp-1",
        fencing_token=0,
    )
    with pytest.raises(AiBatchInvalidTransitionError):
        store.update(
            "enrich",
            to_state="accepted",
            owner=_lease_owner(claimed),
            config_fingerprint="fp-1",
            fencing_token=claimed.fencing_token,
        )
    with pytest.raises(AiBatchInvalidTransitionError):
        store.update(
            "enrich",
            to_state="submitting",
            owner=_lease_owner(claimed),
            config_fingerprint="fp-1",
            fencing_token=claimed.fencing_token,
            batch_id="wrong-state",
        )
    with pytest.raises(AiBatchLeaseError):
        store.update(
            "enrich",
            to_state="submitting",
            owner=_lease_owner(claimed),
            config_fingerprint="fp-1",
            fencing_token=claimed.fencing_token,
            now=_FrozenDatetime.now(timezone.utc) + timedelta(seconds=2),
        )


def test_json_shapes_and_path_identity_are_strict(tmp_path: Path) -> None:
    path = tmp_path / ".drt/state/ai-batch/enrich.json"
    path.parent.mkdir(parents=True)
    base = {
        "schema_version": 1,
        "sync_name": "enrich",
        "run_id": "run-1",
        "config_fingerprint": "fp-1",
        "state": "prepared",
        "created_at": "2026-12-20T00:00:00+00:00",
        "expires_at": "2026-12-21T00:00:00+00:00",
        "fencing_token": 0,
        "custom_id_secret": _SECRET,
        "updated_at": None,
        "batch_id": None,
        "lease": None,
        "custom_id_manifest": {},
        "last_applied_run_id": None,
        "last_applied_at": None,
        "last_applied_batch_id": None,
        "last_applied_identity_count": 0,
        "last_applied_identity_digest": "sha256:" + hashlib.sha256(b"").hexdigest(),
        "audit_trail": [],
    }
    for value in ([], {**base, "custom_id_manifest": []}):
        path.write_text(json.dumps(value))
        with pytest.raises(AiBatchCorruptError):
            LocalAiBatchStore(tmp_path).get("enrich")

    bad_entry = {**base, "custom_id_manifest": {"id": {"wrong": True}}}
    path.write_text(json.dumps(bad_entry))
    with pytest.raises(AiBatchCorruptError):
        LocalAiBatchStore(tmp_path).get("enrich")

    bad_lease = {**base, "lease": {"owner": "worker"}}
    path.write_text(json.dumps(bad_lease))
    with pytest.raises(AiBatchCorruptError):
        LocalAiBatchStore(tmp_path).get("enrich")

    path.unlink()
    LocalAiBatchStore(tmp_path).create_prepared(_record())
    saved = json.loads(path.read_text())
    saved["sync_name"] = "another-sync"
    path.write_text(json.dumps(saved))
    with pytest.raises(AiBatchCorruptError):
        LocalAiBatchStore(tmp_path).claim(
            "enrich",
            owner="worker",
            lease_seconds=60,
            config_fingerprint="fp-1",
            fencing_token=0,
        )


@pytest.mark.parametrize("unknown_first", [False, True])
def test_late_update_of_an_ambiguous_submission_never_expires_it(
    tmp_path: Path, unknown_first: bool
) -> None:
    """Expiry would allow recycling, and so a second paid submission."""
    start = datetime.fromisoformat("2026-12-20T00:00:00+00:00")
    after_record_expiry = start + timedelta(days=4)
    for store in _stores(tmp_path):
        store.create_prepared(_record())
        prepared = store.get("enrich", config_fingerprint="fp-1")
        assert prepared is not None
        current = store.claim(
            "enrich",
            owner="worker",
            lease_seconds=60,
            config_fingerprint="fp-1",
            fencing_token=prepared.fencing_token,
            now=start,
        )
        owner = _lease_owner(current)
        for state in ("submitting", "submission_unknown")[: 2 if unknown_first else 1]:
            current = store.transition(
                "enrich",
                to_state=state,  # type: ignore[arg-type]
                owner=owner,
                config_fingerprint="fp-1",
                fencing_token=current.fencing_token,
                now=start,
            )

        with pytest.raises((AiBatchInvalidTransitionError, AiBatchLeaseError)):
            store.transition(
                "enrich",
                to_state="accepted",
                owner=owner,
                config_fingerprint="fp-1",
                fencing_token=current.fencing_token,
                batch_id="batch-1",
                now=after_record_expiry,
            )

        saved = store.get("enrich", config_fingerprint="fp-1")
        assert saved is not None
        assert saved.state == "submission_unknown"


def test_claim_of_expired_record_with_active_submitting_lease_blocks_reuse(
    tmp_path: Path,
) -> None:
    start = datetime.fromisoformat("2026-12-20T00:00:00+00:00")
    late = start + timedelta(days=4)
    for store in _stores(tmp_path):
        store.create_prepared(_record())
        prepared = store.get("enrich", config_fingerprint="fp-1")
        assert prepared is not None
        current = store.claim(
            "enrich",
            owner="worker",
            lease_seconds=30 * 86400,
            config_fingerprint="fp-1",
            fencing_token=prepared.fencing_token,
            now=start,
        )
        current = store.transition(
            "enrich",
            to_state="submitting",
            owner=_lease_owner(current),
            config_fingerprint="fp-1",
            fencing_token=current.fencing_token,
            now=start,
        )

        with pytest.raises(AiBatchInvalidTransitionError, match="submission_unknown"):
            store.claim(
                "enrich",
                owner="recovery",
                lease_seconds=60,
                config_fingerprint="fp-1",
                fencing_token=current.fencing_token,
                now=late,
            )

        saved = store.get("enrich", config_fingerprint="fp-1")
        assert saved is not None and saved.state == "submission_unknown"
        with pytest.raises(AiBatchAlreadyExistsError):
            store.create_prepared(_record("run-2"))


def test_deeply_nested_row_is_a_controlled_error(tmp_path: Path) -> None:
    nested: object = "x"
    for _ in range(5000):
        nested = [nested]
    record = _record()
    entry = next(iter(record.custom_id_manifest.values()))
    deep = replace(
        record,
        custom_id_manifest={entry.custom_id: replace(entry, post_mask_row={"payload": nested})},
    )
    for store in _stores(tmp_path):
        with pytest.raises(AiBatchCorruptError, match="nested deeper"):
            store.create_prepared(deep)
        assert store.get("enrich", config_fingerprint="fp-1") is None


def test_deeply_nested_stored_sidecar_is_reported_as_corrupt() -> None:
    body = b"[" * 200_000 + b"]" * 200_000
    with pytest.raises(AiBatchCorruptError):
        ObjectStoreAiBatchStore._decode(body)
