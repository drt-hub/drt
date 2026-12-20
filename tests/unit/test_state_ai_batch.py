"""Tests for the fail-closed durable Anthropic batch sidecar."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from drt.state._objectstore import ObjectPreconditionError, ObjectStoreAiBatchStore
from drt.state.ai_batch import (
    AiBatchAlreadyExistsError,
    AiBatchCorruptError,
    AiBatchFingerprintMismatchError,
    AiBatchInvalidTransitionError,
    AiBatchLease,
    AiBatchLeaseError,
    AiBatchManifestEntry,
    AiBatchNotFoundError,
    AiBatchRecord,
    LocalAiBatchStore,
)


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


def _record() -> AiBatchRecord:
    return AiBatchRecord(
        sync_name="enrich",
        run_id="run-1",
        config_fingerprint="fp-1",
        state="prepared",
        created_at="2026-12-20T00:00:00+00:00",
        expires_at="2026-12-21T00:00:00+00:00",
        custom_id_manifest={
            "run-1_0_abc": AiBatchManifestEntry(
                custom_id="run-1_0_abc",
                post_mask_row={"customer_id": "hashed-id", "email": "masked@example.test"},
                cursor="2026-12-20T00:00:00+00:00",
                identity_hash="sha256:identity",
            )
        },
    )


def _stores(tmp_path: Path):
    yield LocalAiBatchStore(tmp_path)
    yield ObjectStoreAiBatchStore(MemoryObjectClient(), prefix="team")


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

    claimed = store.claim(
        "enrich",
        owner="worker-a",
        lease_seconds=60,
        config_fingerprint="fp-1",
        now=datetime(2026, 12, 20, tzinfo=timezone.utc),
    )
    assert claimed.state == "prepared"
    for state in ("submitting", "accepted", "in_progress", "ended", "applied"):
        claimed = store.transition(
            "enrich",
            to_state=state,  # type: ignore[arg-type]
            owner="worker-a",
            config_fingerprint="fp-1",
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
    assert "masked@example.test" not in json.dumps(recovered.__dict__)
    assert "prompt" not in json.dumps(recovered.__dict__)
    assert "api_key" not in json.dumps(recovered.__dict__)
    assert store.cleanup("enrich", config_fingerprint="fp-1").custom_id_manifest == {}


def test_local_record_survives_a_new_store_instance_and_rejects_duplicate_create(
    tmp_path: Path,
) -> None:
    LocalAiBatchStore(tmp_path).create_prepared(_record())
    resumed = LocalAiBatchStore(tmp_path).get("enrich", config_fingerprint="fp-1")
    assert resumed is not None
    assert resumed.custom_id_manifest["run-1_0_abc"].post_mask_row["email"] == "masked@example.test"
    with pytest.raises(AiBatchAlreadyExistsError):
        LocalAiBatchStore(tmp_path).create_prepared(_record())


def test_stale_lease_can_be_reclaimed_but_active_lease_refuses_second_owner(
    tmp_path: Path,
) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    first = datetime(2026, 12, 20, tzinfo=timezone.utc)
    store.claim("enrich", owner="first", lease_seconds=10, config_fingerprint="fp-1", now=first)
    with pytest.raises(AiBatchLeaseError):
        store.claim(
            "enrich",
            owner="second",
            lease_seconds=10,
            config_fingerprint="fp-1",
            now=first + timedelta(seconds=5),
        )
    reclaimed = store.claim(
        "enrich",
        owner="second",
        lease_seconds=10,
        config_fingerprint="fp-1",
        now=first + timedelta(seconds=11),
    )
    assert reclaimed.lease == AiBatchLease("second", "2026-12-20T00:00:21+00:00")


def test_fingerprint_mismatch_is_a_hard_recovery_failure(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    with pytest.raises(AiBatchFingerprintMismatchError):
        store.get("enrich", config_fingerprint="changed")
    with pytest.raises(AiBatchFingerprintMismatchError):
        store.claim("enrich", owner="worker", lease_seconds=30, config_fingerprint="changed")


def test_submission_unknown_is_blocking_and_never_reinterpreted(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())
    store.claim("enrich", owner="worker", lease_seconds=60, config_fingerprint="fp-1")
    unknown = store.transition(
        "enrich",
        to_state="submitting",
        owner="worker",
        config_fingerprint="fp-1",
    )
    assert unknown.state == "submitting"
    unknown = store.transition(
        "enrich",
        to_state="submission_unknown",
        owner="worker",
        config_fingerprint="fp-1",
    )
    assert unknown.state == "submission_unknown"
    with pytest.raises(AiBatchInvalidTransitionError):
        store.claim("enrich", owner="recovery", lease_seconds=60, config_fingerprint="fp-1")
    with pytest.raises(AiBatchInvalidTransitionError):
        store.transition(
            "enrich",
            to_state="accepted",
            owner="worker",
            config_fingerprint="fp-1",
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


def test_sensitive_manifest_fields_and_invalid_custom_ids_are_rejected(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    sensitive = _record()
    sensitive = AiBatchRecord(
        **{
            **sensitive.__dict__,
            "custom_id_manifest": {
                "run-1_0_abc": AiBatchManifestEntry(
                    "run-1_0_abc",
                    {"api_key": "secret", "name": "masked"},
                    None,
                    "hash",
                )
            },
        }
    )
    with pytest.raises(AiBatchCorruptError):
        store.create_prepared(sensitive)

    invalid = _record()
    invalid = AiBatchRecord(
        **{
            **invalid.__dict__,
            "custom_id_manifest": {
                "not valid": AiBatchManifestEntry("not valid", {}, None, "hash")
            },
        }
    )
    with pytest.raises(AiBatchCorruptError):
        store.create_prepared(invalid)


def test_concurrent_claim_has_one_winner(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    store.create_prepared(_record())

    def claim(owner: str) -> str:
        try:
            store.claim("enrich", owner=owner, lease_seconds=60, config_fingerprint="fp-1")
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
            custom_id_manifest={"different": AiBatchManifestEntry("run-1_0_abc", {}, None, "hash")},
        ),
        replace(
            _record(),
            custom_id_manifest={"run-1_0_abc": AiBatchManifestEntry("run-1_0_abc", {}, [], "hash")},
        ),
        replace(
            _record(),
            custom_id_manifest={"run-1_0_abc": AiBatchManifestEntry("run-1_0_abc", {}, None, "")},
        ),
        replace(_record(), lease=AiBatchLease("", "2026-12-21T00:00:00+00:00")),
    ]
    for invalid in invalid_records:
        with pytest.raises(AiBatchCorruptError):
            store.create_prepared(invalid)


def test_missing_records_and_transition_guards_fail_closed(tmp_path: Path) -> None:
    store = LocalAiBatchStore(tmp_path)
    with pytest.raises(AiBatchNotFoundError):
        store.claim("missing", owner="worker", lease_seconds=1, config_fingerprint="fp-1")
    with pytest.raises(AiBatchNotFoundError):
        store.update("missing", to_state="submitting", owner="worker", config_fingerprint="fp-1")
    store.create_prepared(_record())
    with pytest.raises(AiBatchLeaseError):
        store.claim("enrich", owner="", lease_seconds=1, config_fingerprint="fp-1")
    with pytest.raises(AiBatchLeaseError):
        store.claim("enrich", owner="worker", lease_seconds=0, config_fingerprint="fp-1")
    with pytest.raises(AiBatchLeaseError):
        store.claim("enrich", owner="worker", lease_seconds=float("nan"), config_fingerprint="fp-1")
    with pytest.raises(AiBatchLeaseError):
        store.update("enrich", to_state="submitting", owner="worker", config_fingerprint="fp-1")
    store.claim("enrich", owner="worker", lease_seconds=1, config_fingerprint="fp-1")
    with pytest.raises(AiBatchInvalidTransitionError):
        store.update("enrich", to_state="accepted", owner="worker", config_fingerprint="fp-1")
    with pytest.raises(AiBatchInvalidTransitionError):
        store.update(
            "enrich",
            to_state="submitting",
            owner="worker",
            config_fingerprint="fp-1",
            batch_id="wrong-state",
        )
    with pytest.raises(AiBatchLeaseError):
        store.update(
            "enrich",
            to_state="submitting",
            owner="worker",
            config_fingerprint="fp-1",
            now=datetime.now(timezone.utc) + timedelta(seconds=2),
        )


def test_json_shapes_and_path_identity_are_strict(tmp_path: Path) -> None:
    path = tmp_path / ".drt/state/ai-batch/enrich.json"
    path.parent.mkdir(parents=True)
    base = {
        "sync_name": "enrich",
        "run_id": "run-1",
        "config_fingerprint": "fp-1",
        "state": "prepared",
        "created_at": "2026-12-20T00:00:00+00:00",
        "expires_at": "2026-12-21T00:00:00+00:00",
        "updated_at": None,
        "batch_id": None,
        "lease": None,
        "custom_id_manifest": {},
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
            "enrich", owner="worker", lease_seconds=60, config_fingerprint="fp-1"
        )
