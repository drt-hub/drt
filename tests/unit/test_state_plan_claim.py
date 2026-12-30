"""Tests for the additive shared plan-claim capability (#1245)."""

from __future__ import annotations

import json
import threading

import pytest

from drt.state._objectstore import ObjectClient, ObjectPreconditionError, Token
from drt.state.plan_claim import (
    ObjectStorePlanClaimStore,
    PlanClaimAlreadyExists,
    PlanClaimError,
    PlanClaimStore,
)


class FakeObjectClient:
    """Small conditional object store fake covering both read and create paths."""

    def __init__(self) -> None:
        self.objects: dict[str, tuple[bytes, int]] = {}
        self.fail_read = False
        self.fail_write = False
        self._lock = threading.Lock()

    def read_for_update(self, key: str) -> tuple[bytes | None, Token]:
        if self.fail_read:
            raise OSError("object store unavailable")
        with self._lock:
            current = self.objects.get(key)
            return (current[0], current[1]) if current else (None, 0)

    def write_if(self, key: str, body: bytes, token: Token) -> Token:
        if self.fail_write:
            raise OSError("object store unavailable")
        with self._lock:
            current = self.objects.get(key)
            if (current[1] if current else 0) != token:
                raise ObjectPreconditionError("stale object")
            generation = token + 1
            self.objects[key] = (body, generation)
            return generation

    def list_keys(self, _prefix: str) -> list[str]:
        return list(self.objects)


class NonConformingFakeObjectClient(FakeObjectClient):
    """Fake endpoint that ignores the create-only conditional token."""

    def write_if(self, key: str, body: bytes, token: Token) -> Token:
        current = self.objects.get(key)
        if token not in (None, 0) and (current[1] if current else 0) != token:
            raise ObjectPreconditionError("stale object")
        generation = (current[1] if current else 0) + 1
        self.objects[key] = (body, generation)
        return generation


def test_fake_object_client_supports_single_use_claim_lifecycle() -> None:
    client = FakeObjectClient()
    store = ObjectStorePlanClaimStore(client, prefix="production")
    claim = {
        "plan_id": "plan-0123456789abcdef",
        "sync": "orders",
        "run_id": "run-1",
        "state": "pending",
        "claimed_at": "2026-12-29T00:00:00+00:00",
    }

    assert isinstance(client, ObjectClient)
    assert isinstance(store, PlanClaimStore)
    assert store.read(claim["plan_id"]) is None
    store.create(claim)
    assert store.read(claim["plan_id"]) == claim

    with pytest.raises(PlanClaimAlreadyExists):
        store.create(claim)

    store.finish(claim["plan_id"], "failed")
    finished = store.read(claim["plan_id"])
    assert finished is not None
    assert finished["state"] == "failed"
    assert "finished_at" in finished
    assert store.location(claim["plan_id"]) == (
        "production/applied_plans/plan-0123456789abcdef.json"
    )


def test_non_conforming_store_is_rejected_after_create_probe() -> None:
    client = NonConformingFakeObjectClient()
    store = ObjectStorePlanClaimStore(client)

    with pytest.raises(PlanClaimError, match="accepted a second conditional create"):
        store.create({"plan_id": "plan-0123456789abcdef", "state": "pending"})


def test_shared_claim_read_and_write_errors_are_not_empty_or_local_fallbacks() -> None:
    client = FakeObjectClient()
    store = ObjectStorePlanClaimStore(client)
    client.fail_read = True
    with pytest.raises(OSError, match="unavailable"):
        store.read("plan-0123456789abcdef")

    client.fail_read = False
    client.fail_write = True
    with pytest.raises(OSError, match="unavailable"):
        store.create({"plan_id": "plan-0123456789abcdef", "state": "pending"})
    assert client.objects == {}


def test_corrupt_shared_claim_fails_closed() -> None:
    client = FakeObjectClient()
    client.objects["applied_plans/plan-0123456789abcdef.json"] = (b"[]", 1)
    store = ObjectStorePlanClaimStore(client)

    with pytest.raises(PlanClaimError, match="JSON object"):
        store.read("plan-0123456789abcdef")


@pytest.mark.parametrize("body", [b"{", b"\xff"])
def test_malformed_shared_claim_fails_closed(body: bytes) -> None:
    client = FakeObjectClient()
    client.objects["applied_plans/plan-0123456789abcdef.json"] = (body, 1)
    store = ObjectStorePlanClaimStore(client)

    with pytest.raises(PlanClaimError, match="valid JSON"):
        store.read("plan-0123456789abcdef")


@pytest.mark.parametrize(
    "claim",
    [
        {"plan_id": "plan-0123456789abcdef", "value": object()},
        {"plan_id": "plan-0123456789abcdef", "value": float("nan")},
    ],
)
def test_non_serializable_shared_claim_is_rejected(claim: dict[str, object]) -> None:
    client = FakeObjectClient()
    store = ObjectStorePlanClaimStore(client)

    with pytest.raises(PlanClaimError, match="not JSON-serializable"):
        store.create(claim)
    assert client.objects == {}


def test_shared_claim_create_requires_a_plan_id() -> None:
    store = ObjectStorePlanClaimStore(FakeObjectClient())

    with pytest.raises(PlanClaimError, match="has no plan_id"):
        store.create({"state": "pending"})


def test_shared_claim_finish_fails_if_the_object_disappeared() -> None:
    store = ObjectStorePlanClaimStore(FakeObjectClient())

    with pytest.raises(PlanClaimError, match="disappeared"):
        store.finish("plan-0123456789abcdef", "failed")


def test_shared_claim_finish_rejects_a_concurrent_change() -> None:
    client = FakeObjectClient()
    store = ObjectStorePlanClaimStore(client)
    claim = {"plan_id": "plan-0123456789abcdef", "state": "pending"}
    store.create(claim)
    original = client.write_if

    def race(key: str, body: bytes, token: Token) -> Token:
        client.objects[key] = (b'{"state":"changed"}', token + 1)
        return original(key, body, token)

    setattr(client, "write_if", race)
    with pytest.raises(PlanClaimError, match="changed before finalization"):
        store.finish(claim["plan_id"], "failed")


def test_fake_object_client_conditional_create_loses_race() -> None:
    client = FakeObjectClient()
    store = ObjectStorePlanClaimStore(client)
    original = client.write_if
    calls = 0

    def race(key: str, body: bytes, token: Token) -> Token:
        nonlocal calls
        calls += 1
        if calls == 1:
            client.objects[key] = (json.dumps({"plan_id": "other"}).encode(), 1)
            raise ObjectPreconditionError("lost race")
        return original(key, body, token)

    setattr(client, "write_if", race)
    with pytest.raises(PlanClaimAlreadyExists):
        store.create({"plan_id": "plan-0123456789abcdef", "state": "pending"})
