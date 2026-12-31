"""Tests for the additive AI cache sidecar capability."""

from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from drt.state._objectstore import ObjectStoreAiCacheStore
from drt.state.ai import AiCacheEntry, LocalAiCacheStore
from drt.state.errors import StateContentionError


def _entry(label: str = "safe", *, age: timedelta = timedelta(0)) -> AiCacheEntry:
    cached_at = datetime.now(timezone.utc) - age
    return AiCacheEntry("fingerprint", {"label": label}, cached_at.isoformat())


def test_local_cache_round_trips_prunes_and_resets(tmp_path: Path) -> None:
    store = LocalAiCacheStore(tmp_path)
    first = _entry()
    store.put("enrich", "one", first)
    store.put("enrich", "two", _entry("two"))

    assert store.get("enrich", "one", ttl_seconds=None) == first
    store.prune("enrich", {"two"})
    assert store.get("enrich", "one", ttl_seconds=None) is None
    assert store.get("enrich", "two", ttl_seconds=None) is not None
    assert store.reset("enrich") is True
    assert store.reset("enrich") is False


def test_local_cache_uses_distinct_sidecars_for_previously_colliding_names(
    tmp_path: Path,
) -> None:
    store = LocalAiCacheStore(tmp_path)
    slash_name = "team/users"
    backslash_name = r"team\users"
    slash_entry = _entry("slash")
    backslash_entry = _entry("backslash")

    store.put(slash_name, "one", slash_entry)
    store.put(backslash_name, "two", backslash_entry)

    assert store.get(slash_name, "one", ttl_seconds=None) == slash_entry
    assert store.get(backslash_name, "two", ttl_seconds=None) == backslash_entry
    assert len(list((tmp_path / ".drt/state/ai").glob("*.json"))) == 2


def test_local_cache_get_raises_for_corrupt_state_but_missing_is_a_miss(tmp_path: Path) -> None:
    store = LocalAiCacheStore(tmp_path)
    store.put("enrich", "one", _entry(age=timedelta(hours=2)))
    assert store.get("enrich", "one", ttl_seconds=3600) is None

    path = tmp_path / ".drt/state/ai/enrich.json"
    path.write_text("not-json")
    with pytest.raises(json.JSONDecodeError):
        store.get("enrich", "one", ttl_seconds=None)

    path.unlink()
    assert store.get("enrich", "one", ttl_seconds=None) is None


def test_local_cache_prune_raises_for_corrupt_state_without_overwriting(
    tmp_path: Path,
) -> None:
    store = LocalAiCacheStore(tmp_path)
    store.put("enrich", "one", _entry())
    path = tmp_path / ".drt/state/ai/enrich.json"
    path.write_text("not-json")

    with pytest.raises(json.JSONDecodeError):
        store.prune("enrich", set())

    assert path.read_text() == "not-json"
    LocalAiCacheStore(tmp_path).prune("missing", set())


def test_local_cache_ignores_malformed_entries_and_timestamps(tmp_path: Path) -> None:
    path = tmp_path / ".drt/state/ai/enrich.json"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                "not-a-record": [],
                "bad-output": {"fingerprint": "fp", "output": [], "cached_at": "now"},
                "bad-time": {"fingerprint": "fp", "output": {}, "cached_at": "now"},
                "naive-time": {
                    "fingerprint": "fp",
                    "output": {},
                    "cached_at": "2020-01-01T00:00:00",
                },
            }
        )
    )

    store = LocalAiCacheStore(tmp_path)
    assert store.get("enrich", "not-a-record", ttl_seconds=None) is None
    assert store.get("enrich", "bad-output", ttl_seconds=None) is None
    assert store.get("enrich", "bad-time", ttl_seconds=1) is None
    assert store.get("enrich", "naive-time", ttl_seconds=1) is None


def test_local_cache_non_object_root_is_a_miss(tmp_path: Path) -> None:
    path = tmp_path / ".drt/state/ai/enrich.json"
    path.parent.mkdir(parents=True)
    path.write_text("[]")
    assert LocalAiCacheStore(tmp_path).get("enrich", "one", ttl_seconds=None) is None


def test_old_cache_entries_load_with_null_ai_provenance_without_missing(tmp_path: Path) -> None:
    path = tmp_path / ".drt/state/ai/enrich.json"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps(
            {
                "one": {
                    "fingerprint": "fingerprint",
                    "output": {"label": "safe"},
                    "cached_at": datetime.now(timezone.utc).isoformat(),
                }
            }
        )
    )

    entry = LocalAiCacheStore(tmp_path).get("enrich", "one", ttl_seconds=None)
    assert entry is not None
    assert entry.output == {"label": "safe"}
    assert entry.ai_provider is None
    assert entry.ai_model is None
    assert entry.ai_template_hash is None
    assert entry.ai_generated_at is None


def test_local_cache_writes_through_atomic_replace(tmp_path: Path) -> None:
    store = LocalAiCacheStore(tmp_path)
    with patch("drt.state._atomic.os.replace", wraps=os.replace) as replace:
        store.put("enrich", "one", _entry())
    assert replace.call_count == 1


def test_local_cache_reset_tolerates_a_concurrent_unlink(tmp_path: Path) -> None:
    store = LocalAiCacheStore(tmp_path)
    store.put("enrich", "one", _entry())
    with patch.object(Path, "unlink", side_effect=FileNotFoundError):
        assert store.reset("enrich") is False


def test_local_cache_concurrent_puts_retain_every_identity(tmp_path: Path) -> None:
    store = LocalAiCacheStore(tmp_path)
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda index: store.put("enrich", str(index), _entry(str(index))), range(32)))

    path = tmp_path / ".drt/state/ai/enrich.json"
    saved = json.loads(path.read_text())
    assert set(saved) == {str(index) for index in range(32)}


class _ObjectClient:
    def __init__(self, *, conflicts: int = 0, always_conflict: bool = False) -> None:
        self.body: bytes | None = None
        self.generation = 0
        self.conflicts = conflicts
        self.always_conflict = always_conflict

    def read_for_update(self, key: str) -> tuple[bytes | None, int]:
        del key
        return self.body, self.generation

    def write_if(self, key: str, body: bytes, token: int) -> int:
        del key
        if self.always_conflict or self.conflicts:
            self.conflicts -= 1
            from drt.state._objectstore import ObjectPreconditionError

            raise ObjectPreconditionError("raced")
        if token != self.generation:
            from drt.state._objectstore import ObjectPreconditionError

            raise ObjectPreconditionError("stale")
        self.generation += 1
        self.body = body
        return self.generation

    def list_keys(self, prefix: str) -> list[str]:
        del prefix
        return []


def test_object_cache_conditionally_retries_and_prunes() -> None:
    client = _ObjectClient(conflicts=2)
    store = ObjectStoreAiCacheStore(client, prefix="team")
    with patch("drt.state._objectstore.time.sleep"):
        store.put("enrich", "one", _entry())
    assert store.get("enrich", "one", ttl_seconds=None) is not None
    store.prune("enrich", set())
    assert store.get("enrich", "one", ttl_seconds=None) is None
    assert store.reset("enrich") is False


def test_object_cache_contention_is_bounded() -> None:
    client = _ObjectClient(always_conflict=True)
    store = ObjectStoreAiCacheStore(client)
    with (
        patch("drt.state._objectstore.time.sleep"),
        patch("drt.state._objectstore.ObjectStoreAiCacheStore.MAX_WRITE_ATTEMPTS", 2),
    ):
        try:
            store.put("enrich", "one", _entry())
        except StateContentionError:
            pass
        else:  # pragma: no cover - assertion branch
            raise AssertionError("cache writes must stop after bounded contention")


def test_object_cache_get_raises_for_corruption_and_outage_but_not_found_is_a_miss() -> None:
    client = _ObjectClient()
    client.body = b"not-json"
    store = ObjectStoreAiCacheStore(client)
    with pytest.raises(json.JSONDecodeError):
        store.get("enrich", "one", ttl_seconds=None)

    client.body = None
    assert store.get("enrich", "one", ttl_seconds=None) is None

    class BrokenClient(_ObjectClient):
        def read_for_update(self, key: str) -> tuple[bytes | None, int]:
            del key
            raise OSError("remote read failed")

    with pytest.raises(OSError, match="remote read failed"):
        ObjectStoreAiCacheStore(BrokenClient()).get("enrich", "one", ttl_seconds=None)


def test_object_cache_prune_raises_for_corrupt_state_without_overwriting() -> None:
    client = _ObjectClient()
    client.body = b"not-json"
    store = ObjectStoreAiCacheStore(client)

    with pytest.raises(json.JSONDecodeError):
        store.prune("enrich", set())

    assert client.body == b"not-json"
    client.body = None
    store.prune("missing", set())
