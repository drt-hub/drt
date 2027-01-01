"""Durable, sync-scoped state for the AI enrichment cache (#1406).

This is deliberately an additive capability.  The frozen ``StateStore``
Protocol remains the run-state surface; ``AiCacheStore`` is supplied by the
state factory only for backends that can make its read-modify-write atomic.
"""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol, runtime_checkable
from urllib.parse import quote

from drt.state._atomic import atomic_write_json
from drt.state._filelock import advisory_lock


@dataclass(frozen=True)
class AiCacheEntry:
    """One validated model result and the fingerprint that produced it."""

    fingerprint: str
    output: dict[str, Any]
    cached_at: str
    # Additive provenance fields. Defaults keep old constructors and sidecars
    # readable; old entries deliberately produce null metadata rather than
    # becoming cache misses.
    ai_provider: str | None = None
    ai_model: str | None = None
    ai_template_hash: str | None = None
    ai_generated_at: str | None = None


@runtime_checkable
class AiCacheStore(Protocol):
    """Atomic per-sync cache capability for ``sync.ai.skip_unchanged``."""

    def get(
        self, sync_name: str, identity: str, *, ttl_seconds: float | None
    ) -> AiCacheEntry | None: ...

    def put(self, sync_name: str, identity: str, entry: AiCacheEntry) -> None: ...

    def put_many(self, sync_name: str, entries: dict[str, AiCacheEntry]) -> None: ...

    def prune(self, sync_name: str, identities: set[str]) -> None: ...

    def reset(self, sync_name: str) -> bool: ...


def _decode_entries(value: Any) -> dict[str, AiCacheEntry]:
    if not isinstance(value, dict):
        return {}
    entries: dict[str, AiCacheEntry] = {}
    for identity, raw in value.items():
        if not isinstance(identity, str) or not isinstance(raw, dict):
            continue
        fingerprint = raw.get("fingerprint")
        output = raw.get("output")
        cached_at = raw.get("cached_at")
        if isinstance(fingerprint, str) and isinstance(output, dict) and isinstance(cached_at, str):
            entries[identity] = AiCacheEntry(
                fingerprint,
                output,
                cached_at,
                raw.get("ai_provider") if isinstance(raw.get("ai_provider"), str) else None,
                raw.get("ai_model") if isinstance(raw.get("ai_model"), str) else None,
                (
                    raw.get("ai_template_hash")
                    if isinstance(raw.get("ai_template_hash"), str)
                    else None
                ),
                (
                    raw.get("ai_generated_at")
                    if isinstance(raw.get("ai_generated_at"), str)
                    else None
                ),
            )
    return entries


def _entry_expired(entry: AiCacheEntry, ttl_seconds: float | None) -> bool:
    if ttl_seconds is None:
        return False
    try:
        cached_at = datetime.fromisoformat(entry.cached_at)
    except ValueError:
        return True
    if cached_at.tzinfo is None:
        cached_at = cached_at.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - cached_at).total_seconds() >= ttl_seconds


class LocalAiCacheStore:
    """Atomic JSON sidecars under ``.drt/state/ai/<encoded-sync>.json``."""

    def __init__(self, project_dir: Path = Path(".")) -> None:
        self._directory = project_dir / ".drt" / "state" / "ai"
        self._lock = threading.Lock()

    def _path(self, sync_name: str) -> Path:
        # Sync names are validated as identifiers by config loading, but cache
        # stores are also usable directly by library callers. Percent-encoding
        # is injective, including for names containing path separators, so two
        # syncs can never silently share a sidecar.
        encoded_name = quote(sync_name, safe="-_.~")
        return self._directory / f"{encoded_name}.json"

    def _load(self, path: Path, *, tolerate_errors: bool = True) -> dict[str, AiCacheEntry]:
        try:
            with path.open() as handle:
                return _decode_entries(json.load(handle))
        except FileNotFoundError:
            # A cache sidecar can disappear between checking and opening it.
            return {}
        except (OSError, json.JSONDecodeError, UnicodeDecodeError):
            if not tolerate_errors:
                raise
            # Corrupt sidecar state is tolerated by read-modify-write
            # operations, preserving their best-effort cache semantics.
            return {}

    def get(
        self, sync_name: str, identity: str, *, ttl_seconds: float | None
    ) -> AiCacheEntry | None:
        path = self._path(sync_name)
        with self._lock:
            entry = self._load(path, tolerate_errors=False).get(identity)
        if entry is None or _entry_expired(entry, ttl_seconds):
            return None
        return entry

    def put(self, sync_name: str, identity: str, entry: AiCacheEntry) -> None:
        self.put_many(sync_name, {identity: entry})

    def put_many(self, sync_name: str, updates: dict[str, AiCacheEntry]) -> None:
        if not updates:
            return
        path = self._path(sync_name)
        with advisory_lock(path):
            with self._lock:
                entries = self._load(path)
                entries.update(updates)
                atomic_write_json(path, {key: vars(value) for key, value in entries.items()})

    def prune(self, sync_name: str, identities: set[str]) -> None:
        path = self._path(sync_name)
        if not path.exists():
            return
        with advisory_lock(path):
            with self._lock:
                entries = self._load(path, tolerate_errors=False)
                kept = {key: value for key, value in entries.items() if key in identities}
                if kept != entries:
                    atomic_write_json(path, {key: vars(value) for key, value in kept.items()})

    def reset(self, sync_name: str) -> bool:
        path = self._path(sync_name)
        if not path.exists():
            return False
        with advisory_lock(path):
            with self._lock:
                try:
                    path.unlink()
                except FileNotFoundError:
                    return False
                return True
