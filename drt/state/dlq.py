"""Dead Letter Queue store — persist records that failed during load (#278).

When a sync sets ``sync.dlq.enabled: true``, each per-record load failure
is routed to ``.drt/dlq/<sync_name>.jsonl`` (one JSON object per line).
``drt retry <sync>`` replays the queue; ``drt status`` reports its depth.

The store lives next to ``state.json`` and ``history/`` under the same
``.drt`` directory so a project's local state stays self-contained.

Privacy note
------------

Unlike :class:`~drt.destinations.row_errors.RowError` — which deliberately
keeps only a 200-char ``record_preview`` to avoid logging PII — the DLQ
persists the **full** record so it can be replayed verbatim. That is why
DLQ is opt-in per sync (see ``DLQConfig``): writing complete rows to disk
is a privacy decision the operator makes explicitly, not a default.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import tempfile
import threading
import uuid
from base64 import b64encode
from collections.abc import Collection, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol, cast, runtime_checkable
from uuid import UUID

from drt.state._atomic import _fsync_parent_directory
from drt.state._filelock import advisory_lock


def is_delivery_unknown_message(message: str) -> bool:
    """Recognize the stable delivery-unknown wording stored in a DLQ."""
    normalized = message.casefold()
    return (
        "delivery is unknown" in normalized
        or "delivery-unknown" in normalized
        or "delivery unknown" in normalized
    )


def count_delivery_unknown_lines(lines: Iterable[str]) -> int:
    """Count delivery-unknown JSONL entries without decoding their records."""
    count = 0
    for raw_line in lines:
        if not raw_line.strip():
            continue
        try:
            error_message = json.loads(raw_line).get("error_message", "")
        except (json.JSONDecodeError, AttributeError):
            continue
        if is_delivery_unknown_message(str(error_message)):
            count += 1
    return count


@dataclass
class DeadLetter:
    """A single record that failed to load, plus why and when.

    ``record`` is the final, post-mapping payload the engine sent to the
    destination — so ``drt retry`` can re-send it verbatim without
    re-running source extraction or field mapping.
    """

    record: dict[str, Any]
    error_message: str
    http_status: int | None = None
    timestamp: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    attempts: int = 1
    # Correlation ID (#762) — which sync execution produced this dead letter.
    # See drt._identifiers. None on entries written before this field existed;
    # the JSONL reader tolerates the missing key via the dataclass default.
    sync_run_id: str | None = None
    # Stable identity (#955) — assigned once at creation and preserved by
    # `drt retry` across attempts (a retried-and-failed-again entry keeps its
    # id; only `attempts`/`timestamp`/`error_message` change), so `reconcile()`
    # below can remove/update entries by identity against a *fresh* read
    # instead of overwriting the whole queue from a snapshot that may already
    # be stale.
    #
    # This default only fires for a freshly-constructed entry that has never
    # touched JSON (e.g. `engine/sync.py`'s per-failure `DeadLetter(...)`) —
    # its id is assigned once, in Python, before the object is ever
    # serialized. It must NOT fire when *decoding* a legacy JSONL line that
    # predates this field: `replay_dead_letters()` reads the queue multiple
    # times per invocation (once to decide what to retry, then again inside
    # `reconcile()` to compute the write against fresh state, #1127),
    # and independent `DeadLetter(**json.loads(line))` calls on the *same
    # unchanged line* would each trigger this factory fresh — producing a
    # different random id per read for one entry, so every legacy entry's
    # remove/update would silently never match (caught in review, #955).
    # `decode_dead_letter_line()` below is the single-line JSONL primitive and
    # handles that case with a content hash instead — deterministic for the
    # same bytes, so repeated reads of the same untouched line agree. Its
    # sequence counterpart additionally disambiguates repeated hashes by
    # occurrence. Bypassing those decoders and constructing directly from a
    # legacy dict (as tests occasionally do to simulate a pre-#955 file) is
    # the only path that still exercises this default on already-persisted
    # data — a reminder to route JSONL reads through the decoders, not this
    # constructor default.
    id: str = field(default_factory=lambda: uuid.uuid4().hex)


def backfill_dead_letter_id(
    sync_name: str,
    canonical_row_cursor: str | int | None,
    stable_identity: Mapping[str, Any],
) -> str:
    """Return the stable identity of one failed row in a backfill.

    A window may be delivered and DLQ-flushed before its checkpoint write
    fails.  Retrying that uncheckpointed window must update the existing dead
    letter, not append a second retryable copy of the same row. The identity is
    deliberately separate from the persisted post-transform record: injected
    run metadata changes on retry and must not create a new queue entry. The
    row's canonical cursor is stable across both checkpoint retries and an
    operator replay whose window alignment changed. ``None`` is reserved for a
    source-contract row whose cursor was missing, with ``stable_identity`` then
    providing its deterministic fallback.
    """
    payload = json.dumps(
        _type_tagged_canonical_value(
            {
                "sync_name": sync_name,
                "row_cursor": {
                    "value": canonical_row_cursor,
                    "family": (
                        "integer"
                        if isinstance(canonical_row_cursor, int)
                        else "timestamp"
                        if isinstance(canonical_row_cursor, str)
                        else "missing"
                    ),
                },
                "identity": stable_identity,
            }
        ),
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode()).hexdigest()


def _type_tagged_canonical_value(value: Any) -> list[Any]:
    """Encode a DLQ identity without Python/JSON scalar coercion collisions."""
    if value is None:
        return ["none"]
    if type(value) is bool:
        return ["bool", value]
    if type(value) is int:
        return ["int", str(value)]
    if type(value) is float:
        if math.isnan(value):
            encoded_float = "nan"
        elif math.isinf(value):
            encoded_float = "+inf" if value > 0 else "-inf"
        else:
            encoded_float = value.hex()
        return ["float", encoded_float]
    if type(value) is str:
        return ["str", value]
    if isinstance(value, datetime):
        return ["datetime", value.isoformat()]
    if isinstance(value, date):
        return ["date", value.isoformat()]
    if isinstance(value, time):
        return ["time", value.isoformat()]
    if isinstance(value, timedelta):
        return ["timedelta", str(value.days), str(value.seconds), str(value.microseconds)]
    if isinstance(value, Decimal):
        return ["decimal", str(value)]
    if isinstance(value, UUID):
        return ["uuid", str(value)]
    if isinstance(value, (bytes, bytearray, memoryview)):
        return ["bytes", b64encode(bytes(value)).decode("ascii")]
    if isinstance(value, Mapping):
        items = [
            [_type_tagged_canonical_value(key), _type_tagged_canonical_value(item)]
            for key, item in value.items()
        ]
        items.sort(key=lambda item: json.dumps(item[0], ensure_ascii=False, separators=(",", ":")))
        return ["mapping", items]
    if isinstance(value, list):
        return ["list", [_type_tagged_canonical_value(item) for item in value]]
    if isinstance(value, tuple):
        return ["tuple", [_type_tagged_canonical_value(item) for item in value]]
    if isinstance(value, (set, frozenset)):
        items = [_type_tagged_canonical_value(item) for item in value]
        items.sort(key=lambda item: json.dumps(item, ensure_ascii=False, separators=(",", ":")))
        return ["frozenset" if isinstance(value, frozenset) else "set", items]
    raise TypeError(
        "Backfill DLQ identity cannot canonically serialize a value of type "
        f"{type(value).__name__!r}; cast it in the model or configure a unique "
        "destination.upsert_key."
    )


def validate_keyless_backfill_identities(
    sync_name: str,
    records: list[dict[str, Any]],
    row_cursors: list[str | int | None],
    *,
    low: str | int,
    high: str | int,
    seen_ids: set[str],
    row_ordinal: int,
) -> int:
    """Reject a repeated keyless deterministic DLQ id before its batch write."""
    for record_index, (record, row_cursor) in enumerate(zip(records, row_cursors, strict=True)):
        entry_id = backfill_dead_letter_id(
            sync_name,
            row_cursor,
            {"pre_metadata_record": record},
        )
        if entry_id in seen_ids:
            duplicate_ordinal = row_ordinal + record_index + 1
            raise ValueError(
                f"Windowed backfill sync {sync_name!r} cannot preserve two keyless "
                f"dead letters: deterministic DLQ identity first repeats at destination "
                f"row ordinal {duplicate_ordinal} for window [{low!r}, {high!r}). "
                "Configure a unique destination.upsert_key or deduplicate the model; "
                "refusing the destination write and checkpoint."
            )
        seen_ids.add(entry_id)
    return row_ordinal + len(records)


def _decode_dead_letter_line_with_origin(raw_line: str) -> tuple[DeadLetter, bool]:
    data = json.loads(raw_line)
    legacy = "id" not in data
    if legacy:
        data["id"] = hashlib.sha256(raw_line.strip().encode()).hexdigest()
    return DeadLetter(**data), legacy


def decode_dead_letter_line(raw_line: str) -> DeadLetter:
    """Parse one DLQ JSONL line into a ``DeadLetter``.

    Entries written before ``id`` existed get a deterministic id — the
    SHA-256 of the literal line content — rather than the dataclass
    default's random one, so repeated reads of the same unchanged line
    (``replay_dead_letters()`` reads the queue once to select work and again
    during fresh-state ``reconcile()`` — #1127) agree
    on identity instead of producing entries ``reconcile()`` can never
    match (#955). File readers use :func:`decode_dead_letter_lines` to add
    occurrence ordinals when multiple legacy lines have the same hash.
    """
    entry, _ = _decode_dead_letter_line_with_origin(raw_line)
    return entry


def _decode_unique(lines: Iterable[str]) -> list[tuple[str, DeadLetter | None]]:
    """Pair each non-blank raw line with its decoded entry (``None`` if undecodable).

    Ids are made unique in file order: the first holder of an id keeps it and
    later holders get ``<id>-<n>`` (first free ``n``). This covers both
    byte-identical pre-#955 lines (same content hash) and twins whose shared
    hash an older writer already persisted as an explicit ``id``.
    """
    decoded: list[tuple[str, DeadLetter | None]] = []
    for raw_line in lines:
        if not raw_line.strip():
            continue
        try:
            entry, _ = _decode_dead_letter_line_with_origin(raw_line)
            if not isinstance(entry.id, str):
                raise TypeError("id must be a string")
        except (json.JSONDecodeError, TypeError):
            # A single malformed line should not abort an entire retry.
            decoded.append((raw_line, None))
            continue
        decoded.append((raw_line, entry))

    # Reserve every persisted id first so a generated suffix can never steal
    # a unique explicit id that appears later in the file.
    reserved = {entry.id for _, entry in decoded if entry is not None}
    assigned: set[str] = set()
    next_suffix: dict[str, int] = {}
    for _, item in decoded:
        if item is None:
            continue
        if item.id in assigned:
            base = item.id
            n = next_suffix.get(base, 1)
            while f"{base}-{n}" in reserved or f"{base}-{n}" in assigned:
                n += 1
            next_suffix[base] = n + 1
            item.id = f"{base}-{n}"
        assigned.add(item.id)
    return decoded


def decode_dead_letter_lines(lines: Iterable[str]) -> list[DeadLetter]:
    """Parse a DLQ JSONL sequence into entries with unique ids (#1147).

    A pre-#955 line has no durable ``id``, so its single-line fallback is a
    content hash and byte-identical lines would collide, making id-keyed
    ``reconcile()`` hit every twin. Ids are therefore de-duplicated in file
    order (see :func:`_decode_unique`); the first occurrence keeps its
    historical hash and unique explicit ids are never changed.

    Deterministic for an unchanged file, as retry's re-read during
    reconciliation requires (#1127). Writers that evict entries must persist
    the derived ids first (see :func:`materialize_dead_letter_lines`), or the
    survivors would be renumbered on the next read.
    """
    return [entry for _, entry in _decode_unique(lines) if entry is not None]


def materialize_dead_letter_lines(lines: Iterable[str]) -> list[str]:
    """Return ``lines`` with decodable entries rewritten to carry their unique id.

    Undecodable lines are kept verbatim so a rewrite never destroys
    repairable data.
    """
    return [
        raw_line if entry is None else json.dumps(asdict(entry))
        for raw_line, entry in _decode_unique(lines)
    ]


@runtime_checkable
class DlqBackend(Protocol):
    """Persist and replay records that failed during load (#756).

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).

    Extracted first among the three stores because it carries the sharpest
    reported pain: on an ephemeral runner the queue dies with the container,
    so ``drt retry`` can never see a previous run's failures.
    """

    def append(
        self, sync_name: str, entries: list[DeadLetter], *, max_records: int = 10_000
    ) -> int:
        """Append ``entries`` and return the resulting depth (FIFO-capped).

        Object-store-backed implementations treat this as best-effort, like
        ``HistoryStore.append`` — a failure is logged at WARNING and
        swallowed rather than raised, so a DLQ persistence problem never
        fails the sync whose records it's recording. ``LocalDlqStore`` does
        not catch local I/O errors (disk full, permission denied); those
        still propagate.
        """
        ...

    def replace(self, sync_name: str, entries: list[DeadLetter]) -> None: ...
    def clear(self, sync_name: str) -> None: ...
    def read(self, sync_name: str) -> list[DeadLetter]: ...
    def depth(self, sync_name: str) -> int: ...
    def all_depths(self) -> dict[str, int]: ...

    def reconcile(
        self,
        sync_name: str,
        *,
        remove_ids: Collection[str] = (),
        updates: Mapping[str, DeadLetter] | None = None,
    ) -> list[DeadLetter]:
        """Remove/update entries by identity against a *fresh* read (#955).

        Unlike ``replace()``, which overwrites the whole queue with whatever
        the caller passes, ``reconcile()`` re-reads current state itself and
        only touches entries named in ``remove_ids``/``updates`` — entries
        the caller never saw (e.g. a concurrent ``drt run`` append that
        landed after the caller's own ``read()``) are left alone rather than
        silently dropped. Returns the resulting full entry list.
        """
        ...


class DlqCapacityExceeded(RuntimeError):
    """A strict window append would evict an unreplayed dead letter."""


class _StrictDlqBackend(Protocol):
    def _append_strict(
        self,
        sync_name: str,
        entries: list[DeadLetter],
        *,
        max_records: int = 10_000,
        incoming_ids: Collection[str] | None = None,
    ) -> int: ...


def prepare_strict_dlq_append(
    sync_name: str,
    existing_ids: Collection[str],
    existing_depth: int,
    entries: list[DeadLetter],
    *,
    max_records: int,
    incoming_ids: Collection[str] | None = None,
) -> list[DeadLetter]:
    """Deduplicate one strict append and reject only prospective new IDs.

    The caller must invoke this after its fresh read and inside the same
    lock/transaction/retry attempt as the write. Replacing a deterministic
    backfill dead-letter ID consumes no additional capacity.
    """
    deduped = {entry.id: entry for entry in entries}
    candidate_ids = set(deduped) if incoming_ids is None else set(incoming_ids)
    additions = candidate_ids.difference(existing_ids)
    prospective_depth = existing_depth + len(additions)
    if max_records > 0 and prospective_depth > max_records:
        raise DlqCapacityExceeded(
            f"DLQ capacity for '{sync_name}' would exceed dlq.max_records "
            f"({existing_depth} existing + {len(additions)} new current-window IDs "
            f"> {max_records}); raise dlq.max_records or drain the queue via "
            f"`drt retry {sync_name}`"
        )
    return list(deduped.values())


def append_strict_non_evicting(
    store: DlqBackend,
    sync_name: str,
    entries: list[DeadLetter],
    *,
    max_records: int,
    current_window_ids: Collection[str] | None = None,
) -> int:
    """Durably ID-merge one window, failing instead of evicting old entries."""
    strict_append = getattr(store, "_append_strict", None)
    if not callable(strict_append):
        raise RuntimeError(f"{type(store).__name__} does not support durable DLQ append")
    return cast(_StrictDlqBackend, store)._append_strict(
        sync_name,
        entries,
        max_records=max_records,
        incoming_ids=current_window_ids,
    )


class LocalDlqStore:
    """Append / read / replace dead-letter entries under ``.drt/dlq/``.

    One JSONL file per sync (``<sync_name>.jsonl``). All mutating methods run
    under ``self._lock`` for threads sharing this instance and an OS-level
    sidecar lock for separate drt processes. Single-writer-at-a-time remains
    the expected operational model. Lock nesting order is load-bearing — see
    ``drt.state._filelock``.
    """

    def __init__(self, project_dir: Path = Path(".")) -> None:
        self._dlq_dir = project_dir / ".drt" / "dlq"
        self._lock = threading.Lock()

    # -- path helpers -------------------------------------------------------

    def _path(self, sync_name: str) -> Path:
        return self._dlq_dir / f"{sync_name}.jsonl"

    @staticmethod
    def _count_lines(path: Path) -> int:
        if not path.exists():
            return 0
        return sum(1 for line in path.read_text().splitlines() if line.strip())

    def _read_raw(self, path: Path) -> list[str]:
        if not path.exists():
            return []
        return [line for line in path.read_text().splitlines() if line.strip()]

    # -- writes -------------------------------------------------------------

    def _merge_lines(self, path: Path, entries: list[DeadLetter], max_records: int) -> list[str]:
        # Persist unique ids (#1147) before the FIFO cap can evict an
        # earlier twin; otherwise the survivor is renumbered on the next
        # read and a concurrent retry's confirmed id hits it.
        lines = materialize_dead_letter_lines(self._read_raw(path))
        pending = {entry.id: entry for entry in entries}
        merged: list[str] = []
        for line in lines:
            try:
                existing_id = json.loads(line).get("id")
            except (json.JSONDecodeError, AttributeError):
                existing_id = None
            replacement = pending.pop(existing_id, None)
            merged.append(json.dumps(asdict(replacement)) if replacement is not None else line)
        merged.extend(json.dumps(asdict(entry)) for entry in pending.values())
        if max_records > 0 and len(merged) > max_records:
            return merged[-max_records:]
        return merged

    @staticmethod
    def _write_lines_strict(path: Path, lines: list[str]) -> None:
        """Durably replace one queue using a same-directory temporary file."""
        fd, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
        temporary_path = Path(temporary_name)
        try:
            with os.fdopen(fd, "w") as handle:
                handle.write("\n".join(lines) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_path, path)
            _fsync_parent_directory(path)
        except BaseException:
            temporary_path.unlink(missing_ok=True)
            raise

    def append(
        self,
        sync_name: str,
        entries: list[DeadLetter],
        *,
        max_records: int = 10_000,
    ) -> int:
        """Append ``entries`` to the queue and return the resulting depth.

        When the queue would exceed ``max_records``, the oldest entries are
        dropped so the newest failures are always retained (FIFO cap). A
        ``max_records`` of 0 disables the cap.
        """
        if not entries:
            return self.depth(sync_name)
        path = self._path(sync_name)
        with advisory_lock(path):
            with self._lock:
                path.parent.mkdir(parents=True, exist_ok=True)
                lines = self._merge_lines(path, entries, max_records)
                path.write_text("\n".join(lines) + "\n")
                return len(lines)

    def _append_strict(
        self,
        sync_name: str,
        entries: list[DeadLetter],
        *,
        max_records: int = 10_000,
        incoming_ids: Collection[str] | None = None,
    ) -> int:
        """Durably append or raise before a backfill window checkpoint."""
        if not entries:
            return self.depth(sync_name)
        path = self._path(sync_name)
        with advisory_lock(path):
            with self._lock:
                path.parent.mkdir(parents=True, exist_ok=True)
                existing_lines = materialize_dead_letter_lines(self._read_raw(path))
                existing_ids: set[str] = set()
                for line in existing_lines:
                    try:
                        existing_id = json.loads(line).get("id")
                    except (json.JSONDecodeError, AttributeError):
                        continue
                    if isinstance(existing_id, str):
                        existing_ids.add(existing_id)
                strict_entries = prepare_strict_dlq_append(
                    sync_name,
                    existing_ids,
                    len(existing_lines),
                    entries,
                    max_records=max_records,
                    incoming_ids=incoming_ids,
                )
                lines = self._merge_lines(path, strict_entries, 0)
                self._write_lines_strict(path, lines)
                return len(lines)

    def replace(self, sync_name: str, entries: list[DeadLetter]) -> None:
        """Overwrite the queue with ``entries`` (empty list removes the file).

        Wholesale — ``entries`` fully replaces whatever is on disk, including
        anything a concurrent writer appended since this call's caller last
        read the queue (#955). ``drt retry`` uses ``reconcile()`` instead,
        which re-reads fresh state and touches only named entries; this
        method still backs ``clear()`` (discard everything, intentionally)
        and stays available for callers that genuinely want a full overwrite.
        """
        path = self._path(sync_name)
        with advisory_lock(path):
            with self._lock:
                if not entries:
                    path.unlink(missing_ok=True)
                    return
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("\n".join(json.dumps(asdict(e)) for e in entries) + "\n")

    def clear(self, sync_name: str) -> None:
        """Remove the queue file for ``sync_name`` if it exists.

        Wholesale, like ``replace([])`` which backs it — a concurrent append
        racing this call can still be dropped. That's the documented
        contract ("discard the queue without replaying, records are
        unrecoverable" per the CLI's own ``--clear`` help text), not an
        oversight left over from ``reconcile()`` hardening the retry path.
        """
        self.replace(sync_name, [])

    # -- reads --------------------------------------------------------------

    def _read_entries(self, sync_name: str) -> list[DeadLetter]:
        return decode_dead_letter_lines(self._read_raw(self._path(sync_name)))

    def read(self, sync_name: str) -> list[DeadLetter]:
        """Return every dead-letter entry for ``sync_name`` (corrupt lines skipped)."""
        return self._read_entries(sync_name)

    def count_delivery_unknown(self, sync_name: str) -> int:
        """Count matching errors without materializing full dead-letter records."""
        path = self._path(sync_name)
        if not path.exists():
            return 0
        with path.open() as handle:
            return count_delivery_unknown_lines(handle)

    def reconcile(
        self,
        sync_name: str,
        *,
        remove_ids: Collection[str] = (),
        updates: Mapping[str, DeadLetter] | None = None,
    ) -> list[DeadLetter]:
        """Remove/update entries by identity against a fresh read (#955).

        See the ``DlqBackend`` Protocol docstring for the "why" — the short
        version is this is what ``drt retry`` uses instead of ``replace()``
        so a concurrent append isn't silently overwritten.

        The process-local and OS-level sidecar locks cover the fresh read,
        identity reconciliation, and write as one cross-process-safe span.
        """
        updates = updates or {}
        remove_ids = set(remove_ids)
        path = self._path(sync_name)
        with advisory_lock(path):
            with self._lock:
                current = self._read_entries(sync_name)
                result = [
                    updates.get(entry.id, entry) for entry in current if entry.id not in remove_ids
                ]
                if not result:
                    path.unlink(missing_ok=True)
                else:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text("\n".join(json.dumps(asdict(e)) for e in result) + "\n")
                return result

    def depth(self, sync_name: str) -> int:
        """Return the number of entries queued for ``sync_name``."""
        return self._count_lines(self._path(sync_name))

    def all_depths(self) -> dict[str, int]:
        """Map ``sync_name -> depth`` for every non-empty queue on disk."""
        if not self._dlq_dir.exists():
            return {}
        out: dict[str, int] = {}
        for path in sorted(self._dlq_dir.glob("*.jsonl")):
            depth = self._count_lines(path)
            if depth:
                out[path.stem] = depth
        return out


# Back-compat alias — see the note on ``StateManager`` in state/manager.py.
DlqStore = LocalDlqStore
