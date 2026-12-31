"""Sync execution history — append-only JSONL per sync.

Each sync writes one HistoryEntry per execution to ``.drt/history/<sync_name>.jsonl``.
The CLI exposes recent entries via ``drt status --history``; the MCP server exposes
them as ``drt_get_history`` so AI agents can query past runs.

Why JSONL per-sync:
- POSIX ``O_APPEND`` makes single-line appends atomic against each other across
  ``--threads`` workers and separate drt processes on its own. It does not,
  by itself, protect an append from a concurrent retention-pruning rewrite
  (which reads a snapshot, then replaces the whole file) — both append and
  prune take the same OS-level sidecar lock (#963) so a prune can't silently
  drop an append that lands in its read-then-replace window.
- Per-sync files keep retention prune trivial (rewrite the file once it crosses
  the cutoff) and let ``drt status --history <sync_name>`` read just one file.
- JSONL is grep/jq friendly without a database dependency.

Rust-migration note: pure JSON I/O, no rich types — straightforward to port.
"""

from __future__ import annotations

import json
import logging
import threading
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from drt.state._filelock import advisory_lock
from drt.state._integrity import report_unreadable

logger = logging.getLogger(__name__)


def _history_order_key(entry: HistoryEntry) -> tuple[str, bool, str, bool, str]:
    """Stable recency key shared by local and object-store history.

    Mirrors the warehouse stores' ``ORDER BY started_at DESC, run_id DESC NULLS LAST,
    sync_run_id DESC NULLS LAST``: a missing id sorts below any present id (even an
    empty string), so every store keeps and shows the same tied rows.
    """
    return (
        entry.started_at,
        entry.run_id is not None,
        entry.run_id or "",
        entry.sync_run_id is not None,
        entry.sync_run_id or "",
    )


@dataclass
class HistoryEntry:
    """One execution of one sync."""

    sync_name: str
    started_at: str  # ISO-8601 UTC
    completed_at: str  # ISO-8601 UTC
    duration_seconds: float
    status: str  # "success" | "partial" | "failed"
    records_synced: int
    records_failed: int
    errors: list[str] = field(default_factory=list)  # truncated to first 5
    cursor_value_used: str | None = None  # for incremental syncs
    dry_run: bool = False  # always False on disk; reserved for future use
    # Correlation IDs (#762) — see drt._identifiers. Both None on entries
    # written before this field existed; the JSONL reader tolerates the
    # missing key via the dataclass default, so no migration is needed.
    run_id: str | None = None
    sync_run_id: str | None = None
    # Structured run-time guard outcome (#1218 part 2), omitted on historical
    # entries and ordinary runs. Shape: {"tripped": [...], "forced": bool}.
    guards: dict[str, Any] | None = None
    # Plan/apply lineage (#1222, ADR 0013): the plan this run applied and who
    # approved it. Both None for an ordinary ``drt run`` and on entries written
    # before these fields existed.
    plan_id: str | None = None
    approved_by: str | None = None
    # Exact-replay lineage (#1221, ADR 0014). Omitted for ordinary applies.
    exact: bool | None = None
    # Managed destination-table DDL executed before this run's first write
    # (#760). Omitted for ordinary runs and dry runs.
    ddl: list[str] | None = None
    # ADR 0021 windowed-backfill aggregate. Detailed per-window rows stay in
    # run_results.json/OTel; history deliberately keeps one entry per overall
    # execution. Omitted for ordinary runs and tolerated as missing on legacy
    # rows by the dataclass default.
    backfill: dict[str, Any] | None = None
    # ADR 0022 safe SQL-hook outcomes. SQL, parameter values and driver text
    # never enter this field.
    hook_outcomes: list[dict[str, Any]] = field(default_factory=list)

    # Optional additive fields are left out of the serialized line when absent
    # (ADR 0013), so ordinary runs and re-written retained history stay as small
    # and as unchanged as before.
    _OMIT_WHEN_NONE = ("guards", "plan_id", "approved_by", "exact", "ddl", "backfill")

    def to_json_dict(self) -> dict[str, Any]:
        data = asdict(self)
        for key in self._OMIT_WHEN_NONE:
            if data.get(key) is None:
                data.pop(key, None)
        if not data.get("hook_outcomes"):
            data.pop("hook_outcomes", None)
        return data


@runtime_checkable
class HistoryStore(Protocol):
    """Append and read per-sync execution history (#756).

    Stability: Stable (frozen at v1.0, see ADR 0007 for the breaking-change policy).

    Extracted so history can outlive the runner that produced it — a fresh CI
    checkout currently shows nothing, and the docs manifest's ``runs`` data
    (#698) is blank in any ephemeral container.
    """

    def append(self, entry: HistoryEntry) -> None:
        """Append one entry.

        Best-effort: a failure to persist must never fail the sync it's
        recording, so implementations log at WARNING and swallow the error
        rather than raise. Unlike ``StateStore.save_sync``, there is no
        contention error a caller needs to catch here.
        """
        ...

    def read(self, sync_name: str | None = None, limit: int = 20) -> list[HistoryEntry]:
        """Most recent ``limit`` entries, newest first; all syncs when ``sync_name`` is None."""
        ...

    def prune(self, sync_name: str, retention_days: int) -> int:
        """Drop entries older than ``retention_days``; return how many went."""
        ...


class LocalHistoryManager:
    """Append-only per-sync execution history.

    Files live under ``<project_dir>/.drt/history/<sync_name>.jsonl``. All
    writes append a single JSON object per line. Reads return the most recent
    N entries (newest first). Mutating methods use ``self._lock`` for threads
    sharing this instance and an OS-level sidecar lock for separate drt
    processes — lock nesting order is load-bearing, see
    ``drt.state._filelock``.
    """

    _MAX_ERRORS_PER_ENTRY = 5

    def __init__(self, project_dir: Path = Path(".")) -> None:
        self._dir = project_dir / ".drt" / "history"
        self._lock = threading.Lock()  # protects prune's read-rewrite-write

    def _file_for(self, sync_name: str) -> Path:
        return self._dir / f"{sync_name}.jsonl"

    def append(self, entry: HistoryEntry) -> None:
        """Append one entry. Best-effort — failures are logged at WARNING and
        never propagate (sync results must not depend on history persistence).

        Holds the same OS-level sidecar lock ``prune`` uses. POSIX ``O_APPEND``
        alone only makes concurrent appends safe against *each other* — it
        does not protect an append against a concurrent ``prune``, whose
        read-then-``tmp.replace()`` rewrite would otherwise silently drop an
        append that lands between its read and its replace. The lock is cheap
        (a single-line write) and ``prune`` is comparatively rare, so
        serialising append against prune costs little.
        """
        try:
            self._dir.mkdir(parents=True, exist_ok=True)
            # Truncate errors to bound disk growth on long-failing syncs.
            entry.errors = entry.errors[: self._MAX_ERRORS_PER_ENTRY]
            line = json.dumps(entry.to_json_dict(), default=str)
            path = self._file_for(entry.sync_name)
            with advisory_lock(path):
                with path.open("a") as f:
                    f.write(line + "\n")
        except OSError as exc:  # disk full, permission denied, etc.
            logger.warning("history append failed for sync=%s: %s", entry.sync_name, exc)

    def read(
        self,
        sync_name: str | None = None,
        limit: int = 20,
    ) -> list[HistoryEntry]:
        """Return up to ``limit`` most recent entries, newest first.

        If ``sync_name`` is given, only that sync's history is read; otherwise
        all syncs are merged and re-sorted by ``started_at`` and ``run_id``.
        """
        if not self._dir.exists():
            return []

        files: list[Path]
        if sync_name is not None:
            target = self._file_for(sync_name)
            files = [target] if target.exists() else []
        else:
            files = sorted(self._dir.glob("*.jsonl"))

        entries: list[HistoryEntry] = []
        for path in files:
            entries.extend(_read_jsonl(path))

        entries.sort(key=_history_order_key, reverse=True)
        return entries[:limit]

    def prune(self, sync_name: str, retention_days: int) -> int:
        """Drop entries older than ``retention_days`` for one sync.

        Returns the number of entries removed. No-op if the file doesn't exist.
        Rewrites the file under process-local and OS-level sidecar locks so
        overlapping prune operations cannot commit stale snapshots.
        """
        path = self._file_for(sync_name)
        if not path.exists():
            return 0

        cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)

        with advisory_lock(path):
            with self._lock:
                kept: list[HistoryEntry] = []
                removed = 0
                for entry in _read_jsonl(path):
                    try:
                        started = datetime.fromisoformat(entry.started_at)
                    except ValueError:
                        # Malformed timestamp — keep so a human can inspect.
                        kept.append(entry)
                        continue
                    if started < cutoff:
                        removed += 1
                    else:
                        kept.append(entry)

                if removed == 0:
                    return 0

                # Rewrite (entries are already in the order we want — preserved
                # from the original file).
                tmp = path.with_suffix(".jsonl.tmp")
                with tmp.open("w") as f:
                    for entry in kept:
                        f.write(json.dumps(entry.to_json_dict(), default=str) + "\n")
                tmp.replace(path)
                return removed


# Back-compat alias — see the note on ``StateManager`` in state/manager.py.
HistoryManager = LocalHistoryManager


def _read_jsonl(path: Path) -> list[HistoryEntry]:
    """Read all entries from one JSONL file. Skips malformed lines with a warning."""
    entries: list[HistoryEntry] = []
    try:
        with path.open() as f:
            for lineno, raw in enumerate(f, start=1):
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    data = json.loads(raw)
                    entries.append(HistoryEntry(**data))
                except (json.JSONDecodeError, TypeError) as exc:
                    logger.warning(
                        "history: skipping malformed line %s in %s: %s",
                        lineno,
                        path,
                        exc,
                    )
                    report_unreadable(f"history: malformed line {lineno} in {path.name}")
    except OSError as exc:
        logger.warning("history: cannot read %s: %s", path, exc)
        report_unreadable(f"history: cannot read {path.name}")
    return entries
