"""Small, provider-free helpers for the run-level narrative snapshot slice.

The snapshot is deliberately process-local.  Only its safe metadata escapes to
``SyncResult`` and plans; the prepared rows never become an artifact.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

from drt.config.ai import AiNarrativeConfig


class NarrativeSnapshotError(ValueError):
    """The prepared input cannot satisfy the deterministic snapshot contract."""


def _canonical(value: Any) -> str:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
    except (TypeError, ValueError) as exc:
        raise NarrativeSnapshotError(
            "sync.ai.narrative could not canonicalize a post-mask row; the snapshot is unavailable."
        ) from exc


@dataclass(frozen=True)
class NarrativeSnapshot:
    """A bounded, ordered post-mask snapshot held only for this process."""

    row_count: int
    digest: str
    order_by: tuple[str, ...]
    snapshot_key: str | None

    def metadata(self, config: AiNarrativeConfig) -> dict[str, Any]:
        """Return metadata safe for run results and plan artifacts."""
        return {
            "status": "snapshot_only",
            "input": config.input,
            "row_count": self.row_count,
            "digest": self.digest,
            "order_by": list(self.order_by),
            "snapshot_key": self.snapshot_key,
            "materialized": True,
            "provider_calls": 0,
            "generation": "unavailable",
        }


def materialize_narrative_snapshot(
    records: list[dict[str, Any]], config: AiNarrativeConfig
) -> NarrativeSnapshot:
    """Order and digest one bounded set of post-mask rows.

    ``order_by`` is the primary order.  When it has ties, ``snapshot_key`` may
    provide the explicit deterministic tie-breaker.  Without that key, a tie
    is rejected instead of relying on source arrival order.
    """
    if len(records) > config.max_rows:
        raise NarrativeSnapshotError(
            "sync.ai.narrative.max_rows guard tripped before any provider call: "
            f"{len(records)} post-mask rows exceeds max_rows={config.max_rows}."
        )

    order_fields = list(config.order_by or ())
    if not order_fields:
        assert config.snapshot_key is not None
        order_fields = [config.snapshot_key]
    elif config.snapshot_key is not None and config.snapshot_key not in order_fields:
        order_fields.append(config.snapshot_key)

    keyed_rows: list[tuple[tuple[str, ...], str, dict[str, Any]]] = []
    for row in records:
        missing = [field for field in order_fields if field not in row or row[field] is None]
        if missing:
            fields = ", ".join(repr(field) for field in missing)
            raise NarrativeSnapshotError(
                "sync.ai.narrative cannot prove deterministic ordering: post-mask row(s) "
                f"are missing non-null order field(s) {fields}."
            )
        row_json = _canonical(row)
        order_key = tuple(_canonical(row[field]) for field in order_fields)
        keyed_rows.append((order_key, row_json, row))

    keyed_rows.sort(key=lambda item: item[0])
    for previous, current in zip(keyed_rows, keyed_rows[1:]):
        if previous[0] == current[0]:
            raise NarrativeSnapshotError(
                "sync.ai.narrative cannot prove deterministic ordering: duplicate "
                "order key values were returned; add a unique snapshot_key or order_by field."
            )

    canonical_rows = "[" + ",".join(item[1] for item in keyed_rows) + "]"
    digest = "sha256:" + hashlib.sha256(canonical_rows.encode("utf-8")).hexdigest()
    return NarrativeSnapshot(
        row_count=len(keyed_rows),
        digest=digest,
        order_by=tuple(order_fields),
        snapshot_key=config.snapshot_key,
    )
