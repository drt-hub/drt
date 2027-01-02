"""Opt-in engine-injected metadata columns for the sync engine (#762).

Unlike ``computed_fields`` (user Jinja templates over source data),
``metadata_columns`` writes engine-owned facts about the run itself —
``synced_at`` / ``run_id`` / ``sync_name`` — so there is nothing to render
and nothing that can fail: no I/O, no observer side effects, no error path.

**Pipeline position: last.** Applied after ``computed_fields``,
``field_mappings``, and ``mask`` (see ``engine/sync.py``), because the
column names here are already destination-facing — chosen directly in
``MetadataColumnsConfig``, not derived from a source column — and the
values are drt's own bookkeeping, not source data that a rename or masking
rule configured for source fields should ever touch.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from drt.config.sync_options import MetadataColumnsConfig


@dataclass(frozen=True)
class AiProvenance:
    """Per-row provenance captured with one successful AI value."""

    provider: str | None = None
    model: str | None = None
    template_hash: str | None = None
    generated_at: str | None = None


def apply_metadata_columns(
    records: list[dict[str, Any]],
    config: MetadataColumnsConfig | None,
    *,
    synced_at: str,
    run_id: str | None,
    sync_name: str,
    ai_provenance: list[AiProvenance | None] | None = None,
) -> list[dict[str, Any]]:
    """Add the configured engine metadata columns to each record, in place.

    Args:
        records: Records after computed_fields, field_mappings, and mask.
        config: ``None`` means the feature is off (no columns added).
        synced_at: The run's UTC start timestamp — one value per
            ``run_sync()`` call, shared by every record it writes.
        run_id: The CLI-invocation-level id, or ``None`` for library callers
            that didn't pass one (same nullability as ``SyncResult.run_id``).
        sync_name: The sync's own name.

    Returns:
        ``records``, mutated in place and returned for chaining symmetry
        with the other transform steps.
    """
    if config is None:
        return records

    values: dict[str, Any] = {}
    if config.synced_at:
        values[config.synced_at] = synced_at
    if config.run_id:
        values[config.run_id] = run_id
    if config.sync_name:
        values[config.sync_name] = sync_name

    has_ai_values = any(
        getattr(config, name) is not None
        for name in ("ai_provider", "ai_model", "ai_template_hash", "ai_generated_at")
    )
    if not values and not has_ai_values:
        return records

    if ai_provenance is None:
        ai_provenance = [None] * len(records)
    if len(ai_provenance) != len(records):
        raise ValueError("AI metadata provenance must have one entry per record.")

    for record, provenance in zip(records, ai_provenance, strict=True):
        record.update(values)
        if config.ai_provider:
            record[config.ai_provider] = provenance.provider if provenance is not None else None
        if config.ai_model:
            record[config.ai_model] = provenance.model if provenance is not None else None
        if config.ai_template_hash:
            record[config.ai_template_hash] = (
                provenance.template_hash if provenance is not None else None
            )
        if config.ai_generated_at:
            record[config.ai_generated_at] = (
                provenance.generated_at if provenance is not None else None
            )

    return records
