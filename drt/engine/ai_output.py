"""Pure transformations for delivering structured AI output."""

from __future__ import annotations

from typing import Any


def ensure_ai_output_columns_available(record: dict[str, Any], config: Any) -> None:
    """Reject mapped output columns that already exist in the input row."""
    existing = {name.casefold() for name in record}
    for column_name in config.output_columns.values():
        if column_name.casefold() in existing:
            raise ValueError(
                f"sync.ai.output_columns cannot overwrite existing column {column_name!r}."
            )


def apply_ai_output(record: dict[str, Any], output: dict[str, Any], config: Any) -> dict[str, Any]:
    """Merge validated AI output into a destination-facing record.

    ``output_columns`` is a property-to-column mapping. Optional schema
    properties are copied only when the provider returned them; an explicit
    JSON ``null`` is preserved.
    """
    ensure_ai_output_columns_available(record, config)
    enriched = dict(record)
    if config.include_ai:
        ai_output = dict(output)
        existing_ai = record.get("ai")
        if isinstance(existing_ai, dict) and isinstance(existing_ai.get("tools"), dict):
            ai_output["tools"] = dict(existing_ai["tools"])
        enriched["ai"] = ai_output
    else:
        enriched.pop("ai", None)
    for property_name, column_name in config.output_columns.items():
        if property_name in output:
            enriched[column_name] = output[property_name]
    return enriched
