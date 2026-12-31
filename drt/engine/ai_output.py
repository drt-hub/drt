"""Pure transformations for delivering structured AI output."""

from __future__ import annotations

from typing import Any


def apply_ai_output(record: dict[str, Any], output: dict[str, Any], config: Any) -> dict[str, Any]:
    """Merge validated AI output into a destination-facing record.

    ``output_columns`` is a property-to-column mapping. Optional schema
    properties are copied only when the provider returned them; an explicit
    JSON ``null`` is preserved.
    """
    enriched = dict(record)
    if config.include_ai:
        enriched["ai"] = dict(output)
    else:
        enriched.pop("ai", None)
    for property_name, column_name in config.output_columns.items():
        if property_name in output:
            enriched[column_name] = output[property_name]
    return enriched
