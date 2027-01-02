"""Provider-specific structured-output schema adaptations."""

from __future__ import annotations

from typing import Any

_GEMINI_LOCALLY_ENFORCED_KEYS = frozenset({"maxLength", "maxItems"})


def provider_compatible_schema(provider: str, schema: dict[str, Any]) -> dict[str, Any]:
    """Return the schema safe to send to a provider's constrained decoder.

    Gemini does not accept the bounded string/array keywords used by the
    narrative and group-summary contracts. Those bounds remain in the
    caller's original schema and are checked locally after generation.
    """
    if provider != "gemini":
        return schema

    def strip(value: Any) -> Any:
        if isinstance(value, dict):
            return {
                key: strip(child)
                for key, child in value.items()
                if key not in _GEMINI_LOCALLY_ENFORCED_KEYS
            }
        if isinstance(value, list):
            return [strip(child) for child in value]
        return value

    compatible = strip(schema)
    assert isinstance(compatible, dict)
    return compatible
