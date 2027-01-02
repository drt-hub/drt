"""Provider-specific structured-output schema adaptations."""

from __future__ import annotations

from typing import Any

_GEMINI_LOCALLY_ENFORCED_KEYS = frozenset({"maxLength", "maxItems"})
_SCHEMA_MAP_KEYS = frozenset(
    {"$defs", "definitions", "properties", "patternProperties", "dependentSchemas"}
)
_SCHEMA_LIST_KEYS = frozenset({"allOf", "anyOf", "oneOf", "prefixItems"})
_SCHEMA_SINGLE_KEYS = frozenset(
    {
        "additionalProperties",
        "contains",
        "else",
        "if",
        "items",
        "not",
        "propertyNames",
        "then",
        "unevaluatedItems",
        "unevaluatedProperties",
    }
)


def provider_compatible_schema(provider: str, schema: dict[str, Any]) -> dict[str, Any]:
    """Return the schema safe to send to a provider's constrained decoder.

    Gemini does not accept the bounded string/array keywords used by the
    narrative and group-summary contracts. Those bounds remain in the
    caller's original schema and are checked locally after generation.
    """
    if provider != "gemini":
        return schema

    def strip_schema(value: Any) -> Any:
        if not isinstance(value, dict):
            return value

        stripped: dict[str, Any] = {}
        for key, child in value.items():
            if key in _GEMINI_LOCALLY_ENFORCED_KEYS:
                continue
            if key in _SCHEMA_MAP_KEYS and isinstance(child, dict):
                # Keys in ``properties`` and the other schema maps are user
                # names, not schema keywords. Only recurse into their values.
                stripped[key] = {name: strip_schema(subschema) for name, subschema in child.items()}
            elif key in _SCHEMA_LIST_KEYS and isinstance(child, list):
                stripped[key] = [strip_schema(subschema) for subschema in child]
            elif key in _SCHEMA_SINGLE_KEYS:
                stripped[key] = strip_schema(child)
            else:
                stripped[key] = child
        return stripped

    compatible = strip_schema(schema)
    assert isinstance(compatible, dict)
    return compatible
