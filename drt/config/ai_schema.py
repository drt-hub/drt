"""Shared JSON Schema type inference for AI output columns."""

from __future__ import annotations

from typing import Any

_JSON_TYPES = frozenset({"array", "boolean", "integer", "null", "number", "object", "string"})
_SCALAR_TYPES = frozenset({"boolean", "integer", "number", "string"})


def _json_value_type(value: Any) -> str | None:
    """Return the JSON Schema type of a JSON value."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return None


def _schema_type(schema: Any) -> str | None:
    """Infer one JSON Schema type, including ``null`` for nullable branches."""
    if not isinstance(schema, dict) or "$ref" in schema:
        return None

    values = schema.get("enum")
    enum_type: str | None = None
    if values is not None:
        if not isinstance(values, list) or not values:
            return None
        enum_types = {_json_value_type(value) for value in values}
        if None in enum_types:
            return None
        non_null_types = enum_types - {"null"}
        if len(non_null_types) > 1:
            return None
        enum_type = next(iter(non_null_types), "null")

    declared = schema.get("type")
    if isinstance(declared, str):
        if declared not in _JSON_TYPES:
            return None
        if (
            enum_type is not None
            and enum_type != declared
            and not (declared == "number" and enum_type == "integer")
        ):
            return None
        if "const" in schema:
            const_type = _json_value_type(schema["const"])
            if const_type is None or (
                const_type != declared and not (declared == "number" and const_type == "integer")
            ):
                return None
        return declared

    if isinstance(declared, list):
        if not declared or any(type_name not in _JSON_TYPES for type_name in declared):
            return None
        declared_types = set(declared)
        if len(declared_types - {"null"}) != 1:
            return None
        non_null_type = next(iter(declared_types - {"null"}), "null")
        if enum_type is not None and enum_type not in {non_null_type}:
            return None
        if "const" in schema:
            const_type = _json_value_type(schema["const"])
            if const_type != non_null_type:
                return None
        return non_null_type

    for keyword in ("anyOf", "oneOf"):
        alternatives = schema.get(keyword)
        if alternatives is None:
            continue
        if not isinstance(alternatives, list) or not alternatives:
            return None
        alternative_types = [_schema_type(alternative) for alternative in alternatives]
        if any(type_name is None for type_name in alternative_types):
            return None
        non_null_types = {type_name for type_name in alternative_types if type_name != "null"}
        if len(non_null_types) != 1 or len(alternative_types) != len(non_null_types) + 1:
            return None
        if alternative_types.count("null") != 1:
            return None
        return next(iter(non_null_types))

    if enum_type is not None:
        return enum_type

    if "const" in schema:
        const_type = _json_value_type(schema["const"])
        return const_type

    return None


def infer_ai_output_column_type(schema: Any) -> str | None:
    """Return a portable destination type, or ``None`` when it is ambiguous.

    Scalar JSON Schema types remain scalar. Objects and arrays are stored as
    portable JSON. Nullable schemas are accepted when they have exactly one
    non-null type; a null-only schema has no destination type to infer.
    """
    schema_type = _schema_type(schema)
    if schema_type in _SCALAR_TYPES:
        return schema_type
    if schema_type in {"array", "object"}:
        return "json"
    return None
