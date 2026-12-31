"""Which destination column type an AI output property maps to (``output_columns``)."""

from __future__ import annotations

from typing import Any

import pytest

from drt.config.ai_schema import infer_ai_output_column_type


@pytest.mark.parametrize(
    ("schema", "expected"),
    [
        ({"type": "string"}, "string"),
        ({"type": "number", "enum": [1, 2]}, "number"),
        ({"type": "number", "const": 1}, "number"),
        ({"type": ["string", "null"]}, "string"),
        ({"type": ["integer", "null"], "enum": [1, None]}, "integer"),
        ({"type": ["boolean", "null"], "const": True}, "boolean"),
        ({"enum": ["safe", "risky", None]}, "string"),
        ({"enum": [True, False]}, "boolean"),
        ({"enum": [1.5]}, "number"),
        ({"const": 3}, "integer"),
        ({"const": [1]}, "json"),
        ({"const": {"a": 1}}, "json"),
        ({"anyOf": [{"type": "string"}, {"type": "null"}]}, "string"),
        ({"oneOf": [{"const": 1}, {"const": None}]}, "integer"),
        ({"type": "object"}, "json"),
        ({"type": "array"}, "json"),
    ],
)
def test_determinable_schemas(schema: dict[str, Any], expected: str) -> None:
    assert infer_ai_output_column_type(schema) == expected


@pytest.mark.parametrize(
    "schema",
    [
        None,
        {},
        {"$ref": "#/$defs/x"},
        {"type": "null"},
        {"enum": []},
        {"enum": "safe"},
        {"enum": ["a", 1]},
        {"enum": [object()]},
        {"const": object()},
        {"type": "text"},
        {"type": "string", "enum": [1]},
        {"type": "string", "const": 1},
        {"type": "string", "const": object()},
        {"type": []},
        {"type": ["string", "text"]},
        {"type": ["string", "integer"]},
        {"type": ["string", "null"], "enum": [1]},
        {"type": ["string", "null"], "const": 1},
        {"anyOf": []},
        {"anyOf": "x"},
        {"anyOf": [{"type": "string"}, {"$ref": "#/x"}]},
        {"anyOf": [{"type": "string"}, {"type": "integer"}]},
        {"anyOf": [{"type": "string"}]},
        {"anyOf": [{"type": "string"}, {"type": "string"}]},
    ],
)
def test_ambiguous_schemas_have_no_type(schema: Any) -> None:
    assert infer_ai_output_column_type(schema) is None


def test_column_types_refuse_an_ambiguous_property() -> None:
    from types import SimpleNamespace

    from drt.engine.contract import ai_output_column_types

    config = SimpleNamespace(
        output_schema={"properties": {"x": {}}}, output_columns={"x": "x_column"}
    )
    with pytest.raises(ValueError, match="determinable JSON type"):
        ai_output_column_types(config)
