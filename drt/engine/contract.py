"""Pure first-batch validation for portable sync column contracts (#761).

Python values map to the public portable types as follows:

* ``str`` -> ``string``
* ``bool`` -> ``boolean`` (checked before ``int``; bool is never a number)
* ``int`` -> ``integer`` and is also compatible with ``number``
* ``float`` and ``decimal.Decimal`` -> ``number``
* ``datetime.datetime`` -> ``timestamp``
* ``datetime.date`` -> ``date``
* ``dict`` and ``list`` -> ``json``
* ``None`` is compatible with every declared type

Other Python types retain their class name in a violation so the operator can
see what the connector actually returned. The module performs no I/O and has
no observer dependency; the sync engine owns reporting and control flow.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Literal

from drt.config.models import ColumnConfig, MaskSpec

PortableType = Literal["string", "number", "integer", "boolean", "timestamp", "date", "json"]
ExtraColumnsPolicy = Literal["fail", "ignore", "drop"]


def declared_destination_types(
    columns: Sequence[ColumnConfig] | None,
    field_mappings: dict[str, str] | None,
    mask: dict[str, MaskSpec] | None = None,
) -> dict[str, str]:
    """Portable declared types keyed by the destination-facing column name."""
    return destination_column_types(
        {column.name: column.type for column in columns or ()}, field_mappings, mask
    )


def destination_column_types(
    source_types: Mapping[str, str],
    field_mappings: dict[str, str] | None,
    mask: dict[str, MaskSpec] | None,
) -> dict[str, str]:
    """Map source types to their post-rename, post-mask destination shape."""
    mappings = field_mappings or {}
    masked = set(mask or {})
    destination_types: dict[str, str] = {}
    for source_name, data_type in source_types.items():
        destination_name = mappings.get(source_name, source_name)
        destination_types[destination_name] = "string" if destination_name in masked else data_type
    return destination_types


def ai_output_column_types(ai_config: Any) -> dict[str, str]:
    """Return portable types for mapped AI columns used by managed tables."""
    properties = ai_config.output_schema.get("properties", {})
    types: dict[str, str] = {}
    for property_name, column_name in ai_config.output_columns.items():
        schema = properties.get(property_name, {})
        declared = schema.get("type") if isinstance(schema, dict) else None
        if isinstance(declared, list):
            nullable_scalar_types = set(declared) - {"null"}
            declared = (
                next(iter(nullable_scalar_types)) if len(nullable_scalar_types) == 1 else None
            )
        if declared is None and isinstance(schema, dict):
            for keyword in ("anyOf", "oneOf"):
                alternatives = schema.get(keyword)
                if not isinstance(alternatives, list) or len(alternatives) != 2:
                    continue
                alternative_types = [
                    alternative.get("type")
                    for alternative in alternatives
                    if isinstance(alternative, dict)
                ]
                nullable_alternative_types = [
                    type_name
                    for type_name in alternative_types
                    if isinstance(type_name, str) and type_name != "null"
                ]
                if (
                    len(alternative_types) == 2
                    and "null" in alternative_types
                    and len(nullable_alternative_types) == 1
                ):
                    declared = nullable_alternative_types[0]
                    break
        if declared == "string":
            data_type = "string"
        elif declared == "integer":
            data_type = "integer"
        elif declared == "number":
            data_type = "number"
        elif declared == "boolean":
            data_type = "boolean"
        else:
            # Arrays, objects, nullable/unions and schemas without a simple
            # scalar type are safest as a destination JSON value.
            data_type = "json"
        types[column_name] = data_type
    return types


@dataclass(frozen=True)
class ContractViolation:
    column: str
    expected: str
    actual: str


@dataclass(frozen=True)
class ContractCheck:
    violations: tuple[ContractViolation, ...] = ()

    @property
    def passed(self) -> bool:
        return not self.violations

    def message(self) -> str:
        details = "; ".join(
            f"{v.column!r} expected {v.expected}, actual {v.actual}" for v in self.violations
        )
        return f"Column contract violation: {details}."


def python_value_type(value: Any) -> str:
    """Return the portable name for a supported value, or its Python class name."""
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, str):
        return "string"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, (float, Decimal)):
        return "number"
    if isinstance(value, datetime):
        return "timestamp"
    if isinstance(value, date):
        return "date"
    if isinstance(value, (dict, list)):
        return "json"
    return type(value).__name__


def _compatible(expected: PortableType, value: Any) -> bool:
    actual = python_value_type(value)
    return actual == expected or (expected == "number" and actual == "integer")


def check_contract(
    records: Sequence[dict[str, Any]],
    columns: Sequence[ColumnConfig],
    on_extra_columns: ExtraColumnsPolicy,
) -> ContractCheck:
    """Compare a first extracted batch with a declared portable schema.

    Keys are unioned across the batch so sparse dictionaries do not make a
    column disappear merely because the first row omitted it. Types are checked
    for every non-null value in the batch, while duplicate actual type names are
    collapsed into one deterministic diagnostic.
    """
    declared = {
        column.name: (column.type, column._diagnostic_name or column.name) for column in columns
    }
    actual_names = {name for record in records for name in record}
    violations: list[ContractViolation] = []

    for name, (expected, diagnostic_name) in declared.items():
        if name not in actual_names:
            violations.append(ContractViolation(diagnostic_name, expected, "missing"))
            continue
        incompatible = sorted(
            {
                python_value_type(record[name])
                for record in records
                if name in record
                and record[name] is not None
                and not _compatible(expected, record[name])
            }
        )
        if incompatible:
            violations.append(
                ContractViolation(diagnostic_name, expected, " | ".join(incompatible))
            )

    if on_extra_columns == "fail":
        for name in sorted(actual_names - declared.keys()):
            actual_types = sorted(
                {
                    python_value_type(record[name])
                    for record in records
                    if name in record and record[name] is not None
                }
            )
            violations.append(
                ContractViolation(name, "not declared", " | ".join(actual_types) or "null")
            )

    return ContractCheck(tuple(violations))


def drop_extra_columns(
    records: Sequence[dict[str, Any]], columns: Sequence[ColumnConfig]
) -> list[dict[str, Any]]:
    """Return fresh records containing only declared keys, preserving key order."""
    declared = {column.name for column in columns}
    return [
        {name: value for name, value in record.items() if name in declared} for record in records
    ]
