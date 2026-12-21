"""Type helpers shared by DuckDB writes and exact diff comparisons."""

from __future__ import annotations

import json
import re
from decimal import Decimal, localcontext
from numbers import Integral, Real
from typing import Any

_NESTED_CONTAINER_IDS = {"struct", "list", "map", "union", "array"}
_UNSUPPORTED_NESTED_SCALAR_IDS = {
    "decimal",
    "numeric",
    "float",
    "real",
    "date",
    "time",
    "timetz",
    "timestamp",
    "timestamp with time zone",
    "timestamptz",
    "interval",
}


def is_nested_container_type(column_type: str) -> bool:
    """Return whether a DuckDB catalog type is a nested container."""
    type_id = getattr(column_type, "id", None)
    if type_id is not None:
        return str(type_id).lower() in _NESTED_CONTAINER_IDS
    normalized = " ".join(column_type.upper().split())
    return normalized.startswith(("STRUCT(", "LIST(", "MAP(", "UNION(", "ARRAY(")) or bool(
        re.search(r"\[\d*\]$", normalized)
    )


def nested_type_contains_unsupported_scalar(column_type: Any) -> bool:
    """Return whether a DuckDB nested type contains an unsupported scalar.

    DuckDB's relation description exposes nested types as ``DuckDBPyType``
    objects.  Their ``id`` and ``children`` are authoritative; parsing the
    rendered type would mistake a STRUCT field named ``date`` or ``decimal``
    for a nested scalar type.
    """
    type_id = getattr(column_type, "id", None)
    if type_id is None or str(type_id).lower() not in _NESTED_CONTAINER_IDS:
        return False

    try:
        children = column_type.children
    except (AttributeError, TypeError, ValueError):
        return False
    for _child_name, child_type in children:
        child_id = getattr(child_type, "id", None)
        if child_id is None:
            continue
        normalized_id = str(child_id).lower()
        if normalized_id in _UNSUPPORTED_NESTED_SCALAR_IDS:
            return True
        if normalized_id in _NESTED_CONTAINER_IDS and nested_type_contains_unsupported_scalar(
            child_type
        ):
            return True
    return False


def decimal_parts(column_type: str) -> tuple[int, int] | None:
    """Return ``(precision, scale)`` for a catalog DECIMAL/NUMERIC type."""
    normalized = " ".join(column_type.upper().split())
    base, separator, parameters = normalized.partition("(")
    if base not in {"DECIMAL", "NUMERIC"} or not separator or not parameters.endswith(")"):
        return None
    try:
        precision, scale = (int(part.strip()) for part in parameters[:-1].split(",", 1))
    except (TypeError, ValueError):
        return None
    return precision, scale


def decimal_is_exact(value: Any, column_type: str) -> bool:
    """Return whether a Decimal fits a DuckDB DECIMAL without rounding."""
    if type(value) is not Decimal or not value.is_finite():
        return False
    parts = decimal_parts(column_type)
    if parts is None:
        return False
    precision, scale = parts
    exponent = value.as_tuple().exponent
    if not isinstance(exponent, int):
        return False

    # Normalize the numeric value before counting digits.  In particular, a
    # zero's coefficient is represented by one zero digit regardless of how
    # many trailing fractional zeroes the source carried.
    with localcontext() as context:
        context.prec = max(28, len(value.as_tuple().digits) + abs(exponent) + 2)
        normalized = value.normalize()
    if normalized.is_zero():
        return True

    normalized_exponent = normalized.as_tuple().exponent
    if not isinstance(normalized_exponent, int):
        return False
    fractional_digits = max(-normalized_exponent, 0)
    if fractional_digits > scale:
        return False

    integer_digits = max(normalized.adjusted() + 1, 0)
    return integer_digits + scale <= precision


def decimal_quantize(value: Decimal, column_type: str) -> Decimal:
    """Normalize an exact Decimal to the target scale before binding it.

    DuckDB's Python adapter can misread a Decimal whose exponent is positive
    (for example, ``Decimal("1E+2")``) as ``1``. Binding the fixed-scale
    representation avoids that negative-source-scale corruption.
    """
    parts = decimal_parts(column_type)
    if parts is None:
        return value
    _precision, scale = parts
    exponent = value.as_tuple().exponent
    if not isinstance(exponent, int):
        raise ValueError("DuckDB DECIMAL values must be finite")
    with localcontext() as context:
        context.prec = max(28, len(value.as_tuple().digits) + abs(exponent) + 2)
        return value.quantize(Decimal(1).scaleb(-scale))


def is_float_like(value: Any) -> bool:
    """Return whether a value is a float-like real, including NumPy scalars."""
    return isinstance(value, Real) and not isinstance(value, Integral)


def decimal_plain(value: Decimal) -> Decimal:
    """Return an exact Decimal with its exponent expanded to plain notation."""
    return Decimal(format(value, "f"))


def _json_key(value: Any) -> str:
    if isinstance(value, str):
        return value
    if value is None:
        return "null"
    if type(value) is bool:
        return "true" if value else "false"
    if type(value) in {int, float}:
        return json.dumps(value, ensure_ascii=False)
    raise TypeError(
        f"JSON object keys must be strings or scalar values, not {type(value).__name__}"
    )


def _json_text(value: Any) -> str:
    if type(value) is Decimal:
        if not value.is_finite():
            raise ValueError("DuckDB JSON Decimal values must be finite")
        return format(value, "f")
    if isinstance(value, dict):
        items = [
            f"{json.dumps(_json_key(key), ensure_ascii=False)}: {_json_text(item)}"
            for key, item in value.items()
        ]
        return "{" + ", ".join(items) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_json_text(item) for item in value) + "]"
    if isinstance(value, (bool, int, float, str)) or value is None:
        return json.dumps(value, ensure_ascii=False)
    return json.dumps(value, ensure_ascii=False, default=str)


def json_bind(value: Any) -> Any:
    """Serialize JSON values while keeping Decimal values as exact numbers."""
    if isinstance(value, (dict, list, tuple, Decimal)):
        return _json_text(value)
    if isinstance(value, (bool, int, float)):
        return json.dumps(value, ensure_ascii=False)
    return value
