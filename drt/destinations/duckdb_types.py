"""Type helpers shared by DuckDB writes and exact diff comparisons."""

from __future__ import annotations

import json
import re
from decimal import Decimal, localcontext
from numbers import Integral, Real
from typing import Any

_NESTED_CONTAINER_IDS = frozenset({"struct", "list", "map", "union", "array"})
_EXACT_SCALAR_IDS = frozenset({"decimal", "date", "time", "timestamp", "timestamp with time zone"})
_PASS_THROUGH_SCALAR_IDS = frozenset(
    {
        "tinyint",
        "smallint",
        "integer",
        "bigint",
        "hugeint",
        "bignum",
        "utinyint",
        "usmallint",
        "uinteger",
        "ubigint",
        "uhugeint",
        "boolean",
        "varchar",
        "blob",
        "uuid",
        "float",
        "double",
        # DuckDB exposes JSON as a VARCHAR-compatible logical type in its
        # Python type object, so ``varchar`` above is the JSON object id too.
        "json",
        "enum",
    }
)


def _integer_digits(value: Decimal) -> int:
    if value.is_zero():
        return 1
    return max(value.adjusted() + 1, 0)


def _decimal_shape(values: list[Decimal], column: str) -> tuple[int, int]:
    """Return the exact DECIMAL shape needed for all values in a batch."""
    if any(not value.is_finite() for value in values):
        raise ValueError(
            f"DuckDB managed column {column!r} contains a non-finite DECIMAL value; "
            "cast it to a supported finite type before loading."
        )
    scale = max(max(-int(value.as_tuple().exponent), 0) for value in values)
    precision = max(_integer_digits(value) + scale for value in values)
    if precision > 38:
        raise ValueError(
            f"DuckDB managed column {column!r} needs DECIMAL({precision}, {scale}), "
            "but DuckDB DECIMAL precision is limited to 38; cast it explicitly to a "
            "supported type rather than allowing rounding."
        )
    return max(precision, 1), scale


def infer_managed_duckdb_type(values: list[Any], column: str) -> str:
    """Infer an exact DuckDB type from every value in one destination batch.

    This is deliberately conservative.  Managed DDL is a durable schema choice,
    so mixed scalar families and values outside the driver's exact integer/
    decimal limits fail instead of being coerced to a wider or lossy type.
    """
    present = [value for value in values if value is not None]
    if not present:
        raise ValueError(
            f"DuckDB managed column {column!r} is NULL in every row of the first batch; "
            "declare a non-NULL value or cast the model output so drt can infer its type."
        )

    kinds = {"bool" if isinstance(value, bool) else type(value).__name__ for value in present}
    if kinds == {"bool"}:
        return "BOOLEAN"
    if kinds <= {"int"}:
        minimum = min(present)
        maximum = max(present)
        if minimum < -(2**127) or maximum > 2**127 - 1:
            if any(abs(value).bit_length() > 128 for value in present):
                raise ValueError(
                    f"DuckDB managed column {column!r} contains an integer outside the "
                    "Python adapter's exact 128-bit binding range; cast it explicitly."
                )
            return "BIGNUM"
        if minimum >= -(2**63) and maximum <= 2**63 - 1:
            return "BIGINT"
        return "HUGEINT"
    if kinds <= {"float"}:
        return "DOUBLE"
    if kinds <= {"int", "Decimal"}:
        decimals = [Decimal(value) for value in present]
        precision, scale = _decimal_shape(decimals, column)
        return f"DECIMAL({precision}, {scale})"
    if kinds == {"str"}:
        return "VARCHAR"
    if kinds == {"bytes"}:
        return "BLOB"
    if kinds == {"UUID"}:
        return "UUID"
    if kinds == {"date"}:
        return "DATE"
    if kinds == {"datetime"}:
        aware = {value.utcoffset() is not None for value in present}
        if len(aware) != 1:
            raise ValueError(
                f"DuckDB managed column {column!r} mixes timezone-aware and naive datetimes; "
                "cast the model output to one timestamp kind."
            )
        return "TIMESTAMPTZ" if True in aware else "TIMESTAMP"
    if kinds == {"time"}:
        if any(value.utcoffset() is not None for value in present):
            raise ValueError(
                f"DuckDB managed column {column!r} contains timezone-aware TIME values; "
                "DuckDB managed inference supports timezone-naive TIME only."
            )
        return "TIME"
    if kinds <= {"dict", "list"}:
        return "JSON"
    raise ValueError(
        f"DuckDB managed column {column!r} has mixed or unsupported Python value types "
        f"{sorted(kinds)!r}; cast the model output to one exact DuckDB-supported type."
    )


def is_nested_container_type(column_type: str) -> bool:
    """Return whether a DuckDB catalog type is a nested container."""
    type_id = getattr(column_type, "id", None)
    if type_id is not None:
        return str(type_id).lower() in _NESTED_CONTAINER_IDS
    normalized = " ".join(column_type.upper().split())
    return normalized.startswith(("STRUCT(", "LIST(", "MAP(", "UNION(", "ARRAY(")) or bool(
        re.search(r"\[\d*\]$", normalized)
    )


def _type_id(column_type: Any) -> str | None:
    type_id = getattr(column_type, "id", None)
    if type_id is None:
        return None
    return str(type_id).lower()


def _children(column_type: Any) -> list[Any] | None:
    try:
        children = column_type.children
    except (AttributeError, TypeError, ValueError):
        return None
    return [child_type for _child_name, child_type in children if _type_id(child_type) is not None]


def _nested_type_is_supported(column_type: Any) -> bool:
    type_id = _type_id(column_type)
    if type_id not in _NESTED_CONTAINER_IDS:
        return type_id in _PASS_THROUGH_SCALAR_IDS

    children = _children(column_type)
    if children is None:
        return False
    return bool(children) and all(_nested_type_is_supported(child_type) for child_type in children)


def is_supported_duckdb_type(column_type: Any) -> bool:
    """Return whether a DuckDB type is safe to bind on the destination path.

    This deliberately uses DuckDBPyType's ``id`` and ``children`` rather than
    the rendered type name.  Unknown scalar ids fail closed, and nested values
    are accepted only when every typed leaf is a pass-through scalar.
    """
    type_id = _type_id(column_type)
    if type_id in _EXACT_SCALAR_IDS or type_id in _PASS_THROUGH_SCALAR_IDS:
        return True
    if type_id in _NESTED_CONTAINER_IDS:
        return _nested_type_is_supported(column_type)
    return False


def nested_type_contains_unsupported_scalar(column_type: Any) -> bool:
    """Return whether a nested DuckDB type is not safe to bind."""
    return is_nested_container_type(column_type) and not is_supported_duckdb_type(column_type)


def decimal_parts(column_type: Any) -> tuple[int, int] | None:
    """Return ``(precision, scale)`` for a catalog DECIMAL/NUMERIC type."""
    type_id = _type_id(column_type)
    if type_id is not None:
        if type_id != "decimal":
            return None
        try:
            raw_children = column_type.children
        except (AttributeError, TypeError, ValueError):
            return None
        values = {
            str(child_name).lower(): child_value
            for child_name, child_value in raw_children
            if child_name in {"precision", "scale"}
        }
        precision = values.get("precision")
        scale = values.get("scale")
        if type(precision) is int and type(scale) is int:
            return precision, scale
        return None
    if not isinstance(column_type, str):
        return None
    normalized = " ".join(column_type.upper().split())
    base, separator, parameters = normalized.partition("(")
    if base not in {"DECIMAL", "NUMERIC"} or not separator or not parameters.endswith(")"):
        return None
    try:
        precision, scale = (int(part.strip()) for part in parameters[:-1].split(",", 1))
    except (TypeError, ValueError):
        return None
    return precision, scale


def decimal_is_exact(value: Any, column_type: Any) -> bool:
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


def decimal_quantize(value: Decimal, column_type: Any) -> Decimal:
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
