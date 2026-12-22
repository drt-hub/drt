"""Type helpers shared by DuckDB writes and exact diff comparisons."""

from __future__ import annotations

import datetime as dt
import json
import re
import struct
import uuid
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

_NESTED_LEAF_IDS = frozenset(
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
        "double",
    }
)

# The client refuses wider Python ints for every target type, BIGNUM and DOUBLE included.
_BINDER_INT_MIN = -(2**127)
_BINDER_INT_MAX = 2**128 - 1
_INTEGER_BOUNDS = {
    "tinyint": (-(2**7), 2**7 - 1),
    "smallint": (-(2**15), 2**15 - 1),
    "integer": (-(2**31), 2**31 - 1),
    "bigint": (-(2**63), 2**63 - 1),
    "hugeint": (-(2**127), 2**127 - 1),
    "utinyint": (0, 2**8 - 1),
    "usmallint": (0, 2**16 - 1),
    "uinteger": (0, 2**32 - 1),
    "ubigint": (0, 2**64 - 1),
    "uhugeint": (0, 2**128 - 1),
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
        return type_id in _NESTED_LEAF_IDS and not _is_json_type(column_type)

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


def _normalized_type_text(declared_type: Any) -> str:
    return " ".join(str(declared_type).upper().split())


def _is_json_type(declared_type: Any) -> bool:
    return _normalized_type_text(declared_type).split("(", 1)[0].strip() == "JSON"


def _scalar_type_id(declared_type: Any) -> str | None:
    type_id = _type_id(declared_type)
    if type_id is not None:
        return type_id
    base = _normalized_type_text(declared_type).split("(", 1)[0].strip()
    return {
        "NUMERIC": "decimal",
        "DECIMAL": "decimal",
        "DOUBLE PRECISION": "double",
        "REAL": "float",
        "FLOAT": "float",
        "TIMESTAMPTZ": "timestamp with time zone",
        "TIMESTAMP WITH TIME ZONE": "timestamp with time zone",
        "CHAR": "varchar",
        "BPCHAR": "varchar",
        "TEXT": "varchar",
        "STRING": "varchar",
    }.get(base, base.casefold())


def _float32_is_exact(value: float | int) -> bool:
    if isinstance(value, float) and (value != value or value in {float("inf"), float("-inf")}):
        return True
    try:
        packed = struct.pack("!f", value)
    except (OverflowError, struct.error):
        return False
    converted = struct.unpack("!f", packed)[0]
    return bool(converted == value)


def _double_is_exact(value: int) -> bool:
    try:
        converted = float(value)
    except (OverflowError, ValueError):
        return False
    return converted not in {float("inf"), float("-inf")} and int(converted) == value


def _json_value_fits(value: Any) -> str | None:
    if type(value) is Decimal:
        return None if value.is_finite() else "JSON Decimal values must be finite"
    if value is None or type(value) in {bool, int, float, str}:
        return None
    if isinstance(value, (list, tuple)):
        for item in value:
            reason = _json_value_fits(item)
            if reason is not None:
                return reason
        return None
    if isinstance(value, dict):
        for key, item in value.items():
            try:
                _json_key(key)
            except TypeError as error:
                return str(error)
            reason = _json_value_fits(item)
            if reason is not None:
                return reason
        return None
    return f"JSON does not accept {type(value).__name__} values"


def _nested_value_fits(declared_type: Any, value: Any) -> str | None:
    """Validate nested values using the intentionally smaller documented leaf set."""
    if value is None:
        return None
    type_id = _type_id(declared_type)
    if type_id not in _NESTED_CONTAINER_IDS:
        if type_id not in _NESTED_LEAF_IDS or _is_json_type(declared_type):
            return "nested DECIMAL/temporal values are not supported yet"
        return value_fits(declared_type, value)

    children = _children(declared_type)
    if not children:
        return "nested DuckDB types need declared child types"
    if type_id in {"list", "array"}:
        if type(value) is not list:
            return f"nested {str(declared_type).upper()} values accept only list values"
        if type_id == "array":
            match = re.search(r"\[(\d+)\]$", _normalized_type_text(declared_type))
            if match is not None and len(value) != int(match.group(1)):
                return f"nested {str(declared_type).upper()} values have the wrong length"
        return next(
            (reason for item in value if (reason := _nested_value_fits(children[0], item))),
            None,
        )
    if type_id == "struct":
        if type(value) is not dict:
            return f"nested {str(declared_type).upper()} values accept only dict values"
        fields = {str(name): child for name, child in getattr(declared_type, "children", [])}
        if set(value) != set(fields):
            return f"nested {str(declared_type).upper()} values must match declared fields"
        return next(
            (
                reason
                for name, child in fields.items()
                if (reason := _nested_value_fits(child, value[name]))
            ),
            None,
        )
    if type_id == "map":
        if type(value) is not dict:
            return f"nested {str(declared_type).upper()} values accept only dict values"
        key_type, value_type = children
        for key, item in value.items():
            reason = _nested_value_fits(key_type, key) or _nested_value_fits(value_type, item)
            if reason is not None:
                return reason
        return None
    if type_id == "union":
        union_children = (
            children[1:] if not getattr(declared_type, "children", [])[0][0] else children
        )
        if any(
            _type_id(child) not in _NESTED_LEAF_IDS or _is_json_type(child)
            for child in union_children
        ):
            return "nested DECIMAL/temporal values are not supported yet"
        return next(
            (
                reason
                for child in union_children
                if (reason := _nested_value_fits(child, value)) is None
            ),
            "nested DECIMAL/temporal values are not supported yet",
        )
    return "nested DECIMAL/temporal values are not supported yet"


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
    """Return whether an int or Decimal fits a DuckDB DECIMAL without rounding."""
    if type(value) is int:
        value = Decimal(value)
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


def value_fits(declared_type: Any, value: Any) -> str | None:
    """Return a reason when *value* cannot reach *declared_type* unchanged.

    This is the single Python-to-DuckDB compatibility contract used before a
    write and before a DuckDB plan/diff.  ``None`` is intentionally accepted
    before inspecting the declared type, including unsupported DuckDB types.
    """
    if value is None:
        return None
    if isinstance(declared_type, str):
        normalized = _normalized_type_text(declared_type)
        array_match = re.match(r"^(.*)\[(\d*)\]$", normalized)
        if array_match is not None:
            if type(value) is not list:
                return f"nested {normalized} values accept only list values"
            expected_length = array_match.group(2)
            if expected_length and len(value) != int(expected_length):
                return f"nested {normalized} values have the wrong length"
            child_type = array_match.group(1)
            child_id = _scalar_type_id(child_type)
            if child_id not in _NESTED_LEAF_IDS:
                return "nested DECIMAL/temporal values are not supported yet"
            return next(
                (reason for item in value if (reason := value_fits(child_type, item))),
                None,
            )
    if is_nested_container_type(declared_type):
        return _nested_value_fits(declared_type, value)

    type_id = _scalar_type_id(declared_type)
    if type_id is None:
        return "this DuckDB type is not supported yet"
    if _is_json_type(declared_type):
        return _json_value_fits(value)

    if type(value) is int and not _BINDER_INT_MIN <= value <= _BINDER_INT_MAX:
        return "integer is outside the 128-bit range DuckDB's Python client can bind"
    if type_id in _INTEGER_BOUNDS:
        if type(value) is not int:
            return f"{str(declared_type).upper()} accepts only Python int values"
        lower, upper = _INTEGER_BOUNDS[type_id]
        if not lower <= value <= upper:
            return f"{str(declared_type).upper()} value is outside its declared range"
        return None
    if type_id == "bignum":
        return None if type(value) is int else "BIGNUM accepts only Python int values"
    if type_id == "double":
        if type(value) is float:
            return None
        if type(value) is int and _double_is_exact(value):
            return None
        return "DOUBLE accepts Python float values or exactly representable int values"
    if type_id == "float":
        if type(value) in {float, int} and _float32_is_exact(value):
            return None
        return "FLOAT/REAL accepts only exactly representable Python float or int values"
    if type_id == "boolean":
        return None if type(value) is bool else "BOOLEAN accepts only Python bool values"
    if type_id == "varchar":
        return None if type(value) is str else "VARCHAR accepts only Python str values"
    if type_id == "decimal":
        if type(value) not in {int, Decimal}:
            if isinstance(value, Real) and not isinstance(value, Integral):
                return "does not accept float values for DECIMAL target"
            return "accepts only int or Decimal values for DECIMAL target"
        return (
            None
            if decimal_is_exact(value, declared_type)
            else (
                f"value cannot be represented exactly as {str(declared_type).upper()}; "
                "refusing DuckDB DECIMAL rounding"
            )
        )
    if type_id == "date":
        if type(value) is dt.date:
            return None
        if isinstance(value, dt.datetime):
            if value.utcoffset() is not None:
                return "timezone-aware datetimes are rejected unless the target is TIMESTAMPTZ"
            return "naive datetimes are accepted only by TIMESTAMP"
        if isinstance(value, dt.time):
            return "time values are accepted only by timezone-naive TIME"
        return "DATE accepts only Python date values"
    if type_id == "time":
        if isinstance(value, dt.time) and value.utcoffset() is None:
            return None
        if isinstance(value, dt.datetime) and value.utcoffset() is None:
            return "naive datetimes are accepted only by TIMESTAMP"
        if isinstance(value, dt.datetime) and value.utcoffset() is not None:
            return "timezone-aware datetimes are rejected unless the target is TIMESTAMPTZ"
        return "TIME accepts only timezone-naive Python time values"
    if type_id == "timestamp":
        if isinstance(value, dt.datetime) and value.utcoffset() is None:
            return None
        if isinstance(value, dt.datetime):
            return "timezone-aware datetimes are rejected unless the target is TIMESTAMPTZ"
        if type(value) is dt.date:
            return "date values are accepted only by DATE"
        return "TIMESTAMP accepts only naive Python datetime values"
    if type_id == "timestamp with time zone":
        if isinstance(value, dt.datetime) and value.utcoffset() is not None:
            return None
        if isinstance(value, dt.datetime):
            return "naive datetimes are rejected, use a timezone-aware datetime"
        return "TIMESTAMPTZ accepts only timezone-aware Python datetime values"
    if type_id == "uuid":
        return None if type(value) is uuid.UUID else "UUID accepts only Python UUID values"
    if type_id == "blob":
        return None if type(value) is bytes else "BLOB accepts only Python bytes values"
    return "this DuckDB type is not supported yet"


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
