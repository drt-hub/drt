"""Type helpers shared by DuckDB writes and exact diff comparisons."""

from __future__ import annotations

import datetime as dt
import json
import re
import struct
import uuid
from dataclasses import dataclass
from decimal import Decimal, localcontext
from numbers import Integral, Real
from typing import Any

_NESTED_CONTAINER_IDS = frozenset({"struct", "list", "map", "union", "array"})


@dataclass(frozen=True)
class _DuckDBTypeSupport:
    """The single support record for one DuckDB logical type id."""

    write: bool
    diff_kind: str | None = None
    nested_leaf: bool = False
    keyed_read: bool = False
    container: bool = False


# Keep all DuckDB type decisions here.  The rendered type text is only an
# aliasing layer below: DuckDBPyType.id is the authority whenever it exists.
_DUCKDB_TYPE_SUPPORT: dict[str, _DuckDBTypeSupport] = {
    "tinyint": _DuckDBTypeSupport(True, "integer", True, True),
    "smallint": _DuckDBTypeSupport(True, "integer", True, True),
    "integer": _DuckDBTypeSupport(True, "integer", True, True),
    "bigint": _DuckDBTypeSupport(True, "integer", True, True),
    "hugeint": _DuckDBTypeSupport(True, "integer", True, True),
    "utinyint": _DuckDBTypeSupport(True, "integer", True, True),
    "usmallint": _DuckDBTypeSupport(True, "integer", True, True),
    "uinteger": _DuckDBTypeSupport(True, "integer", True, True),
    "ubigint": _DuckDBTypeSupport(True, "integer", True, True),
    "uhugeint": _DuckDBTypeSupport(True, "integer", True, True),
    "decimal": _DuckDBTypeSupport(True, "decimal", False, True),
    "date": _DuckDBTypeSupport(True, "date", False, True),
    "time": _DuckDBTypeSupport(True, "time", False, True),
    "timestamp": _DuckDBTypeSupport(True, "timestamp", False, True),
    "timestamp with time zone": _DuckDBTypeSupport(True, "timestamptz", False, True),
    "boolean": _DuckDBTypeSupport(True, "boolean", True, True),
    # DuckDB's default VARCHAR collation is binary, so Python str equality is
    # exact for a key only after the destination validates that no explicit
    # collation is attached to the target table. That live-catalog check lives
    # in query.py.
    "varchar": _DuckDBTypeSupport(True, "varchar", True, True),
    "blob": _DuckDBTypeSupport(True, "blob", False, True),
    "uuid": _DuckDBTypeSupport(True, "uuid", False, True),
    "float": _DuckDBTypeSupport(True, "real", False),
    "double": _DuckDBTypeSupport(True, "double", True),
    # ENUM values compare as strings, but do not inherit VARCHAR collation
    # requirements: DuckDB's collation guard is table-wide and an unrelated
    # collated VARCHAR column must not make an ENUM key unavailable.
    "enum": _DuckDBTypeSupport(True, "enum", True, True),
    # DuckDB exposes JSON as a VARCHAR-compatible logical type object.  Its
    # rendered name keeps it write-supported but it remains outside exact diff.
    "json": _DuckDBTypeSupport(True),
    "struct": _DuckDBTypeSupport(True, container=True),
    "list": _DuckDBTypeSupport(True, container=True),
    "array": _DuckDBTypeSupport(True, container=True),
    "map": _DuckDBTypeSupport(True, container=True),
    "bignum": _DuckDBTypeSupport(False),
    "union": _DuckDBTypeSupport(False, container=True),
}

_NESTED_LEAF_IDS = frozenset(
    type_id for type_id, support in _DUCKDB_TYPE_SUPPORT.items() if support.nested_leaf
)

# Managed-table declarations use drt's portable contract vocabulary. Source
# metadata may additionally provide SQL/DuckDB spellings; keeping both here
# makes CREATE and ALTER use one mapping and one value-fidelity contract.
_MANAGED_DUCKDB_TYPE_MAP = {
    "string": "VARCHAR",
    "text": "VARCHAR",
    "varchar": "VARCHAR",
    "char": "VARCHAR",
    "bpchar": "VARCHAR",
    "number": "DOUBLE",
    "double": "DOUBLE",
    "double precision": "DOUBLE",
    "float": "DOUBLE",
    "real": "DOUBLE",
    "integer": "BIGINT",
    "int": "BIGINT",
    "int2": "BIGINT",
    "int4": "BIGINT",
    "int8": "BIGINT",
    "tinyint": "BIGINT",
    "smallint": "BIGINT",
    "bigint": "BIGINT",
    "hugeint": "HUGEINT",
    "boolean": "BOOLEAN",
    "bool": "BOOLEAN",
    "timestamp": "TIMESTAMPTZ",
    "timestamptz": "TIMESTAMPTZ",
    "timestamp with time zone": "TIMESTAMPTZ",
    "timestamp without time zone": "TIMESTAMP",
    "date": "DATE",
    "time": "TIME",
    "json": "JSON",
    "blob": "BLOB",
    "binary": "BLOB",
    "uuid": "UUID",
}


def managed_duckdb_type(source_type: str) -> str | None:
    """Map a portable or source-metadata type to a managed DuckDB type."""
    normalized = " ".join(source_type.strip().casefold().split())
    mapped = _MANAGED_DUCKDB_TYPE_MAP.get(normalized)
    if mapped is not None:
        return mapped
    if normalized.startswith(("decimal(", "numeric(")):
        return normalized.upper().replace("NUMERIC", "DECIMAL", 1)
    # Nested types stay unmapped: their text cannot be checked against values, so
    # the caller infers a type from the values instead.
    return None


# The client refuses wider Python ints for every supported target type.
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

    def supported(data_type: str) -> str:
        type_id = _scalar_type_id(data_type)
        support = _DUCKDB_TYPE_SUPPORT.get(type_id or "")
        if support is None or not support.write:
            raise ValueError(
                f"DuckDB managed column {column!r} inferred unsupported type {data_type}; "
                "cast the model output to a supported type."
            )
        return data_type

    kinds = {"bool" if isinstance(value, bool) else type(value).__name__ for value in present}
    if kinds == {"bool"}:
        return supported("BOOLEAN")
    if kinds <= {"int"}:
        minimum = min(present)
        maximum = max(present)
        if minimum < -(2**127) or maximum > 2**127 - 1:
            if any(abs(value).bit_length() > 128 for value in present):
                raise ValueError(
                    f"DuckDB managed column {column!r} contains an integer outside the "
                    "Python adapter's exact 128-bit binding range; cast it explicitly."
                )
            return supported("BIGNUM")
        if minimum >= -(2**63) and maximum <= 2**63 - 1:
            return supported("BIGINT")
        return supported("HUGEINT")
    if kinds <= {"float"}:
        return supported("DOUBLE")
    if kinds <= {"int", "Decimal"}:
        decimals = [Decimal(value) for value in present]
        precision, scale = _decimal_shape(decimals, column)
        return supported(f"DECIMAL({precision}, {scale})")
    if kinds == {"str"}:
        return supported("VARCHAR")
    if kinds == {"bytes"}:
        return supported("BLOB")
    if kinds == {"UUID"}:
        return supported("UUID")
    if kinds == {"date"}:
        return supported("DATE")
    if kinds == {"datetime"}:
        aware = {value.utcoffset() is not None for value in present}
        if len(aware) != 1:
            raise ValueError(
                f"DuckDB managed column {column!r} mixes timezone-aware and naive datetimes; "
                "cast the model output to one timestamp kind."
            )
        return supported("TIMESTAMPTZ" if True in aware else "TIMESTAMP")
    if kinds == {"time"}:
        if any(value.utcoffset() is not None for value in present):
            raise ValueError(
                f"DuckDB managed column {column!r} contains timezone-aware TIME values; "
                "DuckDB managed inference supports timezone-naive TIME only."
            )
        return supported("TIME")
    if kinds <= {"dict", "list"}:
        return supported("JSON")
    raise ValueError(
        f"DuckDB managed column {column!r} has mixed or unsupported Python value types "
        f"{sorted(kinds)!r}; cast the model output to one exact DuckDB-supported type."
    )


def is_nested_container_type(column_type: Any) -> bool:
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


def _enum_labels(column_type: Any) -> frozenset[str] | None:
    if _type_id(column_type) != "enum":
        if isinstance(column_type, str) and _scalar_type_id(column_type) == "enum":
            labels = re.findall(r"'((?:''|[^'])*)'", column_type)
            return frozenset(label.replace("''", "'") for label in labels)
        return None
    try:
        children = column_type.children
    except (AttributeError, TypeError, ValueError):
        return None
    for child_name, values in children:
        if str(child_name).lower() == "values" and isinstance(values, (list, tuple)):
            return frozenset(str(value) for value in values)
    return None


def _support_for_type(column_type: Any) -> _DuckDBTypeSupport | None:
    return _DUCKDB_TYPE_SUPPORT.get(_scalar_type_id(column_type) or "")


def _nested_type_is_supported(column_type: Any) -> bool:
    type_id = _type_id(column_type)
    if type_id not in _NESTED_CONTAINER_IDS:
        support = _support_for_type(column_type)
        if support is None or not support.write or not support.nested_leaf:
            return False
        return type_id != "enum" or _enum_labels(column_type) is not None

    support = _support_for_type(column_type)
    if support is None or not support.write or not support.container or type_id == "union":
        return False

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
    support = _support_for_type(column_type)
    if support is None or not support.write:
        return False
    if support.container:
        return _nested_type_is_supported(column_type)
    return _scalar_type_id(column_type) != "enum" or _enum_labels(column_type) is not None


def nested_type_contains_unsupported_scalar(column_type: Any) -> bool:
    """Return whether a nested DuckDB type is not safe to bind."""
    return (
        is_nested_container_type(column_type)
        and _type_id(column_type) != "union"
        and not is_supported_duckdb_type(column_type)
    )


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


def duckdb_diff_kind(column_type: Any) -> str | None:
    """Return the exact-comparison family from the shared support table."""
    if is_nested_container_type(column_type) or _is_json_type(column_type):
        return None
    support = _support_for_type(column_type)
    return support.diff_kind if support is not None else None


def duckdb_key_type_supported(column_type: Any) -> bool:
    """Return whether a DuckDB type is allowed in a keyed read-back."""
    if is_nested_container_type(column_type) or _is_json_type(column_type):
        return False
    support = _support_for_type(column_type)
    return support is not None and support.keyed_read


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
        support = _support_for_type(declared_type)
        if (
            support is None
            or not support.write
            or not support.nested_leaf
            or _is_json_type(declared_type)
        ):
            return "nested DECIMAL/temporal values are not supported yet"
        return value_fits(declared_type, value)

    support = _support_for_type(declared_type)
    if support is None or not support.write or not support.container or type_id == "union":
        return "this DuckDB type is not supported yet"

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
        return "this DuckDB type is not supported yet"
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
    support = _support_for_type(declared_type)
    if type_id is None or support is None or not support.write:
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
    if type_id == "enum":
        if type(value) is not str:
            return "ENUM accepts only Python str values"
        labels = _enum_labels(declared_type)
        if labels is None or value not in labels:
            return "ENUM value is not one of its declared labels"
        return None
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
