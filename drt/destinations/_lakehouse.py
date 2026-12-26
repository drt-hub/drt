"""Shared, side-effect-free Delta Lake destination helpers (ADR 0031)."""

from __future__ import annotations

import hashlib
import io
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from drt.config.credentials import resolve_env_dict


def require_pyarrow(extra: str) -> Any:
    """Import PyArrow lazily with the connector's actionable install hint."""
    try:
        import pyarrow as pa
    except ImportError as exc:
        label = {"deltalake": "Delta Lake"}.get(extra, "Lakehouse")
        raise ImportError(f"{label} destination requires: pip install drt-core[{extra}]") from exc
    return pa


def _value_kind(value: Any) -> str:
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, Decimal):
        return "decimal"
    if isinstance(value, datetime):
        return "timestamp"
    if isinstance(value, date):
        return "date"
    if isinstance(value, str):
        return "string"
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "binary"
    if isinstance(value, (list, tuple)):
        return "list"
    if isinstance(value, dict):
        return "struct"
    return type(value).__name__


def _decimal_shape(value: Decimal) -> tuple[int, int]:
    """Return exact (precision, scale) without converting through float."""
    sign, digits, exponent = value.as_tuple()
    del sign
    if not isinstance(exponent, int):
        raise ValueError("Decimal value must be finite.")
    if not digits:
        digits = (0,)
    scale = max(-exponent, 0)
    integer_digits = len(digits) + max(exponent, 0)
    return max(len(digits), scale, integer_digits), scale


def _timestamp_is_aware(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() is not None


def _timestamp_signatures(value: Any) -> list[tuple[bool, str | None]]:
    """Collect timestamp timezone information from nested Arrow input values."""
    if isinstance(value, datetime):
        aware = _timestamp_is_aware(value)
        return [(aware, str(value.tzinfo) if aware else None)]
    if isinstance(value, Mapping):
        signatures: list[tuple[bool, str | None]] = []
        for key, item in value.items():
            signatures.extend(_timestamp_signatures(key))
            signatures.extend(_timestamp_signatures(item))
        return signatures
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        signatures = []
        for item in value:
            signatures.extend(_timestamp_signatures(item))
        return signatures
    return []


def _validate_nested_timestamps(column: str, values: list[Any]) -> None:
    signatures = [signature for value in values for signature in _timestamp_signatures(value)]
    if not signatures:
        return
    if len({aware for aware, _ in signatures}) != 1:
        raise TypeError(
            f"Arrow column {column!r} contains inconsistent timestamp timezone information."
        )
    timezones = {timezone for aware, timezone in signatures if aware}
    if len(timezones) > 1:
        raise TypeError(
            f"Arrow column {column!r} contains inconsistent timestamp timezone information."
        )


def _validate_column_values(column: str, values: list[Any]) -> str:
    _validate_nested_timestamps(column, values)
    present = [value for value in values if value is not None]
    if not present:
        return "null"

    kinds = {_value_kind(value) for value in present}
    if len(kinds) != 1:
        raise TypeError(
            f"Arrow column {column!r} contains incompatible value types: "
            + ", ".join(sorted(kinds))
        )
    kind = next(iter(kinds))

    if kind == "timestamp":
        aware = {_timestamp_is_aware(value) for value in present}
        if len(aware) != 1:
            raise TypeError(
                f"Arrow column {column!r} contains inconsistent timestamp timezone information."
            )
    return kind


def _convert_arrow_array(
    pa: Any, column: str, values: list[Any], *, arrow_type: Any | None = None
) -> Any:
    try:
        if arrow_type is None:
            return pa.array(values)
        return pa.array(values, type=arrow_type)
    except Exception as exc:
        raise TypeError(
            f"Arrow column {column!r} conversion failed: {type(exc).__name__}"
        ) from None


def resolve_write_options(options: Mapping[str, str]) -> dict[str, str]:
    """Resolve ``*_ENV`` options for a writer, refusing any unset variable.

    The shared resolver drops a missing one. For a write that would silently
    fall back to whatever ambient cloud identity the host has.
    """
    missing = sorted(
        name for key, name in options.items() if key.endswith("_ENV") and not os.environ.get(name)
    )
    if missing:
        raise ValueError(
            "Environment variable(s) required by the destination's storage options are "
            f"not set: {', '.join(missing)}."
        )
    return resolve_env_dict(dict(options))


def _survives_arrow(original: Any, restored: Any) -> bool:
    """Whether a nested value read back from Arrow is the value that went in.

    Arrow picks one type per nested field, so ``[2**53 + 1, 0.5]`` silently
    becomes floats. Comparing the result covers every such promotion.
    """
    if original is None or restored is None:
        return original is None and restored is None
    if isinstance(original, Mapping):
        # Arrow adds None for struct fields that only other rows have.
        return isinstance(restored, Mapping) and all(
            _survives_arrow(original.get(key), item) for key, item in restored.items()
        )
    if isinstance(original, Sequence) and not isinstance(original, (str, bytes, bytearray)):
        return (
            isinstance(restored, list)
            and len(original) == len(restored)
            and all(_survives_arrow(*pair) for pair in zip(original, restored))
        )
    if isinstance(original, (bool, int, float, Decimal)) and type(original) is not type(restored):
        return False
    return bool(original == restored) or (original != original and restored != restored)


def records_to_arrow_table(
    records: Sequence[Mapping[str, Any]], *, extra: str = "deltalake"
) -> Any:
    """Convert a heterogeneous record batch to an Arrow table.

    Columns use first-seen order across the *whole* batch, and absent fields
    become explicit nulls.  Decimal and timestamp checks run before Arrow gets
    a chance to coerce values, preventing lossy rounding or aware/naive mixing.
    """
    pa = require_pyarrow(extra)
    columns: list[str] = []
    seen: set[str] = set()
    for record in records:
        for column in record:
            if column not in seen:
                seen.add(column)
                columns.append(column)

    arrays: dict[str, Any] = {}
    for column in columns:
        values = [record.get(column) for record in records]
        kind = _validate_column_values(column, values)
        if kind == "decimal":
            decimals = [value for value in values if value is not None]
            shapes = [_decimal_shape(value) for value in decimals]
            scale = max(shape[1] for shape in shapes)
            precision = max(p + scale - s for p, s in shapes)
            decimal_type = (
                pa.decimal128(precision, scale)
                if precision <= 38
                else pa.decimal256(precision, scale)
                if precision <= 76
                else None
            )
            if decimal_type is None:
                raise ValueError(f"Arrow column {column!r} exceeds decimal256 precision.")
            arrays[column] = _convert_arrow_array(pa, column, values, arrow_type=decimal_type)
        else:
            array = _convert_arrow_array(pa, column, values)
            if kind in {"list", "struct"} and not _survives_arrow(values, array.to_pylist()):
                raise TypeError(
                    f"Arrow column {column!r} mixes nested value types that Arrow would "
                    "change; use one type per nested field."
                )
            arrays[column] = array
    return pa.table(arrays)


@dataclass(frozen=True)
class LakehouseBatchMetadata:
    """Deterministic metadata attached to one Delta commit."""

    app_id: str
    version: int
    sync_name: str
    destination: str
    run_id: str | None
    batch_number: int
    content_hash: str

    @property
    def delta_transaction(self) -> dict[str, str | int]:
        return {"app_id": self.app_id, "version": self.version}

    @property
    def commit_properties(self) -> dict[str, str]:
        values = {
            "drt.app_id": self.app_id,
            "drt.batch_version": str(self.version),
            "drt.sync_name": self.sync_name,
            "drt.destination": self.destination,
            "drt.batch_number": str(self.batch_number),
            "drt.content_hash": self.content_hash,
        }
        if self.run_id is not None:
            values["drt.run_id"] = self.run_id
        return values


def build_batch_metadata(
    *,
    project: str,
    sync_name: str,
    destination: str,
    run_id: str | None,
    batch_number: int,
    records: Sequence[Mapping[str, Any]],
    extra: str = "deltalake",
) -> LakehouseBatchMetadata:
    """Build a stable batch marker without using wall-clock or random values."""
    if batch_number < 1:
        raise ValueError("lakehouse batch_number must be a positive logical batch number.")
    table = records_to_arrow_table(records, extra=extra)
    pa = require_pyarrow(extra)
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    content_hash = hashlib.sha256(sink.getvalue()).hexdigest()
    app_id = "/".join(("drt", project, sync_name, destination))
    return LakehouseBatchMetadata(
        app_id=app_id,
        version=batch_number,
        sync_name=sync_name,
        destination=destination,
        run_id=run_id,
        batch_number=batch_number,
        content_hash=content_hash,
    )


def build_batch_marker(**kwargs: Any) -> LakehouseBatchMetadata:
    """Compatibility spelling for callers that refer to the marker directly."""
    return build_batch_metadata(**kwargs)
