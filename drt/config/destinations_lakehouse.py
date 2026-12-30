"""Configuration for the Delta Lake destination writer (ADR 0031)."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from typing import Any, Literal
from urllib.parse import parse_qsl, urlsplit

from pydantic import ConfigDict, Field, ValidationError, model_validator
from pydantic_core import InitErrorDetails, PydanticCustomError

from drt.config.base import DescribableConfig

_UNSUPPORTED_FIELDS = frozenset(
    {"manage_table", "on_schema_change", "match_policy", "fill_empty", "hooks", "athena"}
)
_CREDENTIAL_QUERY_PARTS = (
    "accesskey",
    "apikey",
    "auth",
    "credential",
    "password",
    "passwd",
    "secret",
    "sessiontoken",
    "sig",
    "signature",
    "token",
)


def delta_location_label(location: str) -> str:
    """Return a stable, non-reversible label for a Delta location."""
    return hashlib.sha256(location.encode("utf-8")).hexdigest()[:16]


def _location_contains_credentials(location: str) -> bool:
    try:
        parsed = urlsplit(location)
        has_userinfo = parsed.username is not None or parsed.password is not None
        query_keys = (key for key, _ in parse_qsl(parsed.query, keep_blank_values=True))
    except ValueError:
        # Keep malformed locations content-free. Delta-rs will provide the
        # actual location error if it is otherwise safe to attempt the open.
        return True

    if has_userinfo:
        return True
    for key in query_keys:
        normalized = re.sub(r"[^a-z0-9]", "", key.lower())
        if any(part in normalized for part in _CREDENTIAL_QUERY_PARTS):
            return True
    return False


_REMOTE_LOCATION_MESSAGE = (
    "Delta Lake destination writes to local tables only; object-store locations such as "
    "s3:// or gs:// are not supported yet."
)


def _is_remote_location(location: str) -> bool:
    scheme, separator, _ = location.partition("://")
    return bool(separator) and scheme.lower() != "file"


def _unsafe_location_error(
    message: str = (
        "Delta Lake location must not contain userinfo or credential-like query parameters."
    ),
) -> ValidationError:
    return ValidationError.from_exception_data(
        "DeltaLakeDestinationConfig",
        [
            InitErrorDetails(
                type=PydanticCustomError("value_error", message),
                loc=(),
                input=None,
            )
        ],
    )


class _LakehouseDestinationConfig(DescribableConfig):
    """Shared, deliberately narrow config for the direct Delta writer."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["insert", "merge"]
    upsert_key: list[str] | None = None
    schema_mode: Literal["fail", "merge"] = "fail"
    # The field is retained as an explicit rejection point for the later
    # Athena execution backend.  The schema advertises only the implemented
    # direct engine, so an Athena value cannot look supported in generated
    # configuration documentation.
    engine: Literal["direct"] = "direct"

    @model_validator(mode="before")
    @classmethod
    def _reject_unimplemented_fields(cls, value: Any) -> Any:
        if not isinstance(value, Mapping):
            return value
        unsupported = sorted(_UNSUPPORTED_FIELDS & set(value))
        if unsupported:
            raise ValueError(
                f"{cls.__name__} option(s) {', '.join(unsupported)} are not supported yet; "
                "remove them."
            )
        if value.get("mode") in {"replace", "mirror"}:
            raise ValueError(
                f"{cls.__name__} mode {value['mode']!r} is not supported yet; "
                "use explicit mode: insert or mode: merge."
            )
        if value.get("engine") == "athena":
            raise ValueError("Athena execution is not supported yet for lakehouse destinations.")
        return value

    @model_validator(mode="after")
    def _validate_key(self) -> _LakehouseDestinationConfig:
        destination_name = self.__class__.__name__.replace("DestinationConfig", "").lower()
        if self.mode == "merge" and not self.upsert_key:
            raise ValueError(
                f"{destination_name} destination mode 'merge' requires a non-empty upsert_key."
            )
        if self.upsert_key is not None:
            if any(not isinstance(column, str) or not column.strip() for column in self.upsert_key):
                raise ValueError(
                    f"{destination_name} destination upsert_key must contain non-empty columns."
                )
            if len(set(self.upsert_key)) != len(self.upsert_key):
                raise ValueError(
                    f"{destination_name} destination upsert_key must not contain duplicates."
                )
        return self


class DeltaLakeDestinationConfig(_LakehouseDestinationConfig):
    """Direct Delta Lake destination configuration."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    type: Literal["deltalake"]
    location: str = Field(min_length=1)
    table: str | None = Field(default=None, min_length=1)
    storage_options: dict[str, str] = Field(default_factory=dict)

    def __init__(self, **data: Any) -> None:
        # Build the validation error with a null input. Pydantic's normal
        # nested error would otherwise include the complete mapping, which
        # could contain a credential-bearing URI.
        location = data.get("location")
        if isinstance(location, str) and _location_contains_credentials(location):
            raise _unsafe_location_error()
        # Concurrent commits on object stores depend on the store and on delta-rs
        # locking settings, and neither is verified yet.
        if isinstance(location, str) and _is_remote_location(location):
            raise _unsafe_location_error(_REMOTE_LOCATION_MESSAGE)
        super().__init__(**data)

    def _describe_detail(self) -> str:
        return self.table or delta_location_label(self.location)
