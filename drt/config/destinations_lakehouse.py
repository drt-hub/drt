"""Configuration for the PR 1 lakehouse destination seam (ADR 0031).

These models intentionally describe only the direct Delta Lake and Iceberg
destination shape.  The concrete writers land in later PRs; accepting a
configuration here must not imply that a table can already be mutated.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal

from pydantic import ConfigDict, Field, model_validator

from drt.config.base import DescribableConfig

_UNSUPPORTED_FIELDS = frozenset(
    {"manage_table", "on_schema_change", "match_policy", "fill_empty", "hooks", "athena"}
)


class _LakehouseDestinationConfig(DescribableConfig):
    """Shared, deliberately narrow config for the two direct writers."""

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
    """Direct Delta Lake destination configuration; writer support is PR 2."""

    type: Literal["deltalake"]
    location: str = Field(min_length=1)
    table: str | None = Field(default=None, min_length=1)
    storage_options: dict[str, str] = Field(default_factory=dict)

    def _describe_detail(self) -> str:
        return self.table or self.location


class IcebergDestinationConfig(_LakehouseDestinationConfig):
    """Catalog-backed Iceberg destination configuration; writer support is PR 3."""

    type: Literal["iceberg"]
    table: str = Field(min_length=1)
    catalog_uri: str | None = None
    warehouse: str | None = None
    catalog_name: str = "default"
    properties: dict[str, str] = Field(default_factory=dict)

    def _describe_detail(self) -> str:
        return self.table
