"""Config validation for HubSpot association writes."""

from __future__ import annotations

from typing import Any

import pytest

from drt.config.models import SyncConfig

_ENDS: dict[str, Any] = {
    "from": {"object_type": "contacts", "id": "{{ row.contact_id }}"},
    "to": {"object_type": "companies", "id": "{{ row.company_id }}"},
}


def _sync(destination: dict[str, Any] | None = None, **sync: Any) -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "links",
            "model": "ref('links')",
            "destination": {
                "type": "hubspot",
                "object_type": "associations",
                **(_ENDS if destination is None else destination),
            },
            "sync": sync,
        }
    )


def test_valid_config_defaults_to_only_if_none() -> None:
    assert _sync().destination.only_if_none is True  # type: ignore[union-attr]


@pytest.mark.parametrize("missing", ["from", "to"])
def test_both_ends_are_required(missing: str) -> None:
    ends = {key: value for key, value in _ENDS.items() if key != missing}
    with pytest.raises(ValueError, match="requires both"):
        _sync(ends)


def test_association_fields_need_the_associations_object_type() -> None:
    with pytest.raises(ValueError, match="require object_type: associations"):
        _sync({"object_type": "contacts", "only_if_none": True})


@pytest.mark.parametrize(
    "options",
    [
        {"match_policy": "upsert"},
        {"write_policy": "overwrite"},
        {"write_policy_overrides": {"email": "fill_empty"}},
    ],
)
def test_write_and_match_policies_are_rejected(options: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="cannot be used with HubSpot"):
        _sync(**options)
