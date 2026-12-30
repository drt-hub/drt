"""Configuration and registration checks for the local DuckDB destination."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from drt.config.models import DuckDBDestinationConfig, SyncConfig
from drt.config.parser import _resolve_destination_paths


def test_merge_requires_a_key() -> None:
    with pytest.raises(ValueError, match="requires a non-empty upsert_key"):
        DuckDBDestinationConfig(
            type="duckdb", database="warehouse.duckdb", table="users", mode="merge"
        )


def test_mirror_requires_a_key_at_sync_config_validation() -> None:
    with pytest.raises(ValueError, match="mirror requires destination.upsert_key"):
        SyncConfig.model_validate(
            {
                "name": "mirror_users",
                "model": "SELECT 1 AS id",
                "destination": {
                    "type": "duckdb",
                    "database": "warehouse.duckdb",
                    "table": "users",
                },
                "sync": {"mode": "mirror"},
            }
        )


def test_mirror_rejects_unsupported_strategies_and_scope() -> None:
    base: dict[str, Any] = {
        "name": "mirror_users",
        "model": "SELECT 1 AS id",
        "destination": {
            "type": "duckdb",
            "database": "warehouse.duckdb",
            "table": "users",
            "upsert_key": ["id"],
        },
        "sync": {"mode": "mirror"},
    }
    with pytest.raises(ValueError, match="tracked.*diff strategies are not supported"):
        SyncConfig.model_validate(
            {**base, "sync": {"mode": "mirror", "mirror": {"strategy": "tracked"}}}
        )
    with pytest.raises(ValueError, match=r"mirror\.scope"):
        SyncConfig.model_validate(
            {
                **base,
                "sync": {"mode": "mirror", "mirror": {"scope": ["account_id"]}},
            }
        )


def test_duckdb_replace_is_accepted_at_sync_config_validation() -> None:
    config = SyncConfig.model_validate(
        {
            "name": "replace_users",
            "model": "SELECT 1 AS id",
            "destination": {
                "type": "duckdb",
                "database": "warehouse.duckdb",
                "table": "users",
            },
            "sync": {"mode": "replace"},
        }
    )
    assert config.sync.mode == "replace"


def test_duckdb_backfill_requires_keyed_merge_at_sync_config_validation(tmp_path: Path) -> None:
    base: dict[str, Any] = {
        "name": "backfill_users",
        "model": "SELECT id, updated_at FROM source_users",
        "destination": {
            "type": "duckdb",
            "database": str(tmp_path / "warehouse.duckdb"),
            "table": "users",
            "upsert_key": ["id"],
        },
        "sync": {
            "mode": "incremental",
            "cursor_field": "updated_at",
            "backfill": {"window": 10, "start": 0},
        },
    }
    with pytest.raises(ValueError, match="requires destination.mode: merge"):
        SyncConfig.model_validate(
            {**base, "destination": {**base["destination"], "mode": "insert"}}
        )

    with pytest.raises(ValueError, match="pre-existing keyed target"):
        SyncConfig.model_validate(
            {
                **base,
                "destination": {**base["destination"], "mode": "merge", "manage_table": True},
            }
        )


def test_three_part_table_names_are_rejected() -> None:
    with pytest.raises(ValueError, match=r"table or schema\.table.*catalog\.schema\.table"):
        DuckDBDestinationConfig(
            type="duckdb",
            database="warehouse.duckdb",
            table="catalog.analytics.users",
        )


@pytest.mark.parametrize(
    "database", ["md:analytics", "motherduck:analytics", "s3://bucket/db.duckdb", "MD:analytics"]
)
def test_remote_database_forms_are_rejected(database: str) -> None:
    with pytest.raises(ValueError, match="local file paths only"):
        DuckDBDestinationConfig(type="duckdb", database=database, table="users")


@pytest.mark.parametrize("database", [" md:analytics", "motherduck:analytics ", " S3://bucket/db "])
def test_database_whitespace_is_rejected_before_uri_classification(database: str) -> None:
    with pytest.raises(ValueError, match="leading or trailing whitespace"):
        DuckDBDestinationConfig(type="duckdb", database=database, table="users")


@pytest.mark.parametrize("database", ["", ":memory:"])
def test_in_memory_database_forms_are_rejected_for_destinations(database: str) -> None:
    with pytest.raises(ValueError, match="in-memory databases are not supported"):
        DuckDBDestinationConfig(type="duckdb", database=database, table="users")


def test_destination_path_resolves_against_project_and_stays_inside(tmp_path: Path) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "write_users",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": "data/warehouse.duckdb",
                "table": "users",
            },
        }
    )
    resolved = _resolve_destination_paths(sync, tmp_path)
    assert isinstance(resolved.destination, DuckDBDestinationConfig)
    assert resolved.destination.database == str(tmp_path / "data/warehouse.duckdb")

    escaping = sync.model_copy(
        update={
            "destination": sync.destination.model_copy(update={"database": "../outside.duckdb"})
        }
    )
    with pytest.raises(ValueError, match="escapes project"):
        _resolve_destination_paths(escaping, tmp_path)


def test_fill_empty_is_accepted_on_duckdb_merge() -> None:
    config = SyncConfig.model_validate(
        {
            "name": "write_users",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": "warehouse.duckdb",
                "table": "users",
                "mode": "merge",
                "upsert_key": ["id"],
            },
            "sync": {"write_policy": "fill_empty"},
        }
    )
    assert config.sync.write_policy == "fill_empty"


def test_fill_empty_is_rejected_on_duckdb_insert() -> None:
    with pytest.raises(ValueError, match="needs destination.mode: merge"):
        SyncConfig.model_validate(
            {
                "name": "write_users",
                "model": "SELECT 1",
                "destination": {
                    "type": "duckdb",
                    "database": "warehouse.duckdb",
                    "table": "users",
                    "mode": "insert",
                },
                "sync": {"write_policy": "fill_empty"},
            }
        )


def _duckdb_sync(**sync_fields: object) -> dict[str, object]:
    return {
        "name": "write_users",
        "model": "SELECT 1",
        "destination": {
            "type": "duckdb",
            "database": "warehouse.duckdb",
            "table": "users",
        },
        "sync": sync_fields,
    }


@pytest.mark.parametrize("mode", ["insert", "replace", "mirror"])
def test_narrowed_match_policy_is_rejected_when_duckdb_cannot_key_the_write(
    mode: str,
) -> None:
    payload = _duckdb_sync(mode=mode, match_policy="update_only")
    destination = payload["destination"]
    assert isinstance(destination, dict)
    destination["upsert_key"] = ["id"]
    with pytest.raises(ValueError):
        SyncConfig.model_validate(payload)


@pytest.mark.parametrize("policy", ["update_only", "create_only"])
def test_narrowed_match_policy_is_accepted_on_duckdb_merge(policy: str) -> None:
    config = SyncConfig.model_validate(
        {
            "name": "write_users",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": "warehouse.duckdb",
                "table": "users",
                "mode": "merge",
                "upsert_key": ["id"],
            },
            "sync": {"match_policy": policy},
        }
    )
    assert config.sync.match_policy == policy


def test_duckdb_replace_accepts_only_staged_truncate() -> None:
    config = SyncConfig.model_validate(_duckdb_sync(mode="replace", replace_strategy="truncate"))
    assert config.sync.mode == "replace"
    assert config.sync.replace_strategy == "truncate"

    with pytest.raises(ValueError, match="supports replace_strategy: truncate only"):
        SyncConfig.model_validate(_duckdb_sync(mode="replace", replace_strategy="swap"))


def test_source_hooks_stay_available_with_a_duckdb_destination() -> None:
    config = SyncConfig.model_validate(
        _duckdb_sync(mode="replace", hooks={"pre_extract": [{"sql": "SELECT 1"}]})
    )
    assert config.sync.hooks is not None


@pytest.mark.parametrize("mode", ["replace", "mirror"])
def test_duckdb_fill_empty_is_rejected_for_destructive_modes(mode: str) -> None:
    payload = _duckdb_sync(
        mode=mode,
        write_policy="fill_empty",
    )
    destination = payload["destination"]
    assert isinstance(destination, dict)
    destination["upsert_key"] = ["id"]
    with pytest.raises(ValueError, match="fill_empty.*mode|not compatible with mode"):
        SyncConfig.model_validate(payload)


@pytest.mark.parametrize("policy", ["fail", "ignore", "append_new_columns"])
def test_managed_table_policy_is_accepted(policy: str) -> None:
    config = DuckDBDestinationConfig(
        type="duckdb",
        database="warehouse.duckdb",
        table="analytics.users",
        manage_table=True,
        on_schema_change=policy,  # type: ignore[arg-type]
    )
    assert config.manage_table is True
    assert config.on_schema_change == policy
