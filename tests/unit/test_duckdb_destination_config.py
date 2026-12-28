"""Configuration and registration checks for the local DuckDB destination."""

from __future__ import annotations

from pathlib import Path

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
    base = {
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


def test_duckdb_replace_is_rejected_at_sync_config_validation() -> None:
    with pytest.raises(ValueError, match="DuckDB sync.mode: replace is not supported yet"):
        SyncConfig.model_validate(
            {
                "name": "replace_users",
                "model": "SELECT 1 AS id",
                "destination": {
                    "type": "duckdb",
                    "database": "warehouse.duckdb",
                    "table": "users",
                    "upsert_key": ["id"],
                },
                "sync": {"mode": "replace"},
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
    assert resolved.destination.database == str(tmp_path / "data/warehouse.duckdb")  # type: ignore[attr-defined]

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


@pytest.mark.parametrize("mode", ["insert", "replace", "mirror"])
def test_narrowed_match_policy_is_rejected_when_duckdb_cannot_key_the_write(
    mode: str,
) -> None:
    payload = {
        "name": "write_users",
        "model": "SELECT 1",
        "destination": {
            "type": "duckdb",
            "database": "warehouse.duckdb",
            "table": "users",
            "mode": mode,
            "upsert_key": ["id"],
        },
        "sync": {"match_policy": "update_only"},
    }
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
