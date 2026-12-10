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


def test_fill_empty_is_rejected_for_duckdb() -> None:
    with pytest.raises(ValueError, match="fill_empty is not supported"):
        SyncConfig.model_validate(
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


def test_duckdb_mirror_is_rejected_during_config_validation() -> None:
    with pytest.raises(ValueError, match="DuckDB sync.mode: mirror is not supported"):
        SyncConfig.model_validate(
            {
                "name": "mirror_users",
                "model": "SELECT 1",
                "destination": {
                    "type": "duckdb",
                    "database": "warehouse.duckdb",
                    "table": "users",
                },
                "sync": {"mode": "mirror"},
            }
        )


def test_duckdb_replace_swap_is_rejected_during_config_validation() -> None:
    with pytest.raises(ValueError, match="swap/staging is not supported"):
        SyncConfig.model_validate(
            {
                "name": "replace_users",
                "model": "SELECT 1",
                "destination": {
                    "type": "duckdb",
                    "database": "warehouse.duckdb",
                    "table": "users",
                },
                "sync": {"mode": "replace", "replace_strategy": "swap"},
            }
        )
