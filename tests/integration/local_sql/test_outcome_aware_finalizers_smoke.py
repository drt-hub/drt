"""Real local-DuckDB coverage for outcome-aware destructive finalization."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

duckdb = pytest.importorskip("duckdb")

from drt.config.models import DuckDBDestinationConfig, SyncOptions  # noqa: E402
from drt.destinations.duckdb import DuckDBDestination  # noqa: E402

pytestmark = pytest.mark.local_sql_smoke


def _config(path: Path) -> DuckDBDestinationConfig:
    return DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        mode="merge",
        upsert_key=["id"],
    )


def _seed(path: Path) -> None:
    connection = duckdb.connect(str(path))
    try:
        connection.execute(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR); "
            "INSERT INTO users VALUES (99, 'old')"
        )
    finally:
        connection.close()


def _rows(
    path: Path, query: str = "SELECT id, name FROM users ORDER BY id"
) -> list[tuple[Any, ...]]:
    connection = duckdb.connect(str(path), read_only=True)
    try:
        return connection.execute(query).fetchall()
    finally:
        connection.close()


def test_duckdb_replace_abort_drops_temp_stage_and_preserves_live_rows(tmp_path: Path) -> None:
    path = tmp_path / "duckdb-outcome-abort.duckdb"
    _seed(path)
    config = _config(path)
    options = SyncOptions(mode="replace")
    destination = DuckDBDestination()

    try:
        destination.load([{"id": 1, "name": "new"}], config, options)
        destination.abort_sync(config, options)
        assert destination._replace_stage_table is None
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path) == [(99, "old")]


def test_duckdb_replace_commit_sync_installs_staged_snapshot(tmp_path: Path) -> None:
    path = tmp_path / "duckdb-outcome-commit.duckdb"
    _seed(path)
    config = _config(path)
    options = SyncOptions(mode="replace")
    destination = DuckDBDestination()

    try:
        destination.load([{"id": 1, "name": "new"}], config, options)
        destination.commit_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path) == [(1, "new")]


def test_duckdb_replace_skip_commit_sync_keeps_shipped_partial_row_behavior(
    tmp_path: Path,
) -> None:
    path = tmp_path / "duckdb-outcome-skip.duckdb"
    connection = duckdb.connect(str(path))
    try:
        connection.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, amount INTEGER)")
        connection.execute("INSERT INTO users VALUES (99, 99)")
    finally:
        connection.close()
    config = _config(path)
    options = SyncOptions(mode="replace", on_error="skip")
    destination = DuckDBDestination()

    try:
        result = destination.load(
            [{"id": 1, "amount": 10}, {"id": 2, "amount": 1.5}], config, options
        )
        destination.commit_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert (result.success, result.failed) == (1, 1)
    assert _rows(path, "SELECT id, amount FROM users ORDER BY id") == [(1, 10)]
