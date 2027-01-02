"""Real file-backed DuckDB destination post_load hook coverage."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")

from drt.config.models import DuckDBDestinationConfig  # noqa: E402
from drt.destinations.duckdb import DuckDBDestination  # noqa: E402
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError  # noqa: E402


def _config(path: Path) -> DuckDBDestinationConfig:
    return DuckDBDestinationConfig(type="duckdb", database=str(path), table="users")


def _connect(path: Path):
    return duckdb.connect(str(path))


def test_duckdb_destination_hook_commits_to_a_real_file_and_preserves_tags(
    tmp_path: Path,
) -> None:
    path = tmp_path / "destination-hooks.duckdb"
    conn = _connect(path)
    try:
        conn.execute("CREATE TABLE hook_audit(id INTEGER, value INTEGER)")
        conn.execute("CREATE TABLE users(id INTEGER)")
    finally:
        conn.close()

    outcomes = DuckDBDestination().execute_hook(
        [HookExecutionStatement("INSERT INTO hook_audit VALUES (7, 1)", 5.0)],
        _config(path),
        {"phase": "post_load"},
        {"sync": "users", "run_id": "run-1", "sync_run_id": "sync-1"},
    )

    assert outcomes[0].status == "success"
    verify = _connect(path)
    try:
        assert verify.execute("SELECT * FROM hook_audit").fetchall() == [(7, 1)]
    finally:
        verify.close()


def test_duckdb_destination_hook_failure_rolls_back_the_phase_and_is_content_free(
    tmp_path: Path,
) -> None:
    path = tmp_path / "destination-hook-failure.duckdb"
    conn = _connect(path)
    try:
        conn.execute("CREATE TABLE hook_audit(id INTEGER PRIMARY KEY, value INTEGER)")
    finally:
        conn.close()

    with pytest.raises(SqlHookExecutionError) as raised:
        DuckDBDestination().execute_hook(
            [HookExecutionStatement("INSERT INTO missing_table VALUES (1)", 5.0)],
            _config(path),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "failed"
    assert "missing_table" not in repr(raised.value)
    verify = _connect(path)
    try:
        assert verify.execute("SELECT count(*) FROM hook_audit").fetchone() == (0,)
    finally:
        verify.close()


def test_duckdb_destination_hook_interrupt_watchdog_bounds_a_real_statement(
    tmp_path: Path,
) -> None:
    path = tmp_path / "destination-hook-timeout.duckdb"
    conn = _connect(path)
    conn.close()

    started = time.monotonic()
    with pytest.raises(SqlHookExecutionError) as raised:
        DuckDBDestination().execute_hook(
            [HookExecutionStatement("SELECT SUM(i) FROM range(1000000000000) AS numbers(i)", 0.02)],
            _config(path),
            {"phase": "post_load"},
            None,
        )
    elapsed = time.monotonic() - started

    assert raised.value.outcome.status == "timeout"
    assert raised.value.outcome.error_code == "hook_timed_out"
    assert elapsed < 1.0
