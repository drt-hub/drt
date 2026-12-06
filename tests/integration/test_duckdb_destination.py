"""Real-DuckDB integration tests for the local destination slice."""

from __future__ import annotations

import datetime as dt
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")

from drt.config.models import DuckDBDestinationConfig, SyncOptions  # noqa: E402
from drt.destinations.duckdb import (  # noqa: E402
    DuckDBDestination,
    DuckDBFileLockedError,
)


def _config(path: Path, *, table: str = "users", mode: str = "insert", key=None):
    return DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table=table,
        mode=mode,
        upsert_key=key,
    )


def _options(on_error: str = "fail") -> SyncOptions:
    return SyncOptions(mode="full", on_error=on_error, batch_size=100)


def _seed(path: Path, ddl: str) -> None:
    conn = duckdb.connect(str(path))
    try:
        conn.execute(ddl)
    finally:
        conn.close()


def _rows(path: Path, query: str):
    conn = duckdb.connect(str(path))
    try:
        return conn.execute(query).fetchall()
    finally:
        conn.close()


def test_insert_binds_types_sparse_rows_and_quotes_identifiers(tmp_path: Path) -> None:
    path = tmp_path / "types.duckdb"
    _seed(
        path,
        'CREATE TABLE "odd table" ("select" INTEGER PRIMARY KEY, "text value" '
        "VARCHAR DEFAULT 'default', "
        "flag BOOLEAN, event_date DATE, event_ts TIMESTAMP, amount DECIMAL(10, 2), payload JSON)",
    )
    config = _config(path, table="odd table")
    destination = DuckDBDestination()
    records = [
        {
            "select": 1,
            "flag": True,
            "event_date": dt.date(2026, 1, 2),
            "payload": {"items": [1, None, "x"]},
        },
        {
            "select": 2,
            "text value": "hello",
            "flag": False,
            "event_ts": dt.datetime(2026, 1, 2, 3, 4, 5),
            "amount": Decimal("12.34"),
            "payload": [1, None, "x"],
        },
    ]
    try:
        result = destination.load(records, config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (2, 0)
    assert _rows(
        path,
        'SELECT "select", "text value", flag, event_date, event_ts, amount, payload::VARCHAR '
        'FROM "odd table" ORDER BY "select"',
    ) == [
        (
            1,
            "default",
            True,
            dt.date(2026, 1, 2),
            None,
            None,
            '{"items": [1, null, "x"]}',
        ),
        (
            2,
            "hello",
            False,
            None,
            dt.datetime(2026, 1, 2, 3, 4, 5),
            Decimal("12.34"),
            '[1, null, "x"]',
        ),
    ]


def test_merge_updates_and_inserts_composite_keys_and_nulls(tmp_path: Path) -> None:
    path = tmp_path / "merge.duckdb"
    _seed(
        path,
        "CREATE TABLE users (tenant INTEGER, user_id INTEGER, name VARCHAR, note VARCHAR, "
        "PRIMARY KEY (tenant, user_id))",
    )
    conn = duckdb.connect(str(path))
    try:
        conn.execute("INSERT INTO users VALUES (1, 10, 'old', 'keep')")
    finally:
        conn.close()

    config = _config(path, mode="merge", key=["tenant", "user_id"])
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [
                {"tenant": 1, "user_id": 10, "name": "new", "note": None},
                {"tenant": 2, "user_id": 20, "name": "inserted", "note": "x"},
            ],
            config,
            _options(),
        )
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (2, 0)
    assert _rows(path, "SELECT * FROM users ORDER BY tenant, user_id") == [
        (1, 10, "new", None),
        (2, 20, "inserted", "x"),
    ]


def test_merge_requires_a_matching_unique_or_primary_constraint(tmp_path: Path) -> None:
    path = tmp_path / "no-key.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])

    with pytest.raises(ValueError, match="PRIMARY KEY or UNIQUE"):
        DuckDBDestination().load([{"id": 1, "name": "x"}], config, _options())


def test_duplicate_key_skip_reports_row_and_keeps_valid_rows(tmp_path: Path) -> None:
    path = tmp_path / "skip.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path)
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": 1, "name": "a"}, {"id": 1, "name": "duplicate"}, {"id": 2, "name": "b"}],
            config,
            _options("skip"),
        )
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed, result.skipped) == (2, 1, 0)
    assert result.row_errors[0].batch_index == 1
    assert _rows(path, "SELECT * FROM users ORDER BY id") == [(1, "a"), (2, "b")]


def test_failed_batch_rolls_back_without_removing_earlier_batches(tmp_path: Path) -> None:
    path = tmp_path / "rollback.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path)
    destination = DuckDBDestination()
    try:
        first = destination.load([{"id": 1, "name": "committed"}], config, _options())
        second = destination.load(
            [{"id": 2, "name": "rolled back"}, {"id": 2}],
            config,
            _options("fail"),
        )
    finally:
        destination.reset_write_state(config, _options())

    assert first.success == 1
    assert second.success == 0
    assert second.failed == 2  # the first row was undone with the failed batch
    assert second.unattempted == []
    assert _rows(path, "SELECT * FROM users") == [(1, "committed")]


def test_fail_fast_marks_later_rows_unattempted(tmp_path: Path) -> None:
    path = tmp_path / "unattempted.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path)
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": 1, "name": "a"}, {"id": 1, "name": "bad"}, {"id": 2, "name": "never"}],
            config,
            _options("fail"),
        )
    finally:
        destination.reset_write_state(config, _options("fail"))

    assert result.row_errors[-1].batch_index == 1
    assert result.unattempted == [2]
    assert result.skipped == 1
    assert _rows(path, "SELECT * FROM users") == []


def test_same_path_mutex_is_released_by_reset(tmp_path: Path) -> None:
    path = tmp_path / "mutex.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path)
    first = DuckDBDestination()
    second = DuckDBDestination()
    try:
        first.load([{"id": 1}], config, _options())
        with pytest.raises(DuckDBFileLockedError, match="serialize writers"):
            second.load([{"id": 2}], config, _options())
    finally:
        first.reset_write_state(config, _options())
        second.reset_write_state(config, _options())
    assert second.load([{"id": 2}], config, _options()).success == 1
    second.reset_write_state(config, _options())


def test_empty_batch_is_a_noop_without_claiming_the_file(tmp_path: Path) -> None:
    path = tmp_path / "empty.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path)
    first = DuckDBDestination()
    second = DuckDBDestination()

    assert first.load([], config, _options()).total == 0
    try:
        assert second.load([{"id": 1}], config, _options()).success == 1
    finally:
        first.reset_write_state(config, _options())
        second.reset_write_state(config, _options())


def test_cross_process_file_lock_fails_fast(tmp_path: Path) -> None:
    path = tmp_path / "cross-process.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    script = (
        "import duckdb, sys, time; "
        "c=duckdb.connect(sys.argv[1]); c.execute('BEGIN'); "
        "c.execute(\"INSERT INTO users VALUES (1)\"); print('ready', flush=True); time.sleep(10)"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", script, str(path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    try:
        assert process.stdout is not None
        assert process.stdout.readline().strip() == "ready"
        with pytest.raises(DuckDBFileLockedError, match="Automatic write retry is disabled"):
            DuckDBDestination().load([{"id": 2}], _config(path), _options())
    finally:
        process.terminate()
        process.wait(timeout=5)
