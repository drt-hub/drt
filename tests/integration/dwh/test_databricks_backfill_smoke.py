"""Live Databricks windowed-backfill smoke coverage (ADR 0021).

The source is a 30-row DuckDB table. The test exercises checkpointed resume,
an operator range replay, and the aggregate run-results/history contract
against one real Databricks MERGE target.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from drt.config.credentials import DuckDBProfile
from drt.config.models import (
    BackfillConfig,
    DatabricksDestinationConfig,
    SyncConfig,
    SyncOptions,
)
from drt.destinations.base import SyncResult
from drt.destinations.databricks import DatabricksDestination
from drt.engine.observer import StatePersistingObserver
from drt.engine.sync import run_sync
from drt.sources.duckdb import DuckDBSource
from drt.state.history import LocalHistoryManager
from drt.state.manager import LocalStateManager

from .conftest import require_env, seed_duckdb_backfill, unique_table

pytestmark = pytest.mark.dwh_smoke

dbsql = pytest.importorskip("databricks.sql")

HOST_ENV = "DRT_SMOKE_DATABRICKS_HOST"
HTTP_PATH_ENV = "DRT_SMOKE_DATABRICKS_HTTP_PATH"
TOKEN_ENV = "DRT_SMOKE_DATABRICKS_TOKEN"


class FailOnceDuckDBSource(DuckDBSource):
    """Raise once while extracting the second [10, 20) window."""

    def __init__(self) -> None:
        self.failed = False

    def extract(
        self,
        query: str,
        config: DuckDBProfile,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        if not self.failed and ">= 10" in query and "< 20" in query:
            self.failed = True
            raise RuntimeError("injected backfill window 2 source failure")
        yield from super().extract(query, config, query_tags=query_tags)


def _connect(creds: dict[str, str]):
    return dbsql.connect(
        server_hostname=creds[HOST_ENV],
        http_path=creds[HTTP_PATH_ENV],
        access_token=creds[TOKEN_ENV],
    )


def _create_table(creds: dict[str, str], fqn: str) -> None:
    conn = _connect(creds)
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {fqn} (id INT, value STRING) USING DELTA")
    finally:
        conn.close()


def _drop_table(creds: dict[str, str], fqn: str) -> None:
    conn = _connect(creds)
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {fqn}")
    finally:
        conn.close()


def _read_rows(creds: dict[str, str], fqn: str) -> list[tuple[Any, Any]]:
    conn = _connect(creds)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT id, value FROM {fqn} ORDER BY id")
            return cur.fetchall()
    finally:
        conn.close()


def _read_count(creds: dict[str, str], fqn: str) -> int:
    conn = _connect(creds)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {fqn}")
            return cur.fetchone()[0]
    finally:
        conn.close()


def _sync(creds: dict[str, str], table: str) -> SyncConfig:
    return SyncConfig(
        name="databricks_backfill_smoke",
        model="ref('events')",
        destination=DatabricksDestinationConfig(
            type="databricks",
            host_env=HOST_ENV,
            http_path_env=HTTP_PATH_ENV,
            token_env=TOKEN_ENV,
            catalog=creds["DRT_SMOKE_DATABRICKS_CATALOG"],
            schema=creds["DRT_SMOKE_DATABRICKS_SCHEMA"],
            table=table,
            mode="merge",
            upsert_key=["id"],
        ),
        sync=SyncOptions(
            mode="incremental",
            cursor_field="id",
            batch_size=10,
            backfill=BackfillConfig(window=10, start=0, end=30),
        ),
    )


def _write_run_results(tmp_path: Path, sync_name: str, result: SyncResult) -> Path:
    """Persist the CLI artifact shape for this direct engine smoke invocation."""
    from drt.cli.commands.run import _write_run_results as write_artifact

    entry: dict[str, object] = {
        "name": sync_name,
        "status": "success" if result.failed == 0 else "partial",
        "rows_extracted": result.rows_extracted,
        "rows_synced": result.success,
        "rows_failed": result.failed,
        "rows_skipped": result.skipped,
        "duration_seconds": result.duration_seconds or 0.0,
        "dry_run": False,
        "sync_run_id": result.sync_run_id,
        "backfill": dict(result.backfill or {}),
        "windows": [dict(window) for window in result.windows],
    }
    target = tmp_path / "target" / "drt"
    write_artifact(
        target,
        run_id=result.sync_run_id or "databricks-backfill-smoke",
        started_at="2026-01-01T00:00:00+00:00",
        results=[entry],
        succeeded=1,
        failed=0,
        skipped=0,
        total_duration=result.duration_seconds or 0.0,
        exit_code=0,
    )
    return target / "run_results.json"


def test_databricks_windowed_backfill_resume_replay_and_metadata(tmp_path: Path) -> None:
    creds = require_env(
        HOST_ENV,
        HTTP_PATH_ENV,
        TOKEN_ENV,
        "DRT_SMOKE_DATABRICKS_CATALOG",
        "DRT_SMOKE_DATABRICKS_SCHEMA",
    )
    _, profile = seed_duckdb_backfill(tmp_path)
    source = FailOnceDuckDBSource()
    catalog = creds["DRT_SMOKE_DATABRICKS_CATALOG"]
    schema = creds["DRT_SMOKE_DATABRICKS_SCHEMA"]
    table = unique_table("drt_smoke")
    fqn = f"`{catalog}`.`{schema}`.`{table}`"
    sync = _sync(creds, table)
    state = LocalStateManager(tmp_path)
    history = LocalHistoryManager(tmp_path)

    try:
        _create_table(creds, fqn)

        with pytest.raises(RuntimeError, match="injected backfill window 2"):
            run_sync(
                sync,
                source,
                DatabricksDestination(),
                profile,
                tmp_path,
                state_manager=state,
                history_manager=history,
                observer=StatePersistingObserver(state, None),
                allow_backfill_execution=True,
            )
        checkpoint = state.get_last_sync(sync.name)
        assert checkpoint is not None
        assert checkpoint.last_cursor_value == "10"
        assert checkpoint.cursor_boundary == "exclusive"

        result = run_sync(
            sync,
            source,
            DatabricksDestination(),
            profile,
            tmp_path,
            state_manager=state,
            history_manager=history,
            observer=StatePersistingObserver(state, None),
            allow_backfill_execution=True,
        )
        assert result.backfill is not None
        assert result.backfill["windows_completed"] == 2
        assert result.backfill["final_checkpoint"] == "30"
        assert result.success == 20

        rows = _read_rows(creds, fqn)
        assert rows == [(value, f"row-{value}") for value in range(30)]

        before_replay = len(rows)
        replay = run_sync(
            sync,
            source,
            DatabricksDestination(),
            profile,
            tmp_path,
            state_manager=state,
            history_manager=history,
            observer=StatePersistingObserver(state, None),
            allow_backfill_execution=True,
            backfill_start=0,
            backfill_end=10,
        )
        assert replay.backfill is not None
        assert replay.backfill["ledger_bypassed"] is True
        assert replay.backfill["final_checkpoint"] == "30"
        assert _read_count(creds, fqn) == before_replay
        checkpoint = state.get_last_sync(sync.name)
        assert checkpoint is not None
        assert checkpoint.last_cursor_value == "30"

        artifact = json.loads(_write_run_results(tmp_path, sync.name, replay).read_text())
        assert len(artifact["results"]) == 1
        assert artifact["results"][0]["backfill"]["windows_completed"] == 1
        entries = history.read(sync.name)
        assert len(entries) == 3
        assert all(entry.backfill is not None for entry in entries)
        assert entries[0].backfill is not None
        assert entries[0].backfill["final_checkpoint"] == "30"
    finally:
        _drop_table(creds, fqn)
