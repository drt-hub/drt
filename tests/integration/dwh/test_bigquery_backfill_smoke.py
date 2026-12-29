"""Live BigQuery windowed-backfill smoke coverage (ADR 0021).

The source is a 30-row DuckDB table. The test exercises checkpointed resume,
an operator range replay, and the aggregate run-results/history contract
against one real BigQuery MERGE target.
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
    BigQueryDestinationConfig,
    SyncConfig,
    SyncOptions,
)
from drt.destinations.base import SyncResult
from drt.destinations.bigquery import BigQueryDestination
from drt.engine.observer import StatePersistingObserver
from drt.engine.sync import run_sync
from drt.sources.duckdb import DuckDBSource
from drt.state.history import LocalHistoryManager
from drt.state.manager import LocalStateManager

from .conftest import require_env, seed_duckdb_backfill, unique_table

pytestmark = pytest.mark.dwh_smoke

bigquery = pytest.importorskip("google.cloud.bigquery")

PROJECT_ENV = "DRT_SMOKE_BIGQUERY_PROJECT"
DATASET_ENV = "DRT_SMOKE_BIGQUERY_DATASET"
KEYFILE_ENV = "DRT_SMOKE_BIGQUERY_KEYFILE"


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


def _sync(project: str, dataset: str, table: str, keyfile: str) -> SyncConfig:
    return SyncConfig(
        name="bigquery_backfill_smoke",
        model="ref('events')",
        destination=BigQueryDestinationConfig(
            type="bigquery",
            project=project,
            dataset=dataset,
            table=table,
            mode="merge",
            upsert_key=["id"],
            method="keyfile",
            keyfile=keyfile,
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
        run_id=result.sync_run_id or "bigquery-backfill-smoke",
        started_at="2026-01-01T00:00:00+00:00",
        results=[entry],
        succeeded=1,
        failed=0,
        skipped=0,
        total_duration=result.duration_seconds or 0.0,
        exit_code=0,
    )
    return target / "run_results.json"


def test_bigquery_windowed_backfill_resume_replay_and_metadata(tmp_path: Path) -> None:
    creds = require_env(PROJECT_ENV, DATASET_ENV, KEYFILE_ENV)
    keyfile_path = Path(creds[KEYFILE_ENV])
    if not keyfile_path.is_file() or keyfile_path.stat().st_size == 0:
        pytest.skip("BigQuery smoke keyfile is absent or empty.")
    _, profile = seed_duckdb_backfill(tmp_path)
    source = FailOnceDuckDBSource()
    project = creds[PROJECT_ENV]
    dataset = creds[DATASET_ENV]
    keyfile = creds[KEYFILE_ENV]
    table = unique_table("drt_smoke")
    fqn = f"`{project}`.`{dataset}`.`{table}`"
    sync = _sync(project, dataset, table, keyfile)
    state = LocalStateManager(tmp_path)
    history = LocalHistoryManager(tmp_path)
    client = bigquery.Client.from_service_account_json(keyfile, project=project)

    try:
        client.query(f"CREATE TABLE {fqn} (id INT64, value STRING)").result()

        with pytest.raises(RuntimeError, match="injected backfill window 2"):
            run_sync(
                sync,
                source,
                BigQueryDestination(),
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
            BigQueryDestination(),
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

        rows = list(client.query(f"SELECT id, value FROM {fqn} ORDER BY id").result())
        assert [(row["id"], row["value"]) for row in rows] == [
            (value, f"row-{value}") for value in range(30)
        ]

        before_replay = len(rows)
        replay = run_sync(
            sync,
            source,
            BigQueryDestination(),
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
        count_row = next(iter(client.query(f"SELECT COUNT(*) FROM {fqn}").result()))
        assert count_row[0] == before_replay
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
        client.query(f"DROP TABLE IF EXISTS {fqn}").result()
