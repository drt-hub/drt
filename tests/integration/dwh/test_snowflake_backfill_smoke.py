"""Live Snowflake windowed-backfill smoke coverage (ADR 0021).

The source is a 30-row DuckDB table. The test exercises checkpointed resume,
an operator range replay, and the aggregate run-results/history contract
against one real Snowflake MERGE target.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from drt.config.credentials import DuckDBProfile
from drt.config.models import (
    BackfillConfig,
    SnowflakeDestinationConfig,
    SyncConfig,
    SyncOptions,
)
from drt.destinations.base import SyncResult
from drt.destinations.snowflake import SnowflakeDestination
from drt.engine.observer import StatePersistingObserver
from drt.engine.sync import run_sync
from drt.sources.duckdb import DuckDBSource
from drt.state.history import LocalHistoryManager
from drt.state.manager import LocalStateManager

from .conftest import require_env, seed_duckdb_backfill, unique_table

pytestmark = pytest.mark.dwh_smoke

snowflake_connector = pytest.importorskip("snowflake.connector")

ACCOUNT_ENV = "DRT_SMOKE_SNOWFLAKE_ACCOUNT"
USER_ENV = "DRT_SMOKE_SNOWFLAKE_USER"
PASSWORD_ENV = "DRT_SMOKE_SNOWFLAKE_PASSWORD"
KEY_ENV = "DRT_SMOKE_SNOWFLAKE_PRIVATE_KEY"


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


def _require_creds() -> dict[str, str]:
    if not os.environ.get(KEY_ENV) and not os.environ.get(PASSWORD_ENV):
        pytest.skip(
            "Snowflake smoke auth not set: need DRT_SMOKE_SNOWFLAKE_PRIVATE_KEY "
            "(preferred) or DRT_SMOKE_SNOWFLAKE_PASSWORD."
        )
    return require_env(
        ACCOUNT_ENV,
        USER_ENV,
        "DRT_SMOKE_SNOWFLAKE_DATABASE",
        "DRT_SMOKE_SNOWFLAKE_SCHEMA",
        "DRT_SMOKE_SNOWFLAKE_WAREHOUSE",
    )


def _auth_config_kwargs() -> dict[str, str]:
    if os.environ.get(KEY_ENV):
        return {"private_key_env": KEY_ENV}
    return {"password_env": PASSWORD_ENV}


def _connect(creds: dict[str, str]):
    auth: dict[str, object] = {}
    pem = os.environ.get(KEY_ENV)
    if pem:
        from drt.config.credentials import load_snowflake_private_key

        auth["private_key"] = load_snowflake_private_key(pem)
    else:
        auth["password"] = os.environ[PASSWORD_ENV]
    return snowflake_connector.connect(
        account=creds[ACCOUNT_ENV],
        user=creds[USER_ENV],
        warehouse=creds["DRT_SMOKE_SNOWFLAKE_WAREHOUSE"],
        database=creds["DRT_SMOKE_SNOWFLAKE_DATABASE"],
        schema=creds["DRT_SMOKE_SNOWFLAKE_SCHEMA"],
        **auth,
    )


def _create_table(creds: dict[str, str], table: str) -> None:
    conn = _connect(creds)
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {table} (id INTEGER, value VARCHAR)")
    finally:
        conn.close()


def _drop_table(creds: dict[str, str], table: str) -> None:
    conn = _connect(creds)
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
    finally:
        conn.close()


def _read_rows(creds: dict[str, str], table: str) -> list[tuple[Any, Any]]:
    conn = _connect(creds)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT id, value FROM {table} ORDER BY id")
            return cur.fetchall()
    finally:
        conn.close()


def _read_count(creds: dict[str, str], table: str) -> int:
    conn = _connect(creds)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            return cur.fetchone()[0]
    finally:
        conn.close()


def _sync(creds: dict[str, str], table: str) -> SyncConfig:
    return SyncConfig(
        name="snowflake_backfill_smoke",
        model="ref('events')",
        destination=SnowflakeDestinationConfig(
            **{
                "type": "snowflake",
                "account_env": ACCOUNT_ENV,
                "user_env": USER_ENV,
                **_auth_config_kwargs(),
                "database": creds["DRT_SMOKE_SNOWFLAKE_DATABASE"],
                "schema": creds["DRT_SMOKE_SNOWFLAKE_SCHEMA"],
                "table": table,
                "warehouse": creds["DRT_SMOKE_SNOWFLAKE_WAREHOUSE"],
                "mode": "merge",
                "upsert_key": ["id"],
            }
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
        run_id=result.sync_run_id or "snowflake-backfill-smoke",
        started_at="2026-01-01T00:00:00+00:00",
        results=[entry],
        succeeded=1,
        failed=0,
        skipped=0,
        total_duration=result.duration_seconds or 0.0,
        exit_code=0,
    )
    return target / "run_results.json"


def test_snowflake_windowed_backfill_resume_replay_and_metadata(tmp_path: Path) -> None:
    creds = _require_creds()
    _, profile = seed_duckdb_backfill(tmp_path)
    source = FailOnceDuckDBSource()
    table = unique_table("DRT_SMOKE")
    sync = _sync(creds, table)
    state = LocalStateManager(tmp_path)
    history = LocalHistoryManager(tmp_path)

    try:
        _create_table(creds, table)

        with pytest.raises(RuntimeError, match="injected backfill window 2"):
            run_sync(
                sync,
                source,
                SnowflakeDestination(),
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
            SnowflakeDestination(),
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

        rows = _read_rows(creds, table)
        assert rows == [(value, f"row-{value}") for value in range(30)]

        before_replay = len(rows)
        replay = run_sync(
            sync,
            source,
            SnowflakeDestination(),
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
        assert _read_count(creds, table) == before_replay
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
        _drop_table(creds, table)
