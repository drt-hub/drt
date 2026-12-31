"""Real local-source coverage for ADR 0022 PR 2."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

import pytest

from drt.config.credentials import DuckDBProfile, SQLiteProfile
from drt.config.hooks import HookStatement
from drt.config.models import ProjectConfig, SyncConfig
from drt.destinations.base import SyncResult
from drt.engine.observer import StatePersistingObserver
from drt.engine.sync import execute_pre_extract_hook, run_sync
from drt.sources.base import HookExecutionStatement, HookStatementOutcome, SqlHookExecutionError
from drt.sources.duckdb import DuckDBSource
from drt.sources.sqlite import SQLiteSource
from drt.state.history import LocalHistoryManager
from drt.state.manager import LocalStateManager


class CaptureDestination:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    def load(self, records: list[dict[str, Any]], config: Any, sync_options: Any) -> SyncResult:
        self.rows.extend(records)
        return SyncResult(success=len(records))


class PostLoadHookDestination(CaptureDestination):
    def __init__(self) -> None:
        super().__init__()
        self.hooks = 0

    def execute_hook(
        self, statements: Any, config: Any, context: Any, query_tags: Any
    ) -> list[HookStatementOutcome]:
        del statements, config, context, query_tags
        self.hooks += 1
        return [HookStatementOutcome("post_load", 1, "success", 0.0)]


def _sync(name: str, hook_sql: str) -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": name,
            "model": "SELECT id FROM hook_table ORDER BY id",
            "destination": {"type": "rest_api", "url": "https://example.test"},
            "sync": {
                "batch_size": 10,
                "hooks": {"pre_extract": [{"sql": hook_sql, "timeout": "5s"}]},
            },
        }
    )


@pytest.mark.parametrize("kind", ["sqlite", "duckdb"])
def test_pre_extract_mutation_is_visible_to_following_extract(tmp_path: Path, kind: str) -> None:
    database = str(tmp_path / ("source.sqlite" if kind == "sqlite" else "source.duckdb"))
    if kind == "sqlite":
        profile: Any = SQLiteProfile(type="sqlite", database=database)
        source: Any = SQLiteSource()
        conn = sqlite3.connect(database)
        conn.close()
    else:
        pytest.importorskip("duckdb")
        profile = DuckDBProfile(type="duckdb", database=database)
        source = DuckDBSource()

    destination = CaptureDestination()
    sync = _sync("local_hook", "CREATE TABLE hook_table (id INTEGER);")
    sync.sync.hooks.pre_extract.append(HookStatement(sql="INSERT INTO hook_table VALUES (7)"))
    destination = CaptureDestination()
    result = run_sync(
        sync, source, destination, profile, tmp_path, allow_hooks=True, hook_entry_point="test"
    )
    assert result.success == 1
    assert destination.rows == [{"id": 7}]
    assert [
        (outcome["phase"], outcome["index"], outcome["status"]) for outcome in result.hook_outcomes
    ] == [("pre_extract", 1, "success"), ("pre_extract", 2, "success")]
    assert all("duration_seconds" in outcome for outcome in result.hook_outcomes)


def test_real_duckdb_source_hook_commits_and_rolls_back_as_one_phase(
    duckdb_with_users,
) -> None:
    """A file-backed DuckDB hook uses one real transactional connection."""
    duckdb = pytest.importorskip("duckdb")
    source, profile = duckdb_with_users

    setup = duckdb.connect(profile.database)
    try:
        setup.execute("CREATE TABLE hook_audit (id INTEGER PRIMARY KEY, value VARCHAR)")
    finally:
        setup.close()

    tags = {"app": "drt", "sync": "duckdb_hooks", "run_id": "duckdb-run"}
    outcomes = source.execute_hook(
        [
            HookExecutionStatement("INSERT INTO hook_audit VALUES (1, 'committed')", 5.0),
            HookExecutionStatement("INSERT INTO hook_audit VALUES (2, 'same phase')", 5.0),
        ],
        profile,
        {"phase": "pre_extract"},
        tags,
    )
    assert [outcome.status for outcome in outcomes] == ["success", "success"]

    with pytest.raises(SqlHookExecutionError) as raised:
        source.execute_hook(
            [
                HookExecutionStatement("INSERT INTO hook_audit VALUES (3, 'rolled back')", 5.0),
                HookExecutionStatement("INSERT INTO missing_hook_table VALUES (4)", 5.0),
            ],
            profile,
            {"phase": "pre_extract"},
            tags,
        )
    assert raised.value.outcome.status == "failed"

    verify = duckdb.connect(profile.database)
    try:
        rows = verify.execute("SELECT id, value FROM hook_audit ORDER BY id").fetchall()
    finally:
        verify.close()
    assert rows == [(1, "committed"), (2, "same phase")]


def test_failed_pre_extract_does_not_extract_or_persist(tmp_path: Path) -> None:
    database = str(tmp_path / "source.sqlite")
    profile = SQLiteProfile(type="sqlite", database=database)
    source = SQLiteSource()
    destination = CaptureDestination()
    state = LocalStateManager(tmp_path)
    history = LocalHistoryManager(tmp_path)

    with pytest.raises(SqlHookExecutionError, match="pre_extract hook statement 1 failed"):
        run_sync(
            _sync("failed_hook", "INSERT INTO missing_table VALUES (1)"),
            source,
            destination,
            profile,
            tmp_path,
            state_manager=state,
            history_manager=history,
            observer=StatePersistingObserver(state, None),
            allow_hooks=True,
            hook_entry_point="test",
        )
    assert state.get_last_sync("failed_hook") is None
    assert history.read("failed_hook", limit=10)[0].status == "failed"
    assert destination.rows == []


@pytest.mark.parametrize("phase", ["on_run_start", "on_run_end"])
def test_project_run_hook_fails_before_extraction(tmp_path: Path, phase: str) -> None:
    source = RecordingHookSource()
    project = ProjectConfig.model_validate({"name": "demo", phase: [{"sql": "SELECT 1"}]})

    with pytest.raises(ValueError) as raised:
        run_sync(
            _sync("project_hook", "SELECT 1"),
            source,  # type: ignore[arg-type]
            CaptureDestination(),
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            allow_hooks=True,
            hook_entry_point="drt run",
            project=project,
        )

    assert str(raised.value) == (f"{phase} hooks are not executed yet.")
    assert source.extracted == 0
    assert source.hooks == 0


class RecordingHookSource:
    def __init__(self) -> None:
        self.extracted = 0
        self.hooks = 0

    def extract(self, query: str, config: Any, *, query_tags: Any = None):
        self.extracted += 1
        yield {"id": 1}

    def test_connection(self, config: Any) -> bool:
        return True

    def execute_hook(self, statements: Any, profile: Any, context: Any, query_tags: Any):
        self.hooks += 1
        return []


@pytest.mark.parametrize("flags", [{"dry_run": True}, {"exact": True}])
def test_source_hook_is_skipped_for_preview_and_exact_replay(
    tmp_path: Path, flags: dict[str, Any]
) -> None:
    source = RecordingHookSource()
    sync = _sync("skipped_hook", "SELECT 1")
    result = run_sync(
        sync,
        source,  # type: ignore[arg-type]
        CaptureDestination(),
        SQLiteProfile(type="sqlite", database=":memory:"),
        tmp_path,
        allow_hooks=True,
        hook_entry_point="test",
        **flags,
    )
    assert source.hooks == 0
    assert source.extracted == 1
    assert result.hook_outcomes == [
        {
            "phase": "pre_extract",
            "index": 1,
            "status": "skipped",
            "duration_seconds": 0.0,
        }
    ]


def test_execute_pre_extract_hook_is_a_noop_without_configured_statements() -> None:
    sync = _sync("no_hook", "SELECT 1")
    sync.sync.hooks = None

    assert (
        execute_pre_extract_hook(
            sync=sync,
            source=RecordingHookSource(),
            profile=SQLiteProfile(type="sqlite", database=":memory:"),
            query_tags=None,
            project_vars=None,
            run_id="run",
            sync_run_id="sync-run",
        )
        == []
    )


def test_exact_replay_skips_source_hook_but_runs_destination_post_load(
    tmp_path: Path,
) -> None:
    source = RecordingHookSource()
    destination = PostLoadHookDestination()
    sync = SyncConfig.model_validate(
        {
            "name": "exact_hooks",
            "model": "SELECT id FROM hook_table",
            "destination": {
                "type": "postgres",
                "host": "localhost",
                "dbname": "d",
                "user": "u",
                "password": "p",
                "table": "target",
                "upsert_key": ["id"],
            },
            "sync": {
                "hooks": {
                    "pre_extract": [{"sql": "SELECT 1"}],
                    "post_load": [{"sql": "UPDATE target SET id = id"}],
                }
            },
        }
    )

    result = run_sync(
        sync,
        source,  # type: ignore[arg-type]
        destination,
        SQLiteProfile(type="sqlite", database=":memory:"),
        tmp_path,
        allow_hooks=True,
        hook_entry_point="drt apply",
        exact=True,
    )

    assert source.hooks == 0
    assert destination.hooks == 1
    assert {outcome["phase"] for outcome in result.hook_outcomes} == {
        "pre_extract",
        "post_load",
    }
    assert result.hook_outcomes[0]["status"] == "skipped"
    assert result.hook_outcomes[1]["status"] == "success"


def test_timeout_error_is_content_free() -> None:
    # A source driver supplies this safe object; SQL is never an attribute.
    outcome = SqlHookExecutionError(
        HookStatementOutcome("pre_extract", 1, "timeout", 1.0, "hook_timed_out")
    )
    assert "hook timed out" not in str(outcome).lower()  # stable code is intentional
    assert "hook_timed_out" in str(outcome)
