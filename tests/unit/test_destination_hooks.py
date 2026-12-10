from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from drt.config.credentials import SQLiteProfile
from drt.config.models import PostgresDestinationConfig, SyncConfig
from drt.destinations.base import SyncResult
from drt.destinations.mysql import MySQLDestination
from drt.destinations.postgres import PostgresDestination
from drt.engine.observer import NullObserver, StatePersistingObserver
from drt.engine.sync import hook_failure_metadata, run_sync
from drt.sources.base import HookExecutionStatement, HookStatementOutcome, SqlHookExecutionError
from drt.state.history import LocalHistoryManager
from drt.state.manager import LocalStateManager


class _Cursor:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def execute(self, sql: str, *args: Any) -> None:
        self.calls.append((sql, args))

    def cancel(self) -> None: ...

    def close(self) -> None: ...


class _Connection:
    def __init__(self, cursor: _Cursor) -> None:
        self.cursor_value = cursor
        self.committed = False
        self.rolled_back = False

    def cursor(self) -> _Cursor:
        return self.cursor_value

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None: ...


def _postgres_config() -> PostgresDestinationConfig:
    return PostgresDestinationConfig(
        type="postgres",
        host="localhost",
        dbname="drt",
        table="users",
        upsert_key=["id"],
    )


@pytest.mark.parametrize("destination", [PostgresDestination(), MySQLDestination()])
def test_transactional_destinations_execute_ordered_hook_statements(
    monkeypatch: pytest.MonkeyPatch, destination: Any
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    config: Any = _postgres_config()
    if isinstance(destination, MySQLDestination):
        from drt.config.models import MySQLDestinationConfig

        config = MySQLDestinationConfig(
            type="mysql",
            host="localhost",
            dbname="drt",
            table="users",
            upsert_key=["id"],
        )
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: connection)

    outcomes = destination.execute_hook(
        [HookExecutionStatement("SELECT 1", 5.0)],
        config,
        {"phase": "post_load"},
        {"app": "drt", "sync": "users", "run_id": "run-1"},
    )

    assert [outcome.status for outcome in outcomes] == ["success"]
    assert "hook_phase=post_load" in cursor.calls[-1][0]
    assert connection.committed


class _Source:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def extract(self, _query: str, _profile: Any, *, query_tags: Any = None):
        yield from self.rows


class _Destination:
    def __init__(self, *, fail_hook: bool = False, fail_load: bool = False) -> None:
        self.events: list[str] = []
        self.fail_hook = fail_hook
        self.fail_load = fail_load

    def load(self, records: list[dict[str, Any]], config: Any, sync_options: Any) -> SyncResult:
        del config, sync_options
        self.events.append("load")
        if self.fail_load:
            return SyncResult(failed=len(records))
        return SyncResult(success=len(records))

    def finalize_sync(self, config: Any, sync_options: Any) -> None:
        del config, sync_options
        self.events.append("finalize")

    def get_table_name(self, config: Any) -> str:
        del config
        return "users"

    def execute_test_query(self, config: Any, query: str) -> int:
        del config, query
        return 1

    def execute_hook(
        self,
        statements: list[HookExecutionStatement],
        config: Any,
        context: Any,
        query_tags: Any,
    ) -> list[HookStatementOutcome]:
        del config, context, query_tags
        self.events.append("post_load")
        if self.fail_hook:
            raise SqlHookExecutionError(
                HookStatementOutcome("post_load", 1, "failed", 0.01, "hook_timed_out")
            )
        assert len(statements) == 1
        return [HookStatementOutcome("post_load", 1, "success", 0.01)]


def _sync(*, mode: str = "full", on_error: str = "fail") -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "destination_hook",
            "model": "SELECT id, updated_at FROM source_rows",
            "destination": {
                "type": "postgres",
                "host": "localhost",
                "dbname": "drt",
                "table": "users",
                "upsert_key": ["id"],
            },
            "sync": {
                "mode": mode,
                "on_error": on_error,
                "cursor_field": "updated_at" if mode == "incremental" else None,
                "hooks": {"post_load": [{"sql": "SELECT '{{ rows_synced }}'"}]},
            },
        }
    )


def test_post_load_runs_after_finalize_and_before_state_promotion(tmp_path: Path) -> None:
    destination = _Destination()
    observer = MagicMock(spec=NullObserver)

    result = run_sync(
        _sync(),
        _Source([{"id": 1, "updated_at": "2026-12-10T00:00:00+00:00"}]),  # type: ignore[arg-type]
        destination,  # type: ignore[arg-type]
        SQLiteProfile(type="sqlite", database=":memory:"),
        tmp_path,
        observer=observer,
        allow_hooks=True,
        hook_entry_point="test",
    )

    assert result.success == 1
    assert result.hook_outcomes == [{"phase": "post_load", "index": 1, "status": "success"}]
    assert destination.events == ["load", "finalize", "post_load"]
    observer.on_sync_completed.assert_called_once()


def test_post_load_failure_carries_partial_counts_and_does_not_promote_state(
    tmp_path: Path,
) -> None:
    destination = _Destination(fail_hook=True)
    state = LocalStateManager(tmp_path)
    history = LocalHistoryManager(tmp_path)
    observer = StatePersistingObserver(state, None)

    with pytest.raises(SqlHookExecutionError) as raised:
        run_sync(
            _sync(mode="incremental"),
            _Source([{"id": 1, "updated_at": "2026-12-10T00:00:00+00:00"}]),  # type: ignore[arg-type]
            destination,  # type: ignore[arg-type]
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            state_manager=state,
            history_manager=history,
            observer=observer,
            allow_hooks=True,
            hook_entry_point="test",
        )

    metadata = hook_failure_metadata(raised.value)
    assert metadata is not None
    assert metadata["status"] == "partial"
    assert metadata["rows_synced"] == 1
    assert metadata["hook_outcomes"] == [{"phase": "post_load", "index": 1, "status": "failed"}]
    assert destination.events == ["load", "finalize", "post_load"]
    assert state.get_last_sync("destination_hook") is None
    assert history.read("destination_hook", limit=1)[0].status == "partial"


def test_post_load_is_skipped_for_dry_run(tmp_path: Path) -> None:
    destination = _Destination()

    result = run_sync(
        _sync(),
        _Source([]),  # type: ignore[arg-type]
        destination,  # type: ignore[arg-type]
        SQLiteProfile(type="sqlite", database=":memory:"),
        tmp_path,
        dry_run=True,
        allow_hooks=True,
        hook_entry_point="test",
    )

    assert result.hook_outcomes == [{"phase": "post_load", "index": 1, "status": "skipped"}]
    assert destination.events == []


def test_post_load_runs_for_a_successful_zero_row_load(tmp_path: Path) -> None:
    destination = _Destination()

    result = run_sync(
        _sync(),
        _Source([]),  # type: ignore[arg-type]
        destination,  # type: ignore[arg-type]
        SQLiteProfile(type="sqlite", database=":memory:"),
        tmp_path,
        allow_hooks=True,
        hook_entry_point="test",
    )

    assert result.success == 0
    assert destination.events == ["finalize", "post_load"]
    assert result.hook_outcomes == [{"phase": "post_load", "index": 1, "status": "success"}]


def test_post_load_runs_after_partial_on_error_skip_load(tmp_path: Path) -> None:
    destination = _Destination(fail_load=True)

    result = run_sync(
        _sync(on_error="skip"),
        _Source([{"id": 1, "updated_at": "2026-12-10T00:00:00+00:00"}]),  # type: ignore[arg-type]
        destination,  # type: ignore[arg-type]
        SQLiteProfile(type="sqlite", database=":memory:"),
        tmp_path,
        allow_hooks=True,
        hook_entry_point="test",
    )

    assert result.failed == 1
    assert destination.events == ["load", "finalize", "post_load"]
