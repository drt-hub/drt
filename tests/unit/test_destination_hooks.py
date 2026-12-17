from __future__ import annotations

import sys
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from drt.cli.errors import Stage, infer_stage
from drt.config.credentials import SQLiteProfile
from drt.config.models import MySQLDestinationConfig, PostgresDestinationConfig, SyncConfig
from drt.destinations.base import SyncResult
from drt.destinations.mysql import MySQLDestination
from drt.destinations.postgres import PostgresDestination, _is_postgres_statement_timeout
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

    def close(self) -> None:
        pass


class _Connection:
    def __init__(self, cursor: _Cursor) -> None:
        self.cursor_value = cursor
        self.committed = False
        self.rolled_back = False
        self.closed = False
        self.cancelled = False

    def cursor(self) -> _Cursor:
        return self.cursor_value

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True

    def cancel(self) -> None:
        self.cancelled = True


def _postgres_config() -> PostgresDestinationConfig:
    return PostgresDestinationConfig(
        type="postgres",
        host="localhost",
        dbname="drt",
        table="users",
        upsert_key=["id"],
    )


def _mysql_config() -> MySQLDestinationConfig:
    return MySQLDestinationConfig(
        type="mysql",
        host="localhost",
        dbname="drt",
        table="users",
        upsert_key=["id"],
    )


def test_postgres_destination_hook_uses_server_side_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    destination = PostgresDestination()
    config = _postgres_config()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: connection)

    outcomes = destination.execute_hook(
        [HookExecutionStatement("SELECT 1", 5.0)],
        config,
        {"phase": "post_load"},
        {"app": "drt", "sync": "users", "run_id": "run-1"},
    )

    assert [outcome.status for outcome in outcomes] == ["success"]
    assert cursor.calls[0][1] == ((5000,),)
    assert cursor.calls[0][0].startswith("SET LOCAL statement_timeout")
    assert "hook_phase=post_load" in next(
        sql for sql, _args in cursor.calls if sql.startswith("PREPARE")
    )
    assert [sql.split(" ", 1)[0] for sql, _args in cursor.calls[1:]] == [
        "PREPARE",
        "EXECUTE",
        "DEALLOCATE",
    ]
    assert connection.committed


@pytest.mark.parametrize(
    "code, expected",
    [("57014", True), ("42P01", False), (None, False)],
)
def test_postgres_hook_maps_server_timeout_sqlstate(code: str | None, expected: bool) -> None:
    error = RuntimeError()
    error.pgcode = code  # type: ignore[attr-defined]
    assert _is_postgres_statement_timeout(error) is expected


def test_postgres_destination_maps_query_canceled_to_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)

    class QueryCanceledError(Exception):
        pgcode = "57014"

    def execute(sql: str, *_args: Any) -> None:
        cursor.calls.append((sql, _args))
        if not sql.startswith("SET LOCAL statement_timeout"):
            raise QueryCanceledError("driver text must not escape")

    cursor.execute = execute  # type: ignore[method-assign]
    destination = PostgresDestination()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: connection)
    monkeypatch.setattr("drt.sources.hooks.threading.Timer", lambda *_args: pytest.fail())

    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("SELECT pg_sleep(1)", 0.05)],
            _postgres_config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.status == "timeout"
    assert raised.value.outcome.error_code == "hook_timed_out"
    assert connection.rolled_back


def test_mysql_destination_connect_forwards_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_pymysql = MagicMock()
    monkeypatch.setitem(sys.modules, "pymysql", fake_pymysql)

    MySQLDestination._connect(
        _mysql_config(), connect_timeout=1.0, read_timeout=2.0, write_timeout=3.0
    )

    kwargs = fake_pymysql.connect.call_args.kwargs
    assert kwargs["connect_timeout"] == 1.0
    assert kwargs["read_timeout"] == 2.0
    assert kwargs["write_timeout"] == 3.0

    fake_pymysql.connect.reset_mock()
    monkeypatch.setenv("MYSQL_CONNECTION", "mysql://user:password@db.example:3307/analytics")
    connection_string_config = MySQLDestinationConfig(
        type="mysql",
        connection_string_env="MYSQL_CONNECTION",
        table="users",
        upsert_key=["id"],
    )
    MySQLDestination._connect(
        connection_string_config,
        connect_timeout=4.0,
        read_timeout=5.0,
        write_timeout=6.0,
    )
    kwargs = fake_pymysql.connect.call_args.kwargs
    assert kwargs["connect_timeout"] == 4.0
    assert kwargs["read_timeout"] == 5.0
    assert kwargs["write_timeout"] == 6.0


class _Source:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def extract(self, _query: str, _profile: Any, *, query_tags: Any = None):
        yield from self.rows


class _Destination:
    def __init__(
        self,
        *,
        fail_hook: bool = False,
        fail_load: bool = False,
        hook_mode: str = "success",
    ) -> None:
        self.events: list[str] = []
        self.fail_hook = fail_hook
        self.fail_load = fail_load
        self.hook_mode = hook_mode

    def supported_modes(self) -> frozenset[str]:
        return frozenset({"replace"})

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
        if self.hook_mode == "generic_error":
            raise RuntimeError("driver echoed SELECT secret_password FROM credentials")
        if self.hook_mode == "invalid_outcomes":
            return []
        if self.hook_mode == "interrupt":
            raise KeyboardInterrupt
        if self.hook_mode == "partial":
            raise SqlHookExecutionError(
                HookStatementOutcome("post_load", 2, "failed", 0.01, "RuntimeError")
            )
        if self.hook_mode == "timeout":
            raise SqlHookExecutionError(
                HookStatementOutcome("post_load", 1, "timeout", 0.01, "hook_timed_out")
            )
        if self.hook_mode == "rejected":
            raise SqlHookExecutionError(
                HookStatementOutcome("post_load", 1, "failed", 0.01, "hook_statement_not_allowed")
            )
        if self.fail_hook:
            raise SqlHookExecutionError(
                HookStatementOutcome("post_load", 1, "failed", 0.01, "hook_timed_out")
            )
        assert len(statements) == 1
        return [HookStatementOutcome("post_load", 1, "success", 0.01)]


class _CompletionFailureObserver(NullObserver):
    def __init__(self, *, fail_warning: bool = False) -> None:
        self.warnings: list[tuple[str, str]] = []
        self.fail_warning = fail_warning

    def on_sync_completed(
        self,
        sync_name: str,
        result: SyncResult,
        started_at: str,
        new_cursor_value: str | None,
        cursor_field: str | None,
    ) -> None:
        del sync_name, result, started_at, new_cursor_value, cursor_field
        raise RuntimeError("state promotion failed after hook commit")

    def on_warning(self, sync_name: str, message: str) -> None:
        if self.fail_warning:
            raise RuntimeError("warning observer failed")
        self.warnings.append((sync_name, message))


def _sync(
    *,
    mode: str = "full",
    on_error: str = "fail",
    hooks: dict[str, Any] | None = None,
    destination_type: str = "postgres",
) -> SyncConfig:
    destination = (
        {
            "type": "clickhouse",
            "host": "localhost",
            "database": "drt",
            "table": "users",
        }
        if destination_type == "clickhouse"
        else {
            "type": "postgres",
            "host": "localhost",
            "dbname": "drt",
            "table": "users",
            "upsert_key": ["id"],
        }
    )
    return SyncConfig.model_validate(
        {
            "name": "destination_hook",
            "model": "SELECT id, updated_at FROM source_rows",
            "destination": destination,
            "sync": {
                "mode": mode,
                "on_error": on_error,
                "cursor_field": "updated_at" if mode == "incremental" else None,
                "hooks": hooks or {"post_load": [{"sql": "SELECT '{{ rows_synced }}'"}]},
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
    assert infer_stage(raised.value) is Stage.DESTINATION
    assert "secret_password" not in str(raised.value)
    assert destination.events == ["load", "finalize", "post_load"]
    assert state.get_last_sync("destination_hook") is None
    assert history.read("destination_hook", limit=1)[0].status == "partial"


def test_completed_post_load_hook_warns_when_a_later_step_fails(tmp_path: Path) -> None:
    observer = _CompletionFailureObserver()

    with pytest.raises(RuntimeError, match="state promotion failed") as raised:
        run_sync(
            _sync(),
            _Source([{"id": 1, "updated_at": "2026-12-10T00:00:00+00:00"}]),  # type: ignore[arg-type]
            _Destination(),  # type: ignore[arg-type]
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            observer=observer,
            allow_hooks=True,
            hook_entry_point="test",
        )

    metadata = hook_failure_metadata(raised.value)
    assert metadata is not None
    assert metadata["hook_outcomes"] == [{"phase": "post_load", "index": 1, "status": "success"}]
    assert metadata["warnings"] == [
        "post_load hook completed before the sync failed; retry/replay may execute its "
        "side effects again (hooks are at-least-once)."
    ]
    assert observer.warnings == [("destination_hook", metadata["warnings"][0])]


def test_partial_clickhouse_post_load_hook_warns_about_replay(tmp_path: Path) -> None:
    observer = _CompletionFailureObserver()
    sync = _sync(
        destination_type="clickhouse",
        mode="replace",
        hooks={
            "post_load": [
                {"sql": "SELECT 1"},
                {"sql": "SELECT 2"},
            ]
        },
    )

    with pytest.raises(SqlHookExecutionError) as raised:
        run_sync(
            sync,
            _Source([{"id": 1, "updated_at": "2026-12-10T00:00:00+00:00"}]),  # type: ignore[arg-type]
            _Destination(hook_mode="partial"),  # type: ignore[arg-type]
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            observer=observer,
            allow_hooks=True,
            hook_entry_point="test",
        )

    metadata = hook_failure_metadata(raised.value)
    assert metadata is not None
    assert metadata["hook_outcomes"] == [{"phase": "post_load", "index": 2, "status": "failed"}]
    assert metadata["warnings"] == [
        "post_load hook completed before the sync failed; retry/replay may execute its "
        "side effects again (hooks are at-least-once)."
    ]
    assert observer.warnings == [("destination_hook", metadata["warnings"][0])]


def test_first_clickhouse_post_load_timeout_warns_about_replay(tmp_path: Path) -> None:
    observer = _CompletionFailureObserver()

    with pytest.raises(SqlHookExecutionError) as raised:
        run_sync(
            _sync(destination_type="clickhouse", mode="replace"),
            _Source([{"id": 1, "updated_at": "2026-12-10T00:00:00+00:00"}]),  # type: ignore[arg-type]
            _Destination(hook_mode="timeout"),  # type: ignore[arg-type]
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            observer=observer,
            allow_hooks=True,
            hook_entry_point="test",
        )

    metadata = hook_failure_metadata(raised.value)
    assert metadata is not None
    assert metadata["hook_outcomes"] == [{"phase": "post_load", "index": 1, "status": "timeout"}]
    assert metadata["warnings"] == [
        "post_load hook completed before the sync failed; retry/replay may execute its "
        "side effects again (hooks are at-least-once)."
    ]
    assert observer.warnings == [("destination_hook", metadata["warnings"][0])]


def test_clickhouse_post_load_rejection_warns_about_committed_load(tmp_path: Path) -> None:
    observer = _CompletionFailureObserver()

    with pytest.raises(SqlHookExecutionError) as raised:
        run_sync(
            _sync(destination_type="clickhouse", mode="replace"),
            _Source([{"id": 1, "updated_at": "2026-12-10T00:00:00+00:00"}]),  # type: ignore[arg-type]
            _Destination(hook_mode="rejected"),  # type: ignore[arg-type]
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            observer=observer,
            allow_hooks=True,
            hook_entry_point="test",
        )

    metadata = hook_failure_metadata(raised.value)
    assert metadata is not None
    assert metadata["status"] == "partial"
    assert metadata["rows_synced"] == 1
    assert metadata["hook_outcomes"] == [{"phase": "post_load", "index": 1, "status": "failed"}]
    assert metadata["warnings"] == [
        "post_load hook completed before the sync failed; retry/replay may execute its "
        "side effects again (hooks are at-least-once)."
    ]
    assert observer.warnings == [("destination_hook", metadata["warnings"][0])]


def test_warning_observer_cannot_mask_post_load_completion_failure(tmp_path: Path) -> None:
    observer = _CompletionFailureObserver(fail_warning=True)

    with pytest.raises(RuntimeError, match="state promotion failed") as raised:
        run_sync(
            _sync(),
            _Source([{"id": 1, "updated_at": "2026-12-10T00:00:00+00:00"}]),  # type: ignore[arg-type]
            _Destination(),  # type: ignore[arg-type]
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            observer=observer,
            allow_hooks=True,
            hook_entry_point="test",
        )

    metadata = hook_failure_metadata(raised.value)
    assert metadata is not None
    assert metadata["warnings"] == [
        "post_load hook completed before the sync failed; retry/replay may execute its "
        "side effects again (hooks are at-least-once)."
    ]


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


def test_post_load_skip_records_each_statement(tmp_path: Path) -> None:
    result = run_sync(
        _sync(
            hooks={
                "post_load": [
                    {"sql": "SELECT 1"},
                    {"sql": "SELECT 2"},
                ]
            }
        ),
        _Source([]),  # type: ignore[arg-type]
        _Destination(),  # type: ignore[arg-type]
        SQLiteProfile(type="sqlite", database=":memory:"),
        tmp_path,
        dry_run=True,
        allow_hooks=True,
        hook_entry_point="test",
    )

    assert result.hook_outcomes == [
        {"phase": "post_load", "index": 1, "status": "skipped"},
        {"phase": "post_load", "index": 2, "status": "skipped"},
    ]


@pytest.mark.parametrize("hook_mode", ["generic_error", "invalid_outcomes"])
def test_post_load_rejections_are_destination_stage_and_content_free(
    tmp_path: Path, hook_mode: str
) -> None:
    with pytest.raises(SqlHookExecutionError) as raised:
        run_sync(
            _sync(),
            _Source([{"id": 1, "updated_at": "2026-12-10T00:00:00+00:00"}]),  # type: ignore[arg-type]
            _Destination(hook_mode=hook_mode),  # type: ignore[arg-type]
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            allow_hooks=True,
            hook_entry_point="test",
        )

    assert infer_stage(raised.value) is Stage.DESTINATION
    assert "secret_password" not in str(raised.value)
    assert raised.value.outcome.error_code in {"RuntimeError", "hook_outcome_invalid"}


def test_post_load_render_rejection_is_destination_stage(tmp_path: Path) -> None:
    with pytest.raises(SqlHookExecutionError) as raised:
        run_sync(
            _sync(hooks={"post_load": [{"sql": '{{ var("missing_secret") }}'}]}),
            _Source([]),  # type: ignore[arg-type]
            _Destination(),  # type: ignore[arg-type]
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            allow_hooks=True,
            hook_entry_point="test",
        )

    assert infer_stage(raised.value) is Stage.DESTINATION
    assert raised.value.outcome.error_code == "render:ValueError"
    assert "missing_secret" not in str(raised.value)


def test_post_load_internal_capability_rejection_is_content_free() -> None:
    from drt.engine.sync import _run_post_load_hook

    with pytest.raises(SqlHookExecutionError) as raised:
        _run_post_load_hook(
            sync=_sync(),
            destination=object(),  # type: ignore[arg-type]
            query_tags=None,
            project_vars=None,
            dry_run=False,
            skipped=False,
            result=SyncResult(),
            observer=NullObserver(),
        )

    assert raised.value.outcome.error_code == "unsupported_destination_capability"


def test_post_load_hook_without_statements_is_a_noop() -> None:
    from drt.engine.sync import _run_post_load_hook

    sync = _sync()
    sync.sync.hooks = None
    _run_post_load_hook(
        sync=sync,
        destination=object(),  # type: ignore[arg-type]
        query_tags=None,
        project_vars=None,
        dry_run=False,
        skipped=False,
        result=SyncResult(),
        observer=NullObserver(),
    )


def test_hook_failure_metadata_attachment_is_best_effort() -> None:
    from drt.engine.sync import _attach_hook_failure_metadata

    class NoMetadataError(RuntimeError):
        def __setattr__(self, name: str, value: Any) -> None:
            if name == "_drt_hook_failure":
                raise AttributeError("metadata is unavailable")
            super().__setattr__(name, value)

    _attach_hook_failure_metadata(NoMetadataError(), SyncResult())


def test_run_sync_rejects_post_load_destination_without_capability(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="does not implement the required SQL hook capability"):
        run_sync(
            _sync(),
            _Source([]),  # type: ignore[arg-type]
            object(),  # type: ignore[arg-type]
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            allow_hooks=True,
            hook_entry_point="test",
        )


def test_post_load_base_exception_is_not_reclassified() -> None:
    from drt.engine.sync import _run_post_load_hook

    with pytest.raises(KeyboardInterrupt):
        _run_post_load_hook(
            sync=_sync(),
            destination=_Destination(hook_mode="interrupt"),  # type: ignore[arg-type]
            query_tags=None,
            project_vars=None,
            dry_run=False,
            skipped=False,
            result=SyncResult(),
            observer=NullObserver(),
        )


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
