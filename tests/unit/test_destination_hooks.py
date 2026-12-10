from __future__ import annotations

import sys
import threading
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from drt.cli.errors import Stage, infer_stage
from drt.config.credentials import SQLiteProfile
from drt.config.models import MySQLDestinationConfig, PostgresDestinationConfig, SyncConfig
from drt.destinations.base import SyncResult
from drt.destinations.mysql import MySQLDestination
from drt.destinations.postgres import PostgresDestination, _run_bounded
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


@pytest.mark.parametrize("destination", [PostgresDestination(), MySQLDestination()])
def test_transactional_destinations_execute_ordered_hook_statements(
    monkeypatch: pytest.MonkeyPatch, destination: Any
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    config: Any = _postgres_config()
    if isinstance(destination, MySQLDestination):
        config = _mysql_config()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: connection)

    outcomes = destination.execute_hook(
        [HookExecutionStatement("SELECT 1", 5.0)],
        config,
        {"phase": "post_load"},
        {"app": "drt", "sync": "users", "run_id": "run-1"},
    )

    assert [outcome.status for outcome in outcomes] == ["success"]
    assert cursor.calls[0][1] == ((5000,),)
    assert cursor.calls[0][0].startswith(
        "SET LOCAL statement_timeout"
        if isinstance(destination, PostgresDestination)
        else "SET SESSION MAX_EXECUTION_TIME"
    )
    assert "hook_phase=post_load" in cursor.calls[-1][0]
    assert connection.committed


def test_postgres_hook_reports_unconfirmed_cancel_after_bounded_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    released = threading.Event()
    cursor = _Cursor()
    connection = _Connection(cursor)
    destination = PostgresDestination()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: connection)

    def hanging_cancel() -> None:
        released.wait()

    connection.cancel = hanging_cancel  # type: ignore[method-assign]
    monkeypatch.setattr("drt.destinations.postgres._POSTGRES_CANCEL_TIMEOUT_SECONDS", 0.01)
    monkeypatch.setattr("drt.destinations.postgres._POSTGRES_CLOSE_TIMEOUT_SECONDS", 0.01)

    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)
    try:
        with pytest.raises(SqlHookExecutionError) as raised:
            destination.execute_hook(
                [HookExecutionStatement("SELECT 1", 1.0)],
                _postgres_config(),
                {"phase": "post_load"},
                None,
            )
    finally:
        released.set()

    assert raised.value.outcome.error_code == "timeout_cancellation_unconfirmed"
    assert "cancellation was requested but not confirmed" in str(raised.value)
    assert connection.closed is True


def test_postgres_hook_uses_cancel_on_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    destination = PostgresDestination()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: connection)

    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)
    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("SELECT 1", 1.0)],
            _postgres_config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "hook_timed_out"
    assert connection.cancelled


def test_postgres_bounded_driver_operation_redacts_worker_error() -> None:
    def fail() -> None:
        raise RuntimeError("driver echoed SELECT secret")

    with pytest.raises(RuntimeError, match="driver echoed"):
        _run_bounded(fail, 1.0)


def test_postgres_hook_falls_back_to_close_when_cancel_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    destination = PostgresDestination()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: connection)

    def fail_cancel() -> None:
        raise ConnectionError("cancel request failed")

    connection.cancel = fail_cancel  # type: ignore[method-assign]

    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)
    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("SELECT 1", 1.0)],
            _postgres_config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "timeout_cancellation_unconfirmed"
    assert connection.closed is True


def test_postgres_hook_keeps_unconfirmed_outcome_when_close_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cursor = _Cursor()
    connection = _Connection(cursor)
    destination = PostgresDestination()
    monkeypatch.setattr(destination, "_connect", lambda _config, **_kwargs: connection)

    def fail_cancel() -> None:
        raise ConnectionError("cancel request failed")

    def fail_close() -> None:
        raise ConnectionError("close request failed")

    connection.cancel = fail_cancel  # type: ignore[method-assign]
    connection.close = fail_close  # type: ignore[method-assign]

    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)
    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("SELECT 1", 1.0)],
            _postgres_config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "timeout_cancellation_unconfirmed"


def test_mysql_destination_hook_kills_query_with_bounded_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    primary_cursor = _Cursor()
    killer_cursor = _Cursor()
    primary = _Connection(primary_cursor)
    killer = _Connection(killer_cursor)
    primary.thread_id = lambda: 123  # type: ignore[method-assign]
    killer.thread_id = lambda: 123  # type: ignore[method-assign]
    destination = MySQLDestination()
    connections = iter([primary, killer])
    connect_calls: list[dict[str, Any]] = []

    def connect(_config: Any, **kwargs: Any) -> _Connection:
        connect_calls.append(kwargs)
        return next(connections)

    monkeypatch.setattr(destination, "_connect", connect)

    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)
    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("CALL long_running_proc()", 1.0)],
            _mysql_config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "hook_timed_out"
    assert killer_cursor.calls[-1][0] == "KILL QUERY 123"
    assert connect_calls == [
        {},
        {"connect_timeout": 5.0, "read_timeout": 5.0, "write_timeout": 5.0},
    ]


@pytest.mark.parametrize("failure", ["connect", "query"])
def test_mysql_destination_hook_closes_primary_when_kill_fails(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    primary = _Connection(_Cursor())
    killer = _Connection(_Cursor())
    primary.thread_id = lambda: 456  # type: ignore[method-assign]
    killer.thread_id = lambda: 456  # type: ignore[method-assign]
    if failure == "query":

        def fail_execute(_sql: str, *_args: Any) -> None:
            raise PermissionError("KILL denied")

        killer.cursor_value.execute = fail_execute  # type: ignore[method-assign]

        def fail_primary_close() -> None:
            primary.closed = True
            raise RuntimeError("close failed")

        def fail_close() -> None:
            raise RuntimeError("close failed")

        primary.close = fail_primary_close  # type: ignore[method-assign]
        killer.cursor_value.close = fail_close  # type: ignore[method-assign]
        killer.close = fail_close  # type: ignore[method-assign]
    destination = MySQLDestination()
    connect_calls = 0

    def connect(_config: Any, **_kwargs: Any) -> _Connection:
        nonlocal connect_calls
        connect_calls += 1
        if connect_calls == 1:
            return primary
        if failure == "connect":
            raise ConnectionError("killer unavailable")
        return killer

    monkeypatch.setattr(destination, "_connect", connect)

    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)
    with pytest.raises(SqlHookExecutionError) as raised:
        destination.execute_hook(
            [HookExecutionStatement("CALL long_running_proc()", 1.0)],
            _mysql_config(),
            {"phase": "post_load"},
            None,
        )

    assert raised.value.outcome.error_code == "timeout_cancellation_failed"
    assert primary.closed is True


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
        if self.fail_hook:
            raise SqlHookExecutionError(
                HookStatementOutcome("post_load", 1, "failed", 0.01, "hook_timed_out")
            )
        assert len(statements) == 1
        return [HookStatementOutcome("post_load", 1, "success", 0.01)]


def _sync(
    *,
    mode: str = "full",
    on_error: str = "fail",
    hooks: dict[str, Any] | None = None,
) -> SyncConfig:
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
