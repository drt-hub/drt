from __future__ import annotations

import threading
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from drt.config.credentials import (
    BigQueryProfile,
    ClickHouseProfile,
    DatabricksProfile,
    MySQLProfile,
    PostgresProfile,
    RedshiftProfile,
    SnowflakeProfile,
    SQLiteProfile,
    SQLServerProfile,
)
from drt.config.hooks import HookStatement, SyncHooksConfig
from drt.config.models import SyncConfig
from drt.destinations.base import (
    SyncResult,
    is_sql_hook_destination,
    is_sql_hook_destination_class,
)
from drt.engine.sync import run_sync
from drt.sources.base import (
    HookExecutionStatement,
    HookStatementOutcome,
    SqlHookExecutionError,
    WindowedIncrementalSource,
    is_sql_hook_capable,
    is_window_capable,
)
from drt.sources.bigquery import BigQuerySource
from drt.sources.clickhouse import ClickHouseSource
from drt.sources.databricks import DatabricksSource
from drt.sources.duckdb import DuckDBSource
from drt.sources.hooks import (
    dbapi_hook_executor,
    execute_hook_statements,
    hook_sql,
    safe_driver_code,
)
from drt.sources.mysql import MySQLSource
from drt.sources.postgres import PostgresSource
from drt.sources.redshift import RedshiftSource
from drt.sources.snowflake import SnowflakeSource
from drt.sources.sqlite import SQLiteSource
from drt.sources.sqlserver import SQLServerSource


class Destination:
    def load(self, records: list[dict[str, Any]], config: Any, sync_options: Any) -> SyncResult:
        return SyncResult(success=len(records))


def test_bigquery_source_exposes_sql_hook_capability() -> None:
    assert is_sql_hook_capable(BigQuerySource())


@pytest.mark.parametrize(
    "source",
    [
        DatabricksSource(),
        DuckDBSource(),
        MySQLSource(),
        PostgresSource(),
        RedshiftSource(),
        SQLiteSource(),
        SQLServerSource(),
    ],
)
def test_all_cancellable_sql_hook_sources_expose_additive_capability(source: Any) -> None:
    assert is_sql_hook_capable(source)


def test_destination_hook_capability_guard_rejects_malformed_signatures() -> None:
    class AsyncDestination:
        async def execute_hook(self, statements, config, context, query_tags):
            return []

    class TooShortDestination:
        def execute_hook(self, statements, config, context):
            return []

    class WrongDestination:
        def execute_hook(self, wrong, config, context, query_tags):
            return []

    class KeywordOnlyDestination:
        def execute_hook(self, statements, config, context, *, query_tags):
            return []

    class Uninspectable:
        __signature__ = object()

        def __call__(self, *args: Any) -> list[Any]:
            return []

    class UninspectableDestination:
        execute_hook = Uninspectable()

    class OptionalArgumentDestination:
        def execute_hook(self, statements, config, context, query_tags, *, timeout: float = 1.0):
            return []

    assert not is_sql_hook_destination(object())
    assert not is_sql_hook_destination(AsyncDestination())
    assert not is_sql_hook_destination(TooShortDestination())
    assert not is_sql_hook_destination(WrongDestination())
    assert not is_sql_hook_destination(KeywordOnlyDestination())
    assert not is_sql_hook_destination(UninspectableDestination())
    assert is_sql_hook_destination(OptionalArgumentDestination())
    assert not is_sql_hook_destination_class(AsyncDestination)
    assert not is_sql_hook_destination_class(TooShortDestination)
    assert not is_sql_hook_destination_class(WrongDestination)
    assert not is_sql_hook_destination_class(KeywordOnlyDestination)
    assert not is_sql_hook_destination_class(UninspectableDestination)
    assert is_sql_hook_destination_class(OptionalArgumentDestination)


class _HookCursor:
    def __init__(self, *, fail: bool = False) -> None:
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.fail = fail

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> None:
        self.calls.append((sql, args, kwargs))
        if self.fail:
            raise RuntimeError("driver echoed SECRET_FROM_HOOK_SQL")

    def close(self) -> None: ...


class _DatabricksHookCursor(_HookCursor):
    def cancel(self) -> None: ...


class _HookConnection:
    def __init__(self, cursor: _HookCursor) -> None:
        self._cursor = cursor
        self.timeout: float | None = None
        self.committed = False

    def cursor(self) -> _HookCursor:
        return self._cursor

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None: ...

    def cancel(self) -> None: ...

    def close(self) -> None: ...


class _HookClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def command(self, sql: str, *, settings: dict[str, Any]) -> None:
        self.calls.append((sql, settings))

    def close(self) -> None: ...


@pytest.mark.parametrize(
    "kind",
    ["databricks", "mysql", "postgres", "redshift", "sqlserver"],
)
def test_cancellable_remote_sources_apply_tags_and_statement_timeout(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    tags = {"app": "drt", "sync": "hook_safety", "run_id": "run123"}
    statement = HookExecutionStatement("SELECT 'SECRET_FROM_HOOK_SQL'", 7.0)
    source: Any
    profile: Any
    cursor: _HookCursor = _DatabricksHookCursor() if kind == "databricks" else _HookCursor()
    connection = _HookConnection(cursor)
    native_tag_calls: list[dict[str, Any]] = []

    if kind == "databricks":
        source = DatabricksSource()
        profile = DatabricksProfile(
            type="databricks", server_hostname="h", http_path="/sql", catalog="main"
        )
        connection.cursor = lambda: cursor  # type: ignore[method-assign]
        monkeypatch.setattr(
            source,
            "_connect",
            lambda _profile, **kwargs: native_tag_calls.append(kwargs) or connection,
        )
    elif kind == "mysql":
        source = MySQLSource()
        profile = MySQLProfile(type="mysql")
        monkeypatch.setattr(source, "_connect", lambda _profile: connection)
    elif kind == "postgres":
        source = PostgresSource()
        profile = PostgresProfile(type="postgres")
        monkeypatch.setattr(source, "_connect", lambda _profile: connection)
    elif kind == "redshift":
        source = RedshiftSource()
        profile = RedshiftProfile(type="redshift")
        monkeypatch.setattr(source, "_connect", lambda _profile: connection)
    else:
        source = SQLServerSource()
        profile = SQLServerProfile(type="sqlserver")
        monkeypatch.setattr(source, "_connect", lambda _profile: connection)

    outcomes = source.execute_hook([statement], profile, {"phase": "pre_extract"}, tags)
    assert outcomes[0].status == "success"
    assert "hook_phase=pre_extract" in cursor.calls[-1][0]
    if kind == "sqlserver":
        assert cursor.calls[-2][0] == "SET LOCK_TIMEOUT 7000"
    elif kind == "databricks":
        assert native_tag_calls[0]["query_tags"]["hook_phase"] == "pre_extract"


def test_dbapi_hook_failure_redacts_driver_sql(monkeypatch: pytest.MonkeyPatch) -> None:
    source = PostgresSource()
    cursor = _HookCursor(fail=True)
    connection = _HookConnection(cursor)
    monkeypatch.setattr(source, "_connect", lambda _profile: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        source.execute_hook(
            [HookExecutionStatement("SELECT 'SECRET_FROM_HOOK_SQL'", 7.0)],
            PostgresProfile(type="postgres"),
            {"phase": "pre_extract"},
            {"app": "drt", "sync": "hook_safety", "run_id": "run123"},
        )
    assert "SECRET_FROM_HOOK_SQL" not in str(raised.value)


def _sync(sql: str) -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "hook_safety",
            "model": "SELECT 1 AS id",
            "destination": {"type": "rest_api", "url": "https://example.test"},
            "sync": {"hooks": {"pre_extract": [{"sql": sql}]}},
        }
    )


def test_run_sync_rejects_hooks_for_library_callers_before_extraction(tmp_path: Path) -> None:
    class Source:
        def extract(self, *_args: Any, **_kwargs: Any):
            raise AssertionError("library hook rejection must precede extraction")
            yield {}

    with pytest.raises(
        ValueError,
        match=r"^sync\.hooks are not supported through library yet \(ADR 0022 PR 4\)$",
    ):
        run_sync(
            _sync("SELECT 1"),
            Source(),  # type: ignore[arg-type]
            Destination(),
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
        )


def test_bigquery_source_hooks_reach_source_capability_before_extraction(tmp_path: Path) -> None:
    calls: list[str] = []

    class Source:
        def execute_hook(
            self, statements: Any, profile: Any, context: Any, query_tags: Any
        ) -> list[Any]:
            calls.append(context["phase"])
            return [HookStatementOutcome("pre_extract", 1, "success", 0.0)]

        def extract(self, *_args: Any, **_kwargs: Any):
            yield {"id": 1}

    result = run_sync(
        _sync("SELECT 1"),
        Source(),  # type: ignore[arg-type]
        Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        allow_hooks=True,
        hook_entry_point="test",
    )

    assert calls == ["pre_extract"]
    assert result.success == 1


def test_run_sync_rejects_full_refresh_with_source_hooks_before_state_change(
    tmp_path: Path,
) -> None:
    class Source:
        def extract(self, *_args: Any, **_kwargs: Any):
            raise AssertionError("full-refresh hook rejection must precede extraction")
            yield {}

    state = MagicMock()
    with pytest.raises(ValueError, match=r"--full-refresh is not allowed.*source hooks"):
        run_sync(
            _sync("SELECT 1"),
            Source(),  # type: ignore[arg-type]
            Destination(),
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            state_manager=state,
            full_refresh=True,
            allow_hooks=True,
        )

    state.get_last_sync.assert_not_called()


def test_run_sync_rejects_post_load_for_unsupported_destination_before_extraction(
    tmp_path: Path,
) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "post_load_not_ready",
            "model": "SELECT 1 AS id",
            "destination": {
                "type": "rest_api",
                "url": "https://example.test",
            },
            "sync": {"hooks": {"post_load": [{"sql": "SELECT 1"}]}},
        }
    )

    class Source:
        def extract(self, *_args: Any, **_kwargs: Any):
            raise AssertionError("unexecuted post_load hooks must precede extraction")
            yield {}

    with pytest.raises(ValueError, match=r"post_load is not supported for rest_api yet"):
        run_sync(
            sync,
            Source(),  # type: ignore[arg-type]
            Destination(),
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            allow_hooks=True,
        )


def test_run_sync_rejects_backfill_with_sync_hooks_before_state_or_extraction(
    tmp_path: Path,
) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "hooked_backfill",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.test"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "id",
                "backfill": {"window": 10, "start": 0},
            },
        }
    )
    # Simulate a plugin or in-memory mutation bypassing the config validator;
    # the engine must retain the same fail-closed boundary.
    sync.sync.hooks = SyncHooksConfig(pre_extract=[HookStatement(sql="SELECT 1")])

    class Source:
        def extract(self, *_args: Any, **_kwargs: Any):
            raise AssertionError("incompatible backfill/hooks must precede extraction")
            yield {}

    class Observer:
        def read_window_checkpoint(self, _sync_name: str) -> tuple[str | None, str | None]:
            raise AssertionError("incompatible backfill/hooks must precede checkpoint reads")

        def checkpoint_window(self, *_args: Any) -> str:
            raise AssertionError("incompatible backfill/hooks must precede checkpoint writes")

    state = MagicMock()
    with pytest.raises(ValueError, match=r"sync\.backfill cannot be combined with sync\.hooks"):
        run_sync(
            sync,
            Source(),  # type: ignore[arg-type]
            Destination(),
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            state_manager=state,
            observer=Observer(),  # type: ignore[arg-type]
            allow_hooks=True,
            allow_backfill_execution=True,
        )

    state.get_last_sync.assert_not_called()


class _OutcomeSource:
    def __init__(self, outcomes: object) -> None:
        self.outcomes = outcomes
        self.extracted = False

    def extract(self, *_args: Any, **_kwargs: Any):
        self.extracted = True
        raise AssertionError("invalid hook outcomes must precede extraction")
        yield {}

    def execute_hook(self, statements: Any, profile: Any, context: Any, query_tags: Any) -> object:
        return self.outcomes


@pytest.mark.parametrize(
    "outcomes",
    [
        [],
        [HookStatementOutcome("pre_extract", 1, "failed", 0.0)],
        [HookStatementOutcome("pre_extract", 1, "timeout", 0.0)],
        [HookStatementOutcome("pre_extract", 2, "success", 0.0)],
        [
            HookStatementOutcome("pre_extract", 1, "success", 0.0),
            HookStatementOutcome("pre_extract", 1, "success", 0.0),
        ],
        [{"phase": "pre_extract", "index": 1, "status": "success"}],
    ],
)
def test_engine_rejects_incomplete_or_non_success_hook_outcomes(
    tmp_path: Path, outcomes: object
) -> None:
    source = _OutcomeSource(outcomes)
    with pytest.raises(SqlHookExecutionError, match="hook_outcome_invalid") as raised:
        run_sync(
            _sync("SELECT 1"),
            source,  # type: ignore[arg-type]
            Destination(),
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            allow_hooks=True,
            hook_entry_point="test",
        )
    assert raised.value.outcome.error_code == "hook_outcome_invalid"
    assert source.extracted is False


def test_engine_sanitizes_plugin_hook_error_code_at_boundary(tmp_path: Path) -> None:
    class Source:
        def execute_hook(
            self, statements: Any, profile: Any, context: Any, query_tags: Any
        ) -> list[HookStatementOutcome]:
            raise SqlHookExecutionError(
                HookStatementOutcome(
                    "pre_extract", 1, "failed", 0.0, "SELECT secret FROM credentials"
                )
            )

        def extract(self, *_args: Any, **_kwargs: Any):
            raise AssertionError("hook error must precede extraction")
            yield {}

    with pytest.raises(SqlHookExecutionError) as raised:
        run_sync(
            _sync("SELECT 1"),
            Source(),  # type: ignore[arg-type]
            Destination(),
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            allow_hooks=True,
            hook_entry_point="test",
        )
    assert raised.value.outcome.error_code == "invalid_hook_error_code"
    assert "secret" not in str(raised.value).lower()


class RedactingFailureSource:
    def extract(self, query: str, config: Any, *, query_tags: Any = None):
        raise AssertionError("extraction must not start")
        yield {}

    def test_connection(self, config: Any) -> bool:
        return True

    def execute_hook(
        self,
        statements: list[HookExecutionStatement],
        profile: Any,
        context: Any,
        query_tags: Any,
    ) -> list[HookStatementOutcome]:
        raise RuntimeError("driver echoed SELECT secret_password FROM credentials")


def test_engine_redacts_driver_text_from_hook_failure(tmp_path: Path) -> None:
    with pytest.raises(SqlHookExecutionError) as raised:
        run_sync(
            _sync("SELECT 'credential-value'"),
            RedactingFailureSource(),  # type: ignore[arg-type]
            Destination(),
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            allow_hooks=True,
            hook_entry_point="test",
        )
    message = str(raised.value)
    assert "credential-value" not in message
    assert "secret_password" not in message
    assert "RuntimeError" in message


class TimeoutSource(RedactingFailureSource):
    def execute_hook(
        self,
        statements: list[HookExecutionStatement],
        profile: Any,
        context: Any,
        query_tags: Any,
    ) -> list[HookStatementOutcome]:
        raise SqlHookExecutionError(
            HookStatementOutcome("pre_extract", 1, "timeout", 0.01, "hook_timed_out")
        )


def test_timeout_failure_is_stable_and_precedes_extraction(tmp_path: Path) -> None:
    with pytest.raises(SqlHookExecutionError, match="do not blindly retry"):
        run_sync(
            _sync("SELECT pg_sleep(30)"),
            TimeoutSource(),  # type: ignore[arg-type]
            Destination(),
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
            allow_hooks=True,
            hook_entry_point="test",
        )


def test_hook_sql_without_tags_is_byte_for_byte_unchanged() -> None:
    sql = "SELECT 'SECRET_FROM_HOOK_SQL'"

    assert hook_sql(sql, "pre_extract", None) == sql


def test_safe_driver_code_uses_bounded_safe_fields_without_exception_text() -> None:
    class DriverError(Exception):
        pass

    sqlstate_error = DriverError("SELECT password FROM credentials")
    sqlstate_error.sqlstate = "42P01"
    errno_error = DriverError("SELECT secret")
    errno_error.errno = 123456789012345
    args_error = DriverError("SELECT token", 987)
    args_error.args = (987,)

    assert safe_driver_code(sqlstate_error) == "42P01"
    assert safe_driver_code(errno_error) == "123456789012"
    assert safe_driver_code(args_error) == "987"
    assert "password" not in safe_driver_code(sqlstate_error)


def test_safe_driver_code_discards_unsafe_driver_metadata() -> None:
    class DriverError(Exception):
        pass

    error = DriverError("SELECT password FROM credentials")
    error.sqlstate = "SELECT password FROM credentials"
    error.args = ("SELECT password FROM credentials",)

    assert safe_driver_code(error) is None


def test_execute_hook_statements_begins_commits_and_reports_success() -> None:
    events: list[str] = []
    connection = object()

    outcomes = execute_hook_statements(
        [HookExecutionStatement("SELECT 1", 7.0)],
        {"phase": "pre_extract"},
        {"app": "drt"},
        connect=lambda: connection,
        begin=lambda _conn: events.append("begin"),
        execute=lambda _conn, sql, timeout: events.append(f"execute:{sql}:{timeout}"),
        commit=lambda _conn: events.append("commit"),
        rollback=lambda _conn: events.append("rollback"),
        close=lambda _conn: events.append("close"),
        cancel=lambda _conn: None,
    )

    assert [outcome.status for outcome in outcomes] == ["success"]
    assert events == [
        "begin",
        "execute:/* drt app=drt hook_phase=pre_extract */\nSELECT 1:7.0",
        "commit",
        "close",
    ]


def test_execute_hook_statements_fails_closed_without_cancellation() -> None:
    calls: list[str] = []

    with pytest.raises(SqlHookExecutionError) as raised:
        execute_hook_statements(
            [HookExecutionStatement("SELECT 1", 7.0)],
            {"phase": "pre_extract"},
            None,
            connect=lambda: calls.append("connect"),
            execute=lambda *_args: calls.append("execute"),
        )

    assert raised.value.outcome.error_code == "timeout_unenforceable"
    assert calls == []


def test_execute_hook_statements_timeout_cancels_and_redacts_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timer_callbacks: list[Any] = []
    cancel_calls: list[object] = []

    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            timer_callbacks.append(callback)

        def start(self) -> None:
            timer_callbacks[-1]()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)

    def cancel(conn: object) -> None:
        cancel_calls.append(conn)
        raise RuntimeError("driver cancel failed")

    with pytest.raises(SqlHookExecutionError) as raised:
        execute_hook_statements(
            [HookExecutionStatement("SELECT secret_password", 0.1)],
            {"phase": "pre_extract"},
            None,
            connect=lambda: object(),
            execute=lambda *_args: None,
            cancel=cancel,
        )

    assert len(cancel_calls) == 1
    assert raised.value.outcome.status == "unknown"
    assert raised.value.outcome.error_code == "timeout_cancellation_failed"
    assert "timeout not enforceable; the statement may still be running" in str(raised.value)
    assert "secret_password" not in str(raised.value)


def test_execute_hook_statements_reports_unconfirmed_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)

    with pytest.raises(SqlHookExecutionError) as raised:
        execute_hook_statements(
            [HookExecutionStatement("SELECT secret_password", 0.1)],
            {"phase": "pre_extract"},
            None,
            connect=lambda: object(),
            execute=lambda *_args: None,
            cancel=lambda _conn: False,
        )

    assert raised.value.outcome.status == "unknown"
    assert raised.value.outcome.error_code == "timeout_cancellation_unconfirmed"
    assert "secret_password" not in str(raised.value)


def test_execute_hook_statements_stale_timer_cannot_cancel_later_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers: list[Any] = []
    cancel_calls: list[object] = []

    class DeferredTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback
            timers.append(self)

        def start(self) -> None:
            if len(timers) == 2:
                # The first timer was cancelled, but its callback was already
                # queued. It fires while the second statement is active.
                timers[0].callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", DeferredTimer)

    execute_calls: list[str] = []

    def execute(_conn: object, sql: str, _timeout: float) -> None:
        execute_calls.append(sql)

    def cancel(conn: object) -> None:
        cancel_calls.append(conn)

    execute_hook_statements(
        [HookExecutionStatement("SELECT 1", 1.0), HookExecutionStatement("SELECT 2", 1.0)],
        {"phase": "pre_extract"},
        None,
        connect=lambda: object(),
        execute=execute,
        cancel=cancel,
    )

    assert execute_calls == ["SELECT 1", "SELECT 2"]
    assert cancel_calls == []


@pytest.mark.parametrize("signal", [KeyboardInterrupt, SystemExit])
def test_execute_hook_statements_reraises_process_cancellation_and_closes(
    signal: type[BaseException],
) -> None:
    class Connection:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    connection = Connection()

    def execute(*_args: Any) -> None:
        raise signal()

    with pytest.raises(signal):
        execute_hook_statements(
            [HookExecutionStatement("SELECT 1", 1.0)],
            {"phase": "pre_extract"},
            None,
            connect=lambda: connection,
            execute=execute,
            close=lambda conn: conn.close(),
            cancel=lambda _conn: None,
        )
    assert connection.closed is True


@pytest.mark.parametrize("source_type", ["clickhouse", "snowflake"])
def test_sources_without_cancel_report_unenforceable_timeout(
    monkeypatch: pytest.MonkeyPatch,
    source_type: str,
) -> None:
    class Cursor:
        def __init__(self) -> None:
            self.calls: list[tuple[str, dict[str, Any]]] = []

        def execute(self, sql: str, **kwargs: Any) -> None:
            self.calls.append((sql, kwargs))

        def close(self) -> None:
            pass

    class Connection:
        def __init__(self, cursor: Cursor) -> None:
            self.cursor_value = cursor

        def cursor(self) -> Cursor:
            return self.cursor_value

        def commit(self) -> None:
            pass

        def rollback(self) -> None:
            pass

        def close(self) -> None:
            pass

    cursor = Cursor()
    connection = Connection(cursor)
    if source_type == "clickhouse":
        source: Any = ClickHouseSource()
        profile: Any = ClickHouseProfile(type="clickhouse")
        monkeypatch.setattr(source, "_connect", lambda _profile: _HookClient())
    else:
        source = SnowflakeSource()
        profile = SnowflakeProfile(type="snowflake", account="a", user="u")
        monkeypatch.setattr(source, "_connect", lambda _profile, **_kwargs: connection)

    with pytest.raises(SqlHookExecutionError) as raised:
        source.execute_hook(
            [HookExecutionStatement("SELECT 1", 7.0)],
            profile,
            {"phase": "pre_extract"},
            None,
        )

    assert raised.value.outcome.error_code == "timeout_unenforceable"
    assert cursor.calls == []


def test_execute_hook_statements_driver_failure_reports_only_safe_code() -> None:
    class DriverError(Exception):
        pgcode = "23505"

    connection = object()
    rolled_back: list[object] = []

    def execute(_conn: object, _sql: str, _timeout: float) -> None:
        raise DriverError("SELECT credential_value FROM secrets")

    with pytest.raises(SqlHookExecutionError) as raised:
        execute_hook_statements(
            [HookExecutionStatement("SELECT credential_value FROM secrets", 7.0)],
            {"phase": "post_load"},
            None,
            connect=lambda: connection,
            execute=execute,
            rollback=lambda conn: rolled_back.append(conn),
            cancel=lambda _conn: None,
        )

    assert raised.value.outcome.status == "failed"
    assert raised.value.outcome.error_code == "DriverError:23505"
    assert "credential_value" not in str(raised.value)
    assert rolled_back == [connection]


def test_execute_hook_statements_commit_failure_rolls_back_and_closes_safely() -> None:
    class CommitError(Exception):
        errno = 400

    class Connection:
        def __init__(self) -> None:
            self.rollback_count = 0
            self.close_count = 0

        def commit(self) -> None:
            raise CommitError("driver message with SELECT secret")

        def rollback(self) -> None:
            self.rollback_count += 1
            raise OSError("rollback failed")

        def close(self) -> None:
            self.close_count += 1
            raise OSError("close failed")

    connection = Connection()

    with pytest.raises(SqlHookExecutionError) as raised:
        execute_hook_statements(
            [HookExecutionStatement("SELECT 1", 7.0)],
            {"phase": "pre_extract"},
            None,
            connect=lambda: connection,
            execute=lambda *_args: None,
            commit=lambda _conn: connection.commit(),
            rollback=lambda _conn: connection.rollback(),
            close=lambda _conn: connection.close(),
            cancel=lambda _conn: None,
        )

    assert raised.value.outcome.status == "unknown"
    assert raised.value.outcome.error_code == "hook_rollback_failed:hook_delivery_unknown"
    assert connection.rollback_count == 1
    assert connection.close_count == 1
    assert "secret" not in str(raised.value)


def test_execute_hook_statements_rollback_failure_preserves_timeout_category(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    class Connection:
        def rollback(self) -> None:
            raise OSError("rollback failed for SELECT secret")

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)

    with pytest.raises(SqlHookExecutionError) as raised:
        execute_hook_statements(
            [HookExecutionStatement("SELECT secret", 0.1)],
            {"phase": "pre_extract"},
            None,
            connect=Connection,
            execute=lambda *_args: None,
            rollback=lambda conn: conn.rollback(),
            cancel=lambda _conn: None,
        )

    assert raised.value.outcome.status == "unknown"
    assert raised.value.outcome.error_code == "hook_rollback_failed:hook_timed_out"
    assert "secret" not in str(raised.value)


def test_dbapi_hook_executor_reports_connect_failure_without_driver_text() -> None:
    class ConnectError(Exception):
        errno = 111

    def connect() -> object:
        raise ConnectError("SELECT password FROM credentials")

    with pytest.raises(SqlHookExecutionError) as raised:
        dbapi_hook_executor(
            [HookExecutionStatement("SELECT 1", 7.0)],
            {"phase": "pre_extract"},
            None,
            connect=connect,
            cursor=lambda _conn: object(),
        )

    assert raised.value.outcome.error_code == "ConnectError:111"
    assert "password" not in str(raised.value)


def test_dbapi_hook_executor_closes_connection_when_cursor_creation_fails() -> None:
    class Connection:
        def __init__(self) -> None:
            self.closed = False

        def cursor(self) -> object:
            raise RuntimeError("cursor failed")

        def close(self) -> None:
            self.closed = True

    connection = Connection()
    with pytest.raises(SqlHookExecutionError):
        dbapi_hook_executor(
            [HookExecutionStatement("SELECT 1", 1.0)],
            {"phase": "pre_extract"},
            None,
            connect=lambda: connection,
            cursor=lambda conn: conn.cursor(),
        )
    assert connection.closed is True


@pytest.mark.parametrize("kind", ["databricks"])
def test_native_hook_sources_close_connection_when_cursor_creation_fails(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    class Connection:
        def __init__(self) -> None:
            self.closed = False

        def cursor(self) -> object:
            raise RuntimeError("cursor failed")

        def close(self) -> None:
            self.closed = True

    connection = Connection()
    if kind == "databricks":
        source: Any = DatabricksSource()
        profile: Any = DatabricksProfile(
            type="databricks", server_hostname="h", http_path="/sql", catalog="main"
        )
    else:
        source = SnowflakeSource()
        profile = SnowflakeProfile(type="snowflake", account="a", user="u")
    monkeypatch.setattr(source, "_connect", lambda _profile, **_kwargs: connection)

    with pytest.raises(SqlHookExecutionError):
        source.execute_hook(
            [HookExecutionStatement("SELECT 1", 1.0)],
            profile,
            {"phase": "pre_extract"},
            None,
        )
    assert connection.closed is True


@pytest.mark.parametrize("kind", ["databricks"])
def test_native_hook_sources_close_connection_when_cursor_close_fails(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    class Cursor:
        def execute(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def close(self) -> None:
            raise RuntimeError("cursor close failed")

        def cancel(self) -> None:
            pass

    class Connection:
        def __init__(self) -> None:
            self.closed = False
            self.cursor_value = Cursor()

        def cursor(self) -> Cursor:
            return self.cursor_value

        def close(self) -> None:
            self.closed = True

        def commit(self) -> None:
            pass

        def rollback(self) -> None:
            pass

    connection = Connection()
    if kind == "databricks":
        source: Any = DatabricksSource()
        profile: Any = DatabricksProfile(
            type="databricks", server_hostname="h", http_path="/sql", catalog="main"
        )
    else:
        source = SnowflakeSource()
        profile = SnowflakeProfile(type="snowflake", account="a", user="u")
    monkeypatch.setattr(source, "_connect", lambda _profile, **_kwargs: connection)

    source.execute_hook(
        [HookExecutionStatement("SELECT 1", 1.0)],
        profile,
        {"phase": "pre_extract"},
        None,
    )
    assert connection.closed is True


def test_sql_hook_execution_error_replaces_unsafe_error_code() -> None:
    error = SqlHookExecutionError(
        HookStatementOutcome("pre_extract", 1, "failed", 0.0, "SELECT secret FROM table")
    )
    assert error.outcome.error_code == "invalid_hook_error_code"
    assert "secret" not in str(error)


def test_engine_hook_result_rejects_driver_text_and_keeps_only_safe_outcome() -> None:
    from drt.engine.sync import _run_pre_extract_hook

    class DriverFailure:
        def execute_hook(
            self,
            statements: Any,
            profile: Any,
            context: Any,
            query_tags: Any,
        ) -> list[HookStatementOutcome]:
            raise RuntimeError("driver echoed SELECT 'TEMPLATE_SECRET'")

    result = SyncResult(run_id="run", sync_run_id="sync-run")
    with pytest.raises(SqlHookExecutionError) as raised:
        _run_pre_extract_hook(
            sync=_sync("SELECT 'TEMPLATE_SECRET'"),
            source=DriverFailure(),
            profile=SQLiteProfile(type="sqlite", database=":memory:"),
            query_tags=None,
            project_vars=None,
            dry_run=False,
            exact=False,
            skipped=False,
            result=result,
            observer=MagicMock(),
        )

    assert "TEMPLATE_SECRET" not in str(raised.value)
    assert result.hook_outcomes == [
        {
            "phase": "pre_extract",
            "index": 1,
            "status": "failed",
            "duration_seconds": 0.0,
            "error_code": "RuntimeError",
        }
    ]


def test_dbapi_hook_executor_configures_timeout_and_uses_custom_executor() -> None:
    calls: list[tuple[str, Any]] = []

    class Cursor:
        def close(self) -> None:
            calls.append(("cursor.close", None))

    class Connection:
        def close(self) -> None:
            calls.append(("connection.close", None))

    connection = Connection()
    cursor = Cursor()
    outcomes = dbapi_hook_executor(
        [HookExecutionStatement("SELECT 1", 3.5)],
        {"phase": "pre_extract"},
        {"sync": "demo"},
        connect=lambda: connection,
        cursor=lambda _conn: cursor,
        configure_timeout=lambda _conn, _cursor, timeout: calls.append(("timeout", timeout)),
        execute=lambda _conn, _cursor, sql, timeout: calls.append((sql, timeout)),
        autocommit=True,
        cancel=lambda _conn: None,
    )

    assert outcomes[0].status == "success"
    assert calls == [
        ("timeout", 3.5),
        ("/* drt sync=demo hook_phase=pre_extract */\nSELECT 1", 3.5),
        ("cursor.close", None),
        ("connection.close", None),
    ]


@pytest.mark.parametrize("explicit_cancel", [False, True])
def test_dbapi_hook_executor_cancellation_uses_explicit_or_connection_cancel(
    monkeypatch: pytest.MonkeyPatch, explicit_cancel: bool
) -> None:
    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self._callback = callback

        def start(self) -> None:
            self._callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)
    calls: list[str] = []

    class Cursor:
        def close(self) -> None:
            pass

    class Connection:
        def cancel(self) -> None:
            calls.append("connection")

        def close(self) -> None:
            pass

    kwargs: dict[str, Any] = {}
    if explicit_cancel:
        kwargs["cancel"] = lambda _conn: calls.append("explicit")

    with pytest.raises(SqlHookExecutionError) as raised:
        dbapi_hook_executor(
            [HookExecutionStatement("SELECT 1", 0.1)],
            {"phase": "pre_extract"},
            None,
            connect=lambda: Connection(),
            cursor=lambda _conn: Cursor(),
            autocommit=True,
            **kwargs,
        )

    assert raised.value.outcome.status == "timeout"
    assert calls == (["explicit"] if explicit_cancel else ["connection"])


def test_mysql_hook_timeout_kills_query_over_a_second_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Cursor:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def execute(self, sql: str, *_args: Any) -> None:
            self.calls.append(sql)

        def close(self) -> None:
            self.calls.append("close")

    class Connection:
        def __init__(self, connection_id: int | None = None) -> None:
            self.cursor_value = Cursor()
            self.connection_id = connection_id
            self.closed = False

        def cursor(self) -> Cursor:
            return self.cursor_value

        def thread_id(self) -> int:
            assert self.connection_id is not None
            return self.connection_id

        def close(self) -> None:
            self.closed = True

        def rollback(self) -> None:
            pass

    primary = Connection(123)
    killer = Connection()
    source = MySQLSource()
    connections = iter([primary, killer])
    connect_calls: list[dict[str, Any]] = []

    def connect(_profile: Any, **kwargs: Any) -> Connection:
        connect_calls.append(kwargs)
        return next(connections)

    monkeypatch.setattr(source, "_connect", connect)

    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)
    with pytest.raises(SqlHookExecutionError) as raised:
        source.execute_hook(
            [HookExecutionStatement("CALL long_running_proc()", 1.0)],
            MySQLProfile(type="mysql"),
            {"phase": "pre_extract"},
            None,
        )

    assert raised.value.outcome.status == "timeout"
    assert killer.cursor_value.calls[0] == "KILL QUERY 123"
    assert primary.closed is True
    assert killer.closed is True
    assert connect_calls == [
        {},
        {"connect_timeout": 5.0, "read_timeout": 5.0, "write_timeout": 5.0},
    ]


@pytest.mark.parametrize("killer_failure", ["connect", "query"])
def test_mysql_hook_timeout_reports_failed_cancellation_and_closes_primary(
    monkeypatch: pytest.MonkeyPatch, killer_failure: str
) -> None:
    class Cursor:
        def __init__(self, *, deny_kill: bool = False) -> None:
            self.deny_kill = deny_kill

        def execute(self, sql: str, *_args: Any) -> None:
            if self.deny_kill and sql.startswith("KILL QUERY"):
                raise PermissionError("KILL denied")

        def close(self) -> None:
            pass

    class Connection:
        def __init__(self, connection_id: int | None = None, *, deny_kill: bool = False) -> None:
            self.connection_id = connection_id
            self.cursor_value = Cursor(deny_kill=deny_kill)
            self.closed = False

        def cursor(self) -> Cursor:
            return self.cursor_value

        def thread_id(self) -> int:
            assert self.connection_id is not None
            return self.connection_id

        def close(self) -> None:
            self.closed = True

        def rollback(self) -> None:
            pass

    primary = Connection(456)
    killer = Connection(deny_kill=killer_failure == "query")
    source = MySQLSource()
    connections = iter([primary] if killer_failure == "connect" else [primary, killer])
    monkeypatch.setattr(source, "_connect", lambda _profile, **_kwargs: next(connections))

    class ImmediateTimer:
        def __init__(self, _seconds: float, callback: Any) -> None:
            self.callback = callback

        def start(self) -> None:
            self.callback()

        def cancel(self) -> None:
            pass

    monkeypatch.setattr("drt.sources.hooks.threading.Timer", ImmediateTimer)
    with pytest.raises(SqlHookExecutionError) as raised:
        source.execute_hook(
            [HookExecutionStatement("CALL long_running_proc()", 1.0)],
            MySQLProfile(type="mysql"),
            {"phase": "pre_extract"},
            None,
        )

    assert raised.value.outcome.status == "unknown"
    assert raised.value.outcome.error_code == "timeout_cancellation_failed"
    assert "timeout not enforceable; the statement may still be running" in str(raised.value)
    assert primary.closed is True
    if killer_failure == "query":
        assert killer.closed is True


def test_capability_guards_reject_async_uninspectable_and_malformed_hooks() -> None:
    class AsyncSource:
        async def execute_hook(self, statements, profile, context, query_tags):
            return []

    class TooShortSource:
        def execute_hook(self, statements, profile, context):
            return []

    class WrongSource:
        def execute_hook(self, wrong, profile, context, query_tags):
            return []

    class KeywordOnlySource:
        def execute_hook(self, statements, profile, context, *, query_tags):
            return []

    class Uninspectable:
        __signature__ = object()

        def __call__(self, *args: Any) -> list[Any]:
            return []

    class UninspectableSource:
        execute_hook = Uninspectable()

    assert not is_sql_hook_capable(object())
    assert not is_sql_hook_capable(AsyncSource())
    assert not is_sql_hook_capable(TooShortSource())
    assert not is_sql_hook_capable(WrongSource())
    assert not is_sql_hook_capable(KeywordOnlySource())
    assert not is_sql_hook_capable(UninspectableSource())

    class OptionalArgumentSource:
        def execute_hook(self, statements, profile, context, query_tags, *, timeout: float = 1.0):
            return []

    assert is_sql_hook_capable(OptionalArgumentSource())


def test_window_capability_guard_rejects_uninspectable_and_bad_parameters() -> None:
    class Uninspectable:
        __signature__ = object()

        def __call__(self, *args: Any) -> Any:
            yield from ()

    class UninspectableSource:
        extract_window = Uninspectable()

    class WrongNameSource:
        def extract_window(self, query, profile, lower, high):
            yield {}

    class DefaultSource:
        def extract_window(self, query, profile, low, high=1):
            yield {}

    class KeywordOnlySource:
        def extract_window(self, query, profile, low, *, high):
            yield {}

    assert isinstance(UninspectableSource(), WindowedIncrementalSource)
    assert not is_window_capable(UninspectableSource())
    assert not is_window_capable(WrongNameSource())
    assert not is_window_capable(DefaultSource())
    assert not is_window_capable(KeywordOnlySource())


def test_engine_pre_extract_hook_records_skipped_outcomes_without_execution() -> None:
    from drt.engine.observer import NullObserver
    from drt.engine.sync import _run_pre_extract_hook

    class Source:
        def execute_hook(self, *args: Any) -> list[HookStatementOutcome]:
            raise AssertionError("skipped hooks must not execute")

    result = SyncResult()
    _run_pre_extract_hook(
        sync=_sync("SELECT 1"),
        source=Source(),  # type: ignore[arg-type]
        profile=SQLiteProfile(type="sqlite", database=":memory:"),
        query_tags=None,
        project_vars=None,
        dry_run=True,
        exact=False,
        skipped=False,
        result=result,
        observer=NullObserver(),
    )

    assert result.hook_outcomes == [
        {
            "phase": "pre_extract",
            "index": 1,
            "status": "skipped",
            "duration_seconds": 0.0,
        }
    ]


def test_engine_pre_extract_hook_reports_unsupported_source_diagnostic() -> None:
    from drt.engine.observer import NullObserver
    from drt.engine.sync import _run_pre_extract_hook

    result = SyncResult()
    with pytest.raises(SqlHookExecutionError) as raised:
        _run_pre_extract_hook(
            sync=_sync("SELECT 1"),
            source=object(),  # type: ignore[arg-type]
            profile=SQLiteProfile(type="sqlite", database=":memory:"),
            query_tags=None,
            project_vars=None,
            dry_run=False,
            exact=False,
            skipped=False,
            result=result,
            observer=NullObserver(),
        )

    assert raised.value.outcome.error_code == "unsupported_source_capability"
    assert result.hook_outcomes == [
        {
            "phase": "pre_extract",
            "index": 1,
            "status": "failed",
            "duration_seconds": 0.0,
            "error_code": "unsupported_source_capability",
        }
    ]


def test_engine_pre_extract_hook_redacts_render_diagnostic_and_notifies_observer() -> None:
    from drt.engine.sync import _run_pre_extract_hook

    class RenderSource(RedactingFailureSource):
        def __init__(self) -> None:
            self.called = False

        def execute_hook(
            self,
            statements: list[HookExecutionStatement],
            profile: Any,
            context: Any,
            query_tags: Any,
        ) -> list[HookStatementOutcome]:
            self.called = True
            return []

    source = RenderSource()
    observer = MagicMock()
    observer.on_hook_outcome.side_effect = RuntimeError("observer implementation failed")
    result = SyncResult(run_id="run", sync_run_id="sync-run")

    with pytest.raises(SqlHookExecutionError) as raised:
        _run_pre_extract_hook(
            sync=_sync("SELECT {{ var('missing_secret') }}"),
            source=source,
            profile=SQLiteProfile(type="sqlite", database=":memory:"),
            query_tags=None,
            project_vars={},
            dry_run=False,
            exact=False,
            skipped=False,
            result=result,
            observer=observer,
        )

    assert source.called is False
    assert raised.value.outcome.error_code == "render:ValueError"
    assert "missing_secret" not in str(raised.value)
    assert result.hook_outcomes == [
        {
            "phase": "pre_extract",
            "index": 1,
            "status": "failed",
            "duration_seconds": 0.0,
            "error_code": "render:ValueError",
        }
    ]
    assert observer.on_warning.call_args.args == (
        "hook_safety",
        "Hook observer failure: RuntimeError.",
    )


@pytest.mark.parametrize(
    ("attribute", "code", "expected"),
    [("pgcode", "57014", True), ("sqlstate", "57014", True), ("pgcode", "42601", False)],
)
def test_redshift_statement_timeout_is_recognised_by_sqlstate(
    attribute: str, code: str, expected: bool
) -> None:
    from drt.sources.redshift import _is_redshift_statement_timeout

    error = RuntimeError("driver error")
    setattr(error, attribute, code)

    assert _is_redshift_statement_timeout(error) is expected


def test_dbapi_hooks_accept_a_driver_that_can_only_cancel_on_the_cursor() -> None:
    conn = MagicMock(spec=["cursor", "commit", "rollback", "close"])

    outcomes = dbapi_hook_executor(
        [HookExecutionStatement("SELECT 1", 5.0)],
        {"phase": "pre_extract"},
        None,
        connect=lambda: conn,
        cursor=lambda connection: connection.cursor(),
    )

    assert [outcome.status for outcome in outcomes] == ["success"]
    conn.close.assert_called_once()


def test_dbapi_hook_timeout_cancels_through_the_cursor_when_that_is_all_there_is() -> None:
    conn = MagicMock(spec=["cursor", "commit", "rollback", "close"])
    cursor = conn.cursor.return_value
    cancelled = threading.Event()
    cursor.cancel.side_effect = cancelled.set
    cursor.execute.side_effect = lambda *_: cancelled.wait(5)

    with pytest.raises(SqlHookExecutionError) as raised:
        dbapi_hook_executor(
            [HookExecutionStatement("SELECT 1", 0.05)],
            {"phase": "pre_extract"},
            None,
            connect=lambda: conn,
            cursor=lambda connection: connection.cursor(),
        )

    assert raised.value.outcome.status == "timeout"
    cursor.cancel.assert_called_once()
