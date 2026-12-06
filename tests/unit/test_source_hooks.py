from __future__ import annotations

from pathlib import Path
from typing import Any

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
from drt.config.models import SyncConfig
from drt.destinations.base import SyncResult
from drt.engine.sync import run_sync
from drt.sources.base import (
    HookExecutionStatement,
    HookStatementOutcome,
    SqlHookExecutionError,
    is_sql_hook_capable,
)
from drt.sources.bigquery import BigQuerySource
from drt.sources.clickhouse import ClickHouseSource
from drt.sources.databricks import DatabricksSource
from drt.sources.duckdb import DuckDBSource
from drt.sources.mysql import MySQLSource
from drt.sources.postgres import PostgresSource
from drt.sources.redshift import RedshiftSource
from drt.sources.snowflake import SnowflakeSource
from drt.sources.sqlite import SQLiteSource
from drt.sources.sqlserver import SQLServerSource


class Destination:
    def load(self, records: list[dict[str, Any]], config: Any, sync_options: Any) -> SyncResult:
        return SyncResult(success=len(records))


@pytest.mark.parametrize(
    "source",
    [
        BigQuerySource(),
        ClickHouseSource(),
        DatabricksSource(),
        DuckDBSource(),
        MySQLSource(),
        PostgresSource(),
        RedshiftSource(),
        SnowflakeSource(),
        SQLiteSource(),
        SQLServerSource(),
    ],
)
def test_all_adr_0022_sql_sources_expose_additive_capability(source: Any) -> None:
    assert is_sql_hook_capable(source)


class _HookCursor:
    def __init__(self, *, fail: bool = False) -> None:
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.fail = fail

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> None:
        self.calls.append((sql, args, kwargs))
        if self.fail:
            raise RuntimeError("driver echoed SECRET_FROM_HOOK_SQL")

    def cancel(self) -> None: ...

    def close(self) -> None: ...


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

    def close(self) -> None: ...


class _HookClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def command(self, sql: str, *, settings: dict[str, Any]) -> None:
        self.calls.append((sql, settings))

    def close(self) -> None: ...


class _HookJob:
    def result(self, *, timeout: float) -> None:
        assert timeout == 7.0

    def cancel(self) -> None: ...


class _HookBigQueryClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def query(self, sql: str, *, job_config: Any) -> _HookJob:
        self.calls.append((sql, job_config))
        return _HookJob()

    def close(self) -> None: ...


@pytest.mark.parametrize(
    "kind",
    [
        "bigquery",
        "clickhouse",
        "databricks",
        "mysql",
        "postgres",
        "redshift",
        "snowflake",
        "sqlserver",
    ],
)
def test_eight_remote_sources_apply_tags_and_statement_timeout(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    tags = {"app": "drt", "sync": "hook_safety", "run_id": "run123"}
    statement = HookExecutionStatement("SELECT 'SECRET_FROM_HOOK_SQL'", 7.0)
    source: Any
    profile: Any
    cursor = _HookCursor()
    connection = _HookConnection(cursor)
    native_tag_calls: list[dict[str, Any]] = []

    if kind == "bigquery":
        source = BigQuerySource()
        profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
        client = _HookBigQueryClient()
        monkeypatch.setattr(source, "_build_client", lambda _profile: client)
        monkeypatch.setattr(source, "_job_config", lambda value: value)
    elif kind == "clickhouse":
        source = ClickHouseSource()
        profile = ClickHouseProfile(type="clickhouse")
        client = _HookClient()
        monkeypatch.setattr(source, "_connect", lambda _profile: client)
    elif kind == "databricks":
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
    elif kind == "snowflake":
        source = SnowflakeSource()
        profile = SnowflakeProfile(type="snowflake", account="a", user="u")
        connection.cursor = lambda: cursor  # type: ignore[method-assign]
        monkeypatch.setattr(
            source,
            "_connect",
            lambda _profile, **kwargs: native_tag_calls.append(kwargs) or connection,
        )
    else:
        source = SQLServerSource()
        profile = SQLServerProfile(type="sqlserver")
        monkeypatch.setattr(source, "_connect", lambda _profile: connection)

    outcomes = source.execute_hook([statement], profile, {"phase": "pre_extract"}, tags)
    assert outcomes[0].status == "success"
    if kind == "bigquery":
        assert client.calls[0][0].startswith(
            "/* drt app=drt sync=hook_safety run_id=run123 hook_phase=pre_extract */"
        )
    elif kind == "clickhouse":
        sql, settings = client.calls[0]
        assert "hook_phase=pre_extract" in sql
        assert settings["max_execution_time"] == 7
        assert "hook_phase=pre_extract" in settings["log_comment"]
    else:
        assert "hook_phase=pre_extract" in cursor.calls[-1][0]
        if kind == "sqlserver":
            assert connection.timeout == 7.0
        elif kind in {"databricks", "snowflake"}:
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
    with pytest.raises(SqlHookExecutionError, match="hook_timed_out"):
        run_sync(
            _sync("SELECT pg_sleep(30)"),
            TimeoutSource(),  # type: ignore[arg-type]
            Destination(),
            SQLiteProfile(type="sqlite", database=":memory:"),
            tmp_path,
        )
