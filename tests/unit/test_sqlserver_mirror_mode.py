"""Unit coverage for SQL Server's staged mirror finalization (#1461)."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pydantic import ValidationError

from drt.config.models import SQLServerDestinationConfig, SyncConfig, SyncOptions
from drt.config.sync_options import GuardsConfig
from drt.destinations.sqlserver import SQLServerDestination
from drt.engine.guards import GuardTripped


def _config(**overrides: Any) -> SQLServerDestinationConfig:
    values: dict[str, Any] = {
        "type": "sqlserver",
        "host": "localhost",
        "database": "testdb",
        "user": "sa",
        "password": "secret",
        "table": "dbo.scores",
        "upsert_key": ["id"],
        "introspect_schema": False,
    }
    values.update(overrides)
    return SQLServerDestinationConfig(**values)


def _connection() -> MagicMock:
    conn = MagicMock()
    conn.cursor.return_value = MagicMock()
    return conn


class _FakeSqlServerError(Exception):
    """Small pymssql-shaped error used by the stateful fake driver."""


class _FakeSqlServerCursor:
    def __init__(self, connection: _FakeSqlServerConnection) -> None:
        self._connection = connection
        self._fetchone: tuple[Any, ...] | None = None
        self._fetchall: list[tuple[Any, ...]] = []
        self.rowcount = -1

    def execute(self, statement: str, params: tuple[Any, ...] | None = None) -> None:
        params = params or ()
        if statement.startswith("SELECT CASE WHEN COL_LENGTH"):
            self._fetchone = (1,)
            return
        if statement.startswith("SELECT c.name, ty.name, c.is_identity"):
            self._fetchall = [("id", "int", 0, 0, 0), ("name", "nvarchar", 0, 0, 0)]
            return
        if statement.startswith("SELECT column_name, COLLATION_NAME"):
            self._fetchall = [("id", None)]
            return
        if statement.startswith("UPDATE [dbo].[scores]"):
            key = int(params[-1])
            self.rowcount = 1 if key in self._connection.rows else 0
            if self.rowcount:
                self._connection.rows[key] = (key, str(params[0]))
            return
        if statement.startswith("INSERT INTO [dbo].[scores]"):
            if len(str(params[1])) > 3:
                raise _FakeSqlServerError(2628, "String or binary data would be truncated")
            key = int(params[0])
            self._connection.rows[key] = (key, str(params[1]))
            self.rowcount = 1
            return
        if statement.startswith("SELECT TOP (0)"):
            self._connection.stage = set()
            return
        if statement.startswith("SELECT COUNT(*) FROM [dbo].[scores]"):
            self._fetchone = (len(self._connection.rows),)
            return
        if statement.startswith("DELETE target FROM [dbo].[scores]"):
            self._connection.rollback_rows = dict(self._connection.rows)
            source_keys = self._connection.stage or set()
            stale = set(self._connection.rows) - source_keys
            for key in stale:
                del self._connection.rows[key]
            self.rowcount = len(stale)
            return
        if statement.startswith("DROP TABLE IF EXISTS [dbo].[scores__drt_mirror_keys_"):
            self._connection.stage = None
            return
        raise AssertionError(f"fake driver received unexpected SQL: {statement}")

    def executemany(self, statement: str, values: list[tuple[Any, ...]]) -> None:
        assert statement.startswith("INSERT INTO [dbo].[scores__drt_mirror_keys_")
        assert self._connection.stage is not None
        self._connection.stage.update(int(row[0]) for row in values)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._fetchone

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._fetchall

    def close(self) -> None:
        pass


class _FakeSqlServerConnection:
    def __init__(self, rows: dict[int, tuple[int, str]]) -> None:
        self.rows = rows
        self.stage: set[int] | None = None
        self.rollback_rows: dict[int, tuple[int, str]] | None = None
        self.rollback_calls = 0

    def cursor(self) -> _FakeSqlServerCursor:
        return _FakeSqlServerCursor(self)

    def commit(self) -> None:
        self.rollback_rows = None

    def rollback(self) -> None:
        self.rollback_calls += 1
        if self.rollback_rows is not None:
            self.rows = self.rollback_rows
            self.rollback_rows = None

    def close(self) -> None:
        pass


class _FakeSqlServerDriver:
    def __init__(self, rows: dict[int, tuple[int, str]]) -> None:
        self.connection = _FakeSqlServerConnection(rows)

    def connect(self, config: SQLServerDestinationConfig) -> _FakeSqlServerConnection:
        del config
        return self.connection


def test_mirror_stages_keys_in_parameter_bounded_chunks() -> None:
    destination = SQLServerDestination()
    conn = _connection()
    cur = conn.cursor.return_value
    config = _config()
    records = [{"id": index} for index in range(2001)]

    destination._stage_mirror_source_keys(cur, records, config, None)

    assert cur.execute.call_args.args[0].startswith("SELECT TOP (0) [id] INTO")
    assert cur.executemany.call_count == 2
    assert len(cur.executemany.call_args_list[0].args[1]) == 2000
    assert len(cur.executemany.call_args_list[1].args[1]) == 1
    assert destination._mirror_stage_table is not None
    assert "__drt_mirror_keys_" in destination._mirror_stage_table


def test_finalize_mirror_deletes_against_stage_and_cleans_it_up() -> None:
    destination = SQLServerDestination()
    destination._mirror_stage_table = "dbo.scores__drt_mirror_keys_run"
    config = _config()
    options = SyncOptions(mode="mirror")
    conn = _connection()

    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        result = destination.finalize_sync(config, options)

    assert result is not None
    assert result.failed == 0
    statements = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
    assert any("NOT EXISTS" in statement for statement in statements)
    assert any("DROP TABLE IF EXISTS" in statement for statement in statements)
    assert all("VALUES" not in statement for statement in statements if "DELETE" in statement)
    conn.commit.assert_called_once()
    assert destination._mirror_stage_table is None


def test_finalize_mirror_skips_empty_source_without_connecting() -> None:
    destination = SQLServerDestination()

    with patch.object(SQLServerDestination, "_connect") as connect:
        assert destination.finalize_sync(_config(), SyncOptions(mode="mirror")) is None

    connect.assert_not_called()


def test_aborted_mirror_cleans_stage_without_deleting_target() -> None:
    destination = SQLServerDestination()
    destination._mirror_stage_table = "dbo.scores__drt_mirror_keys_run"
    destination._mirror_aborted = True
    conn = _connection()

    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        assert destination.finalize_sync(_config(), SyncOptions(mode="mirror")) is None

    statements = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
    assert statements == ["DROP TABLE IF EXISTS [dbo].[scores__drt_mirror_keys_run]"]
    conn.commit.assert_called_once()


@pytest.mark.parametrize(
    "options",
    [
        {"mirror": {"strategy": "tracked"}},
        {"mirror": {"strategy": "diff"}, "incremental_strategy": "diff"},
        {"mirror": {"scope": ["tenant_id"]}},
        {"incremental_strategy": "diff"},
        {"write_policy": "fill_empty"},
    ],
)
def test_unsupported_mirror_combinations_are_rejected_at_config_validation(
    options: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError, match="SQL Server.*mirror"):
        SyncConfig(
            name="sqlserver_mirror",
            model="SELECT 1",
            destination=_config(),
            sync=SyncOptions(mode="mirror", **options),
        )


def test_mirror_requires_a_destination_key_at_config_validation() -> None:
    with pytest.raises(ValidationError, match="requires destination.upsert_key"):
        SyncConfig(
            name="sqlserver_mirror",
            model="SELECT 1",
            destination=_config(upsert_key=None),
            sync=SyncOptions(mode="mirror"),
        )


def test_mirror_load_and_finalize_use_the_staged_driver_path() -> None:
    destination = SQLServerDestination()
    config = _config()
    options = SyncOptions(mode="mirror")
    driver = _FakeSqlServerDriver({99: (99, "old")})

    with patch.object(destination, "_connect", side_effect=driver.connect):
        result = destination.load(
            [{"id": 1, "name": "one"}, {"id": 2, "name": "two"}], config, options
        )
        finalized = destination.finalize_sync(config, options)

    assert result.success == 2
    assert finalized is not None
    assert set(driver.connection.rows) == {1, 2}
    assert driver.connection.stage is None


def test_successful_skip_mirror_load_stages_keys_before_commit() -> None:
    destination = SQLServerDestination()
    config = _config()
    options = SyncOptions(mode="mirror", on_error="skip")
    driver = _FakeSqlServerDriver({99: (99, "old")})

    with patch.object(destination, "_connect", side_effect=driver.connect):
        result = destination.load([{"id": 1, "name": "one"}], config, options)
        finalized = destination.finalize_sync(config, options)

    assert result.success == 1
    assert finalized is not None
    assert set(driver.connection.rows) == {1}
    assert driver.connection.stage is None


def test_partial_mirror_load_marks_the_run_aborted_and_preserves_rows() -> None:
    destination = SQLServerDestination()
    config = _config()
    options = SyncOptions(mode="mirror", on_error="skip")
    driver = _FakeSqlServerDriver({99: (99, "old")})

    with patch.object(destination, "_connect", side_effect=driver.connect):
        result = destination.load(
            [{"id": 1, "name": "one"}, {"id": 2, "name": "too long"}], config, options
        )
        finalized = destination.finalize_sync(config, options)

    assert (result.success, result.failed) == (1, 1)
    assert finalized is None
    assert set(driver.connection.rows) == {1, 99}
    assert driver.connection.stage is None


def test_failed_mirror_load_marks_the_non_skip_path_aborted() -> None:
    destination = SQLServerDestination()
    config = _config()
    options = SyncOptions(mode="mirror")
    driver = _FakeSqlServerDriver({99: (99, "old")})

    with patch.object(destination, "_connect", side_effect=driver.connect):
        result = destination.load(
            [{"id": 1, "name": "one"}, {"id": 2, "name": "too long"}], config, options
        )
        finalized = destination.finalize_sync(config, options)

    assert (result.success, result.failed) == (0, 2)
    assert finalized is None


def test_mirror_delete_guard_rolls_back_the_fake_driver_transaction() -> None:
    destination = SQLServerDestination()
    config = _config()
    options = SyncOptions(mode="mirror", guards=GuardsConfig(max_deletes=0))
    driver = _FakeSqlServerDriver({1: (1, "one"), 99: (99, "old")})

    with patch.object(destination, "_connect", side_effect=driver.connect):
        destination.load([{"id": 1, "name": "one"}], config, options)
        with pytest.raises(GuardTripped, match="delete"):
            destination.finalize_sync(config, options)

    assert set(driver.connection.rows) == {1, 99}
    assert driver.connection.rollback_calls >= 1
    assert driver.connection.stage is None


def test_abort_mirror_cleans_a_staged_table_with_the_fake_driver() -> None:
    destination = SQLServerDestination()
    destination._mirror_stage_table = "dbo.scores__drt_mirror_keys_run"
    config = _config()
    driver = _FakeSqlServerDriver({1: (1, "one")})

    with patch.object(destination, "_connect", side_effect=driver.connect):
        destination.abort_mirror(config, SyncOptions(mode="mirror"))

    assert destination._mirror_stage_table is None
    assert driver.connection.stage is None
