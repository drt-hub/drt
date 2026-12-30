"""Unit tests for the SQL Server destination using DB-API-shaped mocks."""

from __future__ import annotations

import hashlib
import os
import re
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Literal, cast
from unittest.mock import MagicMock, patch

import pytest
from pydantic import ValidationError

from drt.config.credentials import BigQueryProfile
from drt.config.models import SQLServerDestinationConfig, SyncConfig, SyncOptions
from drt.config.profiles import ProfileConfigLike
from drt.config.sync_options import MirrorConfig
from drt.destinations.base import ModeCapable, QueryableDestination, SyncResult
from drt.destinations.retry import DeliveryUnknownError
from drt.destinations.sql_utils import bracket_quote_ident
from drt.destinations.sqlserver import (
    SQLServerBatchError,
    SQLServerDestination,
    _serialize_value,
    _split_table,
)
from drt.engine.guards import GuardTripped
from drt.engine.observer import StatePersistingObserver
from drt.engine.sync import run_sync
from drt.state.manager import StateManager, SyncState


class DataError(Exception):
    """pymssql-shaped data error for classification tests."""


class DatabaseError(Exception):
    """pymssql-shaped SQL error for classification tests."""


class OperationalError(Exception):
    """pymssql-shaped connection error for classification tests."""


class InterfaceError(Exception):
    """pymssql-shaped broken-connection error for classification tests."""


class MSSQLDriverException(Exception):
    """pymssql._mssql-shaped driver error for classification tests."""


def _config(**overrides: Any) -> SQLServerDestinationConfig:
    values: dict[str, Any] = {
        "type": "sqlserver",
        "host": "localhost",
        "database": "app",
        "user": "drt",
        "password": "secret",
        "table": "dbo.users",
        "introspect_schema": False,
    }
    values.update(overrides)
    return SQLServerDestinationConfig(**values)


_REAL_ACQUIRE_SWAP_LOCK = SQLServerDestination._acquire_swap_lock


@pytest.fixture(autouse=True)
def _no_swap_lock_session(monkeypatch: pytest.MonkeyPatch) -> None:
    """The lock opens its own session; the lock tests below exercise it."""
    monkeypatch.setattr(SQLServerDestination, "_acquire_swap_lock", lambda self, config: None)


@pytest.mark.parametrize("result", [0, -1])
def test_replace_swap_lock_refuses_a_second_run_and_is_released(result: int) -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchone.return_value = (result,)

    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        if result < 0:
            with pytest.raises(ValueError, match="already running"):
                _REAL_ACQUIRE_SWAP_LOCK(destination, _config())
        else:
            _REAL_ACQUIRE_SWAP_LOCK(destination, _config())
            conn.close.assert_not_called()
            destination._reset_swap_state()

    assert "sp_getapplock" in cur.execute.call_args.args[0]
    conn.close.assert_called_once()


def test_replace_swap_lock_uses_the_resolved_case_insensitive_database_name() -> None:
    literal_conn, literal_cur = _connection()
    env_conn, env_cur = _connection()
    literal_cur.fetchone.return_value = (0,)
    env_cur.fetchone.return_value = (0,)
    literal_config = _config(database="Warehouse")
    env_config = _config(database=None, database_env="MSSQL_DATABASE")

    with (
        patch.dict(os.environ, {"MSSQL_DATABASE": "warehouse"}),
        patch.object(
            SQLServerDestination,
            "_connect",
            side_effect=[literal_conn, env_conn],
        ),
    ):
        literal_destination = SQLServerDestination()
        _REAL_ACQUIRE_SWAP_LOCK(literal_destination, literal_config)
        literal_destination._reset_swap_state()

        env_destination = SQLServerDestination()
        _REAL_ACQUIRE_SWAP_LOCK(env_destination, env_config)
        env_destination._reset_swap_state()

    expected = "drt_swap:" + hashlib.sha256(b"warehouse.dbo.users").hexdigest()
    assert literal_cur.execute.call_args.args[1] == (expected,)
    assert env_cur.execute.call_args.args[1] == (expected,)


def _connection() -> tuple[MagicMock, MagicMock]:
    conn = MagicMock()
    cur = conn.cursor.return_value
    cur.rowcount = 1
    cur.fetchone.return_value = (1, 0, 0, 0, 1)
    # The same lightweight rows serve the writable-column and unique-key
    # metadata queries used by the normal write path.
    cur.fetchall.return_value = [("id", "id", 0, 0, 0)]
    return conn, cur


def _swap_metadata_row(*present_flags: int) -> tuple[int, ...]:
    """Return the complete SQL Server swap metadata row (24 feature flags)."""
    flags = list(present_flags) + [0] * (24 - len(present_flags))
    assert len(flags) == 24
    return (42, *flags)


def _swap_schema_fingerprint_row() -> tuple[Any, ...]:
    return (42, 0, 0, 1, 1, "id", "int", 4, 10, 0, 1, None)


def _set_swap_staging_fetchall(cur: MagicMock) -> None:
    cur.fetchall.side_effect = [[], [], [_swap_schema_fingerprint_row()], []]


class _SwapCatalog:
    """Small transactional catalog for asserting swap rollback semantics."""

    def __init__(
        self,
        *,
        old_exists: bool = False,
        fail_rename_on: int | None = None,
        fail_rollback: bool = False,
        fail_cleanup: bool = False,
        fail_commit: bool = False,
    ) -> None:
        self.shadow = "dbo.users__drt_swap_deadbeef"
        self.old = "dbo.users__drt_old_deadbeef"
        self.committed = {
            "dbo.users": "live rows",
            self.shadow: "replacement rows",
        }
        if old_exists:
            self.committed[self.old] = "leftover rows"
        self.working = dict(self.committed)
        self.old_exists = old_exists
        self.fail_rename_on = fail_rename_on
        self.fail_rollback = fail_rollback
        self.fail_cleanup = fail_cleanup
        self.fail_commit = fail_commit
        self.rename_count = 0
        self.execute_calls: list[str] = []
        self.last_statement = ""

    def execute(self, statement: str, params: Any = None) -> None:
        del params
        self.execute_calls.append(statement)
        self.last_statement = statement
        if "sp_rename" in statement:
            self.rename_count += 1
            if self.rename_count == self.fail_rename_on:
                raise RuntimeError("shadow rename failed")
            if self.rename_count == 1:
                self.working[self.old] = self.working.pop("dbo.users")
            elif self.rename_count == 2:
                self.working["dbo.users"] = self.working.pop(self.shadow)
        elif statement.startswith("DROP TABLE"):
            old_name = bracket_quote_ident(self.old)
            shadow_name = bracket_quote_ident(self.shadow)
            if self.fail_cleanup:
                if old_name in statement:
                    raise RuntimeError("old-table cleanup failed")
            if old_name in statement:
                self.working.pop(self.old, None)
            if shadow_name in statement:
                self.working.pop(self.shadow, None)

    def fetchone(self) -> tuple[Any, ...]:
        if "sys.security_predicates" in self.last_statement:
            return _swap_metadata_row()
        if "lock_escalation" in self.last_statement:
            return (0,)
        if "sys.tables AS t" in self.last_statement and "object_id" in self.last_statement:
            return (42,) if self.old_exists else (None,)
        return (None,)

    def close(self) -> None:
        pass

    def fetchall(self) -> list[tuple[Any, ...]]:
        return []


class _SwapConnection:
    """DB-API-shaped fake with enough state to observe transactional swaps."""

    def __init__(
        self,
        *,
        old_exists: bool = False,
        fail_rename_on: int | None = None,
        fail_rollback: bool = False,
        fail_cleanup: bool = False,
        fail_commit: bool = False,
    ) -> None:
        self.catalog = _SwapCatalog(
            old_exists=old_exists,
            fail_rename_on=fail_rename_on,
            fail_rollback=fail_rollback,
            fail_cleanup=fail_cleanup,
            fail_commit=fail_commit,
        )
        self._cursor = _SwapCursor(self.catalog)
        self.commit_count = 0
        self.rollback_count = 0

    def cursor(self) -> _SwapCursor:
        return self._cursor

    def commit(self) -> None:
        self.commit_count += 1
        if self.catalog.fail_commit:
            raise RuntimeError("commit delivery lost")
        self.catalog.committed = dict(self.catalog.working)

    def rollback(self) -> None:
        self.rollback_count += 1
        if self.catalog.fail_rollback:
            raise RuntimeError("rollback failed")
        self.catalog.working = dict(self.catalog.committed)

    def close(self) -> None:
        pass


class _SwapCursor:
    def __init__(self, catalog: _SwapCatalog) -> None:
        self.catalog = catalog

    def execute(self, statement: str, params: Any = None) -> None:
        self.catalog.execute(statement, params)

    def fetchone(self) -> tuple[int] | tuple[None]:
        return self.catalog.fetchone()

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.catalog.fetchall()

    def close(self) -> None:
        self.catalog.close()


class TestSQLServerConfig:
    def test_defaults_and_safe_description(self) -> None:
        config = _config()
        assert config.port == 1433
        assert config.schema_ == "dbo"
        assert config.describe_safe() == "sqlserver (dbo.users)"

    def test_merge_requires_a_key(self) -> None:
        with pytest.raises(ValidationError, match="requires upsert_key"):
            _config(mode="merge")

    def test_rejects_cross_database_targets(self) -> None:
        with pytest.raises(ValidationError, match="one- or two-part"):
            _config(table="server.database.dbo.users")

    def test_managed_fields_use_strict_bool(self) -> None:
        with pytest.raises(ValidationError):
            _config(manage_table="false")

    @pytest.mark.parametrize(
        ("field", "value"),
        [("manage_table", True), ("on_schema_change", "ignore")],
    )
    def test_managed_ddl_fields_are_supported(self, field: str, value: Any) -> None:
        assert getattr(_config(**{field: value}), field) == value

    @pytest.mark.parametrize(
        ("overrides", "message"),
        [
            ({"host": None, "host_env": None}, "host or host_env"),
            ({"database": None, "database_env": None}, "database or database_env"),
            ({"schema": ""}, "schema must not be empty"),
            ({"table": "a.b.c"}, "one- or two-part"),
            ({"upsert_key": [""]}, "non-empty columns"),
            ({"upsert_key": ["id", "id"]}, "must not contain duplicates"),
        ],
    )
    def test_rejects_invalid_connection_and_identifier_values(
        self, overrides: dict[str, Any], message: str
    ) -> None:
        with pytest.raises(ValidationError, match=message):
            _config(**overrides)

    def test_describe_detail_supports_unqualified_table(self) -> None:
        assert _config(table="users")._describe_detail() == "dbo.users"


def _managed_options(source_types: dict[str, str]) -> SyncOptions:
    options = SyncOptions()
    options._source_column_types = source_types
    return options


def test_sqlserver_managed_create_preview_uses_conservative_types_and_brackets() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchall.return_value = []
    config = _config(
        table="dbo.hostile]managed",
        manage_table=True,
        upsert_key=["user]id"],
    )
    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        preparation = destination.prepare_table(
            [{"user]id": 1, "payload": {"a": 1}, "active": True}],
            config,
            _managed_options({"user]id": "integer", "payload": "json", "active": "boolean"}),
            dry_run=True,
        )

    assert len(preparation.ddl) == 1
    assert "[dbo].[hostile]]managed]" in preparation.ddl[0]
    assert "[user]]id] BIGINT NOT NULL" in preparation.ddl[0]
    assert "[payload] NVARCHAR(MAX) NULL" in preparation.ddl[0]
    assert "[active] BIT NULL" in preparation.ddl[0]
    assert [call.args[0] for call in cur.execute.call_args_list] == [
        SQLServerDestination._managed_database_collation_query(),
        SQLServerDestination._generated_always_type_support_query(),
        SQLServerDestination._managed_describe_query(),
    ]
    conn.commit.assert_not_called()


def test_sqlserver_managed_mirror_preview_uses_key_with_default_insert_mode() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchall.return_value = []
    config = _config(manage_table=True, upsert_key=["id"])
    options = _managed_options({"id": "integer", "name": "string"})
    options.mode = "mirror"

    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        preparation = destination.prepare_table(
            [{"id": 1, "name": "Ada"}], config, options, dry_run=True
        )

    assert "[id] BIGINT NOT NULL" in preparation.ddl[0]
    assert "PRIMARY KEY ([id])" in preparation.ddl[0]


def test_sqlserver_managed_insert_existing_table_ignores_informational_key() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchall.return_value = [
        ("id", "int", True, None, False),
        ("name", "nvarchar", True, None, False),
    ]
    config = _config(manage_table=True, mode="insert", upsert_key=["id"])
    options = _managed_options({"id": "integer", "name": "string"})

    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        preparation = destination.prepare_table(
            [{"id": 1, "name": "Ada"}], config, options, dry_run=True
        )

    assert preparation.ddl == []
    assert not any(
        call.args[0] == SQLServerDestination._merge_constraint_query()
        for call in cur.execute.call_args_list
    )


def test_sqlserver_managed_insert_missing_table_matches_main_key_ddl() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchall.return_value = []
    config = _config(manage_table=True, mode="insert", upsert_key=["id"])
    options = _managed_options({"id": "integer", "name": "string"})

    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        preparation = destination.prepare_table(
            [{"id": 1, "name": "Ada"}], config, options, dry_run=True
        )

    assert preparation.ddl == [
        "IF OBJECT_ID(N'dbo.users', N'U') IS NULL BEGIN CREATE TABLE [dbo].[users] "
        "([id] BIGINT NOT NULL, [name] NVARCHAR(MAX) NULL, PRIMARY KEY ([id])) END"
    ]


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_mirror_validates_key_after_missing_table_create(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [],  # The table is missing.
        [("id", "int", False, False)],  # The CREATE is visible afterward.
        [],  # No key metadata: the fake driver models a bad post-DDL table.
    ]
    mock_connect.return_value = conn
    config = _config(manage_table=True, upsert_key=["id"])
    options = _managed_options({"id": "integer"})
    options.mode = "mirror"

    with pytest.raises(ValueError, match="PRIMARY KEY or UNIQUE index"):
        SQLServerDestination().prepare_table([{"id": 1}], config, options, dry_run=False)

    assert any(
        call.args[0] == SQLServerDestination._merge_constraint_query()
        for call in cur.execute.call_args_list
    )


def test_sqlserver_managed_follow_up_ddl_keeps_source_order_across_hash_seeds() -> None:
    script = r"""
from unittest.mock import patch
from drt.config.models import SQLServerDestinationConfig, SyncOptions
from drt.destinations.sqlserver import SQLServerDestination

class Cursor:
    def execute(self, statement, params=None):
        pass
    def fetchone(self):
        return (1,)
    def fetchall(self):
        return []
    def close(self):
        pass

class Connection:
    def __init__(self):
        self._cursor = Cursor()
    def cursor(self):
        return self._cursor
    def commit(self):
        pass
    def rollback(self):
        pass
    def close(self):
        pass

config = SQLServerDestinationConfig(
    type="sqlserver", host="localhost", database="app", user="drt",
    password="secret", table="dbo.users", manage_table=True,
    on_schema_change="append_new_columns",
)
destination = SQLServerDestination()
first = SyncOptions()
first._source_column_types = {"id": "integer"}
second = SyncOptions()
second._source_column_types = {"id": "integer", "zeta": "string", "alpha": "string"}
with patch.object(SQLServerDestination, "_connect", return_value=Connection()):
    destination.prepare_table([{"id": 1}], config, first, dry_run=True)
    result = destination.prepare_table(
        [{"id": 1, "zeta": "z", "alpha": "a"}], config, second, dry_run=True
    )
print("\n".join(result.ddl))
"""
    outputs: list[str] = []
    for seed in ("1", "7", "42", "101"):
        environment = os.environ.copy()
        environment["PYTHONHASHSEED"] = seed
        completed = subprocess.run(
            [sys.executable, "-c", script],
            cwd=os.path.dirname(os.path.dirname(os.path.dirname(__file__))),
            env=environment,
            check=True,
            capture_output=True,
            text=True,
        )
        outputs.append(completed.stdout.strip())

    assert outputs == [
        "ALTER TABLE [dbo].[users] ADD [zeta] NVARCHAR(MAX) NULL\n"
        "ALTER TABLE [dbo].[users] ADD [alpha] NVARCHAR(MAX) NULL",
        "ALTER TABLE [dbo].[users] ADD [zeta] NVARCHAR(MAX) NULL\n"
        "ALTER TABLE [dbo].[users] ADD [alpha] NVARCHAR(MAX) NULL",
        "ALTER TABLE [dbo].[users] ADD [zeta] NVARCHAR(MAX) NULL\n"
        "ALTER TABLE [dbo].[users] ADD [alpha] NVARCHAR(MAX) NULL",
        "ALTER TABLE [dbo].[users] ADD [zeta] NVARCHAR(MAX) NULL\n"
        "ALTER TABLE [dbo].[users] ADD [alpha] NVARCHAR(MAX) NULL",
    ]


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_rejects_case_sensitive_database_before_ddl(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchone.return_value = (0,)
    cur.fetchall.return_value = []
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="case-insensitive.*case-sensitive"):
        SQLServerDestination().prepare_table(
            [{"id": 1}],
            _config(manage_table=True),
            _managed_options({"id": "integer"}),
            dry_run=False,
        )

    assert [call.args[0] for call in cur.execute.call_args_list] == [
        SQLServerDestination._managed_database_collation_query()
    ]
    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_describe_reuses_legacy_generated_column_fallback(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = []

    def execute(statement: str, params: Any = None) -> None:
        if statement == SQLServerDestination._generated_always_type_support_query():
            raise RuntimeError((207, b"Invalid column name 'generated_always_type'."))

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    SQLServerDestination().prepare_table(
        [{"id": 1}],
        _config(manage_table=True),
        _managed_options({"id": "integer"}),
        dry_run=True,
    )

    assert [call.args[0] for call in cur.execute.call_args_list] == [
        SQLServerDestination._managed_database_collation_query(),
        SQLServerDestination._generated_always_type_support_query(),
        SQLServerDestination._managed_describe_query(include_generated_always_type=False),
    ]


def test_sqlserver_managed_type_compatibility_allows_safe_standard_conversions() -> None:
    compatible = SQLServerDestination._managed_types_compatible
    assert compatible("string", "uniqueidentifier")
    assert compatible("number", "money")
    assert compatible("number", "smallmoney")
    assert compatible("date", "datetime2")
    assert compatible("time", "time")
    assert not compatible("timestamp", "time")
    assert not compatible("date", "time")
    assert not compatible("string", "int")


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_generated_primary_key_width_is_checked(
    mock_connect: MagicMock,
) -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchall.return_value = []
    mock_connect.return_value = conn
    config = _config(manage_table=True, upsert_key=["name", "id"])
    with pytest.raises(ValueError, match=r"908 bytes.*900-byte.*Pre-create"):
        destination.prepare_table(
            [{"name": "Ada", "id": 1}],
            config,
            _managed_options({"name": "string", "id": "integer"}),
            dry_run=True,
        )


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_append_executes_nullable_alter(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    describe_rows = [
        [("id", "int", False, False)],
        [("id", "int", False, False), ("note", "nvarchar", True, False)],
    ]
    describe_calls = 0

    def execute(statement: str, params: Any = None) -> None:
        nonlocal describe_calls
        if statement == SQLServerDestination._managed_describe_query():
            cur.fetchall.return_value = describe_rows[describe_calls]
            describe_calls += 1

    cur.execute.side_effect = execute
    mock_connect.return_value = conn
    config = _config(manage_table=False, on_schema_change="append_new_columns")
    preparation = SQLServerDestination().prepare_table(
        [{"id": 1, "note": "hello"}],
        config,
        _managed_options({"id": "integer", "note": "string"}),
        dry_run=False,
    )

    assert preparation.records == [{"id": 1, "note": "hello"}]
    assert preparation.ddl == ["ALTER TABLE [dbo].[users] ADD [note] NVARCHAR(MAX) NULL"]
    assert conn.commit.call_count == 1
    assert describe_calls == 2


def test_sqlserver_declared_type_wins_over_metadata_that_differs_only_by_case() -> None:
    # Same merge order as the engine: metadata first, then declarations.
    merged = {**{"ID": "string", "Note": "string"}, **{"id": "integer"}}
    destination = SQLServerDestination()
    assert destination._managed_source_type("ID", merged) == "integer"
    assert destination._managed_source_type("note", merged) == "string"


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_ddl_stays_recorded_when_commit_outcome_is_unknown(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = [("id", "int", False, False, 0, 0, 0)]
    conn.commit.side_effect = RuntimeError("connection lost during commit")

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("ALTER TABLE"):
            cur.fetchall.return_value = [
                ("id", "int", False, False, 0, 0, 0),
                ("note", "nvarchar", True, False, 0, 0, 0),
            ]

    cur.execute.side_effect = execute
    mock_connect.return_value = conn
    options = _managed_options({"id": "integer", "note": "string"})

    with pytest.raises(RuntimeError, match="lost during commit"):
        SQLServerDestination().prepare_table(
            [{"id": 1, "note": "one"}],
            _config(manage_table=False, on_schema_change="append_new_columns"),
            options,
            dry_run=False,
        )

    assert options._executed_ddl == ["ALTER TABLE [dbo].[users] ADD [note] NVARCHAR(MAX) NULL"]


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_alters_commit_once_and_rollback_mid_sequence(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = [("id", "int", False, False, 0, 0, 0)]

    def execute(statement: str, params: Any = None) -> None:
        if "[bad]" in statement:
            raise RuntimeError("simulated second ALTER failure")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    class FailingDestination(SQLServerDestination):
        def _managed_build_add_column(
            self, config: Any, column: str, source_type: str | None
        ) -> str:
            if column == "bad":
                return "ALTER TABLE [dbo].[users] ADD [bad] invalid_type NULL"
            return super()._managed_build_add_column(config, column, source_type)

    options = _managed_options({"id": "integer", "first": "string", "bad": "string"})
    with pytest.raises(RuntimeError, match="second ALTER failure"):
        FailingDestination().prepare_table(
            [{"id": 1, "first": "one", "bad": "two"}],
            _config(manage_table=False, on_schema_change="append_new_columns"),
            options,
            dry_run=False,
        )

    assert conn.commit.call_count == 0
    assert conn.rollback.call_count >= 1
    assert options._executed_ddl == []


@pytest.mark.parametrize("policy", ["fail", "ignore"])
@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_schema_drift_policy(mock_connect: MagicMock, policy: str) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = [("id", "int", False, False)]
    mock_connect.return_value = conn
    config = _config(manage_table=False, on_schema_change=policy)
    destination = SQLServerDestination()
    options = _managed_options({"id": "integer", "extra": "string"})

    if policy == "fail":
        with pytest.raises(ValueError, match="extra.*not present"):
            destination.prepare_table([{"id": 1, "extra": "x"}], config, options, dry_run=False)
    else:
        preparation = destination.prepare_table(
            [{"id": 1, "extra": "x"}], config, options, dry_run=False
        )
        assert preparation.records == [{"id": 1}]
        assert "Ignoring new source column" in preparation.warnings[0]


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_ignore_rejects_incompatible_shared_types(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = [
        ("id", "int", False, False, 0, 0, 0),
        ("value", "int", True, False, 0, 0, 0),
    ]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match=r"incompatible.*value \(string -> int\)"):
        SQLServerDestination().prepare_table(
            [{"id": 1, "value": "not an integer", "extra": "ignored"}],
            _config(manage_table=False, on_schema_change="ignore"),
            _managed_options({"id": "integer", "value": "string", "extra": "string"}),
            dry_run=False,
        )

    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_case_variant_shared_type_is_checked(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = [
        ("id", "int", False, False, 0, 0, 0),
        ("amount", "int", True, False, 0, 0, 0),
    ]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match=r"incompatible.*Amount \(string -> int\)"):
        SQLServerDestination().prepare_table(
            [{"id": 1, "Amount": "not an integer"}],
            _config(manage_table=False, on_schema_change="ignore"),
            _managed_options({"id": "integer", "amount": "string"}),
            dry_run=False,
        )

    assert all("ALTER TABLE" not in str(call.args[0]) for call in cur.execute.call_args_list)
    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_case_variant_is_not_appended(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = [
        ("id", "int", False, False, 0, 0, 0),
        ("amount", "int", True, False, 0, 0, 0),
    ]
    mock_connect.return_value = conn

    preparation = SQLServerDestination().prepare_table(
        [{"id": 1, "Amount": 12}],
        _config(manage_table=False, on_schema_change="append_new_columns"),
        _managed_options({"id": "integer", "amount": "integer"}),
        dry_run=False,
    )

    assert preparation.records == [{"id": 1, "Amount": 12}]
    assert preparation.ddl == []
    assert all("ALTER TABLE" not in str(call.args[0]) for call in cur.execute.call_args_list)


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_dry_run_append_resolves_case_variant_source_type(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = []
    mock_connect.return_value = conn
    destination = SQLServerDestination()
    config = _config(manage_table=True, on_schema_change="append_new_columns")

    destination.prepare_table(
        [{"id": 1}],
        config,
        _managed_options({"id": "integer"}),
        dry_run=True,
    )
    preparation = destination.prepare_table(
        [{"id": 1, "Amount": 12.5}],
        config,
        _managed_options({"id": "integer", "amount": "number"}),
        dry_run=True,
    )

    assert preparation.ddl == ["ALTER TABLE [dbo].[users] ADD [Amount] DECIMAL(38, 18) NULL"]
    assert (
        sum(
            call.args[0] == SQLServerDestination._managed_database_collation_query()
            for call in cur.execute.call_args_list
        )
        == 1
    )


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_case_variant_source_columns_fail_before_connect(
    mock_connect: MagicMock,
) -> None:
    with pytest.raises(ValueError, match="collide"):
        SQLServerDestination().load(
            [{"Amount": 1, "amount": 2}],
            _config(),
            SyncOptions(),
        )

    mock_connect.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_case_variant_upsert_key_is_present_and_writable(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    mock_connect.return_value = conn

    result = SQLServerDestination().load(
        [{"ID": 1, "name": "Ada"}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(),
    )

    assert result.success == 1
    assert cur.execute.call_args.args[1] == ("Ada", 1)


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_filter_rejects_supplied_generated_columns(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = [
        ("id", "int", False, True, 1, 0, 0),
        ("value", "int", False, False, 0, 0, 0),
    ]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match=r"id.*identity"):
        SQLServerDestination().prepare_table(
            [{"id": 1, "value": 2}],
            _config(manage_table=False, on_schema_change="ignore"),
            _managed_options({}),
            dry_run=False,
        )

    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_managed_filter_allows_omitted_generated_columns(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = [
        ("id", "int", False, True, 1, 0, 0),
        ("computed_value", "int", True, True, 0, 1, 0),
        ("period_start", "datetime2", True, True, 0, 0, 1),
        ("version", "timestamp", True, True, 0, 0, 0),
        ("value", "int", True, False, 0, 0, 0),
    ]
    mock_connect.return_value = conn

    preparation = SQLServerDestination().prepare_table(
        [{"value": 2}],
        _config(manage_table=False, on_schema_change="ignore"),
        _managed_options({}),
        dry_run=False,
    )

    assert preparation.records == [{"value": 2}]
    conn.commit.assert_not_called()


def test_sqlserver_managed_type_mapping_bounds_max_key_types() -> None:
    mapping = SQLServerDestination._managed_sqlserver_type
    assert mapping("string") == "NVARCHAR(MAX)"
    assert mapping("string", key=True) == "NVARCHAR(450)"
    assert mapping("number") == "DECIMAL(38, 18)"
    assert mapping("integer") == "BIGINT"
    assert mapping("boolean") == "BIT"
    assert mapping("timestamp") == "DATETIME2(7)"
    assert mapping("date") == "DATE"
    assert mapping("json") == "NVARCHAR(MAX)"
    assert mapping(None) == "NVARCHAR(MAX)"
    assert mapping(None, key=True) == "NVARCHAR(450)"


def test_bracket_quoting_is_componentwise_and_escapes_closing_brackets() -> None:
    assert bracket_quote_ident("dbo.user]events") == "[dbo].[user]]events]"
    with pytest.raises(ValueError):
        bracket_quote_ident("a.b.c")
    with pytest.raises(ValueError):
        bracket_quote_ident("dbo.")


def test_json_values_use_canonical_encoding_and_allowlist() -> None:
    assert _serialize_value({"b": 2, "a": 1}) == '{"a":1,"b":2}'
    with pytest.raises(ValueError, match="not listed in json_columns"):
        _serialize_value({"a": 1}, "profile", ["metadata"])


def test_mirror_delete_uses_a_bounded_server_side_values_relation() -> None:
    destination = SQLServerDestination()
    statement, params = destination._build_mirror_delete(
        "dbo.users", ["id"], [(1,), (2,)], ["tenant_id"], [(7,)]
    )
    assert statement.startswith("DELETE target FROM [dbo].[users] AS target")
    assert "VALUES (%s), (%s)" in statement
    assert params == (7, 1, 2)
    count, count_params = destination._build_mirror_count("dbo.users", ["id"], [(1,)], negate=True)
    assert count.startswith("SELECT COUNT(*) FROM [dbo].[users] AS target")
    assert count_params == (1,)


def test_connect_resolves_env_backed_fields_and_keeps_driver_lazy() -> None:
    driver = MagicMock()
    driver.connect.return_value = MagicMock()
    config = _config(
        host=None,
        host_env="MSSQL_HOST",
        database=None,
        database_env="MSSQL_DATABASE",
        user=None,
        user_env="MSSQL_USER",
        password=None,
        password_env="MSSQL_PASSWORD",
    )
    with (
        patch.dict(
            "os.environ",
            {
                "MSSQL_HOST": "db.example",
                "MSSQL_DATABASE": "warehouse",
                "MSSQL_USER": "writer",
                "MSSQL_PASSWORD": "pw",
            },
        ),
        patch.dict("sys.modules", {"pymssql": driver}),
    ):
        SQLServerDestination._connect(config)
    driver.connect.assert_called_once_with(
        server="db.example", port="1433", user="writer", password="pw", database="warehouse"
    )


def test_connect_reports_missing_optional_driver() -> None:
    with patch.dict("sys.modules", {"pymssql": None}):
        with pytest.raises(ImportError, match=r"drt-core\[sqlserver\]"):
            SQLServerDestination._connect(_config())


@patch.object(SQLServerDestination, "_connect")
def test_insert_is_parameterized_and_committed_once(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1, "name": "Ada"}], _config(mode="insert"), SyncOptions()
    )
    assert result.success == 1
    statement, params = cur.execute.call_args.args
    assert statement == "INSERT INTO [dbo].[users] ([id], [name]) VALUES (%s, %s)"
    assert params == (1, "Ada")
    assert "MERGE" not in statement
    conn.commit.assert_called_once()


@patch.object(SQLServerDestination, "_connect")
def test_merge_updates_existing_and_inserts_missing(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("UPDATE"):
            cur.rowcount = 1 if params == ("Ada", 1) else 0

    cur.execute.side_effect = execute
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Bob"}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(),
    )
    assert result.success == 2
    statements = [call.args[0] for call in cur.execute.call_args_list]
    assert statements[0] == SQLServerDestination._generated_always_type_support_query()
    assert statements[1] == SQLServerDestination._writable_columns_query()
    assert statements[2] == (
        "SELECT i.name, c.name FROM sys.indexes AS i "
        "JOIN sys.tables AS t ON t.object_id = i.object_id "
        "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
        "JOIN sys.index_columns AS ic ON ic.object_id = i.object_id "
        "AND ic.index_id = i.index_id AND ic.key_ordinal > 0 "
        "JOIN sys.columns AS c ON c.object_id = i.object_id "
        "AND c.column_id = ic.column_id "
        "WHERE s.name = %s AND t.name = %s AND i.is_unique = 1 "
        "AND i.is_disabled = 0 AND i.has_filter = 0 "
        "ORDER BY i.name, ic.key_ordinal"
    )
    assert statements[3] == (
        "SELECT column_name, COLLATION_NAME FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE table_schema = %s AND table_name = %s AND column_name IN (%s)"
    )
    assert statements[4] == "SET NOCOUNT OFF"
    assert statements[5].startswith("UPDATE [dbo].[users] WITH (UPDLOCK, HOLDLOCK)")
    assert statements[6].startswith("UPDATE [dbo].[users] WITH (UPDLOCK, HOLDLOCK)")
    assert statements[7].startswith("INSERT INTO [dbo].[users]")
    conn.commit.assert_called_once()


@pytest.mark.parametrize("policy", ["update_only", "create_only"])
@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_match_policy_counts_no_match_without_opposite_write(
    mock_connect: MagicMock, policy: str
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [("id", "int", 0, 0, 0), ("name", "nvarchar", 0, 0, 0)],
        [("pk_users", "id")],
        [("id", "Latin1_General_100_CI_AS")],
    ]
    if policy == "update_only":
        rowcounts = iter([0, 1])

        def execute(statement: str, params: Any = None) -> None:
            if statement.startswith("UPDATE"):
                cur.rowcount = next(rowcounts)

        cur.execute.side_effect = execute
    else:
        cur.fetchone.side_effect = [(1,), (1,), None]
    mock_connect.return_value = conn

    result = SQLServerDestination().load(
        [{"id": 1, "name": "old"}, {"id": 2, "name": "new"}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(match_policy=policy),  # type: ignore[arg-type]
    )

    assert (result.success, result.skipped, result.skipped_no_match) == (1, 1, 1)
    statements = [call.args[0] for call in cur.execute.call_args_list]
    if policy == "update_only":
        assert all(statement.startswith("UPDATE") for statement in statements[5:])
        assert not any(statement.startswith("INSERT") for statement in statements)
    else:
        assert statements[5].startswith("SELECT 1 FROM [dbo].[users]")
        assert statements[6].startswith("SELECT 1 FROM [dbo].[users]")
        assert statements[7].startswith("INSERT INTO [dbo].[users]")
    conn.commit.assert_called_once()


@pytest.mark.parametrize("policy", ["update_only", "create_only"])
@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_fail_abort_excludes_a_prior_match_policy_skip(
    mock_connect: MagicMock, policy: str
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [("id", "int", 0, 0, 0), ("name", "nvarchar", 0, 0, 0)],
        [("pk_users", "id")],
        [("id", "Latin1_General_100_CI_AS")],
    ]

    def execute(statement: str, params: Any = None) -> None:
        if policy == "update_only" and statement.startswith("UPDATE"):
            if params is not None and params[-1] == 2:
                raise RuntimeError("row-local failure")
            cur.rowcount = 0
        elif policy == "create_only" and statement.startswith("INSERT"):
            assert params is not None
            if params[0] == 2:
                raise RuntimeError("row-local failure")

    cur.execute.side_effect = execute
    if policy == "create_only":
        cur.fetchone.side_effect = [(1,), (1,), None]
    mock_connect.return_value = conn

    result = SQLServerDestination().load(
        [{"id": 1, "name": "existing"}, {"id": 2, "name": "bad"}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(
            match_policy=cast(Literal["update_only", "create_only"], policy), on_error="fail"
        ),
    )

    assert (result.success, result.failed, result.skipped, result.skipped_no_match) == (
        0,
        1,
        1,
        1,
    )
    assert [error.batch_index for error in result.row_errors] == [1]
    assert result.row_errors[0].error_message == "row-local failure"


def test_sqlserver_batch_replay_does_not_double_count_policy_skips() -> None:
    conn, cur = _connection()
    update_calls = 0

    def execute(statement: str, params: Any = None) -> None:
        nonlocal update_calls
        del params
        if statement.startswith("UPDATE"):
            update_calls += 1
            if update_calls == 2:
                raise ValueError("row-local failure")
            cur.rowcount = 0 if update_calls == 1 or update_calls == 3 else 1

    cur.execute.side_effect = execute
    result = SyncResult()
    SQLServerDestination()._write_merge_batch_skip(
        conn,
        cur,
        [{"id": 1, "name": "missing"}, {"id": 2, "name": "present"}],
        SyncOptions(match_policy="update_only", on_error="skip"),
        result,
        _config(mode="merge", upsert_key=["id"]),
        None,
    )

    assert (result.success, result.failed, result.skipped, result.skipped_no_match) == (
        1,
        0,
        1,
        1,
    )
    assert not result.row_errors
    assert conn.rollback.call_count == 1
    assert conn.commit.call_count == 2


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_fill_empty_uses_target_type_safe_cases(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [
            ("id", "int", 0, 0, 0),
            ("name", "nvarchar", 0, 0, 0),
            ("score", "int", 0, 0, 0),
        ],
        [("pk_users", "id")],
        [("id", "Latin1_General_100_CI_AS")],
        [("id", "int"), ("name", "nvarchar"), ("score", "int")],
        [("id", "int"), ("name", "nvarchar"), ("score", "int")],
    ]
    mock_connect.return_value = conn

    result = SQLServerDestination().load(
        [{"id": 1, "name": "Ada", "score": 0}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(write_policy="fill_empty"),
    )

    assert result.success == 1
    update_sql = next(
        call.args[0] for call in cur.execute.call_args_list if call.args[0].startswith("UPDATE")
    )
    assert "[name] IS NULL OR LTRIM(RTRIM(CONVERT(NVARCHAR(MAX), [name]))) = N''" in update_sql
    assert "[score] IS NULL THEN %s ELSE [score] END" in update_sql
    conn.commit.assert_called_once()


def test_sqlserver_fill_empty_type_probe_resolves_aliases_to_system_types() -> None:
    destination = SQLServerDestination()
    _conn, cur = _connection()
    cur.fetchall.return_value = [("name", "nvarchar")]

    fill_cols, string_fill_cols = destination._fill_empty_columns(
        cur,
        _config(),
        SyncOptions(write_policy="fill_empty"),
        ["name"],
    )

    assert fill_cols == {"name"}
    assert string_fill_cols == {"name"}
    assert "ty.user_type_id = c.system_type_id" in cur.execute.call_args.args[0]


def test_sqlserver_policy_capabilities_and_parameter_guards() -> None:
    destination = SQLServerDestination()
    assert destination.supported_match_policies() == frozenset(
        {"upsert", "update_only", "create_only"}
    )
    assert destination.supported_write_policies() == frozenset({"overwrite", "fill_empty"})
    with pytest.raises(ValueError, match="2000-parameter budget"):
        destination._build_insert_sql("dbo.users", [f"c{i}" for i in range(2001)])
    with pytest.raises(ValueError, match="2000-parameter budget"):
        destination._build_update_sql(
            "dbo.users", [f"c{i}" for i in range(1999)], ["id", "tenant_id"]
        )


@patch.object(SQLServerDestination, "_connect")
def test_sqlserver_update_only_rejects_key_only_output(mock_connect: MagicMock) -> None:
    conn, _cur = _connection()
    mock_connect.return_value = conn
    with pytest.raises(ValueError, match="update_only needs at least one non-key"):
        SQLServerDestination().load(
            [{"id": 1}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(match_policy="update_only"),
        )


@patch.object(SQLServerDestination, "_connect")
def test_duplicate_and_null_keys_fail_before_connect(mock_connect: MagicMock) -> None:
    config = _config(mode="merge", upsert_key=["id"])
    with pytest.raises(ValueError, match="non-NULL"):
        SQLServerDestination().load([{"id": None}], config, SyncOptions())
    with pytest.raises(ValueError, match="unique"):
        SQLServerDestination().load([{"id": 1}, {"id": 1}], config, SyncOptions())
    mock_connect.assert_not_called()


@pytest.mark.parametrize(
    (
        "column",
        "data_type",
        "is_identity",
        "is_computed",
        "generated_always_type",
        "reason",
    ),
    [
        ("computed_name", "nvarchar", 0, 1, 0, "computed"),
        ("id", "int", 1, 0, 0, "identity"),
        ("version", "timestamp", 0, 0, 0, "rowversion/timestamp"),
        ("period_start", "datetime2", 0, 0, 1, "generated always"),
    ],
)
@patch.object(SQLServerDestination, "_connect")
def test_generated_columns_are_rejected_before_the_first_write(
    mock_connect: MagicMock,
    column: str,
    data_type: str,
    is_identity: int,
    is_computed: int,
    generated_always_type: int,
    reason: str,
) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = [
        (column, data_type, is_identity, is_computed, generated_always_type)
    ]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match=rf"{re.escape(column)}.*{re.escape(reason)}"):
        SQLServerDestination().load([{column: 1}], _config(mode="insert"), SyncOptions())

    assert [call.args[0] for call in cur.execute.call_args_list] == [
        SQLServerDestination._generated_always_type_support_query(),
        SQLServerDestination._writable_columns_query(),
    ]
    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_legacy_sqlserver_writable_column_metadata_omits_generated_always_type(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchone.return_value = (0,)
    cur.fetchall.return_value = [("computed_name", "nvarchar", 0, 1)]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="computed_name.*computed"):
        SQLServerDestination().load(
            [{"computed_name": "value"}], _config(mode="insert"), SyncOptions()
        )

    assert [call.args[0] for call in cur.execute.call_args_list] == [
        SQLServerDestination._generated_always_type_support_query(),
        SQLServerDestination._writable_columns_query(include_generated_always_type=False),
    ]
    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_missing_generated_always_type_error_uses_legacy_metadata_query(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.return_value = [("id", "int", 0, 0)]

    def execute(statement: str, params: Any = None) -> None:
        if statement == SQLServerDestination._generated_always_type_support_query():
            raise RuntimeError((207, b"Invalid column name 'generated_always_type'."))

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    result = SQLServerDestination().load([{"id": 1}], _config(mode="insert"), SyncOptions())

    assert result.success == 1
    assert [call.args[0] for call in cur.execute.call_args_list] == [
        SQLServerDestination._generated_always_type_support_query(),
        SQLServerDestination._writable_columns_query(include_generated_always_type=False),
        "INSERT INTO [dbo].[users] ([id]) VALUES (%s)",
    ]
    conn.commit.assert_called_once()


@pytest.mark.parametrize(
    "probe_error",
    [
        PermissionError("SELECT permission was denied"),
        ConnectionError("connection reset"),
        RuntimeError((207, b"The permission was denied")),
    ],
)
@patch.object(SQLServerDestination, "_connect")
def test_unknown_generated_always_type_support_fails_closed(
    mock_connect: MagicMock, probe_error: Exception
) -> None:
    conn, cur = _connection()
    cur.execute.side_effect = probe_error
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="cannot verify writable columns") as exc_info:
        SQLServerDestination().load([{"id": 1}], _config(mode="insert"), SyncOptions())

    assert exc_info.value.__cause__ is probe_error
    assert [call.args[0] for call in cur.execute.call_args_list] == [
        SQLServerDestination._generated_always_type_support_query()
    ]
    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_writable_column_metadata_failure_is_fail_closed(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = RuntimeError("catalog unavailable")
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="cannot verify writable columns"):
        SQLServerDestination().load([{"id": 1}], _config(mode="insert"), SyncOptions())

    conn.commit.assert_not_called()


@pytest.mark.parametrize(
    "metadata",
    [[], [("uq_users_id_tenant", "id"), ("uq_users_id_tenant", "tenant_id")]],
)
@patch.object(SQLServerDestination, "_connect")
def test_merge_requires_exact_unique_or_primary_key_constraint(
    mock_connect: MagicMock, metadata: list[tuple[str, str]]
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [[("id", "int", 0, 0, 0)], metadata]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="requires a PRIMARY KEY or UNIQUE constraint"):
        SQLServerDestination().load(
            [{"id": 1}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(),
        )

    assert cur.execute.call_args.args == (
        SQLServerDestination._merge_constraint_query(),
        ("dbo", "users"),
    )
    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_mirror_requires_exact_unique_or_primary_key_constraint_in_insert_mode(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [[("id", "int", 0, 0, 0)], []]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="requires a PRIMARY KEY or UNIQUE constraint"):
        SQLServerDestination().load(
            [{"id": 1}],
            _config(mode="insert", upsert_key=["id"]),
            SyncOptions(mode="mirror"),
        )

    assert cur.execute.call_args.args == (
        SQLServerDestination._merge_constraint_query(),
        ("dbo", "users"),
    )
    assert not any(
        str(call.args[0]).startswith(("UPDATE", "INSERT")) for call in cur.execute.call_args_list
    )
    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_merge_accepts_exact_composite_constraint_with_schema_introspection_disabled(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [("tenant_id", "int", 0, 0, 0), ("user_id", "int", 0, 0, 0)],
        [
            ("uq_users_tenant_id", "tenant_id"),
            ("uq_users_tenant_id", "user_id"),
        ],
        [("tenant_id", None), ("user_id", None)],
    ]
    mock_connect.return_value = conn

    result = SQLServerDestination().load(
        [{"tenant_id": 7, "user_id": 3}],
        _config(mode="merge", upsert_key=["tenant_id", "user_id"], introspect_schema=False),
        SyncOptions(),
    )

    assert result.success == 1
    assert cur.execute.call_args_list[2].args == (
        SQLServerDestination._merge_constraint_query(),
        ("dbo", "users"),
    )
    conn.commit.assert_called_once()


@patch.object(SQLServerDestination, "_connect")
def test_skip_rolls_back_batch_and_replays_each_insert_in_its_own_transaction(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("INSERT") and params == (2,):
            raise RuntimeError("bad row")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1}, {"id": 2}], _config(mode="insert"), SyncOptions(on_error="skip")
    )
    assert result.success == 1
    assert result.failed == 1
    assert len(result.row_errors) == 1
    assert result.row_errors[0].batch_index == 1
    assert [call.args[0] for call in cur.execute.call_args_list] == [
        SQLServerDestination._generated_always_type_support_query(),
        SQLServerDestination._writable_columns_query(),
        "INSERT INTO [dbo].[users] ([id]) VALUES (%s)",
        "INSERT INTO [dbo].[users] ([id]) VALUES (%s)",
        "INSERT INTO [dbo].[users] ([id]) VALUES (%s)",
        "INSERT INTO [dbo].[users] ([id]) VALUES (%s)",
    ]
    assert conn.rollback.call_count == 2
    conn.commit.assert_called_once()


@pytest.mark.parametrize("error_number", [245, 8115, 8152, 2628, 515, 547, 2601, 2627])
@patch.object(SQLServerDestination, "_connect")
def test_skip_records_only_explicit_row_error_numbers(
    mock_connect: MagicMock, error_number: int
) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("INSERT") and params == (2,):
            raise DataError(error_number, "row data rejected")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    result = SQLServerDestination().load(
        [{"id": 1}, {"id": 2}], _config(mode="insert"), SyncOptions(on_error="skip")
    )

    assert (result.success, result.failed, len(result.row_errors)) == (1, 1, 1)
    assert result.row_errors[0].batch_index == 1
    assert conn.commit.call_count == 1
    assert conn.rollback.call_count == 2


@pytest.mark.parametrize("error_number", [1205, 208, 207, 229, 230, 102, 156, 999])
@patch.object(SQLServerDestination, "_connect")
def test_unknown_sql_errors_abort_without_replaying_rows(
    mock_connect: MagicMock, error_number: int
) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("INSERT"):
            raise DatabaseError(error_number, "database detail must not be copied to rows")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    with pytest.raises(SQLServerBatchError, match="no individual row was attributed"):
        SQLServerDestination().load(
            [{"id": 1}, {"id": 2}, {"id": 3}],
            _config(mode="insert"),
            SyncOptions(on_error="skip"),
        )

    assert cur.execute.call_count == 3  # metadata + one failed write; no row replay
    assert conn.commit.call_count == 0
    assert conn.rollback.call_count == 1


@patch.object(SQLServerDestination, "_connect")
def test_unknown_sql_error_during_replay_stops_without_row_attribution(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    attempts_for_bad_row = 0

    def execute(statement: str, params: Any = None) -> None:
        nonlocal attempts_for_bad_row
        if statement.startswith("INSERT") and params == (2,):
            attempts_for_bad_row += 1
            if attempts_for_bad_row == 1:
                raise DataError(245, "conversion failed")
            raise DatabaseError(208, "invalid object name must not become a row error")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    with pytest.raises(DeliveryUnknownError):  # a prefix is already durable
        SQLServerDestination().load(
            [{"id": 1}, {"id": 2}, {"id": 3}],
            _config(mode="insert"),
            SyncOptions(on_error="skip"),
        )

    assert attempts_for_bad_row == 2
    assert cur.execute.call_args_list[-1].args[1] == (2,)
    assert conn.commit.call_count == 1  # row 1 committed before row 2 stopped replay
    assert conn.rollback.call_count == 2


@patch.object(SQLServerDestination, "_connect")
def test_merge_unknown_sql_error_during_replay_stops_without_row_attribution(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.rowcount = 0
    attempts_for_bad_row = 0

    def execute(statement: str, params: Any = None) -> None:
        nonlocal attempts_for_bad_row
        if statement.startswith("UPDATE"):
            cur.rowcount = 0
        elif statement.startswith("INSERT") and params == (2, "bad"):
            attempts_for_bad_row += 1
            if attempts_for_bad_row == 1:
                raise DataError(245, "conversion failed")
            raise DatabaseError(208, "invalid object name must not become a row error")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    with pytest.raises(DeliveryUnknownError):  # a prefix is already durable
        SQLServerDestination().load(
            [{"id": 1, "name": "ok"}, {"id": 2, "name": "bad"}, {"id": 3, "name": "later"}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(on_error="skip"),
        )

    assert attempts_for_bad_row == 2
    assert conn.commit.call_count == 1
    assert conn.rollback.call_count == 2


@pytest.mark.parametrize(
    ("error_type", "error_argument"),
    [
        (OperationalError, 20003),
        (OperationalError, 20006),
        (OperationalError, 20047),
        (InterfaceError, 20047),
        (MSSQLDriverException, 20006),
        (InterfaceError, "08S01"),
        (TimeoutError, "timed out"),
        (Exception, 20003),
    ],
)
@patch.object(SQLServerDestination, "_connect")
def test_replay_transport_failures_are_delivery_unknown_and_stop(
    mock_connect: MagicMock,
    error_type: type[Exception],
    error_argument: int | str,
) -> None:
    conn, cur = _connection()
    attempts = 0

    def execute(statement: str, params: Any = None) -> None:
        nonlocal attempts
        if not statement.startswith("INSERT"):
            return
        attempts += 1
        if attempts == 1:
            raise DataError(245, "conversion failed")
        raise error_type(error_argument, "write or connection failure")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    with pytest.raises(DeliveryUnknownError) as exc_info:
        SQLServerDestination().load(
            [{"id": 1}, {"id": 2}], _config(mode="insert"), SyncOptions(on_error="skip")
        )

    assert isinstance(exc_info.value.cause, error_type)
    assert attempts == 2
    assert conn.commit.call_count == 0
    assert conn.close.called
    assert conn.rollback.call_count == 2


@patch.object(SQLServerDestination, "_connect")
def test_fail_rolls_back_and_marks_the_batch(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("INSERT"):
            raise RuntimeError("constraint violation")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1}, {"id": 2}], _config(mode="insert"), SyncOptions(on_error="fail")
    )
    assert result.success == 0
    assert result.failed == 2
    conn.rollback.assert_called_once()


def test_capabilities_are_explicit() -> None:
    destination = SQLServerDestination()
    assert isinstance(destination, ModeCapable)
    assert destination.supported_modes() == frozenset({"replace", "mirror"})
    assert isinstance(destination, QueryableDestination)
    assert SQLServerDestination._rows_per_statement(3) == 666


class _TransactionalTable:
    """Just enough of a table to show what a rollback brings back."""

    def __init__(self, bad_ids: set[int], *, on_insert: Exception) -> None:
        self.committed: list[int] = [99]
        self.working: list[int] = [99]
        self.bad_ids = bad_ids
        self.on_insert = on_insert

    def execute(self, statement: str, params: Any = None) -> None:
        if statement.startswith("TRUNCATE TABLE"):
            self.working = []
        elif statement.startswith("INSERT INTO [dbo].[users]"):
            if params[0] in self.bad_ids:
                raise self.on_insert
            self.working.append(params[0])

    def commit(self) -> None:
        self.committed = list(self.working)

    def rollback(self) -> None:
        self.working = list(self.committed)


def _transactional(mock_connect: MagicMock, table: _TransactionalTable) -> None:
    conn, cur = _connection()
    cur.execute.side_effect = table.execute
    conn.commit.side_effect = table.commit
    conn.rollback.side_effect = table.rollback
    mock_connect.return_value = conn


@pytest.mark.parametrize("bad_ids", [{0}, {1}, {2}, {0, 1, 2}])
@patch.object(SQLServerDestination, "_connect")
def test_replace_skip_never_keeps_old_rows(mock_connect: MagicMock, bad_ids: set[int]) -> None:
    table = _TransactionalTable(bad_ids, on_insert=DataError(245, "conversion failed"))
    _transactional(mock_connect, table)

    result = SQLServerDestination().load(
        [{"id": index} for index in range(3)],
        _config(),
        SyncOptions(mode="replace", on_error="skip"),
    )

    assert table.committed == [index for index in range(3) if index not in bad_ids]
    assert (result.success, result.failed) == (3 - len(bad_ids), len(bad_ids))


@patch.object(SQLServerDestination, "_connect")
def test_replace_skip_without_errors_replaces_every_row(mock_connect: MagicMock) -> None:
    table = _TransactionalTable(set(), on_insert=DataError(245, "unused"))
    _transactional(mock_connect, table)
    result = SQLServerDestination().load(
        [{"id": 1}, {"id": 2}], _config(), SyncOptions(mode="replace", on_error="skip")
    )
    assert table.committed == [1, 2]
    assert result.success == 2


@patch.object(SQLServerDestination, "_connect")
def test_replace_failure_that_is_not_about_a_row_keeps_the_old_rows(
    mock_connect: MagicMock,
) -> None:
    table = _TransactionalTable({2}, on_insert=OperationalError(1205, "deadlock victim"))
    _transactional(mock_connect, table)
    rows = [{"id": 1}, {"id": 2}]

    with pytest.raises(SQLServerBatchError):
        SQLServerDestination().load(rows, _config(), SyncOptions(mode="replace", on_error="skip"))
    assert table.committed == [99]

    result = SQLServerDestination().load(
        rows, _config(), SyncOptions(mode="replace", on_error="fail")
    )
    assert (result.success, result.failed) == (0, 2)
    assert table.committed == [99]


@patch.object(SQLServerDestination, "_connect")
def test_replace_truncates_again_after_a_failed_first_batch(mock_connect: MagicMock) -> None:
    table = _TransactionalTable({1}, on_insert=DataError(245, "conversion failed"))
    _transactional(mock_connect, table)
    destination = SQLServerDestination()
    options = SyncOptions(mode="replace", on_error="fail")
    assert destination.load([{"id": 1}], _config(), options).failed == 1
    assert table.committed == [99]
    assert destination.load([{"id": 2}], _config(), options).success == 1
    assert table.committed == [2]


@patch.object(SQLServerDestination, "_connect")
def test_replace_truncate_runs_once_across_batches(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    mock_connect.return_value = conn
    destination = SQLServerDestination()
    config = _config()
    options = SyncOptions(mode="replace")

    first = destination.load([{"id": 1}], config, options)
    second = destination.load([{"id": 2}], config, options)

    assert (first.success, second.success) == (1, 1)
    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    assert sum(statement.startswith("TRUNCATE TABLE") for statement in statements) == 1
    assert sum(statement.startswith("INSERT INTO [dbo].[users]") for statement in statements) == 2
    assert conn.commit.call_count == 2


@pytest.mark.parametrize(
    ("row", "reason"),
    [
        ((1, 1, 0, 0, 1), "referenced by a foreign key"),
        ((1, 0, 1, 0, 1), "has a security policy"),
        ((1, 0, 0, 1, 1), "system-versioned/temporal"),
        ((1, 0, 0, 0, 0), "missing ALTER permission"),
    ],
)
def test_replace_truncate_preflight_names_protection_and_does_not_delete(
    row: tuple[int, ...], reason: str
) -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchone.return_value = row

    with pytest.raises(ValueError, match=reason):
        destination._load_replace(
            conn,
            cur,
            [{"id": 1}],
            ["id"],
            "ignored",
            SyncOptions(mode="replace"),
            _config(),
        )

    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    assert any("HAS_PERMS_BY_NAME" in statement for statement in statements)
    assert not any(statement.startswith("TRUNCATE TABLE") for statement in statements)
    assert not any(statement.startswith("INSERT INTO") for statement in statements)
    conn.commit.assert_not_called()


def test_replace_truncate_preflight_rejects_missing_target() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchone.return_value = None

    with pytest.raises(ValueError, match="target table.*does not exist"):
        destination._validate_replace_truncate(cur, _config())

    assert len(cur.execute.call_args_list) == 1


def test_replace_truncate_preflight_fails_closed_when_metadata_cannot_be_read() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    del conn
    cur.execute.side_effect = PermissionError("catalog permission denied")

    with pytest.raises(ValueError, match="cannot verify.*TRUNCATE TABLE"):
        destination._validate_replace_truncate(cur, _config())


def test_replace_truncate_preflight_rejects_unknown_permission_result() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    del conn
    cur.fetchone.return_value = (1, 0, 0, 0, None)

    with pytest.raises(ValueError, match="could not verify ALTER permission"):
        destination._validate_replace_truncate(cur, _config())


def test_replace_swap_refuses_metadata_that_select_into_would_lose() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchone.side_effect = [(1,), _swap_metadata_row(1, 1, 1, 1, 1, 1, 1)]

    with pytest.raises(
        ValueError, match="constraints, indexes, defaults, identity, table permissions"
    ):
        destination._load_replace_swap(
            conn,
            cur,
            [{"id": 1}],
            ["id"],
            "ignored",
            SyncOptions(mode="replace", replace_strategy="swap"),
            _config(),
        )

    assert not any("SELECT TOP" in str(call.args[0]) for call in cur.execute.call_args_list)
    assert not destination._swap_shadow_created


@pytest.mark.parametrize(
    ("feature_index", "feature"),
    [
        (7, "security predicates/policies"),
        (8, "temporal current/history tables"),
        (9, "memory-optimized tables"),
        (10, "change tracking"),
        (11, "CDC"),
        (12, "replication"),
        (13, "partitioning"),
        (14, "graph tables"),
        (15, "ledger tables"),
        (16, "external/FileTables/FILESTREAM"),
        (17, "data masking"),
        (18, "column encryption"),
        (19, "extended properties"),
        (20, "non-default compression"),
        (22, "filegroup or table options"),
        (23, "individual table owner"),
    ],
)
def test_replace_swap_refuses_each_uncloneable_table_feature(
    feature_index: int, feature: str
) -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    row = [0] * 25
    row[0] = 1
    row[feature_index + 1] = 1
    cur.fetchone.return_value = tuple(row)

    with pytest.raises(ValueError, match=feature):
        destination._validate_replace_swap_metadata(cur, _config())

    assert conn.commit.call_count == 0


def test_replace_swap_metadata_fails_closed_on_incomplete_catalog_row() -> None:
    destination = SQLServerDestination()
    _conn_obj, cur = _connection()
    cur.fetchone.return_value = (1, 0)

    with pytest.raises(ValueError, match="metadata.*incomplete"):
        destination._validate_replace_swap_metadata(cur, _config())


def test_replace_swap_metadata_query_failure_is_reported_as_configuration_error() -> None:
    destination = SQLServerDestination()
    _conn_obj, cur = _connection()
    metadata_error = PermissionError("catalog permission denied")
    cur.execute.side_effect = metadata_error

    with pytest.raises(ValueError, match="cannot verify metadata") as raised:
        destination._validate_replace_swap_metadata_by_name(cur, "dbo", "users", "dbo.users")

    assert raised.value.__cause__ is metadata_error
    cur.fetchone.assert_not_called()


def test_replace_swap_metadata_refuses_full_text_indexes() -> None:
    destination = SQLServerDestination()
    _conn_obj, cur = _connection()
    cur.fetchone.return_value = _swap_metadata_row(
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1
    )

    with pytest.raises(ValueError, match="full-text indexes"):
        destination._validate_replace_swap_metadata(cur, _config())

    query = str(cur.execute.call_args.args[0])
    assert "sys.fulltext_indexes AS fi" in query
    assert "fi.object_id = t.object_id" in query
    assert "is_fulltext_enabled" not in query


def test_replace_swap_schema_fingerprint_contains_column_shape_and_table_options() -> None:
    query = SQLServerDestination._replace_swap_schema_fingerprint_query()

    for column in (
        "c.column_id",
        "c.name",
        "ty.name",
        "c.max_length",
        "c.precision",
        "c.scale",
        "c.is_nullable",
        "c.collation_name",
        "t.lock_escalation",
        "t.lock_on_bulk_load",
        "t.uses_ansi_nulls",
    ):
        assert column in query


def test_replace_swap_schema_drift_is_refused_under_cutover_lock() -> None:
    destination = SQLServerDestination()
    destination._swap_schema_fingerprint = (_swap_schema_fingerprint_row(),)
    _conn_obj, cur = _connection()
    changed = list(_swap_schema_fingerprint_row())
    changed[7] = 8
    cur.fetchall.return_value = [tuple(changed)]

    with pytest.raises(ValueError, match="schema or table options.*changed"):
        destination._validate_replace_swap_schema_fingerprint_by_name(
            cur, "dbo", "users", "dbo.users"
        )


@pytest.mark.parametrize("policy", ["update_only", "create_only"])
def test_match_policy_requires_sqlserver_merge_mode_at_config_validation(policy: str) -> None:
    with pytest.raises(ValidationError, match="requires destination.mode: merge"):
        SyncConfig(
            name="sqlserver_sync",
            model="select 1",
            destination=_config(mode="insert"),
            sync=SyncOptions(match_policy=policy),  # type: ignore[arg-type]
        )


def test_fill_empty_requires_sqlserver_merge_mode_at_config_validation() -> None:
    with pytest.raises(ValidationError, match="needs destination.mode: merge"):
        SyncConfig(
            name="sqlserver_sync",
            model="select 1",
            destination=_config(mode="insert"),
            sync=SyncOptions(write_policy="fill_empty"),
        )


def test_replace_swap_cutover_acquires_schema_lock_before_catalog_checks() -> None:
    destination = SQLServerDestination()
    _conn_obj, cur = _connection()
    cur.fetchone.return_value = (0,)

    destination._lock_swap_tables(cur, "dbo.users", "dbo.users__drt_swap_deadbeef")

    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    assert "lock_escalation" in statements[0]
    assert statements[1].startswith("ALTER TABLE [dbo].[users]")
    assert "LOCK_ESCALATION = TABLE" in statements[1]
    assert statements[2].startswith("ALTER TABLE [dbo].[users__drt_swap_deadbeef]")
    assert "LOCK_ESCALATION = TABLE" in statements[2]
    assert destination._swap_cutover_locked


@pytest.mark.parametrize(("escalation", "name"), [(0, "TABLE"), (1, "DISABLE"), (2, "AUTO")])
def test_replace_swap_copies_live_lock_escalation_to_shadow(escalation: int, name: str) -> None:
    destination = SQLServerDestination()
    _conn_obj, cur = _connection()
    cur.fetchone.return_value = (escalation,)

    destination._lock_swap_tables(cur, "dbo.users", "dbo.users__drt_swap_deadbeef")

    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    assert sum(f"LOCK_ESCALATION = {name}" in statement for statement in statements) == 2


def test_replace_swap_lock_is_noop_when_cutover_lock_is_already_held() -> None:
    destination = SQLServerDestination()
    destination._swap_cutover_locked = True
    _conn_obj, cur = _connection()

    destination._lock_swap_tables(cur, "dbo.users", "dbo.users__drt_swap_deadbeef")

    cur.execute.assert_not_called()
    assert destination._swap_cutover_locked is True


def test_replace_swap_lock_rejects_unknown_lock_escalation() -> None:
    destination = SQLServerDestination()
    _conn_obj, cur = _connection()
    cur.fetchone.return_value = None

    with pytest.raises(ValueError, match="cannot verify lock escalation"):
        destination._lock_swap_tables(cur, "dbo.users", "dbo.users__drt_swap_deadbeef")

    assert cur.execute.call_count == 1
    assert destination._swap_cutover_locked is False


def test_replace_swap_guard_cleanup_rolls_back_then_uses_a_second_transaction() -> None:
    destination = SQLServerDestination()
    destination._swap_shadow_created = True
    destination._swap_shadow_name = "dbo.users__drt_swap_deadbeef"
    conn = MagicMock()
    cleanup_cur = conn.cursor.return_value

    destination._cleanup_swap_shadow_after_guard(
        conn,
        MagicMock(),
        "dbo.users__drt_swap_deadbeef",
    )

    conn.rollback.assert_called_once_with()
    conn.commit.assert_called_once_with()
    cleanup_cur.execute.assert_called_once_with(
        "DROP TABLE IF EXISTS [dbo].[users__drt_swap_deadbeef]"
    )


def test_replace_swap_guard_cleanup_skips_unowned_shadow() -> None:
    destination = SQLServerDestination()
    conn = MagicMock()

    destination._cleanup_swap_shadow_after_guard(conn, MagicMock(), "dbo.users__drt_swap_deadbeef")

    conn.rollback.assert_not_called()
    conn.cursor.assert_not_called()
    conn.commit.assert_not_called()


def test_replace_swap_shadow_cleanup_after_rollback_skips_unowned_shadow() -> None:
    destination = SQLServerDestination()
    conn = MagicMock()

    destination._drop_swap_shadow_after_confirmed_rollback(
        conn, "dbo.users", "dbo.users__drt_swap_deadbeef", "dbo.users__drt_old_deadbeef"
    )

    conn.cursor.assert_not_called()
    conn.commit.assert_not_called()
    conn.rollback.assert_not_called()


def test_replace_swap_shadow_cleanup_commit_failure_is_delivery_unknown() -> None:
    destination = SQLServerDestination()
    destination._swap_shadow_created = True
    destination._swap_shadow_name = "dbo.users__drt_swap_deadbeef"
    conn = MagicMock()
    cleanup_cur = conn.cursor.return_value
    commit_error = RuntimeError("cleanup commit lost")
    conn.commit.side_effect = commit_error

    with pytest.raises(
        DeliveryUnknownError, match="shadow cleanup commit delivery is unknown"
    ) as raised:
        destination._drop_swap_shadow_after_confirmed_rollback(
            conn, "dbo.users", "dbo.users__drt_swap_deadbeef", "dbo.users__drt_old_deadbeef"
        )

    assert raised.value.cause is commit_error
    cleanup_cur.execute.assert_called_once_with(
        "DROP TABLE IF EXISTS [dbo].[users__drt_swap_deadbeef]"
    )
    cleanup_cur.close.assert_called_once_with()
    conn.close.assert_called_once_with()


def test_replace_swap_refuses_missing_target_before_creating_shadow() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchone.side_effect = [(1,), None]

    with pytest.raises(ValueError, match="requires an existing target table"):
        destination._load_replace_swap(
            conn,
            cur,
            [{"id": 1}],
            ["id"],
            "ignored",
            SyncOptions(mode="replace", replace_strategy="swap"),
            _config(),
        )

    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    assert not any(statement.startswith("DROP TABLE") for statement in statements)
    assert not any("SELECT TOP (0)" in statement for statement in statements)
    assert not destination._swap_shadow_created


def test_replace_swap_leaves_deterministic_shadow_name_alone() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchone.side_effect = [(1,), _swap_metadata_row()]
    _set_swap_staging_fetchall(cur)

    destination._load_replace_swap(
        conn,
        cur,
        [{"id": 1}],
        ["id"],
        "ignored",
        SyncOptions(mode="replace", replace_strategy="swap"),
        _config(),
    )

    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    assert not any(
        statement == "DROP TABLE IF EXISTS [dbo].[users__drt_swap]" for statement in statements
    )
    assert any("users__drt_swap_" in statement for statement in statements)
    assert destination._swap_schema_fingerprint == (_swap_schema_fingerprint_row(),)


def test_replace_swap_refuses_sql_expression_dependency_before_staging() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchone.side_effect = [(1,), _swap_metadata_row()]
    cur.fetchall.side_effect = [[], [("dbo", "users_view", "VIEW")]]

    with pytest.raises(ValueError, match="referenced by.*users_view.*truncate"):
        destination._load_replace_swap(
            conn,
            cur,
            [{"id": 1}],
            ["id"],
            "ignored",
            SyncOptions(mode="replace", replace_strategy="swap"),
            _config(),
        )

    assert not any("SELECT TOP (0)" in str(call.args[0]) for call in cur.execute.call_args_list)


def test_replace_swap_skip_restores_first_batch_shadow_after_rollback() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchone.side_effect = [(1,), _swap_metadata_row()]
    _set_swap_staging_fetchall(cur)

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("INSERT") and params == (2,):
            raise DataError(245, "conversion failed")

    cur.execute.side_effect = execute
    result = destination._load_replace_swap(
        conn,
        cur,
        [{"id": 1}, {"id": 2}],
        ["id"],
        "ignored",
        SyncOptions(mode="replace", replace_strategy="swap", on_error="skip"),
        _config(),
    )

    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    shadow = destination._swap_shadow_name
    assert shadow is not None
    quoted_shadow = bracket_quote_ident(shadow)
    restore = f"SELECT TOP (0) * INTO {quoted_shadow} FROM [dbo].[users]"
    assert statements.count(f"DROP TABLE IF EXISTS {quoted_shadow}") == 1
    assert statements.count(restore) == 2
    assert (result.success, result.failed) == (1, 1)
    assert result.row_errors[0].batch_index == 1
    assert destination._swap_shadow_created
    assert not any("DROP TABLE IF EXISTS [dbo].[users]" in statement for statement in statements)


def test_replace_swap_skip_preserves_preexisting_shadow_after_rollback() -> None:
    destination = SQLServerDestination()
    destination._swap_shadow_created = True
    destination._swap_table = "dbo.users"
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("INSERT") and params == (2,):
            raise DataError(245, "conversion failed")

    cur.execute.side_effect = execute
    result = destination._load_replace_swap(
        conn,
        cur,
        [{"id": 1}, {"id": 2}],
        ["id"],
        "ignored",
        SyncOptions(mode="replace", replace_strategy="swap", on_error="skip"),
        _config(),
    )

    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    assert (result.success, result.failed) == (1, 1)
    assert not any(statement.startswith("DROP TABLE") for statement in statements)
    assert not any(statement.startswith("SELECT TOP (0)") for statement in statements)
    assert destination._swap_shadow_created
    assert destination._swap_table == "dbo.users"


def test_replace_swap_fail_mode_drops_partial_shadow_and_resets_state() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.fetchone.side_effect = [(1,), _swap_metadata_row()]
    _set_swap_staging_fetchall(cur)

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("INSERT"):
            raise DataError(245, "conversion failed")

    cur.execute.side_effect = execute
    result = destination._load_replace_swap(
        conn,
        cur,
        [{"id": 1}, {"id": 2}],
        ["id"],
        "ignored",
        SyncOptions(mode="replace", replace_strategy="swap"),
        _config(),
    )

    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    assert result.success == 0
    assert result.failed == 2
    assert (
        sum(
            statement.startswith("DROP TABLE IF EXISTS [dbo].[users__drt_swap_")
            for statement in statements
        )
        == 1
    )
    assert not destination._swap_shadow_created
    assert destination._swap_table is None
    assert conn.commit.call_count == 1


@pytest.mark.parametrize(
    ("method_name", "relation_length", "message"),
    [
        ("_shadow_name", 110, "shadow table name exceeds 128"),
        ("_old_name", 111, "old table name exceeds 128"),
    ],
)
def test_replace_swap_rejects_overlong_transient_table_names(
    method_name: str, relation_length: int, message: str
) -> None:
    destination = SQLServerDestination()

    with pytest.raises(ValueError, match=message):
        getattr(destination, method_name)("dbo." + "x" * relation_length)


def test_replace_swap_refuses_preexisting_old_table_and_keeps_objects() -> None:
    destination = SQLServerDestination()
    conn = _SwapConnection(old_exists=True)
    destination._swap_shadow_created = True
    destination._swap_shadow_name = conn.catalog.shadow

    with pytest.raises(ValueError, match="old table 'dbo.users__drt_old_deadbeef' already exists"):
        destination._complete_swap(
            conn,
            conn.cursor(),
            "dbo.users",
            "dbo.users__drt_swap_deadbeef",
        )

    assert conn.catalog.working == conn.catalog.committed
    assert conn.catalog.working["dbo.users"] == "live rows"
    assert conn.catalog.working["dbo.users__drt_old_deadbeef"] == "leftover rows"
    assert conn.rollback_count == 1
    assert conn.commit_count == 1
    assert not any("sp_rename" in statement for statement in conn.catalog.execute_calls)


def test_replace_swap_old_table_error_survives_rollback_failure() -> None:
    destination = SQLServerDestination()
    conn = _SwapConnection(old_exists=True, fail_rollback=True)
    destination._swap_shadow_created = True
    destination._swap_shadow_name = conn.catalog.shadow

    with pytest.raises(DeliveryUnknownError, match="rollback delivery is unknown"):
        destination._complete_swap(
            conn,
            conn.cursor(),
            "dbo.users",
            "dbo.users__drt_swap_deadbeef",
        )

    assert conn.rollback_count == 1
    assert not any("sp_rename" in statement for statement in conn.catalog.execute_calls)


def test_replace_swap_rename_failure_rolls_back_without_reporting_success() -> None:
    destination = SQLServerDestination()
    conn = _SwapConnection(fail_rename_on=2)
    destination._swap_shadow_created = True
    destination._swap_shadow_name = conn.catalog.shadow

    with pytest.raises(RuntimeError, match="shadow rename failed"):
        destination._complete_swap(
            conn,
            conn.cursor(),
            "dbo.users",
            "dbo.users__drt_swap_deadbeef",
        )

    assert conn.catalog.working == conn.catalog.committed
    assert conn.catalog.working["dbo.users"] == "live rows"
    assert "dbo.users__drt_swap_deadbeef" not in conn.catalog.working
    assert conn.rollback_count == 1
    assert conn.commit_count == 1


def test_replace_swap_rename_error_survives_rollback_failure() -> None:
    destination = SQLServerDestination()
    conn = _SwapConnection(fail_rename_on=1, fail_rollback=True)
    destination._swap_shadow_created = True
    destination._swap_shadow_name = conn.catalog.shadow

    with pytest.raises(DeliveryUnknownError, match="rollback delivery is unknown"):
        destination._complete_swap(
            conn,
            conn.cursor(),
            "dbo.users",
            "dbo.users__drt_swap_deadbeef",
        )

    assert conn.rollback_count == 1
    assert conn.commit_count == 0
    assert conn.catalog.working["dbo.users"] == "live rows"


def test_replace_swap_cleanup_delivery_unknown_is_not_masked_after_rollback() -> None:
    destination = SQLServerDestination()
    conn = _SwapConnection()
    destination._swap_shadow_created = True
    destination._swap_shadow_name = conn.catalog.shadow
    cutover_error = RuntimeError("cutover failed")
    cleanup_error = DeliveryUnknownError(
        "cleanup delivery unknown", cause=RuntimeError("commit lost"), attempt=1
    )

    with (
        patch.object(destination, "_lock_swap_tables", side_effect=cutover_error),
        patch.object(
            destination, "_drop_swap_shadow_after_confirmed_rollback", side_effect=cleanup_error
        ) as cleanup,
        pytest.raises(DeliveryUnknownError) as raised,
    ):
        destination._complete_swap(
            conn,
            conn.cursor(),
            "dbo.users",
            "dbo.users__drt_swap_deadbeef",
        )

    assert raised.value is cleanup_error
    cleanup.assert_called_once_with(
        conn, "dbo.users", "dbo.users__drt_swap_deadbeef", "dbo.users__drt_old_deadbeef"
    )
    assert conn.catalog.working == conn.catalog.committed
    assert conn.catalog.working["dbo.users"] == "live rows"
    assert conn.catalog.working[conn.catalog.shadow] == "replacement rows"
    assert not any("DROP TABLE" in statement for statement in conn.catalog.execute_calls)


def test_replace_swap_cleanup_failure_after_rollback_preserves_table_objects() -> None:
    destination = SQLServerDestination()
    conn = _SwapConnection()
    destination._swap_shadow_created = True
    destination._swap_shadow_name = conn.catalog.shadow
    cutover_error = RuntimeError("cutover failed")
    cleanup_error = RuntimeError("shadow cleanup failed")

    with (
        patch.object(destination, "_lock_swap_tables", side_effect=cutover_error),
        patch.object(
            destination, "_drop_swap_shadow_after_confirmed_rollback", side_effect=cleanup_error
        ) as cleanup,
        pytest.raises(
            RuntimeError, match="cutover rolled back, but cleanup of this run's shadow"
        ) as raised,
    ):
        destination._complete_swap(
            conn,
            conn.cursor(),
            "dbo.users",
            "dbo.users__drt_swap_deadbeef",
        )

    assert raised.value.__cause__ is cleanup_error
    cleanup.assert_called_once()
    assert conn.catalog.working == conn.catalog.committed
    assert conn.catalog.working["dbo.users"] == "live rows"
    assert conn.catalog.working[conn.catalog.shadow] == "replacement rows"
    assert not any("DROP TABLE" in statement for statement in conn.catalog.execute_calls)


def test_replace_swap_failed_old_drop_rolls_cutover_back() -> None:
    destination = SQLServerDestination()
    conn = _SwapConnection(fail_cleanup=True)
    destination._swap_shadow_created = True
    destination._swap_shadow_name = conn.catalog.shadow

    with pytest.raises(RuntimeError, match="old-table cleanup failed"):
        destination._complete_swap(
            conn,
            conn.cursor(),
            "dbo.users",
            "dbo.users__drt_swap_deadbeef",
        )

    assert conn.commit_count == 1
    assert conn.catalog.committed["dbo.users"] == "live rows"
    assert "dbo.users__drt_old_deadbeef" not in conn.catalog.working
    assert "dbo.users__drt_swap_deadbeef" not in conn.catalog.committed


def test_replace_swap_unknown_cutover_commit_does_not_cleanup_and_names_every_table() -> None:
    destination = SQLServerDestination()
    conn = _SwapConnection(fail_commit=True)
    destination._swap_shadow_created = True
    destination._swap_shadow_name = conn.catalog.shadow

    with pytest.raises(DeliveryUnknownError) as raised:
        destination._complete_swap(
            conn,
            conn.cursor(),
            "dbo.users",
            "dbo.users__drt_swap_deadbeef",
        )

    message = str(raised.value)
    assert "dbo.users" in message
    assert "dbo.users__drt_swap_deadbeef" in message
    assert "dbo.users__drt_old_deadbeef" in message
    assert not any(
        statement == "DROP TABLE IF EXISTS [dbo].[users__drt_swap_deadbeef]"
        for statement in conn.catalog.execute_calls
    )


def test_replace_swap_uses_quoted_sp_rename_without_begin_transaction() -> None:
    destination = SQLServerDestination()
    load_conn, load_cur = _connection()
    load_cur.fetchone.side_effect = [(1,), _swap_metadata_row()]
    _set_swap_staging_fetchall(load_cur)
    config = _config(table="dbo.weird]name")
    options = SyncOptions(mode="replace", replace_strategy="swap")
    destination._load_replace_swap(
        load_conn,
        load_cur,
        [{"id": 1}],
        ["id"],
        "ignored",
        options,
        config,
    )

    finalize_conn, finalize_cur = _connection()
    finalize_cur.fetchone.side_effect = [(1,), _swap_metadata_row(), (None,)]
    finalize_cur.fetchall.side_effect = [[_swap_schema_fingerprint_row()], []]
    with patch.object(destination, "_dialect_connect", return_value=finalize_conn):
        destination.finalize_sync(config, options)

    statements = [str(call.args[0]) for call in finalize_cur.execute.call_args_list]
    rename_statements = [statement for statement in statements if "sp_rename" in statement]
    assert len(rename_statements) == 2
    assert "N'[dbo].[weird]]name]'" in rename_statements[0]
    assert re.search(r"@newname = N'weird\]name__drt_old_[0-9a-f]{8}'", rename_statements[0])
    assert re.search(r"N'\[dbo\]\.\[weird\]\]name__drt_swap_[0-9a-f]{8}\]'", rename_statements[1])
    assert not any("BEGIN TRANSACTION" in statement.upper() for statement in statements)
    assert not destination._swap_shadow_created


@pytest.mark.parametrize(
    "managed", [{"manage_table": True}, {"on_schema_change": "append_new_columns"}]
)
def test_replace_rejects_managed_tables(managed: dict[str, Any]) -> None:
    """Managed DDL would commit before the replace safety check can refuse."""
    destination = _config(**managed)
    with pytest.raises(ValidationError, match="not supported with sync.mode: replace yet"):
        SyncConfig(
            name="sqlserver_sync",
            model="select 1",
            destination=destination,
            sync=SyncOptions(mode="replace"),
        )


def test_table_helpers_and_key_only_sql() -> None:
    config = _config(table="users")
    destination = SQLServerDestination()

    assert _split_table("users", "dbo") == ("dbo", "users")
    assert destination.get_table_name(config) == "dbo.users"
    assert destination._table_ident(config) == "[dbo].[users]"
    assert destination._qualify_ident("dbo.users") == "[dbo].[users]"
    assert destination._mirror_table_ident(config) == "dbo.users"
    assert destination._build_update_sql("dbo.users", [], ["id"]) == (
        "UPDATE [dbo].[users] WITH (UPDLOCK, HOLDLOCK) SET [id] = [id] WHERE [id] = %s"
    )
    with pytest.raises(ValueError, match="positive"):
        destination._rows_per_statement(0)
    with pytest.raises(ValueError, match="no columns"):
        destination._build_insert_sql("dbo.users", [])
    with pytest.raises(ValueError, match="require upsert_key"):
        destination._build_update_sql("dbo.users", ["name"], [])
    with pytest.raises(ValueError, match="three- and four-part"):
        _split_table("a.b.c", "dbo")


def test_execute_test_query_and_row_count_close_connections() -> None:
    conn, cur = _connection()
    cur.fetchone.side_effect = [(7,), None]
    destination = SQLServerDestination()
    config = _config()
    with patch.object(destination, "_connect", return_value=conn):
        assert destination.execute_test_query(config, "SELECT 7") == 7
        assert destination.get_row_count(config) == 0
    assert cur.execute.call_args_list[0].args == ("SELECT 7",)
    assert cur.execute.call_args_list[1].args == ("SELECT COUNT(*) FROM [dbo].[users]",)
    assert conn.close.call_count == 2


def test_connect_rejects_unresolved_host_and_database() -> None:
    with pytest.raises(ValueError, match="host could not be resolved"):
        with patch.dict("os.environ", {}, clear=True):
            SQLServerDestination._connect(_config(host=None, host_env="MISSING_HOST"))
    with pytest.raises(ValueError, match="database could not be resolved"):
        with patch.dict("os.environ", {}, clear=True):
            SQLServerDestination._connect(_config(database=None, database_env="MISSING_DATABASE"))


def test_load_empty_batch_does_not_connect() -> None:
    destination = SQLServerDestination()
    with patch.object(destination, "_connect") as connect:
        result = destination.load([], _config(), SyncOptions())
    assert result.success == 0
    connect.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_insert_handles_contiguous_record_signatures(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1, "name": "Ada"}, {"id": 2}], _config(), SyncOptions()
    )
    statements = [call.args[0] for call in cur.execute.call_args_list]
    assert result.success == 2
    assert statements == [
        SQLServerDestination._generated_always_type_support_query(),
        SQLServerDestination._writable_columns_query(),
        "INSERT INTO [dbo].[users] ([id], [name]) VALUES (%s, %s)",
        "INSERT INTO [dbo].[users] ([id]) VALUES (%s)",
    ]
    assert [call.args[1] for call in cur.execute.call_args_list[2:]] == [(1, "Ada"), (2,)]


@patch.object(SQLServerDestination, "_connect")
def test_commit_failure_rolls_back_and_is_reraised(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    conn.commit.side_effect = RuntimeError("commit failed")
    mock_connect.return_value = conn
    with pytest.raises(DeliveryUnknownError) as exc_info:
        SQLServerDestination().load([{"id": 1}], _config(), SyncOptions())
    assert isinstance(exc_info.value.cause, RuntimeError)
    assert str(exc_info.value.cause) == "commit failed"
    conn.rollback.assert_called_once()


@patch.object(SQLServerDestination, "_connect")
def test_keyed_commit_failure_is_delivery_unknown(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    conn.commit.side_effect = RuntimeError("commit failed")
    mock_connect.return_value = conn

    with pytest.raises(DeliveryUnknownError) as exc_info:
        SQLServerDestination().load(
            [{"id": 1}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(),
        )

    assert str(exc_info.value.cause) == "commit failed"
    conn.rollback.assert_called_once()


@patch.object(SQLServerDestination, "_connect")
def test_case_insensitive_collation_rejects_case_and_trailing_space_duplicates(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [("id", "nvarchar", 0, 0, 0)],
        [("pk_users", "id")],
        [("id", "Latin1_General_100_CI_AS")],
    ]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="duplicate at record 1"):
        SQLServerDestination().load(
            [{"id": "Ada"}, {"id": "ada "}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(),
        )

    assert cur.execute.call_args_list[3].args == (
        "SELECT column_name, COLLATION_NAME FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE table_schema = %s AND table_name = %s AND column_name IN (%s)",
        ("dbo", "users", "id"),
    )
    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_missing_key_collation_metadata_fails_closed(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [("tenant_id", "int", 0, 0, 0), ("user_id", "nvarchar", 0, 0, 0)],
        [("pk_users", "tenant_id"), ("pk_users", "user_id")],
        [("tenant_id", None)],
    ]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="could not read collation metadata.*user_id"):
        SQLServerDestination().load(
            [{"tenant_id": 7, "user_id": "Ada"}],
            _config(mode="merge", upsert_key=["tenant_id", "user_id"]),
            SyncOptions(),
        )

    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_case_sensitive_collation_still_ignores_trailing_spaces(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [("id", "nvarchar", 0, 0, 0)],
        [("pk_users", "id")],
        [("id", "Latin1_General_100_CS_AS")],
    ]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="duplicate at record 1"):
        SQLServerDestination().load(
            [{"id": "Ada"}, {"id": "Ada "}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(),
        )

    conn.commit.assert_not_called()


@pytest.mark.parametrize("collation", ["Latin1_General_100_CI_AS", "Latin1_General_100_CS_AS"])
@patch.object(SQLServerDestination, "_connect")
def test_non_ascii_non_binary_string_keys_fail_closed(
    mock_connect: MagicMock, collation: str
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [("id", "nvarchar", 0, 0, 0)],
        [("pk_users", "id")],
        [("id", collation)],
    ]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="non-binary collation.*non-ASCII"):
        SQLServerDestination().load(
            [{"id": "Åda"}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(),
        )

    conn.commit.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_non_ascii_binary_string_keys_are_allowed(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [("id", "nvarchar", 0, 0, 0)],
        [("pk_users", "id")],
        [("id", "Latin1_General_100_BIN2")],
    ]
    mock_connect.return_value = conn

    result = SQLServerDestination().load(
        [{"id": "Åda"}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(),
    )

    assert result.success == 1
    conn.commit.assert_called_once()


@patch.object(SQLServerDestination, "_connect")
def test_merge_key_only_update_and_missing_output_key(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    cur.rowcount = 1
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1}], _config(mode="merge", upsert_key=["id"]), SyncOptions()
    )
    assert result.success == 1
    assert cur.execute.call_args.args == (
        "UPDATE [dbo].[users] WITH (UPDLOCK, HOLDLOCK) SET [id] = [id] WHERE [id] = %s",
        (1,),
    )
    with pytest.raises(ValueError, match="missing from the model output"):
        SQLServerDestination()._load_upsert(
            conn,
            cur,
            [{"name": "Ada"}],
            ["name"],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(),
        )


@patch.object(SQLServerDestination, "_connect")
def test_merge_on_error_skip_recovers_and_commits(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    cur.rowcount = 0
    calls = 0

    def execute(statement: str, params: Any = None) -> None:
        nonlocal calls
        calls += 1
        if statement.startswith("INSERT") and params == (2, "bad"):
            raise RuntimeError("constraint violation")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1, "name": "ok"}, {"id": 2, "name": "bad"}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(on_error="skip"),
    )
    assert result.success == 1
    assert result.failed == 1
    assert result.row_errors[0].error_message == "constraint violation"
    assert calls > 0
    assert conn.commit.called
    assert [call.args[0] for call in cur.execute.call_args_list] == [
        SQLServerDestination._generated_always_type_support_query(),
        SQLServerDestination._writable_columns_query(),
        SQLServerDestination._merge_constraint_query(),
        "SELECT column_name, COLLATION_NAME FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE table_schema = %s AND table_name = %s AND column_name IN (%s)",
        "SET NOCOUNT OFF",
        "UPDATE [dbo].[users] WITH (UPDLOCK, HOLDLOCK) SET [name] = %s WHERE [id] = %s",
        "INSERT INTO [dbo].[users] ([id], [name]) VALUES (%s, %s)",
        "UPDATE [dbo].[users] WITH (UPDLOCK, HOLDLOCK) SET [name] = %s WHERE [id] = %s",
        "INSERT INTO [dbo].[users] ([id], [name]) VALUES (%s, %s)",
        "UPDATE [dbo].[users] WITH (UPDLOCK, HOLDLOCK) SET [name] = %s WHERE [id] = %s",
        "INSERT INTO [dbo].[users] ([id], [name]) VALUES (%s, %s)",
        "UPDATE [dbo].[users] WITH (UPDLOCK, HOLDLOCK) SET [name] = %s WHERE [id] = %s",
        "INSERT INTO [dbo].[users] ([id], [name]) VALUES (%s, %s)",
    ]
    assert conn.rollback.call_count == 2
    assert conn.commit.call_count == 1


@patch.object(SQLServerDestination, "_connect")
def test_merge_skip_replays_key_serialization_failures_row_by_row(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [("id", "int", 0, 0, 0)],
        [("pk_users", "id")],
        [("id", None)],
    ]
    persisted: list[int] = []
    committed: list[list[int]] = []

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("UPDATE"):
            assert params is not None
            persisted.append(params[-1])
            cur.rowcount = 1

    cur.execute.side_effect = execute
    conn.rollback.side_effect = persisted.clear
    conn.commit.side_effect = lambda: committed.append(persisted.copy())
    mock_connect.return_value = conn

    def serialize(value: Any, column: str, config: Any, schema: Any) -> Any:
        del config, schema
        if column == "id" and value == 2:
            raise RuntimeError("key serialization failed")
        return value

    with patch("drt.destinations.sqlserver._serialize_config_value", side_effect=serialize):
        result = SQLServerDestination().load(
            [{"id": 1}, {"id": 2}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(on_error="skip"),
        )

    assert result.success == 1
    assert result.failed == 1
    assert committed == [[1]]
    assert conn.rollback.call_count == 2


@patch.object(SQLServerDestination, "_connect")
def test_merge_constraint_is_revalidated_for_each_load(mock_connect: MagicMock) -> None:
    first_conn, first_cur = _connection()
    first_cur.fetchall.side_effect = [
        [("id", "int", 0, 0, 0)],
        [("pk_users", "id")],
        [("id", None)],
    ]
    second_conn, second_cur = _connection()
    second_cur.fetchall.side_effect = [
        [("id", "int", 0, 0, 0)],
        [],
    ]
    mock_connect.side_effect = [first_conn, second_conn]
    config = _config(mode="merge", upsert_key=["id"])
    destination = SQLServerDestination()

    assert destination.load([{"id": 1}], config, SyncOptions()).success == 1

    with pytest.raises(ValueError, match="requires a PRIMARY KEY or UNIQUE constraint"):
        destination.load([{"id": 2}], config, SyncOptions())
    assert second_conn.commit.call_count == 0


@patch.object(SQLServerDestination, "_connect")
def test_merge_on_error_fail_rolls_back_and_aborts(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("UPDATE"):
            raise RuntimeError("constraint violation")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn
    result = SQLServerDestination().load(
        [{"id": 1, "name": "bad"}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(on_error="fail"),
    )
    assert result.success == 0
    assert result.failed == 1
    conn.rollback.assert_called_once()


@patch.object(SQLServerDestination, "_connect")
def test_merge_skip_replay_rollback_failure_is_delivery_unknown(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("UPDATE"):
            raise RuntimeError("bad row")

    cur.execute.side_effect = execute
    conn.rollback.side_effect = [None, RuntimeError("rollback failed")]
    mock_connect.return_value = conn
    with pytest.raises(DeliveryUnknownError) as exc_info:
        SQLServerDestination().load(
            [{"id": 1, "name": "bad"}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(on_error="skip"),
        )
    assert str(exc_info.value.cause) == "rollback failed"
    assert conn.close.called
    assert conn.commit.call_count == 0


@patch.object(SQLServerDestination, "_connect")
def test_skip_replay_lost_connection_is_delivery_unknown(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    calls = 0

    def execute(statement: str, params: Any = None) -> None:
        nonlocal calls
        if statement.startswith("INSERT"):
            calls += 1
            if calls == 1:
                raise RuntimeError("bad row")
            raise ConnectionError("connection reset")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn
    with pytest.raises(DeliveryUnknownError) as exc_info:
        SQLServerDestination().load([{"id": 1}], _config(), SyncOptions(on_error="skip"))
    assert str(exc_info.value.cause) == "connection reset"
    assert conn.close.called


@patch.object(SQLServerDestination, "_connect")
def test_skip_replay_commit_failure_is_delivery_unknown(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("INSERT") and params == (2,):
            raise RuntimeError("bad row")

    cur.execute.side_effect = execute
    conn.commit.side_effect = RuntimeError("commit failed")
    mock_connect.return_value = conn
    with pytest.raises(DeliveryUnknownError) as exc_info:
        SQLServerDestination().load(
            [{"id": 1}, {"id": 2}, {"id": 3}], _config(), SyncOptions(on_error="skip")
        )
    assert str(exc_info.value.cause) == "commit failed"
    assert conn.close.called
    assert [call.args[1] for call in cur.execute.call_args_list[2:]] == [(1,), (2,), (1,)]
    assert conn.rollback.call_count == 2


def test_reset_connection_swallows_rollback_and_close_failures() -> None:
    conn = MagicMock()
    conn.rollback.side_effect = RuntimeError("rollback cleanup failed")
    conn.close.side_effect = RuntimeError("close cleanup failed")

    SQLServerDestination._reset_connection(conn)

    conn.rollback.assert_called_once()
    assert conn.close.called


def test_delivery_unknown_swallows_rollback_cleanup_failure() -> None:
    conn = MagicMock()
    conn.rollback.side_effect = RuntimeError("rollback cleanup failed")
    cause = RuntimeError("commit failed")

    with pytest.raises(DeliveryUnknownError) as exc_info:
        SQLServerDestination._raise_delivery_unknown(conn, cause)

    assert exc_info.value.cause is cause
    conn.rollback.assert_called_once()
    assert conn.close.called


@patch.object(SQLServerDestination, "_connect")
def test_insert_batch_rollback_failure_is_delivery_unknown(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        del params
        if statement.startswith("INSERT"):
            raise RuntimeError("bad row")

    cur.execute.side_effect = execute
    conn.rollback.side_effect = RuntimeError("rollback failed")
    mock_connect.return_value = conn

    with pytest.raises(DeliveryUnknownError) as exc_info:
        SQLServerDestination().load([{"id": 1}], _config(), SyncOptions(on_error="skip"))

    assert str(exc_info.value.cause) == "rollback failed"
    assert [call.args[0] for call in cur.execute.call_args_list[2:]] == [
        "INSERT INTO [dbo].[users] ([id]) VALUES (%s)"
    ]
    assert conn.close.called


@patch.object(SQLServerDestination, "_connect")
def test_merge_batch_rollback_failure_is_delivery_unknown(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        del params
        if statement.startswith("UPDATE"):
            raise RuntimeError("bad row")

    cur.execute.side_effect = execute
    conn.rollback.side_effect = RuntimeError("rollback failed")
    mock_connect.return_value = conn

    with pytest.raises(DeliveryUnknownError) as exc_info:
        SQLServerDestination().load(
            [{"id": 1, "name": "bad"}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(on_error="skip"),
        )

    assert str(exc_info.value.cause) == "rollback failed"
    assert cur.execute.call_args_list[-1].args[0].startswith("UPDATE")
    assert conn.close.called


@patch.object(SQLServerDestination, "_connect")
def test_merge_replay_connection_loss_is_delivery_unknown_and_stops(
    mock_connect: MagicMock,
) -> None:
    conn, cur = _connection()
    update_calls = 0

    class InterfaceError(Exception):
        pass

    def execute(statement: str, params: Any = None) -> None:
        nonlocal update_calls
        if not statement.startswith("UPDATE"):
            return
        assert params is not None
        update_calls += 1
        if params[-1] == 2:
            if update_calls == 2:
                raise RuntimeError("bad row")
            raise InterfaceError("driver connection lost")

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    with pytest.raises(DeliveryUnknownError) as exc_info:
        SQLServerDestination().load(
            [{"id": 1, "name": "ok"}, {"id": 2, "name": "bad"}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(on_error="skip"),
        )

    assert str(exc_info.value.cause) == "driver connection lost"
    assert update_calls == 4
    assert conn.commit.call_count == 1
    assert conn.rollback.call_count == 2
    assert conn.close.called


def test_skip_empty_insert_batch_commits_without_statements() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()

    result = destination._load_insert_records(
        conn, cur, [], [], _config(), SyncOptions(on_error="skip")
    )

    assert (result.success, result.failed, len(result.row_errors)) == (0, 0, 0)
    cur.execute.assert_not_called()
    conn.commit.assert_called_once()


def test_skip_empty_merge_batch_commits_without_statements() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()

    result = destination._load_upsert(
        conn,
        cur,
        [],
        [],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(on_error="skip"),
    )

    assert (result.success, result.failed, len(result.row_errors)) == (0, 0, 0)
    assert not any(
        call.args[0].startswith(("INSERT", "UPDATE")) for call in cur.execute.call_args_list
    )
    conn.commit.assert_called_once()


def test_replace_and_swap_helpers_are_implemented() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    assert destination._supports_runtime_delete_guards() is True
    shadow = destination._shadow_name("dbo.users")
    assert re.fullmatch(r"dbo\.users__drt_swap_[0-9a-f]{8}", shadow)
    old = destination._old_name("dbo.users", shadow)
    assert re.fullmatch(r"dbo\.users__drt_old_[0-9a-f]{8}", old)
    assert destination._build_drop_table("dbo.shadow") == "DROP TABLE IF EXISTS [dbo].[shadow]"
    assert destination._build_swap_delete_count("dbo.target", "dbo.shadow", ["id"]) == (
        "SELECT COUNT(*) FROM [dbo].[target]"
    )


@pytest.mark.parametrize("case", ["duplicate key", "NULL key"])
def test_replace_swap_guard_fails_closed_for_non_unique_or_null_keys(case: str) -> None:
    del case
    destination = SQLServerDestination()
    destination._swap_shadow_created = True
    destination._swap_table = "dbo.users"
    destination._swap_shadow_name = "dbo.users__drt_swap_deadbeef"
    conn = MagicMock()
    cur = conn.cursor.return_value
    last_statement = ""

    def execute(statement: str, params: Any = None) -> None:
        del params
        nonlocal last_statement
        last_statement = statement

    def fetchone() -> tuple[int]:
        # A key anti-join sees no missing key for the duplicate/NULL fixtures;
        # a conservative row count must see the two live rows.
        return (0,) if "NOT EXISTS" in last_statement else (2,)

    cur.execute.side_effect = execute
    cur.fetchone.side_effect = fetchone
    options = SyncOptions(
        mode="replace",
        replace_strategy="swap",
        guards={"max_deletes": 1},  # type: ignore[arg-type]
    )

    with (
        patch.object(destination, "_dialect_connect", return_value=conn),
        patch.object(destination, "_lock_swap_tables"),
        patch.object(destination, "_complete_swap") as complete_swap,
        pytest.raises(GuardTripped),
    ):
        destination.finalize_sync(_config(upsert_key=["id"]), options)

    complete_swap.assert_not_called()


@patch.object(SQLServerDestination, "_connect")
def test_mirror_fails_before_connect(mock_connect: MagicMock) -> None:
    with pytest.raises(ValueError, match="supports only.*strategy"):
        SQLServerDestination().load(
            [{"id": 1}],
            _config(mode="merge", upsert_key=["id"]),
            SyncOptions(mode="mirror", mirror=MirrorConfig(strategy="tracked")),
        )
    mock_connect.assert_not_called()


def test_insert_failure_and_commit_failure_paths() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.execute.side_effect = RuntimeError("bad insert")
    failed = destination._load_insert_records(
        conn, cur, [{"id": 1}], ["id"], _config(), SyncOptions(on_error="fail")
    )
    assert failed.success == 0
    assert failed.failed == 1

    conn, cur = _connection()
    conn.commit.side_effect = RuntimeError("commit failed")
    with pytest.raises(DeliveryUnknownError) as exc_info:
        destination._load_insert_records(conn, cur, [{"id": 1}], ["id"], _config(), SyncOptions())
    assert str(exc_info.value.cause) == "commit failed"
    conn.rollback.assert_called_once()


def test_mirror_delete_validation_and_positive_predicate() -> None:
    destination = SQLServerDestination()
    statement, params = destination._build_mirror_delete(
        "dbo.users", ["id", "region"], [(1, "eu")], negate=False
    )
    assert "NOT EXISTS" not in statement
    assert "EXISTS" in statement
    assert params == (1, "eu")
    count, count_params = destination._build_mirror_count(
        "dbo.users", ["id"], [(1,)], baseline=True
    )
    assert count.startswith("SELECT COUNT(*) FROM")
    assert count_params == (1,)
    with pytest.raises(ValueError, match="at least one"):
        destination._build_mirror_delete("dbo.users", ["id"], [])
    with pytest.raises(ValueError, match="2000-parameter"):
        destination._build_mirror_delete("dbo.users", ["id"], [(i,) for i in range(2001)])


def test_managed_ddl_errors_are_actionable_and_redacted() -> None:
    destination = SQLServerDestination()
    conn, cur = _connection()
    cur.execute.side_effect = RuntimeError("password=super-secret host=db.internal")
    with pytest.raises(RuntimeError) as exc_info:
        destination._execute_managed_ddl(conn, cur, "CREATE TABLE", "CREATE", "dbo.users")
    message = str(exc_info.value)
    assert "super-secret" not in message
    assert "password=« redacted »" in message
    assert "host=« redacted »" in message
    conn.rollback.assert_called_once()

    conn, cur = _connection()
    cur.execute.side_effect = PermissionError("not allowed")
    with pytest.raises(RuntimeError, match="Grant ALTER"):
        destination._execute_managed_ddl(
            conn, cur, "ALTER TABLE", "ALTER", "dbo.users", column="new"
        )


def test_reset_write_state_clears_generated_columns_and_mirror_state() -> None:
    destination = SQLServerDestination()
    destination._managed_generated_columns = {"stamp"}
    destination._mirror_stage_table = "dbo.old_stage"
    destination._mirror_aborted = True
    conn, cur = _connection()
    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        destination.reset_write_state(_config(), SyncOptions())
    assert destination._managed_generated_columns == set()
    assert destination._mirror_stage_table is None
    assert destination._mirror_aborted is False
    assert cur.execute.call_args.args[0] == "DROP TABLE IF EXISTS [dbo].[old_stage]"


def test_mirror_destination_finalize_uses_delete_sql_and_commits() -> None:
    destination = SQLServerDestination()
    destination._mirror_stage_table = "dbo.users__drt_mirror_keys_run"
    conn, cur = _connection()
    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        destination._finalize_mirror(
            _config(mode="merge", upsert_key=["id"]), SyncOptions(mode="mirror")
        )
    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    assert any("NOT EXISTS" in statement for statement in statements)
    assert conn.commit.called


class _FakeDriverError(Exception):
    """Stands in for pymssql errors, which carry a numeric code in args[0]."""


class _FakeOperationalError(_FakeDriverError):
    pass


@pytest.mark.parametrize("number", [245, 515, 547, 2601, 2627, 2628, 8115, 8152])
def test_row_level_server_errors_are_not_delivery_unknown_even_as_operational_error(
    number: int,
) -> None:
    from drt.destinations.sqlserver import SQLServerDestination

    exc = _FakeOperationalError(number, b"Conversion failed ... socket")
    assert SQLServerDestination._is_delivery_unknown(exc) is False


@pytest.mark.parametrize("number", [20003, 20006, 20047, 20999])
def test_dblib_client_errors_are_delivery_unknown(number: int) -> None:
    from drt.destinations.sqlserver import SQLServerDestination

    assert SQLServerDestination._is_delivery_unknown(_FakeOperationalError(number, b"x")) is True


def test_operational_error_without_a_number_stays_delivery_unknown() -> None:
    from drt.destinations.sqlserver import SQLServerDestination

    assert SQLServerDestination._is_delivery_unknown(OperationalError("boom")) is True


def test_nested_pymssql_error_tuple_is_classified_by_number() -> None:
    from drt.destinations.sqlserver import SQLServerDestination

    assert SQLServerDestination._is_delivery_unknown(_FakeOperationalError((245, b"x"))) is False
    assert SQLServerDestination._is_delivery_unknown(_FakeOperationalError((20003, b"x"))) is True


def test_non_row_error_after_a_committed_replay_row_is_delivery_unknown() -> None:
    from drt.destinations.sqlserver import SQLServerBatchError, SQLServerDestination

    conn = MagicMock()
    with pytest.raises(DeliveryUnknownError):
        SQLServerDestination._raise_replay_batch_error(conn, RuntimeError("boom"), 1)
    with pytest.raises(SQLServerBatchError):
        SQLServerDestination._raise_replay_batch_error(conn, RuntimeError("boom"), 0)


@pytest.mark.parametrize("mode", ["insert", "merge"])
@patch.object(SQLServerDestination, "_connect")
def test_fail_mode_transport_error_is_delivery_unknown_not_a_row_error(
    mock_connect: MagicMock, mode: str
) -> None:
    conn, cur = _connection()
    cur.rowcount = 0
    cur.execute.side_effect = lambda statement, params=None: (
        (_ for _ in ()).throw(_FakeOperationalError(20006, b"write to the server failed"))
        if statement.startswith(("INSERT", "UPDATE"))
        else None
    )
    mock_connect.return_value = conn
    kwargs = {"upsert_key": ["id"]} if mode == "merge" else {}

    with pytest.raises(DeliveryUnknownError):
        SQLServerDestination().load(
            [{"id": 1}], _config(mode=mode, **kwargs), SyncOptions(on_error="fail")
        )


@patch.object(SQLServerDestination, "_connect")
def test_fail_mode_rollback_failure_is_delivery_unknown(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    cur.execute.side_effect = lambda statement, params=None: (
        (_ for _ in ()).throw(DataError(245, "conversion failed"))
        if statement.startswith("INSERT")
        else None
    )
    conn.rollback.side_effect = _FakeOperationalError(20006, b"dead")
    mock_connect.return_value = conn

    with pytest.raises(DeliveryUnknownError):
        SQLServerDestination().load(
            [{"id": 1}], _config(mode="insert"), SyncOptions(on_error="fail")
        )


@patch.object(SQLServerDestination, "_connect")
def test_update_only_fails_when_row_count_is_unavailable(mock_connect: MagicMock) -> None:
    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        if statement.startswith("UPDATE"):
            cur.rowcount = -1

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    result = SQLServerDestination().load(
        [{"id": 1, "name": "Ada"}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(match_policy="update_only"),
    )

    assert (result.success, result.failed, result.skipped_no_match) == (0, 1, 0)
    assert "row counts suppressed" in result.row_errors[0].error_message


@pytest.mark.parametrize("rowcount", [-1, None])
@pytest.mark.parametrize("write_policy", ["overwrite", "fill_empty"])
@patch.object(SQLServerDestination, "_connect")
def test_keyed_write_rowcount_failure_never_falls_through_to_insert(
    mock_connect: MagicMock,
    write_policy: Literal["overwrite", "fill_empty"],
    rowcount: int | None,
) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [
            ("id", "int", 0, 0, 0),
            ("name", "nvarchar", 0, 0, 0),
        ],
        [("pk_users", "id")],
        [("id", "Latin1_General_100_CI_AS")],
        [("id", "int"), ("name", "nvarchar")],
        [("id", "int"), ("name", "nvarchar")],
    ]

    def execute(statement: str, params: Any = None) -> None:
        del params
        if statement.startswith("UPDATE"):
            cur.rowcount = rowcount

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    result = SQLServerDestination().load(
        [{"id": 1, "name": "Ada"}],
        _config(mode="merge", upsert_key=["id"]),
        SyncOptions(write_policy=write_policy),
    )

    assert (result.success, result.failed) == (0, 1)
    assert "row counts suppressed" in result.row_errors[0].error_message
    assert not any(call.args[0].startswith("INSERT") for call in cur.execute.call_args_list)


@patch.object(SQLServerDestination, "_connect")
def test_update_only_rowcount_failure_does_not_advance_incremental_watermark(
    mock_connect: MagicMock, tmp_path: Path
) -> None:
    class IncrementalSource:
        def extract(
            self,
            query: str,
            config: ProfileConfigLike,
            *,
            query_tags: dict[str, str] | None = None,
        ) -> Iterator[dict[str, Any]]:
            del query, config, query_tags
            yield {"id": 1, "name": "Ada", "updated_at": "2026-12-28"}

        def test_connection(self, config: ProfileConfigLike) -> bool:
            del config
            return True

    conn, cur = _connection()

    def execute(statement: str, params: Any = None) -> None:
        del statement, params
        cur.rowcount = -1

    cur.execute.side_effect = execute
    mock_connect.return_value = conn

    state_manager = StateManager(tmp_path)
    state_manager.save_sync(
        SyncState(
            sync_name="sqlserver_incremental",
            last_run_at="2026-12-27T00:00:00",
            records_synced=1,
            status="success",
            last_cursor_value="2026-12-27",
        )
    )
    sync = SyncConfig.model_validate(
        {
            "name": "sqlserver_incremental",
            "model": "SELECT 1",
            "destination": _config(mode="merge", upsert_key=["id"]),
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "match_policy": "update_only",
                "on_error": "skip",
            },
        }
    )

    with pytest.raises(SQLServerBatchError, match="no individual row was attributed"):
        run_sync(
            sync,
            IncrementalSource(),
            SQLServerDestination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            state_manager=state_manager,
            observer=StatePersistingObserver(state_manager, None),
        )

    state = state_manager.get_last_sync("sqlserver_incremental")
    assert state is not None
    assert state.last_cursor_value == "2026-12-27"


@patch.object(SQLServerDestination, "_connect")
def test_misspelled_write_policy_override_writes_nothing(mock_connect: MagicMock) -> None:
    conn, cur = _connection()
    cur.fetchall.side_effect = [
        [("id", "int", 0, 0, 0), ("name", "nvarchar", 0, 0, 0)],
        [("pk_users", "id")],
        [("id", None)],
        [("id", "int"), ("name", "nvarchar")],
    ]
    mock_connect.return_value = conn

    with pytest.raises(ValueError, match="nmae"):
        SQLServerDestination().load(
            [{"id": 1, "name": "Ada"}],
            _config(mode="merge", upsert_key=["id"], introspect_schema=False),
            SyncOptions(write_policy_overrides={"nmae": "fill_empty"}),
        )

    assert not any(
        call.args[0].startswith(("UPDATE", "INSERT")) for call in cur.execute.call_args_list
    )
    conn.commit.assert_not_called()


@pytest.mark.parametrize("cutover_attempted", [False, True])
def test_replace_swap_reset_drops_the_shadow_only_before_the_cutover(
    cutover_attempted: bool,
) -> None:
    destination = SQLServerDestination()
    destination._swap_shadow_created = True
    destination._swap_shadow_name = "dbo.users__drt_swap_deadbeef"
    destination._swap_cutover_attempted = cutover_attempted
    conn, cur = _connection()

    with patch.object(SQLServerDestination, "_connect", return_value=conn):
        destination.reset_write_state(_config(), SyncOptions(mode="replace"))

    statements = [str(call.args[0]) for call in cur.execute.call_args_list]
    expected = ["DROP TABLE IF EXISTS [dbo].[users__drt_swap_deadbeef]"]
    assert statements == ([] if cutover_attempted else expected)
    assert destination._swap_shadow_name is None


def test_replace_swap_reset_warns_when_the_shadow_cannot_be_dropped(
    caplog: pytest.LogCaptureFixture,
) -> None:
    destination = SQLServerDestination()
    destination._swap_shadow_created = True
    destination._swap_shadow_name = "dbo.users__drt_swap_deadbeef"

    with patch.object(SQLServerDestination, "_connect", side_effect=RuntimeError("down")):
        destination.reset_write_state(_config(), SyncOptions(mode="replace"))

    assert "users__drt_swap_deadbeef" in caplog.text
    assert destination._swap_shadow_name is None
