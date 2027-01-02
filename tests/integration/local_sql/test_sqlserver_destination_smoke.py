"""Real SQL Server destination coverage that DB-API mocks cannot provide (#1426)."""

from __future__ import annotations

import os
import platform
import uuid
from collections.abc import Iterator
from decimal import Decimal
from typing import Any

import pytest

from drt.config.models import SQLServerDestinationConfig, SyncOptions
from drt.destinations.sql_utils import bracket_quote_ident
from drt.destinations.sqlserver import SQLServerDestination
from drt.engine.guards import GuardTripped

from .conftest import require_docker, should_skip_sqlserver_startup_failure

pytestmark = pytest.mark.local_sql_smoke

pymssql = pytest.importorskip("pymssql")
testcontainers_mssql = pytest.importorskip("testcontainers.mssql")

_IMAGE = "mcr.microsoft.com/mssql/server:2022-latest"
_PASSWORD = "DrtSmoke_2026!Password"


@pytest.fixture(scope="module")
def sqlserver() -> Iterator[Any]:
    """Start one SQL Server 2022 instance, skipping bounded startup failures."""
    require_docker()
    from testcontainers.core.config import testcontainers_config

    container = testcontainers_mssql.SqlServerContainer(
        _IMAGE,
        username="SA",
        password=_PASSWORD,
        dbname="tempdb",
        dialect="mssql+pymssql",
    ).with_env("ACCEPT_EULA", "Y")

    # SqlServerContainer's ExecWaitStrategy reads these values when it is
    # created in start(). Keep emulation/image-pull failures bounded on local
    # machines while retaining enough time for the Linux CI runner.
    old_max_tries = testcontainers_config.max_tries
    old_sleep_time = testcontainers_config.sleep_time
    testcontainers_config.max_tries = 120
    testcontainers_config.sleep_time = 1
    started = False
    try:
        try:
            container.start()
            started = True
        except Exception as exc:  # noqa: BLE001 — startup policy decides whether to skip
            try:
                container.stop()
            except Exception:  # noqa: BLE001 — preserve the original startup exception
                pass
            if should_skip_sqlserver_startup_failure(
                ci=os.environ.get("CI"),
                system=platform.system(),
                machine=platform.machine(),
            ):
                pytest.skip(f"SQL Server container could not start within 120s: {exc}")
            raise
        yield container
    finally:
        testcontainers_config.max_tries = old_max_tries
        testcontainers_config.sleep_time = old_sleep_time
        if started:
            container.stop()


def _connect(container: Any, database: str = "tempdb") -> Any:
    return pymssql.connect(
        server=container.get_container_host_ip(),
        port=int(container.get_exposed_port(1433)),
        user="SA",
        password=_PASSWORD,
        database=database,
    )


def _execute(container: Any, statement: str, *, database: str = "tempdb") -> None:
    conn = _connect(container, database)
    try:
        cur = conn.cursor()
        try:
            cur.execute(statement)
            conn.commit()
        finally:
            cur.close()
    finally:
        conn.close()


def _rows(
    container: Any,
    statement: str,
    params: tuple[Any, ...] = (),
    *,
    database: str = "tempdb",
) -> list[tuple[Any, ...]]:
    conn = _connect(container, database)
    try:
        cur = conn.cursor()
        try:
            cur.execute(statement, params)
            return list(cur.fetchall())
        finally:
            cur.close()
    finally:
        conn.close()


def _config(
    container: Any,
    table: str,
    *,
    database: str = "tempdb",
    mode: str = "insert",
    upsert_key: list[str] | None = None,
    manage_table: bool | None = None,
    on_schema_change: str | None = None,
) -> SQLServerDestinationConfig:
    values: dict[str, Any] = {
        "type": "sqlserver",
        "host": container.get_container_host_ip(),
        "port": int(container.get_exposed_port(1433)),
        "database": database,
        "user": "SA",
        "password": _PASSWORD,
        "table": table,
        "mode": mode,
        "upsert_key": upsert_key,
        "introspect_schema": False,
    }
    if manage_table is not None:
        values["manage_table"] = manage_table
    if on_schema_change is not None:
        values["on_schema_change"] = on_schema_change
    return SQLServerDestinationConfig(**values)


def _drop(container: Any, table: str) -> None:
    _execute(container, f"DROP TABLE IF EXISTS {bracket_quote_ident(table)}")


def _table_exists(container: Any, table: str) -> bool:
    schema, relation = table.split(".", 1)
    return bool(
        _rows(
            container,
            "SELECT COUNT(*) FROM sys.tables AS t "
            "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            "WHERE s.name = %s AND t.name = %s",
            (schema, relation),
        )[0][0]
    )


def _tables_like(container: Any, pattern: str) -> list[str]:
    return [
        str(row[0])
        for row in _rows(
            container,
            "SELECT t.name FROM sys.tables AS t "
            "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
            "WHERE s.name = 'dbo' AND t.name LIKE %s ORDER BY t.name",
            (pattern,),
        )
    ]


def test_sqlserver_managed_table_create_and_type_mapping(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_managed_create"
    _drop(sqlserver, table)
    config = _config(
        sqlserver,
        table,
        upsert_key=["id"],
        manage_table=True,
    )
    options = SyncOptions()
    options._source_column_types = {
        "id": "integer",
        "name": "string",
        "amount": "number",
        "active": "boolean",
    }
    result = SQLServerDestination().load(
        [{"id": 1, "name": "Ada", "amount": 12.5, "active": True}],
        config,
        options,
    )

    assert result.success == 1
    assert _rows(
        sqlserver,
        "SELECT c.name, ty.name, c.max_length "
        "FROM sys.columns AS c JOIN sys.tables AS t ON t.object_id = c.object_id "
        "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
        "JOIN sys.types AS ty ON ty.user_type_id = c.user_type_id "
        "WHERE s.name = 'dbo' AND t.name = 'drt_sqlserver_managed_create' "
        "ORDER BY c.column_id",
    ) == [
        ("id", "bigint", 8),
        ("name", "nvarchar", -1),
        ("amount", "decimal", 17),
        ("active", "bit", 1),
    ]


def test_sqlserver_replace_truncate_rebuilds_across_batches(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_truncate"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, 'stale')")
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="truncate")
    destination = SQLServerDestination()

    assert destination.load([{"id": 1, "name": "one"}], config, options).success == 1
    assert destination.load([{"id": 2, "name": "two"}], config, options).success == 1

    assert _rows(
        sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)} ORDER BY [id]"
    ) == [
        (1, "one"),
        (2, "two"),
    ]


def test_sqlserver_replace_swap_cuts_over_plain_table_and_cleans_shadow(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, 'stale')")
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap")
    destination = SQLServerDestination()

    assert destination.load([{"id": 1, "name": "one"}], config, options).success == 1
    assert destination.load([{"id": 2, "name": "two"}], config, options).success == 1
    assert _rows(
        sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)} ORDER BY [id]"
    ) == [(99, "stale")]
    destination.finalize_sync(config, options)

    assert _rows(
        sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)} ORDER BY [id]"
    ) == [
        (1, "one"),
        (2, "two"),
    ]
    assert _tables_like(sqlserver, "drt_sqlserver_replace_swap__drt_swap[_]%") == []
    assert _tables_like(sqlserver, "drt_sqlserver_replace_swap__drt_old[_]%") == []


def test_sqlserver_mirror_abort_sync_drops_stage_without_mirror_delete(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_outcome_mirror_abort"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} "
        "([id] INT NOT NULL PRIMARY KEY, [name] NVARCHAR(50) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, 'stale')")
    config = _config(sqlserver, table, mode="merge", upsert_key=["id"])
    options = SyncOptions(mode="mirror")
    destination = SQLServerDestination()

    try:
        destination.load([{"id": 1, "name": "new"}], config, options)
        destination.abort_sync(config, options)

        assert _rows(
            sqlserver,
            f"SELECT [id], [name] FROM {bracket_quote_ident(table)} ORDER BY [id]",
        ) == [(1, "new"), (99, "stale")]
        assert (
            _tables_like(sqlserver, "drt_sqlserver_outcome_mirror_abort__drt_mirror_keys_%") == []
        )
    finally:
        destination.reset_write_state(config, options)


def test_sqlserver_replace_swap_abort_sync_drops_shadow_and_preserves_target(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_outcome_swap_abort"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, 'old')")
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap")
    destination = SQLServerDestination()

    try:
        destination.load([{"id": 1, "name": "new"}], config, options)
        destination.abort_sync(config, options)

        assert _rows(sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)}") == [
            (99, "old")
        ]
        assert _tables_like(sqlserver, "drt_sqlserver_outcome_swap_abort__drt_swap_%") == []
    finally:
        destination.reset_write_state(config, options)


def test_sqlserver_replace_swap_preserves_preexisting_deterministic_shadow(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_replace_swap_existing_shadow"
    fixed_shadow = f"{table}__drt_swap"
    _drop(sqlserver, fixed_shadow)
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(fixed_shadow)} "
        "([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(fixed_shadow)} VALUES (99, 'keep')")
    destination = SQLServerDestination()
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap")

    destination.load([{"id": 1, "name": "new"}], config, options)
    destination.finalize_sync(config, options)

    assert _rows(sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)}") == [
        (1, "new")
    ]
    assert _rows(sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(fixed_shadow)}") == [
        (99, "keep")
    ]


def test_sqlserver_replace_swap_refuses_dependent_view(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_dependency"
    view = "dbo.drt_sqlserver_replace_swap_dependency_view"
    _execute(sqlserver, f"DROP VIEW IF EXISTS {bracket_quote_ident(view)}")
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(
        sqlserver,
        f"CREATE VIEW {bracket_quote_ident(view)} AS "
        f"SELECT [id], [name] FROM {bracket_quote_ident(table)}",
    )
    try:
        with pytest.raises(ValueError, match="referenced by.*dependency_view.*truncate"):
            SQLServerDestination().load(
                [{"id": 1, "name": "new"}],
                _config(sqlserver, table),
                SyncOptions(mode="replace", replace_strategy="swap"),
            )
        assert _rows(sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)}") == []
    finally:
        _execute(sqlserver, f"DROP VIEW IF EXISTS {bracket_quote_ident(view)}")


def test_sqlserver_replace_swap_cutover_rechecks_metadata_after_staging(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_cutover_metadata"
    index = "ix_drt_sqlserver_replace_swap_cutover_metadata"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, N'original')")
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap")
    destination = SQLServerDestination()
    destination.load([{"id": 1, "name": "replacement"}], config, options)

    _execute(
        sqlserver,
        f"CREATE INDEX [{index}] ON {bracket_quote_ident(table)} ([id])",
    )
    try:
        with pytest.raises(ValueError, match="indexes.*truncate"):
            destination.finalize_sync(config, options)
    finally:
        _execute(sqlserver, f"DROP INDEX [{index}] ON {bracket_quote_ident(table)}")
        _drop(sqlserver, destination._swap_shadow_name or f"{table}__drt_swap_never")

    assert _rows(sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)}") == [
        (99, "original")
    ]


def test_sqlserver_replace_swap_refuses_schema_drift_after_staging(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_schema_drift"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, N'original')")
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap")
    destination = SQLServerDestination()
    destination.load([{"id": 1, "name": "replacement"}], config, options)

    _execute(sqlserver, f"ALTER TABLE {bracket_quote_ident(table)} ADD [added] INT NULL")
    with pytest.raises(ValueError, match="schema or table options.*changed"):
        destination.finalize_sync(config, options)

    assert _rows(sqlserver, f"SELECT [id], [name], [added] FROM {bracket_quote_ident(table)}") == [
        (99, "original", None)
    ]
    _drop(sqlserver, table)


def test_sqlserver_replace_swap_preserves_lock_escalation(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_lock_escalation"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL)",
    )
    _execute(
        sqlserver,
        f"ALTER TABLE {bracket_quote_ident(table)} SET (LOCK_ESCALATION = DISABLE)",
    )
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap")
    destination = SQLServerDestination()
    destination.load([{"id": 1}], config, options)
    destination.finalize_sync(config, options)

    assert _rows(
        sqlserver,
        "SELECT lock_escalation FROM sys.tables AS t "
        "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
        "WHERE s.name = N'dbo' AND t.name = N'drt_sqlserver_replace_swap_lock_escalation'",
    ) == [(1,)]
    _drop(sqlserver, table)


def test_sqlserver_replace_swap_security_predicate_is_refused_before_staging(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_replace_swap_rls"
    policy = "dbo.drt_sqlserver_replace_swap_rls_policy"
    function = "dbo.drt_sqlserver_replace_swap_rls_fn"
    _execute(sqlserver, f"DROP SECURITY POLICY IF EXISTS {bracket_quote_ident(policy)}")
    _execute(sqlserver, f"DROP FUNCTION IF EXISTS {bracket_quote_ident(function)}")
    _drop(sqlserver, table)
    _execute(sqlserver, f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL)")
    _execute(
        sqlserver,
        f"CREATE FUNCTION {bracket_quote_ident(function)} (@id INT) "
        "RETURNS TABLE WITH SCHEMABINDING AS "
        "RETURN SELECT 1 AS fn_securitypredicate_result WHERE @id = 1",
    )
    _execute(
        sqlserver,
        f"CREATE SECURITY POLICY {bracket_quote_ident(policy)} "
        f"ADD FILTER PREDICATE {bracket_quote_ident(function)}([id]) "
        f"ON {bracket_quote_ident(table)} WITH (STATE = ON)",
    )
    try:
        with pytest.raises(ValueError, match="security predicates/policies.*truncate"):
            SQLServerDestination().load(
                [{"id": 1}],
                _config(sqlserver, table),
                SyncOptions(mode="replace", replace_strategy="swap"),
            )
        assert _tables_like(sqlserver, "drt_sqlserver_replace_swap_rls__drt_swap[_]%") == []
    finally:
        _execute(sqlserver, f"DROP SECURITY POLICY IF EXISTS {bracket_quote_ident(policy)}")
        _execute(sqlserver, f"DROP FUNCTION IF EXISTS {bracket_quote_ident(function)}")


def test_sqlserver_replace_swap_temporal_current_and_history_are_refused(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_replace_swap_temporal"
    history = "dbo.drt_sqlserver_replace_swap_temporal_history"
    _drop(sqlserver, table)
    _drop(sqlserver, history)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ("
        "[id] INT NOT NULL PRIMARY KEY, "
        "[valid_from] DATETIME2 GENERATED ALWAYS AS ROW START NOT NULL, "
        "[valid_to] DATETIME2 GENERATED ALWAYS AS ROW END NOT NULL, "
        "PERIOD FOR SYSTEM_TIME ([valid_from], [valid_to])) "
        f"WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = {bracket_quote_ident(history)}))",
    )
    try:
        with pytest.raises(ValueError, match="temporal current/history tables.*truncate"):
            SQLServerDestination().load(
                [{"id": 1}],
                _config(sqlserver, table),
                SyncOptions(mode="replace", replace_strategy="swap"),
            )
        assert _tables_like(sqlserver, "drt_sqlserver_replace_swap_temporal__drt_swap[_]%") == []
    finally:
        _execute(
            sqlserver,
            f"ALTER TABLE {bracket_quote_ident(table)} SET (SYSTEM_VERSIONING = OFF)",
        )
        _drop(sqlserver, table)
        _drop(sqlserver, history)


def test_sqlserver_replace_swap_schema_lock_blocks_concurrent_create_view(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_schema_lock"
    view = "dbo.drt_sqlserver_replace_swap_schema_lock_view"
    _execute(sqlserver, f"DROP VIEW IF EXISTS {bracket_quote_ident(view)}")
    _drop(sqlserver, table)
    _execute(sqlserver, f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL)")
    _drop(sqlserver, f"{table}__drt_swap_test")
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(f'{table}__drt_swap_test')} ([id] INT NULL)",
    )
    holder = _connect(sqlserver)
    contender = _connect(sqlserver)
    try:
        SQLServerDestination()._lock_swap_tables(holder.cursor(), table, f"{table}__drt_swap_test")
        contender_cur = contender.cursor()
        contender_cur.execute("SET LOCK_TIMEOUT 1000")
        with pytest.raises(Exception) as raised:
            contender_cur.execute(
                f"CREATE VIEW {bracket_quote_ident(view)} AS "
                f"SELECT [id] FROM {bracket_quote_ident(table)}"
            )
        assert "1222" in str(raised.value) or "lock request time out" in str(raised.value).lower()
        contender.rollback()
    finally:
        holder.rollback()
        holder.close()
        contender.close()
        _execute(sqlserver, f"DROP VIEW IF EXISTS {bracket_quote_ident(view)}")
        _drop(sqlserver, f"{table}__drt_swap_test")


def test_sqlserver_replace_swap_refuses_a_second_run_on_the_same_table(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_interleaved"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap")
    first = SQLServerDestination()
    second = SQLServerDestination()

    first.load([{"id": 1, "name": "first-a"}], config, options)
    with pytest.raises(ValueError, match="already running"):
        second.load([{"id": 2, "name": "second-a"}], config, options)
    first.load([{"id": 3, "name": "first-b"}], config, options)
    first.finalize_sync(config, options)
    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(table)} ORDER BY [id]") == [
        (1,),
        (3,),
    ]

    # The lock is released after cutover.
    second.load([{"id": 2, "name": "second-a"}], config, options)
    second.finalize_sync(config, options)
    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(table)}") == [(2,)]
    _drop(sqlserver, table)


@pytest.mark.parametrize("feature", ["ansi_nulls_off", "individual_owner"])
def test_sqlserver_replace_swap_refuses_table_settings_it_cannot_copy(
    sqlserver: Any, feature: str
) -> None:
    table = f"dbo.drt_sqlserver_replace_swap_{feature}"
    _drop(sqlserver, table)
    if feature == "ansi_nulls_off":
        conn = _connect(sqlserver, "tempdb")
        try:
            cur = conn.cursor()
            cur.execute("SET ANSI_NULLS OFF")
            cur.execute(f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL)")
            conn.commit()
        finally:
            conn.close()
        match = "filegroup or table options"
    else:
        _execute(sqlserver, f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL)")
        _execute(sqlserver, "CREATE USER drt_swap_owner WITHOUT LOGIN")
        _execute(
            sqlserver,
            f"ALTER AUTHORIZATION ON OBJECT::{table} TO drt_swap_owner",
        )
        match = "individual table owner"
    try:
        with pytest.raises(ValueError, match=match):
            SQLServerDestination().load(
                [{"id": 1}],
                _config(sqlserver, table),
                SyncOptions(mode="replace", replace_strategy="swap"),
            )
    finally:
        _drop(sqlserver, table)
        if feature == "individual_owner":
            _execute(sqlserver, "DROP USER drt_swap_owner")


def test_sqlserver_replace_swap_failed_old_drop_rolls_cutover_back(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_failed_drop"
    trigger = "drt_sqlserver_replace_swap_failed_drop_trigger"
    _execute(sqlserver, f"DROP TRIGGER IF EXISTS [{trigger}] ON DATABASE")
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, 'original')")
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap")
    destination = SQLServerDestination()
    destination.load([{"id": 1, "name": "replacement"}], config, options)
    shadow = destination._swap_shadow_name
    assert shadow is not None

    _execute(
        sqlserver,
        f"CREATE TRIGGER [{trigger}] ON DATABASE FOR DROP_TABLE AS "
        "BEGIN SET NOCOUNT ON; "
        "DECLARE @name sysname = EVENTDATA().value('(/EVENT_INSTANCE/ObjectName)[1]', 'sysname'); "
        f"IF @name LIKE N'drt_sqlserver_replace_swap_failed_drop__drt_old[_]%' "
        "THROW 50000, 'intentional old-table drop failure', 1; END",
    )
    try:
        with pytest.raises(Exception, match="old-table drop failure"):
            destination.finalize_sync(config, options)
    finally:
        _execute(sqlserver, f"DROP TRIGGER IF EXISTS [{trigger}] ON DATABASE")
        _drop(sqlserver, shadow)

    assert _rows(sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)}") == [
        (99, "original")
    ]
    assert _tables_like(sqlserver, "drt_sqlserver_replace_swap_failed_drop__drt_old[_]%") == []


def test_sqlserver_replace_swap_failed_load_leaves_original_table_intact(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_failure"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, 'original')")
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap", on_error="fail")

    result = SQLServerDestination().load(
        [{"id": 1, "name": "new"}, {"id": "not-an-int", "name": "bad"}],
        config,
        options,
    )

    assert result.success == 0
    assert _rows(sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)}") == [
        (99, "original")
    ]
    assert _tables_like(sqlserver, "drt_sqlserver_replace_swap_failure__drt_swap[_]%") == []


def test_sqlserver_replace_swap_refuses_metadata_without_touching_live_table(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_replace_swap_metadata"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ("
        "[id] INT IDENTITY(1,1) NOT NULL PRIMARY KEY, "
        "[name] NVARCHAR(50) NULL DEFAULT 'original')",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} ([name]) VALUES ('original')")
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap")

    with pytest.raises(ValueError, match="constraints.*indexes.*defaults.*identity"):
        SQLServerDestination().load([{"name": "new"}], config, options)

    assert _rows(sqlserver, f"SELECT [name] FROM {bracket_quote_ident(table)}") == [("original",)]
    assert _tables_like(sqlserver, "drt_sqlserver_replace_swap_metadata__drt_swap[_]%") == []


def test_sqlserver_replace_swap_delete_guard_preserves_live_table(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_guard"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(
        sqlserver,
        f"INSERT INTO {bracket_quote_ident(table)} VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    )
    config = _config(sqlserver, table, upsert_key=["id"])
    options = SyncOptions(
        mode="replace",
        replace_strategy="swap",
        guards={"max_deletes": 1},  # type: ignore[arg-type]
    )
    destination = SQLServerDestination()
    destination.load([{"id": 1, "name": "one"}], config, options)

    with pytest.raises(GuardTripped):
        destination.finalize_sync(config, options)

    assert _rows(
        sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)} ORDER BY [id]"
    ) == [
        (1, "one"),
        (2, "two"),
        (3, "three"),
    ]
    assert _tables_like(sqlserver, "drt_sqlserver_replace_swap_guard__drt_swap[_]%") == []


def test_sqlserver_replace_swap_lock_matches_literal_and_database_env(
    sqlserver: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = "dbo.drt_sqlserver_replace_swap_lock_identity"
    _drop(sqlserver, table)
    _execute(sqlserver, f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL)")
    literal = _config(sqlserver, table, database="tempdb")
    monkeypatch.setenv("DRT_SQLSERVER_DATABASE", "tempdb")
    from_env = literal.model_copy(
        update={"database": None, "database_env": "DRT_SQLSERVER_DATABASE"}
    )
    first = SQLServerDestination()
    second = SQLServerDestination()
    try:
        first._acquire_swap_lock(literal)
        with pytest.raises(ValueError, match="already running"):
            second._acquire_swap_lock(from_env)
    finally:
        first._reset_swap_state()
        _drop(sqlserver, table)


@pytest.mark.parametrize(
    ("suffix", "existing_values", "records", "max_deletes", "expected"),
    [
        (
            "duplicate_key",
            "(1, N'old-a'), (1, N'old-b')",
            [{"id": 1, "name": "new"}],
            1,
            [(1, "old-a"), (1, "old-b")],
        ),
        (
            "null_key",
            "(NULL, N'old')",
            [{"id": None, "name": "new"}],
            0,
            [(None, "old")],
        ),
    ],
)
def test_sqlserver_replace_swap_guard_is_conservative_for_duplicate_or_null_keys(
    sqlserver: Any,
    suffix: str,
    existing_values: str,
    records: list[dict[str, Any]],
    max_deletes: int,
    expected: list[tuple[Any, ...]],
) -> None:
    table = f"dbo.drt_sqlserver_replace_swap_guard_{suffix}"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [name] NVARCHAR(50) NULL)",
    )
    _execute(
        sqlserver,
        f"INSERT INTO {bracket_quote_ident(table)} VALUES {existing_values}",
    )
    config = _config(sqlserver, table, upsert_key=["id"])
    options = SyncOptions(
        mode="replace",
        replace_strategy="swap",
        guards={"max_deletes": max_deletes},  # type: ignore[arg-type]
    )
    destination = SQLServerDestination()
    try:
        destination.load(records, config, options)
        with pytest.raises(GuardTripped):
            destination.finalize_sync(config, options)
        assert (
            _rows(sqlserver, f"SELECT [id], [name] FROM {bracket_quote_ident(table)} ORDER BY [id]")
            == expected
        )
    finally:
        _drop(sqlserver, table)
        for transient in _tables_like(sqlserver, f"{table.rsplit('.', 1)[1]}__drt[_]%"):
            _drop(sqlserver, f"dbo.{transient}")


def test_sqlserver_replace_truncate_refuses_foreign_key_reference_before_delete(
    sqlserver: Any,
) -> None:
    parent = "dbo.drt_sqlserver_replace_fk_parent"
    child = "dbo.drt_sqlserver_replace_fk_child"
    _drop(sqlserver, child)
    _drop(sqlserver, parent)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(parent)} ([id] INT NOT NULL PRIMARY KEY)",
    )
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(child)} ("
        f"[id] INT NOT NULL, [parent_id] INT NOT NULL, "
        f"CONSTRAINT [fk_drt_sqlserver_replace] FOREIGN KEY ([parent_id]) "
        f"REFERENCES {bracket_quote_ident(parent)} ([id]))",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(parent)} VALUES (99)")

    with pytest.raises(ValueError, match="referenced by a foreign key"):
        SQLServerDestination().load(
            [{"id": 1}],
            _config(sqlserver, parent),
            SyncOptions(mode="replace"),
        )

    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(parent)}") == [(99,)]


def test_sqlserver_replace_truncate_refuses_system_versioned_table_before_delete(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_replace_temporal"
    history = "dbo.drt_sqlserver_replace_temporal_history"
    _execute(
        sqlserver,
        f"IF OBJECT_ID(N'{table}', N'U') IS NOT NULL "
        f"BEGIN ALTER TABLE {bracket_quote_ident(table)} SET (SYSTEM_VERSIONING = OFF); "
        f"DROP TABLE {bracket_quote_ident(table)}; END",
    )
    _drop(sqlserver, history)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ("
        "[id] INT NOT NULL PRIMARY KEY, "
        "[valid_from] DATETIME2 GENERATED ALWAYS AS ROW START NOT NULL "
        "CONSTRAINT [df_drt_temporal_from] DEFAULT SYSUTCDATETIME(), "
        "[valid_to] DATETIME2 GENERATED ALWAYS AS ROW END NOT NULL "
        "CONSTRAINT [df_drt_temporal_to] DEFAULT CONVERT("
        "DATETIME2, '9999-12-31 23:59:59.9999999'), "
        "PERIOD FOR SYSTEM_TIME ([valid_from], [valid_to])) "
        f"WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = {bracket_quote_ident(history)}))",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} ([id]) VALUES (99)")

    with pytest.raises(ValueError, match="system-versioned/temporal"):
        SQLServerDestination().load(
            [{"id": 1}],
            _config(sqlserver, table),
            SyncOptions(mode="replace"),
        )

    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(table)}") == [(99,)]


def test_sqlserver_replace_truncate_refuses_security_policy_before_delete(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_replace_rls"
    function = "dbo.drt_sqlserver_replace_rls_predicate"
    policy = "dbo.drt_sqlserver_replace_rls_policy"
    _execute(
        sqlserver,
        f"IF EXISTS (SELECT 1 FROM sys.security_policies WHERE "
        f"name = N'{policy.rsplit('.', 1)[1]}') "
        f"DROP SECURITY POLICY {bracket_quote_ident(policy)}; "
        f"IF OBJECT_ID(N'{function}', N'IF') IS NOT NULL DROP FUNCTION "
        f"{bracket_quote_ident(function)};",
    )
    _drop(sqlserver, table)
    _execute(sqlserver, f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NOT NULL)")
    _execute(
        sqlserver,
        f"CREATE FUNCTION {bracket_quote_ident(function)} (@id INT) "
        "RETURNS TABLE WITH SCHEMABINDING AS "
        "RETURN SELECT 1 AS fn_securitypredicate_result WHERE @id = @id",
    )
    _execute(
        sqlserver,
        f"CREATE SECURITY POLICY {bracket_quote_ident(policy)} "
        f"ADD FILTER PREDICATE {bracket_quote_ident(function)} ([id]) "
        f"ON {bracket_quote_ident(table)} WITH (STATE = ON)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99)")

    with pytest.raises(ValueError, match="has a security policy"):
        SQLServerDestination().load(
            [{"id": 1}],
            _config(sqlserver, table),
            SyncOptions(mode="replace"),
        )

    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(table)}") == [(99,)]


def test_sqlserver_managed_table_appends_nullable_column(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_managed_append"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_managed_append] ([id] INT NOT NULL PRIMARY KEY)",
    )
    result = SQLServerDestination().load(
        [{"id": 1, "note": "added"}],
        _config(sqlserver, table, manage_table=False, on_schema_change="append_new_columns"),
        SyncOptions(),
    )
    assert result.success == 1
    assert _rows(sqlserver, "SELECT [id], [note] FROM [dbo].[drt_sqlserver_managed_append]") == [
        (1, "added")
    ]
    assert _rows(
        sqlserver,
        "SELECT is_nullable FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE table_schema = 'dbo' AND table_name = 'drt_sqlserver_managed_append' "
        "AND column_name = 'note'",
    ) == [("YES",)]


def test_sqlserver_managed_preview_keeps_new_column_order(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_managed_order"
    _drop(sqlserver, table)
    destination = SQLServerDestination()
    first_options = SyncOptions()
    first_options._source_column_types = {"id": "integer"}
    next_options = SyncOptions()
    next_options._source_column_types = {"id": "integer", "zeta": "string", "alpha": "string"}
    config = _config(
        sqlserver,
        table,
        manage_table=True,
        on_schema_change="append_new_columns",
    )

    destination.prepare_table([{"id": 1}], config, first_options, dry_run=True)
    preparation = destination.prepare_table(
        [{"id": 1, "zeta": "z", "alpha": "a"}],
        config,
        next_options,
        dry_run=True,
    )

    assert preparation.ddl == [
        "ALTER TABLE [dbo].[drt_sqlserver_managed_order] ADD [zeta] NVARCHAR(MAX) NULL",
        "ALTER TABLE [dbo].[drt_sqlserver_managed_order] ADD [alpha] NVARCHAR(MAX) NULL",
    ]


def test_sqlserver_managed_allows_standard_conversion_targets(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_managed_standard_types"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_managed_standard_types] ("
        "[id] INT NOT NULL PRIMARY KEY, [uid] UNIQUEIDENTIFIER NULL, "
        "[amount] MONEY NULL, [small_amount] SMALLMONEY NULL)",
    )
    options = SyncOptions()
    options._source_column_types = {
        "id": "integer",
        "uid": "string",
        "amount": "number",
        "small_amount": "number",
    }

    result = SQLServerDestination().load(
        [
            {
                "id": 1,
                "uid": "6f9619ff-8b86-d011-b42d-00cf4fc964ff",
                "amount": 12.50,
                "small_amount": 3.25,
            }
        ],
        _config(sqlserver, table, on_schema_change="fail"),
        options,
    )

    assert result.success == 1
    assert _rows(
        sqlserver,
        "SELECT LOWER(CONVERT(CHAR(36), [uid])), [amount], [small_amount] "
        "FROM [dbo].[drt_sqlserver_managed_standard_types]",
    ) == [
        (
            "6f9619ff-8b86-d011-b42d-00cf4fc964ff",
            Decimal("12.5000"),
            Decimal("3.2500"),
        )
    ]


def test_sqlserver_managed_generated_key_width_fails_in_preview_and_create(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_managed_wide_key"
    _drop(sqlserver, table)
    config = _config(
        sqlserver,
        table,
        upsert_key=["name", "id"],
        manage_table=True,
    )

    def options() -> SyncOptions:
        value = SyncOptions()
        value._source_column_types = {"name": "string", "id": "integer"}
        return value

    with pytest.raises(ValueError, match=r"908 bytes.*900-byte.*Pre-create"):
        SQLServerDestination().prepare_table(
            [{"name": "Ada", "id": 1}], config, options(), dry_run=True
        )
    with pytest.raises(ValueError, match=r"908 bytes.*900-byte.*Pre-create"):
        SQLServerDestination().load([{"name": "Ada", "id": 1}], config, options())

    assert _rows(
        sqlserver,
        "SELECT COUNT(*) FROM sys.tables AS t JOIN sys.schemas AS s "
        "ON s.schema_id = t.schema_id WHERE s.name = 'dbo' "
        "AND t.name = 'drt_sqlserver_managed_wide_key'",
    ) == [(0,)]


def test_sqlserver_managed_alters_are_atomic_on_mid_sequence_failure(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_managed_atomic_ddl"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_managed_atomic_ddl] ([id] INT NOT NULL PRIMARY KEY)",
    )

    class FailingDestination(SQLServerDestination):
        def _managed_build_add_column(
            self, config: Any, column: str, source_type: str | None
        ) -> str:
            if column == "bad":
                return f"ALTER TABLE {self._table_ident(config)} ADD [bad] invalid_type NULL"
            return super()._managed_build_add_column(config, column, source_type)

    with pytest.raises(RuntimeError, match="ALTER"):
        FailingDestination().load(
            [{"id": 1, "first": "one", "bad": "two"}],
            _config(sqlserver, table, on_schema_change="append_new_columns"),
            SyncOptions(),
        )

    assert _rows(
        sqlserver,
        "SELECT c.name FROM sys.columns AS c JOIN sys.tables AS t "
        "ON t.object_id = c.object_id JOIN sys.schemas AS s "
        "ON s.schema_id = t.schema_id WHERE s.name = 'dbo' "
        "AND t.name = 'drt_sqlserver_managed_atomic_ddl' ORDER BY c.column_id",
    ) == [("id",)]


def _execute_autocommit(container: Any, statement: str) -> None:
    """CREATE/ALTER/DROP DATABASE are refused inside a transaction."""
    connection = _connect(container)
    try:
        connection.autocommit(True)
        with connection.cursor() as cursor:
            cursor.execute(statement)
    finally:
        connection.close()


def test_sqlserver_managed_rejects_case_sensitive_database_collation(sqlserver: Any) -> None:
    database = f"drt_cs_managed_{uuid.uuid4().hex[:10]}"
    quoted_database = bracket_quote_ident(database)
    try:
        _execute_autocommit(
            sqlserver,
            f"CREATE DATABASE {quoted_database} COLLATE Latin1_General_100_CS_AS",
        )
        config = _config(
            sqlserver,
            "dbo.drt_sqlserver_managed_cs_rejected",
            database=database,
            manage_table=True,
        )
        with pytest.raises(ValueError, match="case-insensitive.*case-sensitive"):
            SQLServerDestination().load([{"id": 1}], config, SyncOptions())
        assert _rows(
            sqlserver,
            "SELECT COUNT(*) FROM sys.tables WHERE name = 'drt_sqlserver_managed_cs_rejected'",
            database=database,
        ) == [(0,)]
    finally:
        _execute_autocommit(
            sqlserver,
            f"IF DB_ID(N'{database}') IS NOT NULL BEGIN "
            f"ALTER DATABASE {quoted_database} SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
            f"DROP DATABASE {quoted_database} END",
        )


def test_sqlserver_managed_table_drift_fail_and_ignore(sqlserver: Any) -> None:
    fail_table = "dbo.drt_sqlserver_managed_fail"
    ignore_table = "dbo.drt_sqlserver_managed_ignore"
    for table in (fail_table, ignore_table):
        _drop(sqlserver, table)
        _execute(
            sqlserver,
            f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NOT NULL PRIMARY KEY)",
        )

    with pytest.raises(ValueError, match="extra.*not present"):
        SQLServerDestination().load(
            [{"id": 1, "extra": "rejected"}],
            _config(sqlserver, fail_table, on_schema_change="fail"),
            SyncOptions(),
        )

    result = SQLServerDestination().load(
        [{"id": 1, "extra": "ignored"}],
        _config(sqlserver, ignore_table, on_schema_change="ignore"),
        SyncOptions(),
    )
    assert result.success == 1
    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(ignore_table)}") == [(1,)]


def test_sqlserver_managed_ignore_rejects_incompatible_shared_type(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_managed_ignore_type"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_managed_ignore_type] ("
        "[id] INT NOT NULL PRIMARY KEY, [value] INT NULL)",
    )
    options = SyncOptions()
    options._source_column_types = {"id": "integer", "value": "string", "extra": "string"}

    with pytest.raises(ValueError, match=r"incompatible.*value.*string -> int"):
        SQLServerDestination().load(
            [{"id": 1, "value": "not an integer", "extra": "ignored"}],
            _config(sqlserver, table, on_schema_change="ignore"),
            options,
        )

    assert _rows(sqlserver, f"SELECT COUNT(*) FROM {bracket_quote_ident(table)}") == [(0,)]


def test_sqlserver_managed_case_variant_shared_column_matching(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_managed_case_variant"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_managed_case_variant] ("
        "[id] INT NOT NULL PRIMARY KEY, [amount] INT NULL)",
    )

    options = SyncOptions()
    options._source_column_types = {"id": "integer", "amount": "integer"}
    result = SQLServerDestination().load(
        [{"id": 1, "Amount": 12}],
        _config(sqlserver, table, on_schema_change="append_new_columns"),
        options,
    )

    assert result.success == 1
    assert _rows(sqlserver, f"SELECT [id], [amount] FROM {bracket_quote_ident(table)}") == [(1, 12)]
    assert _rows(
        sqlserver,
        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = 'drt_sqlserver_managed_case_variant'",
    ) == [(2,)]

    incompatible = SyncOptions()
    incompatible._source_column_types = {"id": "integer", "amount": "string"}
    with pytest.raises(ValueError, match=r"incompatible.*Amount.*string -> int"):
        SQLServerDestination().load(
            [{"id": 2, "Amount": "not an integer"}],
            _config(sqlserver, table, on_schema_change="append_new_columns"),
            incompatible,
        )

    with pytest.raises(ValueError, match="collide"):
        SQLServerDestination().load(
            [{"id": 3, "Amount": 1, "amount": 2}],
            _config(sqlserver, table, on_schema_change="append_new_columns"),
            options,
        )

    assert _rows(sqlserver, f"SELECT COUNT(*) FROM {bracket_quote_ident(table)}") == [(1,)]


def test_sqlserver_managed_table_hostile_identifier_and_case_insensitive_columns(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_managed_bracket]name"
    _drop(sqlserver, table)
    options = SyncOptions()
    options._source_column_types = {"ID": "integer", "Display]Name": "string"}
    result = SQLServerDestination().load(
        [{"ID": 1, "Display]Name": "Ada"}],
        _config(sqlserver, table, manage_table=True, upsert_key=["id"]),
        options,
    )
    assert result.success == 1
    assert _rows(
        sqlserver,
        "SELECT [ID], [Display]]Name] FROM [dbo].[drt_sqlserver_managed_bracket]]name]",
    ) == [(1, "Ada")]


def test_sqlserver_managed_table_composite_merge_key(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_managed_composite"
    _drop(sqlserver, table)
    config = _config(
        sqlserver,
        table,
        mode="merge",
        upsert_key=["tenant_id", "user_id"],
        manage_table=True,
    )
    destination = SQLServerDestination()
    options = SyncOptions()
    options._source_column_types = {
        "tenant_id": "integer",
        "user_id": "integer",
        "name": "string",
    }
    result = destination.load([{"tenant_id": 7, "user_id": 1, "name": "Ada"}], config, options)
    assert result.success == 1
    assert _rows(
        sqlserver,
        "SELECT [tenant_id], [user_id], [name] FROM [dbo].[drt_sqlserver_managed_composite]",
    ) == [(7, 1, "Ada")]


def test_sqlserver_managed_mirror_default_insert_creates_primary_key(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_managed_mirror_default_insert"
    _drop(sqlserver, table)
    config = _config(sqlserver, table, upsert_key=["id"], manage_table=True)
    options = SyncOptions(mode="mirror")
    destination = SQLServerDestination()
    try:
        result = destination.load([{"id": 1, "name": "Ada"}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert result.success == 1
    assert _rows(
        sqlserver,
        "SELECT c.name "
        "FROM sys.indexes AS i "
        "JOIN sys.index_columns AS ic ON ic.object_id = i.object_id "
        "AND ic.index_id = i.index_id "
        "JOIN sys.columns AS c ON c.object_id = ic.object_id "
        "AND c.column_id = ic.column_id "
        "JOIN sys.tables AS t ON t.object_id = i.object_id "
        "JOIN sys.schemas AS s ON s.schema_id = t.schema_id "
        "WHERE s.name = 'dbo' AND t.name = 'drt_sqlserver_managed_mirror_default_insert' "
        "AND i.is_primary_key = 1 ORDER BY ic.key_ordinal",
    ) == [("id",)]


def test_sqlserver_append_only_insert_and_bracket_quoted_target(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_smoke_bracket]name"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_smoke_bracket]]name] "
        "([id] INT NOT NULL, [name] NVARCHAR(100) NOT NULL)",
    )

    result = SQLServerDestination().load(
        [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}],
        _config(sqlserver, table),
        SyncOptions(),
    )

    assert result.success == 2
    assert _rows(
        sqlserver,
        "SELECT [id], [name] FROM [dbo].[drt_sqlserver_smoke_bracket]]name] ORDER BY [id]",
    ) == [(1, "Ada"), (2, "Grace")]


def test_sqlserver_merge_updates_and_inserts_composite_keys(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_smoke_composite"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_smoke_composite] ("
        "[tenant_id] INT NOT NULL, [user_id] INT NOT NULL, [name] NVARCHAR(100) NOT NULL, "
        "CONSTRAINT [pk_drt_sqlserver_smoke_composite] PRIMARY KEY ([tenant_id], [user_id]))",
    )
    _execute(
        sqlserver,
        "INSERT INTO [dbo].[drt_sqlserver_smoke_composite] VALUES (7, 1, 'old')",
    )

    result = SQLServerDestination().load(
        [
            {"tenant_id": 7, "user_id": 1, "name": "updated"},
            {"tenant_id": 7, "user_id": 2, "name": "inserted"},
        ],
        _config(sqlserver, table, mode="merge", upsert_key=["tenant_id", "user_id"]),
        SyncOptions(),
    )

    assert result.success == 2
    assert _rows(
        sqlserver,
        "SELECT [tenant_id], [user_id], [name] "
        "FROM [dbo].[drt_sqlserver_smoke_composite] ORDER BY [tenant_id], [user_id]",
    ) == [(7, 1, "updated"), (7, 2, "inserted")]


def test_sqlserver_merge_refuses_without_exact_unique_constraint(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_smoke_no_key"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_smoke_no_key] "
        "([id] INT NOT NULL, [name] NVARCHAR(100) NOT NULL)",
    )

    with pytest.raises(ValueError, match="requires a PRIMARY KEY or UNIQUE constraint"):
        SQLServerDestination().load(
            [{"id": 1, "name": "refused"}],
            _config(sqlserver, table, mode="merge", upsert_key=["id"]),
            SyncOptions(),
        )

    assert _rows(sqlserver, "SELECT [id] FROM [dbo].[drt_sqlserver_smoke_no_key]") == []


def test_sqlserver_mirror_refuses_without_exact_unique_constraint(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_smoke_mirror_no_key"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_smoke_mirror_no_key] "
        "([id] INT NOT NULL, [name] NVARCHAR(100) NOT NULL)",
    )

    with pytest.raises(ValueError, match="requires a PRIMARY KEY or UNIQUE constraint"):
        SQLServerDestination().load(
            [{"id": 1, "name": "refused"}],
            _config(sqlserver, table, mode="insert", upsert_key=["id"]),
            SyncOptions(mode="mirror"),
        )

    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(table)}") == []


def test_sqlserver_skip_recovers_after_middle_row_error(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_smoke_savepoint"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_smoke_savepoint] "
        "([id] INT NOT NULL, [score] INT NOT NULL)",
    )

    result = SQLServerDestination().load(
        [
            {"id": 1, "score": 10},
            {"id": 2, "score": "not-an-int"},
            {"id": 3, "score": 30},
        ],
        _config(sqlserver, table),
        SyncOptions(on_error="skip"),
    )

    assert result.success == 2
    assert result.failed == 1
    assert result.row_errors[0].batch_index == 1
    assert _rows(
        sqlserver,
        "SELECT [id], [score] FROM [dbo].[drt_sqlserver_smoke_savepoint] ORDER BY [id]",
    ) == [(1, 10), (3, 30)]


def test_sqlserver_case_insensitive_duplicate_keys_fail_before_write(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_smoke_ci"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_smoke_ci] ("
        "[id] NVARCHAR(100) COLLATE Latin1_General_100_CI_AS NOT NULL, "
        "[value] INT NOT NULL, CONSTRAINT [pk_drt_sqlserver_smoke_ci] PRIMARY KEY ([id]))",
    )

    with pytest.raises(ValueError, match="duplicate at record 1"):
        SQLServerDestination().load(
            [{"id": "Ada", "value": 1}, {"id": "ada ", "value": 2}],
            _config(sqlserver, table, mode="merge", upsert_key=["id"]),
            SyncOptions(),
        )

    assert _rows(sqlserver, "SELECT [id] FROM [dbo].[drt_sqlserver_smoke_ci]") == []


def test_sqlserver_generated_columns_are_refused_before_write(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_smoke_generated"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_smoke_generated] ("
        "[id] INT IDENTITY(1, 1) NOT NULL, [value] INT NOT NULL, "
        "[computed_value] AS ([value] * 2), [version] ROWVERSION)",
    )

    with pytest.raises(ValueError, match="identity|computed|rowversion"):
        SQLServerDestination().load(
            [{"id": 1, "value": 2, "computed_value": 4, "version": b"bad"}],
            _config(sqlserver, table),
            SyncOptions(),
        )

    assert _rows(sqlserver, "SELECT COUNT(*) FROM [dbo].[drt_sqlserver_smoke_generated]") == [(0,)]


def test_sqlserver_managed_generated_columns_are_refused_before_write(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_managed_generated"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_managed_generated] ("
        "[id] INT IDENTITY(1, 1) NOT NULL, [value] INT NOT NULL, "
        "[computed_value] AS ([value] * 2), [version] ROWVERSION)",
    )

    with pytest.raises(ValueError, match=r"identity|computed|rowversion"):
        SQLServerDestination().load(
            [{"id": 1, "value": 2, "computed_value": 4, "version": b"bad"}],
            _config(sqlserver, table, on_schema_change="ignore"),
            SyncOptions(),
        )

    assert _rows(sqlserver, "SELECT COUNT(*) FROM [dbo].[drt_sqlserver_managed_generated]") == [
        (0,)
    ]


def test_sqlserver_large_batch_stays_below_parameter_budget(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_smoke_large"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        "CREATE TABLE [dbo].[drt_sqlserver_smoke_large] "
        "([id] INT NOT NULL, [payload] NVARCHAR(40) NOT NULL)",
    )

    records = [{"id": index, "payload": f"value-{index}"} for index in range(1001)]
    result = SQLServerDestination().load(records, _config(sqlserver, table), SyncOptions())

    assert result.success == len(records)
    assert _rows(sqlserver, "SELECT COUNT(*) FROM [dbo].[drt_sqlserver_smoke_large]") == [
        (len(records),)
    ]


def test_sqlserver_metadata_lookups_handle_schema_qualified_target(sqlserver: Any) -> None:
    schema = "drt_sqlserver_smoke_schema"
    table = f"{schema}.users"
    _execute(sqlserver, f"IF SCHEMA_ID(N'{schema}') IS NULL EXEC('CREATE SCHEMA [{schema}]')")
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE [{schema}].[users] ([id] INT NOT NULL, [value] INT NOT NULL, "
        f"CONSTRAINT [uq_{schema}_users] UNIQUE ([id]))",
    )

    result = SQLServerDestination().load(
        [{"id": 11, "value": 42}],
        _config(sqlserver, table, mode="merge", upsert_key=["id"]),
        SyncOptions(),
    )

    assert result.success == 1
    assert _rows(sqlserver, f"SELECT [id], [value] FROM [{schema}].[users]") == [(11, 42)]


@pytest.mark.parametrize("bad_index", [0, 1, 2])
def test_sqlserver_replace_skip_never_mixes_old_and_new_rows(
    sqlserver: Any, bad_index: int
) -> None:
    table = "dbo.drt_sqlserver_replace_skip"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NOT NULL, [name] NVARCHAR(3) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, N'old')")
    rows = [{"id": index, "name": "ok"} for index in range(3)]
    rows[bad_index]["name"] = "much too long"

    result = SQLServerDestination().load(
        rows, _config(sqlserver, table), SyncOptions(mode="replace", on_error="skip")
    )

    assert (result.success, result.failed) == (2, 1)
    kept = [(index,) for index in range(3) if index != bad_index]
    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(table)} ORDER BY [id]") == kept


def test_sqlserver_replace_fail_in_first_batch_keeps_the_old_rows(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_fail"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NOT NULL, [name] NVARCHAR(3) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, N'old')")

    result = SQLServerDestination().load(
        [{"id": 1, "name": "ok"}, {"id": 2, "name": "much too long"}],
        _config(sqlserver, table),
        SyncOptions(mode="replace", on_error="fail"),
    )

    # The whole batch rolls back, the TRUNCATE included.
    assert (result.success, result.failed) == (0, 2)
    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(table)}") == [(99,)]


def test_sqlserver_replace_swap_low_privilege_login_cannot_miss_hidden_dependency(
    sqlserver: Any,
) -> None:
    """A view the login cannot see must not be mistaken for no view at all."""
    table = "dbo.drt_sqlserver_replace_swap_lowpriv"
    login = "drt_swap_lowpriv"
    password = "Drt-lowpriv-1!"
    _execute(sqlserver, f"CREATE LOGIN {login} WITH PASSWORD = '{password}'", database="master")
    _execute(sqlserver, f"CREATE USER {login} FOR LOGIN {login}")
    _execute(sqlserver, f"GRANT CREATE TABLE TO {login}")
    _execute(sqlserver, f"GRANT ALTER, SELECT, INSERT, DELETE ON SCHEMA::dbo TO {login}")
    _execute(sqlserver, "CREATE SCHEMA drt_hidden")
    _execute(sqlserver, f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL)")
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (1)")
    _execute(sqlserver, f"CREATE VIEW drt_hidden.lowpriv_view AS SELECT [id] FROM {table}")
    config = _config(sqlserver, table).model_copy(update={"user": login, "password": password})
    options = SyncOptions(mode="replace", replace_strategy="swap")

    def refused(match: str) -> None:
        with pytest.raises(ValueError, match=match):
            destination = SQLServerDestination()
            destination.load([{"id": 2}], config, options)
            destination.finalize_sync(config, options)
        assert _rows(sqlserver, f"SELECT [id] FROM {table}") == [(1,)]

    try:
        refused("VIEW DEFINITION")
        _execute(sqlserver, f"GRANT VIEW DEFINITION TO {login}")
        refused("cannot verify objects referencing")
        _execute(sqlserver, f"GRANT SELECT ON sys.sql_expression_dependencies TO {login}")
        refused("lowpriv_view")
        _execute(sqlserver, "DROP VIEW drt_hidden.lowpriv_view")
        destination = SQLServerDestination()
        destination.load([{"id": 2}], config, options)
        destination.finalize_sync(config, options)
        assert _rows(sqlserver, f"SELECT [id] FROM {table}") == [(2,)]
    finally:
        _execute(sqlserver, "DROP VIEW IF EXISTS drt_hidden.lowpriv_view")
        _drop(sqlserver, table)
        _execute(sqlserver, "DROP SCHEMA drt_hidden")
        _execute(sqlserver, f"DROP USER {login}")
        _execute(sqlserver, f"DROP LOGIN {login}", database="master")


def test_sqlserver_replace_swap_refuses_lob_data_on_another_filegroup(sqlserver: Any) -> None:
    database = "drt_swap_lob"
    admin = _connect(sqlserver, "master")
    try:
        admin.autocommit(True)
        cur = admin.cursor()
        cur.execute(f"CREATE DATABASE {database}")
        cur.execute(f"ALTER DATABASE {database} ADD FILEGROUP lobs")
        cur.execute(
            f"ALTER DATABASE {database} ADD FILE (NAME = {database}_lobs, "
            f"FILENAME = '/var/opt/mssql/data/{database}_lobs.ndf') TO FILEGROUP lobs"
        )
    finally:
        admin.close()
    table = "dbo.lob_target"
    _execute(
        sqlserver,
        f"CREATE TABLE {table} ([id] INT NULL, [body] NVARCHAR(MAX) NULL) TEXTIMAGE_ON lobs",
        database=database,
    )

    with pytest.raises(ValueError, match="filegroup or table options"):
        SQLServerDestination().load(
            [{"id": 1, "body": "x"}],
            _config(sqlserver, table, database=database),
            SyncOptions(mode="replace", replace_strategy="swap"),
        )


def test_sqlserver_replace_swap_refuses_sparse_columns(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_sparse"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL, [note] INT SPARSE NULL)",
    )
    try:
        with pytest.raises(ValueError, match="sparse columns"):
            SQLServerDestination().load(
                [{"id": 1}],
                _config(sqlserver, table),
                SyncOptions(mode="replace", replace_strategy="swap"),
            )
    finally:
        _drop(sqlserver, table)


def test_sqlserver_replace_swap_bounds_leftover_tables(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_leftovers"
    pattern = "drt_sqlserver_replace_swap_leftovers__drt[_]%"
    leftovers = [
        f"{table}__drt_swap_00000001",
        f"{table}__drt_swap_00000002",
        f"{table}__drt_old_00000003",
    ]
    for name in (table, *leftovers):
        _drop(sqlserver, name)
        _execute(sqlserver, f"CREATE TABLE {bracket_quote_ident(name)} ([id] INT NULL)")
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap")

    with pytest.raises(ValueError, match="3 leftover swap tables exist"):
        SQLServerDestination().load([{"id": 1}], config, options)
    assert len(_tables_like(sqlserver, pattern)) == 3

    _drop(sqlserver, leftovers[0])
    abandoned = SQLServerDestination()
    abandoned.load([{"id": 1}], config, options)
    assert len(_tables_like(sqlserver, pattern)) == 3
    abandoned.reset_write_state(config, options)
    assert len(_tables_like(sqlserver, pattern)) == 2
    for name in (table, *leftovers):
        _drop(sqlserver, name)


def test_sqlserver_replace_swap_skip_survives_a_bad_first_row(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_replace_swap_bad_first_row"
    _drop(sqlserver, table)
    _execute(sqlserver, f"CREATE TABLE {bracket_quote_ident(table)} ([id] INT NULL)")
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99)")
    config = _config(sqlserver, table)
    options = SyncOptions(mode="replace", replace_strategy="swap", on_error="skip")
    destination = SQLServerDestination()

    result = destination.load([{"id": "not a number"}, {"id": 2}], config, options)
    destination.finalize_sync(config, options)

    assert (result.success, result.failed) == (1, 1)
    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(table)}") == [(2,)]
    _drop(sqlserver, table)


def test_sqlserver_mirror_stages_more_than_2000_keys_and_deletes_stale_rows(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_mirror_large"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} "
        "([id] INT NOT NULL PRIMARY KEY, [name] NVARCHAR(40) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (9999, N'stale')")
    records = [{"id": index, "name": f"value-{index}"} for index in range(2001)]
    destination = SQLServerDestination()
    config = _config(sqlserver, table, upsert_key=["id"])
    options = SyncOptions(mode="mirror")

    result = destination.load(records, config, options)
    assert result.success == len(records)
    destination.finalize_sync(config, options)

    assert _rows(sqlserver, f"SELECT COUNT(*) FROM {bracket_quote_ident(table)}") == [(2001,)]
    assert (
        _rows(
            sqlserver,
            f"SELECT [id] FROM {bracket_quote_ident(table)} WHERE [id] = 9999",
        )
        == []
    )


def test_sqlserver_mirror_does_not_delete_after_partial_load(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_mirror_partial"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} "
        "([id] INT NOT NULL PRIMARY KEY, [name] NVARCHAR(3) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, N'old')")
    destination = SQLServerDestination()
    config = _config(sqlserver, table, upsert_key=["id"])
    options = SyncOptions(mode="mirror", on_error="skip")

    result = destination.load(
        [{"id": 1, "name": "ok"}, {"id": 2, "name": "too long"}], config, options
    )
    assert (result.success, result.failed) == (1, 1)
    assert destination.finalize_sync(config, options) is None
    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(table)} ORDER BY [id]") == [
        (1,),
        (99,),
    ]


def test_sqlserver_mirror_delete_guard_rolls_back_and_keeps_rows(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_mirror_guard"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} "
        "([id] INT NOT NULL PRIMARY KEY, [name] NVARCHAR(40) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (1, N'kept')")
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (99, N'stale')")
    destination = SQLServerDestination()
    config = _config(sqlserver, table, upsert_key=["id"])
    options = SyncOptions(mode="mirror", guards={"max_deletes": 0})  # type: ignore[arg-type]

    destination.load([{"id": 1, "name": "kept"}], config, options)
    with pytest.raises(GuardTripped):
        destination.finalize_sync(config, options)

    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(table)} ORDER BY [id]") == [
        (1,),
        (99,),
    ]
