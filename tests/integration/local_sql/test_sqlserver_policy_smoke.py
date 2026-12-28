"""Real SQL Server proof for ``match_policy`` and ``fill_empty`` (#757/#1461)."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from typing import Any

import pytest

from drt.config.models import SyncOptions
from drt.destinations.sql_utils import bracket_quote_ident
from drt.destinations.sqlserver import SQLServerDestination

from .conftest import require_docker, should_skip_sqlserver_startup_failure
from .test_sqlserver_destination_smoke import (
    _config,
    _drop,
    _execute,
    _execute_autocommit,
    _rows,
)

pytestmark = pytest.mark.local_sql_smoke

pymssql = pytest.importorskip("pymssql")
testcontainers_mssql = pytest.importorskip("testcontainers.mssql")

_IMAGE = "mcr.microsoft.com/mssql/server:2022-latest"
_PASSWORD = "DrtSmoke_2026!Password"


@pytest.fixture(scope="module")
def sqlserver() -> Iterator[Any]:
    """Start one SQL Server 2022 instance, bounded and Docker-gated."""
    require_docker()
    from testcontainers.core.config import testcontainers_config

    container = testcontainers_mssql.SqlServerContainer(
        _IMAGE,
        username="SA",
        password=_PASSWORD,
        dbname="tempdb",
        dialect="mssql+pymssql",
    ).with_env("ACCEPT_EULA", "Y")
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


def test_sqlserver_match_policies_count_and_preserve_policy_excluded_rows(
    sqlserver: Any,
) -> None:
    create_table = "dbo.drt_sqlserver_create_only_policy"
    update_table = "dbo.drt_sqlserver_update_only_policy"
    for table in (create_table, update_table):
        _drop(sqlserver, table)
        _execute(
            sqlserver,
            f"CREATE TABLE {bracket_quote_ident(table)} ("
            "[id] INT NOT NULL PRIMARY KEY, [name] NVARCHAR(100) NULL)",
        )
        _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (1, 'old')")

    destination = SQLServerDestination()
    create_result = destination.load(
        [{"id": 1, "name": "must-stay-old"}, {"id": 2, "name": "created"}],
        _config(sqlserver, create_table, mode="merge", upsert_key=["id"]),
        SyncOptions(match_policy="create_only"),
    )
    update_result = destination.load(
        [{"id": 1, "name": "old"}, {"id": 2, "name": "must-not-create"}],
        _config(sqlserver, update_table, mode="merge", upsert_key=["id"]),
        SyncOptions(match_policy="update_only"),
    )

    assert (create_result.success, create_result.skipped, create_result.skipped_no_match) == (
        1,
        1,
        1,
    )
    assert (update_result.success, update_result.skipped, update_result.skipped_no_match) == (
        1,
        1,
        1,
    )
    assert _rows(
        sqlserver,
        f"SELECT [id], [name] FROM {bracket_quote_ident(create_table)} ORDER BY [id]",
    ) == [(1, "old"), (2, "created")]
    assert _rows(
        sqlserver,
        f"SELECT [id], [name] FROM {bracket_quote_ident(update_table)} ORDER BY [id]",
    ) == [(1, "old")]


def test_sqlserver_create_only_uses_target_collation_and_does_not_hide_other_unique_errors(
    sqlserver: Any,
) -> None:
    collation_table = "dbo.drt_sqlserver_create_only_collation"
    collision_table = "dbo.drt_sqlserver_create_only_unique_collision"
    _drop(sqlserver, collation_table)
    _drop(sqlserver, collision_table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(collation_table)} ("
        "[external_id] NVARCHAR(50) COLLATE Latin1_General_100_CI_AS NOT NULL PRIMARY KEY, "
        "[name] NVARCHAR(100) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(collation_table)} VALUES ('Ada', 'old')")
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(collision_table)} ("
        "[id] INT NOT NULL PRIMARY KEY, [email] NVARCHAR(100) NOT NULL UNIQUE)",
    )
    _execute(
        sqlserver,
        f"INSERT INTO {bracket_quote_ident(collision_table)} VALUES (1, 'taken@example.com')",
    )

    collation_result = SQLServerDestination().load(
        [{"external_id": "ada", "name": "must-stay-old"}],
        _config(sqlserver, collation_table, mode="merge", upsert_key=["external_id"]),
        SyncOptions(match_policy="create_only"),
    )
    unrelated_result = SQLServerDestination().load(
        [{"id": 2, "email": "taken@example.com"}],
        _config(sqlserver, collision_table, mode="merge", upsert_key=["id"]),
        SyncOptions(match_policy="create_only"),
    )

    assert (collation_result.success, collation_result.skipped_no_match) == (0, 1)
    assert (
        unrelated_result.success,
        unrelated_result.failed,
        len(unrelated_result.row_errors),
    ) == (
        0,
        1,
        1,
    )
    assert _rows(
        sqlserver,
        f"SELECT [external_id], [name] FROM {bracket_quote_ident(collation_table)}",
    ) == [("Ada", "old")]
    assert _rows(sqlserver, f"SELECT [id] FROM {bracket_quote_ident(collision_table)}") == [(1,)]


def test_sqlserver_fill_empty_preserves_nonempty_and_zero_values(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_fill_empty_policy"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ("
        "[id] INT NOT NULL PRIMARY KEY, [name] NVARCHAR(100) NULL, [score] INT NULL)",
    )
    _execute(
        sqlserver,
        f"INSERT INTO {bracket_quote_ident(table)} VALUES (1, 'verified', 0), (2, '   ', NULL)",
    )

    result = SQLServerDestination().load(
        [
            {"id": 1, "name": "warehouse", "score": 99},
            {"id": 2, "name": "filled", "score": 20},
            {"id": 3, "name": "new", "score": 30},
        ],
        _config(sqlserver, table, mode="merge", upsert_key=["id"]),
        SyncOptions(write_policy="fill_empty"),
    )

    assert result.success == 3
    assert _rows(
        sqlserver,
        f"SELECT [id], [name], [score] FROM {bracket_quote_ident(table)} ORDER BY [id]",
    ) == [(1, "verified", 0), (2, "filled", 20), (3, "new", 30)]


def test_sqlserver_fill_empty_resolves_user_defined_alias_type(sqlserver: Any) -> None:
    table = "dbo.drt_sqlserver_fill_empty_alias"
    alias_type = "dbo.drt_sqlserver_fill_empty_alias_type"
    _drop(sqlserver, table)
    _execute(sqlserver, f"DROP TYPE IF EXISTS {bracket_quote_ident(alias_type)}")
    try:
        _execute(sqlserver, f"CREATE TYPE {bracket_quote_ident(alias_type)} FROM NVARCHAR(100)")
        _execute(
            sqlserver,
            f"CREATE TABLE {bracket_quote_ident(table)} ("
            f"[id] INT NOT NULL PRIMARY KEY, [name] {bracket_quote_ident(alias_type)} NULL)",
        )
        _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (1, '   ')")

        result = SQLServerDestination().load(
            [{"id": 1, "name": "filled from alias"}],
            _config(sqlserver, table, mode="merge", upsert_key=["id"]),
            SyncOptions(write_policy="fill_empty"),
        )

        assert result.success == 1
        assert _rows(
            sqlserver,
            f"SELECT [name] FROM {bracket_quote_ident(table)}",
        ) == [("filled from alias",)]
    finally:
        _drop(sqlserver, table)
        _execute(sqlserver, f"DROP TYPE IF EXISTS {bracket_quote_ident(alias_type)}")


def test_sqlserver_keyed_writes_work_when_the_server_defaults_to_nocount_on(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_nocount_policy"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ("
        "[id] INT NOT NULL PRIMARY KEY, [name] NVARCHAR(100) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (1, 'old')")
    # 512 is the NOCOUNT bit of the server-wide "user options" default.
    _execute_autocommit(sqlserver, "EXEC sp_configure 'user options', 512; RECONFIGURE")
    try:
        result = SQLServerDestination().load(
            [{"id": 1, "name": "new"}, {"id": 2, "name": "created"}],
            _config(sqlserver, table, mode="merge", upsert_key=["id"]),
            SyncOptions(),
        )
    finally:
        _execute_autocommit(sqlserver, "EXEC sp_configure 'user options', 0; RECONFIGURE")

    assert (result.success, result.failed) == (2, 0)
    query = f"SELECT [id], [name] FROM {bracket_quote_ident(table)} ORDER BY [id]"
    assert _rows(sqlserver, query) == [(1, "new"), (2, "created")]


def test_sqlserver_guarded_mirror_works_when_the_server_defaults_to_nocount_on(
    sqlserver: Any,
) -> None:
    table = "dbo.drt_sqlserver_nocount_mirror"
    _drop(sqlserver, table)
    _execute(
        sqlserver,
        f"CREATE TABLE {bracket_quote_ident(table)} ("
        "[id] INT NOT NULL PRIMARY KEY, [name] NVARCHAR(100) NULL)",
    )
    _execute(sqlserver, f"INSERT INTO {bracket_quote_ident(table)} VALUES (1, 'old'), (3, 'gone')")
    destination = SQLServerDestination()
    config = _config(sqlserver, table, mode="insert", upsert_key=["id"])
    options = SyncOptions(mode="mirror", guards={"max_deletes": 5})
    _execute_autocommit(sqlserver, "EXEC sp_configure 'user options', 512; RECONFIGURE")
    try:
        result = destination.load(
            [{"id": 1, "name": "new"}, {"id": 2, "name": "created"}], config, options
        )
        finalized = destination.finalize_sync(config, options)
    finally:
        _execute_autocommit(sqlserver, "EXEC sp_configure 'user options', 0; RECONFIGURE")

    assert (result.success, result.failed) == (2, 0)
    assert finalized is None or finalized.failed == 0
    query = f"SELECT [id], [name] FROM {bracket_quote_ident(table)} ORDER BY [id]"
    assert _rows(sqlserver, query) == [(1, "new"), (2, "created")]
