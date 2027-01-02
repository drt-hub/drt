"""Behavioral coverage for ADR 0022 PR 1 (configuration only)."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError
from typer.testing import CliRunner

from drt.cli._plan_runner import environment_fingerprint
from drt.cli.main import app
from drt.config.hooks import (
    DESTINATION_HOOK_TYPES,
    SOURCE_HOOK_TYPES,
    HookSqlValidationError,
    HookStatement,
    SyncHooksConfig,
    configured_hook_phases,
    destination_hook_type_supported,
    ensure_hook_configuration,
    hook_config_digest,
    hook_template_context,
    hook_validation_errors,
    project_hook_validation_errors,
    render_hook_sql,
    source_hook_type_supported,
    sync_hook_capability_errors,
    validate_databricks_hook_sql_shape,
    validate_duckdb_hook_sql_shape,
    validate_hook_sql_shape,
    validate_mysql_hook_sql_shape,
    validate_postgres_hook_sql_shape,
    validate_snowflake_hook_sql_shape,
)
from drt.config.models import ProjectConfig, SyncConfig
from drt.config.parser import (
    ConfigValidationError,
    ConfigYamlError,
    HookValidationError,
    load_project,
    load_syncs,
    load_syncs_safe,
)
from drt.config.profiles import RestApiProfile
from drt.config.secrets import find_hardcoded_secrets
from drt.connectors import registry
from drt.docs.builder import build_manifest, collect_sync_yaml_texts
from drt.engine.plan import config_hash
from drt.engine.sync import run_sync
from drt.mcp._context import McpContext
from drt.mcp.tools.list_syncs import list_syncs as mcp_list_syncs
from drt.mcp.tools.validate import validate as mcp_validate


def _sync(*, hooks: dict | None = None, destination_type: str = "rest_api") -> SyncConfig:
    destinations = {
        "rest_api": {"type": "rest_api", "url": "https://example.test"},
        "postgres": {
            "type": "postgres",
            "host": "localhost",
            "dbname": "drt",
            "table": "users",
            "upsert_key": ["id"],
        },
        "mysql": {
            "type": "mysql",
            "host": "localhost",
            "dbname": "drt",
            "table": "users",
            "upsert_key": ["id"],
        },
        "snowflake": {
            "type": "snowflake",
            "account_env": "SF_ACCOUNT",
            "user_env": "SF_USER",
            "password_env": "SF_PASSWORD",
            "database": "ANALYTICS",
            "schema": "PUBLIC",
            "table": "users",
            "warehouse": "COMPUTE_WH",
        },
        "databricks": {
            "type": "databricks",
            "host_env": "DB_HOST",
            "http_path_env": "DB_HTTP_PATH",
            "token_env": "DB_TOKEN",
            "catalog": "main",
            "schema": "default",
            "table": "users",
        },
        "duckdb": {
            "type": "duckdb",
            "database": "warehouse.duckdb",
            "table": "users",
        },
    }
    data: dict = {
        "name": "users",
        "model": "SELECT 1",
        "destination": destinations[destination_type],
    }
    if hooks is not None:
        data["sync"] = {"hooks": hooks}
    return SyncConfig.model_validate(data)


def _exception_graph_values(root: BaseException) -> Iterator[Any]:
    """Walk the diagnostic object graph, excluding traceback frame locals."""
    pending: list[Any] = [root]
    seen: set[int] = set()
    while pending:
        value = pending.pop()
        identity = id(value)
        if identity in seen:
            continue
        seen.add(identity)
        yield value
        if isinstance(value, BaseException):
            pending.extend((value.__cause__, value.__context__, value.args))
            if isinstance(value, ValidationError):
                pending.append(value.errors(include_url=False))
        elif isinstance(value, Mapping):
            pending.extend(value.keys())
            pending.extend(value.values())
        elif isinstance(value, (list, tuple, set, frozenset)):
            pending.extend(value)


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT 1",
        {"sql": ""},
        {"sql": "   \n"},
        {"sql": "SELECT {{"},
        {"sql": "SELECT 1", "timeout": "0m"},
        {"sql": "SELECT 1", "timeout": "61m"},
        {"sql": "SELECT 1", "timeout": "1.5h"},
        {"sql": "SELECT 1", "unknown": True},
    ],
)
def test_hook_statement_rejects_invalid_shapes_and_bounds(statement: object) -> None:
    with pytest.raises(ValidationError):
        SyncConfig.model_validate(
            {
                "name": "bad",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.test"},
                "sync": {"hooks": {"pre_extract": [statement]}},
            }
        )


def test_hook_defaults_and_duration_vocabulary() -> None:
    compact = HookStatement(sql="SELECT 1")
    long = HookStatement(sql="SELECT 1", timeout="1 hour")

    assert compact.timeout == "5m"
    assert compact.timeout_seconds == 300
    assert long.timeout_seconds == 3600


def test_hook_sql_config_validation_does_not_parse_sql() -> None:
    for sql in (
        "BEGIN",
        "SET statement_timeout = 0",
        "SELECT 1; SELECT 2",
        "SELECT E'escaped\\\\; semicolon'",
    ):
        assert HookStatement(sql=sql).sql == sql


def test_hook_sql_rejects_oversize_without_echoing_sql() -> None:
    with pytest.raises(ValidationError) as raised:
        HookStatement(sql="x" * (64 * 1024 + 1))
    assert "64 KiB" in str(raised.value)


def test_non_postgres_hook_phases_do_not_apply_destination_refresh_policy() -> None:
    statement = HookStatement(sql='REFRESH MATERIALIZED VIEW CONCURRENTLY "audit_view"')

    assert statement.sql.endswith('"audit_view"')


def test_databricks_post_load_requires_exactly_one_item() -> None:
    with pytest.raises(ValidationError, match="exactly one hook item"):
        _sync(
            destination_type="databricks",
            hooks={
                "post_load": [
                    {"sql": "UPDATE audit SET value = 1"},
                    {"sql": "DELETE FROM audit"},
                ]
            },
        )


def test_duckdb_post_load_requires_exactly_one_item() -> None:
    with pytest.raises(ValidationError, match="DuckDB post_load requires exactly one hook item"):
        _sync(
            destination_type="duckdb",
            hooks={
                "post_load": [
                    {"sql": "UPDATE audit SET value = 1"},
                    {"sql": "DELETE FROM audit"},
                ]
            },
        )


@pytest.mark.parametrize("sql", ["SELECT 1; SELECT 2", ";", "SELECT 1; -- trailing comment"])
def test_duckdb_hook_shape_rejects_multiple_statements(sql: str) -> None:
    with pytest.raises(HookSqlValidationError, match="DuckDB hook statements"):
        validate_duckdb_hook_sql_shape(sql)


def test_duckdb_hook_configuration_rejects_multiple_statements() -> None:
    sync = _sync(
        destination_type="duckdb",
        hooks={"post_load": [{"sql": "SELECT 1; SELECT 2"}]},
    )

    with pytest.raises(ValueError, match="DuckDB hook statements"):
        ensure_hook_configuration(ProjectConfig(name="demo"), [sync], source_type="duckdb")


@pytest.mark.parametrize(
    "sql",
    ["SELECT 1", "CREATE TABLE audit (id INT)", "UPDATE audit SET value = 1; DELETE FROM audit"],
)
def test_databricks_hook_shape_rejects_everything_but_one_dml(sql: str) -> None:
    with pytest.raises(HookSqlValidationError, match="Databricks hooks|one DML"):
        validate_databricks_hook_sql_shape(sql)


def test_databricks_hook_validation_rejects_non_dml() -> None:
    sync = _sync(
        destination_type="databricks",
        hooks={"post_load": [{"sql": "SELECT 1"}]},
    )

    with pytest.raises(ValueError, match="Databricks hooks"):
        ensure_hook_configuration(ProjectConfig(name="demo"), [sync], source_type="databricks")


def test_databricks_capability_guard_rechecks_mutated_post_load_cardinality() -> None:
    sync = _sync(
        destination_type="databricks",
        hooks={"post_load": [{"sql": "UPDATE audit SET value = 1"}]},
    )
    hooks = sync.sync.hooks
    assert hooks is not None and hooks.post_load is not None
    hooks.post_load.append(HookStatement(sql="DELETE FROM audit"))

    assert sync_hook_capability_errors(sync, source_type="databricks") == [
        "Databricks post_load requires exactly one hook item."
    ]


def test_duckdb_capability_guard_rechecks_mutated_post_load_cardinality() -> None:
    sync = _sync(
        hooks={"post_load": [{"sql": "UPDATE audit SET value = 1"}]},
        destination_type="duckdb",
    )
    hooks = sync.sync.hooks
    assert hooks is not None and hooks.post_load is not None
    hooks.post_load.append(HookStatement(sql="DELETE FROM audit"))

    assert sync_hook_capability_errors(sync, source_type="duckdb") == [
        "DuckDB post_load requires exactly one hook item."
    ]


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO hook_audit VALUES (1)",
        "UPDATE hook_audit SET id = 2",
        "DELETE FROM hook_audit WHERE id = 2",
        "REFRESH MATERIALIZED VIEW hook_view",
        "SELECT fn()",
        "LOCK TABLE hook_audit IN ACCESS SHARE MODE",
    ],
)
def test_hook_sql_accepts_one_statement_and_safe_semicolons(sql: str) -> None:
    assert HookStatement(sql=sql).sql == sql


def test_hook_sql_validation_diagnostic_does_not_echo_authored_sql() -> None:
    sync = _sync(
        hooks={"post_load": [{"sql": "REFRESH MATERIALIZED VIEW secret_hook_value; SELECT 1"}]},
        destination_type="postgres",
    )

    with pytest.raises(ValueError) as raised:
        ensure_hook_configuration(ProjectConfig(name="demo"), [sync], source_type="postgres")

    assert "secret_hook_value" not in str(raised.value)
    assert "input_value" not in str(raised.value)


@pytest.mark.parametrize("phase", ["pre_extract", "post_load"])
def test_empty_sync_hook_phase_is_rejected(phase: str) -> None:
    with pytest.raises(ValidationError, match="at least 1 item"):
        _sync(hooks={phase: []})


@pytest.mark.parametrize("phase", ["on_run_start", "on_run_end"])
def test_empty_project_hook_phase_is_rejected(phase: str) -> None:
    with pytest.raises(ValidationError, match="at least 1 item"):
        ProjectConfig.model_validate({"name": "demo", phase: []})


def test_strict_phase_context_and_trusted_vars() -> None:
    statement = HookStatement(
        sql=(
            "CALL x('{{ run_id }}', '{{ sync_name }}', "
            "'{{ var(\"reviewed\") }}', {{ rows_synced }}, '{{ status }}')"
        )
    )

    rendered = render_hook_sql(
        statement,
        "post_load",
        run_id="run-1",
        sync_name="users",
        sync_run_id="sync-1",
        rows_synced=4,
        status="partial",
        project_variables={"reviewed": "local"},
    )

    assert rendered == "CALL x('run-1', 'users', 'local', 4, 'partial')"
    with pytest.raises(ValueError, match="node type Name") as exc_info:
        render_hook_sql(
            HookStatement(sql="SELECT '{{ sync_name }}'"),
            "on_run_start",
            run_id="run-1",
            rows_synced=0,
            status="running",
        )
    assert "sync_name" not in str(exc_info.value)


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("   \n", "non-blank"),
        ("x" * (64 * 1024 + 1), "64 KiB"),
    ],
)
def test_hook_sql_shape_limits_are_content_free(sql: str, message: str) -> None:
    with pytest.raises(HookSqlValidationError, match=message):
        validate_hook_sql_shape(sql)


def test_postgres_hook_shape_rejects_concurrent_refresh_before_execution() -> None:
    with pytest.raises(HookSqlValidationError, match="transaction block"):
        validate_postgres_hook_sql_shape("REFRESH MATERIALIZED VIEW CONCURRENTLY audit_view")


def test_hook_vars_use_defaults_and_missing_vars_name_the_phase_and_remedy() -> None:
    statement = HookStatement(sql='SELECT \'{{ var("optional", "fallback") }}\'')

    assert (
        render_hook_sql(
            statement,
            "on_run_start",
            run_id="run-1",
            rows_synced=0,
            status="running",
        )
        == "SELECT 'fallback'"
    )

    with pytest.raises(ValueError) as exc_info:
        render_hook_sql(
            HookStatement(sql="SELECT '{{ var(\"required\") }}'"),
            "on_run_end",
            run_id="run-1",
            rows_synced=0,
            status="success",
        )

    assert str(exc_info.value) == "on_run_end hook template error type ValueError."
    assert "required" not in str(exc_info.value)


@pytest.mark.parametrize(
    ("phase", "status", "expected"),
    [
        (
            "pre_extract",
            "success",
            "hook phase 'pre_extract' requires status in {running}, got 'success'.",
        ),
        (
            "on_run_end",
            "running",
            "hook phase 'on_run_end' requires status in {failed, interrupted, partial, success}, "
            "got 'running'.",
        ),
    ],
)
def test_hook_context_rejects_statuses_invalid_for_the_named_phase(
    phase: str, status: str, expected: str
) -> None:
    with pytest.raises(ValueError) as exc_info:
        hook_template_context(  # type: ignore[arg-type]
            phase,
            run_id="run-1",
            rows_synced=0,
            status=status,  # type: ignore[arg-type]
            sync_name="users",
            sync_run_id="sync-1",
        )

    assert str(exc_info.value) == expected


def test_hook_context_rejects_negative_rows_and_missing_sync_identity() -> None:
    with pytest.raises(ValueError) as negative_rows:
        hook_template_context("on_run_start", run_id="run-1", rows_synced=-1, status="running")
    assert str(negative_rows.value) == "hook rows_synced must be non-negative."

    for phase, status in (("pre_extract", "running"), ("post_load", "success")):
        with pytest.raises(ValueError) as missing_identity:
            hook_template_context(  # type: ignore[arg-type]
                phase,
                run_id="run-1",
                rows_synced=0,
                status=status,  # type: ignore[arg-type]
            )
        assert str(missing_identity.value) == (
            f"hook phase '{phase}' requires sync_name and sync_run_id."
        )


def test_invocation_vars_do_not_rewrite_hook_sql(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\nprofile: default\nvars:\n  reviewed: local\n"
    )
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        """name: users
model: SELECT '{{ var("reviewed") }}'
destination: {type: rest_api, url: https://example.test}
sync:
  hooks:
    pre_extract:
      - sql: SELECT '{{ var("reviewed") }}'
"""
    )

    (sync,) = load_syncs(tmp_path, vars={"reviewed": "mcp-controlled"})
    assert '{{ var("reviewed") }}' in sync.model  # resolver owns model rendering
    statement = sync.sync.hooks.pre_extract[0]  # type: ignore[union-attr]
    assert statement.sql == "SELECT '{{ var(\"reviewed\") }}'"
    assert (
        render_hook_sql(
            statement,
            "pre_extract",
            run_id="r",
            sync_name="users",
            sync_run_id="s",
            rows_synced=0,
            status="running",
            project_variables=load_project(tmp_path).vars,
        )
        == "SELECT 'local'"
    )


def test_environment_expands_in_sync_and_project_hook_sql(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOOK_TABLE", "trusted_table")
    monkeypatch.setenv("HOOK_TIMEOUT", "1m")
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\nprofile: default\non_run_start:\n"
        "  - sql: SELECT * FROM ${HOOK_TABLE}\n    timeout: ${HOOK_TIMEOUT}\n"
    )
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        """name: users
model: SELECT 1
destination: {type: rest_api, url: https://example.test}
sync:
  hooks:
    pre_extract:
      - sql: SELECT * FROM ${HOOK_TABLE}
"""
    )

    project = load_project(tmp_path)
    (sync,) = load_syncs(tmp_path)
    assert project.on_run_start[0].sql.endswith("trusted_table")  # type: ignore[index]
    assert project.on_run_start[0].timeout == "1m"  # type: ignore[index]
    assert sync.sync.hooks.pre_extract[0].sql.endswith("trusted_table")  # type: ignore[union-attr]


def test_source_and_destination_capability_matrices_are_exact() -> None:
    assert SOURCE_HOOK_TYPES == {
        "bigquery",
        "databricks",
        "duckdb",
        "mysql",
        "postgres",
        "redshift",
        "sqlite",
        "sqlserver",
    }
    assert DESTINATION_HOOK_TYPES == {
        "databricks",
        "duckdb",
        "mysql",
        "postgres",
        "snowflake",
    }


def test_bigquery_source_hooks_are_a_capability() -> None:
    sync = _sync(hooks={"pre_extract": [{"sql": "SELECT 1"}]})

    errors = hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type="bigquery")

    assert source_hook_type_supported("bigquery") is True
    assert errors == {}


def test_bigquery_project_hooks_are_supported_for_the_enabled_run_path() -> None:
    project = ProjectConfig.model_validate({"name": "demo", "on_run_start": [{"sql": "SELECT 1"}]})

    errors = hook_validation_errors(
        project,
        [_sync()],
        source_type="bigquery",
        allow_project_run_hooks=True,
    )

    assert errors == {}


@pytest.mark.parametrize("source_type", sorted(SOURCE_HOOK_TYPES))
def test_all_supported_source_types_accept_pre_extract(source_type: str) -> None:
    sync = _sync(hooks={"pre_extract": [{"sql": "SELECT 1"}]})
    assert not hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type=source_type)


@pytest.mark.parametrize("source_type", ["clickhouse", "snowflake"])
def test_sources_without_cancellation_reject_pre_extract_timeout_hooks(source_type: str) -> None:
    sync = _sync(hooks={"pre_extract": [{"sql": "SELECT 1"}]})
    errors = hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type=source_type)
    assert "pre_extract" in " ".join(errors["users"])
    assert source_type in " ".join(errors["users"])


@pytest.mark.parametrize("source_type", ["rest_api", "deltalake", "iceberg"])
def test_non_sql_sources_name_phase_and_connector(source_type: str) -> None:
    sync = _sync(hooks={"pre_extract": [{"sql": "SELECT 1"}]})
    errors = hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type=source_type)
    message = " ".join(errors["users"])
    assert "pre_extract" in message
    assert source_type in message


def test_registered_plugin_source_can_opt_into_pre_extract_hooks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class PluginSource:
        def execute_hook(
            self, statements: Any, profile: Any, context: Any, query_tags: Any
        ) -> list[Any]:
            return []

    monkeypatch.setitem(registry._source_registry, "plugin_sql_hooks_test", (object, PluginSource))
    sync = _sync(hooks={"pre_extract": [{"sql": "SELECT 1"}]})

    assert source_hook_type_supported("plugin_sql_hooks_test") is True
    assert not hook_validation_errors(
        ProjectConfig(name="demo"), [sync], source_type="plugin_sql_hooks_test"
    )


def test_registered_plugin_destination_can_opt_into_post_load_hooks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class PluginDestination:
        def execute_hook(
            self, statements: Any, config: Any, context: Any, query_tags: Any
        ) -> list[Any]:
            return []

    monkeypatch.setitem(
        registry._destination_registry,
        "plugin_sql_hooks_test",
        (object, PluginDestination),
    )
    sync = SyncConfig.model_validate(
        {
            "name": "plugin_users",
            "model": "SELECT 1",
            "destination": {"type": "plugin_sql_hooks_test"},
            "sync": {"hooks": {"post_load": [{"sql": "SELECT 1"}]}},
        }
    )

    assert destination_hook_type_supported("plugin_sql_hooks_test") is True
    assert not hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type="sqlite")


def test_destination_hook_support_is_fail_closed_for_unknown_and_builtin_types() -> None:
    assert destination_hook_type_supported(None) is False
    assert destination_hook_type_supported("not_registered") is False
    assert destination_hook_type_supported("mysql") is True


def test_run_hook_validation_names_phase_and_source_connector() -> None:
    project = ProjectConfig.model_validate({"name": "demo", "on_run_start": [{"sql": "SELECT 1"}]})
    errors = hook_validation_errors(project, [_sync()], source_type="iceberg")
    message = " ".join(errors["drt_project"])
    assert "on_run_start" in message
    assert "not executed yet" in message


def test_run_end_hook_validation_names_phase_and_source_connector() -> None:
    project = ProjectConfig.model_validate({"name": "demo", "on_run_end": [{"sql": "SELECT 1"}]})

    errors = hook_validation_errors(project, [_sync()], source_type="rest_api")

    assert errors == {"drt_project": ["on_run_end hooks are not executed yet."]}


def test_enabled_project_hooks_reject_unsupported_source_connector() -> None:
    project = ProjectConfig.model_validate({"name": "demo", "on_run_end": [{"sql": "SELECT 1"}]})

    errors = hook_validation_errors(
        project,
        [_sync()],
        source_type="iceberg",
        allow_project_run_hooks=True,
    )

    assert errors == {
        "drt_project": ["project run hooks are not supported for source connector 'iceberg'."]
    }


def test_destination_validation_names_phase_and_connector() -> None:
    sync = _sync(hooks={"post_load": [{"sql": "SELECT 1"}]})
    errors = hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type="postgres")
    assert errors["users"] == ["post_load is not supported for rest_api yet."]

    supported = _sync(hooks={"post_load": [{"sql": "SELECT 1"}]}, destination_type="postgres")
    assert not hook_validation_errors(
        ProjectConfig(name="demo"), [supported], source_type="postgres"
    )

    mysql = _sync(hooks={"post_load": [{"sql": "SELECT 1"}]}, destination_type="mysql")
    assert not hook_validation_errors(ProjectConfig(name="demo"), [mysql], source_type="postgres")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1; SELECT 2",
        "SELECT 1; COMMIT",
        "SELECT ';'",
        "SELECT 1; -- comment",
        "DO $$ BEGIN; END $$",
        ";",
        ";;",
    ],
)
def test_postgres_destination_hook_validation_rejects_semicolons(sql: str) -> None:
    sync = _sync(
        hooks={"post_load": [{"sql": sql}]},
        destination_type="postgres",
    )

    errors = hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type="postgres")

    assert "must not contain ';'" in " ".join(errors["users"])


@pytest.mark.parametrize(
    "sql",
    [
        "REFRESH MATERIALIZED VIEW CONCURRENTLY audit_view",
        "REFRESH MATERIALIZED VIEW audit_view; SELECT secret_hook_value",
    ],
)
def test_postgres_destination_refresh_validation_is_scoped_to_post_load(
    sql: str,
) -> None:
    post_load = _sync(
        hooks={"post_load": [{"sql": sql}]},
        destination_type="postgres",
    )
    errors = hook_validation_errors(ProjectConfig(name="demo"), [post_load], source_type="postgres")
    assert errors["users"]

    pre_extract = _sync(hooks={"pre_extract": [{"sql": sql}]})
    assert not hook_validation_errors(
        ProjectConfig(name="demo"), [pre_extract], source_type="postgres"
    )


def test_postgres_destination_hook_validation_accepts_one_trailing_semicolon() -> None:
    sync = _sync(
        hooks={"post_load": [{"sql": "UPDATE users SET name = 'x';  "}]},
        destination_type="postgres",
    )

    assert not hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type="postgres")


def test_snowflake_destination_hook_validation_accepts_only_single_dml() -> None:
    sync = _sync(
        hooks={
            "post_load": [
                {"sql": "WITH source AS (SELECT 1) INSERT INTO audit SELECT * FROM source"}
            ]
        },
        destination_type="snowflake",
    )

    assert not hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type="postgres")

    rejected = _sync(
        hooks={"post_load": [{"sql": "CALL refresh_serving_view()"}]},
        destination_type="snowflake",
    )
    errors = hook_validation_errors(ProjectConfig(name="demo"), [rejected], source_type="postgres")
    assert "only INSERT, UPDATE, DELETE, or MERGE" in " ".join(errors["users"])


@pytest.mark.parametrize("sql", ["SELECT 1; SELECT 2", "UPDATE audit SET value = ';'"])
def test_snowflake_hook_shape_rejects_unsafe_statement_text(sql: str) -> None:
    with pytest.raises(HookSqlValidationError):
        validate_snowflake_hook_sql_shape(sql)


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        (
            "-- hidden comment\nINSERT INTO audit VALUES (1)",
            "Snowflake hook statements must not start with a SQL comment; "
            "put the statement keyword first.",
        ),
        (
            "123",
            "Snowflake hooks support only INSERT, UPDATE, DELETE, or MERGE statements.",
        ),
        (
            "WITH cte AS (SELECT 'INSERT ''UPDATE''' AS \"MERGE\"\"name\") SELECT 1",
            "Snowflake hooks support only INSERT, UPDATE, DELETE, or MERGE statements.",
        ),
        (
            "WITH cte AS (SELECT 1) -- INSERT\nSELECT 1",
            "Snowflake hooks support only INSERT, UPDATE, DELETE, or MERGE statements.",
        ),
        (
            "WITH cte AS (SELECT 1) /* DELETE */ SELECT 1",
            "Snowflake hooks support only INSERT, UPDATE, DELETE, or MERGE statements.",
        ),
    ],
)
def test_snowflake_hook_shape_rejects_unsafe_statement_shapes_with_clear_messages(
    sql: str, message: str
) -> None:
    with pytest.raises(HookSqlValidationError) as raised:
        validate_snowflake_hook_sql_shape(sql)

    assert str(raised.value) == message


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE TABLE audit (id INT)",
        "ALTER TABLE audit ADD COLUMN value INT",
        "DROP TABLE audit",
        "COMMIT",
        "UPDATE audit SET value = 1; DELETE FROM audit",
    ],
)
def test_mysql_destination_hook_validation_rejects_ddl_transaction_control_and_multistatements(
    sql: str,
) -> None:
    sync = _sync(hooks={"post_load": [{"sql": sql}]}, destination_type="mysql")

    errors = hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type="mysql")

    assert errors["users"]
    assert "sync.hooks.post_load[1]" in errors["users"][0]


def test_mysql_destination_hook_validation_accepts_transactional_dml() -> None:
    sync = _sync(
        hooks={"post_load": [{"sql": "UPDATE users SET name = 'x';"}]},
        destination_type="mysql",
    )

    assert not hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type="mysql")
    validate_mysql_hook_sql_shape("DELETE FROM users")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM users INTO OUTFILE '/tmp/users.csv'",
        "select /* between keywords */ * from users\nINTO dumpfile '/tmp/users.bin'",
        "SELECT id INTO @user_id FROM users",
        "WITH rows AS (SELECT id FROM users) SELECT * FROM rows /* x */ INTO OUTFILE 'x'",
    ],
)
def test_mysql_destination_hook_rejects_all_select_into_forms(sql: str) -> None:
    with pytest.raises(HookSqlValidationError, match=r"SELECT \.\.\. INTO"):
        validate_mysql_hook_sql_shape(sql)


def test_mysql_destination_hook_does_not_find_into_in_literals_comments_or_identifiers() -> None:
    validate_mysql_hook_sql_shape(
        "SELECT `INTO`, 'INTO OUTFILE', \"INTO DUMPFILE\" /* INTO */ FROM users"
    )
    validate_mysql_hook_sql_shape("INSERT INTO audit VALUES (1)")


def test_direct_engine_call_repeats_capability_validation_before_connectors(
    tmp_path: Path,
) -> None:
    sync = _sync(hooks={"pre_extract": [{"sql": "SELECT 1"}]})

    with pytest.raises(ValueError, match=r"pre_extract.*rest_api"):
        run_sync(
            sync,
            object(),  # type: ignore[arg-type]
            object(),  # type: ignore[arg-type]
            RestApiProfile(type="rest_api", url="https://example.test"),
            tmp_path,
            allow_hooks=True,  # the entry-point gate runs first; this test is about capability
        )


def test_direct_engine_call_accepts_mysql_post_load_capability(tmp_path: Path) -> None:
    sync = _sync(hooks={"post_load": [{"sql": "SELECT 1"}]}, destination_type="mysql")
    assert not sync_hook_capability_errors(sync, source_type="postgres")


def test_backfill_rejects_sync_and_project_hooks_naming_both_features() -> None:
    with pytest.raises(ValidationError, match=r"sync\.backfill.*sync\.hooks"):
        SyncConfig.model_validate(
            {
                "name": "users",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.test"},
                "sync": {
                    "mode": "incremental",
                    "cursor_field": "id",
                    "backfill": {"window": 10, "start": 0},
                    "hooks": {"pre_extract": [{"sql": "SELECT 1"}]},
                },
            }
        )

    backfill = SyncConfig.model_validate(
        {
            "name": "users",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.test"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "id",
                "backfill": {"window": 10, "start": 0},
            },
        }
    )
    project = ProjectConfig.model_validate({"name": "demo", "on_run_start": [{"sql": "SELECT 1"}]})
    message = " ".join(hook_validation_errors(project, [backfill], source_type="postgres")["users"])
    assert "sync.backfill" in message
    assert "on_run_start" in message


def test_hook_validation_defensively_rejects_backfill_with_sync_hooks() -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "users",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.test"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "id",
                "backfill": {"window": 10, "start": 0},
            },
        }
    )
    sync.sync.hooks = SyncHooksConfig(pre_extract=[HookStatement(sql="SELECT 1")])

    errors = hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type="postgres")

    assert errors["users"] == [
        "sync.backfill cannot be combined with sync.hooks in hook v1; both features require "
        "incompatible checkpoint ordering."
    ]


def test_hook_validation_returns_phase_indexed_template_errors() -> None:
    project = ProjectConfig.model_validate(
        {
            "name": "demo",
            "on_run_end": [{"sql": "SELECT '{{ var(\"project_missing\") }}'"}],
        }
    )
    sync = _sync(hooks={"pre_extract": [{"sql": "SELECT '{{ var(\"sync_missing\") }}'"}]})

    errors = hook_validation_errors(project, [sync], source_type="postgres")

    assert errors["users"] == [
        "sync.hooks.pre_extract[1]: pre_extract hook template error type ValueError."
    ]
    assert errors["drt_project"] == [
        "on_run_end hooks are not executed yet.",
        "on_run_end[1]: on_run_end hook template error type ValueError.",
    ]
    assert "sync_missing" not in str(errors)
    assert "project_missing" not in str(errors)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT '{{ ghp_ABCDEF1234567890credential }}'",
        "SELECT '{{ var(\"ghp_ABCDEF1234567890credential\") }}'",
    ],
)
def test_hook_validation_diagnostics_never_echo_credential_shaped_ast_values(sql: str) -> None:
    credential_fragment = "ghp_ABCDEF1234567890credential"
    sync = _sync(hooks={"pre_extract": [{"sql": sql}]})

    errors = hook_validation_errors(ProjectConfig(name="demo"), [sync], source_type="postgres")
    message = " ".join(errors["users"])

    assert "pre_extract[1]" in message
    assert credential_fragment not in message
    assert sql not in message


@pytest.mark.parametrize("command", [["validate"], ["run", "--dry-run"], ["plan", "users"]])
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT '{{ ghp_ABCDEF1234567890credential }}'",
        "SELECT '{{ var(\"ghp_ABCDEF1234567890credential\") }}'",
    ],
)
def test_hook_ast_credentials_never_reach_cli_or_mcp_diagnostics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: list[str],
    sql: str,
) -> None:
    from unittest.mock import MagicMock

    credential_fragment = "ghp_ABCDEF1234567890credential"
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        "drt.config.credentials.load_profile", MagicMock(return_value=MagicMock(type="duckdb"))
    )
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        yaml.safe_dump(
            {
                "name": "users",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.test"},
                "sync": {"hooks": {"pre_extract": [{"sql": sql}]}},
            }
        )
    )

    result = CliRunner().invoke(app, command)
    mcp = mcp_validate(McpContext(tmp_path))
    combined = result.output + json.dumps(mcp)

    assert result.exit_code == 1
    assert "pre_extract[1]" in combined
    assert credential_fragment not in combined


def test_expanded_malformed_hook_sql_is_safe_at_all_loader_boundaries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import MagicMock

    secret = "ghp_EXPANDED_CREDENTIAL_1234567890"
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOOK_SQL_SECRET", secret)
    monkeypatch.setattr(
        "drt.config.credentials.load_profile", MagicMock(return_value=MagicMock(type="duckdb"))
    )
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\nprofile: default\non_run_start:\n  - sql: \"SELECT '${HOOK_SQL_SECRET}' {{\"\n"
    )
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        """name: users
model: SELECT 1
destination: {type: rest_api, url: https://example.test}
sync:
  hooks:
    pre_extract:
      - sql: "SELECT '${HOOK_SQL_SECRET}' {{"
"""
    )

    outputs = [
        CliRunner().invoke(app, ["status", "--check"]).output,
        CliRunner().invoke(app, ["build"]).output,
        CliRunner().invoke(app, ["test"]).output,
        json.dumps(mcp_validate(McpContext(tmp_path))),
    ]
    with pytest.raises(ValueError) as exc_info:
        mcp_list_syncs(McpContext(tmp_path))
    outputs.append(str(exc_info.value))

    for output in outputs:
        assert "TemplateSyntaxError" in output
        assert secret not in output
        assert "SELECT" not in output
        assert "input_value" not in output


def test_jinja_render_errors_are_reported_by_type_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from jinja2 import Template, UndefinedError

    credential_fragment = "ghp_RENDER_FAILURE_CREDENTIAL"

    class BrokenTemplate:
        def render(self, **_context: object) -> str:
            raise UndefinedError(credential_fragment)

    monkeypatch.setattr(
        Template,
        "from_code",
        classmethod(lambda cls, environment, code, globals: BrokenTemplate()),
    )

    with pytest.raises(ValueError) as exc_info:
        render_hook_sql(
            HookStatement(sql="SELECT '{{ run_id }}'"),
            "on_run_start",
            run_id="run-1",
            rows_synced=0,
            status="running",
        )

    assert str(exc_info.value) == "on_run_start hook template error type UndefinedError."
    assert credential_fragment not in str(exc_info.value)


def test_ensure_hook_configuration_raises_named_phase_and_connector_errors() -> None:
    project = ProjectConfig.model_validate({"name": "demo", "on_run_start": [{"sql": "SELECT 1"}]})
    sync = _sync(hooks={"post_load": [{"sql": "SELECT 1"}]})

    with pytest.raises(ValueError) as exc_info:
        ensure_hook_configuration(project, [sync], source_type="rest_api")

    assert str(exc_info.value) == (
        "Invalid hook configuration: drt_project: on_run_start hooks are not executed yet.; "
        "users: post_load is not supported for rest_api yet."
    )


def test_project_hook_validation_requires_project_for_sync_hooks(tmp_path: Path) -> None:
    errors = project_hook_validation_errors(
        tmp_path,
        [_sync(hooks={"post_load": [{"sql": "SELECT 1"}]})],
    )

    assert errors == {
        "drt_project": [
            f"sync.hooks requires drt_project.yml: drt_project.yml not found in {tmp_path}. "
            "Run `drt init` first."
        ]
    }


def test_project_hook_validation_formats_project_schema_errors(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text("name: demo\non_run_start: []\n")

    errors = project_hook_validation_errors(tmp_path, [])

    assert errors == {
        "drt_project": ["on_run_start: List should have at least 1 item after validation, not 0"]
    }


def test_project_hook_validation_returns_project_value_errors(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\non_run_start:\n  - sql: SELECT '${MISSING_HOOK_ENV}'\n"
    )

    errors = project_hook_validation_errors(tmp_path, [])

    assert errors == {
        "drt_project": [
            "on_run_start[1]: an environment variable referenced by the hook is not set"
        ]
    }
    assert "MISSING_HOOK_ENV" not in str(errors)


@pytest.mark.parametrize("target", ["sync", "project"])
def test_malformed_hook_yaml_is_content_free_at_cli_mcp_and_strict_boundaries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target: str
) -> None:
    credential = "ghp_" + "Y" * 24
    monkeypatch.chdir(tmp_path)
    (tmp_path / "syncs").mkdir()
    project_yaml = "name: demo\nprofile: default\n"
    sync_yaml = (
        "name: users\nmodel: SELECT 1\ndestination: {type: rest_api, url: https://example.test}\n"
    )
    if target == "project":
        project_yaml += f"on_run_start:\n  - sql: SELECT '{credential}'\n    broken: [\n"
    else:
        sync_yaml += (
            "sync:\n"
            "  hooks:\n"
            "    pre_extract:\n"
            f"      - sql: SELECT '{credential}'\n"
            "        broken: [\n"
        )
    (tmp_path / "drt_project.yml").write_text(project_yaml)
    (tmp_path / "syncs" / "users.yml").write_text(sync_yaml)

    cli = CliRunner().invoke(app, ["validate", "--output", "json"])
    mcp = mcp_validate(McpContext(tmp_path))
    strict_loader = load_project if target == "project" else load_syncs
    with pytest.raises(ValueError) as exc_info:
        strict_loader(tmp_path)

    combined = cli.output + json.dumps(mcp) + str(exc_info.value)
    filename = "drt_project.yml" if target == "project" else "users.yml"
    error_key = "drt_project" if target == "project" else "users"
    assert cli.exit_code == 1
    assert error_key in mcp["errors"]
    assert filename in combined
    assert "invalid YAML" in combined
    assert "line" in combined and "column" in combined
    assert credential not in combined
    assert "sql: SELECT" not in combined
    assert exc_info.value.__cause__ is None


@pytest.mark.parametrize(
    ("target", "yaml_text", "expected_message"),
    [
        (
            "project",
            "name: demo\nvars: [\n",
            "drt_project.yml: invalid YAML at line 3, column 1",
        ),
        (
            "sync",
            "name: users\nmodel: SELECT 1\n"
            "destination: {type: rest_api, url: https://example.test\nbroken: [\n",
            "users.yml: invalid YAML at line 4, column 7",
        ),
    ],
)
def test_strict_loaders_use_content_free_yaml_error_for_every_malformed_file(
    tmp_path: Path, target: str, yaml_text: str, expected_message: str
) -> None:
    if target == "project":
        path = tmp_path / "drt_project.yml"
        loader = load_project
    else:
        (tmp_path / "syncs").mkdir()
        path = tmp_path / "syncs" / "users.yml"
        loader = load_syncs
    path.write_text(yaml_text)

    with pytest.raises(yaml.YAMLError) as actual_info:
        loader(tmp_path)

    actual = actual_info.value
    assert isinstance(actual, ConfigYamlError)
    assert isinstance(actual, ValueError)
    assert str(actual) == expected_message
    assert "expected" not in str(actual)
    assert actual.__cause__ is None
    assert actual.__context__ is None


@pytest.mark.parametrize(
    ("target", "expected_message"),
    [
        ("project", "drt_project.yml: invalid YAML at line 5, column 1"),
        ("sync", "users.yml: invalid YAML at line 9, column 1"),
    ],
)
def test_strict_loaders_use_exact_content_free_error_for_malformed_hook_files(
    tmp_path: Path, target: str, expected_message: str
) -> None:
    credential = "ghp_ROUND5_YAML_CREDENTIAL"
    if target == "project":
        (tmp_path / "drt_project.yml").write_text(
            f"name: demo\non_run_start:\n  - sql: SELECT '{credential}'\n    broken: [\n"
        )
        loader = load_project
    else:
        (tmp_path / "syncs").mkdir()
        (tmp_path / "syncs" / "users.yml").write_text(
            "name: users\nmodel: SELECT 1\n"
            "destination: {type: rest_api, url: https://example.test}\n"
            "sync:\n  hooks:\n    pre_extract:\n"
            f"      - sql: SELECT '{credential}'\n"
            "        broken: [\n"
        )
        loader = load_syncs

    with pytest.raises(ConfigYamlError) as exc_info:
        loader(tmp_path)

    assert type(exc_info.value) is ConfigYamlError
    assert str(exc_info.value) == expected_message
    assert exc_info.value.args == (expected_message,)
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None
    assert credential not in str(exc_info.value)


@pytest.mark.parametrize("target", ["project", "sync"])
def test_malformed_yaml_is_content_free_for_safe_loader_and_all_cli_boundaries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target: str
) -> None:
    credential = "ghp_ROUND7_YAML_CREDENTIAL"
    monkeypatch.chdir(tmp_path)
    (tmp_path / "syncs").mkdir()
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    sync_path = tmp_path / "syncs" / "users.yml"
    if target == "project":
        (tmp_path / "drt_project.yml").write_text(
            "name: demo\n"
            "description: |\n"
            "  on_run_start: SELECT 'block-scalar-secret'\n"
            "? on_run_start\n"
            f": [SELECT '{credential}'\n"
        )
    else:
        sync_path.write_text(
            "name: users\nmodel: SELECT 1\n"
            "destination: {type: rest_api, url: https://example.test}\n"
            "description: |\n"
            "  on_run_start: SELECT 'block-scalar-secret'\n"
            f"broken: [SELECT '{credential}'\n"
        )

    if target == "project":
        with pytest.raises(ConfigYamlError) as exc_info:
            load_project(tmp_path)
        assert credential not in str(exc_info.value)
    else:
        with pytest.raises(ConfigYamlError) as exc_info:
            load_syncs(tmp_path)
        assert credential not in str(exc_info.value)
        safe = load_syncs_safe(tmp_path)
        assert safe.errors == {"users": ["users.yml: invalid YAML at line 7, column 1"]}

    validate = CliRunner().invoke(app, ["validate", "--output", "json"])
    run = CliRunner().invoke(app, ["run", "--dry-run"])
    mcp = mcp_validate(McpContext(tmp_path))
    combined = validate.output + run.output + json.dumps(mcp)
    assert validate.exit_code == 1
    assert run.exit_code == 1
    assert credential not in combined
    assert "on_run_start: SELECT" not in combined
    assert "block-scalar-secret" not in combined


@pytest.mark.parametrize(
    ("target", "expected_location"),
    [("sync", "sync.hooks.pre_extract[1]"), ("project", "on_run_start[1]")],
)
def test_unset_credential_shaped_hook_env_is_redacted_in_cli_and_mcp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    target: str,
    expected_location: str,
) -> None:
    variable = "GHP_CREDENTIAL_SHAPED_HOOK_VARIABLE"
    monkeypatch.delenv(variable, raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "syncs").mkdir()
    project_yaml = "name: demo\nprofile: default\n"
    sync_yaml = (
        "name: users\nmodel: SELECT 1\ndestination: {type: rest_api, url: https://example.test}\n"
    )
    if target == "project":
        project_yaml += f"on_run_start:\n  - sql: SELECT '${{{variable}}}'\n"
    else:
        sync_yaml += f"sync:\n  hooks:\n    pre_extract:\n      - sql: SELECT '${{{variable}}}'\n"
    (tmp_path / "drt_project.yml").write_text(project_yaml)
    (tmp_path / "syncs" / "users.yml").write_text(sync_yaml)

    cli = CliRunner().invoke(app, ["validate", "--output", "json"])
    mcp = mcp_validate(McpContext(tmp_path))
    combined = cli.output + json.dumps(mcp)

    assert cli.exit_code == 1
    assert expected_location in combined
    assert "an environment variable referenced by the hook is not set" in combined
    assert variable not in combined


@pytest.mark.parametrize(
    ("target", "hook_value", "expected_location"),
    [
        ("sync", "${CUSTOMER_ADMIN_TOKEN}", "sync.hooks"),
        ("sync", ["${CUSTOMER_ADMIN_TOKEN}"], "sync.hooks[1]"),
        (
            "sync",
            {"pre_extract": "${CUSTOMER_ADMIN_TOKEN}"},
            "sync.hooks.pre_extract[1]",
        ),
        ("project", "${CUSTOMER_ADMIN_TOKEN}", "on_run_start[1]"),
        ("project", ["${CUSTOMER_ADMIN_TOKEN}"], "on_run_start[1]"),
        ("project", {"sql": "${CUSTOMER_ADMIN_TOKEN}"}, "on_run_start[1]"),
    ],
    ids=[
        "sync-scalar",
        "sync-list",
        "sync-mapping",
        "project-scalar",
        "project-list",
        "project-mapping",
    ],
)
def test_unset_env_in_hook_containers_has_no_original_error_in_exception_graph(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    target: str,
    hook_value: object,
    expected_location: str,
) -> None:
    variable = "CUSTOMER_ADMIN_TOKEN"
    monkeypatch.delenv(variable, raising=False)
    monkeypatch.chdir(tmp_path)
    project: dict[str, object] = {"name": "demo", "profile": "default"}
    sync: dict[str, object] = {
        "name": "users",
        "model": "SELECT 1",
        "destination": {"type": "rest_api", "url": "https://example.test"},
    }
    if target == "project":
        project["on_run_start"] = hook_value
    else:
        sync["sync"] = {"hooks": hook_value}
    (tmp_path / "drt_project.yml").write_text(yaml.safe_dump(project))
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(yaml.safe_dump(sync))

    cli = CliRunner().invoke(app, ["validate", "--output", "json"])
    mcp = mcp_validate(McpContext(tmp_path))
    strict_loader = load_project if target == "project" else load_syncs
    with pytest.raises(ConfigValidationError) as exc_info:
        strict_loader(tmp_path)

    combined = cli.output + json.dumps(mcp) + str(exc_info.value)
    assert cli.exit_code == 1
    assert expected_location in combined
    assert "an environment variable referenced by the hook is not set" in combined
    assert variable not in combined
    assert "Environment variable ${" not in combined
    graph = list(_exception_graph_values(exc_info.value))
    graph_text = "\n".join(text for value in graph for text in (str(value), repr(value)))
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None
    assert not any(type(value) is ValueError for value in graph)
    assert variable not in graph_text
    assert "Environment variable ${" not in graph_text


@pytest.mark.parametrize("target", ["project", "sync"])
def test_strict_loaders_preserve_original_validation_error_for_non_hook_configs(
    tmp_path: Path, target: str
) -> None:
    if target == "project":
        (tmp_path / "drt_project.yml").write_text("profile: default\n")
        loader = load_project
    else:
        (tmp_path / "syncs").mkdir()
        (tmp_path / "syncs" / "users.yml").write_text("name: users\nmodel: SELECT 1\n")
        loader = load_syncs

    with pytest.raises(ValidationError) as exc_info:
        loader(tmp_path)

    assert type(exc_info.value) is ValidationError
    assert exc_info.value.errors()


def test_hook_schema_failure_remains_pydantic_compatible_without_retaining_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "ghp_PYDANTIC_COMPATIBILITY_SECRET"
    monkeypatch.setenv("HOOK_SECRET", secret)
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        """name: users
model: SELECT 1
destination: {type: rest_api, url: https://example.test}
sync:
  hooks:
    pre_extract:
      - sql: "SELECT '${HOOK_SECRET}' {{"
"""
    )

    with pytest.raises(ValidationError) as exc_info:
        load_syncs(tmp_path)

    assert isinstance(exc_info.value, HookValidationError)
    assert exc_info.value.errors()
    assert secret not in str(exc_info.value)
    assert "input_value" not in str(exc_info.value)


@pytest.mark.parametrize("target", ["project", "sync"])
def test_hook_validation_exception_graph_retains_no_authored_or_expanded_sql(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target: str
) -> None:
    variable = "ROUND5_HOOK_GRAPH_SECRET"
    credential = "ghp_ROUND5_EXPANDED_CREDENTIAL"
    authored_sql = f"SELECT '${{{variable}}}' {{" + "{"
    expanded_sql = f"SELECT '{credential}' {{" + "{"
    monkeypatch.setenv(variable, credential)
    if target == "project":
        (tmp_path / "drt_project.yml").write_text(
            f'name: demo\non_run_start:\n  - sql: "{authored_sql}"\n'
        )
        loader = load_project
    else:
        (tmp_path / "syncs").mkdir()
        (tmp_path / "syncs" / "users.yml").write_text(
            "name: users\nmodel: SELECT 1\n"
            "destination: {type: rest_api, url: https://example.test}\n"
            "sync:\n  hooks:\n    pre_extract:\n"
            f'      - sql: "{authored_sql}"\n'
        )
        loader = load_syncs

    with pytest.raises(HookValidationError) as exc_info:
        loader(tmp_path)

    graph_text = "\n".join(
        text
        for value in _exception_graph_values(exc_info.value)
        for text in (str(value), repr(value))
    )
    for sensitive in (authored_sql, expanded_sql, credential, variable, "SELECT"):
        assert sensitive not in graph_text
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None
    assert all("ctx" not in error for error in exc_info.value.errors(include_url=False))


def test_offline_validation_skips_source_connector_checks_without_a_profile(
    tmp_path: Path,
) -> None:
    """No profile (offline CI) is not a hook error; `drt run` enforces eligibility."""
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\nprofile: missing\non_run_start:\n  - sql: SELECT 1\n"
    )

    assert project_hook_validation_errors(tmp_path, []) == {
        "drt_project": ["on_run_start hooks are not executed yet."]
    }


def test_project_run_hook_validation_requires_explicit_entry_point_opt_in(
    tmp_path: Path,
) -> None:
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\nprofile: missing\non_run_start:\n  - sql: SELECT 1\n"
    )

    assert project_hook_validation_errors(tmp_path, []) == {
        "drt_project": ["on_run_start hooks are not executed yet."]
    }
    assert project_hook_validation_errors(tmp_path, [], allow_project_run_hooks=True) == {}


def test_offline_validation_still_checks_templates_without_a_profile(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text(
        'name: demo\nprofile: missing\non_run_start:\n  - sql: "{{ run_id.__class__ }}"\n'
    )

    errors = project_hook_validation_errors(tmp_path, [])

    assert list(errors) == ["drt_project"]
    assert "on_run_start hooks are not executed yet." in errors["drt_project"]
    assert any("on_run_start[1]" in error for error in errors["drt_project"])


_PROFILE_FILE_CASES = [
    pytest.param("profiles: []\n", True, id="profiles-list"),
    pytest.param("profiles:\n  default: null\n", True, id="null-profile"),
    pytest.param("not-a-mapping\n", True, id="scalar-top-level"),
    pytest.param("profiles:\n  default: [\n", True, id="malformed-yaml"),
    pytest.param(None, False, id="missing-file"),
    pytest.param(
        "profiles:\n  another:\n    type: duckdb\n    database: ':memory:'\n",
        False,
        id="absent-profile-in-valid-mapping",
    ),
]


def _write_profile_hook_project(tmp_path: Path, profile_yaml: str | None) -> None:
    drt_dir = tmp_path / ".drt"
    drt_dir.mkdir()
    if profile_yaml is not None:
        (drt_dir / "profiles.yml").write_text(profile_yaml)
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\nprofile: default\non_run_start:\n  - sql: SELECT 1\n"
    )


def test_broken_profile_symlink_is_offline_missing_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_profile_hook_project(tmp_path, None)
    profiles_path = tmp_path / ".drt" / "profiles.yml"
    profiles_path.symlink_to(tmp_path / ".drt" / "profiles-gone.yml")
    monkeypatch.setattr(
        "drt.config.credentials._config_dir", lambda override=None: tmp_path / ".drt"
    )

    assert project_hook_validation_errors(tmp_path, []) == {
        "drt_project": ["on_run_start hooks are not executed yet."]
    }


@pytest.mark.parametrize("key", ["on_run_strat", "on_run_starts", "on_runs_end"])
def test_project_config_rejects_likely_hook_key_typos(key: str) -> None:
    with pytest.raises(ValidationError, match=key):
        ProjectConfig.model_validate({"name": "demo", key: [{"sql": "SELECT 1"}]})


def test_sync_hooks_reject_unknown_keys() -> None:
    with pytest.raises(ValidationError, match="post_extrac"):
        SyncHooksConfig.model_validate({"post_extrac": [{"sql": "SELECT 1"}]})


def test_validation_resolves_the_profile_like_drt_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """--profile > DRT_PROFILE > drt_project.yml, so validate checks the real source type."""
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\nprofile: from_project\non_run_start:\n  - sql: SELECT 1\n"
    )
    drt_dir = tmp_path / ".drt"
    drt_dir.mkdir()
    (drt_dir / "profiles.yml").write_text(
        "profiles:\n"
        "  from_env:\n"
        "    type: duckdb\n"
        "    database: ':memory:'\n"
        "  from_flag:\n"
        "    type: duckdb\n"
        "    database: ':memory:'\n"
    )
    monkeypatch.setattr("drt.config.credentials._config_dir", lambda override=None: drt_dir)
    seen: list[str] = []

    def fake_load_profile(name: str) -> object:
        seen.append(name)
        return type("P", (), {"type": "rest_api"})()

    monkeypatch.setattr("drt.config.credentials.load_profile", fake_load_profile)
    monkeypatch.setenv("DRT_PROFILE", "from_env")

    errors = project_hook_validation_errors(tmp_path, [])
    assert seen == ["from_env"]
    assert errors["drt_project"] == ["on_run_start hooks are not executed yet."]

    seen.clear()
    project_hook_validation_errors(tmp_path, [], profile_name="from_flag")
    assert seen == ["from_flag"]


def test_hook_fingerprint_is_keyed_and_stores_no_sql() -> None:
    secret_sql = "CALL rotate('sk-live-do-not-publish')"
    sync = _sync(hooks={"pre_extract": [{"sql": secret_sql}]})
    project = ProjectConfig.model_validate({"name": "demo", "on_run_end": [{"sql": "SELECT 2"}]})

    first = hook_config_digest(project, sync, key=b"one")
    second = hook_config_digest(project, sync, key=b"two")

    assert first is not None and first.startswith("hmac-sha256:")
    assert first != second
    assert secret_sql not in first
    assert configured_hook_phases(project, sync) == (
        "pre_extract",
        "on_run_end",
    )


def test_plan_fingerprint_binds_project_hooks_without_sql(tmp_path: Path) -> None:
    from drt.cli._plan_runner import sync_fingerprint

    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        "name: users\nmodel: SELECT 1\ndestination: {type: rest_api, url: https://example.test}\n"
    )
    (sync,) = load_syncs(tmp_path)
    plain = ProjectConfig(name="demo")
    hooked = ProjectConfig.model_validate(
        {"name": "demo", "on_run_start": [{"sql": "CALL secret_proc()"}]}
    )

    before = sync_fingerprint(sync, tmp_path, project=plain, plan_key=b"plan-key")
    after = sync_fingerprint(sync, tmp_path, project=hooked, plan_key=b"plan-key")

    assert before != after
    assert "secret_proc" not in after

    sync_hooked = _sync(hooks={"pre_extract": [{"sql": "CALL sync_secret()"}]})
    sync_after = sync_fingerprint(sync_hooked, tmp_path, project=plain, plan_key=b"plan-key")
    assert before != sync_after
    assert "sync_secret" not in sync_after


def test_non_hook_plan_fingerprints_match_the_pre_hooks_golden_values() -> None:
    """A defaulted hooks field must not invalidate plans made before hooks."""
    sync = _sync()
    profile = RestApiProfile(type="rest_api", url="https://source.example.test")
    key = b"round-8-compatibility-key"

    # Captured from origin/main's model_dump(mode="json") representation, before
    # SyncOptions.hooks existed. The values are intentionally fixed so changing
    # the compatibility shape cannot silently update this contract.
    assert (
        config_hash(sync)
        == "sha256:010c050d9faa79a5f9353e9b27794ea41e0aee2ef0fd549aab952711f312500f"
    )
    assert (
        environment_fingerprint(sync, {"region": "us"}, profile, key)
        == "hmac-sha256:263f469cd7aede8634241092f483a87f"
    )


def test_secret_scanner_covers_sync_and_project_hook_sql(tmp_path: Path) -> None:
    token_a = "ghp_" + "A" * 24
    token_b = "sk-live-" + "B" * 24
    (tmp_path / "drt_project.yml").write_text(
        f"name: demo\non_run_start:\n  - sql: SELECT '{token_a}'\n"
    )
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        f"""name: users
model: SELECT 1
destination: {{type: rest_api, url: https://example.test}}
sync:
  hooks:
    pre_extract:
      - sql: SELECT '{token_b}'
"""
    )

    findings = find_hardcoded_secrets(tmp_path)
    assert {(finding.sync_name, finding.path) for finding in findings} == {
        ("drt_project", "on_run_start.[0].sql"),
        ("users", "sync.hooks.pre_extract.[0].sql"),
    }


def test_cli_and_mcp_validate_report_the_same_capability_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / ".drt").mkdir()
    (tmp_path / ".drt" / "profiles.yml").write_text(
        "profiles:\n  default:\n    type: duckdb\n    database: ':memory:'\n"
    )
    (tmp_path / "drt_project.yml").write_text("name: demo\nprofile: default\n")
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        """name: users
model: SELECT 1
destination: {type: rest_api, url: https://example.test}
sync:
  hooks:
    post_load:
      - sql: SELECT 1
"""
    )
    monkeypatch.chdir(tmp_path)

    cli = CliRunner().invoke(app, ["validate"], catch_exceptions=False)
    mcp = mcp_validate(McpContext(tmp_path))

    assert cli.exit_code == 1
    assert "post_load" in cli.output
    assert "post_load" in " ".join(mcp["errors"]["users"])
    assert "not supported for rest_api yet" in cli.output
    assert "not supported for rest_api yet" in " ".join(mcp["errors"]["users"])


def test_mcp_validate_strict_promotes_project_hook_secret(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.config.profiles import DuckDBProfile

    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: DuckDBProfile(type="duckdb", database=":memory:"),
    )
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\non_run_start:\n  - sql: SELECT 'ghp_" + "D" * 24 + "'\n"
    )
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        "name: users\nmodel: SELECT 1\ndestination: {type: rest_api, url: https://example.test}\n"
    )

    response = mcp_validate(McpContext(tmp_path), strict=True)

    assert response["warnings"]["drt_project"]
    assert response["errors"]["drt_project"] == ["on_run_start hooks are not executed yet."]


def test_docs_structurally_omit_hook_sql_even_with_full_labels(tmp_path: Path) -> None:
    secret_sql = "CALL publish('ghp_abcdefghijklmnopqrstuvwxyz123456')"
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\nprofile: default\nsource: {type: postgres}\n"
    )
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        f"""name: users
model: SELECT 1
destination:
  type: rest_api
  url: https://internal.example.test
sync:
  hooks:
    pre_extract:
      - sql: |
          {secret_sql}
"""
    )

    _path, text = collect_sync_yaml_texts(tmp_path)["users"]
    assert "« hook SQL omitted »" in text
    assert secret_sql not in text

    manifest_json = json.dumps(build_manifest(tmp_path, full_labels=True).to_dict())
    assert secret_sql not in manifest_json
    assert "CALL publish" not in manifest_json


@pytest.mark.parametrize("full_labels", [False, True])
@pytest.mark.parametrize(
    "hook_definition",
    [
        """hook_sql: &hook_sql CALL publish('ghp_anchor_secret')
sync:
  hooks:
    pre_extract:
      - sql: *hook_sql
""",
        """hook_defaults: &hook_defaults
  sql: CALL publish('ghp_merge_secret')
  timeout: 5m
sync:
  hooks:
    pre_extract:
      - <<: *hook_defaults
""",
    ],
)
def test_docs_omit_hook_sql_from_aliases_and_merges(
    tmp_path: Path, full_labels: bool, hook_definition: str
) -> None:
    (tmp_path / "drt_project.yml").write_text(
        "name: demo\nprofile: default\nsource: {type: postgres}\n"
    )
    syncs = tmp_path / "syncs"
    syncs.mkdir()
    (syncs / "users.yml").write_text(
        "name: users\n"
        "model: SELECT 1\n"
        "destination: {type: rest_api, url: https://internal.example.test}\n" + hook_definition
    )

    _path, text = collect_sync_yaml_texts(tmp_path)["users"]
    manifest_json = json.dumps(build_manifest(tmp_path, full_labels=full_labels).to_dict())

    assert "ghp_anchor_secret" not in text
    assert "ghp_merge_secret" not in text
    assert "CALL publish" not in text
    assert "ghp_anchor_secret" not in manifest_json
    assert "ghp_merge_secret" not in manifest_json
    assert "CALL publish" not in manifest_json


def test_generated_schema_requires_object_statements_and_nonempty_phases() -> None:
    from drt.config.schema import generate_project_schema, generate_sync_schema

    sync_schema = json.dumps(generate_sync_schema())
    project_schema = json.dumps(generate_project_schema())
    assert "HookStatement" in sync_schema
    assert '"minItems": 1' in sync_schema
    assert "HookStatement" in project_schema
    assert '"minItems": 1' in project_schema


@pytest.mark.parametrize(
    "sql",
    [
        "{{ cycler.__init__.__globals__.os.getcwd() }}",
        "{{ cycler.__init__.__globals__.os.environ }}",
        "{{ joiner }}",
        "{{ namespace }}",
        "{{ lipsum.__globals__ }}",
        "{{ dict }}",
        "{{ range(3) }}",
        "{{ ''.__class__.__mro__ }}",
        "{{ run_id.__class__ }}",
        "{{ run_id.__init__.__globals__ }}",
        "{{ run_id|upper }}",
        "{{ var('a')['x'] }}",
        "{{ var('a').__class__ }}",
        "{{ var(run_id) }}",
        "{{ self }}",
        "{{ config }}",
        "{% set x = 1 %}{{ x }}",
        "{% for i in [1] %}{{ i }}{% endfor %}",
        "{% include 'x' %}",
        "{% import 'x' as y %}",
        "{{ 1 + 1 }}",
        "{{ run_id if status else status }}",
    ],
)
def test_hook_template_language_is_interpolation_only(sql: str) -> None:
    with pytest.raises(ValueError, match="hook template error") as excinfo:
        render_hook_sql(
            HookStatement(sql=sql),
            "on_run_end",
            run_id="r",
            rows_synced=1,
            status="success",
        )
    # Diagnostics describe the construct, never the authored SQL.
    assert sql not in str(excinfo.value)


def test_hook_template_rejects_context_names_from_other_phases() -> None:
    with pytest.raises(ValueError, match="hook template error"):
        render_hook_sql(
            HookStatement(sql="{{ sync_name }}"),
            "on_run_start",
            run_id="r",
            rows_synced=0,
            status="running",
        )


_UNLOADABLE_PROFILES = {
    "missing-file": None,
    "profiles-list": "profiles: []\n",
    "null-profile": "default: null\n",
    "scalar": "just a string\n",
    "malformed-yaml": "profiles: [unclosed\n",
    "invalid-utf8": b"\xff\xfe\x00bad",
}


def _write_profiles(home: Path, content: str | bytes | None) -> None:
    profiles = home / ".drt" / "profiles.yml"
    profiles.parent.mkdir(parents=True, exist_ok=True)
    if content is None:
        profiles.unlink(missing_ok=True)
    elif isinstance(content, bytes):
        profiles.write_bytes(content)
    else:
        profiles.write_text(content)


@pytest.mark.parametrize("kind", list(_UNLOADABLE_PROFILES))
def test_unloadable_profile_skips_only_the_source_connector_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """validate never parses profile files itself: any profile problem skips the source check.

    ``drt run`` always has the real profile, enforces the same rule and reports profile errors
    through its own paths, so validation neither crashes nor echoes loader text.
    """
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    _write_profiles(home, _UNLOADABLE_PROFILES[kind])
    project = tmp_path / "project"
    project.mkdir()
    (project / "drt_project.yml").write_text(
        "name: demo\nprofile: default\non_run_start:\n  - sql: SELECT 1\n"
        'on_run_end:\n  - sql: "{{ run_id.__class__ }}"\n'
    )

    errors = project_hook_validation_errors(project, [])

    # Template errors are still reported; no connector error, no crash, no profile text.
    assert list(errors) == ["drt_project"]
    assert "on_run_start hooks are not executed yet." in errors["drt_project"]
    assert "on_run_end hooks are not executed yet." in errors["drt_project"]
    assert any(error.startswith("on_run_end[1]") for error in errors["drt_project"])
    assert all("profile" not in error.lower() for error in errors["drt_project"])


def test_directory_or_unreadable_profiles_path_never_crashes_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    (home / ".drt" / "profiles.yml").mkdir(parents=True)  # a directory where the file belongs
    project = tmp_path / "project"
    project.mkdir()
    (project / "drt_project.yml").write_text(
        "name: demo\nprofile: default\non_run_start:\n  - sql: SELECT 1\n"
    )

    assert project_hook_validation_errors(project, []) == {
        "drt_project": ["on_run_start hooks are not executed yet."]
    }
