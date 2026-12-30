"""Credential-gated Databricks destination post_load hook smoke test.

This test is intentionally not part of the normal local/unit commands and is
not run by this change. It requires the DWH smoke workflow credentials.
"""

from __future__ import annotations

import pytest

from drt.config.models import DatabricksDestinationConfig
from drt.destinations.databricks import DatabricksDestination
from drt.sources.base import HookExecutionStatement

from .conftest import require_env, unique_table

pytestmark = pytest.mark.dwh_smoke

dbsql = pytest.importorskip("databricks.sql")

HOST_ENV = "DRT_SMOKE_DATABRICKS_HOST"
HTTP_PATH_ENV = "DRT_SMOKE_DATABRICKS_HTTP_PATH"
TOKEN_ENV = "DRT_SMOKE_DATABRICKS_TOKEN"


def test_databricks_destination_post_load_hook_commits_one_dml_and_tags() -> None:
    creds = require_env(
        HOST_ENV,
        HTTP_PATH_ENV,
        TOKEN_ENV,
        "DRT_SMOKE_DATABRICKS_CATALOG",
        "DRT_SMOKE_DATABRICKS_SCHEMA",
    )
    catalog = creds["DRT_SMOKE_DATABRICKS_CATALOG"]
    schema = creds["DRT_SMOKE_DATABRICKS_SCHEMA"]
    table = unique_table("DRT_HOOK")
    table_fq = f"`{catalog}`.`{schema}`.`{table}`"
    config = DatabricksDestinationConfig(
        type="databricks",
        host_env=HOST_ENV,
        http_path_env=HTTP_PATH_ENV,
        token_env=TOKEN_ENV,
        catalog=catalog,
        schema=schema,
        table=table,
    )

    conn = dbsql.connect(
        server_hostname=creds[HOST_ENV],
        http_path=creds[HTTP_PATH_ENV],
        access_token=creds[TOKEN_ENV],
    )
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {table_fq} (id INT, value STRING) USING DELTA")
            cur.execute(f"INSERT INTO {table_fq} VALUES (1, 'before')")

        outcomes = DatabricksDestination().execute_hook(
            [HookExecutionStatement(f"UPDATE {table_fq} SET value = 'after' WHERE id = 1", 30.0)],
            config,
            {"phase": "post_load"},
            {"sync": "databricks_hook_smoke", "run_id": "smoke-run-1431"},
        )
        assert [outcome.status for outcome in outcomes] == ["success"]

        with conn.cursor() as cur:
            cur.execute(f"SELECT value FROM {table_fq} WHERE id = 1")
            assert cur.fetchone() == ("after",)
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table_fq}")
        conn.close()
