"""Live Snowflake destination post_load hook coverage for ADR 0022 / #1431.

This test is deliberately credential-gated and is never run against a live
warehouse by the normal local/unit test commands.
"""

from __future__ import annotations

import os
from typing import Any

import pytest

from drt.config.models import SnowflakeDestinationConfig
from drt.destinations.snowflake import SnowflakeDestination
from drt.sources.base import HookExecutionStatement

from .conftest import require_env, unique_table

pytestmark = pytest.mark.dwh_smoke

snowflake_connector = pytest.importorskip("snowflake.connector")

ACCOUNT_ENV = "DRT_SMOKE_SNOWFLAKE_ACCOUNT"
USER_ENV = "DRT_SMOKE_SNOWFLAKE_USER"
PASSWORD_ENV = "DRT_SMOKE_SNOWFLAKE_PASSWORD"
KEY_ENV = "DRT_SMOKE_SNOWFLAKE_PRIVATE_KEY"


def _require_creds() -> dict[str, str]:
    if not os.environ.get(KEY_ENV) and not os.environ.get(PASSWORD_ENV):
        pytest.skip(
            "Snowflake smoke auth not set: need DRT_SMOKE_SNOWFLAKE_PRIVATE_KEY "
            "(preferred) or DRT_SMOKE_SNOWFLAKE_PASSWORD."
        )
    return require_env(
        ACCOUNT_ENV,
        USER_ENV,
        "DRT_SMOKE_SNOWFLAKE_DATABASE",
        "DRT_SMOKE_SNOWFLAKE_SCHEMA",
        "DRT_SMOKE_SNOWFLAKE_WAREHOUSE",
    )


def _connect(creds: dict[str, str]) -> Any:
    auth: dict[str, object] = {}
    if os.environ.get(KEY_ENV):
        from drt.config.credentials import load_snowflake_private_key

        auth["private_key"] = load_snowflake_private_key(os.environ[KEY_ENV])
    else:
        auth["password"] = os.environ[PASSWORD_ENV]
    return snowflake_connector.connect(
        account=creds[ACCOUNT_ENV],
        user=creds[USER_ENV],
        warehouse=creds["DRT_SMOKE_SNOWFLAKE_WAREHOUSE"],
        database=creds["DRT_SMOKE_SNOWFLAKE_DATABASE"],
        schema=creds["DRT_SMOKE_SNOWFLAKE_SCHEMA"],
        **auth,
    )


def test_snowflake_destination_post_load_hook_commits_dml_and_tags() -> None:
    creds = _require_creds()
    table = unique_table("DRT_HOOK")
    table_fq = (
        f"{creds['DRT_SMOKE_SNOWFLAKE_DATABASE']}.{creds['DRT_SMOKE_SNOWFLAKE_SCHEMA']}.{table}"
    )
    auth = (
        {"private_key_env": KEY_ENV} if os.environ.get(KEY_ENV) else {"password_env": PASSWORD_ENV}
    )
    config = SnowflakeDestinationConfig(
        type="snowflake",
        account_env=ACCOUNT_ENV,
        user_env=USER_ENV,
        **auth,
        database=creds["DRT_SMOKE_SNOWFLAKE_DATABASE"],
        schema=creds["DRT_SMOKE_SNOWFLAKE_SCHEMA"],
        table=table,
        warehouse=creds["DRT_SMOKE_SNOWFLAKE_WAREHOUSE"],
    )

    conn = _connect(creds)
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {table_fq} (id INTEGER, value VARCHAR)")
            cur.execute(f"INSERT INTO {table_fq} VALUES (1, 'before')")

        outcomes = SnowflakeDestination().execute_hook(
            [HookExecutionStatement(f"UPDATE {table_fq} SET value = 'after' WHERE id = 1", 30.0)],
            config,
            {"phase": "post_load"},
            {"sync": "snowflake_hook_smoke", "run_id": "smoke-run-1431"},
        )
        assert [outcome.status for outcome in outcomes] == ["success"]

        with conn.cursor() as cur:
            cur.execute(f"SELECT value FROM {table_fq} WHERE id = 1")
            assert cur.fetchone() == ("after",)
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table_fq}")
        conn.close()
