"""replace_strategy: swap must not half-apply when something depends on the table."""

from __future__ import annotations

from pathlib import Path

import pytest

from drt.config.credentials import PostgresProfile
from drt.config.models import SyncConfig
from drt.destinations.postgres import PostgresDestination
from drt.engine.sync import run_sync
from tests.unit.test_engine import FakeSource

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke


@pytest.mark.parametrize(
    "dependent",
    [
        "CREATE VIEW report AS SELECT * FROM swapped",
        "CREATE MATERIALIZED VIEW report AS SELECT * FROM swapped",
        "CREATE TABLE report (id INT REFERENCES swapped (id))",
    ],
    ids=["view", "materialized_view", "foreign_key"],
)
def test_a_dependent_object_leaves_the_live_table_unchanged(tmp_path: Path, dependent: str) -> None:
    require_docker()
    psycopg2 = pytest.importorskip("psycopg2")
    postgres = pytest.importorskip("testcontainers.postgres")

    with postgres.PostgresContainer(
        "postgres:16-alpine", username="drt", password="drt", dbname="drt", driver=None
    ) as container:
        connect = {
            "host": container.get_container_host_ip(),
            "port": int(container.get_exposed_port(5432)),
            "dbname": "drt",
            "user": "drt",
            "password": "drt",
        }
        connection = psycopg2.connect(**connect)
        connection.autocommit = True
        sync = SyncConfig.model_validate(
            {
                "name": "swapped",
                "model": "SELECT 1",
                "destination": {
                    "type": "postgres",
                    "table": "public.swapped",
                    "upsert_key": ["id"],
                    **connect,
                },
                "sync": {"mode": "replace", "replace_strategy": "swap"},
            }
        )

        def run() -> None:
            run_sync(
                sync,
                FakeSource([{"id": 1, "v": "new"}]),
                PostgresDestination(),
                PostgresProfile(type="postgres", **connect),
                tmp_path,
            )

        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE swapped (id INT PRIMARY KEY, v TEXT)")
                cursor.execute("INSERT INTO swapped VALUES (1, 'old')")
                cursor.execute(dependent)
                for _ in range(2):
                    with pytest.raises(psycopg2.errors.DependentObjectsStillExist):
                        run()
                    cursor.execute("SELECT v FROM swapped")
                    assert cursor.fetchall() == [("old",)]
                    cursor.execute("SELECT to_regclass('public.swapped__drt_old')")
                    assert cursor.fetchone() == (None,)

                cursor.execute(
                    "DROP TABLE report"
                    if dependent.startswith("CREATE TABLE")
                    else dependent.replace("CREATE", "DROP").split(" AS ")[0]
                )
                run()
                cursor.execute("SELECT v FROM swapped")
                assert cursor.fetchall() == [("new",)]
        finally:
            connection.close()
