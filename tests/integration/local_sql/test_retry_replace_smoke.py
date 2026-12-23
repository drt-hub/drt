"""Live Postgres proof that ``drt retry`` cannot destroy a replaced table.

Replaying the Dead Letter Queue of a ``mode: replace`` sync used to truncate the
rows the run had delivered (``truncate``), or drop the queued row without ever
delivering it (``swap``). A mock cursor cannot show either.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from drt.cli.commands.retry import RetryNotSupportedError, replay_dead_letters
from drt.config.models import ProjectConfig, SyncConfig
from drt.destinations.postgres import PostgresDestination
from drt.state.dlq import DeadLetter, DlqStore

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

psycopg2 = pytest.importorskip("psycopg2")
testcontainers_postgres = pytest.importorskip("testcontainers.postgres")


@pytest.mark.parametrize("strategy", ["truncate", "swap"])
def test_retry_leaves_replaced_table_and_queue_untouched(tmp_path: Path, strategy: str) -> None:
    require_docker()
    with testcontainers_postgres.PostgresContainer("postgres:16-alpine", driver=None) as pg:
        conn = psycopg2.connect(pg.get_connection_url())
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL)")
            sync = SyncConfig(
                name="users",
                model="select 1",
                destination={
                    "type": "postgres",
                    "host": pg.get_container_host_ip(),
                    "port": int(pg.get_exposed_port(5432)),
                    "dbname": pg.dbname,
                    "user": pg.username,
                    "password": pg.password,
                    "table": "users",
                    "upsert_key": ["id"],
                },
                sync={
                    "mode": "replace",
                    "replace_strategy": strategy,
                    "on_error": "skip",
                    "dlq": {"enabled": True},
                },
            )
            destination = PostgresDestination()
            rows = [{"id": 1, "name": "a"}, {"id": 2, "name": None}, {"id": 3, "name": "c"}]
            result = destination.load(rows, sync.destination, sync.sync)
            destination.finalize_sync(sync.destination, sync.sync)
            assert (result.success, result.failed) == (2, 1)

            store = DlqStore(tmp_path)
            store.append("users", [DeadLetter(record=rows[1], error_message="null name")])
            with conn.cursor() as cur:
                cur.execute("ALTER TABLE users ALTER COLUMN name DROP NOT NULL")

            with pytest.raises(RetryNotSupportedError, match="sync.mode: replace"):
                replay_dead_letters(
                    sync,
                    project=ProjectConfig(name="t", version="0.1", profile="p"),
                    project_dir=tmp_path,
                )

            with conn.cursor() as cur:
                cur.execute("SELECT id FROM users ORDER BY id")
                assert cur.fetchall() == [(1,), (3,)]
            assert store.depth("users") == 1
        finally:
            conn.close()
