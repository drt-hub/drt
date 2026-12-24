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


def test_serial_sequence_survives_two_swaps(tmp_path: Path) -> None:
    """A SERIAL default must keep its sequence after each promoted shadow."""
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

        def run(value: str) -> None:
            run_sync(
                sync,
                FakeSource([{"value": value}]),
                PostgresDestination(),
                PostgresProfile(type="postgres", **connect),
                tmp_path,
            )

        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE swapped (id SERIAL PRIMARY KEY, value TEXT)")
                cursor.execute("INSERT INTO swapped (value) VALUES ('old')")

                run("first")
                cursor.execute("INSERT INTO swapped (value) VALUES ('manual-1') RETURNING id")
                first_id = cursor.fetchone()[0]

                run("second")
                cursor.execute("INSERT INTO swapped (value) VALUES ('manual-2') RETURNING id")
                second_id = cursor.fetchone()[0]

                assert second_id > first_id
                cursor.execute("SELECT pg_get_serial_sequence('public.swapped', 'id')")
                assert cursor.fetchone() == ("public.swapped_id_seq",)
        finally:
            connection.close()


@pytest.mark.parametrize("image", ["postgres:16-alpine", "postgres:17-alpine"])
def test_swap_preserves_owner_table_and_column_grants(tmp_path: Path, image: str) -> None:
    """The promoted table must not lose explicit ACLs or gain default ACLs."""
    require_docker()
    psycopg2 = pytest.importorskip("psycopg2")
    postgres = pytest.importorskip("testcontainers.postgres")

    with postgres.PostgresContainer(
        image, username="drt", password="drt", dbname="drt", driver=None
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
        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE ROLE swap_owner NOLOGIN")
                cursor.execute("CREATE ROLE swap_reader NOLOGIN")
                cursor.execute("CREATE TABLE swapped (id INT PRIMARY KEY, value TEXT)")
                cursor.execute("ALTER TABLE swapped OWNER TO swap_owner")
                cursor.execute("GRANT SELECT ON swapped TO swap_reader WITH GRANT OPTION")
                cursor.execute("GRANT UPDATE (value) ON swapped TO swap_reader")
                cursor.execute("GRANT SELECT (id) ON swapped TO PUBLIC")
                cursor.execute(
                    "ALTER DEFAULT PRIVILEGES IN SCHEMA public "
                    "GRANT INSERT ON TABLES TO swap_reader"
                )
                cursor.execute("INSERT INTO swapped VALUES (1, 'old')")

                run_sync(
                    sync,
                    FakeSource([{"id": 2, "value": "new"}]),
                    PostgresDestination(),
                    PostgresProfile(type="postgres", **connect),
                    tmp_path,
                )

                cursor.execute(
                    "SELECT pg_get_userbyid(c.relowner) FROM pg_class c "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = 'public' AND c.relname = 'swapped'"
                )
                assert cursor.fetchone() == ("swap_owner",)
                cursor.execute(
                    "SELECT is_grantable FROM information_schema.table_privileges "
                    "WHERE table_schema = 'public' AND table_name = 'swapped' "
                    "AND grantee = 'swap_reader' AND privilege_type = 'SELECT'"
                )
                assert cursor.fetchone() == ("YES",)
                cursor.execute(
                    "SELECT privilege_type FROM information_schema.column_privileges "
                    "WHERE table_schema = 'public' AND table_name = 'swapped' "
                    "AND column_name = 'value' AND grantee = 'swap_reader'"
                )
                assert cursor.fetchone() == ("UPDATE",)
                cursor.execute(
                    "SELECT privilege_type FROM information_schema.column_privileges "
                    "WHERE table_schema = 'public' AND table_name = 'swapped' "
                    "AND column_name = 'id' AND grantee = 'PUBLIC'"
                )
                assert cursor.fetchone() == ("SELECT",)
                cursor.execute(
                    "SELECT has_table_privilege('swap_reader', 'public.swapped', 'INSERT')"
                )
                assert cursor.fetchone() == (False,)
        finally:
            connection.close()


def test_swap_refuses_rls_and_leaves_live_table_unchanged(tmp_path: Path) -> None:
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
        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE swapped (id INT PRIMARY KEY, value TEXT)")
                cursor.execute("INSERT INTO swapped VALUES (1, 'old')")
                cursor.execute("ALTER TABLE swapped ENABLE ROW LEVEL SECURITY")
                cursor.execute("CREATE POLICY keep_rows ON swapped USING (true)")

                with pytest.raises(ValueError, match=r"replace_strategy: truncate"):
                    run_sync(
                        sync,
                        FakeSource([{"id": 2, "value": "new"}]),
                        PostgresDestination(),
                        PostgresProfile(type="postgres", **connect),
                        tmp_path,
                    )

                cursor.execute("SELECT id, value FROM swapped")
                assert cursor.fetchall() == [(1, "old")]
                cursor.execute("SELECT to_regclass('public.swapped__drt_swap')")
                assert cursor.fetchone() == (None,)
        finally:
            connection.close()


@pytest.mark.parametrize("parent_id", [1, 99])
def test_swap_keeps_foreign_keys_and_identity_position(tmp_path: Path, parent_id: int) -> None:
    """The promoted table keeps its own foreign key and does not reuse ids."""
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
                "sync": {"mode": "replace", "replace_strategy": "swap", "on_error": "fail"},
            }
        )
        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE parent (id INT PRIMARY KEY)")
                cursor.execute("INSERT INTO parent VALUES (1)")
                cursor.execute(
                    "CREATE TABLE swapped ("
                    "id INT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "
                    "parent_id INT CONSTRAINT swapped_parent_fk REFERENCES parent (id))"
                )
                cursor.execute("INSERT INTO swapped (parent_id) VALUES (1), (1), (1)")

                def run() -> None:
                    run_sync(
                        sync,
                        FakeSource([{"parent_id": parent_id}]),
                        PostgresDestination(),
                        PostgresProfile(type="postgres", **connect),
                        tmp_path,
                    )

                if parent_id == 99:
                    with pytest.raises(psycopg2.errors.ForeignKeyViolation):
                        run()
                    cursor.execute("SELECT count(*) FROM swapped")
                    assert cursor.fetchone() == (3,)
                else:
                    run()
                    cursor.execute("INSERT INTO swapped (parent_id) VALUES (1) RETURNING id")
                    assert cursor.fetchone()[0] > 3

                cursor.execute(
                    "SELECT conname FROM pg_constraint "
                    "WHERE conrelid = 'swapped'::regclass AND contype = 'f'"
                )
                assert cursor.fetchall() == [("swapped_parent_fk",)]
        finally:
            connection.close()
