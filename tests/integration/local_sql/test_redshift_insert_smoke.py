"""PostgreSQL-wire-compatible coverage for Redshift slice-3 write SQL.

These checks prove only generic SQL transaction, parameter binding, and MERGE
mechanics. They are not evidence that the Redshift connector or a live
Redshift service accepts the same behavior.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest

from drt.config.models import RedshiftDestinationConfig, SyncOptions
from drt.destinations.redshift import RedshiftDestination

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

psycopg2 = pytest.importorskip("psycopg2")
testcontainers_postgres = pytest.importorskip("testcontainers.postgres")


def test_redshift_insert_slice_uses_postgres_compatible_transaction_sql() -> None:
    """A local PostgreSQL container exercises the generic INSERT lifecycle."""
    require_docker()
    with testcontainers_postgres.PostgresContainer("postgres:16-alpine", driver=None) as postgres:
        connection = psycopg2.connect(postgres.get_connection_url())
        try:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE public.redshift_insert_probe (id INTEGER, name TEXT)")
            connection.commit()
        finally:
            connection.close()

        config = RedshiftDestinationConfig(
            type="redshift",
            host="unused.local",
            database="unused",
            user="unused",
            table="redshift_insert_probe",
            password_env="UNUSED_REDSHIFT_PASSWORD",
        )
        destination = RedshiftDestination()
        load_connection = psycopg2.connect(postgres.get_connection_url())
        with patch.object(destination, "_connect", return_value=load_connection):
            result = destination.load(
                [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Lin"}],
                config,
                SyncOptions(),
            )
        assert result.success == 2
        load_connection.close()

        verify = psycopg2.connect(postgres.get_connection_url())
        try:
            with verify.cursor() as cursor:
                cursor.execute("SELECT id, name FROM public.redshift_insert_probe ORDER BY id")
                assert cursor.fetchall() == [(1, "Ada"), (2, "Lin")]
        finally:
            verify.close()


def test_redshift_merge_slice_uses_postgres_compatible_generic_sql() -> None:
    """A local PostgreSQL container checks only generic staged-MERGE mechanics."""
    require_docker()
    with testcontainers_postgres.PostgresContainer("postgres:16-alpine", driver=None) as postgres:
        connection = psycopg2.connect(postgres.get_connection_url())
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    "CREATE TABLE public.redshift_merge_probe "
                    "(id INTEGER PRIMARY KEY, name VARCHAR(40))"
                )
                cursor.execute("INSERT INTO public.redshift_merge_probe VALUES (1, 'old')")
            connection.commit()
        finally:
            connection.close()

        config = RedshiftDestinationConfig(
            type="redshift",
            host="unused.local",
            database="unused",
            user="unused",
            table="redshift_merge_probe",
            password_env="UNUSED_REDSHIFT_PASSWORD",
            mode="merge",
            upsert_key=["id"],
        )
        destination = RedshiftDestination()
        load_connection = psycopg2.connect(postgres.get_connection_url())
        with patch.object(destination, "_connect", return_value=load_connection):
            result = destination.load(
                [{"id": 1, "name": "new"}, {"id": 2, "name": "Ada"}],
                config,
                SyncOptions(mode="upsert"),
            )
        load_connection.close()

        verify = psycopg2.connect(postgres.get_connection_url())
        try:
            with verify.cursor() as cursor:
                cursor.execute("SELECT id, name FROM public.redshift_merge_probe ORDER BY id")
                assert cursor.fetchall() == [(1, "new"), (2, "Ada")]
        finally:
            verify.close()
        assert result.success == 2
