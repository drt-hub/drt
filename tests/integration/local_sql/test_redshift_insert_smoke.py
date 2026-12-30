"""PostgreSQL-wire-compatible coverage for Redshift slice-2 INSERT SQL.

This proves only generic SQL transaction and parameter binding behavior. It is
not evidence that the Redshift connector or a live Redshift service accepts
the same behavior.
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
