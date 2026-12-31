"""DuckDB source implementation.

Great for local development and testing — no cloud credentials needed.
Works with local .duckdb files or in-memory databases.

Requires: pip install drt-core[duckdb]

Example ~/.drt/profiles.yml:
    local:
      type: duckdb
      database: ./data/warehouse.duckdb   # or :memory:
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from drt.config.credentials import DuckDBProfile, ProfileConfigLike
from drt.sources.base import (
    HookExecutionStatement,
    HookStatementOutcome,
    is_windowed_backfill_query,
)
from drt.sources.hooks import execute_hook_statements


class DuckDBSource:
    """Extract records from a DuckDB database."""

    def __init__(self) -> None:
        self._source_column_types: dict[str, str] = {}

    def extract(
        self,
        query: str,
        config: ProfileConfigLike,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        # query_tags unused: local DuckDB has no session/job tagging
        # primitive; the SQL comment already prepended to `query` by the
        # engine is this connector's only attribution (#768).
        assert isinstance(config, DuckDBProfile)
        try:
            import duckdb
        except ImportError as e:
            raise ImportError("DuckDB support requires: pip install drt-core[duckdb]") from e

        conn = duckdb.connect(config.database)
        try:
            if is_windowed_backfill_query(query):
                conn.execute("SET TimeZone='UTC'")
            result = conn.execute(query)
            columns = [desc[0] for desc in result.description]
            self._source_column_types = {}
            for desc in result.description:
                if len(desc) <= 1 or desc[1] is None:
                    continue
                data_type = str(desc[1])
                if data_type.upper() == "TIMESTAMP":
                    # Keep source metadata distinct from the portable
                    # declaration "timestamp", which maps to TIMESTAMPTZ.
                    data_type = "TIMESTAMP WITHOUT TIME ZONE"
                self._source_column_types[str(desc[0])] = data_type
            # Streaming (#765): fetch in batches rather than materialising the
            # whole result set. "It's a local file" is not the same as "it's
            # free" — the cost being removed is holding every row as a Python
            # object, which a local file incurs just as readily as a remote
            # warehouse. Measured figures: docs/research/extraction-memory.md.
            #
            # An explicit fetchmany loop rather than iterating: DuckDB's result
            # object has no __iter__, unlike sqlite3/pymssql/snowflake.
            while True:
                batch = result.fetchmany(config.fetch_size)
                if not batch:
                    break
                for row in batch:
                    yield dict(zip(columns, row))
        finally:
            conn.close()

    def source_column_types(self) -> dict[str, str]:
        """Return the current query's DuckDB types for managed-table DDL."""
        return dict(self._source_column_types)

    def test_connection(self, config: ProfileConfigLike) -> bool:
        assert isinstance(config, DuckDBProfile)
        try:
            import duckdb

            conn = duckdb.connect(config.database)
            conn.execute("SELECT 1").fetchall()
            conn.close()
            return True
        except Exception:
            return False

    def execute_hook(
        self,
        statements: list[HookExecutionStatement],
        profile: ProfileConfigLike,
        context: dict[str, Any],
        query_tags: dict[str, str] | None,
    ) -> list[HookStatementOutcome]:
        assert isinstance(profile, DuckDBProfile)
        if profile.database == ":memory:":
            raise ValueError(
                "DuckDB source hooks require a file-backed database; ':memory:' uses "
                "separate databases for the hook and extraction connections"
            )
        try:
            import duckdb
        except ImportError as e:
            raise ImportError("DuckDB support requires: pip install drt-core[duckdb]") from e
        return execute_hook_statements(
            statements,
            context,
            query_tags,
            connect=lambda: duckdb.connect(profile.database),
            begin=lambda connection: connection.execute("BEGIN TRANSACTION"),
            execute=lambda connection, sql, _timeout: connection.execute(sql),
            close=lambda connection: connection.close(),
            commit=lambda connection: connection.commit(),
            rollback=lambda connection: connection.rollback(),
            cancel=lambda connection: connection.interrupt(),
        )
