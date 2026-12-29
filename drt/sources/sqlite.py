"""SQLite source implementation.

A SQLite source connector using Python's built-in sqlite3.
No extra dependencies required — ideal for:
testing, prototyping, and local development.
Works with local .sqlite files or in-memory databases.

Example ~/.drt/profiles.yml:
    local:
      type: sqlite
      database: ./data/warehouse.sqlite   # or :memory:
"""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Iterator
from typing import Any

from drt.config.credentials import ProfileConfigLike, SQLiteProfile
from drt.sources.base import HookExecutionStatement, HookStatementOutcome
from drt.sources.hooks import execute_hook_statements


class SQLiteSource:
    """Extract records from a SQLite database."""

    def extract(
        self,
        query: str,
        config: ProfileConfigLike,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        # query_tags unused: local SQLite has no session/job tagging
        # primitive; the SQL comment already prepended to `query` by the
        # engine is this connector's only attribution (#768).
        if not isinstance(config, SQLiteProfile):
            raise TypeError("Expected SQLiteProfile")

        conn = sqlite3.connect(config.database)
        try:
            result = conn.execute(query)
            columns = [desc[0] for desc in result.description]
            # Streaming (#765): iterate the cursor in ``fetch_size`` batches
            # rather than materialising the result set. "It's a local file" is
            # not the same as "it's free" — the cost being removed is holding
            # every row as a Python object, which a local file incurs just as
            # readily as a remote warehouse. Measured figures:
            # docs/research/extraction-memory.md.
            result.arraysize = config.fetch_size
            for row in result:
                yield dict(zip(columns, row))
        finally:
            conn.close()

    def test_connection(self, config: ProfileConfigLike) -> bool:
        if not isinstance(config, SQLiteProfile):
            raise TypeError("Expected SQLiteProfile")
        try:
            conn = sqlite3.connect(config.database)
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
        if not isinstance(profile, SQLiteProfile):
            raise TypeError("Expected SQLiteProfile")
        if profile.database == ":memory:":
            raise ValueError(
                "SQLite source hooks require a file-backed database; ':memory:' uses "
                "separate databases for the hook and extraction connections"
            )

        def execute(connection: sqlite3.Connection, sql: str, timeout: float) -> None:
            deadline = time.monotonic() + timeout

            def progress() -> int:
                return int(time.monotonic() >= deadline)

            connection.set_progress_handler(progress, 1000)
            try:
                connection.execute(sql)
            finally:
                connection.set_progress_handler(None, 0)

        return execute_hook_statements(
            statements,
            context,
            query_tags,
            connect=lambda: sqlite3.connect(profile.database),
            execute=execute,
            close=lambda connection: connection.close(),
            commit=lambda connection: connection.commit(),
            rollback=lambda connection: connection.rollback(),
            cancel=lambda connection: connection.interrupt(),
        )
