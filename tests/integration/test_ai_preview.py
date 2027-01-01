"""AI preview integration coverage with a real DuckDB source and destination."""

from __future__ import annotations

from pathlib import Path

import pytest

from drt.ai import AiOutcome, FakeAiClient
from drt.config.credentials import DuckDBProfile
from drt.config.models import DuckDBDestinationConfig, SyncConfig, SyncOptions
from drt.engine.ai_preview import preview_ai
from drt.sources.duckdb import DuckDBSource


def test_preview_never_writes_real_duckdb_destination(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    source_path = str(tmp_path / "source.duckdb")
    destination_path = str(tmp_path / "destination.duckdb")
    with duckdb.connect(source_path) as connection:
        connection.execute("CREATE TABLE users (id INTEGER, email VARCHAR)")
        connection.execute("INSERT INTO users VALUES (1, 'ada@example.com')")
    with duckdb.connect(destination_path) as connection:
        connection.execute("CREATE TABLE target (id INTEGER, label VARCHAR)")
        connection.execute("INSERT INTO target VALUES (99, 'sentinel')")

    sync = SyncConfig(
        name="preview",
        model="SELECT id, email FROM users",
        destination=DuckDBDestinationConfig(
            type="duckdb",
            database=destination_path,
            table="target",
            mode="merge",
            upsert_key=["id"],
        ),
        sync=SyncOptions(
            mask={"email": "redact"},
            ai={
                "provider": "anthropic",
                "model": "test-model",
                "prompt": "{{ row.email }}",
                "output_schema": {
                    "type": "object",
                    "properties": {"label": {"type": "string"}},
                    "required": ["label"],
                },
            },
        ),
    )
    source = DuckDBSource()
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "preview-only"}))

    result = preview_ai(
        sync,
        source,
        DuckDBProfile(type="duckdb", database=source_path),
        tmp_path,
        rows=1,
        ai_client=client,
    )

    assert result.outputs == ({"label": "preview-only"},)
    with duckdb.connect(destination_path) as connection:
        assert connection.execute("SELECT * FROM target").fetchall() == [(99, "sentinel")]
    assert not (tmp_path / ".drt").exists()
