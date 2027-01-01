"""Tests for ADR 0033 A1 warehouse-query lookups."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from drt.ai import AiOutcome, FakeAiClient
from drt.config.credentials import DuckDBProfile
from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
from drt.config.profiles import ProfileConfigLike
from drt.destinations.base import SyncResult
from drt.engine.sync import _ai_request_fingerprint, run_sync
from drt.sources.duckdb import DuckDBSource

duckdb = pytest.importorskip("duckdb")


class _CountingDuckDBSource(DuckDBSource):
    def __init__(self) -> None:
        super().__init__()
        self.queries: list[str] = []

    def extract(
        self,
        query: str,
        config: ProfileConfigLike,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        self.queries.append(query)
        yield from super().extract(query, config, query_tags=query_tags)


class _Destination:
    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del config, sync_options
        self.records.extend(records)
        return SyncResult(success=len(records))


def _sync(lookup: dict[str, Any], *, prompt: str) -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT id, segment_id FROM users ORDER BY id",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "ai": {
                    "provider": "anthropic",
                    "mode": "realtime",
                    "model": "test-model",
                    "prompt": prompt,
                    "output_schema": {
                        "type": "object",
                        "properties": {"label": {"type": "string"}},
                    },
                    "lookups": [lookup],
                }
            },
        }
    )


def _seed(path: Path) -> DuckDBProfile:
    connection = duckdb.connect(str(path))
    try:
        connection.execute("CREATE TABLE users(id INTEGER, segment_id INTEGER)")
        connection.execute("INSERT INTO users VALUES (1, 10), (2, 20)")
        connection.execute("CREATE TABLE segments(segment_id INTEGER, tier VARCHAR)")
        connection.execute("INSERT INTO segments VALUES (10, 'gold'), (20, 'silver')")
    finally:
        connection.close()
    return DuckDBProfile(type="duckdb", database=str(path))


def _run(
    sync: SyncConfig,
    source: DuckDBSource,
    profile: DuckDBProfile,
    destination: _Destination,
    tmp_path: Path,
    client: FakeAiClient,
) -> Any:
    return run_sync(
        sync,
        source,
        destination,
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        ai_entry_point="run",
    )


def test_duckdb_lookup_runs_once_and_context_never_reaches_destination(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    source = _CountingDuckDBSource()
    destination = _Destination()
    client = FakeAiClient(
        estimated_tokens=3,
        outcome=AiOutcome("success", output={"label": "classified"}),
    )
    sync = _sync(
        {
            "name": "segment",
            "query": "SELECT segment_id, tier FROM segments",
            "match": {"segment_id": "segment_id"},
            "columns": ["tier"],
            "use": "context",
        },
        prompt="{{ row.id }} {{ row.ai.tools.segment.tier }}",
    )

    result = _run(sync, source, profile, destination, tmp_path, client)

    assert result.success == 2
    assert sum("FROM segments" in query for query in source.queries) == 1
    assert client.generated == 2
    assert all("[drt lookup data" in request.prompt for request in client.requests)
    assert client.requests[0].prompt.startswith("1 gold")
    assert client.requests[1].prompt.startswith("2 silver")
    assert all("tools" not in record.get("ai", {}) for record in destination.records)


def test_output_lookup_is_namespaced_and_allowlisted(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    destination = _Destination()
    client = FakeAiClient(
        estimated_tokens=1,
        outcome=AiOutcome("success", output={"label": "classified"}),
    )
    sync = _sync(
        {
            "name": "segment",
            "query": "SELECT segment_id, tier FROM segments",
            "match": {"segment_id": "segment_id"},
            "columns": ["tier"],
            "use": "output",
        },
        prompt="{{ row.ai.tools.segment.tier }}",
    )

    _run(sync, DuckDBSource(), profile, destination, tmp_path, client)

    assert destination.records[0]["ai"]["tools"] == {"segment": {"tier": "gold"}}


def test_duplicate_lookup_keys_fail_before_model_spend(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    connection = duckdb.connect(str(database))
    try:
        connection.execute("INSERT INTO segments VALUES (10, 'duplicate')")
    finally:
        connection.close()
    client = FakeAiClient(estimated_tokens=1)
    sync = _sync(
        {
            "name": "segment",
            "query": "SELECT segment_id, tier FROM segments",
            "match": {"segment_id": "segment_id"},
            "columns": ["tier"],
            "use": "context",
        },
        prompt="{{ row.id }}",
    )

    with pytest.raises(ValueError, match="duplicate match key"):
        _run(sync, DuckDBSource(), profile, _Destination(), tmp_path, client)
    assert client.generated == 0


def test_lookup_values_change_fingerprint_but_no_lookup_fingerprint_stays_compatible() -> None:
    from drt.ai import AiRequest
    from drt.config.ai import AiConfig

    base = AiConfig.model_validate(
        {
            "model": "test",
            "prompt": "{{ row.id }}",
            "output_schema": {"type": "object"},
        }
    )
    request = AiRequest("test", "1", base.output_schema)
    unchanged_a = _ai_request_fingerprint(base, request)
    unchanged_b = _ai_request_fingerprint(base, request, lookup_values=None)
    assert unchanged_a == unchanged_b

    with_lookup = AiConfig.model_validate(
        {
            "model": "test",
            "prompt": "{{ row.id }}",
            "output_schema": {"type": "object"},
            "lookups": [
                {
                    "name": "segment",
                    "query": "SELECT 1 AS id, 'gold' AS tier",
                    "match": {"id": "id"},
                    "columns": ["tier"],
                    "use": "context",
                }
            ],
        }
    )
    first = _ai_request_fingerprint(
        with_lookup, request, lookup_values={"segment": {"tier": "gold"}}
    )
    second = _ai_request_fingerprint(
        with_lookup, request, lookup_values={"segment": {"tier": "silver"}}
    )
    assert first != second
