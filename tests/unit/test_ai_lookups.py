"""Tests for ADR 0033 A1 warehouse-query lookups."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from drt.ai import AiOutcome, FakeAiClient
from drt.config.ai import AiConfig, AiLookupConfig
from drt.config.credentials import DuckDBProfile
from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
from drt.config.profiles import ProfileConfigLike, RestApiProfile
from drt.destinations.base import SyncResult
from drt.engine.ai_lookups import (
    _lookup_key,
    apply_ai_lookup_rows,
    load_ai_lookup_maps,
    strip_ai_lookup_context,
)
from drt.engine.ai_preview import preview_ai
from drt.engine.observer import CompositeObserver, DlqObserver, StatePersistingObserver
from drt.engine.sync import _ai_request_fingerprint, run_sync
from drt.sources.duckdb import DuckDBSource
from drt.state.dlq import DlqStore
from drt.state.manager import LocalStateManager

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


def _sync(lookup: dict[str, Any] | list[dict[str, Any]], *, prompt: str) -> SyncConfig:
    lookups = lookup if isinstance(lookup, list) else [lookup]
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
                    "lookups": lookups,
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


def _lookup(**overrides: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "name": "segment",
        "query": "SELECT segment_id, tier FROM segments",
        "match": {"segment_id": "segment_id"},
        "columns": ["tier"],
        "use": "context",
    }
    value.update(overrides)
    return value


def _run(
    sync: SyncConfig,
    source: DuckDBSource,
    profile: ProfileConfigLike,
    destination: _Destination,
    tmp_path: Path,
    client: FakeAiClient,
    *,
    ai_entry_point: str = "run",
) -> Any:
    return run_sync(
        sync,
        source,
        destination,
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        ai_entry_point=ai_entry_point,
    )


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"query": "   "}, "query must not be blank"),
        ({"query": "SELECT '{{ row.id }}'"}, "static SQL"),
        ({"query": "SELECT 1; SELECT 2"}, "exactly one SQL statement"),
        ({"query": "SELECT 1 /* DROP */"}, "mutating SQL"),
        ({"query": "UPDATE segments SET tier = 'x'"}, "SELECT or WITH"),
        ({"name": "1segment"}, "name must be an identifier"),
        ({"match": {" ": "segment_id"}}, "match field and result column"),
        ({"columns": [" "]}, "columns must not contain blank"),
        ({"columns": ["tier", "tier"]}, "columns must not contain duplicates"),
    ],
)
def test_lookup_config_rejects_unsafe_queries_and_shapes(
    overrides: dict[str, Any], message: str
) -> None:
    value = _lookup(**overrides)

    with pytest.raises(ValueError, match=message):
        AiLookupConfig.model_validate(value)


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        (
            {"lookups": [_lookup(), _lookup()]},
            "lookups names must be unique",
        ),
        (
            {"mode": "batch", "lookups": [_lookup()]},
            "mode: realtime",
        ),
        (
            {
                "narrative": {
                    "prompt": "Summarize {{ rows | tojson_safe }}",
                    "output_schema": {"type": "object"},
                    "order_by": ["id"],
                    "key": "summary",
                },
                "lookups": [_lookup()],
            },
            "cannot be combined with sync.ai.narrative",
        ),
        (
            {
                "output_schema": {"type": "object", "properties": {"tools": {}}},
                "lookups": [_lookup()],
            },
            "property 'tools' is reserved",
        ),
        (
            {"include_ai": False, "lookups": [_lookup(use="output")]},
            "require include_ai: true",
        ),
    ],
)
def test_ai_lookup_config_rejects_unsupported_combinations(
    overrides: dict[str, Any], message: str
) -> None:
    value: dict[str, Any] = {
        "model": "test-model",
        "prompt": "{{ row.id }}",
        "output_schema": {"type": "object"},
    }
    value.update(overrides)

    with pytest.raises(ValueError, match=message):
        AiConfig.model_validate(value)


@pytest.mark.parametrize(
    ("mask", "match", "conflict"),
    [
        ({"segment_id": "redact"}, {"segment_id": "segment_id"}, "row field"),
        ({"segment_id": "redact"}, {"id": "segment_id"}, "result column"),
    ],
)
def test_sync_rejects_masked_ai_lookup_match_fields(
    mask: dict[str, str], match: dict[str, str], conflict: str
) -> None:
    with pytest.raises(ValueError, match=rf"sync\.ai\.lookups.*{conflict}"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT id, segment_id FROM users",
                "destination": {"type": "rest_api", "url": "https://example.invalid"},
                "sync": {
                    "mask": mask,
                    "ai": {
                        "provider": "anthropic",
                        "model": "test-model",
                        "prompt": "{{ row.id }}",
                        "output_schema": {"type": "object"},
                        "lookups": [_lookup(match=match)],
                    },
                },
            }
        )


def test_sync_allows_masking_unmatched_ai_lookup_result_columns() -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT id, segment_id FROM users",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "mask": {"tier": "redact"},
                "ai": {
                    "provider": "anthropic",
                    "model": "test-model",
                    "prompt": "{{ row.id }}",
                    "output_schema": {"type": "object"},
                    "lookups": [_lookup()],
                },
            },
        }
    )

    assert sync.sync.mask == {"tier": "redact"}


def test_lookup_key_rejects_non_finite_match_values() -> None:
    with pytest.raises(ValueError, match="finite JSON-compatible"):
        _lookup_key([float("nan")])


def test_lookup_map_fails_closed_for_non_finite_match_values() -> None:
    class _Source:
        def extract(
            self,
            query: str,
            config: ProfileConfigLike,
            *,
            query_tags: dict[str, str] | None = None,
        ) -> Iterator[dict[str, Any]]:
            del query, config, query_tags
            yield {"segment_id": float("nan"), "tier": "gold"}

    lookup = AiLookupConfig.model_validate(_lookup())

    with pytest.raises(ValueError, match="failed closed: query failed"):
        load_ai_lookup_maps([lookup], _Source(), DuckDBProfile(type="duckdb"))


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
    sync.sync.mask = {"tier": "redact"}

    result = _run(sync, source, profile, destination, tmp_path, client)

    assert result.success == 2
    assert sum("FROM segments" in query for query in source.queries) == 1
    assert client.generated == 2
    assert all("[drt lookup data" in request.prompt for request in client.requests)
    assert client.requests[0].prompt.startswith("1 [REDACTED]")
    assert client.requests[1].prompt.startswith("2 [REDACTED]")
    assert all(
        "gold" not in request.prompt and "silver" not in request.prompt
        for request in client.requests
    )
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
    sync.sync.mask = {"tier": "hash"}

    _run(sync, DuckDBSource(), profile, destination, tmp_path, client)

    assert destination.records[0]["ai"]["tools"] == {
        "segment": {"tier": "24d7f03d8dc3c3666969e6fa5bb1fac4736d3f1353c28307ed51b320f9dc42d3"}
    }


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


def test_lookup_max_result_rows_fails_before_model_spend(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    client = FakeAiClient()
    sync = _sync(
        {
            "name": "segment",
            "query": "SELECT segment_id, tier FROM segments ORDER BY segment_id",
            "match": {"segment_id": "segment_id"},
            "columns": ["tier"],
            "max_result_rows": 1,
            "use": "context",
        },
        prompt="{{ row.id }}",
    )

    with pytest.raises(ValueError, match="max_result_rows=1 exceeded"):
        _run(sync, DuckDBSource(), profile, _Destination(), tmp_path, client)

    assert client.generated == 0


def test_lookup_query_error_is_safe_and_before_model_spend(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    client = FakeAiClient()
    sync = _sync(
        {
            "name": "segment",
            "query": "SELECT missing_column, tier FROM segments",
            "match": {"segment_id": "missing_column"},
            "columns": ["tier"],
            "use": "context",
        },
        prompt="{{ row.id }}",
    )

    with pytest.raises(ValueError, match="query failed before model spend") as exc_info:
        _run(sync, DuckDBSource(), profile, _Destination(), tmp_path, client)

    assert "missing_column" not in str(exc_info.value)
    assert client.generated == 0


def test_lookup_missing_declared_result_column_fails_closed(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    client = FakeAiClient()
    sync = _sync(
        _lookup(query="SELECT segment_id FROM segments"),
        prompt="{{ row.id }}",
    )

    with pytest.raises(ValueError, match="declared result column missing"):
        _run(sync, DuckDBSource(), profile, _Destination(), tmp_path, client)

    assert client.generated == 0


def test_lookup_join_preserves_existing_tools_and_handles_missing_row_field() -> None:
    lookup = AiLookupConfig.model_validate(_lookup())
    records = [{"id": 1, "ai": {"tools": {"existing": {"value": 1}}}}]
    lookup_maps = {lookup.name: (lookup, {})}

    joined = apply_ai_lookup_rows(records, lookup_maps)

    assert joined == [
        {
            "id": 1,
            "ai": {"tools": {"existing": {"value": 1}, "segment": None}},
        }
    ]
    assert apply_ai_lookup_rows(records, {}) is records


def test_strip_lookup_context_removes_empty_ai_namespace_and_ignores_other_ai_shapes() -> None:
    lookup = AiLookupConfig.model_validate(_lookup())
    record = {"id": 1, "ai": {"tools": {"segment": {"tier": "gold"}}}}
    other_ai = {"id": 2, "ai": {"status": "complete"}}

    assert strip_ai_lookup_context(record, [lookup]) == {"id": 1}
    assert strip_ai_lookup_context(other_ai, [lookup]) == other_ai


def test_lookup_boundaries_reject_non_sql_sources_before_work(tmp_path: Path) -> None:
    sync = _sync(_lookup(), prompt="{{ row.id }}")
    client = FakeAiClient()
    profile = RestApiProfile(type="rest_api", url="https://example.invalid")

    with pytest.raises(ValueError, match="entry point 'compare'.*source profile 'rest_api'"):
        _run(
            sync,
            DuckDBSource(),
            profile,
            _Destination(),
            tmp_path,
            client,
            ai_entry_point="compare",
        )

    with pytest.raises(ValueError, match="source profile 'rest_api'"):
        preview_ai(
            sync,
            DuckDBSource(),
            profile,
            tmp_path,
            rows=1,
            ai_client=client,
        )

    assert client.generated == 0


def test_lookup_on_missing_null_reaches_model_as_null(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    connection = duckdb.connect(str(database))
    try:
        connection.execute("INSERT INTO users VALUES (3, 30)")
    finally:
        connection.close()
    client = FakeAiClient(
        outcome=AiOutcome("success", output={"label": "classified"}),
    )
    sync = _sync(
        {
            "name": "segment",
            "query": "SELECT segment_id, tier FROM segments",
            "match": {"segment_id": "segment_id"},
            "columns": ["tier"],
            "on_missing": "null",
            "use": "context",
        },
        prompt="{{ row.id }}",
    )

    result = _run(sync, DuckDBSource(), profile, _Destination(), tmp_path, client)

    assert result.success == 3
    assert '"segment": null' in client.requests[-1].prompt
    assert client.generated == 3


def test_lookup_on_missing_error_stops_before_model_spend(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    connection = duckdb.connect(str(database))
    try:
        connection.execute("INSERT INTO users VALUES (3, 30)")
    finally:
        connection.close()
    client = FakeAiClient()
    sync = _sync(
        {
            "name": "segment",
            "query": "SELECT segment_id, tier FROM segments",
            "match": {"segment_id": "segment_id"},
            "columns": ["tier"],
            "on_missing": "error",
            "use": "context",
        },
        prompt="{{ row.id }}",
    )

    with pytest.raises(ValueError, match="missing match") as exc_info:
        _run(sync, DuckDBSource(), profile, _Destination(), tmp_path, client)

    assert "no model call was made" not in str(exc_info.value)
    assert "model calls may already have occurred" in str(exc_info.value)
    assert client.generated == 0


def test_mixed_context_and_output_lookups_strip_only_context(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    destination = _Destination()
    client = FakeAiClient(
        outcome=AiOutcome("success", output={"label": "classified"}),
    )
    sync = _sync(
        [
            {
                "name": "segment_context",
                "query": "SELECT segment_id, tier FROM segments",
                "match": {"segment_id": "segment_id"},
                "columns": ["tier"],
                "use": "context",
            },
            {
                "name": "segment_output",
                "query": "SELECT segment_id, tier FROM segments",
                "match": {"segment_id": "segment_id"},
                "columns": ["tier"],
                "use": "output",
            },
        ],
        prompt="{{ row.ai.tools.segment_context.tier }}",
    )

    _run(sync, DuckDBSource(), profile, destination, tmp_path, client)

    assert destination.records[0]["ai"]["tools"] == {"segment_output": {"tier": "gold"}}


def test_context_lookup_never_reaches_destination_dlq_or_state(tmp_path: Path) -> None:
    from drt.destinations.row_errors import RowError

    class _FailingDestination(_Destination):
        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            del config, sync_options
            self.records.extend(records)
            return SyncResult(
                failed=len(records),
                row_errors=[
                    RowError(
                        batch_index=0,
                        record_preview="{}",
                        http_status=None,
                        error_message="destination rejected row",
                    )
                ],
            )

    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    destination = _FailingDestination()
    client = FakeAiClient(
        outcome=AiOutcome("success", output={"label": "classified"}),
    )
    secret = "private-context-value"
    sync = _sync(
        {
            "name": "segment",
            "query": "SELECT segment_id, 'private-context-value' AS tier FROM segments",
            "match": {"segment_id": "segment_id"},
            "columns": ["tier"],
            "use": "context",
        },
        prompt="{{ row.id }}",
    )
    state_manager = LocalStateManager(tmp_path)
    dlq_store = DlqStore(tmp_path)
    observer = CompositeObserver(
        [
            StatePersistingObserver(state_manager, None),
            DlqObserver(dlq_store),
        ]
    )

    run_sync(
        sync,
        DuckDBSource(),
        destination,
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        ai_entry_point="run",
        observer=observer,
    )

    assert all(secret not in str(record) for record in destination.records)
    assert all(secret not in str(letter.record) for letter in dlq_store.read(sync.name))
    assert secret not in (tmp_path / ".drt" / "state.json").read_text()


def test_preview_uses_real_duckdb_lookup_and_fake_model(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    client = FakeAiClient(
        outcome=AiOutcome("success", output={"label": "previewed"}),
    )
    sync = _sync(
        {
            "name": "segment",
            "query": "SELECT segment_id, tier FROM segments",
            "match": {"segment_id": "segment_id"},
            "columns": ["tier"],
            "use": "context",
        },
        prompt="{{ row.ai.tools.segment.tier }}",
    )
    sync.sync.mask = {"tier": {"strategy": "truncate", "length": 2}}

    result = preview_ai(
        sync,
        DuckDBSource(),
        profile,
        tmp_path,
        rows=2,
        ai_client=client,
    )

    assert result.outputs == ({"label": "previewed"}, {"label": "previewed"})
    assert client.generated == 2
    assert all("go" in request.prompt or "si" in request.prompt for request in client.requests)


def test_run_rejects_batch_mode_lookup_before_source_or_model(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    client = FakeAiClient()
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
    sync.sync.ai.mode = "batch"

    with pytest.raises(ValueError, match="sync.ai.mode: batch"):
        _run(sync, DuckDBSource(), profile, _Destination(), tmp_path, client)

    assert client.generated == 0


def test_preview_rejects_batch_mode_lookup_before_source_or_model(tmp_path: Path) -> None:
    database = tmp_path / "warehouse.duckdb"
    profile = _seed(database)
    client = FakeAiClient()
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
    sync.sync.ai.mode = "batch"

    with pytest.raises(ValueError, match="AI preview supports only.*realtime"):
        preview_ai(
            sync,
            DuckDBSource(),
            profile,
            tmp_path,
            rows=1,
            ai_client=client,
        )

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


def test_lookup_query_comment_prefixes_are_checked_in_linear_time() -> None:
    from drt.config.ai import _validate_ai_lookup_query

    assert _validate_ai_lookup_query("-- a\n/* b */ SELECT 1") == "-- a\n/* b */ SELECT 1"
    for query in ("/*" + "*//*" * 5000, "--" * 5000, "/* unterminated SELECT 1"):
        with pytest.raises(ValueError):
            _validate_ai_lookup_query(query)
