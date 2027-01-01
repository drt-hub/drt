"""A plan that cannot be produced must stop before the first model call (#1549)."""

from __future__ import annotations

from pathlib import Path

import pytest

from drt.config.models import SyncConfig
from drt.config.profiles import BigQueryProfile
from drt.engine.sync import run_sync
from tests.unit.test_ai import FakeAiClient, _ai, _Destination, _Source

duckdb = pytest.importorskip("duckdb")


@pytest.mark.parametrize(
    ("ddl", "reason"),
    [
        (None, "No model call was made"),
        ("create table out(id integer primary key, ai json)", "JSON"),
        ("create table out(id integer primary key, ai varchar)", "dict"),
    ],
)
def test_unplannable_destination_stops_before_the_model(
    tmp_path: Path, ddl: str | None, reason: str
) -> None:
    database = tmp_path / "dst.duckdb"
    connection = duckdb.connect(str(database))
    if ddl:
        connection.execute(ddl)
    connection.close()
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": str(database),
                "table": "out",
                "mode": "merge",
                "upsert_key": ["id"],
            },
            "sync": {"ai": _ai(prompt="classify {{ row.id }}")},
        }
    )
    sync.sync._capture_plan_payload = True
    client = FakeAiClient(estimated_tokens=1)

    with pytest.raises(ValueError, match=reason) as exc_info:
        run_sync(
            sync,
            _Source([{"id": 1}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            compute_diff=True,
            generate_ai=True,
            allow_ai_execution=True,
            ai_entry_point="plan",
            ai_client=client,
        )

    assert "No model call was made" in str(exc_info.value)
    assert client.generated == 0


def test_model_only_sees_the_rows_that_were_checked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _ChangingSource(_Source):
        calls = 0

        def extract(self, *args: object, **kwargs: object):  # type: ignore[no-untyped-def]
            type(self).calls += 1
            yield {"id": 1}
            if type(self).calls > 1:
                yield {"id": 2}

    monkeypatch.setattr("drt.engine.sync._probe_plan_destination", lambda *_: None)
    client = FakeAiClient(estimated_tokens=1)

    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {"ai": _ai(prompt="classify {{ row.id }}")},
        }
    )
    sync.sync._capture_plan_payload = True
    run_sync(
        sync,
        _ChangingSource([]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        compute_diff=True,
        generate_ai=True,
        allow_ai_execution=True,
        ai_entry_point="plan",
        ai_client=client,
    )

    assert _ChangingSource.calls == 1
    assert client.generated == 1


def test_ai_lookups_are_rejected_before_plan_source_or_model_work(tmp_path: Path) -> None:
    source = _Source([{"id": 1}])
    client = FakeAiClient(estimated_tokens=1)
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "ai": _ai(
                    prompt="classify {{ row.id }}",
                    lookups=[
                        {
                            "name": "segment",
                            "query": "SELECT segment_id, tier FROM segments",
                            "match": {"segment_id": "segment_id"},
                            "columns": ["tier"],
                            "use": "context",
                        }
                    ],
                )
            },
        }
    )
    sync.sync._capture_plan_payload = True

    with pytest.raises(ValueError, match=r"sync\.ai\.lookups.*drt plan"):
        run_sync(
            sync,
            source,
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            compute_diff=True,
            generate_ai=True,
            allow_ai_execution=True,
            ai_entry_point="plan",
            ai_client=client,
        )

    assert source.extract_calls == 0
    assert client.generated == 0


@pytest.mark.parametrize("option", [{"manage_table": True}, {"on_schema_change": "ignore"}])
def test_managed_table_destination_is_refused_before_the_model(
    tmp_path: Path, option: dict[str, object]
) -> None:
    client = FakeAiClient(estimated_tokens=1)
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": str(tmp_path / "dst.duckdb"),
                "table": "out",
                "mode": "merge",
                "upsert_key": ["id"],
                **option,
            },
            "sync": {"ai": _ai(prompt="classify {{ row.id }}")},
        }
    )
    sync.sync._capture_plan_payload = True

    with pytest.raises(ValueError, match="manage_table"):
        run_sync(
            sync,
            _Source([{"id": 1}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            compute_diff=True,
            generate_ai=True,
            allow_ai_execution=True,
            ai_entry_point="plan",
            ai_client=client,
        )

    assert client.generated == 0
