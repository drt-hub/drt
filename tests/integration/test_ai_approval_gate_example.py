"""End-to-end proof for the DuckDB AI approval-gate example."""

from __future__ import annotations

import importlib.util
import shutil
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

duckdb = pytest.importorskip("duckdb")

from drt.ai import AiOutcome, FakeAiClient  # noqa: E402
from drt.config.credentials import DuckDBProfile  # noqa: E402
from drt.config.parser import load_syncs  # noqa: E402
from drt.destinations.duckdb import DuckDBDestination  # noqa: E402
from drt.engine.sync import run_sync  # noqa: E402
from drt.sources.duckdb import DuckDBSource  # noqa: E402

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "ai_approval_gate"


class _ApprovalGateFakeAiClient(FakeAiClient):
    """Return deterministic candidates without importing or calling a provider."""

    def generate(self, request: Any) -> AiOutcome:
        self.generated += 1
        value = "regenerated" if "changed source value" in request.prompt else "initial"
        if "record_id=2" in request.prompt:
            value = "second"
        return AiOutcome(
            "success",
            output={"value": value, "rationale": "fake test output"},
        )


def _load_seed() -> ModuleType:
    spec = importlib.util.spec_from_file_location("ai_approval_gate_seed", EXAMPLE / "seed.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _run(
    sync: Any,
    source: DuckDBSource,
    destination: DuckDBDestination,
    profile: DuckDBProfile,
    project: Path,
    *,
    ai_client: FakeAiClient | None = None,
) -> Any:
    return run_sync(
        sync,
        source,
        destination,
        profile,
        project,
        ai_client=ai_client,
        allow_ai_execution=True,
    )


def test_approval_gate_regeneration_requires_reapproval(tmp_path: Path) -> None:
    project = tmp_path / "ai-approval-gate"
    shutil.copytree(EXAMPLE, project)
    database = project / "data" / "approval_gate.duckdb"
    _load_seed().seed_database(database)

    syncs = {sync.name: sync for sync in load_syncs(project)}
    assert set(syncs) == {"enrich_records", "publish_approved_records"}
    assert syncs["enrich_records"].destination.mode == "merge"
    assert syncs["enrich_records"].destination.upsert_key == ["record_id"]
    assert syncs["enrich_records"].sync.ai is not None
    assert syncs["publish_approved_records"].sync.ai is None

    source = DuckDBSource()
    destination = DuckDBDestination()
    profile = DuckDBProfile(type="duckdb", database=str(database))
    client = _ApprovalGateFakeAiClient()

    first_enrichment = _run(
        syncs["enrich_records"],
        source,
        destination,
        profile,
        project,
        ai_client=client,
    )
    assert first_enrichment.success == 2
    assert client.generated == 2

    with duckdb.connect(str(database)) as connection:
        initial_value = connection.execute(
            "SELECT json_extract_string(ai, '$.value') FROM enriched_records WHERE record_id = 1"
        ).fetchone()[0]
        connection.execute(
            "UPDATE approvals SET approved_value = ? WHERE record_id = 1",
            [initial_value],
        )

    first_publish = _run(syncs["publish_approved_records"], source, destination, profile, project)
    assert first_publish.success == 1

    with duckdb.connect(str(database)) as connection:
        published_before_regeneration = connection.execute(
            "SELECT json_extract_string(ai, '$.value') FROM approved_records WHERE record_id = 1"
        ).fetchone()[0]
        connection.execute(
            "UPDATE source_records SET source_value = 'changed source value' WHERE record_id = 1"
        )

    second_enrichment = _run(
        syncs["enrich_records"],
        source,
        destination,
        profile,
        project,
        ai_client=client,
    )
    assert second_enrichment.success == 2
    assert client.generated == 4

    with duckdb.connect(str(database)) as connection:
        regenerated_value = connection.execute(
            "SELECT json_extract_string(ai, '$.value') FROM enriched_records WHERE record_id = 1"
        ).fetchone()[0]
        assert regenerated_value != published_before_regeneration

    blocked_publish = _run(syncs["publish_approved_records"], source, destination, profile, project)
    assert blocked_publish.success == 0
    with duckdb.connect(str(database)) as connection:
        assert (
            connection.execute(
                "SELECT json_extract_string(ai, '$.value') "
                "FROM approved_records WHERE record_id = 1"
            ).fetchone()[0]
            == published_before_regeneration
        )

        connection.execute(
            "UPDATE approvals SET approved_value = ? WHERE record_id = 1",
            [regenerated_value],
        )

    approved_publish = _run(
        syncs["publish_approved_records"], source, destination, profile, project
    )
    assert approved_publish.success == 1
    with duckdb.connect(str(database)) as connection:
        assert (
            connection.execute(
                "SELECT json_extract_string(ai, '$.value') "
                "FROM approved_records WHERE record_id = 1"
            ).fetchone()[0]
            == regenerated_value
        )
