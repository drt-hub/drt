"""Behavior tests for the narrow B1 AI group-summary slice."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from drt.ai import AiOutcome, FakeAiClient
from drt.config.ai import AiConfig
from drt.config.credentials import BigQueryProfile
from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.engine.group_summary import (
    GroupSummaryError,
    build_group_summary_plan,
    execute_group_summary_plan,
    materialize_group_summary_snapshot,
    write_group_summary_artifact,
)
from drt.engine.sync import run_sync


def _sync(**ai_overrides: Any) -> SyncConfig:
    ai: dict[str, Any] = {
        "provider": "anthropic",
        "model": "fake-model",
        "prompt": "Summarize {{ group | tojson_safe }}: {{ rows | tojson_safe }}",
        "output_schema": {
            "type": "object",
            "properties": {"summary": {"type": "string"}},
            "required": ["summary"],
            "additionalProperties": False,
        },
        "group_by": ["segment"],
        "group_summary_delivery": {
            "type": "run_artifact",
            "path": "summaries/{sync_name}/{sync_run_id}.json",
        },
    }
    ai.update(ai_overrides)
    return SyncConfig.model_validate(
        {
            "name": "grouped",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {"ai": ai},
        }
    )


class _SequenceClient(FakeAiClient):
    def __init__(self, outcomes: list[AiOutcome], *, estimated_tokens: int = 7) -> None:
        super().__init__(estimated_tokens=estimated_tokens)
        self.outcomes = outcomes

    def generate(self, request: Any) -> AiOutcome:
        del request
        self.generated += 1
        return self.outcomes.pop(0)


class _Source:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def extract(self, query: str, config: Any, *, query_tags: Any = None) -> Any:
        del query, config, query_tags
        yield from self.rows


class _Destination:
    def __init__(self) -> None:
        self.calls: list[list[dict[str, Any]]] = []

    def load(
        self, records: list[dict[str, Any]], config: DestinationConfig, sync_options: SyncOptions
    ) -> SyncResult:
        del config, sync_options
        self.calls.append(records)
        return SyncResult(success=len(records))


def test_group_config_rejects_unsupported_combinations_before_execution() -> None:
    with pytest.raises(ValueError, match="not supported yet.*batch"):
        _sync(mode="batch")
    with pytest.raises(ValueError, match="not supported yet.*narrative"):
        _sync(
            narrative={
                "prompt": "x",
                "output_schema": {"type": "object"},
                "order_by": ["segment"],
                "key": "n",
            }
        )
    with pytest.raises(ValueError, match="not supported yet.*claude_code"):
        _sync(
            provider="claude_code",
            enabled=True,
            acknowledge_experimental=True,
            binary="claude",
            auth=None,
        )


def test_group_snapshot_is_masked_input_ordered_and_does_not_count() -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot(
        [
            {"segment": "b", "value": 2},
            {"segment": "a", "value": 2},
            {"segment": "b", "value": 1},
        ],
        sync.sync.ai,
    )
    assert [group.key["segment"] for group in snapshot.groups] == ["a", "b"]
    assert [row["value"] for row in snapshot.groups[1].rows] == [1, 2]
    assert "count" not in snapshot.groups[0].key

    with pytest.raises(GroupSummaryError, match="missing"):
        materialize_group_summary_snapshot([{"value": 1}], sync.sync.ai)

    with pytest.raises(GroupSummaryError, match="max_rows"):
        materialize_group_summary_snapshot(
            [{"segment": "a"}, {"segment": "a"}], _sync(max_rows=1).sync.ai
        )

    class Broken:
        def __str__(self) -> str:
            raise ValueError("not safe")

    with pytest.raises(GroupSummaryError, match="canonicalize"):
        materialize_group_summary_snapshot([{"segment": "a", "value": Broken()}], sync.sync.ai)


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"max_groups": 1}, "max_groups"),
        ({"max_rows_per_group": 1}, "max_rows_per_group"),
        ({"max_group_input_bytes": 1}, "max_group_input_bytes"),
        ({"max_input_tokens": 6}, "max_input_tokens"),
        ({"max_total_output_tokens": 1}, "max_total_output_tokens"),
    ],
)
def test_group_budget_failures_happen_before_generation(
    overrides: dict[str, Any], message: str
) -> None:
    if "max_total_output_tokens" in overrides:
        overrides = {**overrides, "max_output_tokens": 1}
    sync = _sync(**overrides)
    assert sync.sync.ai is not None
    client = _SequenceClient([])
    snapshot_config = _sync().sync.ai
    assert snapshot_config is not None
    rows = [{"segment": "a", "value": 1}, {"segment": "b", "value": 2}]
    if message == "max_rows_per_group":
        rows = [{"segment": "a", "value": 1}, {"segment": "a", "value": 2}]
        with pytest.raises(GroupSummaryError, match=message):
            materialize_group_summary_snapshot(rows, sync.sync.ai)
        assert client.generated == 0
        return
    if message in {"max_groups", "max_group_input_bytes"}:
        with pytest.raises(GroupSummaryError, match=message):
            materialize_group_summary_snapshot(rows, sync.sync.ai)
        assert client.generated == 0
        return
    snapshot = materialize_group_summary_snapshot(rows, snapshot_config)
    with pytest.raises(GroupSummaryError, match=message):
        build_group_summary_plan(snapshot, sync, client)
    assert client.generated == 0


def test_group_plan_executes_one_schema_validated_summary_per_group(tmp_path: Path) -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot(
        [{"segment": "b", "value": 2}, {"segment": "a", "value": 1}], sync.sync.ai
    )
    client = _SequenceClient(
        [
            AiOutcome("success", output={"summary": "A"}),
            AiOutcome("success", output={"summary": "B"}),
        ]
    )
    plan = build_group_summary_plan(snapshot, sync, client)
    assert plan.budget.groups == 2
    assert plan.budget.calls == 2
    result = execute_group_summary_plan(plan, sync, client)
    assert result.outputs == ({"summary": "A"}, {"summary": "B"})
    assert client.generated == 2
    assert "segment" in client.requests[0].prompt
    assert "value" in client.requests[0].prompt

    artifact = write_group_summary_artifact(
        tmp_path,
        "summaries/{sync_name}/{sync_run_id}.json",
        sync_name="grouped",
        sync_run_id="run-1",
        snapshot=snapshot,
        outputs=result.outputs,
    )
    assert artifact.exists()
    text = artifact.read_text()
    assert '"summary": "A"' in text
    assert "Summarize" not in text


def test_group_invalid_output_is_not_delivered() -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot([{"segment": "a"}], sync.sync.ai)
    client = _SequenceClient([AiOutcome("success", output={"wrong": "secret"})])
    plan = build_group_summary_plan(snapshot, sync, client)
    with pytest.raises(GroupSummaryError, match="failed output_schema"):
        execute_group_summary_plan(plan, sync, client)


def test_group_preflight_and_provider_result_failures_are_safe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot([{"segment": "a"}], sync.sync.ai)

    class BrokenClient(FakeAiClient):
        def render_request(self, config: Any, prompt: str) -> Any:
            del config, prompt
            raise RuntimeError("prompt and output must not escape")

    with pytest.raises(GroupSummaryError, match="safe provider request"):
        build_group_summary_plan(snapshot, sync, BrokenClient())

    monkeypatch.setattr("drt.engine.sync._estimate_ai_tokens_with_policy", lambda *args: -1)
    with pytest.raises(GroupSummaryError, match="safe input-token estimate"):
        build_group_summary_plan(snapshot, sync, FakeAiClient())
    monkeypatch.undo()

    plan = build_group_summary_plan(snapshot, sync, FakeAiClient())
    with pytest.raises(GroupSummaryError, match="not usable"):
        execute_group_summary_plan(plan, sync, _SequenceClient([AiOutcome("refusal")]))
    with pytest.raises(GroupSummaryError, match="valid JSON"):
        execute_group_summary_plan(
            plan, sync, _SequenceClient([AiOutcome("success", output={"bad": object()})])
        )


def test_group_plan_checks_per_group_byte_budget_before_generation() -> None:
    sync = _sync(max_group_input_bytes=1)
    assert sync.sync.ai is not None
    snapshot_config = _sync().sync.ai
    assert snapshot_config is not None
    snapshot = materialize_group_summary_snapshot([{"segment": "a"}], snapshot_config)
    with pytest.raises(GroupSummaryError, match="max_group_input_bytes"):
        build_group_summary_plan(snapshot, sync, FakeAiClient())


def test_group_artifact_write_failure_is_safe(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot([{"segment": "a"}], sync.sync.ai)

    def fail_write(*args: Any) -> None:
        del args
        raise OSError("disk")

    monkeypatch.setattr("drt.engine.group_summary.atomic_write_json", fail_write)
    with pytest.raises(GroupSummaryError, match="artifact delivery failed"):
        write_group_summary_artifact(
            tmp_path,
            "summaries/{sync_name}/{sync_run_id}.json",
            sync_name="grouped",
            sync_run_id="run-1",
            snapshot=snapshot,
            outputs=({"summary": "A"},),
        )


def test_group_defaults_are_bounded() -> None:
    config = _sync().sync.ai
    assert isinstance(config, AiConfig)
    assert config.max_groups == 100
    assert config.max_rows_per_group == 1000
    assert config.max_group_input_bytes == 256 * 1024
    assert config.max_total_output_tokens == 25_600


def test_run_sync_delivers_only_validated_group_artifact_after_normal_load(tmp_path: Path) -> None:
    sync = _sync()
    destination = _Destination()
    client = _SequenceClient(
        [
            AiOutcome("success", output={"summary": "A"}),
            AiOutcome("success", output={"summary": "B"}),
        ]
    )
    result = run_sync(
        sync,
        _Source([{"segment": "b", "value": 2}, {"segment": "a", "value": 1}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="run-1",
    )
    assert result.success == 2
    assert client.generated == 2
    assert destination.calls == [[{"segment": "b", "value": 2}, {"segment": "a", "value": 1}]]
    assert result.ai_group_summary == {
        "status": "complete",
        "group_by": ["segment"],
        "groups": 2,
        "rows": 2,
        "digest": result.ai_group_summary["digest"],
        "provider_calls": 2,
        "input_tokens_estimate": 14,
        "output_tokens_reserved": 2048,
        "delivery": "run_artifact",
    }
    artifact = tmp_path / "summaries" / "grouped" / "run-1.json"
    assert artifact.exists()
    assert "Summarize" not in artifact.read_text()


def test_group_dry_run_never_generates_or_writes_artifact(tmp_path: Path) -> None:
    sync = _sync()
    client = _SequenceClient([])
    result = run_sync(
        sync,
        _Source([{"segment": "a", "value": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="run-2",
    )
    assert client.generated == 0
    assert result.ai_group_summary is not None
    assert result.ai_group_summary["status"] == "dry_run"
    assert not (tmp_path / "summaries").exists()
