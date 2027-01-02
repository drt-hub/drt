"""Behavior tests for the narrow B1 AI group-summary slice."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from drt.ai import AiOutcome, AiUsage, FakeAiClient
from drt.config.ai import AiConfig
from drt.config.credentials import BigQueryProfile
from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.engine import group_summary_artifact as group_summary_artifact_module
from drt.engine.group_summary import (
    GroupSummaryError,
    GroupSummaryExecution,
    build_group_summary_plan,
    execute_group_summary_plan,
    materialize_group_summary_snapshot,
)
from drt.engine.group_summary_artifact import (
    GroupSummaryArtifactError,
    deliver_group_summary,
    read_group_summary_artifact,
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


class _FailingDestination(_Destination):
    def load(
        self, records: list[dict[str, Any]], config: DestinationConfig, sync_options: SyncOptions
    ) -> SyncResult:
        del config, sync_options
        self.calls.append(records)
        return SyncResult(failed=len(records), errors=["destination failure"])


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
    with pytest.raises(ValueError, match=r"group_summary\.on_error: fail is not supported yet"):
        _sync(on_error="fail")
    AiConfig.model_validate(
        {
            "provider": "anthropic",
            "model": "fake-model",
            "prompt": "summarize",
            "output_schema": {"type": "object"},
            "on_error": "skip",
        }
    )


def test_group_calls_are_one_shot_after_preflight_reservation() -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot([{"segment": "a"}], sync.sync.ai)
    plan = build_group_summary_plan(snapshot, sync, FakeAiClient())
    client = _SequenceClient(
        [
            AiOutcome("retryable"),
            AiOutcome("success", output={"summary": "would be a retry"}),
        ]
    )

    with pytest.raises(GroupSummaryError, match="not usable"):
        execute_group_summary_plan(plan, sync, client)
    assert client.generated == 1


def test_group_provider_exception_is_wrapped_without_retry() -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot([{"segment": "a"}], sync.sync.ai)
    plan = build_group_summary_plan(snapshot, sync, FakeAiClient())

    class RaisingClient(FakeAiClient):
        def generate(self, request: Any) -> AiOutcome:
            del request
            raise RuntimeError("provider details must stay bounded")

    with pytest.raises(GroupSummaryError, match="provider call failed"):
        execute_group_summary_plan(plan, sync, RaisingClient())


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
            AiOutcome(
                "success", output={"summary": "A"}, usage=AiUsage(input_tokens=7, output_tokens=2)
            ),
            AiOutcome("success", output={"summary": "B"}),
        ]
    )
    plan = build_group_summary_plan(snapshot, sync, client)
    assert plan.budget.groups == 2
    assert plan.budget.calls == 2
    result = execute_group_summary_plan(plan, sync, client)
    assert result.outputs == ({"summary": "A"}, {"summary": "B"})
    assert client.generated == 2
    assert client.reported_usage[0].output_tokens == 2
    assert "segment" in client.requests[0].prompt
    assert "value" in client.requests[0].prompt

    artifact = write_group_summary_artifact(
        tmp_path,
        sync_name="grouped",
        sync_run_id="run-1",
        config=sync.sync.ai,
        snapshot=snapshot,
        plan=plan,
        execution=result,
    )
    artifact_path = tmp_path / artifact
    assert artifact_path.exists()
    text = artifact_path.read_text()
    assert '"summary": "A"' in text
    assert "Summarize" not in text


def test_gemini_group_schema_bounds_are_sent_without_keywords_and_checked_locally() -> None:
    sync = _sync(
        provider="gemini",
        auth={"api_key_env": "GEMINI_API_KEY"},
        output_schema={
            "type": "object",
            "properties": {
                "summary": {"type": "string", "maxLength": 8},
                "labels": {"type": "array", "items": {"type": "string"}, "maxItems": 1},
            },
            "required": ["summary", "labels"],
            "additionalProperties": False,
        },
    )
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot([{"segment": "a"}], sync.sync.ai)
    client = _SequenceClient(
        [AiOutcome("success", output={"summary": "too long", "labels": ["a", "b"]})]
    )

    plan = build_group_summary_plan(snapshot, sync, client)

    schema = plan.requests[0].request.output_schema
    assert "maxLength" not in schema["properties"]["summary"]
    assert "maxItems" not in schema["properties"]["labels"]
    with pytest.raises(GroupSummaryError, match="failed output_schema"):
        execute_group_summary_plan(plan, sync, client)
    assert client.generated == 1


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

    class BadEstimator(FakeAiClient):
        def estimate_tokens(self, request: Any) -> int:
            del request
            return -1

    with pytest.raises(GroupSummaryError, match="safe input-token estimate"):
        build_group_summary_plan(snapshot, sync, BadEstimator())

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

    monkeypatch.setattr("drt.engine.group_summary_artifact.atomic_write_json", fail_write)
    with pytest.raises(GroupSummaryArtifactError, match="could not be written"):
        write_group_summary_artifact(
            tmp_path,
            sync_name="grouped",
            sync_run_id="run-1",
            config=sync.sync.ai,
            snapshot=snapshot,
            plan=build_group_summary_plan(snapshot, sync, FakeAiClient()),
            execution=GroupSummaryExecution(({"summary": "A"},), 1),
        )


def test_group_artifact_path_validation_is_bounded(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = AiConfig(
        provider="anthropic",
        model="fake-model",
        prompt="summarize",
        output_schema={"type": "object"},
    )
    with pytest.raises(GroupSummaryArtifactError, match="artifact writer"):
        group_summary_artifact_module._artifact_target(
            tmp_path, sync_name="grouped", sync_run_id="run-1", config=config
        )

    escaped = SimpleNamespace(group_summary_delivery=SimpleNamespace(path="../out.json"))
    with pytest.raises(GroupSummaryArtifactError, match="inside the project"):
        group_summary_artifact_module._artifact_target(
            tmp_path, sync_name="grouped", sync_run_id="run-1", config=escaped
        )

    target = tmp_path / "target.json"
    target.write_text("{}")
    symlink_config = SimpleNamespace(group_summary_delivery=SimpleNamespace(path="target.json"))
    target.unlink()
    target.symlink_to(tmp_path / "elsewhere.json")
    with pytest.raises(GroupSummaryArtifactError, match="must not be a symlink"):
        group_summary_artifact_module._artifact_target(
            tmp_path, sync_name="grouped", sync_run_id="run-1", config=symlink_config
        )

    original_resolve = Path.resolve
    calls = 0

    def fail_parent_resolve(path: Path, *args: Any, **kwargs: Any) -> Path:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("path unavailable")
        return original_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", fail_parent_resolve)
    with pytest.raises(GroupSummaryArtifactError, match="could not be resolved"):
        group_summary_artifact_module._artifact_target(
            tmp_path,
            sync_name="grouped",
            sync_run_id="run-1",
            config=_sync().sync.ai,
        )


def test_existing_group_artifact_validation_rejects_each_mismatch(tmp_path: Path) -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot([{"segment": "a"}], sync.sync.ai)
    plan = build_group_summary_plan(snapshot, sync, FakeAiClient())
    execution = GroupSummaryExecution(({"summary": "A"},), 1)
    artifact = write_group_summary_artifact(
        tmp_path,
        sync_name="grouped",
        sync_run_id="run-1",
        config=sync.sync.ai,
        snapshot=snapshot,
        plan=plan,
        execution=execution,
    )
    path = tmp_path / artifact
    valid = json.loads(path.read_text())

    path.write_text("[]")
    with pytest.raises(GroupSummaryArtifactError, match="invalid shape"):
        read_group_summary_artifact(
            tmp_path,
            sync_name="grouped",
            sync_run_id="run-1",
            config=sync.sync.ai,
            snapshot=snapshot,
            provider=sync.sync.ai.provider,
            model=sync.sync.ai.model,
        )

    cases = [
        ({"sync_run_id": "other"}, "does not match"),
        ({"summaries": []}, "invalid summaries"),
        (
            {"summaries": [{"group": {"segment": "other"}, "summary": {"summary": "A"}}]},
            "invalid groups",
        ),
        (
            {"summaries": [{"group": {"segment": "a"}, "summary": {"wrong": "A"}}]},
            "failed its schema",
        ),
        ({"budget": None}, "missing bounded metadata"),
    ]
    for changes, message in cases:
        payload = dict(valid)
        payload.update(changes)
        path.write_text(json.dumps(payload))
        with pytest.raises(GroupSummaryArtifactError, match=message):
            read_group_summary_artifact(
                tmp_path,
                sync_name="grouped",
                sync_run_id="run-1",
                config=sync.sync.ai,
                snapshot=snapshot,
                provider=sync.sync.ai.provider,
                model=sync.sync.ai.model,
            )


def test_existing_group_artifact_is_reused_or_not_overwritten(tmp_path: Path) -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot([{"segment": "a"}], sync.sync.ai)
    plan = build_group_summary_plan(snapshot, sync, FakeAiClient())
    execution = GroupSummaryExecution(({"summary": "A"},), 1)
    kwargs = {
        "project_dir": tmp_path,
        "sync_name": "grouped",
        "sync_run_id": "run-1",
        "config": sync.sync.ai,
        "snapshot": snapshot,
        "plan": plan,
        "execution": execution,
    }
    artifact = write_group_summary_artifact(**kwargs)
    assert write_group_summary_artifact(**kwargs) == artifact
    path = tmp_path / artifact

    path.write_text("not json")
    with pytest.raises(GroupSummaryArtifactError, match="unreadable"):
        write_group_summary_artifact(**kwargs)

    path.write_text(json.dumps({"different": True}))
    with pytest.raises(GroupSummaryArtifactError, match="differs"):
        write_group_summary_artifact(**kwargs)


def test_group_delivery_requires_run_id_and_lazily_initializes_provider(tmp_path: Path) -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    snapshot = materialize_group_summary_snapshot([{"segment": "a"}], sync.sync.ai)

    def writer(*args: Any, **kwargs: Any) -> str:
        del args, kwargs
        return "summaries/grouped/run-1.json"

    with pytest.raises(GroupSummaryError, match="sync run id"):
        deliver_group_summary(
            tmp_path,
            sync_name="grouped",
            sync_run_id=None,
            config=sync.sync.ai,
            snapshot=snapshot,
            client=None,
            client_factory=FakeAiClient,
            sync_config=sync,
            prompt_template=None,
            artifact_writer=writer,
        )

    class AvailableClient(_SequenceClient):
        def __init__(self) -> None:
            super().__init__([AiOutcome("success", output={"summary": "A"})])
            self.available = False

        def ensure_available(self, config: AiConfig) -> None:
            del config
            self.available = True

    client = AvailableClient()
    result = deliver_group_summary(
        tmp_path,
        sync_name="grouped",
        sync_run_id="run-1",
        config=sync.sync.ai,
        snapshot=snapshot,
        client=None,
        client_factory=lambda: client,
        sync_config=sync,
        prompt_template=None,
        artifact_writer=writer,
    )
    assert client.available
    assert client.generated == 1
    assert result["generation"] == "validated"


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
        group_summary_artifact_writer=write_group_summary_artifact,
    )
    assert result.success == 2
    assert client.generated == 2
    assert destination.calls == [[{"segment": "b", "value": 2}, {"segment": "a", "value": 1}]]
    assert result.ai_group_summary == {
        "status": "complete",
        "delivery": "run_artifact",
        "group_by": ["segment"],
        "groups": 2,
        "rows": 2,
        "digest": result.ai_group_summary["digest"],
        "provider_calls": 2,
        "input_tokens_estimate": 14,
        "output_tokens_reserved": 2048,
        "artifact_path": "summaries/grouped/run-1.json",
        "generation": "validated",
    }
    artifact = tmp_path / "summaries" / "grouped" / "run-1.json"
    assert artifact.exists()
    assert "Summarize" not in artifact.read_text()


def test_group_summary_requires_writer_without_blocking_rows(tmp_path: Path) -> None:
    sync = _sync()
    client = _SequenceClient([AiOutcome("success", output={"summary": "unused"})])
    destination = _Destination()

    result = run_sync(
        sync,
        _Source([{"segment": "a", "value": 1}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="writer-required",
    )

    assert result.success == 1
    assert result.failed == 0
    assert client.generated == 0
    assert destination.calls == [[{"segment": "a", "value": 1}]]
    assert result.ai_group_summary is not None
    assert result.ai_group_summary["status"] == "skipped"
    assert len(result.warnings) == 1


def test_group_summary_artifact_writer_exception_is_non_fatal(tmp_path: Path) -> None:
    sync = _sync()
    client = _SequenceClient([AiOutcome("success", output={"summary": "unused"})])

    def fail_writer(**kwargs: Any) -> str:
        del kwargs
        raise RuntimeError("filesystem details must stay bounded")

    result = run_sync(
        sync,
        _Source([{"segment": "a", "value": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="writer-error",
        group_summary_artifact_writer=fail_writer,
    )

    assert result.success == 1
    assert result.failed == 0
    assert client.generated == 1
    assert result.ai_group_summary is not None
    assert result.ai_group_summary["status"] == "skipped"
    assert "artifact or unexpected bounded error" in result.warnings[0]


def test_group_summary_reuses_existing_artifact_without_provider_call(tmp_path: Path) -> None:
    sync = _sync()
    first_client = _SequenceClient([AiOutcome("success", output={"summary": "reused"})])
    first = run_sync(
        sync,
        _Source([{"segment": "a", "value": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=first_client,
        allow_ai_execution=True,
        sync_run_id="reused-run",
        group_summary_artifact_writer=write_group_summary_artifact,
    )
    assert first.success == 1
    assert first_client.generated == 1

    second_client = _SequenceClient([])
    second = run_sync(
        sync,
        _Source([{"segment": "a", "value": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=second_client,
        allow_ai_execution=True,
        sync_run_id="reused-run",
        group_summary_artifact_writer=write_group_summary_artifact,
    )

    assert second.success == 1
    assert second_client.generated == 0
    assert second.ai_group_summary is not None
    assert second.ai_group_summary["generation"] == "reused"
    assert second.ai_group_summary["provider_calls"] == 1


def test_invalid_existing_group_artifact_is_skipped_without_regeneration(tmp_path: Path) -> None:
    sync = _sync()
    first = run_sync(
        sync,
        _Source([{"segment": "a", "value": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=_SequenceClient([AiOutcome("success", output={"summary": "old"})]),
        allow_ai_execution=True,
        sync_run_id="bad-artifact",
        group_summary_artifact_writer=write_group_summary_artifact,
    )
    assert first.success == 1
    artifact = tmp_path / "summaries" / "grouped" / "bad-artifact.json"
    artifact.write_text("not json")

    second_client = _SequenceClient([])
    second = run_sync(
        sync,
        _Source([{"segment": "a", "value": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=second_client,
        allow_ai_execution=True,
        sync_run_id="bad-artifact",
        group_summary_artifact_writer=write_group_summary_artifact,
    )

    assert second.success == 1
    assert second.failed == 0
    assert second_client.generated == 0
    assert second.ai_group_summary is not None
    assert second.ai_group_summary["status"] == "skipped"


def test_group_capture_cap_skips_summary_but_delivers_all_rows(tmp_path: Path) -> None:
    sync = _sync(max_rows=1)
    destination = _Destination()
    client = _SequenceClient([AiOutcome("success", output={"summary": "unused"})])

    result = run_sync(
        sync,
        _Source([{"segment": "a"}, {"segment": "b"}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="capture-cap",
        group_summary_artifact_writer=write_group_summary_artifact,
    )

    assert result.success == 2
    assert result.failed == 0
    assert client.generated == 0
    assert len(destination.calls[0]) == 2
    assert result.ai_group_summary is not None
    assert result.ai_group_summary["status"] == "skipped"
    assert "capture budget exceeded" in result.warnings[0]


def test_group_summary_is_unavailable_after_an_incomplete_normal_run(tmp_path: Path) -> None:
    sync = _sync()
    result = run_sync(
        sync,
        _Source([{"segment": "a"}]),
        _FailingDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=_SequenceClient([]),
        allow_ai_execution=True,
        sync_run_id="incomplete",
        group_summary_artifact_writer=write_group_summary_artifact,
    )

    assert result.failed == 1
    assert result.ai_group_summary is not None
    assert result.ai_group_summary["reason"] == "incomplete_run"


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
