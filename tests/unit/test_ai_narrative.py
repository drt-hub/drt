"""Tests for the bounded run-level narrative lifecycle and pure engine seam."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any, cast

import pytest

from drt.ai import (
    AiErrorKind,
    AiOutcome,
    AiProviderError,
    AiRequest,
    AiUsage,
    FakeAiClient,
    NarrativeCapableAiClient,
    ensure_ai_execution_allowed,
)
from drt.ai.providers.anthropic import AnthropicAdapter
from drt.ai.providers.gemini import GeminiAdapter
from drt.ai.providers.openai import OpenAIAdapter
from drt.cli.output import print_dry_run_summary
from drt.config.ai import MAX_NARRATIVE_ROWS, AiConfig, AiNarrativeConfig
from drt.config.credentials import BigQueryProfile, DuckDBProfile
from drt.config.models import BackfillConfig, DestinationConfig, SyncConfig, SyncOptions
from drt.config.parser import load_syncs_safe
from drt.config.profiles import ProfileConfigLike
from drt.destinations.base import SyncResult
from drt.engine.narrative import (
    MAX_NARRATIVE_CHUNK_OBSERVATIONS,
    MAX_NARRATIVE_CHUNK_TEXT,
    MAX_NARRATIVE_SOURCE_REFERENCE,
    NarrativeEngineError,
    NarrativeExecution,
    build_narrative_request_plan,
    execute_narrative_request_plan,
    materialize_narrative_snapshot,
    serialized_ai_request_bytes,
)
from drt.engine.narrative_artifact import (
    NarrativeArtifactError,
    read_narrative_artifact,
    write_narrative_artifact,
)
from drt.engine.observer import StatePersistingObserver
from drt.engine.sync import _accumulate_result, run_sync
from drt.sources.duckdb import DuckDBSource
from drt.state.watermark import LocalWatermarkStorage


def _narrative(**overrides: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "input": "prepared_rows",
        "prompt": "Summarize the prepared rows: {{ rows | tojson_safe }}",
        "output_schema": {
            "type": "object",
            "properties": {"narrative": {"type": "string"}},
            "required": ["narrative"],
            "additionalProperties": False,
        },
        "order_by": ["report_week"],
        "key": "weekly-summary",
    }
    value.update(overrides)
    return value


def _sync(**narrative: Any) -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "narrative",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "ai": {
                    "provider": "anthropic",
                    "mode": "realtime",
                    "model": "claude-sonnet-test",
                    "prompt": "unused row prompt",
                    "output_schema": {"type": "object"},
                    "narrative": _narrative(**narrative),
                }
            },
        }
    )


def _sync_with_ai(**updates: Any) -> SyncConfig:
    value = _sync().model_dump()
    value["sync"]["ai"].update(updates)
    if value["sync"]["ai"].get("provider") != "claude_code":
        for field_name in {
            "enabled",
            "acknowledge_experimental",
            "binary",
            "effort",
            "max_budget_usd",
            "timeout",
            "env_passthrough",
        }:
            value["sync"]["ai"].pop(field_name, None)
    return SyncConfig.model_validate(value)


def _incremental_sync(**narrative: Any) -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "narrative",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "id",
                "watermark": {"storage": "local"},
                "ai": {
                    "provider": "anthropic",
                    "mode": "realtime",
                    "model": "claude-sonnet-test",
                    "prompt": "unused row prompt",
                    "output_schema": {"type": "object"},
                    "narrative": _narrative(order_by=["id"], **narrative),
                },
            },
        }
    )


class _Source:
    def __init__(self) -> None:
        self.extract_calls = 0

    def extract(
        self,
        query: str,
        config: ProfileConfigLike,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        del query, config, query_tags
        self.extract_calls += 1
        yield {"report_week": "2026-12-29"}

    def test_connection(self, config: ProfileConfigLike) -> bool:
        del config
        return True


class _RowsSource(_Source):
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        super().__init__()
        self.rows = rows
        self.rows_consumed = 0

    def extract(
        self,
        query: str,
        config: ProfileConfigLike,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        del query, config, query_tags
        self.extract_calls += 1
        for row in self.rows:
            self.rows_consumed += 1
            yield row


class _Destination:
    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del records, config, sync_options
        return SyncResult(success=1)


class _NarrativeFakeClient(FakeAiClient):
    def render_narrative_request(
        self, config: AiConfig, narrative: AiNarrativeConfig, prompt: str
    ) -> AiRequest:
        del narrative
        return self.render_request(config, prompt)


class _NarrativeSequenceClient(_NarrativeFakeClient):
    def __init__(self, outcomes: list[AiOutcome], *, estimated_tokens: int = 7) -> None:
        super().__init__(estimated_tokens=estimated_tokens)
        self.outcomes = outcomes

    def generate(self, request: AiRequest) -> AiOutcome:
        self.requests.append(request)
        self.generated += 1
        return self.outcomes.pop(0)


class _RaisingNarrativeClient(_NarrativeFakeClient):
    def __init__(self, *, error_category: AiErrorKind = "delivery_unknown") -> None:
        super().__init__()
        self.error_category = error_category

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind:
        del error, request_sent
        return self.error_category

    def generate(self, request: AiRequest) -> AiOutcome:
        self.requests.append(request)
        self.generated += 1
        raise AiProviderError("provider details must not escape", request_sent=True)


def _artifact_components(
    tmp_path: Path, artifact_path: str = "narratives/{sync_name}/{sync_run_id}.json"
) -> tuple[SyncConfig, Any, Any, Any, Any]:
    del tmp_path
    sync = _sync(
        delivery={
            "type": "run_artifact",
            "path": artifact_path,
        }
    )
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    narrative = sync.sync.ai.narrative
    snapshot = materialize_narrative_snapshot([{"report_week": "2026-12-29"}], narrative)
    plan = build_narrative_request_plan(snapshot, sync, _NarrativeSequenceClient([]))
    execution = NarrativeExecution({"narrative": "ok"}, (), 1)
    return sync, narrative, snapshot, plan, execution


def test_narrative_config_is_strict_and_has_bounded_defaults() -> None:
    sync = _sync()
    assert sync.sync.ai is not None
    narrative = sync.sync.ai.narrative
    assert narrative is not None
    assert narrative.max_rows == 5000
    assert narrative.max_chunks == 50
    assert narrative.max_calls == 51
    assert narrative.max_input_tokens == 100_000
    assert narrative.max_output_tokens == 512
    assert narrative.max_total_output_tokens == 25_600
    assert narrative.on_error == "skip"

    with pytest.raises(ValueError, match="Extra inputs are not permitted"):
        _sync(unknown=True)
    with pytest.raises(ValueError, match="exactly one of prompt or prompt_file"):
        _sync(prompt=None, prompt_file=None)
    with pytest.raises(ValueError, match="deterministic input"):
        _sync(order_by=None, snapshot_key=None)
    with pytest.raises(ValueError, match="must be unique"):
        _sync(order_by=["report_week", "report_week"])
    with pytest.raises(ValueError, match="must not be blank"):
        _sync(order_by=[" "])
    with pytest.raises(ValueError, match="identity fields must not be blank"):
        _sync(key=" ")
    with pytest.raises(ValueError, match="at least max_output_tokens"):
        _sync(max_output_tokens=100, max_total_output_tokens=99)
    with pytest.raises(ValueError, match="exactly one of prompt or prompt_file"):
        _sync(prompt="inline", prompt_file="prompts/narrative.md")
    with pytest.raises(ValueError, match="max_rows"):
        _sync(max_rows=True)
    with pytest.raises(ValueError, match="max_rows"):
        _sync(max_rows=MAX_NARRATIVE_ROWS + 1)
    with pytest.raises(ValueError, match="only prepared_rows"):
        _sync(input="row_ai_outputs")
    with pytest.raises(ValueError, match="only run_artifact"):
        _sync(
            delivery={
                "type": "slack",
                "path": "narratives/{sync_name}/{sync_run_id}.json",
            }
        )


def test_narrative_rejects_provider_without_the_required_token_contract() -> None:
    provider = "openai_compatible"
    message = "openai_compatible.*not supported yet"
    config: dict[str, Any] = {
        "name": "narrative",
        "model": "narrative-model",
        "destination": {"type": "rest_api", "url": "https://example.invalid"},
        "sync": {
            "ai": {
                "provider": provider,
                "model": "model",
                "prompt": "unused",
                "output_schema": {"type": "object"},
                "narrative": _narrative(),
            }
        },
    }
    if provider == "openai_compatible":
        config["sync"]["ai"].update(
            {
                "base_url": "https://llm.example.invalid/v1",
                "auth": {"api_key_env": "TEST_KEY"},
            }
        )
    with pytest.raises(ValueError, match=message):
        SyncConfig.model_validate(config)


def test_gemini_narrative_uses_compatible_chunk_schema_and_enforces_bounds_locally() -> None:
    sync = _sync_with_ai(provider="gemini", auth={"api_key_env": "GEMINI_API_KEY"})
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-28"}, {"report_week": "2026-12-29"}],
        sync.sync.ai.narrative,
    )
    client = _NarrativeSequenceClient(
        [
            AiOutcome(
                "success",
                output={
                    "observations": ["x" * (MAX_NARRATIVE_CHUNK_TEXT + 1)],
                    "source_refs": ["chunk:0"],
                },
            )
        ]
    )

    plan = build_narrative_request_plan(snapshot, sync, client)

    chunk_schema = plan.chunks[0].request.output_schema
    assert "maxItems" not in chunk_schema["properties"]["observations"]
    assert "maxLength" not in chunk_schema["properties"]["observations"]["items"]
    with pytest.raises(NarrativeEngineError, match="chunk output failed its schema"):
        execute_narrative_request_plan(plan, sync, client)
    assert client.generated == 1


def test_narrative_rejects_fail_policy_as_not_supported_yet() -> None:
    with pytest.raises(ValueError, match=r"narrative\.on_error: fail is not supported yet"):
        _sync(on_error="fail")


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"prompt": "{{ rows |"}, "sync.ai.narrative.prompt"),
        ({"prompt_file": "../narrative.md", "prompt": None}, "traversal"),
        ({"output_schema": {"type": "string"}}, "must describe a JSON object"),
        ({"output_schema": {"type": 1}}, "valid JSON Schema"),
        (
            {
                "output_schema": {
                    "type": "object",
                    "properties": {"when": {"type": "string", "format": "date-time"}},
                }
            },
            "does not support 'format'",
        ),
    ],
)
def test_narrative_validation_rejects_unsafe_shapes(
    overrides: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _sync(**overrides)


def test_narrative_validates_safe_prompt_file_and_artifact_path(tmp_path: Path) -> None:
    prompt = tmp_path / "prompts" / "narrative.md"
    prompt.parent.mkdir()
    prompt.write_text("Summarize {{ rows | tojson_safe }}")
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "narrative.yml").write_text(
        "name: narrative\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.invalid\n"
        "sync:\n"
        "  ai:\n"
        "    provider: anthropic\n"
        "    model: claude-sonnet-test\n"
        "    prompt: unused row prompt\n"
        "    output_schema: {type: object}\n"
        "    narrative:\n"
        "      prompt_file: prompts/narrative.md\n"
        "      output_schema: {type: object}\n"
        "      order_by: [report_week]\n"
        "      key: weekly-summary\n"
        "      delivery:\n"
        "        type: run_artifact\n"
        "        path: narratives/{sync_name}/{sync_run_id}.json\n"
    )

    result = load_syncs_safe(tmp_path)
    assert not result.errors
    assert result.syncs[0].sync.ai is not None
    narrative = result.syncs[0].sync.ai.narrative
    assert narrative is not None
    assert narrative._prompt_file_info is not None
    assert narrative._prompt_file_info.path == "prompts/narrative.md"

    with pytest.raises(ValueError, match=r"only \{sync_name\} and \{sync_run_id\}"):
        _sync(
            delivery={
                "type": "run_artifact",
                "path": "narratives/{secret}.json",
            }
        )
    with pytest.raises(ValueError, match="must include both"):
        _sync(
            delivery={
                "type": "run_artifact",
                "path": "narratives/{sync_name}.json",
            }
        )
    with pytest.raises(ValueError, match=r"must name a \.json artifact"):
        _sync(
            delivery={
                "type": "run_artifact",
                "path": "narratives/{sync_name}/{sync_run_id}.txt",
            }
        )
    with pytest.raises(ValueError, match="credential-like"):
        _sync(
            delivery={
                "type": "run_artifact",
                "path": "api-key/{sync_name}/{sync_run_id}.json",
            }
        )
    with pytest.raises(ValueError, match="traversal"):
        _sync(
            delivery={
                "type": "run_artifact",
                "path": "../narratives/{sync_name}/{sync_run_id}.json",
            }
        )


def test_narrative_run_fails_before_extraction_or_provider_call(tmp_path: Path) -> None:
    source = _Source()
    client = FakeAiClient()

    with pytest.raises(ValueError, match="narrative execution is not implemented yet"):
        run_sync(
            _sync(),
            source,
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            False,
            ai_client=client,
            allow_ai_execution=True,
        )

    assert source.extract_calls == 0
    assert client.generated == 0


def test_narrative_run_executes_after_load_and_writes_only_the_artifact(tmp_path: Path) -> None:
    sync = _sync(
        order_by=["id"],
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        },
    )
    sync.sync.mask = {"email": "redact"}
    source = _RowsSource(
        [
            {"id": 2, "email": "two@example.com"},
            {"id": 1, "email": "one@example.com"},
        ]
    )
    chunk_output = {"observations": ["masked"], "source_refs": ["chunk:0"]}
    client = _NarrativeSequenceClient(
        [
            AiOutcome("success", output=chunk_output),
            AiOutcome("success", output={"narrative": "A bounded summary."}),
        ]
    )

    result = run_sync(
        sync,
        source,
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="sync-run-1",
        narrative_artifact_writer=write_narrative_artifact,
    )

    artifact = tmp_path / "narratives" / "narrative" / "sync-run-1.json"
    payload = json.loads(artifact.read_text())
    assert result.ai_narrative is not None
    assert result.ai_narrative["status"] == "delivered"
    assert result.ai_narrative["artifact_path"] == "narratives/narrative/sync-run-1.json"
    assert payload["output"] == {"narrative": "A bounded summary."}
    assert "one@example.com" not in json.dumps(payload)
    assert "two@example.com" not in json.dumps(payload)
    assert "one@example.com" not in client.requests[0].prompt
    assert "two@example.com" not in client.requests[0].prompt
    assert "[REDACTED]" in client.requests[0].prompt
    assert client.generated == 2
    assert source.extract_calls == 1


def test_narrative_requires_artifact_writer_before_provider_generation(tmp_path: Path) -> None:
    sync = _sync(
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        }
    )
    client = _NarrativeSequenceClient([AiOutcome("success", output={"narrative": "unused"})])

    result = run_sync(
        sync,
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="writer-required",
    )

    assert result.ai_narrative is not None
    assert result.ai_narrative["status"] == "skipped"
    assert client.generated == 0


def test_narrative_reuses_existing_run_artifact_without_provider_call(tmp_path: Path) -> None:
    sync = _sync(
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        }
    )
    first_client = _NarrativeSequenceClient(
        [AiOutcome("success", output={"narrative": "reusable"})]
    )
    first = run_sync(
        sync,
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=first_client,
        allow_ai_execution=True,
        sync_run_id="reused-run",
        narrative_artifact_writer=write_narrative_artifact,
    )
    assert first.ai_narrative is not None
    assert first_client.generated == 1

    second_client = _NarrativeSequenceClient([])
    second = run_sync(
        sync,
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=second_client,
        allow_ai_execution=True,
        sync_run_id="reused-run",
        narrative_artifact_writer=write_narrative_artifact,
    )

    assert second.ai_narrative is not None
    assert second.ai_narrative["generation"] == "reused"
    assert second.ai_narrative["provider_calls"] == 1
    assert second_client.generated == 0


def test_narrative_artifact_reuses_identical_payload_and_rejects_changes(tmp_path: Path) -> None:
    _, narrative, snapshot, plan, execution = _artifact_components(tmp_path)

    first = write_narrative_artifact(
        tmp_path,
        sync_name="narrative",
        sync_run_id="same-run",
        ai_provider="anthropic",
        ai_model="model",
        narrative=narrative,
        snapshot=snapshot,
        plan=plan,
        execution=execution,
    )
    second = write_narrative_artifact(
        tmp_path,
        sync_name="narrative",
        sync_run_id="same-run",
        ai_provider="anthropic",
        ai_model="model",
        narrative=narrative,
        snapshot=snapshot,
        plan=plan,
        execution=execution,
    )
    assert second == first

    with pytest.raises(NarrativeArtifactError, match="differs"):
        write_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="same-run",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
            plan=plan,
            execution=replace(execution, output={"narrative": "changed"}),
        )


def test_narrative_artifact_refuses_unreadable_and_symlink_targets(tmp_path: Path) -> None:
    _, narrative, snapshot, plan, execution = _artifact_components(
        tmp_path, "narratives/{sync_name}/unreadable-{sync_run_id}.json"
    )
    target = tmp_path / "narratives" / "narrative" / "unreadable-unreadable.json"
    target.parent.mkdir(parents=True)
    target.write_text("not json")
    with pytest.raises(NarrativeArtifactError, match="unreadable"):
        write_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="unreadable",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
            plan=plan,
            execution=execution,
        )

    _, narrative, snapshot, plan, execution = _artifact_components(
        tmp_path, "narratives/{sync_name}/linked-{sync_run_id}.json"
    )
    symlink_target = tmp_path / "narratives" / "narrative" / "linked-linked.json"
    symlink_target.symlink_to(tmp_path / "outside.json")
    with pytest.raises(NarrativeArtifactError, match="symlink"):
        write_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="linked",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
            plan=plan,
            execution=execution,
        )

    outside = _artifact_components(tmp_path)[1]
    outside.delivery.path = "../outside/{sync_name}-{sync_run_id}.json"
    with pytest.raises(NarrativeArtifactError, match="inside the project"):
        write_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="outside",
            ai_provider="anthropic",
            ai_model="model",
            narrative=outside,
            snapshot=snapshot,
            plan=plan,
            execution=execution,
        )


def test_narrative_artifact_rejects_missing_delivery_and_atomic_write_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sync = _sync()
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    narrative = sync.sync.ai.narrative
    snapshot = materialize_narrative_snapshot([{"report_week": "2026-12-29"}], narrative)
    plan = build_narrative_request_plan(snapshot, sync, _NarrativeSequenceClient([]))
    execution = NarrativeExecution({"narrative": "ok"}, (), 1)

    with pytest.raises(NarrativeArtifactError, match="explicit run_artifact"):
        write_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="missing-delivery",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
            plan=plan,
            execution=execution,
        )

    _, narrative, snapshot, plan, execution = _artifact_components(
        tmp_path, "narratives/{sync_name}/collision-{sync_run_id}.json"
    )
    target = tmp_path / "narratives" / "narrative" / "collision-collision.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.parent / ".collision-collision.json.collision.tmp"
    temporary.write_text("occupied")
    with pytest.raises(NarrativeArtifactError, match="already in progress"):
        write_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="collision",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
            plan=plan,
            execution=execution,
        )

    temporary.unlink()
    _, narrative, snapshot, plan, execution = _artifact_components(
        tmp_path, "narratives/{sync_name}/atomic-failure-{sync_run_id}.json"
    )
    monkeypatch.setattr(Path, "replace", lambda self, target: (_ for _ in ()).throw(OSError()))
    with pytest.raises(NarrativeArtifactError, match="written atomically"):
        write_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="atomic-failure",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
            plan=plan,
            execution=execution,
        )

    _, narrative, snapshot, plan, execution = _artifact_components(
        tmp_path, "narratives/{sync_name}/cleanup-{sync_run_id}.json"
    )
    monkeypatch.setattr(
        Path, "unlink", lambda self, missing_ok=False: (_ for _ in ()).throw(OSError())
    )
    with pytest.raises(NarrativeArtifactError, match="written atomically"):
        write_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="cleanup",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
            plan=plan,
            execution=execution,
        )


def test_read_narrative_artifact_rejects_unreadable_invalid_and_mismatched_payloads(
    tmp_path: Path,
) -> None:
    _, narrative, snapshot, plan, execution = _artifact_components(tmp_path)
    write_narrative_artifact(
        tmp_path,
        sync_name="narrative",
        sync_run_id="read-run",
        ai_provider="anthropic",
        ai_model="model",
        narrative=narrative,
        snapshot=snapshot,
        plan=plan,
        execution=execution,
    )
    target = tmp_path / "narratives" / "narrative" / "read-run.json"
    valid = json.loads(target.read_text())

    target.write_text("not json")
    with pytest.raises(NarrativeArtifactError, match="unreadable"):
        read_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="read-run",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
        )

    target.write_text("[]")
    with pytest.raises(NarrativeArtifactError, match="invalid shape"):
        read_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="read-run",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
        )

    mismatched = dict(valid)
    mismatched["sync_name"] = "other"
    target.write_text(json.dumps(mismatched))
    with pytest.raises(NarrativeArtifactError, match="does not match"):
        read_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="read-run",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
        )

    invalid_output = dict(valid)
    invalid_output["output"] = {"narrative": 7}
    target.write_text(json.dumps(invalid_output))
    with pytest.raises(NarrativeArtifactError, match="failed its schema"):
        read_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="read-run",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
        )

    missing_metadata = dict(valid)
    del missing_metadata["budget"]
    target.write_text(json.dumps(missing_metadata))
    with pytest.raises(NarrativeArtifactError, match="missing bounded metadata"):
        read_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="read-run",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
        )


def test_narrative_artifact_rejects_unresolvable_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, narrative, snapshot, plan, execution = _artifact_components(tmp_path)
    original_resolve = Path.resolve

    def fail_parent_resolve(self: Path, *args: Any, **kwargs: Any) -> Path:
        if self.name == "narrative":
            raise OSError("cannot inspect parent")
        return original_resolve(self, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", fail_parent_resolve)
    with pytest.raises(NarrativeArtifactError, match="parent could not be resolved"):
        write_narrative_artifact(
            tmp_path,
            sync_name="narrative",
            sync_run_id="unresolvable",
            ai_provider="anthropic",
            ai_model="model",
            narrative=narrative,
            snapshot=snapshot,
            plan=plan,
            execution=execution,
        )


def test_narrative_skips_incomplete_destination_run_without_provider_call(tmp_path: Path) -> None:
    class _FailedDestination(_Destination):
        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            del records, config, sync_options
            return SyncResult(failed=1)

    sync = _sync(
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        }
    )
    client = _NarrativeSequenceClient([])
    result = run_sync(
        sync,
        _Source(),
        _FailedDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="sync-run-2",
        narrative_artifact_writer=write_narrative_artifact,
    )

    assert result.ai_narrative is not None
    assert result.ai_narrative["reason"] == "incomplete_run"
    assert client.generated == 0
    assert not (tmp_path / "narratives").exists()


def test_narrative_delivery_unknown_is_not_retried(tmp_path: Path) -> None:
    sync = _sync(
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        }
    )
    client = _NarrativeSequenceClient(
        [AiOutcome("delivery_unknown", error_category="delivery_unknown")]
    )
    result = run_sync(
        sync,
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="sync-run-3",
        narrative_artifact_writer=write_narrative_artifact,
    )

    assert result.ai_narrative is not None
    assert result.ai_narrative["status"] == "skipped"
    assert client.generated == 1
    assert not (tmp_path / "narratives").exists()


@pytest.mark.parametrize(
    "outcome",
    [
        AiOutcome("refusal", error_category="refusal"),
        AiOutcome("success", output={"narrative": "partial"}, stop_reason="max_tokens"),
        AiOutcome("success", output={"unexpected": "field"}),
    ],
    ids=["refusal", "truncated", "invalid-output"],
)
def test_narrative_provider_failure_skips_and_advances_watermark(
    tmp_path: Path,
    outcome: AiOutcome,
) -> None:
    sync = _incremental_sync(
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        },
    )
    watermark = LocalWatermarkStorage(tmp_path)
    watermark.save("narrative", "0")
    client = _NarrativeSequenceClient([outcome])

    result = run_sync(
        sync,
        _RowsSource([{"id": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        watermark_storage=watermark,
        observer=StatePersistingObserver(None, watermark),
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="sync-provider-failure",
        narrative_artifact_writer=write_narrative_artifact,
    )

    assert result.failed == 0
    assert result.ai_narrative is not None
    assert result.ai_narrative["status"] == "skipped"
    assert any("narrative" in message for message in result.warnings)
    assert watermark.get("narrative") == "1"
    assert client.generated == 1
    assert not (tmp_path / "narratives").exists()


def test_narrative_provider_error_leaves_sync_successful(tmp_path: Path) -> None:
    sync = _incremental_sync(
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        },
    )
    watermark = LocalWatermarkStorage(tmp_path)
    watermark.save("narrative", "0")

    result = run_sync(
        sync,
        _RowsSource([{"id": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        watermark_storage=watermark,
        observer=StatePersistingObserver(None, watermark),
        ai_client=_RaisingNarrativeClient(error_category="refusal"),
        allow_ai_execution=True,
        sync_run_id="provider-error",
        narrative_artifact_writer=write_narrative_artifact,
    )

    assert result.failed == 0
    assert result.success == 1
    assert result.ai_narrative is not None
    assert result.ai_narrative["status"] == "skipped"
    assert watermark.get("narrative") == "1"


@pytest.mark.parametrize("estimate_mode", ["raises", "invalid"])
def test_narrative_plan_fails_closed_on_unsafe_token_estimate(estimate_mode: str) -> None:
    class _UnsafeEstimateClient(_NarrativeSequenceClient):
        def estimate_tokens(self, request: AiRequest) -> Any:
            del request
            if estimate_mode == "raises":
                raise RuntimeError("provider estimate details must not escape")
            return -1

    sync = _sync()
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}], sync.sync.ai.narrative
    )

    with pytest.raises(NarrativeEngineError, match="safe provider input-token estimate"):
        build_narrative_request_plan(snapshot, sync, _UnsafeEstimateClient([]))


def test_narrative_plan_and_execution_require_narrative_configuration() -> None:
    configured = _sync()
    assert configured.sync.ai is not None and configured.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}], configured.sync.ai.narrative
    )
    configured.sync.ai.narrative = None
    client = _NarrativeSequenceClient([])

    with pytest.raises(NarrativeEngineError, match="not configured"):
        build_narrative_request_plan(snapshot, configured, client)

    valid_sync = _sync()
    assert valid_sync.sync.ai is not None and valid_sync.sync.ai.narrative is not None
    valid_snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}], valid_sync.sync.ai.narrative
    )
    plan = build_narrative_request_plan(valid_snapshot, valid_sync, client)
    valid_sync.sync.ai.narrative = None
    with pytest.raises(NarrativeEngineError, match="not configured"):
        execute_narrative_request_plan(plan, valid_sync, client)


@pytest.mark.parametrize(
    ("updates", "message"),
    [
        ({"provider": "claude_code"}, "provider 'claude_code' is not supported"),
        ({"skip_unchanged": True}, "skip_unchanged is not supported"),
        ({"on_failure": "deliver_without_ai"}, "cannot use on_failure"),
        ({"output_columns": {"narrative": "string"}}, "cannot use sync.ai.output_columns"),
    ],
)
def test_narrative_rejects_unsupported_ai_settings(updates: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        _sync_with_ai(**updates)


def test_narrative_openai_schema_validation_and_provider_rendering() -> None:
    openai_sync = _sync_with_ai(
        provider="openai",
        auth={"api_key_env": "OPENAI_API_KEY"},
        output_schema={
            "type": "object",
            "properties": {},
            "required": [],
            "additionalProperties": False,
        },
    )
    assert openai_sync.sync.ai is not None
    assert openai_sync.sync.ai.narrative is not None
    assert openai_sync.sync.ai.narrative.output_schema["type"] == "object"

    anthropic = _sync().sync.ai
    assert anthropic is not None and anthropic.narrative is not None
    provider_configs = [
        (AnthropicAdapter(), _sync().sync.ai),
        (
            GeminiAdapter(),
            _sync_with_ai(provider="gemini", narrative=None).sync.ai,
        ),
        (OpenAIAdapter(), openai_sync.sync.ai),
    ]
    for adapter, config in provider_configs:
        assert config is not None
        request = adapter.render_narrative_request(config, anthropic.narrative, "prompt")
        assert request.output_schema == anthropic.narrative.output_schema
        assert request.max_output_tokens == anthropic.narrative.max_output_tokens


def test_narrative_budget_failure_is_reported_without_provider_spend(tmp_path: Path) -> None:
    sync = _incremental_sync(
        max_input_tokens=1,
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        },
    )
    watermark = LocalWatermarkStorage(tmp_path)
    watermark.save("narrative", "0")
    client = _NarrativeSequenceClient([])

    result = run_sync(
        sync,
        _RowsSource([{"id": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        watermark_storage=watermark,
        observer=StatePersistingObserver(None, watermark),
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="budget-skip",
        narrative_artifact_writer=write_narrative_artifact,
    )

    assert result.ai_narrative is not None
    assert result.ai_narrative["status"] == "skipped"
    assert result.failed == 0
    assert client.generated == 0
    assert watermark.get("narrative") == "1"


def test_narrative_artifact_failure_is_safe_and_skipped(tmp_path: Path) -> None:
    sync = _incremental_sync(
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        },
    )
    watermark = LocalWatermarkStorage(tmp_path)
    watermark.save("narrative", "0")
    client = _NarrativeSequenceClient([AiOutcome("success", output={"narrative": "ok"})])

    def failing_writer(*args: Any, **kwargs: Any) -> str:
        del args, kwargs
        raise OSError("filesystem details must not escape")

    result = run_sync(
        sync,
        _RowsSource([{"id": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        watermark_storage=watermark,
        observer=StatePersistingObserver(None, watermark),
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="artifact-failure",
        narrative_artifact_writer=failing_writer,
    )

    assert result.failed == 0
    assert result.ai_narrative == {
        "status": "skipped",
        "delivery": "run_artifact",
        "provider_calls": 0,
        "generation": "unavailable",
    }
    assert result.errors == []
    assert result.warnings == [
        "sync.ai.narrative skipped: unexpected bounded failure; narrative was skipped."
    ]
    assert watermark.get("narrative") == "1"
    assert client.generated == 1


def test_narrative_incomplete_run_skips_generation_and_preserves_watermark(tmp_path: Path) -> None:
    class _FailedDestination(_Destination):
        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            del records, config, sync_options
            return SyncResult(failed=1)

    sync = _incremental_sync(
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        }
    )
    watermark = LocalWatermarkStorage(tmp_path)
    watermark.save("narrative", "0")
    client = _NarrativeSequenceClient([])

    result = run_sync(
        sync,
        _RowsSource([{"id": 1}]),
        _FailedDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        watermark_storage=watermark,
        observer=StatePersistingObserver(None, watermark),
        ai_client=client,
        allow_ai_execution=True,
        sync_run_id="incomplete",
        narrative_artifact_writer=write_narrative_artifact,
    )

    assert result.ai_narrative == {
        "status": "skipped",
        "delivery": "run_artifact",
        "provider_calls": 0,
        "generation": "unavailable",
        "reason": "incomplete_run",
    }
    assert result.failed == 1
    assert client.generated == 0
    assert watermark.get("narrative") == "0"
    assert not (tmp_path / "narratives").exists()


def test_narrative_capability_is_additive_to_the_ai_client_protocol() -> None:
    assert isinstance(_NarrativeFakeClient(), NarrativeCapableAiClient)
    assert not isinstance(FakeAiClient(), NarrativeCapableAiClient)


def test_narrative_execution_gate_allows_only_dry_run() -> None:
    ensure_ai_execution_allowed(_sync(), dry_run=True, entrypoint="run")
    with pytest.raises(ValueError, match="narrative execution is not implemented yet"):
        ensure_ai_execution_allowed(_sync(), dry_run=False, entrypoint="run")


def test_narrative_snapshot_is_canonical_and_rejects_ambiguous_order() -> None:
    config = _sync().sync.ai
    assert config is not None and config.narrative is not None

    first = materialize_narrative_snapshot(
        [{"report_week": "2026-12-30", "count": 2}, {"report_week": "2026-12-29", "count": 1}],
        config.narrative,
    )
    second = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29", "count": 1}, {"report_week": "2026-12-30", "count": 2}],
        config.narrative,
    )
    assert first.digest == second.digest
    assert first.row_count == 2
    assert first.order_by == ("report_week",)

    with pytest.raises(ValueError, match="duplicate order key"):
        materialize_narrative_snapshot(
            [{"report_week": "2026-12-29"}, {"report_week": "2026-12-29"}],
            config.narrative,
        )
    with pytest.raises(ValueError, match="missing non-null order field"):
        materialize_narrative_snapshot([{"count": 1}], config.narrative)


def test_narrative_snapshot_rejects_bounds_and_unserializable_rows() -> None:
    config = _sync(max_rows=1).sync.ai
    assert config is not None and config.narrative is not None

    with pytest.raises(ValueError, match="max_rows=1"):
        materialize_narrative_snapshot(
            [{"report_week": "2026-12-29"}, {"report_week": "2026-12-30"}],
            config.narrative,
        )

    class BrokenString:
        def __str__(self) -> str:
            raise ValueError("cannot stringify")

    with pytest.raises(ValueError, match="could not canonicalize"):
        materialize_narrative_snapshot(
            [{"report_week": "2026-12-29", "value": BrokenString()}],
            config.narrative,
        )


def test_narrative_snapshot_uses_snapshot_key_as_order_contract() -> None:
    fallback = _sync(order_by=None, snapshot_key="id").sync.ai
    assert fallback is not None and fallback.narrative is not None
    snapshot = materialize_narrative_snapshot([{"id": 2}, {"id": 1}], fallback.narrative)
    assert snapshot.order_by == ("id",)

    tie_breaker = _sync(snapshot_key="id").sync.ai
    assert tie_breaker is not None and tie_breaker.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29", "id": 2}, {"report_week": "2026-12-29", "id": 1}],
        tie_breaker.narrative,
    )
    assert snapshot.order_by == ("report_week", "id")


def test_narrative_plan_reserves_all_calls_before_generation() -> None:
    sync = _sync(max_calls=1)
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}, {"report_week": "2026-12-30"}],
        sync.sync.ai.narrative,
    )
    client = _NarrativeSequenceClient([])

    with pytest.raises(NarrativeEngineError, match="max_calls"):
        build_narrative_request_plan(snapshot, sync, client)
    assert client.generated == 0


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"max_input_tokens": 13}, "max_input_tokens"),
        ({"max_total_output_tokens": 512}, "max_total_output_tokens"),
    ],
)
def test_narrative_plan_rejects_reserved_input_or_output_budget(
    overrides: dict[str, Any], message: str
) -> None:
    sync = _sync(**overrides)
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}, {"report_week": "2026-12-30"}],
        sync.sync.ai.narrative,
    )
    client = _NarrativeSequenceClient([])

    with pytest.raises(NarrativeEngineError, match=message):
        build_narrative_request_plan(snapshot, sync, client)
    assert client.generated == 0


def test_narrative_plan_rejects_row_count_before_model_spend() -> None:
    sync = _sync(max_rows=1)
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}], sync.sync.ai.narrative
    )
    oversized_snapshot = replace(snapshot, row_count=2)
    client = _NarrativeSequenceClient([])

    with pytest.raises(NarrativeEngineError, match="max_rows"):
        build_narrative_request_plan(oversized_snapshot, sync, client)
    assert client.generated == 0


def test_narrative_plan_reserves_worst_case_final_request_before_generation() -> None:
    sync = _sync(max_input_tokens=3_000)
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}, {"report_week": "2026-12-30"}],
        sync.sync.ai.narrative,
    )
    client = _NarrativeSequenceClient([])

    with pytest.raises(NarrativeEngineError, match="max_input_tokens"):
        build_narrative_request_plan(snapshot, sync, client)

    assert client.generated == 0


def test_serialized_ai_request_bytes_counts_the_complete_request() -> None:
    request = AiRequest(
        model="model",
        prompt="prompt é",
        output_schema={"type": "object", "description": "説明"},
        system_prompt="system 😀",
        max_output_tokens=12,
        prompt_cache=True,
        api_key_env="TEST_KEY",
        base_url="https://example.invalid",
        provider="test",
        allow_private_hosts=True,
        provider_options={"payload": "最大"},
    )

    expected = json.dumps(
        asdict(request),
        ensure_ascii=True,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    assert serialized_ai_request_bytes(request) == len(expected.encode("utf-8"))


def test_narrative_request_bytes_include_prompt_that_duplicates_rows() -> None:
    rows = [{"report_week": "2026-12-29", "value": "duplicated"}]
    plain_sync = _sync()
    duplicated_sync = _sync(prompt="{{ rows | tojson_safe }}\n{{ rows | tojson_safe }}")
    assert plain_sync.sync.ai is not None and plain_sync.sync.ai.narrative is not None
    assert duplicated_sync.sync.ai is not None and duplicated_sync.sync.ai.narrative is not None

    plain_snapshot = materialize_narrative_snapshot(rows, plain_sync.sync.ai.narrative)
    duplicated_snapshot = materialize_narrative_snapshot(rows, duplicated_sync.sync.ai.narrative)
    plain_plan = build_narrative_request_plan(
        plain_snapshot, plain_sync, _NarrativeSequenceClient([])
    )
    duplicated_plan = build_narrative_request_plan(
        duplicated_snapshot, duplicated_sync, _NarrativeSequenceClient([])
    )

    assert duplicated_plan.final_request.prompt.count('"report_week"') == 3
    assert duplicated_plan.reservation.input_tokens > plain_plan.reservation.input_tokens


def test_narrative_plan_reserves_unicode_maximal_chunk_outputs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("drt.engine.narrative.MAX_NARRATIVE_CHUNK_BYTES", 110)
    maximum_character = "\U0010ffff"
    maximum_output = {
        "observations": [maximum_character * MAX_NARRATIVE_CHUNK_TEXT]
        * MAX_NARRATIVE_CHUNK_OBSERVATIONS,
        "source_refs": [maximum_character * MAX_NARRATIVE_SOURCE_REFERENCE]
        * MAX_NARRATIVE_CHUNK_OBSERVATIONS,
    }
    sync = _sync()
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [
            {"report_week": "2026-12-29", "value": "a" * 8},
            {"report_week": "2026-12-30", "value": "b" * 8},
            {"report_week": "2026-12-31", "value": "c" * 8},
        ],
        sync.sync.ai.narrative,
    )
    final_output = {"narrative": "done"}
    client = _NarrativeSequenceClient(
        [
            AiOutcome("success", output=maximum_output),
            AiOutcome("success", output=maximum_output),
            AiOutcome("success", output=final_output),
        ]
    )

    plan = build_narrative_request_plan(snapshot, sync, client)

    assert maximum_character in plan.final_request.prompt
    assert plan.reservation.input_tokens == sum(
        chunk.serialized_bytes for chunk in plan.chunks
    ) + serialized_ai_request_bytes(plan.final_request)

    result = execute_narrative_request_plan(plan, sync, client)
    assert result.output == final_output
    assert result.calls == 3
    assert client.generated == 3


def test_narrative_plan_rejects_a_row_that_exceeds_chunk_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("drt.engine.narrative.MAX_NARRATIVE_CHUNK_BYTES", 20)
    sync = _sync()
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [
            {"report_week": "2026-12-29", "value": "too wide"},
            {"report_week": "2026-12-30"},
        ],
        sync.sync.ai.narrative,
    )
    client = _NarrativeSequenceClient([])

    with pytest.raises(NarrativeEngineError, match="chunk byte limit"):
        build_narrative_request_plan(snapshot, sync, client)
    assert client.generated == 0


def test_narrative_plan_rejects_too_many_chunks_before_model_spend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("drt.engine.narrative.MAX_NARRATIVE_CHUNK_BYTES", 110)
    sync = _sync(max_chunks=1)
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [
            {"report_week": "2026-12-29", "value": "a" * 8},
            {"report_week": "2026-12-30", "value": "b" * 8},
            {"report_week": "2026-12-31", "value": "c" * 8},
        ],
        sync.sync.ai.narrative,
    )
    client = _NarrativeSequenceClient([])

    with pytest.raises(NarrativeEngineError, match="max_chunks"):
        build_narrative_request_plan(snapshot, sync, client)
    assert client.generated == 0


def test_narrative_plan_splits_by_bytes_and_executes_validated_reduce(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("drt.engine.narrative.MAX_NARRATIVE_CHUNK_BYTES", 110)
    sync = _sync(max_chunks=10)
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    rows = [
        {"report_week": "2026-12-29", "value": "a" * 8},
        {"report_week": "2026-12-30", "value": "b" * 8},
        {"report_week": "2026-12-31", "value": "c" * 8},
    ]
    snapshot = materialize_narrative_snapshot(rows, sync.sync.ai.narrative)
    chunk_output = {"observations": ["bounded"], "source_refs": ["row:0"]}
    final_output = {"narrative": "The values are stable."}
    client = _NarrativeSequenceClient(
        [
            AiOutcome("success", output=chunk_output, usage=AiUsage(input_tokens=10)),
            AiOutcome("success", output=chunk_output, usage=AiUsage(input_tokens=11)),
            AiOutcome("success", output=final_output, usage=AiUsage(output_tokens=12)),
        ]
    )

    plan = build_narrative_request_plan(snapshot, sync, client)
    assert len(plan.chunks) == 2
    assert plan.reservation.calls == 3
    assert client.generated == 0

    result = execute_narrative_request_plan(plan, sync, client)
    assert result.output == final_output
    assert len(result.chunk_outputs) == 2
    assert result.calls == 3
    assert len(client.reported_usage) == 3
    assert "bounded" in client.requests[-1].prompt
    assert "The values are stable." not in client.requests[-1].prompt


def test_narrative_execution_refuses_data_dependent_final_request_after_chunks() -> None:
    template = (
        "{% if chunks[0].summary is defined and "
        "chunks[0].summary.observations[0]|length == 64 %}short{% elif "
        'chunks[0].summary is defined %}{{ "x" * 5000 }}{% endif %}'
    )
    sync = _sync(prompt=template)
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}, {"report_week": "2026-12-30"}],
        sync.sync.ai.narrative,
    )
    chunk_output = {"observations": ["bounded"], "source_refs": ["row:0"]}
    client = _NarrativeSequenceClient(
        [AiOutcome("success", output=chunk_output), AiOutcome("success", output={})]
    )

    plan = build_narrative_request_plan(snapshot, sync, client)

    with pytest.raises(NarrativeEngineError, match="exceeded its reserved size"):
        execute_narrative_request_plan(plan, sync, client)
    assert client.generated == 1


def test_narrative_plan_repr_hides_rows_and_rendered_requests() -> None:
    sync = _sync()
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29", "private": "row-secret"}],
        sync.sync.ai.narrative,
    )
    plan = build_narrative_request_plan(snapshot, sync, _NarrativeSequenceClient([]))

    rendered = repr(plan)
    assert "row-secret" not in rendered
    assert "Summarize the prepared rows" not in rendered


@pytest.mark.parametrize(
    "outcome",
    [
        AiOutcome("refusal", error_category="refusal"),
        AiOutcome("invalid_output", error_category="invalid_output"),
        AiOutcome("success", output={"narrative": "truncated"}, stop_reason="max_tokens"),
    ],
)
def test_narrative_reduce_rejects_refused_or_truncated_output(outcome: AiOutcome) -> None:
    sync = _sync()
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}], sync.sync.ai.narrative
    )
    client = _NarrativeSequenceClient([outcome])
    plan = build_narrative_request_plan(snapshot, sync, client)

    with pytest.raises(NarrativeEngineError, match="output"):
        execute_narrative_request_plan(plan, sync, client)
    assert client.generated == 1


@pytest.mark.parametrize("stage", ["chunk", "final"])
def test_narrative_provider_exception_is_classified_without_leaking_text(stage: str) -> None:
    sync = _sync()
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    rows = [{"report_week": "2026-12-29"}]
    if stage == "chunk":
        rows.append({"report_week": "2026-12-30"})
    snapshot = materialize_narrative_snapshot(rows, sync.sync.ai.narrative)
    client = _RaisingNarrativeClient(error_category="refusal")
    plan = build_narrative_request_plan(snapshot, sync, client)

    with pytest.raises(NarrativeEngineError, match=f"{stage} provider operation failed: refusal"):
        execute_narrative_request_plan(plan, sync, client)
    assert client.generated == 1


@pytest.mark.parametrize(
    ("output", "message"),
    [
        (cast(dict[str, Any], ["not an object"]), "not an object"),
        ({"narrative": float("nan")}, "not valid JSON"),
        ({"unexpected": "field"}, "failed its schema"),
    ],
)
def test_narrative_reduce_rejects_invalid_success_payloads(
    output: dict[str, Any], message: str
) -> None:
    sync = _sync()
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}], sync.sync.ai.narrative
    )
    client = _NarrativeSequenceClient([AiOutcome("success", output=output)])
    plan = build_narrative_request_plan(snapshot, sync, client)

    with pytest.raises(NarrativeEngineError, match=message):
        execute_narrative_request_plan(plan, sync, client)
    assert client.generated == 1


def test_narrative_execution_refuses_a_plan_over_call_budget_before_spend() -> None:
    sync = _sync()
    assert sync.sync.ai is not None and sync.sync.ai.narrative is not None
    snapshot = materialize_narrative_snapshot(
        [{"report_week": "2026-12-29"}], sync.sync.ai.narrative
    )
    client = _NarrativeSequenceClient([AiOutcome("success", output={"narrative": "ok"})])
    plan = build_narrative_request_plan(snapshot, sync, client)
    over_budget = replace(plan.reservation, calls=sync.sync.ai.narrative.max_calls + 1)
    plan = replace(plan, reservation=over_budget)

    with pytest.raises(NarrativeEngineError, match="exceeds max_calls"):
        execute_narrative_request_plan(plan, sync, client)
    assert client.generated == 0


def test_narrative_rejects_backfill_and_diff_before_source_extraction(tmp_path: Path) -> None:
    backfill_sync = _sync()
    backfill_sync.sync.backfill = BackfillConfig(start=0, end=2, window=1)
    source = _Source()
    with pytest.raises(ValueError, match="cannot be combined with sync.backfill"):
        run_sync(
            backfill_sync,
            source,
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
        )
    assert source.extract_calls == 0

    diff_sync = _sync()
    diff_sync.sync.incremental_strategy = "diff"
    with pytest.raises(ValueError, match="incremental_strategy: diff"):
        run_sync(
            diff_sync,
            _Source(),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
        )


def test_narrative_prompt_file_is_reloaded_at_execution_boundary(tmp_path: Path) -> None:
    prompt = tmp_path / "prompts" / "narrative.md"
    prompt.parent.mkdir()
    prompt.write_text("Summarize {{ rows | tojson_safe }}")
    sync = _sync(prompt=None, prompt_file="prompts/narrative.md")

    result = run_sync(
        sync,
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
    )

    assert result.ai_prompt_source == {
        "kind": "file",
        "path": "prompts/narrative.md",
        "byte_size": len(b"Summarize {{ rows | tojson_safe }}"),
        "sha256": hashlib.sha256(b"Summarize {{ rows | tojson_safe }}").hexdigest(),
    }


def test_narrative_stream_guard_stops_capture_but_keeps_extracting(tmp_path: Path) -> None:
    source = _RowsSource(
        [
            {"report_week": "2026-12-29"},
            {"report_week": "2026-12-30"},
            {"report_week": "2026-12-31"},
        ]
    )
    sync = _sync(max_rows=1)
    result = run_sync(
        sync,
        source,
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
    )
    assert source.extract_calls == 1
    assert source.rows_consumed == 3
    assert result.ai_narrative is not None
    assert result.ai_narrative["status"] == "skipped"


def test_narrative_max_rows_does_not_drop_rows_from_destination(tmp_path: Path) -> None:
    class _CollectingDestination(_Destination):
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

    sync = _sync(
        max_rows=1,
        delivery={
            "type": "run_artifact",
            "path": "narratives/{sync_name}/{sync_run_id}.json",
        },
    )
    source = _RowsSource(
        [
            {"report_week": "2026-12-29"},
            {"report_week": "2026-12-30"},
        ]
    )
    destination = _CollectingDestination()
    result = run_sync(
        sync,
        source,
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=_NarrativeSequenceClient([]),
        allow_ai_execution=True,
        sync_run_id="max-rows",
        narrative_artifact_writer=write_narrative_artifact,
    )

    assert result.failed == 0
    assert result.success == 2
    assert len(destination.records) == 2
    assert result.ai_narrative is not None
    assert result.ai_narrative["status"] == "skipped"


def test_narrative_stream_byte_guard_rejects_wide_rows_before_retaining(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("drt.engine.sync.MAX_NARRATIVE_SNAPSHOT_BYTES", 64)
    source = _RowsSource(
        [
            {"report_week": "2026-12-29"},
            {"report_week": "2026-12-30", "payload": "x" * 100},
            {"report_week": "2026-12-31"},
        ]
    )
    destination = _Destination()

    result = run_sync(
        _sync(),
        source,
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
    )
    assert source.extract_calls == 1
    assert source.rows_consumed == 3
    assert result.ai_narrative is not None
    assert result.ai_narrative["status"] == "skipped"


def test_narrative_capture_unexpected_failure_is_bounded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_canonicalization(row: dict[str, Any]) -> int:
        del row
        raise RuntimeError("capture internals must not escape")

    monkeypatch.setattr("drt.engine.sync.canonical_narrative_row_bytes", fail_canonicalization)
    result = run_sync(
        _sync(),
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
    )

    assert result.failed == 0
    assert result.ai_narrative is not None
    assert result.ai_narrative["status"] == "skipped"
    assert result.warnings == [
        "sync.ai.narrative skipped: unexpected bounded capture failure; narrative capture stopped."
    ]


def test_sync_result_keeps_ai_narrative_after_warnings() -> None:
    from dataclasses import fields

    names = [field.name for field in fields(SyncResult)]
    assert names.index("ai_narrative") == names.index("warnings") + 1


def test_narrative_metadata_is_printed_and_accumulates(
    capsys: pytest.CaptureFixture[str],
) -> None:
    sync = _sync()
    print_dry_run_summary(
        sync,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        2,
        ai_narrative={"row_count": 2, "digest": "sha256:abc"},
    )
    total = SyncResult()
    _accumulate_result(total, SyncResult(ai_narrative={"row_count": 2, "digest": "sha256:abc"}))
    assert "AI narrative snapshot rows: 2" in capsys.readouterr().out
    assert total.ai_narrative == {"row_count": 2, "digest": "sha256:abc"}


def test_duckdb_narrative_dry_run_hashes_one_post_mask_snapshot(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    database = tmp_path / "source.duckdb"
    connection = duckdb.connect(str(database))
    try:
        connection.execute("CREATE TABLE events (id INTEGER, email VARCHAR)")
        connection.execute(
            "INSERT INTO events VALUES (2, 'two@example.com'), (1, 'one@example.com')"
        )
    finally:
        connection.close()

    sync = SyncConfig.model_validate(
        {
            "name": "duckdb-narrative",
            "model": "SELECT id, email FROM events",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "mask": {"email": "redact"},
                "ai": {
                    "provider": "anthropic",
                    "model": "claude-sonnet-test",
                    "prompt": "unused row prompt",
                    "output_schema": {"type": "object"},
                    "narrative": {
                        **_narrative(),
                        "order_by": ["id"],
                    },
                },
            },
        }
    )
    result = run_sync(
        sync,
        DuckDBSource(),
        _Destination(),
        DuckDBProfile(type="duckdb", database=str(database)),
        tmp_path,
        dry_run=True,
        ai_client=FakeAiClient(),
    )

    assert result.ai_narrative is not None
    assert result.ai_narrative["row_count"] == 2
    assert result.ai_narrative["order_by"] == ["id"]
    assert result.ai_narrative["provider_calls"] == 0
    assert "one@example.com" not in str(result.ai_narrative)
    assert "two@example.com" not in str(result.ai_narrative)


def test_narrative_dry_run_rejects_partial_source_modes(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="partial source extraction"):
        run_sync(
            _sync(),
            _Source(),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            extract_limit=1,
        )


def test_narrative_is_realtime_only() -> None:
    with pytest.raises(ValueError, match="realtime-only"):
        AiConfig.model_validate(
            {
                "provider": "anthropic",
                "mode": "batch",
                "model": "claude-test",
                "prompt": "unused row prompt",
                "output_schema": {"type": "object"},
                "narrative": _narrative(),
            }
        )


@pytest.mark.parametrize(
    ("entrypoint", "enabled"),
    [("library", True), ("serve", True), ("retry", True), ("build", True), ("run", False)],
)
def test_narrative_requires_the_same_opt_in_as_row_ai(entrypoint: str, enabled: bool) -> None:
    sync = _sync()
    sync.sync.ai.narrative.delivery = object()  # type: ignore[union-attr,assignment]
    with pytest.raises(ValueError, match="not executed by this entry point"):
        ensure_ai_execution_allowed(
            sync, dry_run=False, entrypoint=entrypoint, execution_enabled=enabled
        )
    ensure_ai_execution_allowed(sync, dry_run=False, entrypoint="run", execution_enabled=True)
