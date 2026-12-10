"""Tests for ADR 0028 phase-one AI configuration and dry-run behavior."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from drt.ai import (
    AiOutcome,
    AiRequest,
    AiUsage,
    AnthropicAdapter,
    FakeAiClient,
    ensure_ai_execution_allowed,
    get_ai_client,
    redact_prompt_preview,
)
from drt.cli.output import print_dry_run_summary
from drt.config.credentials import BigQueryProfile
from drt.config.models import DestinationConfig, LookupConfig, SyncConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.engine.sync import run_sync


class _Source:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.extract_calls = 0

    def extract(
        self,
        query: str,
        config: BigQueryProfile,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        del query, config, query_tags
        self.extract_calls += 1
        yield from self.rows


class _Destination:
    def __init__(self) -> None:
        self.calls: list[list[dict[str, Any]]] = []

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del config, sync_options
        self.calls.append(records)
        return SyncResult(success=len(records))


def _sync(**ai: Any) -> SyncConfig:
    batch_size = ai.pop("batch_size", 10)
    return SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {"batch_size": batch_size, "ai": ai},
        }
    )


def _ai(**overrides: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "provider": "anthropic",
        "mode": "realtime",
        "model": "claude-sonnet-test",
        "prompt": "classify {{ row.name }} {{ row.email }}",
        "output_schema": {"type": "object", "properties": {"label": {"type": "string"}}},
    }
    value.update(overrides)
    return value


def test_ai_config_is_strict_and_validates_schema() -> None:
    with pytest.raises(ValueError, match="Extra inputs are not permitted"):
        _sync(**_ai(unknown=True))
    with pytest.raises(ValueError, match="valid JSON Schema"):
        _sync(**_ai(output_schema={"type": "not-a-schema-type"}))
    with pytest.raises(ValueError, match="sync.ai.prompt"):
        _sync(**_ai(prompt="{{ row.missing "))
    with pytest.raises(ValueError, match="must describe a JSON object"):
        _sync(**_ai(output_schema={"type": "string"}))


def test_ai_config_rejects_reserved_namespace_and_unstable_skip_key() -> None:
    with pytest.raises(ValueError, match="reserved 'ai' key"):
        _sync(**_ai(key="ai"))
    with pytest.raises(ValueError, match="requires a stable key"):
        _sync(**_ai(skip_unchanged=True))


@pytest.mark.parametrize(
    "sync_overrides",
    [
        {"columns": [{"name": "ai", "type": "json"}]},
        {"columns": [{"name": "ai.label", "type": "string"}]},
        {"sync": {"computed_fields": {"ai.label": "{{ row.name }}"}}},
        {"sync": {"field_mappings": {"name": "ai.label"}}},
    ],
)
def test_ai_config_rejects_reserved_namespace_fields(sync_overrides: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="reserved 'ai' key"):
        sync_options = {"ai": _ai(), **sync_overrides.get("sync", {})}
        config_overrides = {key: value for key, value in sync_overrides.items() if key != "sync"}
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.invalid"},
                "sync": sync_options,
                **config_overrides,
            }
        )


def test_ai_runtime_rejects_source_reserved_namespace_field(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="reserved 'ai' key"):
        run_sync(
            _sync(**_ai()),
            _Source([{"name": "Ada", "ai.label": "spoofed"}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            ai_client=FakeAiClient(estimated_tokens=1),
        )


@pytest.mark.parametrize("metadata_field", ["synced_at", "run_id", "sync_name"])
def test_ai_config_rejects_metadata_column_named_ai(metadata_field: str) -> None:
    with pytest.raises(ValueError, match="reserved 'ai' key"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.invalid"},
                "sync": {
                    "metadata_columns": {metadata_field: "ai"},
                    "ai": _ai(),
                },
            }
        )


def test_dry_run_masks_before_prompt_rendering_and_never_generates(tmp_path: Path) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "batch_size": 10,
                "field_mappings": {"name": "display_name"},
                "mask": {"email": "redact"},
                "ai": _ai(prompt="{{ row.display_name }}|{{ row.email }}"),
            },
        }
    )
    client = FakeAiClient(estimated_tokens=11)
    result = run_sync(
        sync,
        _Source([{"name": "Ada", "email": "ada@example.com"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        ai_client=client,
        ai_preview=True,
    )

    assert result.ai_rows == 1
    assert result.ai_input_tokens_estimate == 11
    assert result.ai_prompt_previews == ["Ada|[REDACTED]"]
    assert client.generated == 0
    assert client.requests[0].prompt == "Ada|[REDACTED]"


def test_ai_prompt_preview_redacts_token_looking_values() -> None:
    token = "sk-test-token-1234567890123456"

    preview = redact_prompt_preview(f"classify {token}")

    assert token not in preview
    assert "« redacted »" in preview


def test_ai_preflight_reextracts_generator_for_dry_run_results(tmp_path: Path) -> None:
    rows = [{"name": name, "email": f"{name}@example.com"} for name in ("a", "b")]
    plain_sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {"batch_size": 1},
        }
    )
    plain_result = run_sync(
        plain_sync,
        _Source(rows),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        compute_diff=True,
    )

    source = _Source(rows)
    client = FakeAiClient(estimated_tokens=1)
    ai_result = run_sync(
        _sync(**_ai(batch_size=1, prompt="classify {{ row.name }}")),
        source,
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        compute_diff=True,
        ai_client=client,
        ai_preview=True,
    )

    assert source.extract_calls == 2
    assert ai_result.rows_extracted == plain_result.rows_extracted == 2
    assert ai_result.success == plain_result.success == 2
    assert ai_result.diff == plain_result.diff
    assert ai_result.ai_prompt_previews == ["classify a", "classify b"]
    assert client.generated == 0


def test_ai_dry_run_output_documents_snapshot_limit_and_execution_guards(
    capsys: pytest.CaptureFixture[str],
) -> None:
    print_dry_run_summary(
        _sync(**_ai()),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        rows=1,
        ai_rows=1,
        ai_input_tokens_estimate=1,
    )

    output = " ".join(capsys.readouterr().out.split())
    assert "guard pass and dry-run output may see different source snapshots" in output
    assert (
        "execution is not available in this release; guards will be enforced again when "
        "execution is enabled"
    ) in output


def test_ai_preflight_uses_lookup_values_before_the_remaining_transform_chain() -> None:
    from drt.engine.sync import _preflight_ai

    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "computed_fields": {"account_label": "{{ row.account_id }}"},
                "field_mappings": {"account_label": "label"},
                "mask": {"label": "redact"},
                "ai": _ai(prompt="{{ row.label }}|{{ row.account_id }}"),
            },
        }
    )
    lookup = LookupConfig(table="accounts", match={"user_id": "user_id"}, select="id")
    client = FakeAiClient(estimated_tokens=1)

    _, ai_rows, _, previews, contract_error, extracted_rows = _preflight_ai(
        iter([{"user_id": "u1"}]),
        sync,
        client,
        {"account_id": (lookup, {("u1",): 42})},
        ai_preview=True,
    )

    assert ai_rows == 1
    assert previews == ["[REDACTED]|42"]
    assert client.requests[0].prompt == "[REDACTED]|42"
    assert contract_error is None
    assert extracted_rows == 1


def test_ai_preflight_does_not_retain_generator_rows() -> None:
    from drt.engine.sync import _preflight_ai

    sync = _sync(**_ai())
    client = FakeAiClient(estimated_tokens=1)
    source_rows = ({"name": name, "email": f"{name}@example.com"} for name in ("a", "b"))

    replay, ai_rows, ai_tokens, previews, contract_error, extracted_rows = _preflight_ai(
        source_rows,
        sync,
        client,
        {},
        ai_preview=False,
    )

    assert list(replay) == []
    assert ai_rows == 2
    assert ai_tokens == 2
    assert previews == []
    assert contract_error is None
    assert extracted_rows == 2


@pytest.mark.parametrize("on_error", ["fail", "skip"])
def test_ai_preflight_reports_column_contract_failure_in_result(
    tmp_path: Path, on_error: str
) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "columns": [{"name": "name", "type": "string"}],
            "contract": {"enforced": True, "on_extra_columns": "fail"},
            "sync": {"ai": _ai(), "on_error": on_error},
        }
    )
    client = FakeAiClient(estimated_tokens=1)
    destination = _Destination()

    result = run_sync(
        sync,
        _Source([{"name": 123}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        ai_client=client,
    )

    assert result.failed == 1
    assert result.rows_extracted == 1
    assert result.errors == ["Column contract violation: 'name' expected string, actual integer."]
    assert destination.calls == []
    assert client.requests == []


def test_ai_preflight_applies_drop_extra_columns_before_prompt_rendering() -> None:
    from drt.engine.sync import _preflight_ai

    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "columns": [{"name": "name", "type": "string"}],
            "contract": {"enforced": True, "on_extra_columns": "drop"},
            "sync": {"ai": _ai(prompt="{{ row.name }}")},
        }
    )
    client = FakeAiClient(estimated_tokens=1)

    _, ai_rows, _, previews, contract_error, extracted_rows = _preflight_ai(
        iter([{"name": "Ada", "extra": "secret"}]),
        sync,
        client,
        {},
        ai_preview=True,
    )

    assert ai_rows == 1
    assert previews == ["Ada"]
    assert client.requests[0].prompt == "Ada"
    assert contract_error is None
    assert extracted_rows == 1


def test_ai_rejects_windowed_backfill() -> None:
    with pytest.raises(ValueError, match=r"sync\.ai.*sync\.backfill"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.invalid"},
                "sync": {
                    "mode": "incremental",
                    "cursor_field": "id",
                    "backfill": {"start": 0, "end": 10, "window": 5},
                    "ai": _ai(),
                },
            }
        )


def test_ai_dry_run_guards_are_checked_before_model_spend(tmp_path: Path) -> None:
    client = FakeAiClient(estimated_tokens=10)
    sync = _sync(**_ai(batch_size=1, max_rows=1))
    with pytest.raises(ValueError, match="max_rows guard"):
        run_sync(
            sync,
            _Source([{"name": "a", "email": "a"}, {"name": "b", "email": "b"}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            ai_client=client,
        )
    assert client.generated == 0
    # The first row is rendered before the streaming preflight can observe
    # that the next batch would exceed max_rows.
    assert len(client.requests) == 1

    client = FakeAiClient(estimated_tokens=6)
    sync = _sync(**_ai(batch_size=1, max_input_tokens=10))
    with pytest.raises(ValueError, match="max_input_tokens guard"):
        run_sync(
            sync,
            _Source([{"name": "a", "email": "a"}, {"name": "b", "email": "b"}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            ai_client=client,
        )
    assert client.generated == 0
    assert len(client.requests) == 2

    client = FakeAiClient(estimated_tokens=10)
    sync = _sync(**_ai(max_input_tokens=9))
    with pytest.raises(ValueError, match="max_input_tokens guard"):
        run_sync(
            sync,
            _Source([{"name": "a", "email": "a"}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            ai_client=client,
        )
    assert client.generated == 0


def test_real_ai_run_fails_closed_before_extraction(tmp_path: Path) -> None:
    source = _Source([{"name": "a", "email": "a"}])
    with pytest.raises(ValueError, match="not executed yet"):
        run_sync(
            _sync(**_ai()),
            source,
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
        )
    assert source.extract_calls == 0


def test_anthropic_adapter_contract_and_client_factory() -> None:
    sync = _sync(**_ai())
    config = sync.sync.ai
    assert config is not None
    adapter = AnthropicAdapter()
    request = adapter.render_request(config, "hello")
    assert request == AiRequest(config.model, "hello", config.output_schema)
    assert adapter.output_schema(config) == config.output_schema
    prompt_only = adapter.estimate_tokens(AiRequest(config.model, "é", {}))
    schema_only = adapter.estimate_tokens(
        AiRequest(config.model, "é", {"type": "object", "properties": {"label": {}}})
    )
    system_only = adapter.estimate_tokens(
        AiRequest(config.model, "é", {}, system_prompt="Return JSON.")
    )
    request_with_schema_and_system = adapter.estimate_tokens(
        AiRequest(
            config.model,
            "é",
            {"type": "object", "properties": {"label": {}}},
            system_prompt="Return JSON.",
        )
    )
    assert schema_only > prompt_only
    assert system_only > prompt_only
    assert request_with_schema_and_system > schema_only
    assert request_with_schema_and_system > system_only
    assert adapter.classify_error(RuntimeError(), request_sent=False) == "retryable"
    assert adapter.classify_error(RuntimeError(), request_sent=True) == "delivery_unknown"
    adapter.report_usage(AiUsage(input_tokens=1))
    with pytest.raises(RuntimeError, match="not executed yet"):
        adapter.generate(request)
    assert isinstance(get_ai_client(config), AnthropicAdapter)


def test_ai_execution_gate_allows_non_ai_sync_and_rejects_unknown_provider() -> None:
    ensure_ai_execution_allowed(
        SyncConfig.model_validate(
            {
                "name": "plain",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.invalid"},
            }
        ),
        dry_run=False,
    )
    config = _sync(**_ai()).sync.ai
    assert config is not None
    invalid = config.model_copy(update={"provider": "openai"})
    with pytest.raises(ValueError, match="Unsupported AI provider"):
        get_ai_client(invalid)


@pytest.mark.parametrize("entrypoint", ["mcp", "serve", "plan", "apply", "retry"])
def test_ai_execution_is_fail_closed_for_all_other_entrypoints(entrypoint: str) -> None:
    with pytest.raises(ValueError, match="not executed yet|not executable"):
        ensure_ai_execution_allowed(_sync(**_ai()), dry_run=False, entrypoint=entrypoint)


def test_fake_client_exposes_provider_neutral_outcomes() -> None:
    client = FakeAiClient(outcome=AiOutcome("refusal", stop_reason="refusal"))
    config = _sync(**_ai()).sync.ai
    assert config is not None
    request = client.render_request(config, "x")
    assert client.classify_error(RuntimeError(), request_sent=False) == "retryable"
    assert client.classify_error(RuntimeError(), request_sent=True) == "delivery_unknown"
    client.report_usage(AiUsage(input_tokens=2))
    assert client.reported_usage == [AiUsage(input_tokens=2)]
    assert client.generate(request).kind == "refusal"
