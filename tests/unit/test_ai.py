"""Tests for ADR 0028 phase-one AI configuration and dry-run behavior."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from drt.ai import AiOutcome, FakeAiClient, ensure_ai_execution_allowed
from drt.config.credentials import BigQueryProfile
from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.engine.sync import run_sync


class _Source:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.extracted = False

    def extract(
        self,
        query: str,
        config: BigQueryProfile,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        del query, config, query_tags
        self.extracted = True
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
    return SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {"batch_size": 10, "ai": ai},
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


def test_ai_config_rejects_reserved_namespace_and_unstable_skip_key() -> None:
    with pytest.raises(ValueError, match="reserved 'ai' key"):
        _sync(**_ai(key="ai"))
    with pytest.raises(ValueError, match="requires a stable key"):
        _sync(**_ai(skip_unchanged=True))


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


def test_ai_dry_run_guards_are_checked_before_model_spend(tmp_path: Path) -> None:
    client = FakeAiClient(estimated_tokens=10)
    sync = _sync(**_ai(max_rows=1))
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
    assert source.extracted is False


@pytest.mark.parametrize("entrypoint", ["mcp", "serve", "plan", "apply", "retry"])
def test_ai_execution_is_fail_closed_for_all_other_entrypoints(entrypoint: str) -> None:
    with pytest.raises(ValueError, match="not executed yet|not executable"):
        ensure_ai_execution_allowed(_sync(**_ai()), dry_run=False, entrypoint=entrypoint)


def test_fake_client_exposes_provider_neutral_outcomes() -> None:
    client = FakeAiClient(outcome=AiOutcome("refusal", stop_reason="refusal"))
    config = _sync(**_ai()).sync.ai
    assert config is not None
    request = client.render_request(config, "x")
    assert client.generate(request).kind == "refusal"
