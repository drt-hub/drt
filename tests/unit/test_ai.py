"""Tests for ADR 0028 phase-one AI configuration and dry-run behavior."""

from __future__ import annotations

import builtins
import hashlib
import json
import os
import sys
import threading
import time
import tracemalloc
from collections.abc import Collection, Iterator
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import httpx
import pytest

from drt.ai import (
    AiBatchHandle,
    AiBatchResult,
    AiBatchStatus,
    AiOutcome,
    AiProviderError,
    AiRequest,
    AiUsage,
    AnthropicAdapter,
    BatchCapableAiClient,
    FakeAiClient,
    OpenAIAdapter,
    ensure_ai_execution_allowed,
    get_ai_client,
    redact_prompt_preview,
)
from drt.cli.output import print_dry_run_summary
from drt.config.ai import AiAuthConfig, AiConfig, AiDeliverIfConfig
from drt.config.credentials import BigQueryProfile
from drt.config.destinations_saas import (
    DiscordDestinationConfig,
    EmailSmtpDestinationConfig,
    RestApiDestinationConfig,
    SlackDestinationConfig,
    TeamsDestinationConfig,
    TwilioDestinationConfig,
)
from drt.config.duration import parse_duration
from drt.config.hooks import HookStatement, SyncHooksConfig
from drt.config.models import (
    BackfillConfig,
    DestinationConfig,
    MetadataColumnsConfig,
    ProjectConfig,
    SyncConfig,
    SyncOptions,
)
from drt.config.parser import load_syncs_safe
from drt.destinations.base import SyncResult
from drt.destinations.row_errors import RowError
from drt.engine.ai_output import apply_ai_output
from drt.engine.observer import LoggingObserver
from drt.engine.sync import run_sync
from drt.state.ai import atomic_write_json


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


class _FailingDestination(_Destination):
    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del config, sync_options
        self.calls.append(records)
        return SyncResult(failed=len(records))


class _FailOnIdDestination(_Destination):
    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del config, sync_options
        self.calls.append(records)
        if records[0]["id"] == 2:
            return SyncResult(failed=len(records))
        return SyncResult(success=len(records))


class _RowErrorDestination(_Destination):
    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del config, sync_options
        self.calls.append(records)
        return SyncResult(
            failed=len(records),
            row_errors=[
                RowError(
                    batch_index=0,
                    record_preview="redacted",
                    http_status=400,
                    error_message="rejected",
                )
            ],
        )


class _StagedDestination:
    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def stage(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        del config, sync_options
        self.records.extend(records)

    def finalize(self, config: DestinationConfig, sync_options: SyncOptions) -> SyncResult:
        del config, sync_options
        return SyncResult(success=len(self.records))


class _BrokenAiCache:
    def get(self, sync_name: str, identity: str, *, ttl_seconds: float | None) -> None:
        del sync_name, identity, ttl_seconds
        raise OSError("do not expose this cache failure")

    def put(self, sync_name: str, identity: str, entry: Any) -> None:
        del sync_name, identity, entry

    def put_many(self, sync_name: str, entries: dict[str, Any]) -> None:
        del sync_name, entries

    def prune(self, sync_name: str, identities: set[str]) -> None:
        del sync_name, identities

    def reset(self, sync_name: str) -> bool:
        del sync_name
        return False


class _PruneFailingAiCache:
    def get(self, sync_name: str, identity: str, *, ttl_seconds: float | None) -> None:
        del sync_name, identity, ttl_seconds
        return None

    def put(self, sync_name: str, identity: str, entry: Any) -> None:
        del sync_name, identity, entry

    def put_many(self, sync_name: str, entries: dict[str, Any]) -> None:
        del sync_name, entries

    def prune(self, sync_name: str, identities: set[str]) -> None:
        del sync_name, identities
        raise OSError("cache prune failed")

    def reset(self, sync_name: str) -> bool:
        del sync_name
        return False


class _PutManyFailingAiCache:
    def get(self, sync_name: str, identity: str, *, ttl_seconds: float | None) -> None:
        del sync_name, identity, ttl_seconds
        return None

    def put(self, sync_name: str, identity: str, entry: Any) -> None:
        del sync_name, identity, entry

    def put_many(self, sync_name: str, entries: dict[str, Any]) -> None:
        del sync_name, entries
        raise OSError("cache write failed")

    def prune(self, sync_name: str, identities: set[str]) -> None:
        del sync_name, identities

    def reset(self, sync_name: str) -> bool:
        del sync_name
        return False


class _MirrorDestination(_Destination):
    def __init__(self) -> None:
        super().__init__()
        self.finalize_calls = 0
        self.destination_rows = [{"id": 1}, {"id": 2}, {"id": 99}]
        self.deleted_rows: list[dict[str, Any]] = []

    def supported_modes(self) -> frozenset[str]:
        return frozenset({"mirror"})

    def finalize_sync(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del config, sync_options
        self.finalize_calls += 1
        observed_ids = {row["id"] for call in self.calls for row in call}
        self.deleted_rows = [row for row in self.destination_rows if row["id"] not in observed_ids]
        self.destination_rows = [row for row in self.destination_rows if row["id"] in observed_ids]
        return SyncResult()


class _SequenceAiClient(FakeAiClient):
    def __init__(self, outcomes: list[AiOutcome]) -> None:
        super().__init__()
        self._outcomes = iter(outcomes)

    def generate(self, request: AiRequest) -> AiOutcome:
        del request
        self.generated += 1
        return next(self._outcomes)


class _AuthFailingAiClient(FakeAiClient):
    def classify_error(self, error: BaseException, *, request_sent: bool) -> str:
        del error, request_sent
        return "fatal"

    def generate(self, request: AiRequest) -> AiOutcome:
        del request
        raise AiProviderError("unauthorized", request_sent=True, status_code=401)


class _BatchCapableFakeAiClient(FakeAiClient):
    def submit_batch(self, requests: list[tuple[str, AiRequest]]) -> AiBatchHandle:
        del requests
        return AiBatchHandle("batch-1")

    def retrieve_batch_status(self, batch_id: str) -> AiBatchStatus:
        return AiBatchStatus(batch_id, "ended")

    def stream_batch_results(
        self, batch_id: str, custom_ids: Collection[str], output_schema: dict[str, Any]
    ) -> Iterator[AiBatchResult]:
        del batch_id, custom_ids, output_schema
        return iter(())


def _sync(**ai: Any) -> SyncConfig:
    batch_size = ai.pop("batch_size", 10)
    destination: dict[str, Any] = {"type": "rest_api", "url": "https://example.invalid"}
    if ai.get("on_failure") == "deliver_without_ai":
        destination = {
            "type": "slack",
            "webhook_url": "https://example.invalid/webhook",
            "message_template": "{{ row.name }} {{ row.ai.label }} {{ row.ai_failed }}",
        }
    if ai.get("mode") == "batch":
        destination = {
            "type": "duckdb",
            "database": "target.duckdb",
            "table": "users",
            "mode": "merge",
            "upsert_key": ["id"],
        }
    return SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": destination,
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
    with pytest.raises(ValueError, match="format"):
        _sync(
            **_ai(
                output_schema={
                    "type": "object",
                    "properties": {"created": {"type": "string", "format": "date-time"}},
                }
            )
        )


@pytest.mark.parametrize(
    "deliver_if, output_schema, match",
    [
        (
            {"path": "label", "equals": "keep", "extra": True},
            {"type": "object", "properties": {"label": {"type": "string"}}, "required": ["label"]},
            "Extra inputs are not permitted",
        ),
        (
            {"path": "missing", "equals": "keep"},
            {"type": "object", "properties": {"label": {"type": "string"}}, "required": ["label"]},
            "declared and required",
        ),
        (
            {"path": "label", "equals": "keep"},
            {"type": "object", "properties": {"label": {"type": "string"}}},
            "declared and required",
        ),
    ],
)
def test_ai_deliver_if_is_strict_and_bound_to_required_output_property(
    deliver_if: dict[str, Any], output_schema: dict[str, Any], match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        _sync(**_ai(deliver_if=deliver_if, output_schema=output_schema))


def test_ai_deliver_if_rejects_non_json_equals() -> None:
    with pytest.raises(ValueError, match="exact JSON value"):
        _sync(
            **_ai(
                deliver_if={"path": "label", "equals": float("nan")},
                output_schema={
                    "type": "object",
                    "properties": {"label": {"type": "number"}},
                    "required": ["label"],
                },
            )
        )


def test_ai_deliver_if_rejects_a_blank_path() -> None:
    with pytest.raises(ValueError, match="deliver_if.path must not be blank"):
        _sync(
            **_ai(
                deliver_if={"path": "   ", "equals": "keep"},
                output_schema={
                    "type": "object",
                    "properties": {"label": {"type": "string"}},
                    "required": ["label"],
                },
            )
        )


def test_ai_deliver_if_cannot_be_combined_with_narrative() -> None:
    with pytest.raises(ValueError, match="cannot be combined with sync.ai.narrative"):
        _sync(
            **_ai(
                deliver_if={"path": "label", "equals": "keep"},
                output_schema={
                    "type": "object",
                    "properties": {"label": {"type": "string"}},
                    "required": ["label"],
                },
                narrative={
                    "prompt": "summarize {{ rows | tojson_safe }}",
                    "output_schema": {
                        "type": "object",
                        "properties": {"summary": {"type": "string"}},
                        "required": ["summary"],
                    },
                    "order_by": ["id"],
                    "key": "summary",
                },
            )
        )


@pytest.mark.parametrize(
    ("output", "equals", "should_deliver"),
    [
        (
            {"kind": "keep", "flags": ["a", {"enabled": True}]},
            {"kind": "keep", "flags": ["a", {"enabled": True}]},
            True,
        ),
        ([1, 2], [1, 3], False),
        (1, True, False),
    ],
)
def test_ai_deliver_if_uses_strict_recursive_json_matching(
    tmp_path: Path,
    output: Any,
    equals: Any,
    should_deliver: bool,
) -> None:
    """Nested JSON matches, list mismatches, and bool/int mismatches stay exact."""
    sync = _sync(
        **_ai(
            concurrency=1,
            prompt="classify {{ row.id }}",
            output_schema={
                "type": "object",
                "properties": {"decision": {}},
                "required": ["decision"],
            },
            deliver_if={"path": "decision", "equals": equals},
        )
    )
    destination = _Destination()
    result = run_sync(
        sync,
        _Source([{"id": 1}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"decision": output})),
        allow_ai_execution=True,
    )

    assert result.skipped_ai_filter == (0 if should_deliver else 1)
    assert result.success == (1 if should_deliver else 0)
    expected_calls = [[{"id": 1, "ai": {"decision": output}}]] if should_deliver else []
    assert destination.calls == expected_calls


def test_ai_config_requires_exactly_one_prompt_source() -> None:
    with pytest.raises(ValueError, match="exactly one of prompt or prompt_file"):
        _sync(**_ai(prompt=None, prompt_file=None))
    with pytest.raises(ValueError, match="exactly one of prompt or prompt_file"):
        _sync(**_ai(prompt_file="prompts/classify.md"))


def _prompt_file_project(tmp_path: Path, prompt_file: str) -> None:
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "enrich.yml").write_text(
        "\n".join(
            [
                "name: enrich",
                "model: SELECT 1",
                "destination:",
                "  type: rest_api",
                "  url: https://example.invalid",
                "sync:",
                "  ai:",
                "    model: claude-sonnet-test",
                f"    prompt_file: {json.dumps(prompt_file)}",
                "    output_schema: {type: object, properties: {label: {type: string}}}",
            ]
        )
        + "\n"
    )


@pytest.mark.parametrize("prompt_file", ["../prompt.md", "prompts/../../prompt.md"])
def test_ai_prompt_file_rejects_traversal_during_validation(
    tmp_path: Path, prompt_file: str
) -> None:
    _prompt_file_project(tmp_path, prompt_file)

    result = load_syncs_safe(tmp_path)

    assert "enrich" in result.errors
    assert "traversal" in result.errors["enrich"][0]


@pytest.mark.parametrize("prompt_file", ["missing.md", "empty.md"])
def test_ai_prompt_file_rejects_missing_and_empty_files(tmp_path: Path, prompt_file: str) -> None:
    _prompt_file_project(tmp_path, prompt_file)
    if prompt_file == "empty.md":
        (tmp_path / prompt_file).write_text("")

    result = load_syncs_safe(tmp_path)

    assert "enrich" in result.errors
    assert "prompt_file" in result.errors["enrich"][0]


@pytest.mark.skipif(not hasattr(os, "symlink"), reason="symlinks are unavailable")
def test_ai_prompt_file_rejects_symlinked_directory_component(tmp_path: Path) -> None:
    (tmp_path / "real").mkdir()
    (tmp_path / "real" / "prompt.md").write_text("Classify {{ row.name }}")
    (tmp_path / "link").symlink_to(tmp_path / "real", target_is_directory=True)
    _prompt_file_project(tmp_path, "link/prompt.md")

    result = load_syncs_safe(tmp_path)

    assert "enrich" in result.errors
    assert "symlink" in result.errors["enrich"][0]


def test_ai_prompt_file_renders_and_reports_content_free_metadata(tmp_path: Path) -> None:
    prompt = tmp_path / "prompts" / "classify.md"
    prompt.parent.mkdir()
    prompt.write_text("Classify {{ row.name }}")
    sync = _sync(
        **_ai(
            prompt=None,
            prompt_file="prompts/classify.md",
        )
    )
    client = FakeAiClient(estimated_tokens=3)

    result = run_sync(
        sync,
        _Source([{"name": "Ada"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        ai_client=client,
        ai_preview=True,
    )

    assert client.requests[0].prompt == "Classify Ada"
    assert result.ai_prompt_source == {
        "kind": "file",
        "path": "prompts/classify.md",
        "byte_size": len(prompt.read_bytes()),
        "sha256": hashlib.sha256(prompt.read_bytes()).hexdigest(),
    }
    assert "Classify {{ row.name }}" not in json.dumps(result.ai_prompt_source)


def test_ai_prompt_file_change_invalidates_skip_unchanged_cache(tmp_path: Path) -> None:
    prompt = tmp_path / "prompt.md"
    prompt.write_text("Classify {{ row.name }}")
    sync = _sync(
        **_ai(
            prompt=None,
            prompt_file="prompt.md",
            skip_unchanged=True,
            key="id",
        )
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "old"})),
        allow_ai_execution=True,
    )
    prompt.write_text("Reclassify {{ row.name }}")
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "new"}))

    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.ai_rows_skipped_unchanged == 0
    assert client.generated == 1


def test_ai_config_validates_cache_ttl() -> None:
    with pytest.raises(ValueError, match="sync.ai.cache_ttl"):
        _sync(**_ai(cache_ttl="not-a-duration"))


def test_ai_batch_config_accepts_bounded_settings_and_duration() -> None:
    sync = _sync(
        **_ai(
            mode="batch",
            batch={"max_requests": 10_000, "poll_interval": "1 minute"},
        )
    )
    config = sync.sync.ai
    assert config is not None
    assert config.batch is not None
    assert config.batch.max_requests == 10_000
    assert parse_duration(config.batch.poll_interval) == timedelta(minutes=1)
    default_config = _sync(**_ai(mode="batch")).sync.ai
    assert default_config is not None and default_config.batch is not None
    assert default_config.batch.max_requests == 1000
    assert default_config.batch.poll_interval == "60s"

    with pytest.raises(ValueError, match="max_requests"):
        _sync(**_ai(mode="batch", batch={"max_requests": 100_001}))
    with pytest.raises(ValueError, match="poll_interval"):
        _sync(**_ai(mode="batch", batch={"poll_interval": "0s"}))


def test_ai_batch_config_is_anthropic_only_and_batch_fields_are_scoped() -> None:
    with pytest.raises(ValueError, match="batch.*provider: anthropic"):
        _sync(**_ai(provider="gemini", mode="batch"))
    with pytest.raises(ValueError, match="valid only.*mode.*batch"):
        _sync(**_ai(batch={"max_requests": 10}))


def test_batch_capability_is_additive_to_the_ai_client_protocol() -> None:
    assert isinstance(_BatchCapableFakeAiClient(), BatchCapableAiClient)
    assert not isinstance(FakeAiClient(), BatchCapableAiClient)


def test_ai_config_requires_identity_for_skip_unchanged() -> None:
    with pytest.raises(ValueError, match="reserved 'ai' key"):
        _sync(**_ai(key="ai"))
    with pytest.raises(ValueError, match="skip_unchanged requires a stable row identity"):
        _sync(**_ai(skip_unchanged=True))


@pytest.mark.parametrize("mode", ["batch"])
def test_deliver_without_ai_is_realtime_only(mode: str) -> None:
    with pytest.raises(ValueError, match="deliver_without_ai.*realtime"):
        _sync(**_ai(mode=mode, on_failure="deliver_without_ai"))


def test_deliver_without_ai_is_rejected_for_narrative() -> None:
    with pytest.raises(ValueError, match="deliver_without_ai.*narrative"):
        SyncConfig.model_validate(
            {
                "name": "narrative",
                "model": "SELECT 1",
                "destination": {
                    "type": "slack",
                    "webhook_url": "https://example.invalid/webhook",
                    "message_template": "{{ row.name }}",
                },
                "sync": {
                    "ai": {
                        **_ai(on_failure="deliver_without_ai"),
                        "narrative": {
                            "input": "prepared_rows",
                            "prompt": "Summarize {{ rows | tojson_safe }}",
                            "output_schema": {"type": "object"},
                            "order_by": ["id"],
                            "key": "summary",
                        },
                    }
                },
            }
        )


def test_deliver_without_ai_is_rejected_for_claude_code() -> None:
    with pytest.raises(ValueError, match="deliver_without_ai.*claude_code"):
        _sync(
            **_ai(
                provider="claude_code",
                on_failure="deliver_without_ai",
                enabled=True,
                acknowledge_experimental=True,
                binary="claude",
            )
        )


@pytest.mark.parametrize(
    "destination_type", ["rest_api", "sendgrid", "salesforce_bulk", "staged_upload"]
)
def test_deliver_without_ai_requires_template_only_destination(destination_type: str) -> None:
    destination: dict[str, Any] = {"type": destination_type, "url": "https://example.invalid"}
    if destination_type == "sendgrid":
        destination = {
            "type": destination_type,
            "from_email": "sender@example.com",
            "subject_template": "Subject",
            "body_template": "Body",
        }
    if destination_type == "salesforce_bulk":
        destination = {
            "type": destination_type,
            "instance_url_env": "SF_INSTANCE_URL",
            "object_name": "Contact",
            "client_id_env": "SF_CLIENT_ID",
            "client_secret_env": "SF_CLIENT_SECRET",
            "username_env": "SF_USERNAME",
            "password_env": "SF_PASSWORD",
        }
    if destination_type == "staged_upload":
        destination = {
            "type": destination_type,
            "stage": {"url": "https://example.invalid/stage"},
            "trigger": {"url": "https://example.invalid/trigger"},
        }
    with pytest.raises(ValueError, match="deliver_without_ai.*destination type"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": destination,
                "sync": {"ai": _ai(on_failure="deliver_without_ai")},
            }
        )


@pytest.mark.parametrize("destination_type", ["slack", "discord", "teams"])
def test_deliver_without_ai_requires_explicit_message_template(destination_type: str) -> None:
    with pytest.raises(ValueError, match="requires an explicit.*message_template"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {"type": destination_type},
                "sync": {"ai": _ai(on_failure="deliver_without_ai")},
            }
        )


@pytest.mark.parametrize(
    "destination",
    [
        SlackDestinationConfig(
            type="slack",
            webhook_url="https://example.invalid/webhook",
            message_template="{{ row.name }} {{ row.ai.label }} {{ row.ai_failed }}",
        ),
        DiscordDestinationConfig(
            type="discord",
            webhook_url="https://example.invalid/webhook",
            message_template="{{ row.name }} {{ row.ai.label }} {{ row.ai_failed }}",
        ),
        TeamsDestinationConfig(
            type="teams",
            webhook_url="https://example.invalid/webhook",
            message_template="{{ row.name }} {{ row.ai.label }} {{ row.ai_failed }}",
        ),
        EmailSmtpDestinationConfig(
            type="email_smtp",
            host="smtp.example.invalid",
            sender="sender@example.invalid",
            recipients=["recipient@example.invalid"],
            subject_template="{{ row.name }}",
            body_template="{{ row.ai.label }} {{ row.ai_failed }}",
            username="user",
            password="password",
        ),
        TwilioDestinationConfig(
            type="twilio",
            account_sid="sid",
            auth_token="token",
            from_number="+15555550100",
            to_template="{{ row.phone }}",
            message_template="{{ row.ai.label }} {{ row.ai_failed }}",
        ),
    ],
)
def test_deliver_without_ai_allows_template_only_message_destinations(
    destination: DestinationConfig,
) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": destination,
            "sync": {"ai": _ai(on_failure="deliver_without_ai")},
        }
    )
    assert sync.destination.type == destination.type


def test_deliver_without_ai_rejects_deliver_if() -> None:
    with pytest.raises(ValueError, match="deliver_if.*deliver_without_ai"):
        _sync(
            **_ai(
                on_failure="deliver_without_ai",
                deliver_if={"path": "label", "equals": "keep"},
            )
        )


def test_deliver_without_ai_rejects_output_columns() -> None:
    with pytest.raises(ValueError, match="output_columns.*deliver_without_ai"):
        _sync(
            **_ai(
                on_failure="deliver_without_ai",
                output_columns={"label": "ai_label"},
            )
        )


def test_ai_output_columns_are_schema_bound_and_default_ai_is_preserved() -> None:
    sync = _sync(**_ai(prompt="classify {{ row.name }}", output_columns={"label": "ai_label"}))
    assert sync.sync.ai is not None
    assert sync.sync.ai.include_ai is True

    with pytest.raises(ValueError, match="only output_schema.properties"):
        _sync(**_ai(output_columns={"missing": "ai_label"}))


@pytest.mark.parametrize(
    "property_schema",
    [
        {"anyOf": [{"type": "string"}, {"type": "integer"}]},
        {"oneOf": [{"type": "string"}, {"type": "null"}, {"type": "integer"}]},
        {"$ref": "#/$defs/label"},
        {"enum": ["safe", 1]},
        {"enum": [None]},
        {"const": None},
        {},
    ],
)
def test_ai_output_columns_reject_ambiguous_types_before_provider_call(
    property_schema: dict[str, Any],
) -> None:
    schema: dict[str, Any] = {
        "type": "object",
        "properties": {"label": property_schema},
    }
    if "$ref" in property_schema:
        schema["$defs"] = {"label": {"type": "string"}}

    with pytest.raises(ValueError, match="one determinable JSON type.*mixed unions"):
        _sync(**_ai(output_schema=schema, output_columns={"label": "ai_label"}))


@pytest.mark.parametrize(
    ("output_columns", "message"),
    [
        ({" ": "ai_label"}, "property names"),
        ({"label": " "}, "destination columns"),
    ],
)
def test_ai_output_columns_reject_blank_property_and_destination_names(
    output_columns: dict[str, str], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _sync(**_ai(output_columns=output_columns))


@pytest.mark.parametrize(
    "overrides",
    [
        {"output_columns": {"label": "name"}},
        {"output_columns": {"label": "mapped_name"}},
        {"output_columns": {"label": "ai"}},
        {"output_columns": {"label": "ai.label"}},
        {"output_columns": {"label": "same", "other": "same"}},
        {"output_columns": {"label": "Straße", "other": "STRASSE"}},
    ],
)
def test_ai_output_columns_reject_destination_collisions(overrides: dict[str, Any]) -> None:
    output_schema = {
        "type": "object",
        "properties": {"label": {"type": "string"}, "other": {"type": "string"}},
    }
    with pytest.raises(ValueError, match="output_columns"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "columns": [{"name": "name", "type": "string"}],
                "destination": {"type": "rest_api", "url": "https://example.invalid"},
                "sync": {
                    "field_mappings": {"source_name": "mapped_name"},
                    "ai": _ai(output_schema=output_schema, **overrides),
                },
            }
        )


def test_ai_output_columns_reject_sync_ai_key_collision_without_columns() -> None:
    with pytest.raises(ValueError, match="ID"):
        _sync(**_ai(key="id", output_columns={"label": "ID"}))


def test_ai_output_column_collision_is_rejected_before_token_counting_without_columns(
    tmp_path: Path,
) -> None:
    class _CountingAiClient(FakeAiClient):
        estimate_calls = 0

        def estimate_tokens(self, request: Any) -> int:
            self.estimate_calls += 1
            return super().estimate_tokens(request)

    client = _CountingAiClient(estimated_tokens=1)
    with pytest.raises(
        ValueError,
        match=r"^sync\.ai\.output_columns cannot overwrite existing column 'ai_label'.$",
    ):
        run_sync(
            _sync(**_ai(output_columns={"label": "ai_label"})),
            _Source([{"name": "Ada", "AI_LABEL": "existing"}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
        )

    assert client.estimate_calls == 0
    assert client.generated == 0


def test_apply_ai_output_rejects_case_insensitive_existing_mapped_column() -> None:
    sync = _sync(**_ai(output_columns={"label": "ai_label"}))
    assert sync.sync.ai is not None
    with pytest.raises(
        ValueError,
        match=r"^sync\.ai\.output_columns cannot overwrite existing column 'ai_label'.$",
    ):
        apply_ai_output({"AI_LABEL": "existing"}, {"label": "new"}, sync.sync.ai)


def test_ai_output_columns_reach_destination_and_skip_unchanged_cache(tmp_path: Path) -> None:
    sync = _sync(
        **_ai(
            skip_unchanged=True,
            key="id",
            prompt="classify {{ row.name }}",
            output_columns={"label": "ai_label"},
            include_ai=False,
        )
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    first_destination = _Destination()
    first = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        first_destination,
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )
    second_destination = _Destination()
    second_client = FakeAiClient(outcome=AiOutcome("refusal"))
    second = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        second_destination,
        profile,
        tmp_path,
        ai_client=second_client,
        allow_ai_execution=True,
    )

    expected = [{"id": 1, "name": "Ada", "ai_label": "safe"}]
    assert first.success == second.success == 1
    assert first_destination.calls == [expected]
    assert second_destination.calls == [expected]
    assert second.ai_rows_skipped_unchanged == 1
    assert second_client.generated == 0


def test_ai_output_columns_are_retained_in_destination_dlq(tmp_path: Path) -> None:
    from unittest.mock import MagicMock

    from drt.destinations.row_errors import RowError

    class _RowErrorDestination(_Destination):
        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            del config, sync_options
            self.calls.append(records)
            return SyncResult(
                failed=1,
                row_errors=[
                    RowError(
                        batch_index=0,
                        record_preview="row",
                        http_status=400,
                        error_message="rejected",
                    )
                ],
            )

    sync = _sync(**_ai(prompt="classify {{ row.name }}", output_columns={"label": "ai_label"}))
    observer = MagicMock()
    run_sync(
        sync,
        _Source([{"name": "Ada"}]),
        _RowErrorDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        observer=observer,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )

    dead_letter = observer.on_records_failed.call_args.args[1][0]
    assert dead_letter.record == {"name": "Ada", "ai_label": "safe"}


@pytest.mark.parametrize(
    ("property_schema", "output", "expected_type"),
    [
        ({"type": "string"}, "safe", "string"),
        ({"type": "integer"}, 1, "integer"),
        ({"type": "number"}, 1.5, "number"),
        ({"type": "boolean"}, True, "boolean"),
        ({"type": "array", "items": {"type": "string"}}, ["safe"], "json"),
        ({"type": "object", "properties": {"nested": {"type": "integer"}}}, {"nested": 1}, "json"),
        ({"type": ["string", "null"]}, "safe", "string"),
        ({"anyOf": [{"type": "string"}, {"type": "null"}]}, "safe", "string"),
        ({"oneOf": [{"type": "integer"}, {"type": "null"}]}, 1, "integer"),
        ({"enum": ["safe", "risky"]}, "safe", "string"),
        ({"enum": ["safe", None]}, "safe", "string"),
        ({"const": "safe"}, "safe", "string"),
    ],
)
def test_ai_output_columns_reach_managed_table_preparation(
    tmp_path: Path,
    property_schema: dict[str, Any],
    output: Any,
    expected_type: str,
) -> None:
    from drt.destinations.base import TablePreparation

    class _ManagedDestination(_Destination):
        def __init__(self) -> None:
            super().__init__()
            self.prepared: list[dict[str, Any]] = []
            self.source_types: dict[str, str] = {}

        def prepare_table(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
            *,
            dry_run: bool,
        ) -> TablePreparation:
            del config, dry_run
            self.prepared.extend(records)
            self.source_types = dict(sync_options._source_column_types)
            return TablePreparation(records)

        def reset_write_state(self, config: DestinationConfig, sync_options: SyncOptions) -> None:
            del config, sync_options

    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "postgres",
                "host": "localhost",
                "dbname": "db",
                "table": "users",
                "upsert_key": ["id"],
                "manage_table": True,
            },
            "sync": {
                "ai": _ai(
                    prompt="classify {{ row.name }}",
                    output_schema={"type": "object", "properties": {"label": property_schema}},
                    output_columns={"label": "ai_label"},
                )
            },
        }
    )
    destination = _ManagedDestination()
    run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": output})),
        allow_ai_execution=True,
    )

    assert destination.prepared == [
        {"id": 1, "name": "Ada", "ai": {"label": output}, "ai_label": output}
    ]
    assert destination.source_types["ai_label"] == expected_type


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


def test_ai_default_mode_allows_source_ai_failed_column(tmp_path: Path) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "columns": [{"name": "ai_failed", "type": "string"}],
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {"ai": _ai(prompt="classify {{ row.name }}")},
        }
    )
    destination = _Destination()

    result = run_sync(
        sync,
        _Source([{"name": "Ada", "ai_failed": "source-value"}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=_SequenceAiClient([AiOutcome("success", output={"label": "ok"})]),
        allow_ai_execution=True,
    )

    assert result.success == 1
    assert destination.calls == [
        [{"name": "Ada", "ai_failed": "source-value", "ai": {"label": "ok"}}]
    ]


def test_deliver_without_ai_reserves_source_ai_failed_column() -> None:
    with pytest.raises(ValueError, match="reserved 'ai' key"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "columns": [{"name": "ai_failed", "type": "string"}],
                "destination": {
                    "type": "slack",
                    "webhook_url": "https://example.invalid/webhook",
                    "message_template": "{{ row.name }}",
                },
                "sync": {"ai": _ai(on_failure="deliver_without_ai")},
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


def test_engine_rejects_deliver_without_ai_for_runtime_staged_destination(
    tmp_path: Path,
) -> None:
    sync = _sync(**_ai(on_failure="deliver_without_ai"))
    source = _Source([{"name": "Ada"}])
    destination = _StagedDestination()
    client = FakeAiClient(estimated_tokens=1)

    with pytest.raises(ValueError, match="deliver_without_ai.*staged"):
        run_sync(
            sync,
            source,
            destination,
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
        )

    assert source.extract_calls == 0
    assert destination.records == []
    assert client.generated == 0


@pytest.mark.parametrize("dry_run", [False, True])
def test_ai_missing_mask_field_fails_before_model_call_and_does_not_leak_values(
    tmp_path: Path, dry_run: bool
) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "mask": {"emali": "redact"},
                "ai": _ai(prompt="classify {{ row.email }}"),
            },
        }
    )
    client = FakeAiClient(estimated_tokens=1)

    with pytest.raises(ValueError, match="emali") as exc_info:
        run_sync(
            sync,
            _Source([{"id": 1, "email": "alice@example.com"}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=dry_run,
            ai_client=client,
            allow_ai_execution=not dry_run,
        )

    assert "alice@example.com" not in str(exc_info.value)
    assert client.generated == 0
    assert client.requests == []


def test_ai_mask_field_present_with_null_value_is_valid(tmp_path: Path) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "mask": {"email": "redact"},
                "ai": _ai(prompt="classify {{ row.email }}"),
            },
        }
    )
    client = FakeAiClient(estimated_tokens=1)

    result = run_sync(
        sync,
        _Source([{"id": 1, "email": None}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        ai_client=client,
    )

    assert result.ai_rows == 1
    assert client.generated == 0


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


def test_ai_dry_run_output_documents_second_extraction_and_execution_guards(
    capsys: pytest.CaptureFixture[str],
) -> None:
    print_dry_run_summary(
        _sync(**_ai()),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        rows=1,
        ai_rows=1,
        ai_input_tokens_estimate=1,
    )

    output = capsys.readouterr().out
    assert "second source extraction" in output
    assert "guards are enforced again at execution" in output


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
    source = _Source([{"name": "a", "email": "a"}, {"name": "b", "email": "b"}])
    with pytest.raises(ValueError, match="max_rows guard"):
        run_sync(
            sync,
            source,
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
    assert source.extract_calls == 1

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


def _skip_destination_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    """These tests use a REST stand-in; the read-back probe has its own tests."""
    monkeypatch.setattr("drt.engine.sync._probe_plan_destination", lambda *_: None)


def test_ai_plan_generation_uses_fake_provider_and_captures_row_ai(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _skip_destination_probe(monkeypatch)
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    sync = _sync(**_ai(batch_size=1))
    sync.sync._capture_plan_payload = True
    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        compute_diff=True,
        ai_client=client,
        allow_ai_execution=True,
        ai_entry_point="plan",
        generate_ai=True,
    )

    assert client.generated == 1
    assert result.diff is not None
    assert getattr(result, "_plan_payload_records") == [
        {"id": 1, "name": "Ada", "email": "ada@example.com", "ai": {"label": "safe"}}
    ]


def test_ai_plan_rejects_mapped_fill_empty_before_provider_call_with_duckdb(
    tmp_path: Path,
) -> None:
    duckdb = pytest.importorskip("duckdb")
    from drt.destinations.duckdb import DuckDBDestination

    database = tmp_path / "review-policy.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR, ai_label VARCHAR)"
        )

    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": str(database),
                "table": "users",
                "mode": "merge",
                "upsert_key": ["id"],
            },
            "sync": {
                "write_policy_overrides": {"ai_label": "fill_empty"},
                "ai": _ai(output_columns={"label": "ai_label"}, include_ai=False),
            },
        }
    )
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    sync.sync._capture_plan_payload = True

    with pytest.raises(ValueError, match="ai_label"):
        run_sync(
            sync,
            _Source([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            DuckDBDestination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            compute_diff=True,
            ai_client=client,
            allow_ai_execution=True,
            ai_entry_point="plan",
            generate_ai=True,
        )

    assert client.generated == 0


def test_ai_plan_rejects_missing_mapped_duckdb_column_before_provider_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    duckdb = pytest.importorskip("duckdb")
    from drt.destinations.duckdb import DuckDBDestination
    from drt.engine import diff as diff_module

    database = tmp_path / "missing-output-column.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")

    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": str(database),
                "table": "users",
                "mode": "merge",
                "upsert_key": ["id"],
            },
            "sync": {"ai": _ai(output_columns={"label": "ai_label"}, include_ai=False)},
        }
    )
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    sync.sync._capture_plan_payload = True
    probed: list[dict[str, Any]] = []
    real_compute_diff = diff_module.compute_diff

    def capture_probe(records: list[dict[str, Any]], *args: Any, **kwargs: Any) -> Any:
        probed.extend(dict(record) for record in records)
        return real_compute_diff(records, *args, **kwargs)

    monkeypatch.setattr(diff_module, "compute_diff", capture_probe)

    with pytest.raises(ValueError, match="No model call was made"):
        run_sync(
            sync,
            _Source([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            DuckDBDestination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            compute_diff=True,
            ai_client=client,
            allow_ai_execution=True,
            ai_entry_point="plan",
            generate_ai=True,
        )

    assert client.generated == 0
    assert probed == [{"id": 1, "name": "Ada", "email": "ada@example.com", "ai_label": None}]


def test_ai_plan_review_and_payload_capture_mapped_output_columns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine.diff import DiffResult
    from drt.engine.plan import build_plan, render_text

    _skip_destination_probe(monkeypatch)
    sync = _sync(**_ai(output_columns={"label": "ai_label"}, include_ai=False, batch_size=1))
    sync.sync._capture_plan_payload = True
    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        compute_diff=True,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
        ai_entry_point="plan",
        generate_ai=True,
    )

    rows = getattr(result, "_plan_payload_records")
    assert rows == [{"id": 1, "name": "Ada", "email": "ada@example.com", "ai_label": "safe"}]
    plan = build_plan(
        DiffResult(added=rows, total_source_rows=1, total_destination_rows=0),
        sync_name=sync.name,
        sync_mode=sync.sync.mode,
        match_policy=sync.sync.match_policy,
        destination="rest_api",
        config_fingerprint="sha256:cfg",
        environment_fingerprint="sha256:env",
        plan_key=b"test-key",
        drt_version="test",
        key_columns=["id"],
        ai_realtime={"status": "generated"},
        ai_review_rows=rows,
        ai_output_columns=sync.sync.ai.output_columns,
    )
    assert "ai_label" in render_text(plan)
    assert "safe" in render_text(plan)


def test_ai_plan_generation_guards_before_first_model_call(tmp_path: Path) -> None:
    client = FakeAiClient(estimated_tokens=1)
    sync = _sync(**_ai(batch_size=1, max_rows=1))
    sync.sync._capture_plan_payload = True
    with pytest.raises(ValueError, match="max_rows guard"):
        run_sync(
            sync,
            _Source(
                [
                    {"id": 1, "name": "Ada", "email": "ada@example.com"},
                    {"id": 2, "name": "Bob", "email": "bob@example.com"},
                ]
            ),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            compute_diff=True,
            ai_client=client,
            allow_ai_execution=True,
            ai_entry_point="plan",
            generate_ai=True,
        )
    assert client.generated == 0


def test_ai_plan_generation_refuses_invalid_output_without_partial_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _skip_destination_probe(monkeypatch)
    client = FakeAiClient(outcome=AiOutcome("invalid_output"))
    sync = _sync(**_ai())
    sync.sync._capture_plan_payload = True
    with pytest.raises(ValueError, match="no partial AI output"):
        run_sync(
            sync,
            _Source([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            compute_diff=True,
            ai_client=client,
            allow_ai_execution=True,
            ai_entry_point="plan",
            generate_ai=True,
        )
    assert client.generated == 1


@pytest.mark.parametrize(
    ("overrides", "capture_plan_payload"),
    [
        ({"ai_entry_point": "run", "allow_ai_execution": True}, True),
        ({"dry_run": False}, True),
        ({"compute_diff": False}, True),
        ({}, False),
    ],
    ids=["wrong-entry-point", "not-dry-run", "no-diff", "no-payload-capture"],
)
def test_ai_plan_generation_requires_all_planner_invariants_before_any_work(
    tmp_path: Path,
    overrides: dict[str, object],
    capture_plan_payload: bool,
) -> None:
    source = _Source([{"id": 1, "name": "Ada"}])
    destination = _Destination()
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    sync = _sync(**_ai(batch_size=1))
    sync.sync._capture_plan_payload = capture_plan_payload
    run_kwargs: dict[str, Any] = {
        "dry_run": True,
        "compute_diff": True,
        "ai_client": client,
        "allow_ai_execution": True,
        "ai_entry_point": "plan",
        "generate_ai": True,
    }
    run_kwargs.update(overrides)

    with pytest.raises(ValueError, match="generate_ai requires"):
        run_sync(
            sync,
            source,
            destination,
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            **run_kwargs,
        )

    assert source.extract_calls == 0
    assert client.generated == 0
    assert destination.calls == []


def test_ai_plan_generation_reuses_skip_unchanged_cache_without_model_spend(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _skip_destination_probe(monkeypatch)
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"))
    sync.sync._capture_plan_payload = True
    first = FakeAiClient(outcome=AiOutcome("success", output={"label": "cached"}))
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=first,
        allow_ai_execution=True,
    )

    planner = FakeAiClient(outcome=AiOutcome("refusal"))
    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        dry_run=True,
        compute_diff=True,
        ai_client=planner,
        allow_ai_execution=True,
        ai_entry_point="plan",
        generate_ai=True,
    )

    assert planner.generated == 0
    assert result.ai_rows_skipped_unchanged == 1
    assert getattr(result, "_plan_payload_records")[0]["ai"] == {"label": "cached"}


def test_ai_skip_unchanged_max_rows_guard_is_checked_for_uncached_rows(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", max_rows=1, prompt="{{ row.id }}"))
    with pytest.raises(ValueError, match="max_rows guard"):
        run_sync(
            sync,
            _Source([{"id": 1}, {"id": 2}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            ai_client=FakeAiClient(estimated_tokens=1),
            ai_preview=True,
        )


def test_ai_skip_unchanged_rejects_state_backend_without_atomic_sidecar() -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id"))
    with pytest.raises(ValueError, match="Use local, gcs, or s3 state"):
        run_sync(
            sync,
            _Source([{"id": 1}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            Path("."),
            state_manager=object(),
            ai_client=FakeAiClient(),
            allow_ai_execution=True,
        )


def test_ai_skip_unchanged_rejects_fake_cache_without_atomic_sidecar() -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id"))
    with pytest.raises(ValueError, match="atomic AI sidecar writes"):
        run_sync(
            sync,
            _Source([{"id": 1}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            Path("."),
            ai_cache=object(),
            ai_client=FakeAiClient(),
            allow_ai_execution=True,
        )


def test_ai_result_accumulates_skip_unchanged_counter() -> None:
    from drt.engine.sync import _accumulate_result

    total = SyncResult()
    _accumulate_result(total, SyncResult(ai_rows_skipped_unchanged=3))
    assert total.ai_rows_skipped_unchanged == 3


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


def test_realtime_run_masks_then_merges_ai_output_before_destination_write(
    tmp_path: Path,
) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "batch_size": 2,
                "mask": {"email": "redact"},
                "ai": _ai(prompt="{{ row.email }}", concurrency=2),
            },
        }
    )
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    source = _Source([{"name": "Ada", "email": "ada@example.com"}])
    destination = _Destination()
    result = run_sync(
        sync,
        source,
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.success == 1
    assert source.extract_calls == 2
    assert destination.calls == [[{"name": "Ada", "email": "[REDACTED]", "ai": {"label": "safe"}}]]
    assert client.generated == 1


def test_realtime_ai_metadata_records_response_and_static_template_provenance(
    tmp_path: Path,
) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "metadata_columns": {
                    "ai_provider": "_ai_provider",
                    "ai_model": "_ai_model",
                    "ai_template_hash": "_ai_template_hash",
                    "ai_generated_at": "_ai_generated_at",
                },
                "ai": _ai(prompt="classify {{ row.name }}", key="id"),
            },
        }
    )
    destination = _Destination()
    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}, {"id": 2, "name": "Bob"}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=FakeAiClient(
            outcome=AiOutcome("success", output={"label": "safe"}, response_model="served-model")
        ),
        allow_ai_execution=True,
    )

    assert result.success == 2
    rows = destination.calls[0]
    assert all(row["_ai_provider"] == "anthropic" for row in rows)
    assert all(row["_ai_model"] == "served-model" for row in rows)
    assert len({row["_ai_template_hash"] for row in rows}) == 1
    assert all(isinstance(row["_ai_template_hash"], str) for row in rows)
    assert len(rows[0]["_ai_template_hash"]) == 64
    assert all(isinstance(row["_ai_generated_at"], str) for row in rows)
    assert all(row["_ai_generated_at"] != row.get("synced_at") for row in rows)


def test_deliver_without_ai_rows_have_no_ai_provenance(tmp_path: Path) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "slack",
                "webhook_url": "https://example.invalid/webhook",
                "message_template": "{{ row.name }} {{ row.ai_failed }}",
            },
            "sync": {
                "metadata_columns": {
                    "ai_provider": "_ai_provider",
                    "ai_model": "_ai_model",
                    "ai_template_hash": "_ai_template_hash",
                    "ai_generated_at": "_ai_generated_at",
                },
                "ai": _ai(
                    prompt="classify {{ row.name }}",
                    on_failure="deliver_without_ai",
                ),
            },
        }
    )
    destination = _Destination()
    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("refusal")),
        allow_ai_execution=True,
    )

    assert result.success == 1
    row = destination.calls[0][0]
    assert row["ai_failed"] is True
    assert row["_ai_provider"] is None
    assert row["_ai_model"] is None
    assert row["_ai_template_hash"] is None
    assert row["_ai_generated_at"] is None


def test_deliver_if_and_output_columns_preserve_success_provenance(tmp_path: Path) -> None:
    sync = _sync(
        **_ai(
            concurrency=1,
            prompt="classify {{ row.id }}",
            output_schema={
                "type": "object",
                "properties": {"label": {"type": "string"}},
                "required": ["label"],
            },
            output_columns={"label": "ai_label"},
            include_ai=False,
            deliver_if={"path": "label", "equals": "keep"},
        )
    )
    sync.sync.metadata_columns = MetadataColumnsConfig(
        ai_provider="_ai_provider",
        ai_model="_ai_model",
        ai_template_hash="_ai_template_hash",
        ai_generated_at="_ai_generated_at",
    )
    destination = _Destination()
    result = run_sync(
        sync,
        _Source([{"id": 1}, {"id": 2}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=_SequenceAiClient(
            [
                AiOutcome("success", output={"label": "drop"}, response_model="drop-model"),
                AiOutcome("success", output={"label": "keep"}, response_model="keep-model"),
            ]
        ),
        allow_ai_execution=True,
    )

    assert result.success == 1
    assert result.skipped_ai_filter == 1
    row = destination.calls[0][0]
    assert row["ai_label"] == "keep"
    assert "ai" not in row
    assert row["_ai_provider"] == "anthropic"
    assert row["_ai_model"] == "keep-model"
    assert isinstance(row["_ai_template_hash"], str)
    assert isinstance(row["_ai_generated_at"], str)


def test_skip_unchanged_keeps_original_ai_metadata(tmp_path: Path) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "metadata_columns": {
                    "ai_provider": "_ai_provider",
                    "ai_model": "_ai_model",
                    "ai_template_hash": "_ai_template_hash",
                    "ai_generated_at": "_ai_generated_at",
                },
                "ai": _ai(
                    prompt="classify {{ row.name }}",
                    key="id",
                    skip_unchanged=True,
                    output_columns={"label": "_ai_label"},
                    include_ai=False,
                ),
            },
        }
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    first_destination = _Destination()
    run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        first_destination,
        profile,
        tmp_path,
        ai_client=FakeAiClient(
            outcome=AiOutcome("success", output={"label": "safe"}, response_model="first-model")
        ),
        allow_ai_execution=True,
    )
    first = first_destination.calls[0][0]

    second_destination = _Destination()
    second = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        second_destination,
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "wrong"})),
        allow_ai_execution=True,
    )

    assert second.ai_rows_skipped_unchanged == 1
    assert second_destination.calls[0][0]["_ai_label"] == "safe"
    assert second_destination.calls[0][0]["_ai_provider"] == first["_ai_provider"]
    assert second_destination.calls[0][0]["_ai_model"] == first["_ai_model"] == "first-model"
    assert second_destination.calls[0][0]["_ai_template_hash"] == first["_ai_template_hash"]
    assert second_destination.calls[0][0]["_ai_generated_at"] == first["_ai_generated_at"]


def test_ai_skip_unchanged_reuses_cached_row_output_without_model_spend(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"))
    first_client = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    first_destination = _Destination()
    first = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        first_destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=first_client,
        allow_ai_execution=True,
    )

    second_client = FakeAiClient(outcome=AiOutcome("refusal"))
    second_destination = _Destination()
    second = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        second_destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=second_client,
        allow_ai_execution=True,
    )

    assert first.success == second.success == 1
    assert first_client.generated == 1
    assert second_client.generated == 0
    assert second.ai_rows_skipped_unchanged == 1
    assert second_destination.calls == [[{"id": 1, "name": "Ada", "ai": {"label": "safe"}}]]


def test_ai_deliver_if_filters_after_validation_and_before_destination(tmp_path: Path) -> None:
    sync = _sync(
        **_ai(
            concurrency=1,
            prompt="classify {{ row.id }}",
            output_schema={
                "type": "object",
                "properties": {"label": {"type": "string"}},
                "required": ["label"],
            },
            deliver_if={"path": "label", "equals": "keep"},
        )
    )
    destination = _Destination()
    client = _SequenceAiClient(
        [
            AiOutcome("success", output={"label": "drop"}),
            AiOutcome("success", output={"label": "keep"}),
        ]
    )

    result = run_sync(
        sync,
        _Source([{"id": 1}, {"id": 2}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert (result.success, result.failed, result.skipped, result.skipped_ai_filter) == (1, 0, 1, 1)
    assert destination.calls == [[{"id": 2, "ai": {"label": "keep"}}]]


def test_ai_deliver_if_uses_output_column_when_ai_object_is_omitted(tmp_path: Path) -> None:
    sync = _sync(
        **_ai(
            concurrency=1,
            prompt="classify {{ row.id }}",
            output_schema={
                "type": "object",
                "properties": {"label": {"type": "string"}},
                "required": ["label"],
            },
            output_columns={"label": "ai_label"},
            include_ai=False,
            deliver_if={"path": "label", "equals": "keep"},
        )
    )
    destination = _Destination()
    client = _SequenceAiClient(
        [
            AiOutcome("success", output={"label": "drop"}),
            AiOutcome("success", output={"label": "keep"}),
        ]
    )

    result = run_sync(
        sync,
        _Source([{"id": 1}, {"id": 2}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert (result.success, result.failed, result.skipped, result.skipped_ai_filter) == (1, 0, 1, 1)
    assert destination.calls == [[{"id": 2, "ai_label": "keep"}]]


def test_ai_deliver_if_filters_cache_hits_and_condition_is_not_in_fingerprint(
    tmp_path: Path,
) -> None:
    common = _ai(
        skip_unchanged=True,
        key="id",
        prompt="classify {{ row.id }}",
        output_schema={
            "type": "object",
            "properties": {"label": {"type": "string"}},
            "required": ["label"],
        },
        deliver_if={"path": "label", "equals": "keep"},
    )
    first = _sync(**common)
    first_destination = _Destination()
    first_client = FakeAiClient(outcome=AiOutcome("success", output={"label": "drop"}))
    first_result = run_sync(
        first,
        _Source([{"id": 1}]),
        first_destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=first_client,
        allow_ai_execution=True,
    )

    second_config = dict(common)
    second_config["deliver_if"] = {"path": "label", "equals": "drop"}
    second = _sync(**second_config)
    second_destination = _Destination()
    second_client = FakeAiClient(outcome=AiOutcome("refusal"))
    second_result = run_sync(
        second,
        _Source([{"id": 1}]),
        second_destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=second_client,
        allow_ai_execution=True,
    )

    assert first_result.skipped_ai_filter == 1
    assert first_destination.calls == []
    assert second_result.success == 1
    assert second_result.skipped_ai_filter == 0
    assert second_result.ai_rows_skipped_unchanged == 1
    assert second_client.generated == 0
    assert second_destination.calls == [[{"id": 1, "ai": {"label": "drop"}}]]


def test_ai_deliver_if_writes_no_cache_when_skip_unchanged_is_off(tmp_path: Path) -> None:
    common = _ai(
        key="id",
        prompt="classify {{ row.id }}",
        output_schema={
            "type": "object",
            "properties": {"label": {"type": "string"}},
            "required": ["label"],
        },
        deliver_if={"path": "label", "equals": "keep"},
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        _sync(**common),
        _Source([{"id": 1}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "drop"})),
        allow_ai_execution=True,
    )

    # Turning the cache on later must not reuse output stored while it was off.
    second_client = FakeAiClient(outcome=AiOutcome("success", output={"label": "keep"}))
    result = run_sync(
        _sync(**{**common, "skip_unchanged": True}),
        _Source([{"id": 1}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=second_client,
        allow_ai_execution=True,
    )

    assert second_client.generated == 1
    assert result.success == 1


def test_ai_deliver_if_reports_one_cache_write_failure_for_filtered_rows(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    sync = _sync(
        **_ai(
            skip_unchanged=True,
            key="id",
            prompt="classify {{ row.id }}",
            output_schema={
                "type": "object",
                "properties": {"label": {"type": "string"}},
                "required": ["label"],
            },
            deliver_if={"path": "label", "equals": "keep"},
        )
    )
    destination = _Destination()

    result = run_sync(
        sync,
        _Source([{"id": 1}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        observer=LoggingObserver(),
        ai_cache=_PutManyFailingAiCache(),
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "drop"})),
        allow_ai_execution=True,
    )

    assert result.skipped_ai_filter == 1
    assert result.success == 0
    assert destination.calls == []
    assert result.warnings == [
        "AI cache write failed for sync 'enrich' (OSError); continuing without cache support."
    ]
    assert caplog.text.count("AI cache write failed") == 1


def test_ai_deliver_if_filtered_incremental_row_can_pass_cursor_but_limit_cannot(
    tmp_path: Path,
) -> None:
    sync = _sync(
        **_ai(
            prompt="classify {{ row.id }}",
            output_schema={
                "type": "object",
                "properties": {"label": {"type": "string"}},
                "required": ["label"],
            },
            deliver_if={"path": "label", "equals": "keep"},
        )
    )
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"mode": "incremental", "cursor_field": "updated_at"}
            )
        }
    )
    observer = MagicMock()
    source = _Source([{"id": 1, "updated_at": "2026-01-02"}])
    result = run_sync(
        sync,
        source,
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "drop"})),
        allow_ai_execution=True,
        observer=observer,
    )

    assert result.skipped_ai_filter == 1
    observer.on_sync_completed.assert_called_once()
    assert observer.on_sync_completed.call_args.args[3] == "2026-01-02"

    limited_observer = MagicMock()
    limited_result = run_sync(
        sync,
        _Source([{"id": 1, "updated_at": "2026-01-02"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path / "limited",
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "drop"})),
        allow_ai_execution=True,
        observer=limited_observer,
        extract_limit=1,
    )

    assert limited_result.skipped_ai_filter == 1
    assert limited_result.limit_applied == 1
    limited_observer.on_sync_completed.assert_called_once()
    assert limited_observer.on_sync_completed.call_args.args[3] is None


@pytest.mark.parametrize(
    "unsupported",
    [
        "dry_run",
        "mirror",
        "replace",
        "diff",
        "batch",
        "plan",
        "apply",
        "backfill",
        "staged",
    ],
)
def test_ai_deliver_if_refuses_unsupported_paths_before_extraction(
    tmp_path: Path, unsupported: str
) -> None:
    output_schema = {
        "type": "object",
        "properties": {"label": {"type": "string"}},
        "required": ["label"],
    }
    ai_values = _ai(output_schema=output_schema, deliver_if={"path": "label", "equals": "keep"})
    kwargs: dict[str, Any] = {}
    if unsupported == "dry_run":
        kwargs["dry_run"] = True
    if unsupported in {"mirror", "replace"}:
        kwargs["sync"] = {"mode": unsupported}
    if unsupported == "batch":
        ai_values["mode"] = "batch"
    sync = _sync(**ai_values)
    if unsupported in {"mirror", "replace"}:
        sync = sync.model_copy(update={"sync": sync.sync.model_copy(update=kwargs.pop("sync"))})
    if unsupported == "diff":
        sync = sync.model_copy(
            update={
                "sync": sync.sync.model_copy(
                    update={"mode": "upsert", "incremental_strategy": "diff"}
                )
            }
        )
    if unsupported == "backfill":
        sync = sync.model_copy(
            update={
                "sync": sync.sync.model_copy(
                    update={
                        "mode": "incremental",
                        "cursor_field": "updated_at",
                        "backfill": BackfillConfig(window=10, start=0),
                    }
                )
            }
        )
    if unsupported == "plan":
        sync.sync._planning = True
    if unsupported == "apply":
        kwargs["plan_id"] = "plan-1"
    source = _Source([{"id": 1}])
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "keep"}))
    destination: _Destination | _StagedDestination = (
        _StagedDestination() if unsupported == "staged" else _Destination()
    )

    with pytest.raises(ValueError, match="deliver_if"):
        run_sync(
            sync,
            source,
            destination,
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
            **kwargs,
        )
    assert source.extract_calls == 0
    assert client.generated == 0
    if isinstance(destination, _StagedDestination):
        assert destination.records == []


def test_ai_prompt_file_change_invalidates_cache_and_stale_config_fails_closed(
    tmp_path: Path,
) -> None:
    from drt.config.ai_prompt import load_prompt_file

    prompt_path = tmp_path / "prompt.md"
    prompt_path.write_text("classify {{ row.name }}", encoding="utf-8")
    ai = _ai(skip_unchanged=True, key="id")
    ai.pop("prompt")
    ai["prompt_file"] = "prompt.md"
    sync = _sync(**ai)
    assert sync.sync.ai is not None
    sync.sync.ai._prompt_file_info = load_prompt_file(tmp_path, "prompt.md")
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")

    run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "old"})),
        allow_ai_execution=True,
    )

    prompt_path.write_text("classify changed {{ row.name }}", encoding="utf-8")
    changed = _sync(**ai)
    assert changed.sync.ai is not None
    changed.sync.ai._prompt_file_info = load_prompt_file(tmp_path, "prompt.md")
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "new"}))
    result = run_sync(
        changed,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.ai_rows_skipped_unchanged == 0
    assert client.generated == 1

    prompt_path.write_text("classify changed again {{ row.name }}", encoding="utf-8")
    stale_client = FakeAiClient(outcome=AiOutcome("success", output={"label": "stale"}))
    with pytest.raises(ValueError, match="changed since configuration validation"):
        run_sync(
            changed,
            _Source([{"id": 1, "name": "Ada"}]),
            _Destination(),
            profile,
            tmp_path,
            ai_client=stale_client,
            allow_ai_execution=True,
        )
    assert stale_client.generated == 0


@pytest.mark.parametrize("cached_label", [42, float("nan")], ids=["schema", "nan"])
def test_ai_skip_unchanged_misses_when_cached_output_fails_validation(
    tmp_path: Path, cached_label: Any
) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"))
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )

    cache_path = tmp_path / ".drt/state/ai/enrich.json"
    payload = json.loads(cache_path.read_text())
    next(iter(payload.values()))["output"] = {"label": cached_label}
    cache_path.write_text(json.dumps(payload))

    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "fresh"}))
    destination = _Destination()
    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        destination,
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.success == 1
    assert result.ai_rows_skipped_unchanged == 0
    assert client.generated == 1
    assert destination.calls == [[{"id": 1, "name": "Ada", "ai": {"label": "fresh"}}]]


@pytest.mark.parametrize("change", ["prompt", "model", "output_schema"])
def test_ai_skip_unchanged_misses_when_model_input_changes(tmp_path: Path, change: str) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"))
    first_client = FakeAiClient(outcome=AiOutcome("success", output={"label": "old"}))
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=first_client,
        allow_ai_execution=True,
    )
    updates: dict[str, Any] = {
        "prompt": "classify changed {{ row.name }}",
        "model": "claude-haiku-test",
        "output_schema": {
            "type": "object",
            "properties": {"class": {"type": "string"}},
        },
    }
    assert sync.sync.ai is not None
    changed_ai = sync.sync.ai.model_copy(update={change: updates[change]})
    changed = sync.model_copy(update={"sync": sync.sync.model_copy(update={"ai": changed_ai})})
    second_client = FakeAiClient(outcome=AiOutcome("success", output={"label": "new"}))
    run_sync(
        changed,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=second_client,
        allow_ai_execution=True,
    )
    assert second_client.generated == 1


def test_ai_skip_unchanged_fingerprint_binds_provider_endpoint_and_key_name() -> None:
    from drt.engine.sync import _ai_request_fingerprint

    config = _sync(**_ai(skip_unchanged=True, key="id")).sync.ai
    assert config is not None
    base = AiRequest(
        "model",
        "prompt",
        config.output_schema,
        api_key_env="PROVIDER_KEY_A",
        base_url="https://llm-a.example/v1",
        provider="openai_compatible",
    )

    assert _ai_request_fingerprint(config, base) != _ai_request_fingerprint(
        config, replace(base, provider="openai")
    )
    assert _ai_request_fingerprint(config, base) != _ai_request_fingerprint(
        config, replace(base, base_url="https://llm-b.example/v1")
    )
    assert _ai_request_fingerprint(config, base) != _ai_request_fingerprint(
        config, replace(base, api_key_env="PROVIDER_KEY_B")
    )


def test_ai_skip_unchanged_fingerprint_is_unique_per_provider() -> None:
    from drt.ai import GeminiAdapter, OpenAIAdapter
    from drt.engine.sync import _ai_request_fingerprint

    schema = {
        "type": "object",
        "properties": {"label": {"type": "string"}},
        "required": ["label"],
        "additionalProperties": False,
    }

    def provider_config(provider: str) -> AiConfig:
        config = _sync(
            **_ai(
                provider=provider,
                model="same-model",
                prompt="same prompt",
                output_schema=schema,
                **(
                    {
                        "base_url": "https://llm.example.test/v1",
                        "compatible_profile": {"strict_json_schema": True},
                        "auth": {"api_key_env": "COMPATIBLE_API_KEY"},
                    }
                    if provider == "openai_compatible"
                    else {}
                ),
            )
        ).sync.ai
        assert config is not None
        return config

    configs = {
        provider: provider_config(provider)
        for provider in ("anthropic", "gemini", "openai", "openai_compatible")
    }

    requests = {
        "anthropic": AnthropicAdapter().render_request(configs["anthropic"], "same prompt"),
        "gemini": GeminiAdapter().render_request(configs["gemini"], "same prompt"),
        "openai": OpenAIAdapter().render_request(configs["openai"], "same prompt"),
        "openai_compatible": OpenAIAdapter().render_request(
            configs["openai_compatible"], "same prompt"
        ),
        # The provider is not implemented on this branch, but it must still
        # remain isolated if its adapter creates the provider-neutral request.
        "claude_code": AiRequest(
            "same-model",
            "same prompt",
            schema,
            provider="claude_code",
        ),
    }
    fingerprints = {
        provider: _ai_request_fingerprint(configs.get(provider, configs["anthropic"]), request)
        for provider, request in requests.items()
    }

    assert {request.provider for request in requests.values()} == set(requests)
    assert len(set(fingerprints.values())) == len(requests)


def _openai_compatible_sync(**overrides: Any) -> SyncConfig:
    return _sync(
        **_ai(
            provider="openai_compatible",
            model="compatible-test",
            base_url="https://llm.example.test/v1",
            compatible_profile={"strict_json_schema": True},
            auth={"api_key_env": "COMPATIBLE_API_KEY"},
            prompt="classify {{ row.name }}",
            output_schema={
                "type": "object",
                "properties": {"label": {"type": "string"}},
                "required": ["label"],
                "additionalProperties": False,
            },
            **overrides,
        )
    )


@pytest.mark.parametrize("dry_run", [False, True])
def test_openai_compatible_full_sync_omits_token_counting_when_limit_is_defaulted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dry_run: bool
) -> None:
    monkeypatch.setenv("COMPATIBLE_API_KEY", "test-key")
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(
            200,
            json={
                "choices": [{"finish_reason": "stop", "message": {"content": '{"label":"ok"}'}}],
                "usage": {"prompt_tokens": 11, "completion_tokens": 3},
            },
            request=request,
        )

    sync = _openai_compatible_sync()
    destination = _Destination()
    result = run_sync(
        sync,
        _Source([{"name": "Ada"}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=OpenAIAdapter(
            client=httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=True)
        ),
        allow_ai_execution=True,
        dry_run=dry_run,
    )

    assert paths == ([] if dry_run else ["/v1/chat/completions"])
    expected_calls = [] if dry_run else [[{"name": "Ada", "ai": {"label": "ok"}}]]
    assert destination.calls == expected_calls
    assert result.ai_input_tokens_estimate == 0


def test_openai_compatible_full_sync_rejects_explicit_token_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("COMPATIBLE_API_KEY", "test-key")
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(200, json={}, request=request)

    with pytest.raises(ValueError, match="max_input_tokens.*openai_compatible.*omit"):
        run_sync(
            _openai_compatible_sync(max_input_tokens=100),
            _Source([{"name": "Ada"}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=OpenAIAdapter(
                client=httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=True)
            ),
            allow_ai_execution=True,
        )

    assert paths == []


def test_ai_skip_unchanged_corrupt_state_is_a_cache_miss(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"))
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )
    (tmp_path / ".drt/state/ai/enrich.json").write_text("not-json")
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "fresh"}))
    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )
    assert result.success == 1
    assert client.generated == 1
    assert result.errors == []
    assert "not-json" not in caplog.text


def test_ai_skip_unchanged_does_not_cache_refused_output(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"))
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    failed = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("refusal")),
        allow_ai_execution=True,
    )
    retry = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    recovered = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=retry,
        allow_ai_execution=True,
    )
    assert failed.failed == 1
    assert recovered.success == 1
    assert retry.generated == 1


def test_ai_skip_unchanged_does_not_cache_delivered_without_ai(tmp_path: Path) -> None:
    sync = _sync(
        **_ai(
            skip_unchanged=True,
            key="id",
            on_failure="deliver_without_ai",
            prompt="classify {{ row.name }}",
        )
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    first = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("refusal")),
        allow_ai_execution=True,
    )
    retry = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    second = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=retry,
        allow_ai_execution=True,
    )

    assert first.success == 1
    assert first.ai_rows_delivered_without_ai == 1
    assert second.success == 1
    assert retry.generated == 1


def test_ai_skip_unchanged_does_not_cache_destination_failure(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"))
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    failed_destination = _FailingDestination()
    failed = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        failed_destination,
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "unsafe"})),
        allow_ai_execution=True,
    )
    retry = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    recovered = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=retry,
        allow_ai_execution=True,
    )
    assert failed.failed == 1
    assert recovered.success == 1
    assert retry.generated == 1


def test_ai_cache_keeps_completed_batch_when_a_later_batch_fails(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", batch_size=1, prompt="classify {{ row.id }}"))
    result = run_sync(
        sync,
        _Source([{"id": 1}, {"id": 2}]),
        _FailOnIdDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )

    saved = json.loads((tmp_path / ".drt/state/ai/enrich.json").read_text())
    assert result.failed == 1
    assert len(saved) == 1


def test_ai_cache_writes_once_per_successful_batch(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", batch_size=2, prompt="classify {{ row.id }}"))
    with patch("drt.state.ai.atomic_write_json", wraps=atomic_write_json) as write:
        result = run_sync(
            sync,
            _Source([{"id": 1}, {"id": 2}, {"id": 3}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
            allow_ai_execution=True,
        )

    assert result.success == 3
    assert write.call_count == 2


@pytest.mark.parametrize("skip_unchanged, expect_sidecar", [(True, True), (False, False)])
def test_ai_sidecar_is_written_only_for_skip_unchanged(
    tmp_path: Path, skip_unchanged: bool, expect_sidecar: bool
) -> None:
    from drt.state.ai import LocalAiCacheStore

    sync = _sync(**_ai(skip_unchanged=skip_unchanged, key="id", prompt="classify {{ row.id }}"))
    cache_path = tmp_path / ".drt/state/ai/enrich.json"

    result = run_sync(
        sync,
        _Source([{"id": 1}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_cache=LocalAiCacheStore(tmp_path),
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )

    assert result.success == 1
    assert cache_path.exists() is expect_sidecar


def test_ai_skip_unchanged_cache_write_failure_is_nonfatal_and_uncached(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    sync = _sync(
        **_ai(
            skip_unchanged=True,
            key="id",
            batch_size=1,
            prompt="secret {{ row.name }}",
        )
    )
    client = FakeAiClient(outcome=AiOutcome("success", output={"secret": "model-output"}))

    with patch("drt.state.ai.atomic_write_json", side_effect=OSError("disk full")):
        result = run_sync(
            sync,
            _Source([{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            observer=LoggingObserver(),
            ai_client=client,
            allow_ai_execution=True,
        )

    cache_path = tmp_path / ".drt/state/ai/enrich.json"
    from drt.state.ai import LocalAiCacheStore

    assert result.success == 2
    assert result.errors == []
    assert result.ai_prompt_previews == []
    assert client.generated == 2
    assert result.warnings == [
        "AI cache write failed for sync 'enrich' (OSError); continuing without cache support."
    ]
    assert caplog.text.count("AI cache write failed") == 1
    assert "disk full" not in caplog.text
    assert "disk full" not in result.warnings[0]
    assert not cache_path.exists()
    assert LocalAiCacheStore(tmp_path).get("enrich", "missing", ttl_seconds=None) is None


def test_ai_skip_unchanged_cache_read_failure_is_a_miss(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    sync = _sync(
        **_ai(skip_unchanged=True, key="id", batch_size=1, prompt="classify {{ row.name }}")
    )
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "fresh"}))

    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        observer=LoggingObserver(),
        ai_client=client,
        ai_cache=_BrokenAiCache(),
        allow_ai_execution=True,
    )

    assert result.success == 2
    assert client.generated == 2
    assert result.warnings == [
        "AI cache read failed for sync 'enrich' (OSError); continuing without cache support."
    ]
    assert caplog.text.count("AI cache read failed") == 1
    assert "do not expose this cache failure" not in caplog.text
    assert "do not expose this cache failure" not in result.warnings[0]


def test_ai_skip_unchanged_cache_prune_failure_is_nonfatal_and_reported(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"))

    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        observer=LoggingObserver(),
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        ai_cache=_PruneFailingAiCache(),
        allow_ai_execution=True,
    )

    assert result.success == 1
    assert result.warnings == [
        "AI cache write failed for sync 'enrich' (OSError); continuing without cache support."
    ]
    assert caplog.text.count("AI cache write failed") == 1


def test_ai_skip_unchanged_expired_entry_generates_and_replaces_sidecar(tmp_path: Path) -> None:
    sync = _sync(
        **_ai(
            skip_unchanged=True,
            key="id",
            cache_ttl="1s",
            prompt="classify {{ row.name }}",
        )
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "old"})),
        allow_ai_execution=True,
    )
    cache_path = tmp_path / ".drt/state/ai/enrich.json"
    payload = json.loads(cache_path.read_text())
    payload[next(iter(payload))]["cached_at"] = (
        datetime.now(timezone.utc) - timedelta(hours=1)
    ).isoformat()
    cache_path.write_text(json.dumps(payload))

    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "new"}))
    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.success == 1
    assert result.ai_rows_skipped_unchanged == 0
    assert client.generated == 1
    assert next(iter(json.loads(cache_path.read_text()).values()))["output"] == {"label": "new"}


def test_ai_skip_unchanged_prunes_disappeared_rows_after_clean_run(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.id }}"))
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1}, {"id": 2}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )

    client = FakeAiClient(outcome=AiOutcome("refusal"))
    result = run_sync(
        sync,
        _Source([{"id": 1}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    saved = json.loads((tmp_path / ".drt/state/ai/enrich.json").read_text())
    assert result.success == 1
    assert result.ai_rows_skipped_unchanged == 1
    assert client.generated == 0
    assert len(saved) == 1


def test_ai_skip_unchanged_prunes_disappeared_rows_with_deliver_if_filter(
    tmp_path: Path,
) -> None:
    sync = _sync(
        **_ai(
            skip_unchanged=True,
            key="id",
            prompt="classify {{ row.id }}",
            output_schema={
                "type": "object",
                "properties": {"label": {"type": "string"}},
                "required": ["label"],
            },
            deliver_if={"path": "label", "equals": "keep"},
        )
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1}, {"id": 2}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "keep"})),
        allow_ai_execution=True,
    )

    result = run_sync(
        sync,
        _Source([{"id": 1}, {"id": 3}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "drop"})),
        allow_ai_execution=True,
    )

    saved = json.loads((tmp_path / ".drt/state/ai/enrich.json").read_text())
    assert result.success == 1
    assert result.skipped == result.skipped_ai_filter == 1
    assert len(saved) == 2
    assert {entry["output"]["label"] for entry in saved.values()} == {"keep", "drop"}


def test_ai_skip_unchanged_does_not_prune_unseen_rows_on_incremental_run(
    tmp_path: Path,
) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"mode": "incremental", "cursor_field": "updated_at"}
            )
        }
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1, "updated_at": "2026-01-01"}, {"id": 2, "updated_at": "2026-01-02"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )

    client = FakeAiClient(outcome=AiOutcome("refusal"))
    result = run_sync(
        sync,
        _Source([{"id": 1, "updated_at": "2026-01-03"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    saved = json.loads((tmp_path / ".drt/state/ai/enrich.json").read_text())
    assert result.success == 1
    assert result.ai_rows_skipped_unchanged == 1
    assert client.generated == 0
    assert len(saved) == 2


def test_ai_skip_unchanged_does_not_prune_outside_a_sample(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.id }}"))
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1}, {"id": 2}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )

    client = FakeAiClient(outcome=AiOutcome("refusal"))
    result = run_sync(
        sync,
        _Source([{"id": 1}, {"id": 2}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
        extract_limit=1,
    )

    saved = json.loads((tmp_path / ".drt/state/ai/enrich.json").read_text())
    assert result.success == 1
    assert result.limit_applied == 1
    assert result.ai_rows_skipped_unchanged == 1
    assert client.generated == 0
    assert len(saved) == 2


def test_ai_skip_unchanged_does_not_prune_after_nonfatal_transform_skip(
    tmp_path: Path,
) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"))
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )

    skipping_sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={
                    "on_error": "skip",
                    "computed_fields": {"derived": "{{ row.optional }}"},
                }
            )
        }
    )
    result = run_sync(
        skipping_sync,
        _Source(
            [
                {"id": 1, "name": "Ada", "optional": "present"},
                {"id": 2, "name": "Grace"},
            ]
        ),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("refusal")),
        allow_ai_execution=True,
    )

    saved = json.loads((tmp_path / ".drt/state/ai/enrich.json").read_text())
    assert result.skipped == 1
    assert result.success == 1
    assert len(saved) == 2


def test_ai_skip_unchanged_distinguishes_type_colliding_keys(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.id }}"))
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    rows = [{"id": 1}, {"id": "1"}]
    run_sync(
        sync,
        _Source(rows),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )
    client = FakeAiClient(outcome=AiOutcome("refusal"))
    result = run_sync(
        sync,
        _Source(rows),
        _Destination(),
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.success == 2
    assert result.ai_rows_skipped_unchanged == 2
    assert client.generated == 0


def test_ai_skip_unchanged_does_not_collapse_masked_identity_keys(tmp_path: Path) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "mask": {"id": "redact"},
                "ai": _ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"),
            },
        }
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    rows = [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]
    first_client = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    run_sync(
        sync,
        _Source(rows),
        _Destination(),
        profile,
        tmp_path,
        ai_client=first_client,
        allow_ai_execution=True,
    )

    cache_path = tmp_path / ".drt/state/ai/enrich.json"
    assert len(json.loads(cache_path.read_text())) == 2

    second_client = FakeAiClient(outcome=AiOutcome("refusal"))
    result = run_sync(
        sync,
        _Source(rows),
        _Destination(),
        profile,
        tmp_path,
        ai_client=second_client,
        allow_ai_execution=True,
    )

    assert result.success == 2
    assert result.ai_rows_skipped_unchanged == 2
    assert second_client.generated == 0


def test_ai_skip_unchanged_does_not_cache_a_row_missing_its_key(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="classify {{ row.name }}"))
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))

    result = run_sync(
        sync,
        _Source([{"name": "Ada"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.success == 1
    assert client.generated == 1
    assert not (tmp_path / ".drt/state/ai/enrich.json").exists()


def test_ai_skip_unchanged_uses_destination_composite_identity(tmp_path: Path) -> None:
    sync = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "clickhouse",
                "host": "h",
                "database": "d",
                "table": "t",
                "upsert_key": ["a", "b"],
            },
            "sync": {"ai": _ai(skip_unchanged=True, prompt="classify {{ row.a }}")},
        }
    )
    destination = _Destination()
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    rows = [{"a": "ab", "b": "c"}, {"a": "a", "b": "bc"}]
    run_sync(
        sync,
        _Source(rows),
        destination,
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )
    client = FakeAiClient(outcome=AiOutcome("refusal"))
    second_destination = _Destination()
    result = run_sync(
        sync,
        _Source(rows),
        second_destination,
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.ai_rows_skipped_unchanged == 2
    assert client.generated == 0


def test_ai_skip_unchanged_keeps_all_concurrent_rows_in_the_sidecar(tmp_path: Path) -> None:
    sync = _sync(
        **_ai(skip_unchanged=True, key="id", concurrency=2, prompt="classify {{ row.id }}")
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    rows = [{"id": 1}, {"id": 2}]
    first_client = FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"}))
    first = run_sync(
        sync,
        _Source(rows),
        _Destination(),
        profile,
        tmp_path,
        ai_client=first_client,
        allow_ai_execution=True,
    )
    second_client = FakeAiClient(outcome=AiOutcome("refusal"))
    second = run_sync(
        sync,
        _Source(rows),
        _Destination(),
        profile,
        tmp_path,
        ai_client=second_client,
        allow_ai_execution=True,
    )

    saved = json.loads((tmp_path / ".drt/state/ai/enrich.json").read_text())
    assert first.success == second.success == 2
    assert first_client.generated == 2
    assert second_client.generated == 0
    assert second.ai_rows_skipped_unchanged == 2
    assert len(saved) == 2


def test_ai_skip_unchanged_staged_cache_write_failure_is_ignored(tmp_path: Path) -> None:
    sync = _sync(**_ai(skip_unchanged=True, key="id", prompt="secret {{ row.id }}"))
    destination = _StagedDestination()
    client = FakeAiClient(outcome=AiOutcome("success", output={"secret": "model-output"}))

    with patch("drt.state.ai.atomic_write_json", side_effect=OSError("disk full")):
        result = run_sync(
            sync,
            _Source([{"id": 1}]),
            destination,
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
        )

    assert result.success == 1
    assert destination.records == [{"id": 1, "ai": {"secret": "model-output"}}]
    assert not (tmp_path / ".drt/state/ai/enrich.json").exists()


def test_ai_refusal_is_row_dlq_without_prompt_or_output(tmp_path: Path) -> None:
    from unittest.mock import MagicMock

    sync = _sync(**_ai(prompt="secret {{ row.name }}"))
    client = FakeAiClient(outcome=AiOutcome("refusal", stop_reason="refusal"))
    observer = MagicMock()
    destination = _Destination()
    result = run_sync(
        sync,
        _Source([{"name": "Ada"}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        observer=observer,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.success == 0
    assert result.failed == 1
    assert destination.calls == []
    assert result.ai_prompt_previews == []
    assert all("secret" not in error for error in result.errors)
    dead_letters = observer.on_records_failed.call_args.args[1]
    assert len(dead_letters) == 1
    assert dead_letters[0].record == {"name": "Ada"}
    assert "secret" not in dead_letters[0].error_message
    assert "output" not in dead_letters[0].error_message


def test_ai_error_does_not_add_synthetic_fields_to_template_rows(tmp_path: Path) -> None:
    sync = _sync(**_ai(prompt="classify {{ row.name }}")).model_copy(
        update={
            "destination": RestApiDestinationConfig(
                type="rest_api",
                url="https://example.invalid",
                body_template="{{ row.ai.label }}",
            )
        }
    )
    destination = _Destination()

    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "safe"})),
        allow_ai_execution=True,
    )

    assert result.success == 1
    assert destination.calls == [[{"id": 1, "name": "Ada", "ai": {"label": "safe"}}]]


def test_ai_deliver_without_ai_does_not_swallow_authentication_failure(tmp_path: Path) -> None:
    sync = _sync(**_ai(on_failure="deliver_without_ai", prompt="classify {{ row.name }}"))
    with pytest.raises(AiProviderError, match="unauthorized"):
        run_sync(
            sync,
            _Source([{"name": "Ada"}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=_AuthFailingAiClient(),
            allow_ai_execution=True,
        )


def test_ai_deliver_without_ai_exposes_branchable_shape_to_templates(tmp_path: Path) -> None:
    sync = _sync(
        **_ai(
            on_failure="deliver_without_ai",
            prompt="classify {{ row.name }}",
            output_schema={
                "type": "object",
                "properties": {"label": {"type": "string"}, "score": {"type": "number"}},
            },
            batch_size=2,
            concurrency=1,
        )
    ).model_copy(
        update={
            "destination": SlackDestinationConfig(
                type="slack",
                webhook_url="https://example.invalid/webhook",
                message_template="{{ row.ai.label if row.ai_failed else row.ai.label }}",
            )
        }
    )
    destination = _Destination()
    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=_SequenceAiClient(
            [AiOutcome("success", output={"label": "ok", "score": 1}), AiOutcome("refusal")]
        ),
        allow_ai_execution=True,
    )

    assert result.success == 2
    assert result.failed == 0
    assert result.ai_rows_delivered_without_ai == 1
    assert destination.calls[0][0]["ai_failed"] is False
    assert destination.calls[0][1]["ai"] == {"label": None, "score": None}
    assert destination.calls[0][1]["ai_failed"] is True


def test_ai_deliver_without_ai_destination_failure_is_normal_failure(tmp_path: Path) -> None:
    sync = _sync(
        **_ai(
            on_failure="deliver_without_ai",
            prompt="classify {{ row.name }}",
            batch_size=1,
            concurrency=1,
        )
    )
    destination = _FailOnIdDestination()
    result = run_sync(
        sync,
        _Source([{"id": 2, "name": "Grace"}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("refusal")),
        allow_ai_execution=True,
    )

    assert result.success == 0
    assert result.failed == 1
    assert result.ai_rows_delivered_without_ai == 0


def test_ai_deliver_without_ai_dlq_strips_synthetic_fields(tmp_path: Path) -> None:
    from unittest.mock import MagicMock

    sync = _sync(
        **_ai(
            on_failure="deliver_without_ai",
            prompt="classify {{ row.name }}",
        )
    )
    observer = MagicMock()
    result = run_sync(
        sync,
        _Source([{"id": 1, "name": "Ada"}]),
        _RowErrorDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        observer=observer,
        ai_client=FakeAiClient(outcome=AiOutcome("refusal")),
        allow_ai_execution=True,
    )

    assert result.failed == 1
    dead_letters = observer.on_records_failed.call_args.args[1]
    assert dead_letters[0].record == {"id": 1, "name": "Ada"}


def test_ai_failure_skips_mirror_finalize(tmp_path: Path) -> None:
    sync = _sync(**_ai(batch_size=2, concurrency=1, prompt="classify {{ row.id }}"))
    client = _SequenceAiClient(
        [AiOutcome("success", output={"label": "safe"}), AiOutcome("refusal")]
    )
    destination = _MirrorDestination()

    result = run_sync(
        sync.model_copy(update={"sync": sync.sync.model_copy(update={"mode": "mirror"})}),
        _Source([{"id": 1}, {"id": 2}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.success == 0
    assert result.failed == 1
    assert destination.calls == []
    assert destination.finalize_calls == 0
    assert destination.deleted_rows == []
    assert destination.destination_rows == [{"id": 1}, {"id": 2}, {"id": 99}]


def test_ai_failure_does_not_advance_incremental_watermark(tmp_path: Path) -> None:
    from drt.engine.observer import StatePersistingObserver
    from drt.state.manager import StateManager, SyncState

    sync = _sync(**_ai(batch_size=1, concurrency=1, prompt="classify {{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"mode": "incremental", "cursor_field": "updated_at"}
            )
        }
    )
    client = _SequenceAiClient([AiOutcome("success", output={}), AiOutcome("invalid_output")])
    state_manager = StateManager(tmp_path)
    state_manager.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=1,
            status="success",
            last_cursor_value="2025-12-31",
        )
    )

    result = run_sync(
        sync,
        _Source(
            [
                {"id": 1, "updated_at": "2026-01-01"},
                {"id": 2, "updated_at": "2026-01-02"},
            ]
        ),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state_manager,
        observer=StatePersistingObserver(state_manager, None),
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.failed == 1
    state = state_manager.get_last_sync(sync.name)
    assert state is not None
    assert state.last_cursor_value == "2025-12-31"


def test_ai_fail_stops_before_later_batches_and_completion(tmp_path: Path) -> None:
    from unittest.mock import MagicMock

    from drt.engine.observer import StatePersistingObserver
    from drt.state.manager import StateManager, SyncState

    sync = _sync(**_ai(batch_size=1, concurrency=1, prompt="classify {{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"mode": "incremental", "cursor_field": "updated_at"}
            )
        }
    )
    client = _SequenceAiClient(
        [AiOutcome("success", output={}), AiOutcome("refusal"), AiOutcome("success", output={})]
    )
    state_manager = StateManager(tmp_path)
    state_manager.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=1,
            status="success",
            last_cursor_value="2025-12-31",
        )
    )
    observer = MagicMock(wraps=StatePersistingObserver(state_manager, None))
    destination = _Destination()

    result = run_sync(
        sync,
        _Source(
            [
                {"id": 1, "updated_at": "2026-01-01"},
                {"id": 2, "updated_at": "2026-01-02"},
                {"id": 3, "updated_at": "2026-01-03"},
            ]
        ),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state_manager,
        observer=observer,
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.failed == 1
    assert client.generated == 2
    assert [row["id"] for call in destination.calls for row in call] == [1]
    observer.on_sync_completed.assert_not_called()
    state = state_manager.get_last_sync(sync.name)
    assert state is not None
    assert state.last_cursor_value == "2025-12-31"


def test_legacy_ai_skip_advances_to_best_success_below_failed_row(tmp_path: Path) -> None:
    """Legacy destinations keep the greatest safe cursor below an AI failure."""
    from drt.engine.observer import StatePersistingObserver
    from drt.state.manager import StateManager, SyncState

    sync = _sync(
        **_ai(
            batch_size=1,
            concurrency=1,
            prompt="classify {{ row.id }}",
        )
    )
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={
                    "mode": "incremental",
                    "cursor_field": "updated_at",
                    "on_error": "skip",
                }
            )
        }
    )
    client = _SequenceAiClient(
        [
            AiOutcome("success", output={}),
            AiOutcome("refusal"),
            AiOutcome("success", output={}),
            AiOutcome("success", output={}),
        ]
    )
    state_manager = StateManager(tmp_path)
    state_manager.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=1,
            status="success",
            last_cursor_value="2025-12-31",
        )
    )
    destination = _Destination()

    result = run_sync(
        sync,
        _Source(
            [
                {"id": 1, "updated_at": "2026-01-01"},
                {"id": 2, "updated_at": "2026-01-02"},
                {"id": 3, "updated_at": "2026-01-03"},
                # An equal cursor after the failure must not become the
                # persisted watermark either.
                {"id": 4, "updated_at": "2026-01-02"},
            ]
        ),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state_manager,
        observer=StatePersistingObserver(state_manager, None),
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.failed == 1
    assert [row["id"] for call in destination.calls for row in call] == [1, 3, 4]
    state = state_manager.get_last_sync(sync.name)
    assert state is not None
    assert state.last_cursor_value == "2026-01-01"


def test_ai_skip_clamps_to_lowest_failed_cursor_across_batches(tmp_path: Path) -> None:
    from drt.engine.observer import StatePersistingObserver
    from drt.state.manager import StateManager, SyncState

    sync = _sync(**_ai(batch_size=3, concurrency=1, prompt="classify {{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={
                    "mode": "incremental",
                    "cursor_field": "updated_at",
                    "on_error": "skip",
                }
            )
        }
    )
    client = _SequenceAiClient(
        [
            AiOutcome("refusal"),
            AiOutcome("invalid_output"),
            AiOutcome("success", output={}),
            AiOutcome("success", output={}),
        ]
    )
    state_manager = StateManager(tmp_path)
    state_manager.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=1,
            status="success",
            last_cursor_value="2025-12-31",
        )
    )
    destination = _Destination()

    result = run_sync(
        sync,
        _Source(
            [
                {"id": 1, "updated_at": "2026-01-05"},
                {"id": 2, "updated_at": "2026-01-02"},
                {"id": 3, "updated_at": "2026-01-03"},
                {"id": 4, "updated_at": "2026-01-06"},
            ]
        ),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state_manager,
        observer=StatePersistingObserver(state_manager, None),
        ai_client=client,
        allow_ai_execution=True,
    )

    assert result.failed == 2
    assert [row["id"] for call in destination.calls for row in call] == [3, 4]
    state = state_manager.get_last_sync(sync.name)
    assert state is not None
    # The failed rows are out of cursor order. The lower cursor is the
    # durable ceiling, and the later batch must not re-advance it.
    assert state.last_cursor_value == "2025-12-31"


def test_ai_failure_in_earlier_batch_then_shutdown_keeps_failure_bound(tmp_path: Path) -> None:
    from drt.engine.observer import StatePersistingObserver
    from drt.state.manager import StateManager, SyncState

    class _FailureThenShutdownClient(FakeAiClient):
        def generate(self, request: AiRequest) -> AiOutcome:
            row_id = int(request.prompt)
            if row_id == 2:
                return AiOutcome("refusal")
            if row_id == 4:
                return AiOutcome("delivery_unknown", error_category="cancelled")
            return AiOutcome("success", output={})

    sync = _sync(**_ai(batch_size=2, concurrency=1, prompt="{{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={
                    "mode": "incremental",
                    "cursor_field": "updated_at",
                    "on_error": "skip",
                }
            )
        }
    )
    state_manager = StateManager(tmp_path)
    state_manager.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="0",
        )
    )
    destination = _Destination()

    result = run_sync(
        sync,
        _Source(
            [
                {"id": 1, "updated_at": 1},
                {"id": 2, "updated_at": 2},
                {"id": 3, "updated_at": 3},
                {"id": 4, "updated_at": 4},
            ]
        ),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state_manager,
        observer=StatePersistingObserver(state_manager, None),
        ai_client=_FailureThenShutdownClient(),
        allow_ai_execution=True,
    )

    assert result.interrupted is True
    assert result.failed == 1
    assert [row["id"] for call in destination.calls for row in call] == [1, 3]
    state = state_manager.get_last_sync(sync.name)
    assert state is not None
    assert state.last_cursor_value == "0"


@pytest.mark.parametrize("failure_id", [2, 4])
def test_ai_failure_and_shutdown_in_one_batch_reverts_to_durable_cursor(
    tmp_path: Path, failure_id: int
) -> None:
    from drt.engine.observer import StatePersistingObserver
    from drt.state.manager import StateManager, SyncState

    class _FailureAndShutdownClient(FakeAiClient):
        def generate(self, request: AiRequest) -> AiOutcome:
            row_id = int(request.prompt)
            if row_id == failure_id:
                return AiOutcome("refusal")
            if row_id == 3:
                return AiOutcome("delivery_unknown", error_category="cancelled")
            return AiOutcome("success", output={})

    sync = _sync(**_ai(batch_size=4, concurrency=1, prompt="{{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={
                    "mode": "incremental",
                    "cursor_field": "updated_at",
                    "on_error": "skip",
                }
            )
        }
    )
    state_manager = StateManager(tmp_path)
    state_manager.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="0",
        )
    )
    destination = _Destination()

    result = run_sync(
        sync,
        _Source([{"id": index, "updated_at": index} for index in range(1, 5)]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state_manager,
        observer=StatePersistingObserver(state_manager, None),
        ai_client=_FailureAndShutdownClient(),
        allow_ai_execution=True,
    )

    assert result.interrupted is True
    assert result.failed == 1
    state = state_manager.get_last_sync(sync.name)
    assert state is not None
    assert state.last_cursor_value == "0"


def test_ai_shutdown_and_destination_failure_keep_cancelled_row_replayable(
    tmp_path: Path,
) -> None:
    from drt.destinations.row_errors import RowError
    from drt.engine.observer import CompositeObserver, DlqObserver, StatePersistingObserver
    from drt.state.dlq import LocalDlqStore
    from drt.state.manager import StateManager, SyncState

    class _ShutdownClient(FakeAiClient):
        def generate(self, request: AiRequest) -> AiOutcome:
            if int(request.prompt) == 2:
                return AiOutcome("delivery_unknown", error_category="cancelled")
            return AiOutcome("success", output={})

    class _DestinationFailure(_Destination):
        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            del config, sync_options
            self.calls.append(records)
            failed_index = next(index for index, row in enumerate(records) if row["id"] == 3)
            return SyncResult(
                success=len(records) - 1,
                failed=1,
                row_errors=[
                    RowError(
                        batch_index=failed_index,
                        record_preview="row=3",
                        http_status=None,
                        error_message="destination failed",
                    )
                ],
            )

    sync = _sync(**_ai(batch_size=3, concurrency=1, prompt="{{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={
                    "mode": "incremental",
                    "cursor_field": "updated_at",
                    "on_error": "skip",
                }
            )
        }
    )
    state_manager = StateManager(tmp_path)
    state_manager.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="0",
        )
    )
    dlq = LocalDlqStore(tmp_path)
    observer = CompositeObserver([StatePersistingObserver(state_manager, None), DlqObserver(dlq)])
    destination = _DestinationFailure()

    result = run_sync(
        sync,
        _Source([{"id": index, "updated_at": index} for index in range(1, 4)]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state_manager,
        observer=observer,
        ai_client=_ShutdownClient(),
        allow_ai_execution=True,
    )

    assert result.interrupted is True
    assert result.failed == 1
    assert [row["id"] for call in destination.calls for row in call] == [1, 3]
    dead_letters = dlq.read(sync.name)
    assert [letter.record["id"] for letter in dead_letters] == [3]
    state = state_manager.get_last_sync(sync.name)
    assert state is not None
    assert state.last_cursor_value == "0"


@pytest.mark.parametrize("concurrency", [1, 2])
@pytest.mark.parametrize("on_error", ["skip", "fail"])
def test_ai_shutdown_between_rows_replays_cancelled_rows(
    tmp_path: Path, concurrency: int, on_error: str
) -> None:
    """A provider cancellation inside one AI batch must not advance past it."""
    from drt.engine.observer import CompositeObserver, DlqObserver, StatePersistingObserver
    from drt.state.dlq import LocalDlqStore
    from drt.state.manager import LocalStateManager, SyncState

    stop_event = threading.Event()

    class _ShutdownClient(FakeAiClient):
        def generate(self, request: AiRequest) -> AiOutcome:
            row_id = int(request.prompt)
            if row_id == 1:
                stop_event.set()
                return AiOutcome("success", output={})
            assert stop_event.is_set()
            return AiOutcome("delivery_unknown", error_category="cancelled")

    class _ReplaySource(_Source):
        def __init__(self) -> None:
            super().__init__([])
            self.runs = [
                [
                    {"id": 1, "updated_at": 1},
                    {"id": 2, "updated_at": 2},
                ],
                [{"id": 2, "updated_at": 2}],
            ]

        def extract(
            self,
            query: str,
            config: BigQueryProfile,
            *,
            query_tags: dict[str, str] | None = None,
        ) -> Iterator[dict[str, Any]]:
            del query, config, query_tags
            run_index = min((self.extract_calls // 2), len(self.runs) - 1)
            self.extract_calls += 1
            yield from self.runs[run_index]

    sync = _sync(
        **_ai(
            batch_size=2,
            concurrency=concurrency,
            prompt="{{ row.id }}",
        )
    )
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={
                    "mode": "incremental",
                    "cursor_field": "updated_at",
                    "on_error": on_error,
                }
            )
        }
    )
    state = LocalStateManager(tmp_path)
    state.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="0",
        )
    )
    dlq = LocalDlqStore(tmp_path)
    observer = CompositeObserver([StatePersistingObserver(state, None), DlqObserver(dlq)])
    source = _ReplaySource()
    destination = _Destination()

    first = run_sync(
        sync,
        source,
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=observer,
        stop_event=stop_event,
        ai_client=_ShutdownClient(),
        allow_ai_execution=True,
    )

    assert first.interrupted is True
    assert (first.success, first.failed, first.skipped) == (1, 0, 0)
    assert [row["id"] for call in destination.calls for row in call] == [1]
    assert dlq.read(sync.name) == []
    saved = state.get_last_sync(sync.name)
    assert saved is not None
    assert saved.status == "partial"
    assert saved.last_cursor_value == "0"

    stop_event.clear()
    second = run_sync(
        sync,
        source,
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=observer,
        stop_event=stop_event,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={})),
        allow_ai_execution=True,
    )

    assert second.interrupted is False
    assert (second.success, second.failed, second.skipped) == (1, 0, 0)
    assert [row["id"] for call in destination.calls for row in call] == [1, 2]
    saved = state.get_last_sync(sync.name)
    assert saved is not None and saved.last_cursor_value == "2"


def test_ai_shutdown_unordered_cancelled_cursors_revert_to_durable_cursor(
    tmp_path: Path,
) -> None:
    from drt.engine.observer import CompositeObserver, DlqObserver, StatePersistingObserver
    from drt.state.dlq import LocalDlqStore
    from drt.state.manager import LocalStateManager, SyncState

    stop_event = threading.Event()

    class _ShutdownClient(FakeAiClient):
        def generate(self, request: AiRequest) -> AiOutcome:
            row_id = int(request.prompt)
            if row_id in {1, 2}:
                return AiOutcome("success", output={})
            if row_id == 3:
                stop_event.set()
            return AiOutcome("delivery_unknown", error_category="cancelled")

    class _TieSource(_Source):
        def __init__(self) -> None:
            super().__init__([])
            self.runs = [
                [
                    {"id": 1, "updated_at": 20},
                    {"id": 2, "updated_at": 30},
                    {"id": 3, "updated_at": 40},
                    # This cancelled row is later in the batch but has a
                    # lower cursor. Extraction order is not a cursor order.
                    {"id": 4, "updated_at": 5},
                ],
                [
                    {"id": 1, "updated_at": 20},
                    {"id": 2, "updated_at": 30},
                    {"id": 3, "updated_at": 40},
                    {"id": 4, "updated_at": 5},
                ],
            ]

        def extract(
            self,
            query: str,
            config: BigQueryProfile,
            *,
            query_tags: dict[str, str] | None = None,
        ) -> Iterator[dict[str, Any]]:
            del query, config, query_tags
            run_index = min((self.extract_calls // 2), len(self.runs) - 1)
            self.extract_calls += 1
            yield from self.runs[run_index]

    sync = _sync(
        **_ai(
            batch_size=2,
            concurrency=1,
            prompt="{{ row.id }}",
        )
    )
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={
                    "mode": "incremental",
                    "cursor_field": "updated_at",
                    "on_error": "skip",
                }
            )
        }
    )
    state = LocalStateManager(tmp_path)
    state.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="0",
        )
    )
    dlq = LocalDlqStore(tmp_path)
    observer = CompositeObserver([StatePersistingObserver(state, None), DlqObserver(dlq)])
    source = _TieSource()
    destination = _Destination()

    first = run_sync(
        sync,
        source,
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=observer,
        stop_event=stop_event,
        ai_client=_ShutdownClient(),
        allow_ai_execution=True,
    )

    assert first.interrupted is True
    assert (first.success, first.failed, first.skipped) == (2, 0, 0)
    assert [row["id"] for call in destination.calls for row in call] == [1, 2]
    assert dlq.read(sync.name) == []
    saved = state.get_last_sync(sync.name)
    assert saved is not None and saved.last_cursor_value == "0"

    stop_event.clear()
    run_sync(
        sync,
        source,
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=observer,
        stop_event=stop_event,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={})),
        allow_ai_execution=True,
    )

    assert [row["id"] for call in destination.calls for row in call] == [1, 2, 1, 2, 3, 4]
    saved = state.get_last_sync(sync.name)
    assert saved is not None and saved.last_cursor_value == "40"


def test_ai_shutdown_with_cursor_override_persists_durable_cursor(tmp_path: Path) -> None:
    from drt.engine.observer import StatePersistingObserver
    from drt.state.manager import LocalStateManager, SyncState

    stop_event = threading.Event()

    class _CancelledClient(FakeAiClient):
        def generate(self, request: AiRequest) -> AiOutcome:
            if int(request.prompt) == 2:
                stop_event.set()
                return AiOutcome("delivery_unknown", error_category="cancelled")
            return AiOutcome("success", output={})

    sync = _sync(**_ai(batch_size=2, concurrency=1, prompt="{{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"mode": "incremental", "cursor_field": "updated_at"}
            )
        }
    )
    state = LocalStateManager(tmp_path)
    state.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="5",
        )
    )

    result = run_sync(
        sync,
        _Source([{"id": 1, "updated_at": 11}, {"id": 2, "updated_at": 12}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=StatePersistingObserver(state, None),
        cursor_value_override="10",
        stop_event=stop_event,
        ai_client=_CancelledClient(),
        allow_ai_execution=True,
    )

    assert result.interrupted is True
    saved = state.get_last_sync(sync.name)
    assert saved is not None and saved.last_cursor_value == "5"


def test_ai_shutdown_does_not_write_staged_skip_unchanged_cache(tmp_path: Path) -> None:
    from drt.engine.observer import StatePersistingObserver
    from drt.state.ai import LocalAiCacheStore
    from drt.state.manager import LocalStateManager, SyncState

    stop_event = threading.Event()

    class _InterruptibleStagedDestination:
        def __init__(self) -> None:
            self.records: list[dict[str, Any]] = []
            self.finalize_calls = 0

        def stage(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> None:
            del config, sync_options
            self.records.extend(records)

        def finalize(self, config: DestinationConfig, sync_options: SyncOptions) -> SyncResult:
            del config, sync_options
            self.finalize_calls += 1
            return SyncResult(success=len(self.records))

    class _ShutdownClient(FakeAiClient):
        def generate(self, request: AiRequest) -> AiOutcome:
            if int(request.prompt) == 2:
                stop_event.set()
                return AiOutcome("delivery_unknown", error_category="cancelled")
            return AiOutcome("success", output={"label": "ok"})

    sync = _sync(
        **_ai(
            batch_size=1,
            skip_unchanged=True,
            key="id",
            prompt="{{ row.id }}",
        )
    )
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"mode": "incremental", "cursor_field": "updated_at"}
            )
        }
    )
    state = LocalStateManager(tmp_path)
    state.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="0",
        )
    )
    destination = _InterruptibleStagedDestination()

    result = run_sync(
        sync,
        _Source([{"id": 1, "updated_at": 1}, {"id": 2, "updated_at": 2}]),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=StatePersistingObserver(state, None),
        ai_cache=LocalAiCacheStore(tmp_path),
        stop_event=stop_event,
        ai_client=_ShutdownClient(),
        allow_ai_execution=True,
    )

    assert result.interrupted is True
    assert result.failed == 0
    assert destination.finalize_calls == 0
    assert [row["id"] for row in destination.records] == [1]
    saved = state.get_last_sync(sync.name)
    assert saved is not None and saved.last_cursor_value == "0"
    assert not (tmp_path / ".drt/state/ai/enrich.json").exists()


def test_ai_shutdown_cancelled_row_without_cursor_replays_next_run(tmp_path: Path) -> None:
    from drt.engine.observer import CompositeObserver, DlqObserver, StatePersistingObserver
    from drt.state.dlq import LocalDlqStore
    from drt.state.manager import LocalStateManager, SyncState

    stop_event = threading.Event()

    class _CancelledClient(FakeAiClient):
        def generate(self, request: AiRequest) -> AiOutcome:
            del request
            stop_event.set()
            return AiOutcome("delivery_unknown", error_category="cancelled")

    class _ReplaySource(_Source):
        def __init__(self) -> None:
            super().__init__([])
            self.runs = [[{"id": 1}], [{"id": 2, "updated_at": 1}]]

        def extract(
            self,
            query: str,
            config: BigQueryProfile,
            *,
            query_tags: dict[str, str] | None = None,
        ) -> Iterator[dict[str, Any]]:
            del query, config, query_tags
            run_index = min((self.extract_calls // 2), len(self.runs) - 1)
            self.extract_calls += 1
            yield from self.runs[run_index]

    sync = _sync(batch_size=1, **_ai(prompt="{{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"mode": "incremental", "cursor_field": "updated_at"}
            )
        }
    )
    state = LocalStateManager(tmp_path)
    state.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="0",
        )
    )
    dlq = LocalDlqStore(tmp_path)
    observer = CompositeObserver([StatePersistingObserver(state, None), DlqObserver(dlq)])
    source = _ReplaySource()
    destination = _Destination()

    first = run_sync(
        sync,
        source,
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=observer,
        stop_event=stop_event,
        ai_client=_CancelledClient(),
        allow_ai_execution=True,
    )

    assert first.interrupted is True
    assert destination.calls == []
    assert dlq.read(sync.name) == []
    saved = state.get_last_sync(sync.name)
    assert saved is not None and saved.last_cursor_value == "0"

    stop_event.clear()
    run_sync(
        sync,
        source,
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=observer,
        stop_event=stop_event,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={})),
        allow_ai_execution=True,
    )

    assert [row["id"] for call in destination.calls for row in call] == [2]
    saved = state.get_last_sync(sync.name)
    assert saved is not None and saved.last_cursor_value == "1"


def test_ai_fatal_error_stops_concurrent_calls_and_later_batches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import MagicMock

    from drt.ai import AiProviderError
    from drt.config.base import RateLimitConfig

    class _FatalConcurrentClient(FakeAiClient):
        def __init__(self) -> None:
            super().__init__()
            self.fatal_started = threading.Event()
            self.blocked_started = threading.Event()
            self.release = threading.Event()
            self.blocked_finished = threading.Event()
            self.calls: list[int] = []
            self._lock = threading.Lock()

        def generate(self, request: AiRequest) -> AiOutcome:
            row_id = int(request.prompt)
            with self._lock:
                self.calls.append(row_id)
            if row_id == 0:
                self.fatal_started.set()
                self.blocked_started.wait(timeout=1)
                raise AiProviderError("fatal provider error", request_sent=True)
            self.fatal_started.wait(timeout=1)
            self.blocked_started.set()
            self.release.wait(timeout=2)
            self.blocked_finished.set()
            return AiOutcome("success", output={})

        def classify_error(self, error: BaseException, *, request_sent: bool) -> str:
            del error, request_sent
            return "fatal"

    sync = _sync(**_ai(batch_size=3, concurrency=2, prompt="{{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"rate_limit": RateLimitConfig(requests_per_second=0)}
            )
        }
    )
    client = _FatalConcurrentClient()
    observer = MagicMock()
    destination = _Destination()
    monkeypatch.setattr("drt.engine.sync._AI_CANCELLATION_GRACE_SECONDS", 0.01)

    started = time.monotonic()
    try:
        with pytest.raises(AiProviderError, match="fatal provider error"):
            run_sync(
                sync,
                _Source([{"id": 0}, {"id": 1}, {"id": 2}, {"id": 3}]),
                destination,
                BigQueryProfile(type="bigquery", project="p", dataset="d"),
                tmp_path,
                observer=observer,
                ai_client=client,
                allow_ai_execution=True,
            )
        assert time.monotonic() - started < 0.5
        assert client.blocked_started.is_set()
        assert not client.blocked_finished.is_set()
        assert any(
            thread.name.startswith("drt-ai-") and thread.daemon for thread in threading.enumerate()
        )
        assert destination.calls == []
    finally:
        client.release.set()
        assert client.blocked_finished.wait(timeout=1)

    assert set(client.calls) <= {0, 1}
    observer.on_sync_completed.assert_not_called()


@pytest.mark.parametrize("failure_kind", ["refusal", "provider"])
def test_ai_initiating_failure_survives_sibling_cancellation(
    tmp_path: Path, failure_kind: str
) -> None:
    from drt.config.base import RateLimitConfig

    class _FirstFailureClient(FakeAiClient):
        def __init__(self) -> None:
            super().__init__()
            self.started = [threading.Event() for _ in range(3)]
            self.failure_started = threading.Event()
            self.calls: list[int] = []
            self._lock = threading.Lock()

        def generate(self, request: AiRequest) -> AiOutcome:
            row_id = int(request.prompt)
            with self._lock:
                self.calls.append(row_id)
            self.started[row_id].set()
            if row_id == 0:
                assert all(event.wait(timeout=1) for event in self.started)
                self.failure_started.set()
                # Let sibling cancellations reach the result queue first.
                time.sleep(0.02)
                if failure_kind == "provider":
                    raise AiProviderError("call 1 fatal", request_sent=True)
                return AiOutcome("refusal", stop_reason="refusal")
            assert self.failure_started.wait(timeout=1)
            return AiOutcome("delivery_unknown", error_category="cancelled")

        def classify_error(self, error: BaseException, *, request_sent: bool) -> str:
            del error, request_sent
            return "fatal"

    sync = _sync(**_ai(batch_size=3, concurrency=3, prompt="{{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"rate_limit": RateLimitConfig(requests_per_second=0)}
            )
        }
    )
    client = _FirstFailureClient()
    source = _Source([{"id": 0}, {"id": 1}, {"id": 2}])
    destination = _Destination()

    if failure_kind == "provider":
        with pytest.raises(AiProviderError, match="call 1 fatal"):
            run_sync(
                sync,
                source,
                destination,
                BigQueryProfile(type="bigquery", project="p", dataset="d"),
                tmp_path,
                ai_client=client,
                allow_ai_execution=True,
            )
    else:
        result = run_sync(
            sync,
            source,
            destination,
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
        )
        assert result.failed == 1
        assert len(result.row_errors) == 1
        assert result.success == 0

    assert set(client.calls) == {0, 1, 2}
    assert destination.calls == []


def test_ai_row_failure_stops_waiting_for_blocked_provider(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.config.base import RateLimitConfig

    class _BlockedFailureClient(FakeAiClient):
        def __init__(self) -> None:
            super().__init__()
            self.failure_started = threading.Event()
            self.blocked_started = threading.Event()
            self.release = threading.Event()
            self.blocked_finished = threading.Event()

        def generate(self, request: AiRequest) -> AiOutcome:
            row_id = int(request.prompt)
            if row_id == 0:
                self.failure_started.set()
                assert self.blocked_started.wait(timeout=1)
                return AiOutcome("refusal")
            assert self.failure_started.wait(timeout=1)
            self.blocked_started.set()
            self.release.wait(timeout=2)
            self.blocked_finished.set()
            return AiOutcome("success", output={})

    sync = _sync(**_ai(batch_size=2, concurrency=2, prompt="{{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"rate_limit": RateLimitConfig(requests_per_second=0)}
            )
        }
    )
    client = _BlockedFailureClient()
    monkeypatch.setattr("drt.engine.sync._AI_CANCELLATION_GRACE_SECONDS", 0.05)

    started = time.monotonic()
    try:
        result = run_sync(
            sync,
            _Source([{"id": 0}, {"id": 1}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
        )
        assert time.monotonic() - started < 0.5
        # The in-flight row is now retained as delivery-unknown instead of
        # being silently cancelled when the first row fails.
        assert result.failed == 2
        assert client.blocked_started.is_set()
        assert not client.blocked_finished.is_set()
    finally:
        client.release.set()
        assert client.blocked_finished.wait(timeout=1)


def test_ai_watermark_clamp_does_not_retain_full_cursor_history(tmp_path: Path) -> None:
    from drt.config.base import RateLimitConfig
    from drt.engine.observer import StatePersistingObserver
    from drt.state.manager import StateManager, SyncState

    row_count = 200_000

    class _LargeSource:
        def extract(
            self,
            query: str,
            config: BigQueryProfile,
            *,
            query_tags: dict[str, str] | None = None,
        ) -> Iterator[dict[str, Any]]:
            del query, config, query_tags
            yield from ({"id": index, "updated_at": f"{index:06d}"} for index in range(row_count))

    class _DiscardingDestination(_Destination):
        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            del config, sync_options
            self.loaded = getattr(self, "loaded", 0) + len(records)
            return SyncResult(success=len(records))

    class _OneFailureClient(FakeAiClient):
        def render_request(self, config: Any, prompt: str) -> AiRequest:
            return AiRequest(config.model, prompt, config.output_schema)

        def generate(self, request: AiRequest) -> AiOutcome:
            self.generated += 1
            return (
                AiOutcome("refusal")
                if request.prompt == "100000"
                else AiOutcome("success", output={})
            )

    sync = _sync(
        **_ai(
            batch_size=1000,
            concurrency=1,
            max_rows=row_count,
            max_input_tokens=row_count,
            prompt="{{ row.id }}",
        )
    )
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={
                    "mode": "incremental",
                    "cursor_field": "updated_at",
                    "on_error": "skip",
                    "rate_limit": RateLimitConfig(requests_per_second=0),
                }
            )
        }
    )
    state_manager = StateManager(tmp_path)
    state_manager.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="000000",
        )
    )
    destination = _DiscardingDestination()
    client = _OneFailureClient(estimated_tokens=1)

    tracemalloc.start()
    try:
        result = run_sync(
            sync,
            _LargeSource(),
            destination,
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            state_manager=state_manager,
            observer=StatePersistingObserver(state_manager, None),
            ai_client=client,
            allow_ai_execution=True,
        )
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert result.failed == 1
    assert destination.loaded == row_count - 1
    assert peak < 50 * 1024 * 1024


def test_ai_rejects_replace_mode_before_execution() -> None:
    with pytest.raises(ValueError, match=r"sync\.ai.*sync\.mode: replace"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.invalid"},
                "sync": {"mode": "replace", "ai": _ai()},
            }
        )


@pytest.mark.parametrize("mode", ["replace", "mirror"])
def test_ai_rejects_destructive_modes_before_execution(mode: str) -> None:
    with pytest.raises(ValueError, match=rf"sync\.ai.*sync\.mode: {mode}"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.invalid"},
                "sync": {"mode": mode, "ai": _ai()},
            }
        )


@pytest.mark.parametrize("mutation", ["replace", "mirror"])
def test_engine_rechecks_ai_compatibility_after_model_copy(tmp_path: Path, mutation: str) -> None:
    base = _sync(**_ai(on_failure="deliver_without_ai"))
    ai = base.sync.ai
    assert ai is not None
    sync = base.model_copy(
        update={
            "sync": base.sync.model_copy(
                update={
                    "mode": mutation,
                    "ai": ai.model_copy(update={"on_failure": "deliver_without_ai"}),
                }
            ),
        }
    )
    source = _Source([{"id": 1, "name": "Ada"}])
    client = FakeAiClient()
    with pytest.raises(ValueError, match=r"sync\.ai cannot be combined"):
        run_sync(
            sync,
            source,
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
        )

    assert source.extract_calls == 0
    assert client.generated == 0


def test_engine_rejects_unsupported_deliver_without_ai_destination_after_model_copy(
    tmp_path: Path,
) -> None:
    base = _sync(**_ai())
    ai = base.sync.ai
    assert ai is not None
    sync = base.model_copy(
        update={
            "sync": base.sync.model_copy(
                update={"ai": ai.model_copy(update={"on_failure": "deliver_without_ai"})}
            )
        }
    )

    with pytest.raises(ValueError, match="deliver_without_ai.*destination type"):
        run_sync(
            sync,
            _Source([{"id": 1}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=FakeAiClient(estimated_tokens=1),
            allow_ai_execution=True,
        )


def test_engine_rejects_deliver_if_with_deliver_without_ai_after_model_copy(
    tmp_path: Path,
) -> None:
    base = _sync(**_ai())
    ai = base.sync.ai
    assert ai is not None
    sync = base.model_copy(
        update={
            "sync": base.sync.model_copy(
                update={
                    "ai": ai.model_copy(
                        update={
                            "on_failure": "deliver_without_ai",
                            "deliver_if": AiDeliverIfConfig(path="label", equals="keep"),
                        }
                    )
                }
            )
        }
    )
    source = _Source([{"id": 1}])
    client = FakeAiClient()

    with pytest.raises(ValueError, match="deliver_if.*deliver_without_ai"):
        run_sync(
            sync,
            source,
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
        )

    assert source.extract_calls == 0
    assert client.generated == 0


def test_engine_rejects_output_columns_with_deliver_without_ai_after_model_copy(
    tmp_path: Path,
) -> None:
    base = _sync(**_ai())
    ai = base.sync.ai
    assert ai is not None
    sync = base.model_copy(
        update={
            "sync": base.sync.model_copy(
                update={
                    "ai": ai.model_copy(
                        update={
                            "on_failure": "deliver_without_ai",
                            "output_columns": {"label": "ai_label"},
                        }
                    )
                }
            )
        }
    )
    source = _Source([{"id": 1}])
    client = FakeAiClient()

    with pytest.raises(ValueError, match="output_columns.*deliver_without_ai"):
        run_sync(
            sync,
            source,
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
        )

    assert source.extract_calls == 0
    assert client.generated == 0


def test_ai_rejects_incremental_append_only_destination() -> None:
    with pytest.raises(ValueError, match=r"destination\.mode: insert.*upsert_key"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {
                    "type": "bigquery",
                    "project": "p",
                    "dataset": "d",
                    "table": "target",
                    "mode": "insert",
                },
                "sync": {
                    "mode": "incremental",
                    "cursor_field": "updated_at",
                    "ai": _ai(),
                },
            }
        )


def test_ai_batch_rejects_append_only_destination() -> None:
    with pytest.raises(ValueError, match=r"mode: batch.*destination\.mode: insert"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {
                    "type": "bigquery",
                    "project": "p",
                    "dataset": "d",
                    "table": "target",
                    "mode": "insert",
                },
                "sync": {"ai": _ai(mode="batch")},
            }
        )


def test_ai_batch_rejects_non_sql_destination() -> None:
    with pytest.raises(ValueError, match="explicitly allowlisted SQL destination"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {"type": "rest_api", "url": "https://example.invalid"},
                "sync": {"ai": _ai(mode="batch")},
            }
        )


def test_ai_batch_allowlist_excludes_mysql_and_keeps_only_keyed_sql_paths() -> None:
    from drt.config.sync_options import _AI_BATCH_REPLAY_SAFE_DESTINATIONS

    assert _AI_BATCH_REPLAY_SAFE_DESTINATIONS == frozenset(
        {"postgres", "duckdb", "snowflake", "bigquery", "databricks", "sqlserver"}
    )


def test_ai_batch_rejects_mysql_even_with_upsert_key() -> None:
    with pytest.raises(ValueError, match="explicitly allowlisted SQL destination"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {
                    "type": "mysql",
                    "host": "localhost",
                    "dbname": "target",
                    "table": "users",
                    "upsert_key": ["id"],
                },
                "sync": {"ai": _ai(mode="batch")},
            }
        )


def test_ai_batch_rejects_sync_hooks_during_config_validation() -> None:
    with pytest.raises(ValueError, match=r"sync\.ai mode: batch.*sync\.hooks"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {
                    "type": "duckdb",
                    "database": "target.duckdb",
                    "table": "users",
                    "mode": "merge",
                    "upsert_key": ["id"],
                },
                "sync": {
                    "ai": _ai(mode="batch"),
                    "hooks": {"pre_extract": [{"sql": "SELECT 1"}]},
                },
            }
        )


def test_ai_batch_rejects_sync_hooks_before_source_extraction() -> None:
    sync = _sync(**_ai(mode="batch"))
    sync.sync.hooks = SyncHooksConfig(pre_extract=[HookStatement(sql="SELECT 1")])
    source = _Source([{"id": 1}])
    client = _BatchCapableFakeAiClient()

    with pytest.raises(ValueError, match=r"sync\.ai mode: batch.*sync\.hooks"):
        run_sync(
            sync,
            source,
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            Path("."),
            ai_client=client,
            allow_ai_execution=True,
            ai_entry_point="run",
        )

    assert source.extract_calls == 0


def test_ai_batch_rejects_project_run_hooks_before_source_extraction() -> None:
    sync = _sync(**_ai(mode="batch"))
    project = ProjectConfig.model_validate(
        {"name": "demo", "on_run_start": [{"sql": "INSERT INTO audit VALUES (1)"}]}
    )
    source = _Source([{"id": 1}])
    client = _BatchCapableFakeAiClient()

    with pytest.raises(ValueError, match=r"sync\.hooks or project run hooks"):
        run_sync(
            sync,
            source,
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            Path("."),
            ai_client=client,
            allow_ai_execution=True,
            ai_entry_point="run",
            project=project,
            allow_project_run_hooks=True,
        )

    assert source.extract_calls == 0


def test_ai_batch_accepts_only_keyed_merge_sql_destination() -> None:
    config = SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {
                "type": "duckdb",
                "database": "target.duckdb",
                "table": "users",
                "mode": "merge",
                "upsert_key": ["id"],
            },
            "sync": {"ai": _ai(mode="batch")},
        }
    )
    assert config.destination.type == "duckdb"


def test_ai_batch_rejects_clickhouse_replacing_merge_as_not_proven_idempotent() -> None:
    with pytest.raises(ValueError, match="explicitly allowlisted SQL destination"):
        SyncConfig.model_validate(
            {
                "name": "enrich",
                "model": "SELECT 1",
                "destination": {
                    "type": "clickhouse",
                    "host": "localhost",
                    "database": "default",
                    "table": "users",
                    "upsert_key": ["id"],
                },
                "sync": {"ai": _ai(mode="batch")},
            }
        )


def test_ai_batch_rejects_non_run_entry_point_before_extraction_or_provider_call(
    tmp_path: Path,
) -> None:
    source = _Source([{"id": 1}])
    client = FakeAiClient()
    with pytest.raises(ValueError, match="supported only by `drt run`"):
        run_sync(
            _sync(**_ai(mode="batch")),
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


def test_ai_batch_rejects_library_entry_point_before_provider_call(tmp_path: Path) -> None:
    from drt.state.ai import LocalAiCacheStore

    with pytest.raises(ValueError, match="supported only by `drt run`"):
        run_sync(
            _sync(**_ai(mode="batch")),
            _Source([{"id": 1}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            False,
            ai_cache=LocalAiCacheStore(tmp_path),
            ai_client=_BatchCapableFakeAiClient(),
            allow_ai_execution=True,
        )


def test_ai_batch_rejects_state_without_atomic_sidecar_before_provider_call(
    tmp_path: Path,
) -> None:
    with pytest.raises(ValueError, match="atomic AI sidecar"):
        run_sync(
            _sync(**_ai(mode="batch")),
            _Source([{"id": 1}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            False,
            state_manager=object(),
            ai_client=_BatchCapableFakeAiClient(),
            allow_ai_execution=True,
            ai_entry_point="run",
        )


def test_ai_batch_rejects_exact_replay_before_setup(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="batch cannot be used with apply --exact"):
        run_sync(
            _sync(**_ai(mode="batch")),
            _Source([{"id": 1}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            False,
            exact=True,
            allow_ai_execution=True,
        )


def test_anthropic_adapter_contract_and_client_factory() -> None:
    sync = _sync(**_ai())
    config = sync.sync.ai
    assert config is not None

    class _Messages:
        def count_tokens(self, **kwargs: Any) -> Any:
            payload = repr(sorted(kwargs.items()))
            return SimpleNamespace(input_tokens=max(1, len(payload)))

        def create(self, **kwargs: Any) -> Any:
            del kwargs
            return SimpleNamespace(
                stop_reason="end_turn",
                content=[SimpleNamespace(type="text", text='{"label":"ok"}')],
                usage=SimpleNamespace(input_tokens=1, output_tokens=1),
            )

    adapter = AnthropicAdapter(client=SimpleNamespace(messages=_Messages()))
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
    assert adapter.generate(request).kind == "success"
    assert isinstance(get_ai_client(config), AnthropicAdapter)


def test_ai_factory_builds_the_claude_code_adapter() -> None:
    from drt.ai.providers.claude_code import ClaudeCodeAdapter
    from drt.config.ai import AiConfig

    config = AiConfig.model_validate(
        {
            "provider": "claude_code",
            "enabled": True,
            "acknowledge_experimental": True,
            "binary": "claude",
            "prompt": "x",
            "output_schema": {"type": "object"},
        }
    )
    assert isinstance(get_ai_client(config), ClaudeCodeAdapter)


def test_anthropic_adapter_uses_structured_output_and_stable_prefix_cache() -> None:
    sync = _sync(**_ai(prompt_cache=True, max_output_tokens=23))
    config = sync.sync.ai
    assert config is not None
    calls: dict[str, Any] = {}

    class _Messages:
        def count_tokens(self, **kwargs: Any) -> Any:
            calls["count_tokens"] = kwargs
            return SimpleNamespace(input_tokens=4)

        def create(self, **kwargs: Any) -> Any:
            calls["create"] = kwargs
            return SimpleNamespace(
                stop_reason="end_turn",
                content=[SimpleNamespace(type="text", text='{"label":"ok"}')],
                usage=SimpleNamespace(input_tokens=4, output_tokens=2),
            )

    adapter = AnthropicAdapter(client=SimpleNamespace(messages=_Messages()))
    request = adapter.render_request(config, "masked row")
    assert request.system_prompt
    assert adapter.estimate_tokens(request) == 4
    assert adapter.generate(request).kind == "success"

    count_kwargs = calls["count_tokens"]
    create_kwargs = calls["create"]
    assert count_kwargs["output_config"] == {
        "format": {"type": "json_schema", "schema": config.output_schema}
    }
    assert create_kwargs["max_tokens"] == 23
    assert create_kwargs["output_config"] == count_kwargs["output_config"]
    assert create_kwargs["system"][0]["cache_control"] == {"type": "ephemeral"}
    assert create_kwargs["messages"] == [{"role": "user", "content": "masked row"}]


@pytest.mark.parametrize("stop_reason", ["max_tokens", "model_context_window_exceeded"])
def test_anthropic_adapter_maps_truncated_stop_reasons_to_invalid_output(
    stop_reason: str,
) -> None:
    adapter = AnthropicAdapter(
        client=SimpleNamespace(
            messages=SimpleNamespace(
                create=lambda **kwargs: SimpleNamespace(
                    stop_reason=stop_reason,
                    content=[],
                    usage=SimpleNamespace(input_tokens=1, output_tokens=2),
                )
            )
        )
    )
    outcome = adapter.generate(AiRequest("model", "prompt", {"type": "object"}))
    assert outcome.kind == "invalid_output"
    assert outcome.error_category == "invalid_output"
    assert outcome.stop_reason == stop_reason


def test_anthropic_adapter_maps_invalid_json_and_refusal_without_exposing_text() -> None:
    for stop_reason, text in [("end_turn", "not-json"), ("refusal", "secret refusal")]:

        def create_response(
            **kwargs: Any,
        ) -> Any:
            del kwargs
            return SimpleNamespace(
                stop_reason=stop_reason,
                content=[SimpleNamespace(type="text", text=text)],
            )

        adapter = AnthropicAdapter(
            client=SimpleNamespace(messages=SimpleNamespace(create=create_response))
        )
        outcome = adapter.generate(AiRequest("model", "secret prompt", {"type": "object"}))
        assert outcome.kind == ("refusal" if stop_reason == "refusal" else "invalid_output")
        assert "secret" not in repr(outcome)


def test_anthropic_adapter_honours_retry_after_and_delivery_unknown_boundary() -> None:
    class _RateLimitError(Exception):
        status_code = 429
        response = SimpleNamespace(headers={"Retry-After": "3"})

    class _Messages:
        def create(self, **kwargs: Any) -> Any:
            raise _RateLimitError()

    adapter = AnthropicAdapter(client=SimpleNamespace(messages=_Messages()))
    outcome = adapter.generate(AiRequest("model", "prompt", {"type": "object"}))
    assert outcome.kind == "retryable"
    assert outcome.error_category == "rate_limit"
    assert outcome.retry_after_seconds == 3
    assert adapter.classify_error(_RateLimitError(), request_sent=False) == "retryable"
    assert adapter.classify_error(_RateLimitError(), request_sent=True) == "retryable"
    assert adapter.classify_error(RuntimeError(), request_sent=True) == "delivery_unknown"


def test_anthropic_adapter_treats_only_proven_connect_failures_as_pre_send() -> None:
    class _ApiConnectionError(Exception):
        pass

    def client_for(cause: BaseException) -> AnthropicAdapter:
        error = _ApiConnectionError("connection failed")
        error.__cause__ = cause
        return AnthropicAdapter(
            client=SimpleNamespace(
                messages=SimpleNamespace(create=lambda **kwargs: (_ for _ in ()).throw(error))
            )
        )

    request = AiRequest("model", "prompt", {})
    for cause in (httpx.ConnectError("dns/refused"), httpx.ConnectTimeout("connect timeout")):
        assert client_for(cause).generate(request).kind == "retryable"
    assert client_for(httpx.ReadError("after connect")).generate(request).kind == (
        "delivery_unknown"
    )
    assert (
        AnthropicAdapter(
            client=SimpleNamespace(
                messages=SimpleNamespace(
                    create=lambda **kwargs: (_ for _ in ()).throw(_ApiConnectionError("unknown"))
                )
            )
        )
        .generate(request)
        .kind
        == "delivery_unknown"
    )


def test_anthropic_pre_send_marker_and_token_counting_provider_error() -> None:
    from drt.ai.providers.anthropic import _pre_send_connection_failure

    marked = RuntimeError("not sent")
    marked.request_sent = False  # type: ignore[attr-defined]
    assert _pre_send_connection_failure(marked) is True

    class _Messages:
        def count_tokens(self, **kwargs: Any) -> Any:
            del kwargs
            raise AiProviderError("already classified", request_sent=True)

    adapter = AnthropicAdapter(client=SimpleNamespace(messages=_Messages()))
    with pytest.raises(AiProviderError, match="already classified"):
        adapter.estimate_tokens(AiRequest("model", "prompt", {}))


def test_anthropic_render_request_rejects_missing_model() -> None:
    from drt.config.ai import AiConfig

    config = AiConfig.model_construct(model=None)
    with pytest.raises(ValueError, match="sync.ai.model is required"):
        AnthropicAdapter().render_request(config, "prompt")


def test_anthropic_error_scrubber_removes_literal_and_common_key_forms() -> None:
    from drt.ai.providers.anthropic import _scrub_error_text

    text = _scrub_error_text(
        "api_key=literal-key Authorization: Bearer bearer-value sk-ant-api-value",
        "literal-key",
    )
    assert "literal-key" not in text
    assert "bearer-value" not in text
    assert "sk-ant-api-value" not in text


def test_anthropic_adapter_classifies_client_errors_by_status() -> None:
    class _BadRequestError(Exception):
        status_code = 422

    adapter = AnthropicAdapter(client=object())
    assert adapter.classify_error(_BadRequestError("secret"), request_sent=True) == "fatal"
    assert adapter.classify_error(_BadRequestError("secret"), request_sent=False) == "retryable"


@pytest.mark.parametrize("status_code", [400, 401, 403, 404])
def test_anthropic_http_configuration_errors_abort_run_without_row_dlq(
    status_code: int, tmp_path: Path
) -> None:
    from unittest.mock import MagicMock

    class _HttpError(Exception):
        def __init__(self) -> None:
            super().__init__("provider secret must not escape")
            self.status_code = status_code

    class _Messages:
        create_calls = 0

        def count_tokens(self, **kwargs: Any) -> Any:
            del kwargs
            return SimpleNamespace(input_tokens=1)

        def create(self, **kwargs: Any) -> Any:
            del kwargs
            self.create_calls += 1
            raise _HttpError()

    messages = _Messages()
    observer = MagicMock()
    with pytest.raises(AiProviderError, match="request rejected"):
        run_sync(
            _sync(**_ai(batch_size=1, concurrency=1, prompt="classify {{ row.id }}")),
            _Source([{"id": 1}, {"id": 2}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            observer=observer,
            ai_client=AnthropicAdapter(client=SimpleNamespace(messages=messages)),
            allow_ai_execution=True,
        )

    assert messages.create_calls == 1
    observer.on_records_failed.assert_not_called()


def test_ai_limiter_shares_quota_across_credential_env_names() -> None:
    from drt.config.base import RateLimitConfig
    from drt.destinations.rate_limiter import _reset_limiter_registry
    from drt.engine.sync import _ai_limiter

    first = _sync(**_ai(auth={"api_key_env": "FIRST_KEY"})).sync.ai
    second = _sync(**_ai(auth={"api_key_env": "SECOND_KEY"})).sync.ai
    assert first is not None
    assert second is not None
    options = SyncOptions(rate_limit=RateLimitConfig(requests_per_second=1))
    _reset_limiter_registry()
    try:
        assert _ai_limiter(first, options) is _ai_limiter(second, options)
    finally:
        _reset_limiter_registry()


def test_anthropic_adapter_maps_unknown_and_missing_response_content() -> None:
    for stop_reason in ("tool_use", None):
        adapter = AnthropicAdapter(
            client=SimpleNamespace(
                messages=SimpleNamespace(
                    create=lambda **kwargs: SimpleNamespace(
                        stop_reason=stop_reason,
                        content=[SimpleNamespace(type="tool_use")],
                        usage=SimpleNamespace(input_tokens=2, output_tokens=3),
                    )
                )
            )
        )
        outcome = adapter.generate(AiRequest("model", "prompt", {"type": "object"}))
        assert outcome.kind == "invalid_output"
        assert outcome.error_category == "invalid_output"
        assert outcome.stop_reason == stop_reason

    adapter = AnthropicAdapter(
        client=SimpleNamespace(
            messages=SimpleNamespace(
                create=lambda **kwargs: SimpleNamespace(
                    stop_reason="end_turn",
                    content=[SimpleNamespace(type="tool_use")],
                    usage=SimpleNamespace(input_tokens=2, output_tokens=3),
                )
            )
        )
    )
    outcome = adapter.generate(AiRequest("model", "prompt", {"type": "object"}))
    assert outcome.kind == "invalid_output"
    assert outcome.error_category == "invalid_output"


@pytest.mark.parametrize("text", ["[]", '{"label": 7}'])
def test_anthropic_adapter_rejects_non_object_and_schema_invalid_json(text: str) -> None:
    adapter = AnthropicAdapter(
        client=SimpleNamespace(
            messages=SimpleNamespace(
                create=lambda **kwargs: SimpleNamespace(
                    stop_reason="end_turn",
                    content=[SimpleNamespace(type="text", text=text)],
                    usage=SimpleNamespace(input_tokens=1, output_tokens=1),
                )
            )
        )
    )
    outcome = adapter.generate(
        AiRequest(
            "model",
            "prompt",
            {"type": "object", "properties": {"label": {"type": "string"}}},
        )
    )
    assert outcome.kind == "invalid_output"
    assert outcome.error_category == "invalid_output"


def test_anthropic_sdk_loader_and_client_setup_are_safe(monkeypatch: pytest.MonkeyPatch) -> None:
    import drt.ai.providers.anthropic as anthropic_provider

    class _SdkClient:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    sdk = SimpleNamespace(Anthropic=_SdkClient)
    monkeypatch.setitem(sys.modules, "anthropic", sdk)
    assert anthropic_provider._load_sdk() is sdk
    client = anthropic_provider._build_sdk_client(sdk, "test-key", "ANTHROPIC_API_KEY")
    assert client.kwargs == {"api_key": "test-key", "max_retries": 0}

    class _BrokenSdkClient:
        def __init__(self, **kwargs: Any) -> None:
            del kwargs
            raise RuntimeError("credential leaked by SDK")

    with pytest.raises(RuntimeError, match="client setup failed") as error:
        anthropic_provider._build_sdk_client(
            SimpleNamespace(Anthropic=_BrokenSdkClient), "test-key", "ANTHROPIC_API_KEY"
        )
    assert "credential leaked" not in str(error.value)


def test_anthropic_sdk_loader_reraises_unrelated_missing_modules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_import = builtins.__import__

    def import_with_unrelated_missing_module(
        name: str,
        globals: dict[str, Any] | None = None,
        locals: dict[str, Any] | None = None,
        fromlist: tuple[str, ...] = (),
        level: int = 0,
    ) -> Any:
        if name == "anthropic":
            raise ModuleNotFoundError("dependency absent", name="some_sdk_dependency")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", import_with_unrelated_missing_module)
    import drt.ai.providers.anthropic as anthropic_provider

    with pytest.raises(ModuleNotFoundError, match="dependency absent"):
        anthropic_provider._load_sdk()


def test_anthropic_adapter_resolves_a_fake_sdk_for_all_operations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, Any]] = []

    class _Messages:
        def count_tokens(self, **kwargs: Any) -> Any:
            calls.append(kwargs)
            return SimpleNamespace(input_tokens=8)

        def create(self, **kwargs: Any) -> Any:
            calls.append(kwargs)
            return SimpleNamespace(
                stop_reason="end_turn",
                content=[SimpleNamespace(type="text", text='{"label":"ok"}')],
                usage=SimpleNamespace(input_tokens=1, output_tokens=1),
            )

    class _SdkClient:
        def __init__(self, **kwargs: Any) -> None:
            assert kwargs == {"api_key": "test-key", "max_retries": 0}
            self.messages = _Messages()

    sdk = SimpleNamespace(Anthropic=_SdkClient)
    monkeypatch.setitem(sys.modules, "anthropic", sdk)
    monkeypatch.setenv("DRT_TEST_ANTHROPIC_KEY", "test-key")

    config = _sync(**_ai(auth={"api_key_env": "DRT_TEST_ANTHROPIC_KEY"})).sync.ai
    assert config is not None
    request = AnthropicAdapter().render_request(config, "prompt")
    adapter = AnthropicAdapter()
    adapter.ensure_available(config)
    assert adapter._client_for(config).messages is not None
    assert adapter._client_for_configless(request).messages is not None
    assert adapter._client_for_request(request).messages is not None
    assert adapter.estimate_tokens(request) == 8
    assert adapter.generate(request).kind == "success"
    assert len(calls) == 2

    injected = AnthropicAdapter(client=object())
    injected.ensure_available(config)
    assert injected._client_for(config) is injected.client


@pytest.mark.parametrize("exception", [ImportError("setup"), RuntimeError("setup")])
def test_anthropic_token_counting_preserves_setup_errors(exception: BaseException) -> None:
    class _Messages:
        def count_tokens(self, **kwargs: Any) -> Any:
            del kwargs
            raise exception

    adapter = AnthropicAdapter(client=SimpleNamespace(messages=_Messages()))
    with pytest.raises(type(exception), match="setup"):
        adapter.estimate_tokens(AiRequest("model", "prompt", {}))


def test_anthropic_token_counting_redacts_sdk_errors_and_rejects_unsafe_counts() -> None:
    class _BrokenMessages:
        def count_tokens(self, **kwargs: Any) -> Any:
            del kwargs
            raise ValueError("secret token from provider")

    adapter = AnthropicAdapter(client=SimpleNamespace(messages=_BrokenMessages()))
    with pytest.raises(RuntimeError, match="refusing to spend model tokens") as error:
        adapter.estimate_tokens(AiRequest("model", "prompt", {}))
    assert "secret token" not in str(error.value)

    for input_tokens in (None, -1):
        invalid = AnthropicAdapter(
            client=SimpleNamespace(
                messages=SimpleNamespace(
                    count_tokens=lambda **kwargs: SimpleNamespace(input_tokens=input_tokens)
                )
            )
        )
        with pytest.raises(RuntimeError, match="no safe token estimate"):
            invalid.estimate_tokens(AiRequest("model", "prompt", {}))


def test_anthropic_token_counting_requires_the_request_key() -> None:
    adapter = AnthropicAdapter()
    with pytest.raises(RuntimeError, match="TOKEN_COUNT_KEY"):
        adapter.estimate_tokens(AiRequest("model", "prompt", {}, api_key_env="TOKEN_COUNT_KEY"))


def test_anthropic_generation_requires_the_request_key() -> None:
    adapter = AnthropicAdapter()
    with pytest.raises(RuntimeError, match="GENERATION_KEY"):
        adapter.generate(AiRequest("model", "prompt", {}, api_key_env="GENERATION_KEY"))


def test_anthropic_adapter_missing_optional_sdk_is_actionable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "anthropic", None)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-only-key")
    adapter = AnthropicAdapter()
    with pytest.raises(ImportError, match=r"drt-core\[ai\]"):
        adapter.generate(AiRequest("model", "prompt", {"type": "object"}))


def test_ai_prompt_preview_redacts_secrets_and_stays_bounded() -> None:
    preview = redact_prompt_preview(
        "contact ada@example.com at https://example.invalid and token=secret-value"
    )
    assert "ada@example.com" not in preview
    assert "https://example.invalid" not in preview
    assert "secret-value" not in preview
    assert len(redact_prompt_preview("x" * 20, max_chars=10)) == 10


def test_ai_execution_gate_rejects_unenabled_realtime_run() -> None:
    sync = _sync(**_ai())
    with pytest.raises(ValueError, match="not executed yet"):
        ensure_ai_execution_allowed(sync, dry_run=False, entrypoint="run")
    ensure_ai_execution_allowed(sync, dry_run=False, entrypoint="run", execution_enabled=True)


def test_anthropic_adapter_reads_only_the_configured_env_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DRT_TEST_ANTHROPIC_KEY", raising=False)
    config = _sync(**_ai(auth={"api_key_env": "DRT_TEST_ANTHROPIC_KEY"})).sync.ai
    assert config is not None
    with pytest.raises(RuntimeError, match="DRT_TEST_ANTHROPIC_KEY") as error:
        AnthropicAdapter().ensure_available(config)
    assert "secret" not in str(error.value).lower()


def test_anthropic_default_auth_does_not_read_openai_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "openai-only-key")
    config = _sync(**_ai(auth=AiAuthConfig())).sync.ai
    assert config is not None
    with pytest.raises(RuntimeError, match="ANTHROPIC_API_KEY"):
        AnthropicAdapter().ensure_available(config)


def test_ai_retry_policy_retries_only_retryable_outcomes() -> None:
    from drt.engine.sync import _generate_ai_with_policy

    class _Limiter:
        calls = 0

        def acquire(self) -> None:
            self.calls += 1

    class _Adapter:
        def __init__(self, outcomes: list[AiOutcome]) -> None:
            self.outcomes = iter(outcomes)
            self.calls = 0

        def generate(self, request: AiRequest) -> AiOutcome:
            del request
            self.calls += 1
            return next(self.outcomes)

        def report_usage(self, usage: AiUsage) -> None:
            del usage

    retry = SimpleNamespace(
        max_attempts=2,
        initial_backoff=0,
        backoff_multiplier=2,
        max_backoff=0,
    )
    adapter = _Adapter(
        [AiOutcome("retryable", error_category="rate_limit"), AiOutcome("success", output={})]
    )
    limiter = _Limiter()
    outcome = _generate_ai_with_policy(adapter, AiRequest("m", "p", {}), retry, limiter)
    assert outcome.kind == "success"
    assert outcome.attempts == 2
    assert adapter.calls == limiter.calls == 2

    unknown_adapter = _Adapter([AiOutcome("delivery_unknown")])
    unknown = _generate_ai_with_policy(unknown_adapter, AiRequest("m", "p", {}), retry, _Limiter())
    assert unknown.kind == "delivery_unknown"
    assert unknown_adapter.calls == 1


def test_ai_token_counting_uses_the_limiter_and_retry_policy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from drt.engine.sync import _estimate_ai_tokens_with_policy

    class _Limiter:
        def __init__(self) -> None:
            self.calls = 0

        def acquire(self) -> None:
            self.calls += 1

    class _Adapter:
        def __init__(self) -> None:
            self.calls = 0

        def estimate_tokens(self, request: AiRequest) -> int:
            del request
            self.calls += 1
            if self.calls == 1:
                raise AiProviderError("temporary", request_sent=False)
            return 3

        def classify_error(self, error: BaseException, *, request_sent: bool) -> str:
            assert isinstance(error, AiProviderError)
            assert request_sent is False
            return "retryable"

    monkeypatch.setattr("drt.engine.sync.time.sleep", lambda _: None)
    retry = SimpleNamespace(
        max_attempts=2,
        initial_backoff=1,
        backoff_multiplier=2,
        max_backoff=10,
    )
    limiter = _Limiter()
    adapter = _Adapter()
    assert _estimate_ai_tokens_with_policy(adapter, AiRequest("m", "p", {}), retry, limiter) == 3
    assert adapter.calls == limiter.calls == 2


@pytest.mark.parametrize("failure", ["import", "setup", "fatal"])
def test_ai_token_estimation_marks_provider_failures(failure: str) -> None:
    from drt.engine.sync import _estimate_ai_tokens_with_policy

    class _Limiter:
        def acquire(self) -> None:
            return None

    class _Adapter:
        def estimate_tokens(self, request: AiRequest) -> int:
            del request
            if failure == "import":
                raise ImportError("provider import canary")
            if failure == "setup":
                raise RuntimeError("provider setup canary")
            raise AiProviderError("provider fatal canary", request_sent=True, status_code=400)

        def classify_error(self, error: BaseException, *, request_sent: bool) -> str:
            assert isinstance(error, AiProviderError)
            assert request_sent is True
            return "fatal"

    retry = SimpleNamespace(
        max_attempts=1,
        initial_backoff=0,
        backoff_multiplier=2,
        max_backoff=0,
    )
    with pytest.raises((ImportError, RuntimeError, AiProviderError)) as raised:
        _estimate_ai_tokens_with_policy(_Adapter(), AiRequest("m", "p", {}), retry, _Limiter())
    assert getattr(raised.value, "_drt_ai_provider_exception", False) is True


def test_ai_execution_guards_are_enforced_against_the_generation_extraction(
    tmp_path: Path,
) -> None:
    class _ChangingSource(_Source):
        def extract(
            self,
            query: str,
            config: BigQueryProfile,
            *,
            query_tags: dict[str, str] | None = None,
        ) -> Iterator[dict[str, Any]]:
            del query, config, query_tags
            self.extract_calls += 1
            yield from ([{"id": 1}] if self.extract_calls == 1 else [{"id": 1}, {"id": 2}])

    for limits in ({"max_rows": 1}, {"max_input_tokens": 1}):
        source = _ChangingSource([])
        client = FakeAiClient(estimated_tokens=1)
        with pytest.raises(ValueError, match="during model execution"):
            run_sync(
                _sync(**_ai(batch_size=1, prompt="{{ row.id }}", **limits)),
                source,
                _Destination(),
                BigQueryProfile(type="bigquery", project="p", dataset="d"),
                tmp_path,
                ai_client=client,
                allow_ai_execution=True,
            )
        assert client.generated == 1


def test_ai_execution_is_bounded_and_preserves_row_order() -> None:
    from drt.config.base import RateLimitConfig
    from drt.engine.sync import _execute_ai_batch

    sync = _sync(**_ai(prompt="{{ row.id }}", concurrency=2))
    config = sync.sync.ai
    assert config is not None
    lock = threading.Lock()

    class _ConcurrentAdapter:
        def __init__(self) -> None:
            self.active = 0
            self.maximum = 0

        def render_request(self, config: Any, prompt: str) -> AiRequest:
            return AiRequest(config.model, prompt, config.output_schema)

        def generate(self, request: AiRequest) -> AiOutcome:
            del request
            with lock:
                self.active += 1
                self.maximum = max(self.maximum, self.active)
            time.sleep(0.02)
            with lock:
                self.active -= 1
            return AiOutcome("success", output={"ok": True})

        def report_usage(self, usage: AiUsage) -> None:
            del usage

        def classify_error(self, error: BaseException, *, request_sent: bool) -> str:
            del error, request_sent
            return "delivery_unknown"

    adapter = _ConcurrentAdapter()
    sync_options = sync.sync.model_copy(
        update={"rate_limit": RateLimitConfig(requests_per_second=0)}
    )
    successes, failures, cancelled = _execute_ai_batch(
        [{"id": index} for index in range(4)], config, adapter, sync_options
    )
    assert failures == []
    assert cancelled == []
    assert [row["id"] for row in successes] == [0, 1, 2, 3]
    assert adapter.maximum == 2


def test_ai_request_render_failure_stops_later_generation() -> None:
    from drt.engine.sync import _execute_ai_batch

    class _RenderFailingClient(FakeAiClient):
        def render_request(self, config: Any, prompt: str) -> AiRequest:
            if prompt == "fail":
                raise ValueError("request render failed")
            return super().render_request(config, prompt)

    sync = _sync(
        **_ai(
            on_failure="deliver_without_ai",
            prompt="{{ row.id }}",
            batch_size=2,
            concurrency=1,
        )
    )
    config = sync.sync.ai
    assert config is not None
    client = _RenderFailingClient()

    successes, failures, cancelled = _execute_ai_batch(
        [{"id": "fail"}, {"id": "later"}],
        config,
        client,
        SyncOptions(on_error="fail"),
    )

    assert successes == []
    assert [index for index, _, _ in failures] == [0]
    assert cancelled == []
    assert client.generated == 0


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
    assert get_ai_client(invalid).__class__.__name__ == "OpenAIAdapter"


@pytest.mark.parametrize("entrypoint", ["mcp", "serve", "plan", "apply", "retry"])
def test_ai_execution_is_fail_closed_for_all_other_entrypoints(entrypoint: str) -> None:
    with pytest.raises(ValueError, match="not executed yet|not executable"):
        ensure_ai_execution_allowed(_sync(**_ai()), dry_run=False, entrypoint=entrypoint)


@pytest.mark.parametrize("entrypoint", ["plan", "apply", "mcp", "serve", "retry"])
def test_ai_non_run_entrypoints_stay_fail_closed_even_when_dry(entrypoint: str) -> None:
    with pytest.raises(ValueError, match="not executed yet|not executable"):
        ensure_ai_execution_allowed(_sync(**_ai()), dry_run=True, entrypoint=entrypoint)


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


@pytest.mark.parametrize(
    ("staged", "stop_on", "delivered", "cursor"),
    [
        (True, 1, [], "0"),  # more rows to read: nothing uploaded, everything replayed
        (True, 2, [1, 2], "2"),  # last row in flight: extraction is complete, so it is delivered
        (False, 1, [1], "0"),  # delivered, but unread rows may hold a lower cursor
    ],
)
def test_shutdown_during_an_in_flight_call_keeps_the_paid_result(
    tmp_path: Path, staged: bool, stop_on: int, delivered: list[int], cursor: str
) -> None:
    from drt.engine.observer import StatePersistingObserver
    from drt.state.manager import LocalStateManager, SyncState

    stop_event = threading.Event()
    received: list[int] = []

    class _InFlightClient(FakeAiClient):
        def generate(self, request: AiRequest) -> AiOutcome:
            if int(request.prompt) == stop_on:
                stop_event.set()
            return AiOutcome("success", output={})

    class _Staged:
        def __init__(self) -> None:
            self.buffer: list[int] = []

        def reset_write_state(self, config: Any, sync_options: Any) -> None:
            self.buffer.clear()

        def stage(self, records: list[dict[str, Any]], config: Any, sync_options: Any) -> None:
            self.buffer.extend(row["id"] for row in records)

        def finalize(self, config: Any, sync_options: Any) -> SyncResult:
            received.extend(self.buffer)
            return SyncResult(success=len(self.buffer))

    class _Direct(_Destination):
        def load(self, records: list[dict[str, Any]], config: Any, sync_options: Any) -> SyncResult:
            received.extend(row["id"] for row in records)
            return SyncResult(success=len(records))

    sync = _sync(**_ai(batch_size=1, concurrency=1, prompt="{{ row.id }}"))
    sync = sync.model_copy(
        update={
            "sync": sync.sync.model_copy(
                update={"mode": "incremental", "cursor_field": "updated_at"}
            )
        }
    )
    state = LocalStateManager(tmp_path)
    state.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="0",
        )
    )

    result = run_sync(
        sync,
        _Source([{"id": 1, "updated_at": 1}, {"id": 2, "updated_at": 2}]),
        _Staged() if staged else _Direct(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=StatePersistingObserver(state, None),
        stop_event=stop_event,
        ai_client=_InFlightClient(),
        allow_ai_execution=True,
    )

    assert result.interrupted is True
    assert received == delivered
    saved = state.get_last_sync(sync.name)
    assert saved is not None and saved.last_cursor_value == cursor


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("mode", "batch", "mode: batch is supported only"),
        ("narrative", object(), "narrative"),
        ("provider", "claude_code", "claude_code"),
    ],
)
def test_engine_refuses_unsupported_fail_open_even_if_config_was_changed(
    tmp_path: Path, field: str, value: object, message: str
) -> None:
    sync = _sync(**_ai(on_failure="deliver_without_ai"))
    setattr(sync.sync.ai, field, value)
    client = FakeAiClient(estimated_tokens=1)

    with pytest.raises(ValueError, match=message):
        run_sync(
            sync,
            _Source([{"id": 1}]),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            ai_client=client,
            allow_ai_execution=True,
        )

    assert client.generated == 0
