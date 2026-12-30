"""Focused behavior tests for ADR 0028 static AI context blocks."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from drt.ai import FakeAiClient
from drt.ai.providers.anthropic import AnthropicAdapter
from drt.ai.providers.gemini import GeminiAdapter
from drt.ai.providers.openai import OpenAIAdapter
from drt.cli.output import print_dry_run_summary
from drt.config.ai import AiConfig, AiContextBlock
from drt.config.ai_prompt import (
    context_preamble,
    context_text_info,
    load_context_blocks,
    load_context_file,
)
from drt.config.credentials import BigQueryProfile
from drt.config.fingerprint import _prompt_file_digest, sync_fingerprints
from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
from drt.config.parser import _expand_sync_env_vars, expand_sync_vars, load_syncs, load_syncs_safe
from drt.config.profiles import ProfileConfigLike
from drt.destinations.base import SyncResult
from drt.engine.plan import canonical_sync_dump
from drt.engine.sync import _ai_request_fingerprint, run_sync


def _config(**overrides: Any) -> AiConfig:
    value: dict[str, Any] = {
        "provider": "anthropic",
        "model": "claude-test",
        "prompt": "classify {{ row.name }}",
        "output_schema": {
            "type": "object",
            "properties": {"label": {"type": "string"}},
            "required": ["label"],
            "additionalProperties": False,
        },
    }
    value.update(overrides)
    return AiConfig.model_validate(value)


def _sync(ai: dict[str, Any]) -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {"batch_size": 10, "ai": ai},
        }
    )


class _Source:
    def extract(
        self,
        query: str,
        config: ProfileConfigLike,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        del query, config, query_tags
        yield {"name": "Ada"}

    def test_connection(self, config: ProfileConfigLike) -> bool:
        del config
        return True


class _Destination:
    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del records, config, sync_options
        return SyncResult(success=1)


def test_context_is_ordered_system_content_for_all_supported_adapters() -> None:
    config = _config(
        context=[
            {"name": "first", "text": "FIRST"},
            {"name": "second", "text": "SECOND"},
        ]
    )
    expected = "[context:first]\nFIRST\n[/context:first]\n[context:second]\nSECOND"
    assert expected in context_preamble(config)
    for provider, adapter in (
        ("anthropic", AnthropicAdapter(client=object())),
        ("gemini", GeminiAdapter()),
        ("openai", OpenAIAdapter()),
    ):
        provider_config = config.model_copy(update={"provider": provider})
        request = adapter.render_request(provider_config, "ROW")
        assert request.system_prompt == context_preamble(provider_config)
        assert request.prompt == "ROW"


def test_context_names_are_unique_and_literal() -> None:
    with pytest.raises(ValueError, match="names must be unique"):
        _config(context=[{"name": "rules", "text": "a"}, {"name": "rules", "text": "b"}])
    for text in ("{{ row.name }}", "${CONTEXT}", "https://example.invalid/context"):
        with pytest.raises(ValueError, match="static|remote"):
            _config(context=[{"name": "rules", "text": text}])
    with pytest.raises(ValueError, match="exactly one"):
        _config(context=[{"name": "rules", "text": "a", "file": "rules.md"}])
    with pytest.raises(ValueError, match="must not be empty"):
        context_text_info("rules", "")
    with pytest.raises(ValueError, match="exceeds"):
        context_text_info("rules", "x" * (1024 * 1024 + 1))


def test_context_validator_handles_non_mapping_and_optional_sources() -> None:
    with pytest.raises(ValueError):
        AiContextBlock.model_validate("not a mapping")
    assert AiContextBlock._validate_literal_text(None) is None
    assert AiContextBlock._validate_file_shape(None) is None
    with pytest.raises(ValueError, match="text exceeds"):
        AiContextBlock._validate_literal_text("x" * (1024 * 1024 + 1))


def test_load_context_blocks_rejects_malformed_runtime_blocks(tmp_path: Path) -> None:
    cases = (
        (SimpleNamespace(text="rules"), "name must be a non-empty string"),
        (SimpleNamespace(name="rules"), "exactly one of text or file"),
        (SimpleNamespace(name="rules", text=42), "text must be a string"),
        (SimpleNamespace(name="rules", file=42), "file must be a string"),
    )
    for block, message in cases:
        with pytest.raises(ValueError, match=message):
            load_context_blocks(tmp_path, [block])


def test_load_context_blocks_rejects_stale_block_metadata_and_shape(tmp_path: Path) -> None:
    block = SimpleNamespace(name="rules", text="A", file=None)
    info = context_text_info("rules", "B")
    with pytest.raises(ValueError, match="block changed"):
        load_context_blocks(tmp_path, [block], expected=(info,))
    with pytest.raises(ValueError, match="block list changed"):
        load_context_blocks(tmp_path, [], expected=(info,))


def test_context_file_validation_rejects_traversal_and_symlinks(tmp_path: Path) -> None:
    (tmp_path / "syncs").mkdir()
    sync_path = tmp_path / "syncs" / "enrich.yml"
    sync_path.write_text(
        "name: enrich\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.invalid\n"
        "sync:\n"
        "  ai:\n"
        "    model: claude-test\n"
        "    prompt: classify\n"
        "    context:\n"
        "      - name: rules\n"
        "        file: ../rules.md\n"
        "    output_schema: {type: object}\n"
    )
    result = load_syncs_safe(tmp_path)
    assert "traversal" in result.errors["enrich"][0]

    (tmp_path / "rules.md").write_text("private")
    (tmp_path / "safe").mkdir()
    (tmp_path / "safe" / "rules.md").symlink_to(tmp_path / "rules.md")
    sync_path.write_text(sync_path.read_text().replace("../rules.md", "safe/rules.md"))
    result = load_syncs_safe(tmp_path)
    assert "symlink" in result.errors["enrich"][0]
    (tmp_path / "safe" / "rules.md").unlink()
    (tmp_path / "safe" / "rules.md").write_text("reviewed")
    assert load_syncs_safe(tmp_path).syncs


def test_context_file_rejects_dynamic_content(tmp_path: Path) -> None:
    path = tmp_path / "rules.md"
    path.write_text("{{ row.name }}")
    with pytest.raises(ValueError, match="literal static content"):
        load_context_file(tmp_path, "rules.md")


def test_context_fingerprint_changes_on_order_name_and_content() -> None:
    base = _config(
        context=[
            {"name": "a", "text": "A"},
            {"name": "b", "text": "B"},
        ]
    )
    request = FakeAiClient().render_request(base, "ROW")
    first = _ai_request_fingerprint(base, request)
    for context in (
        [{"name": "b", "text": "B"}, {"name": "a", "text": "A"}],
        [{"name": "renamed", "text": "A"}, {"name": "b", "text": "B"}],
        [{"name": "a", "text": "CHANGED"}, {"name": "b", "text": "B"}],
    ):
        changed = _config(context=context)
        assert (
            _ai_request_fingerprint(changed, FakeAiClient().render_request(changed, "ROW")) != first
        )


def test_context_file_is_loaded_into_system_content_and_hash_changes(tmp_path: Path) -> None:
    path = tmp_path / "rules.md"
    path.write_text("FILE RULES", encoding="utf-8")
    config = _config(context=[{"name": "rules", "file": "rules.md"}])
    config._context_info = load_context_blocks(tmp_path, config.context)
    first = _ai_request_fingerprint(config, FakeAiClient().render_request(config, "ROW"))
    assert "FILE RULES" in context_preamble(config)
    path.write_text("CHANGED FILE RULES", encoding="utf-8")
    changed = _config(context=[{"name": "rules", "file": "rules.md"}])
    changed._context_info = load_context_blocks(tmp_path, changed.context)
    assert _ai_request_fingerprint(changed, FakeAiClient().render_request(changed, "ROW")) != first


def test_context_file_content_changes_state_modified_fingerprint(tmp_path: Path) -> None:
    (tmp_path / "syncs").mkdir()
    (tmp_path / "rules.md").write_text("A")
    (tmp_path / "syncs" / "enrich.yml").write_text(
        "name: enrich\nmodel: SELECT 1\ndestination:\n"
        "  type: rest_api\n  url: https://example.invalid\nsync:\n"
        "  ai:\n    model: claude-test\n    prompt: classify\n"
        "    context:\n      - name: rules\n        file: rules.md\n"
        "    output_schema: {type: object}\n"
    )
    before = sync_fingerprints(tmp_path)["enrich"]
    (tmp_path / "rules.md").write_text("B")
    assert sync_fingerprints(tmp_path)["enrich"] != before


def test_context_expansion_preserves_literal_blocks_in_both_parser_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DRT_CONTEXT_ENV", "expanded")
    context = [{"name": "rules", "text": "literal context"}]
    with_hooks: dict[str, Any] = {
        "name": "enrich",
        "model": "SELECT 1",
        "sync": {
            "ai": {"model": "{{ var('model_name') }}", "context": context},
            "hooks": {"on_run_start": ["SELECT '${DRT_CONTEXT_ENV}'"]},
        },
    }
    expanded = _expand_sync_env_vars(with_hooks)
    assert expanded["sync"]["ai"]["context"] == context
    assert expanded["sync"]["hooks"] == {"on_run_start": ["SELECT 'expanded'"]}

    rendered = expand_sync_vars(with_hooks, {"model_name": "claude-test"})
    assert rendered["sync"]["ai"]["context"] == context
    assert rendered["sync"]["ai"]["model"] == "claude-test"
    assert rendered["sync"]["hooks"] == with_hooks["sync"]["hooks"]

    without_hooks = {
        "name": "enrich",
        "model": "SELECT 1",
        "sync": {"ai": {"model": "{{ var('model_name') }}", "context": context}},
    }
    rendered_without_hooks = expand_sync_vars(without_hooks, {"model_name": "claude-test"})
    assert rendered_without_hooks["sync"]["ai"]["context"] == context
    assert rendered_without_hooks["sync"]["ai"]["model"] == "claude-test"


def test_narrative_prompt_file_is_preserved_by_both_parser_paths() -> None:
    narrative = {
        "prompt_file": "prompts/narrative.md",
        "output_schema": {"type": "object"},
        "order_by": ["report_week"],
        "key": "weekly-summary",
    }
    with_hooks: dict[str, Any] = {
        "name": "enrich",
        "model": "SELECT 1",
        "sync": {
            "ai": {"model": "{{ var('model_name') }}", "narrative": narrative},
            "hooks": {"on_run_start": ["SELECT 1"]},
        },
    }
    expanded = _expand_sync_env_vars(with_hooks)
    assert expanded["sync"]["ai"]["narrative"]["prompt_file"] == "prompts/narrative.md"

    rendered = expand_sync_vars(with_hooks, {"model_name": "claude-test"})
    assert rendered["sync"]["ai"]["model"] == "claude-test"
    assert rendered["sync"]["ai"]["narrative"]["prompt_file"] == "prompts/narrative.md"

    without_hooks: dict[str, Any] = {
        key: value for key, value in with_hooks.items() if key != "sync"
    }
    without_hooks["sync"] = {"ai": with_hooks["sync"]["ai"]}
    rendered_without_hooks = expand_sync_vars(without_hooks, {"model_name": "claude-test"})
    assert rendered_without_hooks["sync"]["ai"]["narrative"]["prompt_file"] == (
        "prompts/narrative.md"
    )


def test_context_file_is_loaded_by_normal_load_syncs(tmp_path: Path) -> None:
    (tmp_path / "syncs").mkdir()
    (tmp_path / "rules.md").write_text("RULES", encoding="utf-8")
    (tmp_path / "syncs" / "enrich.yml").write_text(
        "name: enrich\nmodel: SELECT 1\ndestination:\n"
        "  type: rest_api\n  url: https://example.invalid\nsync:\n"
        "  ai:\n    model: claude-test\n    prompt: classify\n"
        "    context:\n      - name: rules\n        file: rules.md\n"
        "    output_schema: {type: object}\n"
    )
    sync = load_syncs(tmp_path)[0]
    assert sync.sync.ai is not None
    assert sync.sync.ai._context_info[0].text == "RULES"


def test_context_fingerprint_returns_unavailable_for_malformed_dependencies(tmp_path: Path) -> None:
    base = {"sync": {"ai": {"context": [{"name": "rules", "text": "RULES"}]}}}
    assert _prompt_file_digest({"sync": {"ai": {"prompt_file": 42}}}, tmp_path) == "unavailable"
    assert (
        _prompt_file_digest({"sync": {"ai": {"prompt_file": "missing.md"}}}, tmp_path)
        == "unavailable"
    )
    assert (
        _prompt_file_digest({"sync": {"ai": {"context": "not-a-list"}}}, tmp_path) == "unavailable"
    )
    assert (
        _prompt_file_digest({"sync": {"ai": {"context": ["not-a-block"]}}}, tmp_path)
        == "unavailable"
    )
    assert _prompt_file_digest({"sync": {"ai": {"context": [{"text": "RULES"}]}}}, tmp_path) == (
        "unavailable"
    )
    assert (
        _prompt_file_digest(
            {"sync": {"ai": {"context": [{"name": "rules", "file": "missing.md"}]}}}, tmp_path
        )
        == "unavailable"
    )
    assert (
        _prompt_file_digest(
            {"sync": {"ai": {"context": [{"name": "rules", "value": "RULES"}]}}}, tmp_path
        )
        == "unavailable"
    )
    assert _prompt_file_digest(base, tmp_path)


def test_narrative_prompt_file_is_part_of_the_fingerprint(tmp_path: Path) -> None:
    prompt = tmp_path / "narrative.md"
    prompt.write_text("first", encoding="utf-8")
    data = {
        "sync": {
            "ai": {
                "narrative": {"prompt_file": "narrative.md"},
            }
        }
    }
    first = _prompt_file_digest(data, tmp_path)
    assert first is not None

    prompt.write_text("second", encoding="utf-8")
    assert _prompt_file_digest(data, tmp_path) != first
    assert (
        _prompt_file_digest({"sync": {"ai": {"narrative": {"prompt_file": 42}}}}, tmp_path)
        == "unavailable"
    )
    assert (
        _prompt_file_digest(
            {"sync": {"ai": {"narrative": {"prompt_file": "missing.md"}}}}, tmp_path
        )
        == "unavailable"
    )


def test_anthropic_context_and_prompt_cache_share_system_prompt() -> None:
    config = _config(
        prompt_cache=True,
        context=[{"name": "rules", "text": "RULES"}],
    )
    request = AnthropicAdapter(client=object()).render_request(config, "ROW")
    assert "[context:rules]" in request.system_prompt
    assert "Return exactly one JSON object" in request.system_prompt


def test_context_is_counted_in_uncached_token_guard(tmp_path: Path) -> None:
    ai = {
        "provider": "anthropic",
        "model": "claude-test",
        "prompt": "{{ row.name }}",
        "context": [{"name": "rules", "text": "static rules"}],
        "output_schema": {"type": "object"},
        "max_input_tokens": 2,
    }

    class _CountingClient(FakeAiClient):
        def estimate_tokens(self, request: Any) -> int:
            return len(request.system_prompt) + len(request.prompt)

    with pytest.raises(ValueError, match="max_input_tokens guard"):
        run_sync(
            _sync(ai),
            _Source(),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            ai_client=_CountingClient(),
        )


def test_context_metadata_and_plan_dump_never_contain_content(tmp_path: Path) -> None:
    secret = "DO NOT LEAK THIS STATIC CONTEXT"
    sync = _sync(
        {
            "provider": "anthropic",
            "model": "claude-test",
            "prompt": "{{ row.name }}",
            "context": [{"name": "rules", "text": secret}],
            "output_schema": {"type": "object"},
        }
    )
    result = run_sync(
        sync,
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        ai_client=FakeAiClient(estimated_tokens=1),
    )
    safe = json.dumps(result.ai_prompt_source)
    assert secret not in safe
    assert "rules" in safe
    assert hashlib.sha256(secret.encode()).hexdigest() in safe
    plan_dump = json.dumps(canonical_sync_dump(sync))
    assert secret not in plan_dump


def test_dry_run_context_output_is_content_free(capsys: pytest.CaptureFixture[str]) -> None:
    sync = _sync(
        {
            "provider": "anthropic",
            "model": "claude-test",
            "prompt": "classify",
            "context": [{"name": "rules", "text": "PRIVATE"}],
            "output_schema": {"type": "object"},
        }
    )
    print_dry_run_summary(
        sync,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        1,
        ai_prompt_source={
            "kind": "inline",
            "context": [{"name": "rules", "kind": "text", "byte_size": 7, "sha256": "abc"}],
        },
    )
    output = capsys.readouterr().out
    assert "rules" in output and "7 bytes" in output and "abc" in output
    assert "PRIVATE" not in output
