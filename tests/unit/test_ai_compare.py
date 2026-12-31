"""Tests for labelled realtime AI prompt comparison."""

from __future__ import annotations

from pathlib import Path

import pytest

from drt.ai import AiOutcome, FakeAiClient
from drt.config.models import DuckDBDestinationConfig, SyncConfig, SyncOptions
from drt.engine.ai_compare import (
    AI_PREVIEW_HARD_MAX_ROWS,
    AiCompareResult,
    compare_ai,
    parse_examples,
)


def _sync(tmp_path: Path, **ai_overrides: object) -> SyncConfig:
    ai = {
        "provider": "anthropic",
        "model": "test-model",
        "prompt": "unused because versions replace it",
        "output_schema": {
            "type": "object",
            "properties": {"label": {"type": "string"}},
            "required": ["label"],
        },
        **ai_overrides,
    }
    return SyncConfig(
        name="classify",
        model="SELECT never_read FROM source",
        destination=DuckDBDestinationConfig(
            type="duckdb",
            database=str(tmp_path / "destination.duckdb"),
            table="target",
            mode="merge",
            upsert_key=["id"],
        ),
        sync=SyncOptions(ai=ai),
    )


def _write_inputs(tmp_path: Path, count: int = 2) -> Path:
    lines = ["version: 1", "examples:"]
    for index in range(count):
        expected = '"yes"' if index == 0 else '"no"'
        lines.extend(
            [
                f"  - id: example-{index}",
                f"    input: {{text: item-{index}}}",
                f"    expected: {expected}",
            ]
        )
    path = tmp_path / "examples.yml"
    path.write_text("\n".join(lines) + "\n")
    return path


def _write_prompt(tmp_path: Path, name: str, body: str = "{{ row.text }}") -> str:
    path = tmp_path / f"{name}.j2"
    path.write_text(body)
    return path.name


def test_compare_counts_exact_strings_by_version_and_expected(tmp_path: Path) -> None:
    examples = _write_inputs(tmp_path)
    v1 = _write_prompt(tmp_path, "v1")
    v2 = _write_prompt(tmp_path, "v2", "candidate {{ row.text }}")
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "yes"}))

    result = compare_ai(
        _sync(tmp_path),
        tmp_path,
        examples_path=examples,
        version_specs=[f"baseline={v1}", f"candidate={v2}"],
        value_field="label",
        ai_client=client,
    )

    assert isinstance(result, AiCompareResult)
    assert [(version.name, version.correct, version.incorrect) for version in result.versions] == [
        ("baseline", 1, 1),
        ("candidate", 1, 1),
    ]
    assert result.versions[0].by_expected[0].expected == "yes"
    assert result.versions[0].by_expected[0].correct == 1
    assert client.generated == 4
    assert [request.prompt for request in client.requests] == [
        "item-0",
        "item-1",
        "candidate item-0",
        "candidate item-1",
    ]


def test_compare_preflights_all_versions_before_generation(tmp_path: Path) -> None:
    examples = _write_inputs(tmp_path)
    v1 = _write_prompt(tmp_path, "v1")
    v2 = _write_prompt(tmp_path, "v2")
    client = FakeAiClient(estimated_tokens=4)

    with pytest.raises(ValueError, match="max_input_tokens guard"):
        compare_ai(
            _sync(tmp_path, max_input_tokens=5),
            tmp_path,
            examples_path=examples,
            version_specs=[f"first={v1}", f"second={v2}"],
            value_field="label",
            ai_client=client,
        )

    assert client.generated == 0
    # Both versions rendered and estimated before the guard stopped the call.
    assert len(client.requests) == 4


@pytest.mark.parametrize("count", [AI_PREVIEW_HARD_MAX_ROWS + 1])
def test_compare_never_truncates_over_preview_cap(tmp_path: Path, count: int) -> None:
    examples = _write_inputs(tmp_path, count)
    prompt = _write_prompt(tmp_path, "v1")
    client = FakeAiClient()

    with pytest.raises(ValueError, match="never truncated"):
        compare_ai(
            _sync(tmp_path),
            tmp_path,
            examples_path=examples,
            version_specs=[f"v1={prompt}"],
            value_field="label",
            ai_client=client,
        )
    assert client.requests == []
    assert client.generated == 0


def test_compare_rejects_unknown_example_fields(tmp_path: Path) -> None:
    path = tmp_path / "examples.yml"
    path.write_text(
        'version: 1\nexamples:\n  - input: {text: x}\n    expected: "yes"\n    secret: no\n'
    )

    with pytest.raises(ValueError, match="strict examples"):
        parse_examples(path)


def test_compare_rejects_non_realtime_provider_and_unknown_value_field(tmp_path: Path) -> None:
    examples = _write_inputs(tmp_path)
    prompt = _write_prompt(tmp_path, "v1")
    client = FakeAiClient()

    with pytest.raises(ValueError, match="realtime"):
        compare_ai(
            _sync(tmp_path, mode="batch"),
            tmp_path,
            examples_path=examples,
            version_specs=[f"v1={prompt}"],
            value_field="label",
            ai_client=client,
        )
    with pytest.raises(ValueError, match="output_schema"):
        compare_ai(
            _sync(tmp_path),
            tmp_path,
            examples_path=examples,
            version_specs=[f"v1={prompt}"],
            value_field="missing",
            ai_client=client,
        )
    assert client.generated == 0


def test_compare_does_not_retry_or_leak_provider_output(tmp_path: Path) -> None:
    examples = _write_inputs(tmp_path, 1)
    prompt = _write_prompt(tmp_path, "v1", "private prompt")
    client = FakeAiClient(
        outcome=AiOutcome(
            "retryable",
            output={"label": "private prediction"},
            error_category="private provider detail",
        )
    )
    sync = _sync(tmp_path)
    sync.sync.retry.max_attempts = 3

    with pytest.raises(ValueError, match="provider call failed") as exc_info:
        compare_ai(
            sync,
            tmp_path,
            examples_path=examples,
            version_specs=[f"v1={prompt}"],
            value_field="label",
            ai_client=client,
        )
    assert client.generated == 1
    assert "private prompt" not in str(exc_info.value)
    assert "private prediction" not in str(exc_info.value)
