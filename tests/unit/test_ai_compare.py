"""Tests for labelled realtime AI prompt comparison."""

from __future__ import annotations

from pathlib import Path

import pytest

from drt.ai import AiOutcome, AiUsage, FakeAiClient
from drt.config.models import DuckDBDestinationConfig, SyncConfig, SyncOptions
from drt.engine.ai_compare import (
    AI_PREVIEW_HARD_MAX_ROWS,
    AiCompareResult,
    compare_ai,
    parse_examples,
)
from drt.engine.ai_preview import AiPreviewError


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


def test_compare_max_rows_bounds_total_calls_across_versions(tmp_path: Path) -> None:
    examples = _write_inputs(tmp_path)
    v1 = _write_prompt(tmp_path, "v1")
    v2 = _write_prompt(tmp_path, "v2")
    client = FakeAiClient()

    with pytest.raises(ValueError, match=r"total calls.*4.*max_rows=3"):
        compare_ai(
            _sync(tmp_path, max_rows=3),
            tmp_path,
            examples_path=examples,
            version_specs=[f"first={v1}", f"second={v2}"],
            value_field="label",
            ai_client=client,
        )

    assert client.requests == []
    assert client.generated == 0


def test_compare_max_input_tokens_bounds_total_across_versions(tmp_path: Path) -> None:
    examples = _write_inputs(tmp_path)
    v1 = _write_prompt(tmp_path, "v1")
    v2 = _write_prompt(tmp_path, "v2")
    client = FakeAiClient(estimated_tokens=3)

    with pytest.raises(ValueError, match=r"total estimated input tokens.*12.*max_input_tokens=7"):
        compare_ai(
            _sync(tmp_path, max_input_tokens=7),
            tmp_path,
            examples_path=examples,
            version_specs=[f"first={v1}", f"second={v2}"],
            value_field="label",
            ai_client=client,
        )

    assert client.generated == 0
    assert len(client.requests) == 4


def test_compare_masks_example_inputs_before_rendering(tmp_path: Path) -> None:
    examples = tmp_path / "examples.yml"
    examples.write_text(
        'version: 1\nexamples:\n  - input: {email: ada@example.com}\n    expected: "yes"\n'
    )
    prompt = _write_prompt(tmp_path, "v1", "{{ row.email }}")
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "yes"}))

    sync = _sync(tmp_path)
    sync.sync.mask = {"email": "redact"}
    compare_ai(
        sync,
        tmp_path,
        examples_path=examples,
        version_specs=[f"v1={prompt}"],
        value_field="label",
        ai_client=client,
    )

    assert client.requests[0].prompt == "[REDACTED]"


def test_compare_preparation_failure_does_not_leak_example_contents(tmp_path: Path) -> None:
    secret = "sensitive customer text that must stay private"
    examples = tmp_path / "examples.yml"
    examples.write_text(
        f'version: 1\nexamples:\n  - input: {{text: {secret!r}}}\n    expected: "yes"\n'
    )
    prompt = _write_prompt(tmp_path, "v1")
    sync = _sync(tmp_path)
    sync.sync.computed_fields = {"derived": "{{ row.missing }}"}

    with pytest.raises(AiPreviewError) as exc_info:
        compare_ai(
            sync,
            tmp_path,
            examples_path=examples,
            version_specs=[f"v1={prompt}"],
            value_field="label",
            ai_client=FakeAiClient(),
        )

    assert str(exc_info.value) == "AI input preparation failed for computed field 'derived'."
    assert secret not in str(exc_info.value)
    assert exc_info.value.__suppress_context__


@pytest.mark.parametrize(
    "property_schema",
    [
        {"type": "number"},
        {"type": ["string", "null"]},
        {"type": "string", "enum": ["yes", None]},
    ],
)
def test_compare_rejects_non_string_or_nullable_value_field_schema(
    tmp_path: Path, property_schema: dict[str, object]
) -> None:
    examples = _write_inputs(tmp_path, 1)
    prompt = _write_prompt(tmp_path, "v1")
    sync = _sync(tmp_path)
    sync.sync.ai.output_schema["properties"] = {"label": property_schema}
    client = FakeAiClient()

    with pytest.raises(ValueError, match="non-null string|enum"):
        compare_ai(
            sync,
            tmp_path,
            examples_path=examples,
            version_specs=[f"v1={prompt}"],
            value_field="label",
            ai_client=client,
        )

    assert client.requests == []
    assert client.generated == 0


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


def test_compare_reports_a_missing_examples_file(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="could not read examples file"):
        parse_examples(tmp_path / "missing.yml")


@pytest.mark.parametrize(
    ("version_specs", "message"),
    [
        ([], "at least one --version"),
        (["v1"], "name=prompt_file"),
        (["v1=prompt.j2", "v1=other.j2"], "duplicate prompt version"),
    ],
)
def test_compare_rejects_invalid_version_specs(
    tmp_path: Path, version_specs: list[str], message: str
) -> None:
    examples = _write_inputs(tmp_path, 1)
    _write_prompt(tmp_path, "prompt")
    _write_prompt(tmp_path, "other")

    with pytest.raises(ValueError, match=message):
        compare_ai(
            _sync(tmp_path),
            tmp_path,
            examples_path=examples,
            version_specs=version_specs,
            value_field="label",
            ai_client=FakeAiClient(),
        )


@pytest.mark.parametrize(
    ("sync_factory", "message"),
    [
        ("without_ai", "requires a sync.ai"),
        ("narrative", "does not support sync.ai.narrative"),
        ("claude_code", "claude_code is not supported"),
        ("row_limit", "exceeds sync.ai.max_rows"),
    ],
)
def test_compare_rejects_unsupported_or_unsafe_config(
    tmp_path: Path, sync_factory: str, message: str
) -> None:
    examples = _write_inputs(tmp_path, 2)
    prompt = _write_prompt(tmp_path, "v1")
    if sync_factory == "without_ai":
        sync = _sync(tmp_path)
        sync.sync.ai = None
    elif sync_factory == "narrative":
        sync = _sync(
            tmp_path,
            narrative={
                "prompt": "summary",
                "output_schema": {"type": "object"},
                "order_by": ["id"],
                "key": "id",
            },
        )
    elif sync_factory == "claude_code":
        sync = _sync(
            tmp_path,
            provider="claude_code",
            enabled=True,
            acknowledge_experimental=True,
            binary="claude",
        )
    else:
        sync = _sync(tmp_path, max_rows=1)

    with pytest.raises(ValueError, match=message):
        compare_ai(
            sync,
            tmp_path,
            examples_path=examples,
            version_specs=[f"v1={prompt}"],
            value_field="label",
            ai_client=FakeAiClient(),
        )


def test_compare_loads_context_and_checks_fake_client_availability(tmp_path: Path) -> None:
    class _AvailableFakeClient(FakeAiClient):
        def __init__(self) -> None:
            super().__init__(outcome=AiOutcome("success", output={"label": "yes"}))
            self.checked = False

        def ensure_available(self, _config: object) -> None:
            self.checked = True

    examples = _write_inputs(tmp_path, 1)
    prompt = _write_prompt(tmp_path, "v1")
    client = _AvailableFakeClient()

    compare_ai(
        _sync(tmp_path, context=[{"name": "policy", "text": "Use the label field."}]),
        tmp_path,
        examples_path=examples,
        version_specs=[f"v1={prompt}"],
        value_field="label",
        ai_client=client,
    )

    assert client.checked


@pytest.mark.parametrize(
    ("outcome", "message"),
    [
        (
            AiOutcome("success", output={"label": "yes"}, usage=AiUsage(output_tokens=1025)),
            "output exceeded",
        ),
        (AiOutcome("success", output={"label": 42}), "schema validation"),
    ],
)
def test_compare_rejects_unsafe_fake_provider_outputs(
    tmp_path: Path, outcome: AiOutcome, message: str
) -> None:
    examples = _write_inputs(tmp_path, 1)
    prompt = _write_prompt(tmp_path, "v1")

    with pytest.raises(ValueError, match=message):
        compare_ai(
            _sync(tmp_path),
            tmp_path,
            examples_path=examples,
            version_specs=[f"v1={prompt}"],
            value_field="label",
            ai_client=FakeAiClient(outcome=outcome),
        )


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


def test_compare_rejects_ai_lookups_before_model_spend(tmp_path: Path) -> None:
    examples = _write_inputs(tmp_path, 1)
    prompt = _write_prompt(tmp_path, "v1")
    sync = _sync(
        tmp_path,
        lookups=[
            {
                "name": "segment",
                "query": "SELECT 1 AS id, 'gold' AS tier",
                "match": {"id": "id"},
                "columns": ["tier"],
                "use": "context",
            }
        ],
    )
    client = FakeAiClient()

    with pytest.raises(AiPreviewError, match="does not support sync.ai.lookups"):
        compare_ai(
            sync,
            tmp_path,
            examples_path=examples,
            version_specs=[f"v1={prompt}"],
            value_field="label",
            ai_client=client,
        )

    assert client.requests == []
    assert client.generated == 0


@pytest.mark.parametrize(
    ("ai_overrides", "message"),
    [
        ({"output_columns": {"label": "customer_label"}}, "output_columns"),
        ({"deliver_if": {"path": "label", "equals": "yes"}}, "deliver_if"),
    ],
)
def test_compare_rejects_delivery_only_ai_options(
    tmp_path: Path, ai_overrides: dict[str, object], message: str
) -> None:
    examples = _write_inputs(tmp_path, 1)
    prompt = _write_prompt(tmp_path, "v1")
    client = FakeAiClient()

    with pytest.raises(ValueError, match=message):
        compare_ai(
            _sync(tmp_path, **ai_overrides),
            tmp_path,
            examples_path=examples,
            version_specs=[f"v1={prompt}"],
            value_field="label",
            ai_client=client,
        )

    assert client.requests == []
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
