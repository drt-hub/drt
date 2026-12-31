"""Tests for the explicit CLI-only AI generation preview."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from drt.ai import AiOutcome, AiRequest, AiUsage, FakeAiClient
from drt.config.credentials import DuckDBProfile
from drt.config.models import (
    ColumnConfig,
    ContractConfig,
    DuckDBDestinationConfig,
    LookupConfig,
    PostgresDestinationConfig,
    SyncConfig,
    SyncOptions,
)
from drt.config.sync_options import WatermarkConfig
from drt.engine import ai_preview as ai_preview_module
from drt.engine.ai_preview import AI_PREVIEW_HARD_MAX_ROWS, AiPreviewError, preview_ai
from drt.sources.fake import FakeSource
from drt.state.watermark import LocalWatermarkStorage


def _sync(tmp_path: Path, **ai_overrides: object) -> SyncConfig:
    ai = {
        "provider": "anthropic",
        "model": "test-model",
        "prompt": "{{ row.display }} / {{ row.email }}",
        "output_schema": {
            "type": "object",
            "properties": {"label": {"type": "string"}},
            "required": ["label"],
        },
        **ai_overrides,
    }
    return SyncConfig(
        name="preview",
        model="SELECT id, name, email FROM users ORDER BY id",
        destination=DuckDBDestinationConfig(
            type="duckdb",
            database=str(tmp_path / "destination.duckdb"),
            table="target",
            mode="merge",
            upsert_key=["id"],
        ),
        sync=SyncOptions(
            computed_fields={"display_name": "{{ row.name }}!"},
            field_mappings={"display_name": "display"},
            mask={"email": "redact"},
            ai=ai,
        ),
    )


def test_preview_uses_post_mask_pipeline_and_forces_output_limit(tmp_path: Path) -> None:
    sync = _sync(tmp_path, max_output_tokens=17)

    class _CaptureClient(FakeAiClient):
        generated_requests: list[AiRequest]

        def __init__(self) -> None:
            super().__init__(outcome=AiOutcome("success", output={"label": "ok"}))
            self.generated_requests = []

        def generate(self, request: AiRequest) -> AiOutcome:
            self.generated_requests.append(request)
            return super().generate(request)

    client = _CaptureClient()
    source = FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}])

    result = preview_ai(
        sync,
        source,
        object(),  # raw SQL does not inspect the profile
        tmp_path,
        rows=1,
        ai_client=client,
    )

    assert result.outputs == ({"label": "ok"},)
    assert client.generated == 1
    assert client.generated_requests[0].max_output_tokens == 17
    assert "Ada!" in client.requests[0].prompt
    assert "[REDACTED]" in client.requests[0].prompt
    assert "ada@example.com" not in client.requests[0].prompt


def test_preview_preparation_failure_does_not_leak_source_contents(tmp_path: Path) -> None:
    secret = "sensitive customer text that must stay private"
    sync = _sync(tmp_path)
    sync.sync.computed_fields = {"derived": "{{ row.missing }}"}

    with pytest.raises(AiPreviewError) as exc_info:
        preview_ai(
            sync,
            FakeSource([{"id": 1, "text": secret, "name": "Ada", "email": "a@example.com"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=FakeAiClient(),
        )

    assert str(exc_info.value) == "AI input preparation failed for computed field 'derived'."
    assert secret not in str(exc_info.value)
    assert exc_info.value.__suppress_context__


def test_preview_stops_consuming_source_at_requested_rows(tmp_path: Path) -> None:
    class _CountingSource:
        def __init__(self) -> None:
            self.yielded = 0
            self.rows = [
                {"id": index, "name": f"Ada {index}", "email": "a@example.com"}
                for index in range(10)
            ]

        def extract(self, _query: str, _profile: object, *, query_tags: object = None):
            del query_tags
            for row in self.rows:
                self.yielded += 1
                yield row

    source = _CountingSource()
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "ok"}))

    result = preview_ai(_sync(tmp_path), source, object(), tmp_path, rows=2, ai_client=client)

    assert len(result.outputs) == 2
    assert source.yielded == 2
    assert client.generated == 2


def test_incremental_preview_reads_and_applies_stored_watermark_without_writing(
    tmp_path: Path,
) -> None:
    sync = _sync(tmp_path)
    sync.sync.mode = "incremental"
    sync.sync.cursor_field = "updated_at"
    sync.sync.watermark = WatermarkConfig(storage="local")
    storage = LocalWatermarkStorage(tmp_path)
    storage.save(sync.name, "2026-01-01")
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "ok"}))

    source = FakeSource([{"id": 1, "name": "Ada", "email": "a@example.com"}])
    preview_ai(
        sync,
        source,
        DuckDBProfile(type="duckdb", database=str(tmp_path / "warehouse.duckdb")),
        tmp_path,
        rows=1,
        ai_client=client,
        watermark_storage=storage,
    )

    assert "updated_at > '2026-01-01'" in source.queries_executed[0]
    assert storage.get(sync.name) == "2026-01-01"


def test_incremental_preview_passes_watermark_to_api_source(tmp_path: Path) -> None:
    class _IncrementalSource:
        def __init__(self) -> None:
            self.cursor_value: str | None = None
            self.extract_incremental_calls = 0

        def extract(self, _query: str, _profile: object, *, query_tags: object = None):
            del query_tags
            raise AssertionError("preview should use extract_incremental")
            yield {}

        def extract_incremental(
            self,
            _query: str,
            _profile: object,
            cursor_value: str | None,
            *,
            query_tags: object = None,
        ):
            del query_tags
            self.cursor_value = cursor_value
            self.extract_incremental_calls += 1
            yield {"id": 1, "name": "Ada", "email": "a@example.com"}

    sync = _sync(tmp_path)
    sync.sync.mode = "incremental"
    sync.sync.cursor_field = "updated_at"
    sync.sync.watermark = WatermarkConfig(storage="local")
    storage = LocalWatermarkStorage(tmp_path)
    storage.save(sync.name, "2026-01-01")
    source = _IncrementalSource()

    preview_ai(
        sync,
        source,
        SimpleNamespace(type="rest_api"),
        tmp_path,
        rows=1,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "ok"})),
        watermark_storage=storage,
    )

    assert source.extract_incremental_calls == 1
    assert source.cursor_value == "2026-01-01"
    assert storage.get(sync.name) == "2026-01-01"


def test_incremental_preview_refuses_source_without_watermark_capability(tmp_path: Path) -> None:
    sync = _sync(tmp_path)
    sync.sync.mode = "incremental"
    sync.sync.cursor_field = "updated_at"

    with pytest.raises(ValueError, match="no extract_incremental capability"):
        preview_ai(
            sync,
            FakeSource([]),
            SimpleNamespace(type="rest_api"),
            tmp_path,
            rows=1,
            ai_client=FakeAiClient(),
        )


def test_incremental_diff_preview_refuses_to_fake_snapshot_diff(tmp_path: Path) -> None:
    sync = _sync(tmp_path)
    sync.sync.mode = "incremental"
    sync.sync.cursor_field = "updated_at"
    sync.sync.incremental_strategy = "diff"

    with pytest.raises(ValueError, match="incremental_strategy: diff"):
        preview_ai(
            sync,
            FakeSource([]),
            SimpleNamespace(type="rest_api"),
            tmp_path,
            rows=1,
            ai_client=FakeAiClient(),
        )


def test_preview_fails_input_guard_before_generation(tmp_path: Path) -> None:
    sync = _sync(tmp_path, max_input_tokens=3)
    client = FakeAiClient(
        estimated_tokens=4,
        outcome=AiOutcome("success", output={"label": "must not run"}),
    )

    with pytest.raises(ValueError, match="max_input_tokens guard"):
        preview_ai(
            sync,
            FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=client,
        )
    assert client.generated == 0


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        (0, "positive integer"),
        (AI_PREVIEW_HARD_MAX_ROWS + 1, "hard maximum"),
    ],
)
def test_preview_row_limits_fail_before_source_or_provider(
    tmp_path: Path, rows: int, message: str
) -> None:
    source = FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}])
    client = FakeAiClient()

    with pytest.raises(ValueError, match=message):
        preview_ai(_sync(tmp_path), source, object(), tmp_path, rows=rows, ai_client=client)

    assert source.queries_executed == []
    assert client.requests == []
    assert client.generated == 0


def test_preview_configured_row_limit_fails_before_source_or_provider(tmp_path: Path) -> None:
    source = FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}])
    client = FakeAiClient()

    with pytest.raises(ValueError, match="sync.ai.max_rows=1"):
        preview_ai(
            _sync(tmp_path, max_rows=1), source, object(), tmp_path, rows=2, ai_client=client
        )

    assert source.queries_executed == []
    assert client.requests == []
    assert client.generated == 0


def test_preview_requires_ai_configuration(tmp_path: Path) -> None:
    sync = _sync(tmp_path)
    sync.sync.ai = None

    with pytest.raises(ValueError, match="requires a sync.ai configuration"):
        preview_ai(sync, FakeSource([]), object(), tmp_path, rows=1)


def test_preview_checks_provider_availability_after_preparing_rows(tmp_path: Path) -> None:
    class _AvailableClient(FakeAiClient):
        available_checks = 0

        def ensure_available(self, _config: object) -> None:
            self.available_checks += 1

    client = _AvailableClient()
    result = preview_ai(
        _sync(tmp_path), FakeSource([]), object(), tmp_path, rows=1, ai_client=client
    )

    assert result.outputs == ()
    assert client.available_checks == 1


def test_preview_contract_failure_happens_before_model_call(tmp_path: Path) -> None:
    sync = _sync(tmp_path)
    sync.columns = [ColumnConfig(name="name", type="integer")]
    sync.contract = ContractConfig(enforced=True)
    client = FakeAiClient()

    with pytest.raises(ValueError, match="Column contract violation"):
        preview_ai(
            sync,
            FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=client,
        )

    assert client.requests == []
    assert client.generated == 0


def test_preview_contract_drop_hides_undeclared_columns_from_prompt(tmp_path: Path) -> None:
    sync = _sync(tmp_path, prompt="{{ row.name }}")
    sync.columns = [ColumnConfig(name="name", type="string")]
    sync.contract = ContractConfig(enforced=True, on_extra_columns="drop")
    sync.sync.mask = None
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "ok"}))

    preview_ai(
        sync,
        FakeSource([{"id": 1, "name": "Ada", "email": "private@example.com"}]),
        object(),
        tmp_path,
        rows=1,
        ai_client=client,
    )

    assert client.requests[0].prompt == "Ada"


def test_preview_fatal_lookup_failure_happens_before_model_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sync = SyncConfig(
        name="preview",
        model="SELECT user_id FROM users",
        destination=PostgresDestinationConfig(
            type="postgres",
            host="localhost",
            dbname="destination",
            table="target",
            mode="merge",
            upsert_key=["team_id"],
            lookups={
                "team_id": LookupConfig(table="teams", match={"user_id": "user_id"}, select="id")
            },
        ),
        sync=SyncOptions(
            ai={
                "provider": "anthropic",
                "model": "test-model",
                "prompt": "{{ row.user_id }}",
                "output_schema": {"type": "object"},
            }
        ),
    )
    monkeypatch.setattr(ai_preview_module, "build_lookup_map", lambda *_args: {})
    monkeypatch.setattr(
        ai_preview_module,
        "apply_lookups",
        lambda records, _maps, _on_error: (records, [], True),
    )
    client = FakeAiClient()

    with pytest.raises(ValueError, match="destination lookup failed"):
        preview_ai(
            sync,
            FakeSource([{"user_id": "missing"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=client,
        )

    assert client.requests == []
    assert client.generated == 0


def test_preview_missing_mask_field_fails_before_model_call(tmp_path: Path) -> None:
    sync = _sync(tmp_path)
    sync.sync.mask = {"missing": "redact"}
    client = FakeAiClient()

    with pytest.raises(ValueError, match=r"mask field\(s\).*missing"):
        preview_ai(
            sync,
            FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=client,
        )

    assert client.requests == []
    assert client.generated == 0


def test_preview_preflights_output_column_collisions_before_model_call(tmp_path: Path) -> None:
    sync = _sync(tmp_path, output_columns={"label": "customer_label"})
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "must not run"}))

    with pytest.raises(ValueError, match="cannot overwrite existing column 'customer_label'"):
        preview_ai(
            sync,
            FakeSource(
                [{"id": 1, "name": "Ada", "email": "a@example.com", "customer_label": "old"}]
            ),
            object(),
            tmp_path,
            rows=1,
            ai_client=client,
        )

    assert client.requests == []
    assert client.generated == 0


def test_preview_applies_lookup_before_mapping_and_mask(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sync = SyncConfig(
        name="preview",
        model="SELECT user_id, email FROM users",
        destination=PostgresDestinationConfig(
            type="postgres",
            host="localhost",
            dbname="destination",
            table="target",
            mode="merge",
            upsert_key=["team_id"],
            lookups={
                "team_id": LookupConfig(
                    table="teams",
                    match={"user_id": "user_id"},
                    select="id",
                    drop_match_columns=False,
                )
            },
        ),
        sync=SyncOptions(
            field_mappings={"email": "contact"},
            mask={"contact": "redact"},
            ai={
                "provider": "anthropic",
                "model": "test-model",
                "prompt": "{{ row.team_id }}|{{ row.contact }}|{{ row.user_id }}",
                "output_schema": {"type": "object", "properties": {"label": {"type": "string"}}},
            },
        ),
    )
    monkeypatch.setattr(ai_preview_module, "build_lookup_map", lambda *_args: {("u1",): 42})
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "ok"}))

    preview_ai(
        sync,
        FakeSource([{"user_id": "u1", "email": "ada@example.com"}]),
        object(),
        tmp_path,
        rows=1,
        ai_client=client,
    )

    assert client.requests[0].prompt == "42|[REDACTED]|u1"


def test_preview_provider_failure_does_not_leak_prompt_or_output(tmp_path: Path) -> None:
    secret_prompt = "private prompt: ada@example.com"
    secret_output = "private model output"
    sync = _sync(tmp_path, prompt=secret_prompt)
    client = FakeAiClient(
        outcome=AiOutcome(
            "refusal",
            output={"label": secret_output},
            error_category="provider_error",
        )
    )

    with pytest.raises(ValueError, match="provider_error") as exc_info:
        preview_ai(
            sync,
            FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=client,
        )

    assert secret_prompt not in str(exc_info.value)
    assert secret_output not in str(exc_info.value)


def test_preview_does_not_retry_a_retryable_provider_failure(tmp_path: Path) -> None:
    sync = _sync(tmp_path)
    sync.sync.retry.max_attempts = 3
    client = FakeAiClient(outcome=AiOutcome("retryable", error_category="rate_limit"))

    with pytest.raises(ValueError, match="rate_limit"):
        preview_ai(
            sync,
            FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=client,
        )

    assert client.generated == 1


def test_preview_rejects_unknown_token_estimate_before_generation(tmp_path: Path) -> None:
    client = FakeAiClient(
        estimated_tokens=-1,
        outcome=AiOutcome("success", output={"label": "must not run"}),
    )

    with pytest.raises(ValueError, match="safe input-token estimate"):
        preview_ai(
            _sync(tmp_path),
            FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=client,
        )

    assert client.generated == 0


def test_preview_rejects_excess_output_before_showing_it(tmp_path: Path) -> None:
    client = FakeAiClient(
        outcome=AiOutcome(
            "success",
            output={"label": "secret output"},
            usage=AiUsage(output_tokens=99),
        )
    )

    with pytest.raises(ValueError, match="max_output_tokens") as exc_info:
        preview_ai(
            _sync(tmp_path, max_output_tokens=3),
            FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=client,
        )

    assert "secret output" not in str(exc_info.value)


def test_preview_rejects_invalid_output_schema(tmp_path: Path) -> None:
    client = FakeAiClient(outcome=AiOutcome("success", output={"wrong": "value"}))

    with pytest.raises(ValueError, match="output_schema validation"):
        preview_ai(
            _sync(tmp_path),
            FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=client,
        )


def test_preview_empty_source_makes_no_generation(tmp_path: Path) -> None:
    client = FakeAiClient()

    result = preview_ai(
        _sync(tmp_path), FakeSource([]), object(), tmp_path, rows=1, ai_client=client
    )

    assert result.outputs == ()
    assert client.generated == 0


def test_preview_loads_prompt_file_and_context_before_rendering(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sync = _sync(
        tmp_path,
        prompt=None,
        prompt_file="prompts/preview.j2",
        context=[{"name": "policy", "text": "literal context"}],
    )
    monkeypatch.setattr(
        ai_preview_module,
        "load_prompt_file",
        lambda *_args, **_kwargs: type("Prompt", (), {"text": "file {{ row.name }}"})(),
    )
    monkeypatch.setattr(ai_preview_module, "load_context_blocks", lambda *_args, **_kwargs: ())
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "ok"}))

    preview_ai(
        sync,
        FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
        object(),
        tmp_path,
        rows=1,
        ai_client=client,
    )

    assert client.requests[0].prompt == "file Ada"


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"mode": "batch"}, "only sync.ai.mode: realtime"),
        (
            {
                "narrative": {
                    "prompt": "n",
                    "output_schema": {"type": "object", "properties": {}},
                    "snapshot_key": "id",
                    "key": "narrative",
                }
            },
            "does not support sync.ai.narrative",
        ),
    ],
)
def test_preview_rejects_non_realtime_surfaces(
    tmp_path: Path, overrides: dict[str, object], message: str
) -> None:
    sync = _sync(tmp_path, **overrides)
    with pytest.raises(ValueError, match=message):
        preview_ai(
            sync,
            FakeSource([{"id": 1, "name": "Ada", "email": "ada@example.com"}]),
            object(),
            tmp_path,
            rows=1,
            ai_client=FakeAiClient(),
        )


def test_preview_refuses_claude_code_before_reading_the_source(tmp_path: Path) -> None:
    sync = _sync(
        tmp_path,
        provider="claude_code",
        enabled=True,
        acknowledge_experimental=True,
        binary="claude",
    )
    client = FakeAiClient()

    with pytest.raises(ValueError, match="claude_code"):
        preview_ai(
            sync,
            FakeSource([]),
            SimpleNamespace(type="bigquery"),
            tmp_path,
            rows=1,
            ai_client=client,
        )
