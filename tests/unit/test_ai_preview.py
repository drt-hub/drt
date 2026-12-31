"""Tests for the explicit CLI-only AI generation preview."""

from __future__ import annotations

from pathlib import Path

import pytest

from drt.ai import AiOutcome, AiRequest, FakeAiClient
from drt.config.models import DuckDBDestinationConfig, SyncConfig, SyncOptions
from drt.engine.ai_preview import preview_ai
from drt.sources.fake import FakeSource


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
