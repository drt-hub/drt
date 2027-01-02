"""Pure snapshot and chunk/reduce helpers for the run-level narrative slice.

The snapshot is deliberately process-local.  Only its safe metadata escapes to
``SyncResult`` and plans; the prepared rows never become an artifact.
"""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from dataclasses import asdict, dataclass, field, replace
from typing import Any

from jsonschema import Draft202012Validator

from drt.ai.contract import (
    AiClient,
    AiOutcome,
    AiRequest,
    NarrativeCapableAiClient,
)
from drt.ai.schema import provider_compatible_schema
from drt.config.ai import AiNarrativeConfig
from drt.config.models import SyncConfig
from drt.templates.renderer import render_sandboxed_template_with_context

MAX_NARRATIVE_SNAPSHOT_BYTES = 10 * 1024 * 1024
MAX_NARRATIVE_CHUNK_BYTES = 256 * 1024
MAX_NARRATIVE_CHUNK_ROWS = 1_000
MAX_NARRATIVE_CHUNK_OBSERVATIONS = 2
MAX_NARRATIVE_CHUNK_TEXT = 64
MAX_NARRATIVE_SOURCE_REFERENCE = 8

NARRATIVE_CHUNK_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "observations": {
            "type": "array",
            "items": {"type": "string", "maxLength": MAX_NARRATIVE_CHUNK_TEXT},
            "maxItems": MAX_NARRATIVE_CHUNK_OBSERVATIONS,
        },
        "source_refs": {
            "type": "array",
            "items": {"type": "string", "maxLength": MAX_NARRATIVE_SOURCE_REFERENCE},
            "maxItems": MAX_NARRATIVE_CHUNK_OBSERVATIONS,
        },
    },
    "required": ["observations", "source_refs"],
    "additionalProperties": False,
}


class NarrativeSnapshotError(ValueError):
    """The prepared input cannot satisfy the deterministic snapshot contract."""


class NarrativeEngineError(ValueError):
    """The bounded chunk/reduce engine cannot safely produce a narrative."""


def _canonical(value: Any) -> str:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
    except (TypeError, ValueError) as exc:
        raise NarrativeSnapshotError(
            "sync.ai.narrative could not canonicalize a post-mask row; the snapshot is unavailable."
        ) from exc


def canonical_narrative_row_bytes(row: dict[str, Any]) -> int:
    """Return the UTF-8 size of one canonical post-mask row."""
    return len(_canonical(row).encode("utf-8"))


@dataclass(frozen=True)
class NarrativeSnapshot:
    """A bounded, ordered post-mask snapshot held only for this process."""

    row_count: int
    digest: str
    order_by: tuple[str, ...]
    snapshot_key: str | None
    rows: tuple[dict[str, Any], ...] = field(default_factory=tuple, repr=False, compare=False)

    def metadata(self, config: AiNarrativeConfig) -> dict[str, Any]:
        """Return metadata safe for run results and plan artifacts."""
        return {
            "status": "snapshot_only",
            "input": config.input,
            "row_count": self.row_count,
            "digest": self.digest,
            "order_by": list(self.order_by),
            "snapshot_key": self.snapshot_key,
            "materialized": True,
            "provider_calls": 0,
            "generation": "unavailable",
        }


def materialize_narrative_snapshot(
    records: list[dict[str, Any]], config: AiNarrativeConfig
) -> NarrativeSnapshot:
    """Order and digest one bounded set of post-mask rows.

    ``order_by`` is the primary order.  When it has ties, ``snapshot_key`` may
    provide the explicit deterministic tie-breaker.  Without that key, a tie
    is rejected instead of relying on source arrival order.
    """
    if len(records) > config.max_rows:
        raise NarrativeSnapshotError(
            "sync.ai.narrative.max_rows guard tripped before any provider call: "
            f"{len(records)} post-mask rows exceeds max_rows={config.max_rows}."
        )

    order_fields = list(config.order_by or ())
    if not order_fields:
        assert config.snapshot_key is not None
        order_fields = [config.snapshot_key]
    elif config.snapshot_key is not None and config.snapshot_key not in order_fields:
        order_fields.append(config.snapshot_key)

    snapshot_bytes = 2  # The opening and closing brackets of the canonical array.
    keyed_rows: list[tuple[tuple[str, ...], str, dict[str, Any]]] = []
    for row in records:
        row_json = _canonical(row)
        snapshot_bytes += len(row_json.encode("utf-8")) + (1 if keyed_rows else 0)
        if snapshot_bytes > MAX_NARRATIVE_SNAPSHOT_BYTES:
            raise NarrativeSnapshotError(
                "sync.ai.narrative snapshot byte budget tripped: canonical post-mask rows "
                f"exceed the {MAX_NARRATIVE_SNAPSHOT_BYTES}-byte limit."
            )
        missing = [field for field in order_fields if field not in row or row[field] is None]
        if missing:
            fields = ", ".join(repr(field) for field in missing)
            raise NarrativeSnapshotError(
                "sync.ai.narrative cannot prove deterministic ordering: post-mask row(s) "
                f"are missing non-null order field(s) {fields}."
            )
        order_key = tuple(_canonical(row[field]) for field in order_fields)
        keyed_rows.append((order_key, row_json, deepcopy(row)))

    keyed_rows.sort(key=lambda item: item[0])
    for previous, current in zip(keyed_rows, keyed_rows[1:]):
        if previous[0] == current[0]:
            raise NarrativeSnapshotError(
                "sync.ai.narrative cannot prove deterministic ordering: duplicate "
                "order key values were returned; add a unique snapshot_key or order_by field."
            )

    hasher = hashlib.sha256()
    hasher.update(b"[")
    for index, (_, row_json, _) in enumerate(keyed_rows):
        if index:
            hasher.update(b",")
        hasher.update(row_json.encode("utf-8"))
    hasher.update(b"]")
    digest = "sha256:" + hasher.hexdigest()
    return NarrativeSnapshot(
        row_count=len(keyed_rows),
        digest=digest,
        order_by=tuple(order_fields),
        snapshot_key=config.snapshot_key,
        rows=tuple(row for _, _, row in keyed_rows),
    )


@dataclass(frozen=True)
class NarrativeChunkRequest:
    """One bounded chunk request and the rows it represents."""

    index: int
    rows: tuple[dict[str, Any], ...] = field(repr=False)
    request: AiRequest = field(repr=False)
    serialized_bytes: int


@dataclass(frozen=True)
class NarrativeBudgetReservation:
    """All spend limits checked before the first generation call."""

    rows: int
    chunks: int
    calls: int
    input_tokens: int
    output_tokens: int


@dataclass(frozen=True)
class NarrativeRequestPlan:
    """A complete, provider-neutral request plan with no provider side effects."""

    snapshot_digest: str
    chunks: tuple[NarrativeChunkRequest, ...]
    final_request: AiRequest = field(repr=False)
    reservation: NarrativeBudgetReservation
    prompt_template: str = field(repr=False)
    metrics: dict[str, Any] = field(default_factory=dict, repr=False)
    final_rows: tuple[dict[str, Any], ...] = field(default_factory=tuple, repr=False)


@dataclass(frozen=True)
class NarrativeExecution:
    """Validated output from a directly invoked pure narrative engine."""

    output: dict[str, Any]
    chunk_outputs: tuple[dict[str, Any], ...]
    calls: int


def _canonical_json(value: Any) -> str:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
    except (TypeError, ValueError) as exc:
        raise NarrativeEngineError("narrative request input is not valid JSON.") from exc


def serialized_ai_request_bytes(request: AiRequest) -> int:
    """Return the UTF-8 size of the fully serialized request wire object.

    ``ensure_ascii=True`` matches the conservative JSON wire representation:
    non-ASCII characters are counted at their escaped size, and the caller can
    safely reserve one input token per byte without relying on a provider
    tokenizer or a network preflight.
    """
    try:
        serialized = json.dumps(
            asdict(request),
            ensure_ascii=True,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )
    except (TypeError, ValueError) as exc:
        raise NarrativeEngineError("narrative request is not valid JSON.") from exc
    return len(serialized.encode("utf-8"))


def _reserved_input_tokens(client: NarrativeCapableAiClient, request: AiRequest) -> int:
    """Reserve a provider estimate, with a conservative serialized upper bound."""
    try:
        estimate = client.estimate_tokens(request)
    except Exception:  # noqa: BLE001 - provider text must not escape this boundary
        raise NarrativeEngineError(
            "sync.ai.narrative could not obtain a safe provider input-token estimate; "
            "no generation call was made."
        ) from None
    if not isinstance(estimate, int) or estimate < 0:
        raise NarrativeEngineError(
            "sync.ai.narrative received no safe provider input-token estimate; "
            "no generation call was made."
        )
    return max(serialized_ai_request_bytes(request), estimate)


def _narrative_prompt(config: AiNarrativeConfig) -> str:
    if config.prompt is not None:
        return config.prompt
    info = getattr(config, "_prompt_file_info", None)
    if info is None:
        raise NarrativeEngineError(
            "sync.ai.narrative prompt_file was not loaded at the execution boundary."
        )
    text = getattr(info, "text", None)
    if not isinstance(text, str):
        raise NarrativeEngineError(
            "sync.ai.narrative prompt_file was not loaded at the execution boundary."
        )
    return text


def _require_narrative_client(client: AiClient) -> NarrativeCapableAiClient:
    if not isinstance(client, NarrativeCapableAiClient):
        raise NarrativeEngineError(
            "sync.ai.narrative requires an additive NarrativeCapableAiClient seam; "
            "no provider call was made."
        )
    return client


def _render_stage_prompt(
    template: str,
    *,
    stage: str,
    rows: list[dict[str, Any]],
    metrics: dict[str, Any],
    chunks: list[dict[str, Any]],
) -> str:
    rendered = render_sandboxed_template_with_context(
        template,
        rows=rows,
        metrics=metrics,
        chunks=chunks,
    )
    payload = {"stage": stage, "rows": rows, "metrics": metrics, "chunks": chunks}
    return f"{rendered}\n\nDRT narrative input (JSON):\n{_canonical_json(payload)}"


def _request(
    client: NarrativeCapableAiClient,
    sync_config: SyncConfig,
    narrative: AiNarrativeConfig,
    prompt: str,
    output_schema: dict[str, Any],
) -> AiRequest:
    ai_config = sync_config.sync.ai
    assert ai_config is not None
    rendered = client.render_narrative_request(ai_config, narrative, prompt)
    return replace(
        rendered,
        output_schema=provider_compatible_schema(rendered.provider, output_schema),
        max_output_tokens=narrative.max_output_tokens,
    )


def _source_ref(index: int) -> str:
    return f"chunk:{index}"


def _chunk_rows(
    snapshot: NarrativeSnapshot,
    sync_config: SyncConfig,
    narrative: AiNarrativeConfig,
    client: NarrativeCapableAiClient,
    prompt_template: str,
    metrics: dict[str, Any],
) -> tuple[NarrativeChunkRequest, ...]:
    if len(snapshot.rows) != snapshot.row_count:
        raise NarrativeEngineError(
            "narrative snapshot does not contain the materialized rows required for reduction."
        )
    if snapshot.row_count <= 1:
        return ()

    chunks: list[NarrativeChunkRequest] = []
    current: list[dict[str, Any]] = []
    current_bytes = 2

    def append_chunk() -> None:
        if len(chunks) >= narrative.max_chunks:
            raise NarrativeEngineError(
                "sync.ai.narrative.max_chunks guard tripped before model spend: "
                f"more than {narrative.max_chunks} chunks would be required."
            )
        chunks.append(
            _make_chunk_request(
                len(chunks),
                current,
                sync_config,
                narrative,
                client,
                prompt_template,
                metrics,
            )
        )
        if chunks[-1].serialized_bytes > narrative.max_input_tokens:
            raise NarrativeEngineError(
                "sync.ai.narrative.max_input_tokens guard tripped before model spend: "
                f"chunk request is {chunks[-1].serialized_bytes} conservative request bytes, "
                f"exceeding max_input_tokens={narrative.max_input_tokens}."
            )

    for row in snapshot.rows:
        row_bytes = canonical_narrative_row_bytes(row)
        separator = 1 if current else 0
        next_bytes = current_bytes + separator + row_bytes
        if row_bytes + 2 > MAX_NARRATIVE_CHUNK_BYTES:
            raise NarrativeEngineError(
                "sync.ai.narrative row exceeds the bounded chunk byte limit; "
                "no provider call was made."
            )
        if current and (
            len(current) >= MAX_NARRATIVE_CHUNK_ROWS or next_bytes > MAX_NARRATIVE_CHUNK_BYTES
        ):
            # The current rows and this row necessarily require two chunks.
            # Reject before constructing either request when that would cross
            # the configured chunk limit, so no more token counters run.
            if len(chunks) + 2 > narrative.max_chunks:
                raise NarrativeEngineError(
                    "sync.ai.narrative.max_chunks guard tripped before model spend: "
                    f"more than {narrative.max_chunks} chunks would be required."
                )
            append_chunk()
            current = []
            current_bytes = 2
        candidate = current + [row]
        candidate_bytes = current_bytes + (1 if current else 0) + row_bytes
        current = candidate
        current_bytes = candidate_bytes
    if current:
        append_chunk()
    return tuple(chunks)


def _make_chunk_request(
    index: int,
    rows: list[dict[str, Any]],
    sync_config: SyncConfig,
    narrative: AiNarrativeConfig,
    client: NarrativeCapableAiClient,
    prompt_template: str,
    metrics: dict[str, Any],
) -> NarrativeChunkRequest:
    prompt = _render_stage_prompt(
        prompt_template,
        stage="chunk",
        rows=rows,
        metrics=metrics,
        chunks=[{"index": index, "source_refs": [_source_ref(index)]}],
    )
    request = _request(client, sync_config, narrative, prompt, NARRATIVE_CHUNK_OUTPUT_SCHEMA)
    return NarrativeChunkRequest(
        index=index,
        rows=tuple(rows),
        request=request,
        serialized_bytes=_reserved_input_tokens(client, request),
    )


def _maximum_chunk_output() -> dict[str, Any]:
    """Return the largest output accepted by the bounded chunk schema."""
    maximum_character = "\U0010ffff"
    return {
        "observations": [maximum_character * MAX_NARRATIVE_CHUNK_TEXT]
        * MAX_NARRATIVE_CHUNK_OBSERVATIONS,
        "source_refs": [maximum_character * MAX_NARRATIVE_SOURCE_REFERENCE]
        * MAX_NARRATIVE_CHUNK_OBSERVATIONS,
    }


def _final_request(
    template: str,
    sync_config: SyncConfig,
    narrative: AiNarrativeConfig,
    client: NarrativeCapableAiClient,
    *,
    rows: list[dict[str, Any]],
    metrics: dict[str, Any],
    chunks: list[dict[str, Any]],
) -> AiRequest:
    prompt = _render_stage_prompt(
        template,
        stage="final",
        rows=rows,
        metrics=metrics,
        chunks=chunks,
    )
    return _request(client, sync_config, narrative, prompt, narrative.output_schema)


def build_narrative_request_plan(
    snapshot: NarrativeSnapshot,
    sync_config: SyncConfig,
    client: AiClient,
    *,
    metrics: dict[str, Any] | None = None,
    prompt_template: str | None = None,
) -> NarrativeRequestPlan:
    """Build and reserve a bounded chunk/reduce plan without generating.

    This function is pure with respect to the sync lifecycle: it reserves the
    complete bounded request plan but does not generate or deliver anything.
    The supported ``drt run`` path invokes it before generation.
    """
    narrative = sync_config.sync.ai.narrative if sync_config.sync.ai is not None else None
    if narrative is None or sync_config.sync.ai is None:
        raise NarrativeEngineError("sync.ai.narrative is not configured.")
    narrative_client = _require_narrative_client(client)
    if snapshot.row_count > narrative.max_rows:
        raise NarrativeEngineError(
            "sync.ai.narrative.max_rows guard tripped before model spend: "
            f"{snapshot.row_count} rows exceeds max_rows={narrative.max_rows}."
        )
    template = prompt_template if prompt_template is not None else _narrative_prompt(narrative)
    deterministic_metrics = {"row_count": snapshot.row_count, **(metrics or {})}
    chunks = _chunk_rows(
        snapshot, sync_config, narrative, narrative_client, template, deterministic_metrics
    )
    final_rows = list(snapshot.rows) if not chunks else []
    if chunks:
        # Chunk outputs are schema-bounded, so reserve against the largest
        # complete final request before any chunk generation can start.
        maximum_output = _maximum_chunk_output()
        final_chunks = [
            {
                "index": chunk.index,
                "summary": maximum_output,
                "source_refs": [_source_ref(chunk.index)],
            }
            for chunk in chunks
        ]
    else:
        final_chunks = []
    final_request = _final_request(
        template,
        sync_config,
        narrative,
        narrative_client,
        rows=final_rows,
        metrics=deterministic_metrics,
        chunks=final_chunks,
    )
    final_serialized_bytes = _reserved_input_tokens(narrative_client, final_request)
    calls = len(chunks) + 1
    input_tokens = sum(chunk.serialized_bytes for chunk in chunks) + final_serialized_bytes
    output_tokens = calls * narrative.max_output_tokens
    if calls > narrative.max_calls:
        raise NarrativeEngineError(
            "sync.ai.narrative.max_calls guard tripped before model spend: "
            f"{calls} calls exceeds max_calls={narrative.max_calls}."
        )
    if input_tokens > narrative.max_input_tokens:
        raise NarrativeEngineError(
            "sync.ai.narrative.max_input_tokens guard tripped before model spend: "
            f"{input_tokens} conservative request bytes/tokens exceeds max_input_tokens="
            f"{narrative.max_input_tokens}."
        )
    if output_tokens > narrative.max_total_output_tokens:
        raise NarrativeEngineError(
            "sync.ai.narrative.max_total_output_tokens guard tripped before model spend: "
            f"{output_tokens} reserved tokens exceeds "
            f"max_total_output_tokens={narrative.max_total_output_tokens}."
        )
    reservation = NarrativeBudgetReservation(
        rows=snapshot.row_count,
        chunks=len(chunks),
        calls=calls,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
    )
    return NarrativeRequestPlan(
        snapshot_digest=snapshot.digest,
        chunks=chunks,
        final_request=final_request,
        reservation=reservation,
        prompt_template=template,
        metrics=deterministic_metrics,
        final_rows=tuple(final_rows),
    )


def _validate_outcome(outcome: AiOutcome, schema: dict[str, Any], stage: str) -> dict[str, Any]:
    if outcome.kind != "success" or outcome.output is None:
        category = outcome.error_category or outcome.kind
        raise NarrativeEngineError(f"sync.ai.narrative {stage} output was not usable: {category}.")
    if outcome.stop_reason in {"max_tokens", "model_context_window_exceeded"}:
        raise NarrativeEngineError(f"sync.ai.narrative {stage} output was truncated.")
    if not isinstance(outcome.output, dict):
        raise NarrativeEngineError(f"sync.ai.narrative {stage} output was not an object.")
    try:
        json.dumps(outcome.output, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise NarrativeEngineError(f"sync.ai.narrative {stage} output was not valid JSON.") from exc
    if not Draft202012Validator(schema).is_valid(outcome.output):
        raise NarrativeEngineError(f"sync.ai.narrative {stage} output failed its schema.")
    return outcome.output


def _final_request_with_outputs(
    plan: NarrativeRequestPlan,
    sync_config: SyncConfig,
    narrative_client: NarrativeCapableAiClient,
    outputs: list[dict[str, Any]],
) -> AiRequest:
    ai_config = sync_config.sync.ai
    assert ai_config is not None
    narrative = ai_config.narrative
    assert narrative is not None
    chunks = [
        {"index": index, "summary": output, "source_refs": [_source_ref(index)]}
        for index, output in enumerate(outputs)
    ]
    return _final_request(
        plan.prompt_template,
        sync_config,
        narrative,
        narrative_client,
        rows=list(plan.final_rows),
        metrics=plan.metrics,
        chunks=chunks,
    )


def execute_narrative_request_plan(
    plan: NarrativeRequestPlan,
    sync_config: SyncConfig,
    client: AiClient,
) -> NarrativeExecution:
    """Execute a pre-reserved plan and validate every provider response.

    No retry, state, destination, or delivery behavior lives here. The caller
    invokes this seam only after normal destination finalization and handles
    the explicit artifact delivery separately.
    """
    narrative = sync_config.sync.ai.narrative if sync_config.sync.ai is not None else None
    if narrative is None:
        raise NarrativeEngineError("sync.ai.narrative is not configured.")
    narrative_client = _require_narrative_client(client)
    if plan.reservation.calls > narrative.max_calls:
        raise NarrativeEngineError("sync.ai.narrative request plan exceeds max_calls.")

    chunk_outputs: list[dict[str, Any]] = []
    for chunk in plan.chunks:
        serialized_ai_request_bytes(chunk.request)
        try:
            outcome = narrative_client.generate(chunk.request)
        except Exception as exc:  # noqa: BLE001 - do not expose provider text or replay
            category = narrative_client.classify_error(
                exc, request_sent=bool(getattr(exc, "request_sent", True))
            )
            raise NarrativeEngineError(
                f"sync.ai.narrative chunk provider operation failed: {category}."
            ) from None
        if outcome.usage is not None:
            narrative_client.report_usage(outcome.usage)
        chunk_outputs.append(_validate_outcome(outcome, NARRATIVE_CHUNK_OUTPUT_SCHEMA, "chunk"))

    final_request = (
        plan.final_request
        if not chunk_outputs
        else _final_request_with_outputs(plan, sync_config, narrative_client, chunk_outputs)
    )
    final_serialized_bytes = serialized_ai_request_bytes(final_request)
    reserved_final_bytes = serialized_ai_request_bytes(plan.final_request)
    if final_serialized_bytes > reserved_final_bytes:
        raise NarrativeEngineError(
            "sync.ai.narrative final request exceeded its reserved size before model spend: "
            f"{final_serialized_bytes} serialized request bytes exceeds "
            f"reserved_final_bytes={reserved_final_bytes}."
        )
    try:
        outcome = narrative_client.generate(final_request)
    except Exception as exc:  # noqa: BLE001 - do not expose provider text or replay
        category = narrative_client.classify_error(
            exc, request_sent=bool(getattr(exc, "request_sent", True))
        )
        raise NarrativeEngineError(
            f"sync.ai.narrative final provider operation failed: {category}."
        ) from None
    if outcome.usage is not None:
        narrative_client.report_usage(outcome.usage)
    output = _validate_outcome(outcome, narrative.output_schema, "final")
    return NarrativeExecution(output, tuple(chunk_outputs), len(chunk_outputs) + 1)
