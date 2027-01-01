"""Engine lifecycle for the Anthropic Message Batches transport.

This module owns the non-idempotent provider lifecycle.  It deliberately does
not know about sources, destinations, observers, or watermarks; the sync engine
hands it post-mask rows and consumes the mapped outcomes through the normal
delivery path.
"""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from datetime import time as clock_time
from decimal import Decimal
from typing import Any, Literal, TypeVar
from uuid import UUID

from drt.ai.contract import (
    AiClient,
    AiOutcome,
    AiProviderError,
    AiRequest,
    BatchCapableAiClient,
)
from drt.config.duration import parse_duration
from drt.engine.ai_output import apply_ai_output, ensure_ai_output_columns_available
from drt.state.ai import AiCacheEntry, AiCacheStore
from drt.state.ai_batch import (
    AiBatchFingerprintMismatchError,
    AiBatchInvalidTransitionError,
    AiBatchLeaseError,
    AiBatchManifestEntry,
    AiBatchRecord,
    AiBatchStore,
    make_custom_id,
)

_T = TypeVar("_T")


@dataclass(frozen=True)
class PreparedAiBatchRow:
    """One masked row eligible for a batch, retaining its normal cursor."""

    row: dict[str, Any]
    identity_record: dict[str, Any]
    cursor: str | None


@dataclass(frozen=True)
class AiBatchOutputRow:
    """A provider result paired with the row it is allowed to enrich."""

    row: dict[str, Any]
    cursor: str | None
    identity: str | None
    cache_entry: AiCacheEntry | None


@dataclass(frozen=True)
class AiBatchFailure:
    row: dict[str, Any]
    cursor: str | None
    outcome: AiOutcome


@dataclass(frozen=True)
class AiBatchExecution:
    successes: tuple[AiBatchOutputRow, ...]
    failures: tuple[AiBatchFailure, ...]
    interrupted: bool = False
    # Delivering cached rows stopped the run before anything was submitted.
    halted: bool = False
    lifecycle: AiBatchLifecycle | None = None


_NON_DELIVERY_OPTIONS = {
    "ai",  # fingerprinted separately
    "backfill",
    "batch_size",
    "diff",
    "dlq",
    "guards",
    "hooks",
    "idempotency_key",
    "on_error",
    "rate_limit",
    "retry",
    "watermark",
}

_NEW_AI_METADATA_COLUMNS = frozenset(
    {"ai_provider", "ai_model", "ai_template_hash", "ai_generated_at"}
)


def batch_delivery_scope(sync: Any) -> dict[str, Any]:
    """Settings that decide where, and in which shape, saved results are delivered.

    A pending batch holds rows prepared under these settings, so a later run may not
    deliver them under different ones: that could write paid results to another table,
    or send values that a newly added mask was meant to hide. Pacing, retry and
    ``on_error`` settings are left out because changing them is safe, and credentials
    because rotating one must not strand a batch.
    """
    destination = {
        key: value
        for key, value in sync.destination.model_dump(mode="json").items()
        if not any(word in key for word in ("password", "secret", "token", "credential"))
    }
    # Listed by exclusion, so a write option added later is bound by default.
    options = sync.sync.model_dump(mode="json", exclude=_NON_DELIVERY_OPTIONS)
    metadata_columns = options.get("metadata_columns")
    if isinstance(metadata_columns, dict):
        # Keep the serialized shape byte-compatible with v1.5.0, whose
        # MetadataColumnsConfig did not have the AI provenance fields yet.
        metadata_columns = {
            key: value
            for key, value in metadata_columns.items()
            if key not in _NEW_AI_METADATA_COLUMNS or value is not None
        }
        options["metadata_columns"] = metadata_columns
    return {"destination": destination, "sync": options}


def batch_config_fingerprint(
    config: Any,
    prompt_source: dict[str, Any] | None = None,
    delivery_scope: dict[str, Any] | None = None,
) -> str:
    """Fingerprint model/config meaning, excluding row-specific prompt text."""
    payload = {
        "provider": config.provider,
        "mode": config.mode,
        "model": config.model,
        "prompt": config.prompt,
        "prompt_file": config.prompt_file,
        "prompt_source": prompt_source,
        "context": [block.model_dump(mode="json") for block in config.context],
        "output_schema": config.output_schema,
        "max_output_tokens": config.max_output_tokens,
        "prompt_cache": config.prompt_cache,
        # sync.ai.batch only holds polling and size limits; changing those must not
        # strand a paid provider result.
        "delivery": delivery_scope,
    }
    # These fields were added after v1.5.0. Omit their defaults so a config
    # that does not use the new output surface retains the released digest.
    if config.output_columns:
        payload["output_columns"] = config.output_columns
    if not config.include_ai:
        payload["include_ai"] = False
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()


def load_pending_batch(
    store: AiBatchStore, sync_name: str, config_fingerprint: str
) -> AiBatchRecord | None:
    """Return the provider batch this sync must finish first, if there is one.

    ``None`` means a new batch may be built: there is no record, the last one was
    applied, or it was only prepared and therefore never sent or paid for.
    """
    record = store.get(sync_name)
    if record is None or record.state in {"applied", "prepared"}:
        return None
    if record.state == "submission_unknown":
        raise ValueError(
            f"sync.ai batch for '{sync_name}' is submission_unknown; it is blocked "
            "to prevent a duplicate paid submission. Reconcile the provider batch ID "
            "or confirm that no batch was created, then rerun."
        )
    if record.state == "expired":
        if not record.custom_id_manifest:
            return None
        raise ValueError(
            f"sync.ai batch for '{sync_name}' expired before its results were delivered; "
            "clean up the batch record explicitly before a new batch is submitted."
        )
    if record.config_fingerprint != config_fingerprint:
        raise AiBatchFingerprintMismatchError(
            f"sync.ai batch for '{sync_name}' was submitted with a different configuration; "
            "restore it (model, prompt, destination, mask and mappings) and let the batch "
            "finish before changing anything."
        )
    return record


def validate_batch_keys(rows: Iterable[PreparedAiBatchRow], upsert_key: list[str]) -> None:
    """Refuse a new paid batch whose destination keys cannot replay safely."""
    seen: list[tuple[Any, ...]] = []
    for row in rows:
        key = tuple(row.row.get(column) for column in upsert_key)
        if any(value is None for value in key):
            raise ValueError(
                "sync.ai mode: batch requires every upsert_key column to be non-NULL; "
                "no provider batch was submitted."
            )
        if key in seen:
            raise ValueError(
                "sync.ai mode: batch contains duplicate upsert_key values; "
                "no provider batch was submitted."
            )
        seen.append(key)


def _proves_no_batch_was_created(exc: Exception) -> bool:
    """Allowlist of failures after which no provider batch can exist."""
    if isinstance(exc, AiBatchLeaseError):
        # Losing ownership says nothing about whether the provider accepted the
        # request.  Treating it as a local preflight rejection could authorize
        # a duplicate paid submission.
        return False
    if not isinstance(exc, AiProviderError):
        # The adapter's local validation and missing-key errors precede the request.
        return isinstance(exc, (ValueError, RuntimeError))
    if exc.error_code == "delivery_unknown":
        return False
    if exc.request_sent is False:
        return True
    status = exc.status_code
    return status is not None and 400 <= status < 500 and status != 408


_TYPE_TAG = "$drt_type"
_DECODERS: dict[str, Callable[[str], Any]] = {
    "datetime": datetime.fromisoformat,
    "date": date.fromisoformat,
    "time": clock_time.fromisoformat,
    "decimal": Decimal,
    "uuid": UUID,
    "bytes": lambda value: base64.b64decode(value, validate=True),
}


def _encode_snapshot(value: Any) -> Any:
    """Encode one post-mask value so a resumed run delivers the same type."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, dict):
        if _TYPE_TAG in value:
            raise ValueError(f"sync.ai mode: batch reserves the key {_TYPE_TAG!r} in row values.")
        return {key: _encode_snapshot(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_encode_snapshot(item) for item in value]
    if isinstance(value, datetime):  # before date: datetime is a date subclass
        tag, text = "datetime", value.isoformat()
    elif isinstance(value, date):
        tag, text = "date", value.isoformat()
    elif isinstance(value, clock_time):
        tag, text = "time", value.isoformat()
    elif isinstance(value, Decimal):
        tag, text = "decimal", str(value)
    elif isinstance(value, UUID):
        tag, text = "uuid", str(value)
    elif isinstance(value, bytes):
        tag, text = "bytes", base64.b64encode(value).decode("ascii")
    else:
        raise ValueError(
            f"sync.ai mode: batch cannot store a {type(value).__name__} value for crash "
            "recovery; cast the column in the model. No provider call was made."
        )
    return {_TYPE_TAG: tag, "value": text}


def _decode_snapshot(value: Any) -> Any:
    if isinstance(value, list):
        return [_decode_snapshot(item) for item in value]
    if isinstance(value, dict):
        if _TYPE_TAG in value:
            return _DECODERS[value[_TYPE_TAG]](value["value"])
        return {key: _decode_snapshot(item) for key, item in value.items()}
    return value


class AiBatchLifecycle:
    """Create/resume exactly one durable provider batch for one sync."""

    def __init__(
        self,
        *,
        sync_name: str,
        run_id: str,
        config: Any,
        adapter: AiClient,
        store: AiBatchStore,
        cache: AiCacheStore | None,
        retry_config: Any,
        identity_fields: list[str] | None,
        upsert_key: list[str],
        request_fingerprint: Callable[[AiRequest], str],
        identity_digest: Callable[[dict[str, Any], list[str] | None], str | None],
        output_is_valid: Callable[[Any, dict[str, Any]], bool],
        stop_event: threading.Event | None,
        prompt_template: str | None = None,
        prompt_source: dict[str, Any] | None = None,
        template_hash: str | None = None,
        delivery_scope: dict[str, Any] | None = None,
        estimate_tokens: Callable[[AiRequest], int] | None = None,
        clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], None] | None = None,
        cache_warning_reporter: Callable[[Literal["read"], BaseException], None] | None = None,
        deliver_cached: (
            Callable[[tuple[AiBatchOutputRow, ...]], tuple[bool, str | None]] | None
        ) = None,
    ) -> None:
        if not isinstance(adapter, BatchCapableAiClient):
            raise ValueError(
                "sync.ai mode: batch requires Anthropic batch capability; "
                "no provider call was made."
            )
        self.sync_name = sync_name
        self.run_id = run_id
        self.config = config
        self.adapter = adapter
        self.store = store
        self.cache = cache
        self.retry_config = retry_config
        self.identity_fields = identity_fields
        self.upsert_key = upsert_key
        self.request_fingerprint = request_fingerprint
        self.identity_digest = identity_digest
        self.output_is_valid = output_is_valid
        self.stop_event = stop_event
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.sleep = sleep or time.sleep
        self.deliver_cached = deliver_cached
        # Main's sidecar claims expire after five minutes. Newer stores may
        # expose an optional renewal capability; the fallback remains safe and
        # fails closed if a long provider operation outlives the claim.
        self.lease_seconds = 300.0
        self.prompt_template = prompt_template if prompt_template is not None else config.prompt
        self.prompt_source = prompt_source
        self.template_hash = template_hash
        self.config_fingerprint = batch_config_fingerprint(config, prompt_source, delivery_scope)
        self.estimate_tokens = estimate_tokens or adapter.estimate_tokens
        self.cache_warning_reporter = cache_warning_reporter
        self.owner = f"drt-run:{run_id}"
        self._claimed: AiBatchRecord | None = None
        self._renew_lock = threading.Lock()
        self._lease_error_lock = threading.Lock()
        self._lease_error: BaseException | None = None

    def _now(self) -> datetime:
        value = self.clock()
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    def stop_requested(self) -> bool:
        return self.stop_event is not None and self.stop_event.is_set()

    def _render_rows(
        self, rows: Iterable[PreparedAiBatchRow]
    ) -> tuple[
        list[tuple[PreparedAiBatchRow, AiRequest, str, str | None]],
        list[AiBatchOutputRow],
    ]:
        rendered: list[tuple[PreparedAiBatchRow, AiRequest, str, str | None]] = []
        cached_rows: list[AiBatchOutputRow] = []
        total_tokens = 0
        for row in rows:
            if self.stop_requested():
                break  # execute() reports the interruption before anything is submitted
            ensure_ai_output_columns_available(row.row, self.config)
            prompt = self.prompt_template
            if prompt is None:
                raise ValueError(
                    "sync.ai batch requires an inline prompt after prompt-file loading"
                )
            from drt.templates.renderer import render_sandboxed_template

            request = self.adapter.render_request(
                self.config, render_sandboxed_template(prompt, row.row)
            )
            identity = self.identity_digest(row.identity_record, self.identity_fields)
            fingerprint = self.request_fingerprint(request)
            if self.config.skip_unchanged and self.cache is not None and identity is not None:
                try:
                    ttl_seconds = (
                        parse_duration(
                            self.config.cache_ttl, field_name="sync.ai.cache_ttl"
                        ).total_seconds()
                        if self.config.cache_ttl
                        else None
                    )
                    cached = self.cache.get(self.sync_name, identity, ttl_seconds=ttl_seconds)
                except Exception as exc:  # noqa: BLE001 - cache failures are misses
                    if self.cache_warning_reporter is not None:
                        self.cache_warning_reporter("read", exc)
                    cached = None
                if (
                    cached is not None
                    and cached.fingerprint == fingerprint
                    and self.output_is_valid(cached.output, self.config.output_schema)
                ):
                    enriched = apply_ai_output(row.row, cached.output, self.config)
                    cached_rows.append(AiBatchOutputRow(enriched, row.cursor, identity, cached))
                    continue
            estimate = self.estimate_tokens(request)
            if estimate < 0:
                raise ValueError(
                    "sync.ai batch preflight could not establish a safe input-token estimate; "
                    "no provider call was made."
                )
            total_tokens += estimate
            rendered.append((row, request, fingerprint, identity))
        if len(rendered) > self.config.max_rows:
            raise ValueError(
                "sync.ai.max_rows guard tripped before batch submission: "
                f"{len(rendered)} eligible rows exceeds max_rows={self.config.max_rows}."
            )
        if total_tokens > self.config.max_input_tokens:
            raise ValueError(
                "sync.ai.max_input_tokens guard tripped before batch submission: "
                f"{total_tokens} estimated tokens exceeds max_input_tokens="
                f"{self.config.max_input_tokens}."
            )
        return rendered, cached_rows

    def _new_prepared_record(
        self,
        rendered: list[tuple[PreparedAiBatchRow, AiRequest, str, str | None]],
    ) -> AiBatchRecord:
        now = self._now()
        secret = secrets.token_hex(32)
        manifest: dict[str, AiBatchManifestEntry] = {}
        for ordinal, (row, _, _, identity) in enumerate(rendered):
            if identity is None:
                identity = hashlib.sha256(
                    json.dumps(row.row, sort_keys=True, default=str).encode()
                ).hexdigest()
            custom_id = make_custom_id(self.run_id, ordinal, secret)
            manifest[custom_id] = AiBatchManifestEntry(
                custom_id, _encode_snapshot(row.row), row.cursor, f"sha256:{identity}", ordinal
            )
        return AiBatchRecord(
            sync_name=self.sync_name,
            run_id=self.run_id,
            config_fingerprint=self.config_fingerprint,
            state="prepared",
            created_at=now.isoformat(),
            expires_at=(now + timedelta(hours=24)).isoformat(),
            custom_id_manifest=manifest,
            custom_id_secret=secret,
        )

    def _claim(self, record: AiBatchRecord) -> AiBatchRecord:
        claimed = self.store.claim(
            self.sync_name,
            owner=self.owner,
            lease_seconds=self.lease_seconds,
            config_fingerprint=self.config_fingerprint,
            fencing_token=record.fencing_token,
            now=self._now(),
        )
        self._claimed = claimed
        return claimed

    def renew(self) -> AiBatchRecord:
        """Renew the active fenced claim, failing closed if it was lost."""
        self._raise_if_lease_lost()
        with self._renew_lock:
            self._raise_if_lease_lost()
            if self._claimed is None or self._claimed.lease is None:
                raise AiBatchInvalidTransitionError("AI batch lifecycle has no active claim")
            self._claimed = self.store.renew(
                self.sync_name,
                owner=self._claimed.lease.owner,
                lease_seconds=self.lease_seconds,
                config_fingerprint=self.config_fingerprint,
                fencing_token=self._claimed.fencing_token,
                now=self._now(),
            )
        return self._claimed

    def _set_lease_error(self, exc: BaseException) -> None:
        with self._lease_error_lock:
            if self._lease_error is None:
                self._lease_error = exc

    def _get_lease_error(self) -> BaseException | None:
        with self._lease_error_lock:
            return self._lease_error

    def _raise_if_lease_lost(self) -> None:
        error = self._get_lease_error()
        if error is not None:
            raise AiBatchLeaseError(
                "AI batch lease renewal failed; refusing to continue without ownership"
            ) from error

    @contextmanager
    def heartbeat(self) -> Iterator[None]:
        """Keep the fenced lease alive while a provider or destination call blocks."""
        self._raise_if_lease_lost()
        stop = threading.Event()
        interval = max(0.1, min(self.lease_seconds / 3.0, 30.0))

        def beat() -> None:
            while not stop.wait(interval):
                try:
                    self.renew()
                except BaseException as exc:  # noqa: BLE001 - the caller must fail closed
                    self._set_lease_error(exc)
                    stop.set()
                    return

        worker = threading.Thread(target=beat, name="drt-ai-batch-lease", daemon=True)
        worker.start()
        operation_error: BaseException | None = None
        try:
            yield
        except BaseException as exc:
            operation_error = exc
        finally:
            stop.set()
            worker.join()
        self._raise_if_lease_lost()
        if operation_error is not None:
            raise operation_error

    def _transition(self, state: Any, *, batch_id: str | None = None) -> AiBatchRecord:
        if self._claimed is None or self._claimed.lease is None:
            raise AiBatchInvalidTransitionError("AI batch lifecycle has no active claim")
        updated = self.store.transition(
            self.sync_name,
            to_state=state,
            owner=self._claimed.lease.owner,
            config_fingerprint=self.config_fingerprint,
            fencing_token=self._claimed.fencing_token,
            batch_id=batch_id,
            now=self._now(),
        )
        self._claimed = updated
        return updated

    def _sleep_until_poll(self) -> bool:
        seconds = parse_duration(
            self.config.batch.poll_interval, field_name="sync.ai.batch.poll_interval"
        ).total_seconds()
        remaining = seconds
        slice_seconds = max(1.0, self.lease_seconds / 3)
        while remaining > 0:
            self.renew()
            duration = min(remaining, slice_seconds)
            if self._wait(duration):
                return True
            remaining -= duration
        return False

    def _poll(self, record: AiBatchRecord) -> tuple[AiBatchRecord, bool]:
        if record.state == "ended":
            # A process may crash after the terminal poll or while applying
            # destination results. Replaying the durable result stream is
            # safe; another terminal transition is not valid.
            self._claimed = record
            return record, False
        if record.state in {"accepted", "in_progress"}:
            self._claimed = record
        if record.state == "accepted":
            record = self._transition("in_progress")
        batch_id = record.batch_id
        if not batch_id:
            raise ValueError("AI batch sidecar has no provider batch ID; refusing recovery")
        while True:
            if self.stop_requested():
                return record, True
            self.renew()
            current = self._read_with_retry(
                lambda: self.adapter.retrieve_batch_status(batch_id).status
            )
            if current is None:
                return record, True
            status = current
            if status == "ended":
                self.renew()
                record = self._transition("ended")
                return record, False
            if status in {"expired", "canceled"}:
                record = self._transition("ended")
                return record, False
            if self._sleep_until_poll():
                return record, True

    def _map_results(
        self, record: AiBatchRecord
    ) -> tuple[list[AiBatchOutputRow], list[AiBatchFailure]]:
        by_id = record.custom_id_manifest
        successes: list[AiBatchOutputRow] = []
        failures: list[AiBatchFailure] = []
        for result in self.adapter.stream_batch_results(
            record.batch_id or "", set(by_id), self.config.output_schema
        ):
            entry = by_id.get(result.custom_id)
            if entry is None:
                raise ValueError("Anthropic batch result custom_id was not in the sidecar manifest")
            outcome = result.outcome
            if outcome.usage is not None:
                self.adapter.report_usage(outcome.usage)
            row = _decode_snapshot(entry.post_mask_row)
            cursor = None if entry.cursor is None else str(entry.cursor)
            if outcome.kind == "success" and outcome.output is not None:
                enriched = apply_ai_output(row, outcome.output, self.config)
                identity = entry.identity_hash.removeprefix("sha256:")
                generated_at = self._now().isoformat()
                successes.append(
                    AiBatchOutputRow(
                        enriched,
                        cursor,
                        identity,
                        AiCacheEntry(
                            self.request_fingerprint(
                                self.adapter.render_request(
                                    self.config,
                                    self._render_prompt(row),
                                )
                            ),
                            dict(outcome.output),
                            generated_at,
                            self.config.provider,
                            outcome.response_model,
                            self.template_hash,
                            generated_at,
                        ),
                    )
                )
            else:
                failures.append(AiBatchFailure(row, cursor, outcome))
        return successes, failures

    def _render_prompt(self, row: dict[str, Any]) -> str:
        from drt.templates.renderer import render_sandboxed_template

        if self.prompt_template is None:
            raise ValueError("sync.ai batch prompt was not loaded")
        return render_sandboxed_template(self.prompt_template, row)

    def execute(self, rows: list[PreparedAiBatchRow]) -> AiBatchExecution:
        """Finish the pending provider batch, or submit ``rows`` as a new one."""
        pending = load_pending_batch(self.store, self.sync_name, self.config_fingerprint)
        if pending is not None:
            return self._finish(self._claim(pending))

        validate_batch_keys(rows, self.upsert_key)
        rendered, cached_rows = self._render_rows(rows)
        if self.stop_requested():
            return AiBatchExecution((), (), interrupted=True)
        if len(rendered) > self.config.batch.max_requests:
            raise ValueError(
                "sync.ai batch would require more than one provider batch; current "
                "sidecar supports one crash-safe batch per sync, so the run is refused "
                "before submission. Reduce the source or increase batch.max_requests."
            )
        if cached_rows:
            if not rendered or self.deliver_cached is None:
                if rendered:
                    raise ValueError("sync.ai batch needs a delivery path for cached rows")
                return AiBatchExecution(tuple(cached_rows), ())
            # Cached rows are not part of the provider batch, so a resumed run
            # could not deliver them. Deliver them before anything is submitted.
            completed, _ = self.deliver_cached(tuple(cached_rows))
            if not completed:
                return AiBatchExecution((), (), interrupted=self.stop_requested(), halted=True)
        if not rendered:
            return AiBatchExecution((), ())
        if self.stop_requested():
            return AiBatchExecution((), (), interrupted=True)

        record = self._new_prepared_record(rendered)
        requests = [
            (custom_id, request)
            for custom_id, (_, request, _, _) in zip(
                record.custom_id_manifest, rendered, strict=True
            )
        ]
        self._claim(self.store.create_prepared(record))
        self._transition("submitting")
        handle = self._submit_with_policy(requests)
        if handle is None:
            return AiBatchExecution((), (), interrupted=True)
        try:
            self.renew()  # the upload may have outlived the lease
            accepted = self._transition("accepted", batch_id=handle.batch_id)
        except Exception as exc:
            raise RuntimeError(
                f"Anthropic accepted batch {handle.batch_id}, but drt could not save its ID "
                f"({type(exc).__name__}). Do not resubmit: reconcile this sync's batch record "
                "with that ID, then rerun."
            ) from exc
        return self._finish(accepted)

    def _finish(self, record: AiBatchRecord) -> AiBatchExecution:
        record, interrupted = self._poll(record)
        if interrupted:
            return AiBatchExecution((), (), interrupted=True, lifecycle=self)
        results = self._read_with_retry(lambda: self._map_results(record))
        if results is None:
            return AiBatchExecution((), (), interrupted=True, lifecycle=self)
        successes, failures = results
        return AiBatchExecution(
            tuple(successes),
            tuple(failures),
            lifecycle=self,
        )

    def _read_with_retry(self, read: Callable[[], _T]) -> _T | None:
        """Repeat a free provider read under ``sync.retry``; None means shutdown."""
        attempts = 0
        backoff = max(0.0, float(self.retry_config.initial_backoff))
        max_backoff = max(0.0, float(self.retry_config.max_backoff))
        while True:
            attempts += 1
            self.renew()
            try:
                # This also covers result streaming: ``_map_results`` consumes
                # the provider iterator before returning from ``read``.
                with self.heartbeat():
                    return read()
            except AiProviderError as exc:
                if exc.error_code != "retryable" or attempts >= max(
                    1, int(self.retry_config.max_attempts)
                ):
                    raise
                retry_after = float(exc.retry_after_seconds or 0.0)
            if self._wait(min(max_backoff, max(backoff, retry_after))):
                return None
            backoff = min(max_backoff, backoff * float(self.retry_config.backoff_multiplier))

    def _submit_with_policy(self, requests: list[tuple[str, AiRequest]]) -> Any:
        """Create the batch once; retry only when it provably does not exist."""
        attempts = 0
        backoff = max(0.0, float(self.retry_config.initial_backoff))
        max_backoff = max(0.0, float(self.retry_config.max_backoff))
        max_attempts = max(1, int(self.retry_config.max_attempts))
        while True:
            attempts += 1
            self.renew()
            try:
                with self.heartbeat():
                    return self.adapter.submit_batch(requests)
            except Exception as exc:  # noqa: BLE001 - unknown outcomes fail closed below
                if not _proves_no_batch_was_created(exc):
                    self.renew()
                    self._transition("submission_unknown")
                    raise ValueError(
                        "Anthropic batch submission is delivery-unknown; the batch may have "
                        "been created, so drt did not resubmit. Reconcile the provider batch "
                        "or confirm no batch was created, then rerun."
                    ) from None
                retryable = getattr(exc, "error_code", None) == "retryable"
                if not retryable or attempts >= max_attempts:
                    self._reset_prepared()
                    raise
                retry_after = float(getattr(exc, "retry_after_seconds", 0.0) or 0.0)
                if self._wait(min(max_backoff, max(backoff, retry_after))):
                    self._reset_prepared()
                    return None
                backoff = min(max_backoff, backoff * float(self.retry_config.backoff_multiplier))

    def _wait(self, seconds: float) -> bool:
        """Sleep, returning True when shutdown was requested."""
        if self.stop_event is not None:
            return self.stop_event.wait(seconds)
        if seconds > 0:
            self.sleep(seconds)
        return False

    def _reset_prepared(self) -> None:
        if self._claimed is None or self._claimed.lease is None:
            raise AiBatchInvalidTransitionError("AI batch lifecycle has no active claim")
        # Main's sidecar has no rewind transition. A response that proves no
        # batch was created is explicitly reconciled and scrubbed; ambiguous
        # outcomes never reach this path and remain submission_unknown.
        self._transition("submission_unknown")
        self.store.reconcile_submission_unknown(
            self.sync_name,
            resolution="never_submitted",
            actor="drt-engine",
            reason="provider rejected the create before a batch was created",
            config_fingerprint=self.config_fingerprint,
            fencing_token=self._claimed.fencing_token,
            now=self._now(),
            lease_owner=self._claimed.lease.owner,
        )
        self.store.cleanup(
            self.sync_name,
            config_fingerprint=self.config_fingerprint,
            fencing_token=self._claimed.fencing_token,
        )

    def apply(self) -> None:
        if self._claimed is None or self._claimed.lease is None:
            return
        self.renew()
        self._transition("applied")
        self.store.cleanup(
            self.sync_name,
            config_fingerprint=self.config_fingerprint,
            fencing_token=self._claimed.fencing_token,
        )
