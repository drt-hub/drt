"""OpenTelemetry provider helpers.

This module owns lazy initialization of the global tracer and meter
providers. When OTEL is not configured or unavailable, the public getters
return no-op objects and never raise.
"""

from __future__ import annotations

import atexit
import importlib
import logging
import os
import sys
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import urlparse

from drt.config.credentials import ObservabilityConfig, _load_profiles_yaml
from drt.config.parser import expand_env_vars

if TYPE_CHECKING:
    from opentelemetry.metrics import Meter
    from opentelemetry.trace import Tracer
else:
    Tracer = Any
    Meter = Any

logger = logging.getLogger("drt.observability.otel")

_DEFAULT_SERVICE_NAME = "drt"
_TRACER_SCOPE = "drt.observability"
_METER_SCOPE = "drt.observability"


@dataclass
class _ProviderState:
    initialized: bool = False
    tracer: Tracer | None = None
    meter: Meter | None = None
    warned: bool = False
    # Real SDK providers are retained so shutdown_telemetry() can flush buffered
    # spans/metrics on exit (required once export is batched). None on the no-op
    # path, so shutdown is a guaranteed no-op when OTel isn't active.
    trace_provider: Any = None
    meter_provider: Any = None


_STATE = _ProviderState()
_LOCK = threading.Lock()


class _FallbackNoOpSpan:
    def __enter__(self) -> _FallbackNoOpSpan:
        return self

    def __exit__(
        self,
        exc_type: object,
        exc: object,
        tb: object,
    ) -> Literal[False]:
        return False

    def set_attribute(self, *_args: object, **_kwargs: object) -> None:
        return None

    def add_event(self, *_args: object, **_kwargs: object) -> None:
        return None

    def record_exception(self, *_args: object, **_kwargs: object) -> None:
        return None

    def set_status(self, *_args: object, **_kwargs: object) -> None:
        return None

    def end(self, *_args: object, **_kwargs: object) -> None:
        # Present so call sites can manage a non-current span's lifetime with
        # ``tracer.start_span(...)`` + ``span.end()`` (as the engine does for
        # the ``drt.sync.extract`` span) on the zero-cost no-op path too.
        return None


class _FallbackNoOpTracer:
    def start_as_current_span(self, *_args: object, **_kwargs: object) -> _FallbackNoOpSpan:
        return _FallbackNoOpSpan()

    def start_span(self, *_args: object, **_kwargs: object) -> _FallbackNoOpSpan:
        return _FallbackNoOpSpan()


class _FallbackNoOpInstrument:
    def add(self, *_args: object, **_kwargs: object) -> None:
        return None

    def record(self, *_args: object, **_kwargs: object) -> None:
        return None


class _FallbackNoOpMeter:
    def create_counter(self, *_args: object, **_kwargs: object) -> object:
        return _FallbackNoOpInstrument()

    def create_up_down_counter(self, *_args: object, **_kwargs: object) -> object:
        return _FallbackNoOpInstrument()

    def create_histogram(self, *_args: object, **_kwargs: object) -> object:
        return _FallbackNoOpInstrument()

    def create_gauge(self, *_args: object, **_kwargs: object) -> object:
        return _FallbackNoOpInstrument()


def _load_observability_block(config_dir: Path | None = None) -> dict[str, Any] | None:
    try:
        data = _load_profiles_yaml(config_dir)
    except FileNotFoundError:
        return None

    observability = data.get("observability")
    if isinstance(observability, dict):
        return observability
    return None


def _parse_otlp_headers_env(raw: str | None) -> dict[str, str]:
    if not raw:
        return {}

    headers: dict[str, str] = {}
    for part in raw.split(","):
        piece = part.strip()
        if not piece:
            continue
        if "=" not in piece:
            raise ValueError("OTEL_EXPORTER_OTLP_HEADERS entries must be key=value pairs")
        key, value = piece.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            raise ValueError("OTEL_EXPORTER_OTLP_HEADERS entries must be key=value pairs")
        headers[key] = value
    return headers


def _resolve_otel_settings(
    observability_raw: dict[str, Any] | None,
) -> tuple[str | None, str, dict[str, str], str]:
    if observability_raw is not None:
        config = ObservabilityConfig.model_validate(observability_raw)
        return (
            config.otel.endpoint,
            config.otel.service_name or _DEFAULT_SERVICE_NAME,
            dict(config.otel.headers),
            config.otel.span_processor,
        )

    endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT")
    headers = _parse_otlp_headers_env(os.environ.get("OTEL_EXPORTER_OTLP_HEADERS"))
    return endpoint, _DEFAULT_SERVICE_NAME, headers, "batch"


def _expand_headers(headers: dict[str, str]) -> dict[str, str]:
    expanded = expand_env_vars(headers)
    if not isinstance(expanded, dict):
        raise ValueError("observability.otel.headers must be a mapping")

    result: dict[str, str] = {}
    for key, value in expanded.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise ValueError("observability.otel.headers must contain string keys and values")
        result[key] = value
    return result


def _normalize_endpoint(endpoint: str) -> tuple[str, bool]:
    parsed = urlparse(endpoint)
    if parsed.scheme in {"http", "https"} and parsed.netloc:
        normalized = parsed.netloc + parsed.path
        return normalized, parsed.scheme == "http"
    # Scheme-less endpoints (e.g. "localhost:4317") are returned as-is with
    # insecure=False, which means default TLS — the correct gRPC OTLP convention.
    return endpoint, False


def _load_noop_tracer_and_meter() -> tuple[Tracer, Meter]:
    try:
        trace_api = importlib.import_module("opentelemetry.trace")
        metrics_api = importlib.import_module("opentelemetry.metrics")
    except ImportError:
        return cast(
            tuple[Tracer, Meter],
            (_FallbackNoOpTracer(), _FallbackNoOpMeter()),
        )

    return trace_api.get_tracer(_TRACER_SCOPE), metrics_api.get_meter(_METER_SCOPE)


def _warn_once(message: str) -> None:
    if not _STATE.warned:
        logger.warning(message)
        _STATE.warned = True


def warn_observability(message: str) -> None:
    """Emit one bounded warning for best-effort observability failures."""
    try:
        _warn_once(message)
    except Exception:
        # Logging must never become part of a sync's failure surface.
        return None


class _SafeSpan:
    """Span facade whose instrumentation methods cannot affect a sync."""

    def __init__(self, span: Any = None) -> None:
        self._span = span

    def set_attribute(self, key: str, value: Any) -> None:
        if self._span is None:
            return
        try:
            self._span.set_attribute(key, value)
        except Exception:
            warn_observability("OTel span attribute write failed; continuing without tracing.")

    def add_event(self, name: str, attributes: dict[str, Any] | None = None) -> None:
        if self._span is None:
            return
        try:
            self._span.add_event(name, attributes=attributes)
        except Exception:
            warn_observability("OTel span event write failed; continuing without tracing.")

    def record_exception(self, exception: BaseException) -> None:
        if self._span is None:
            return
        try:
            self._span.record_exception(exception)
        except Exception:
            warn_observability("OTel exception recording failed; continuing without tracing.")

    def set_status(self, status: Any) -> None:
        if self._span is None:
            return
        try:
            self._span.set_status(status)
        except Exception:
            warn_observability("OTel span status update failed; continuing without tracing.")

    def end(self) -> None:
        if self._span is None:
            return
        try:
            self._span.end()
        except Exception:
            warn_observability("OTel span finalization failed; continuing without tracing.")


@contextmanager
def safe_start_as_current_span(
    tracer: Any,
    name: str,
    *,
    context: Any = None,
    **kwargs: Any,
) -> Any:
    """Start a span without allowing tracer/exporter failures to escape."""
    manager: Any = None
    entered = False
    span = _SafeSpan()
    try:
        start_kwargs = dict(kwargs)
        if context is not None:
            start_kwargs["context"] = context
        manager = tracer.start_as_current_span(name, **start_kwargs)
        span = _SafeSpan(manager.__enter__())
        entered = True
    except Exception:
        warn_observability("OTel span creation failed; continuing without tracing.")
        manager = None

    try:
        yield span
    finally:
        if manager is not None and entered:
            try:
                # Do not let a tracer context manager suppress the sync's real
                # exception, and do not let its cleanup error mask it either.
                manager.__exit__(*sys.exc_info())
            except Exception:
                warn_observability("OTel span cleanup failed; continuing without tracing.")


def safe_start_span(tracer: Any, name: str, *, context: Any = None) -> _SafeSpan:
    """Start a non-current span through the same failure-isolated facade."""
    try:
        kwargs = {} if context is None else {"context": context}
        return _SafeSpan(tracer.start_span(name, **kwargs))
    except Exception:
        warn_observability("OTel span creation failed; continuing without tracing.")
        return _SafeSpan()


def _initialize_if_needed() -> None:
    if _STATE.initialized:
        return

    with _LOCK:
        if _STATE.initialized:
            return

        observability_raw = _load_observability_block()
        endpoint, service_name, headers, span_processor = _resolve_otel_settings(observability_raw)
        if not endpoint:
            _STATE.tracer, _STATE.meter = _load_noop_tracer_and_meter()
            _STATE.initialized = True
            return

        try:
            trace_api = importlib.import_module("opentelemetry.trace")
            metrics_api = importlib.import_module("opentelemetry.metrics")
            resources_mod = importlib.import_module("opentelemetry.sdk.resources")
            trace_sdk = importlib.import_module("opentelemetry.sdk.trace")
            trace_export_mod = importlib.import_module("opentelemetry.sdk.trace.export")
            trace_exporter_mod = importlib.import_module(
                "opentelemetry.exporter.otlp.proto.grpc.trace_exporter"
            )
            metrics_sdk = importlib.import_module("opentelemetry.sdk.metrics")
            metric_export_mod = importlib.import_module("opentelemetry.sdk.metrics.export")
            metric_exporter_mod = importlib.import_module(
                "opentelemetry.exporter.otlp.proto.grpc.metric_exporter"
            )

            headers = _expand_headers(headers)
            endpoint, insecure = _normalize_endpoint(endpoint)
            resource = resources_mod.Resource.create({"service.name": service_name})

            tracer_exporter = trace_exporter_mod.OTLPSpanExporter(
                endpoint=endpoint,
                headers=headers or None,
                insecure=insecure,
            )
            trace_provider = trace_sdk.TracerProvider(resource=resource)
            # BatchSpanProcessor (default) exports on a background thread, off
            # the sync's critical path — so per-batch spans (#619) don't block
            # the run thread on a synchronous gRPC export per span. "simple"
            # restores synchronous export for local debugging (#658).
            if span_processor == "simple":
                processor = trace_export_mod.SimpleSpanProcessor(tracer_exporter)
            else:
                processor = trace_export_mod.BatchSpanProcessor(tracer_exporter)
            trace_provider.add_span_processor(processor)

            metric_exporter = metric_exporter_mod.OTLPMetricExporter(
                endpoint=endpoint,
                headers=headers or None,
                insecure=insecure,
            )
            metric_reader = metric_export_mod.PeriodicExportingMetricReader(metric_exporter)
            meter_provider = metrics_sdk.MeterProvider(
                resource=resource,
                metric_readers=[metric_reader],
            )

            trace_api.set_tracer_provider(trace_provider)
            metrics_api.set_meter_provider(meter_provider)

            _STATE.tracer = trace_api.get_tracer(_TRACER_SCOPE)
            _STATE.meter = metrics_api.get_meter(_METER_SCOPE)
            # Retain providers and flush on exit. With batched export, buffered
            # spans would otherwise be lost when a short-lived `drt run` process
            # exits before the exporter drains. atexit fires on normal completion
            # and on the #279 graceful-shutdown path (which exits cleanly after
            # finishing the current batch); only the 30s watchdog os._exit skips
            # it, which is an intentional hard-kill.
            _STATE.trace_provider = trace_provider
            _STATE.meter_provider = meter_provider
            atexit.register(shutdown_telemetry)
        except ImportError:
            _warn_once("OTEL extras are unavailable; falling back to no-op tracing.")
            _STATE.tracer, _STATE.meter = _load_noop_tracer_and_meter()
        except Exception:
            _warn_once("Failed to initialize OTEL exporters; falling back to no-op tracing.")
            _STATE.tracer, _STATE.meter = _load_noop_tracer_and_meter()

        _STATE.initialized = True


def shutdown_telemetry() -> None:
    """Flush and shut down the OTel providers so buffered spans and metrics are
    exported before the process exits.

    Registered via ``atexit`` at provider init, and safe to call directly. It is
    idempotent and a guaranteed no-op when OTel is not active (no endpoint, extras
    missing, or exporter init failed) — in those cases the providers are ``None``.
    """
    trace_provider = _STATE.trace_provider
    meter_provider = _STATE.meter_provider
    # Clear first so a second call (atexit + an explicit call) is a no-op.
    _STATE.trace_provider = None
    _STATE.meter_provider = None
    for provider in (trace_provider, meter_provider):
        if provider is None:
            continue
        try:
            # TracerProvider.shutdown() / MeterProvider.shutdown() force-flush
            # their processors/readers before stopping the background worker.
            provider.shutdown()
        except Exception:
            logger.debug("OTel provider shutdown failed", exc_info=True)


def build_status(*, ok: bool, description: str = "") -> Any:
    """Build an OTel ``Status`` for ``span.set_status(...)``.

    Returns ``None`` when the OpenTelemetry API isn't importable — which is
    exactly the case where :func:`get_tracer` hands back a
    ``_FallbackNoOpTracer`` whose spans ignore ``set_status`` entirely. So the
    ``(span, status)`` pair is always consistent: a real span receives a real
    ``Status``; a no-op span receives ``None`` and discards it. This lets call
    sites set status unconditionally (no ``if otel_enabled:`` branch) and keeps
    every OpenTelemetry import inside this module.
    """

    try:
        status_mod = importlib.import_module("opentelemetry.trace.status")
    except ImportError:
        return None

    code = status_mod.StatusCode.OK if ok else status_mod.StatusCode.ERROR
    return status_mod.Status(code, description or None)


def get_tracer() -> Tracer:
    """Return the shared tracer, initializing OTEL lazily on first use.

    Subsequent calls reuse the initialized provider.
    """

    try:
        _initialize_if_needed()
    except Exception:
        warn_observability("OTel initialization failed; falling back to no-op tracing.")
        _STATE.tracer, _STATE.meter = _load_noop_tracer_and_meter()
        _STATE.initialized = True
    if _STATE.tracer is not None:
        return _STATE.tracer
    # defensive: should not happen — every code path in _initialize_if_needed()
    # sets _STATE.tracer to a non-None value. Guards against future refactors.
    tracer, meter = _load_noop_tracer_and_meter()
    _STATE.tracer = tracer
    if _STATE.meter is None:
        _STATE.meter = meter
    return tracer


def get_meter() -> Meter:
    """Return the shared meter, initializing OTEL lazily on first use.

    Subsequent calls reuse the initialized provider.
    """

    try:
        _initialize_if_needed()
    except Exception:
        warn_observability("OTel initialization failed; falling back to no-op metrics.")
        _STATE.tracer, _STATE.meter = _load_noop_tracer_and_meter()
        _STATE.initialized = True
    if _STATE.meter is not None:
        return _STATE.meter
    # defensive: should not happen — every code path in _initialize_if_needed()
    # sets _STATE.meter to a non-None value. Guards against future refactors.
    tracer, meter = _load_noop_tracer_and_meter()
    if _STATE.tracer is None:
        _STATE.tracer = tracer
    _STATE.meter = meter
    return meter
