# Observability (OpenTelemetry tracing and metrics)

drt can emit [OpenTelemetry](https://opentelemetry.io/) **traces and metrics**
for syncs it runs. Observability is opt-in and zero-cost when disabled: the
engine always calls into the tracer/meter APIs, but with no exporter configured
(or the `[otel]` extra not installed) they are no-ops.

## TL;DR

```bash
# 1. install the extra
pip install "drt-core[otel]"

# 2. point drt at an OTLP collector — either in ~/.drt/profiles.yml ...
#    observability:
#      otel:
#        endpoint: "localhost:4317"
#
# 3. ... or via environment variables
export OTEL_EXPORTER_OTLP_ENDPOINT="localhost:4317"

# 4. run as usual — spans are exported per sync
drt run
```

If the `[otel]` extra is not installed, or no endpoint is configured, drt runs
exactly as before and exports nothing.

## Enabling export

drt exports over **OTLP/gRPC** by default. OTLP/HTTP with protobuf encoding is
an opt-in alternative. Configure it in one of two ways.

### 1. `~/.drt/profiles.yml` (preferred)

Add a top-level `observability` block alongside your profiles:

```yaml
observability:
  otel:
    endpoint: "localhost:4317"     # OTLP/gRPC endpoint of your collector
    service_name: "drt"            # optional, defaults to "drt"
    protocol: "grpc"               # optional: grpc (default) or http/protobuf
    headers:                        # optional, sent with every export
      authorization: "Bearer ${OTEL_TOKEN}"
```

- `endpoint` — the only required field. When it is absent, drt stays in no-op
  mode and exports nothing.
- `service_name` — the `service.name` resource attribute. Defaults to `drt`.
- `protocol` — `grpc` (the default) or `http/protobuf`. Unsupported values make
  OTel fall back to the existing no-op path with a bounded warning. When the
  field is omitted, drt keeps the gRPC default for compatibility; protocol
  environment variables are not consulted while this profiles block exists.
- `headers` — arbitrary export headers (e.g. auth for a hosted backend).
  Values support `${VAR}` environment-variable substitution, so secrets stay
  out of the file.
- `span_processor` — `batch` (the default) exports spans on a background
  worker. `simple` exports synchronously when each span ends, which can delay
  a sync while the collector is slow.

A scheme-less endpoint such as `localhost:4317` uses the default gRPC TLS
convention. Prefix with `http://` (e.g. `http://localhost:4317`) for a local,
insecure collector. For `http/protobuf`, use an `http://` or `https://`
endpoint; the shared endpoint gets `/v1/traces` and `/v1/metrics` appended.

### 2. Environment variables

If no `observability` block is present, drt falls back to the standard OTLP
environment variables:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="localhost:4317"
export OTEL_EXPORTER_OTLP_HEADERS="authorization=Bearer abc123,x-tenant=acme"
```

`OTEL_EXPORTER_OTLP_HEADERS` is a comma-separated list of `key=value` pairs.
The standard `OTEL_EXPORTER_OTLP_PROTOCOL` variable accepts `grpc` (the
default) or `http/protobuf`. Signal-specific variables take precedence over
the shared values:

```bash
export OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"
export OTEL_EXPORTER_OTLP_ENDPOINT="https://collector.example.test/otlp"
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="https://collector.example.test/custom/traces"
export OTEL_EXPORTER_OTLP_TRACES_HEADERS="authorization=Bearer ${OTEL_TOKEN}"
```

With the shared HTTP endpoint, drt appends `/v1/traces` and `/v1/metrics`.
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and
`OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` are complete signal endpoints and are
used verbatim. The corresponding per-signal protocol and headers variables
override the shared protocol and headers. Header values are never written to
logs.

These environment variables are used only in this environment-only
configuration path. If a profiles `observability.otel` block exists, its
`protocol` field (or the gRPC default when omitted) takes precedence.

For a Langfuse deployment, configure the exact trace endpoint and required
headers through the per-signal variables above (or use the `protocol` field in
`profiles.yml` for a shared HTTP/protobuf collector). Langfuse is not verified
live by drt; its documented path and authentication requirements can vary by
deployment. See the tracing section of [ADR 0028](adr/0028-ai-enrichment-step.md).

## What gets traced

Each sync produces one trace with this shape:

```
drt.sync.run                       attrs: sync.name, source.type,
│                                         destination.type, sync.mode, batch_size
│                                  status: OK on completion,
│                                          ERROR (+ recorded exception) on an
│                                          uncaught failure
├── drt.sync.extract               attrs: extract.rows_extracted
│
├── drt.sync.load   (batch 0)      attrs: batch_index, batch_size,
├── drt.sync.load   (batch 1)             load.success, load.failed, load.skipped
└── drt.sync.load   (batch N)
```

Configured SQL hooks add one `drt.sync.hook` child span per statement. Its
allowlisted attributes are `hook.phase`, `hook.statement_index`,
`hook.status`, `hook.duration_seconds`, and (when present) `hook.error_code`.
Hook SQL, rendered template values, parameters, results, and driver error text
are never recorded. Project `on_run_start` / `on_run_end` hooks emit the same
safe span shape.

A windowed backfill inserts one child per half-open window:

```
drt.sync.run
├── drt.sync.backfill.window       attrs: backfill.window.index/low/high,
│   ├── drt.sync.extract                  rows_extracted/synced/failed/skipped
│   └── drt.sync.load (per batch)
└── drt.sync.backfill.window
    ├── drt.sync.extract
    └── drt.sync.load (per batch)
```

Window spans contain bounds and aggregate counts only. They never attach source
queries, cursor-field names, row values, or error text; failures use span status
without recording the exception on the window span. The existing aggregate run
span retains its normal failure behavior. A bounds-only backfill dry-run emits
window spans with zero counts and no extract/load children. As elsewhere, all of
these calls resolve to no-ops when OpenTelemetry is absent or unconfigured.

- **`drt.sync.run`** wraps the whole sync. Its status is `OK` on a clean return
  and `ERROR` (with the exception recorded on the span) when the sync raises.
- **`drt.sync.extract`** is a child of `drt.sync.run` covering source
  extraction. Because extraction is streamed and interleaved with loading, this
  span runs alongside the load spans rather than strictly before them; its
  `extract.rows_extracted` attribute is the total number of rows pulled.
- **`drt.sync.load`** is emitted once per batch handed to `destination.load()`,
  carrying the batch position and the per-batch outcome counts from the returned
  `SyncResult`. Staged destinations (`stage()`/`finalize()`) are not wrapped by a
  load span.

When a sync fails, the aggregate run span records a sanitized exception message.
The sanitization is intentionally narrow: `AiProviderError` and explicitly
marked AI-provider exceptions are replaced with the fixed message `AI provider
operation failed; details were redacted.` Ordinary exceptions are returned
unchanged, so source or destination failures may include their original error
text in the recorded exception. Do not treat error spans as guaranteed to omit
connector error details.

### AI generation spans

Realtime `sync.ai` generation calls add one child span beneath `drt.sync.run`
for each actual provider call. The span represents the logical call, so engine
HTTP retries do not create additional generation spans. Cache hits do not call
the provider and do not create a span. Names are `chat <model>` for Anthropic,
OpenAI and OpenAI-compatible calls, and `generate_content <model>` for
Gemini.

The spans use the metadata-only allowlist from ADR 0028, targeting the
OpenTelemetry GenAI Development convention snapshot
`development-2026-12-19`: operation/provider/model, provider host and port,
structured output type, configured output-token limit, normalized finish
reason, provider-reported usage, bounded `error.type`, and `drt.ai.outcome`.
Finish reasons are mapped to a fixed enum (`stop`, `length`, `tool_call`,
`content_filter`, `refusal`, or `other`) for every provider; provider strings
are never copied as raw finish reasons into spans. Compatible endpoints use
`drt.ai.provider: openai_compatible` and never claim
`gen_ai.provider.name: openai`. Because an OpenAI-compatible server is not a
verified backend, its response model, response ID, and raw finish reason are
omitted entirely. A compatible endpoint may only produce the normalized
fixed-enum finish reason; otherwise, only drt-determined
metadata and non-negative integer token counts are retained. The provider
mappings are centralized in `drt.observability.ai_spans`.

Prompts, static context, model output, `row.ai`, customer keys (including
hashes), headers, full URLs and provider bodies are never span attributes or
exception events. Tracing is best effort: absent OTel,
invalid exporter setup, span API failures and exporter failures become a
bounded warning/no-op and cannot change retries, DLQ handling, watermark,
destination writes or cache behavior. Batch lifecycle spans and content
tracing are not implemented by this release.

When `--threads` runs syncs in parallel, each sync executes on its own thread
and produces its own independent `drt.sync.run` trace.

## Trying it locally with Jaeger

[Jaeger](https://www.jaegertracing.io/) all-in-one ships an OTLP receiver and a
UI, which makes it a quick way to see drt traces.

```yaml
# docker-compose.observability.yml
services:
  jaeger:
    image: jaegertracing/all-in-one:1.57
    ports:
      - "16686:16686"   # Jaeger UI
      - "4317:4317"     # OTLP/gRPC receiver
    environment:
      COLLECTOR_OTLP_ENABLED: "true"
```

```bash
docker compose -f docker-compose.observability.yml up -d

export OTEL_EXPORTER_OTLP_ENDPOINT="http://localhost:4317"
drt run

# open the UI and pick the "drt" service
open http://localhost:16686
```

You should see a `drt.sync.run` trace per sync, with an `extract` span and one
`load` span per batch nested underneath.

## Disabling

Tracing is off whenever there is no configured endpoint. To turn it off, remove
the `observability` block from `profiles.yml` and unset
`OTEL_EXPORTER_OTLP_ENDPOINT`. You can also simply install drt without the
`[otel]` extra — the engine falls back to a no-op tracer and never attempts to
export.
