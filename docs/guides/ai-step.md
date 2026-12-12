# AI enrichment step (`sync.ai`)

Status: **executes for `drt run`**. A realtime run renders the post-mask
prompt, calls the configured Anthropic model per row, and merges the structured
result under `row.ai`. `drt plan`/`drt apply`, MCP execution, `drt serve`,
`drt retry`, `drt test`/`drt build`, and library/orchestrator execution remain
fail-closed; they never call the model. `skip_unchanged` requires `sync.ai.key`
or the destination's `upsert_key`; drt never hashes the whole row.

```yaml
sync:
  mask:
    email: redact
  ai:
    provider: anthropic
    mode: realtime
    model: claude-sonnet-5-5
    prompt: 'Classify this customer: {{ row | tojson_safe }}'
    output_schema:
      type: object
      properties:
        segment: {type: string}
      required: [segment]
    max_rows: 1000
    max_input_tokens: 200000
    skip_unchanged: false
    key: customer_id
    cache_ttl: 7d             # optional; default is no expiry
    auth:
      api_key_env: ANTHROPIC_API_KEY
    prompt_cache: false       # cache only drt's stable system prefix
    concurrency: 4            # bounded per-sync worker count (1–32)
    max_output_tokens: 1024
```

The block is strict: unknown fields, unsupported providers/modes, malformed
Jinja, and invalid JSON Schema are rejected by `drt validate`. The reserved
top-level `ai` row namespace cannot be used by declared columns, mappings, or
keys. `skip_unchanged: true` requires `sync.ai.key` or a destination
`upsert_key`; its durable sidecar is described below.
`sync.ai` cannot be combined with `sync.mode: replace` or `sync.mode: mirror`:
those modes can change or delete destination rows before a failed AI row is
known. An incremental sync also cannot use an append-only
`destination.mode: insert`, because replay after an AI failure would duplicate
rows; use `destination.mode: merge` with an `upsert_key` instead.

Prompt preparation follows the normal sync pipeline:

`computed_fields` → destination lookups → `field_mappings` → `sync.mask` →
prompt rendering.

Masking therefore happens before a prompt can see a value, including values
added by a lookup. The prompt uses the project's strict sandboxed Jinja
renderer and only receives `row`.

`drt run --dry-run` renders one prompt for each eligible row and reports the
prompt count and Anthropic `count_tokens` estimate without a generation call.
`max_rows` and `max_input_tokens` are checked before any model spend. Prompt
previews are omitted unless `--verbose` is requested, and are bounded and
redacted. `--dry-run --diff` may still show deterministic source changes, but
does not invent an AI result.

The preflight consumes the source stream without retaining its rows. Once the
guards pass, the ordinary dry-run pipeline re-extracts the source for its load
pass. This means preflight and dry-run can observe different source snapshots
if the source changes between extractions: the AI prompt count and token
estimate come from the preflight extraction, while the dry-run rows and diff
come from the second extraction. This is a known phase-one limitation. The
execution/generation phase also re-extracts the source and enforces the AI
guards again during execution.

### `skip_unchanged`

When enabled, drt hashes the post-mask rendered prompt together with the
provider, model, output schema, and model-relevant AI configuration. The hash
and the validated `row.ai` result are stored in a sync-scoped `ai` sidecar of
the configured state backend. Local state uses `.drt/state/ai/<sync>.json`;
GCS and S3 use an equivalent conditional object. Sidecar writes are atomic.
Warehouse state backends and any backend without this atomic capability refuse
the option.

A matching entry reuses its cached `row.ai` values and still sends the row
through the normal destination pipeline; it only avoids the model call. Cache
hits are excluded from `max_rows` and `max_input_tokens`, and the aggregate
count is reported as `ai_rows_skipped_unchanged` in `SyncResult` and
`run_results.json`. Missing, corrupt, expired, or fingerprint-mismatched state
is a cache miss and never fails the sync.

Entries are written only after the model output validates and the destination
confirms the row. Refused, failed, or destination-rejected rows are not cached.
After a complete failure-free run, entries for identities no longer present in
the source are pruned. `cache_ttl` defaults to no expiry and accepts values
such as `7d` or `1 hour`.

The sidecar contains model output, which may be sensitive. Protect and retain
it according to the configured state backend's security and retention policy;
it is never written to the destination, plan payload, logs, run results, or
DLQ. `drt state reset <sync>` clears the AI sidecar along with the selected
state reset.

The provider contract is internal and provider-neutral. It covers request
rendering, output schema, token estimation, error classification, usage
reporting, and the outcomes `success`, `refusal`, `invalid_output`,
`retryable`, and `delivery_unknown`. Install the optional SDK with
`pip install 'drt-core[ai]'`; it is imported lazily. The SDK's built-in retries
are disabled so drt's rate limiter and commit-aware retry policy remain the
only retry layer. A proven pre-send transport failure may retry; ambiguous
post-send failures become row-level DLQ entries and are not replayed.

Provider HTTP configuration/authentication failures (400, 401, 403 and 404)
are run-level fatal errors, not row-level DLQs. Under `on_error: fail`, the
first refusal, invalid output, or delivery-unknown result stops the run before
the next batch, finalization, or sync-state/watermark persistence. Under
`on_error: skip`, the failed row goes to the DLQ and the watermark is capped at
that row's position for the rest of the run.

A fatal provider error also sets a shared stop flag: workers do not start new
provider calls after the flag is set. HTTP calls already in flight cannot be
force-cancelled, so drt ignores their results and waits for at most one second
for them to exit before returning the fatal error. Calls already sent may still
be billed by the provider.

The adapter follows Anthropic's [structured outputs](https://platform.claude.com/docs/en/build-with-claude/structured-outputs), [token counting](https://platform.claude.com/docs/en/api/beta/messages/count_tokens), [prompt caching](https://platform.claude.com/docs/en/build-with-claude/prompt-caching), and [stop-reason](https://platform.claude.com/docs/en/build-with-claude/handling-stop-reasons) documentation. The SDK's [retry configuration](https://platform.claude.com/docs/en/cli-sdks-libraries/sdks/python) is set to `max_retries=0`.
