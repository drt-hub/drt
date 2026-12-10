# AI enrichment step (`sync.ai`)

Status: **dry-run only until PR 2**. Phase 1 accepts and validates an AI
enrichment block, renders masked prompts, and estimates input tokens. It never
calls a model. A non-dry-run sync, `drt plan`/`drt apply`, MCP execution,
`drt serve`, and library/orchestrator execution fail closed with a clear
“not executed yet” error.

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
    auth:
      api_key_env: ANTHROPIC_API_KEY
```

The block is strict: unknown fields, unsupported providers/modes, malformed
Jinja, and invalid JSON Schema are rejected by `drt validate`. The reserved
top-level `ai` row namespace cannot be used by declared columns, mappings, or
keys. `skip_unchanged: true` requires `sync.ai.key` or a destination
`upsert_key`; its durable sidecar behavior is part of the later execution PR.

Prompt preparation follows the normal sync pipeline:

`destination lookups` → `computed_fields` → `field_mappings` → `sync.mask` →
prompt rendering.

Masking therefore happens before a prompt can see a value, including values
added by a lookup. The prompt uses the project's strict sandboxed Jinja
renderer and only receives `row`.

`drt run --dry-run` renders one prompt for each eligible row and reports the
prompt count and adapter token estimate. `max_rows` and `max_input_tokens` are
checked before any model spend; phase 1 performs no generation at all. Prompt
previews are omitted unless `--verbose` is requested, and are bounded and
redacted. `--dry-run --diff` may still show deterministic source changes, but
does not invent an AI result.

### Known limits

The preflight consumes the source stream without retaining its rows. Once the
guards pass, the ordinary dry-run pipeline re-extracts the source for its load
pass. The guard pass and the dry-run output can therefore see different source
snapshots if the source changes between extractions: the AI prompt count and
token estimate come from the preflight extraction, while the dry-run rows and
diff come from the second extraction. Execution is not available in this
release; guards will be enforced again when execution is enabled.
For a stable view, use a source snapshot or a materialized model.

The provider contract is internal and provider-neutral. It covers request
rendering, output schema, token estimation, error classification, usage
reporting, and the outcomes `success`, `refusal`, `invalid_output`,
`retryable`, and `delivery_unknown`. The Anthropic SDK is not a phase-one
dependency or import.
