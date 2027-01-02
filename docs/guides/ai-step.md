# AI enrichment step (`sync.ai`)

> New here? Start with the [AI step quickstart](ai-step-quickstart.md), then
> return here for the full configuration and provider behavior reference.
>
> If output must be reviewed before it reaches a downstream table, use the
> [warehouse approval recipe](ai-warehouse-approval.md), which separates the
> enrichment sync from the approved delivery sync.

Status: **realtime and the one-batch Anthropic engine execute through `drt run`**. A realtime run applies `sync.mask` to source fields before rendering the prompt, then renders the post-mask
prompt, calls the configured Anthropic, Google Gemini, OpenAI, OpenAI-compatible,
or experimental Claude Code provider per row, and merges the structured result
under `row.ai`. `mode: batch` reads the complete source, persists one masked
manifest, creates one Anthropic Message Batch, polls it, and delivers mapped
results through the ordinary destination path. MCP and `drt serve` refuse syncs with `sync.ai` unless the
server owner started them with `--allow-ai-execution`; with that flag, runs call
the provider and dry runs call only its token-count endpoint. The `claude_code`
provider is refused there even with the flag, because it spends the operator's
own Claude login; it runs only through `drt run`. `drt plan`/`drt apply`,
`drt retry`, `drt test`/`drt build`, and library/orchestrator execution remain
fail-closed; they never call the model. `skip_unchanged` requires `sync.ai.key`
or the destination's `upsert_key`; drt never hashes the whole row and uses the
configured state's atomic AI sidecar.

Batch mode also refuses `sync.match_policy` other than `upsert`, because a
skipped row would discard its paid result.

### Tune a realtime step with `drt ai-preview`

Use the explicit, spend-bearing CLI command when tuning a prompt or
`output_schema`:

```bash
drt ai-preview classify_users --rows 5
drt ai-preview classify_users --rows 3 --output json
```

`claude_code` is not supported by `ai-preview`, because its output cannot be capped per call.

`--rows` limits model calls, not the source read: the sync's query is sent to the
source as written. On a warehouse that bills by data scanned, such as BigQuery, a
three-row preview can cost the same query as a full run. Point the sync at a small
or partition-filtered model while tuning.

The default sample is 5 rows and the hard maximum is 20. `--rows` caps model
calls and rows read from the returned result. Each selected row gets exactly
one provider attempt; preview never retries, even when the sync retry policy
allows retries. It does not add a SQL limit: the source query still runs as it
would for `drt run`, so a warehouse may scan and bill the full query.
Destination lookup tables are read as they are for `drt run`. The command
accepts only `sync.ai.mode: realtime`; it rejects batch mode and
`sync.ai.narrative` before reading the source or calling a provider.
It uses the real row order:

```text
lookups → computed_fields → field_mappings → sync.mask → prompt → model → row.ai
```

This means values added by a destination lookup and values renamed by a field
mapping are available to the prompt, while configured masked values remain
masked. The command preflights the selected rows before the first generation,
enforces `sync.ai.max_rows` and `sync.ai.max_input_tokens`, and sends the
configured `sync.ai.max_output_tokens` on every request. Provider output is
validated against `sync.ai.output_schema`.

Preview output is terminal-only: text mode renders a small table and
`--output json` renders one JSON object. Prompts, source rows and model output
are not logged or persisted. The command never calls a destination load or
finalizer, state/watermark/AI sidecar, DLQ, or history write, and it runs no
hooks. It does read the source and any destination lookup tables, and those
reads can still incur the normal warehouse/database cost. For cursor-based
incremental syncs it reads the existing watermark and applies the same
filtering as `drt run`; it never writes the watermark. Incremental snapshot-diff
and windowed-backfill modes are refused because their normal run lifecycle
cannot be reproduced cleanly by this command.

This is intentionally a CLI-only gap. It is not exposed through MCP because
it performs explicit model generation and displays potentially sensitive
output directly to the operator who opted in.

### A1 read-only AI lookups

ADR 0033 A1 supports static warehouse/database enrichment under
`sync.ai.lookups`. Each query is executed once through the source connector,
then indexed and joined in memory after computed fields, field mappings and
`sync.mask` have run. Queries must be one read-only `SELECT` or `WITH`
statement; row values and templating are rejected.

```yaml
sync:
  ai:
    lookups:
      - name: segment
        query: "SELECT segment_id, tier FROM segments"
        match: {segment_id: segment_id}
        columns: [tier]
        use: context
        max_result_rows: 1000
        on_missing: "null"
```

The exact keys are `name`, `query`, `match`, `columns`, `use`,
`max_result_rows`, and `on_missing`. `match` maps an unmasked prepared row
field to an unmasked result column; a field covered by `sync.mask` is rejected.
`columns` is the explicit result allowlist. `use: context`
keeps the values out of direct destination delivery only; the model still
receives them and can copy them into its structured output. Do not put values
in a context lookup that the destination must never receive. `use: output` keeps
them under `row.ai.tools.<name>` for the destination. A missing match is either
`null` or a fail-closed row error according to `on_missing`. Duplicate match keys,
result-row overflow and query errors stop before model spend. Lookup values are
included in the model input-token guard and in `skip_unchanged` fingerprints.

Context values are removed before destination, result, plan, alert, DLQ, audit
and state boundaries; this does not prevent the model from returning a copied
value in `row.ai` or another configured output column. A1 is limited to
realtime `drt run`, `drt run --dry-run`,
and `drt ai-preview`; batch mode, `drt plan`, and `drt ai-compare` reject a
sync that declares lookups.

### Compare prompt versions with `drt ai-compare`

Use labelled examples to compare prompt files without reading the sync source:

```bash
drt ai-compare classify_users \
  --examples eval/examples.yml \
  --version baseline=prompts/classify-v1.j2 \
  --version candidate=prompts/classify-v2.j2 \
  --value-field label \
  --output json
```

The examples file is versioned and strict; unknown fields are rejected:

```yaml
version: 1
examples:
  - id: first                  # optional and never printed
    input: {name: Ada}
    expected: "person"
```

`input` is prepared like an AI source row before it is rendered as `row`: pure
`computed_fields`, `field_mappings`, and `sync.mask` transformations are applied
in that order. Destination lookups are not read by this source-free command.
`--value-field` must name a non-null string property in
`sync.ai.output_schema`, optionally with a string-only `enum`. Matching uses
exact string equality. The command reports only total, correct, and incorrect
counts per prompt version and expected value; it never prints inputs, prompts,
predictions, example IDs, or provider error text.

Every version receives the complete examples file. The row hard maximum (20)
still limits the examples file, while `sync.ai.max_rows` limits the total
provider calls across all examples and versions (`examples × prompt versions`).
`sync.ai.max_input_tokens` likewise limits the aggregate estimated input tokens
across all versions. Both guards are checked before the first generation;
examples are never truncated. Configured `sync.ai.max_output_tokens` is checked
per response. Each row gets one provider attempt with no retries. Only realtime
API providers are supported; batch mode and `claude_code` are refused. The
command refuses `sync.ai.output_columns` and `sync.ai.deliver_if`, because those
options describe destination delivery rather than comparison. It never reads the source, writes a destination, state, cache, history,
DLQ, or run result.
## Delivering a row when AI fails

The default is fail-closed:

```yaml
sync:
  ai:
    on_failure: error # default; refusal, invalid output/truncation,
                      # delivery-unknown, and exhausted provider retries fail the row
```

Realtime `drt run` can opt into delivery without model output:

```yaml
sync:
  ai:
    on_failure: deliver_without_ai
```

Only row-level model outcomes are degradable: refusal, invalid or truncated
output, delivery-unknown, and exhausted retries from the HTTP providers
(`anthropic`, `gemini`, `openai`, and `openai_compatible`). Configuration,
authentication (including provider HTTP 401/403), `max_rows`, and
`max_input_tokens` errors remain fatal. The option is rejected for
`mode: batch`, for run-level `narrative` (which has its separate artifact
failure policy), and for
`provider: claude_code`; Claude Code process exits, expired or missing login,
missing binary, and workspace/setup failures cannot be distinguished safely
from an ambiguous invocation. Plan and `drt plan --generate-ai` continue to
fail closed.

With `on_failure: error` (the default), successful destination records are
unchanged by the AI failure policy: drt never adds `ai_failed` or another
synthetic field. `deliver_without_ai` is a configuration error unless the
destination type is `slack`, `discord`, `teams`, `email_smtp`, or `twilio`. Those
five loaders build their outgoing payload from user templates only; destinations
such as REST, SQL, storage, staged upload, and SendGrid copy raw record fields
or otherwise have a non-template payload shape and are rejected. Slack,
Discord, and Teams must set `destination.message_template` explicitly because
their default sends the raw row.

For an allowed destination, every delivered row has the same synthetic shape:
successful rows carry `row.ai` plus `row.ai_failed == false`; degraded rows
carry `row.ai` with every top-level `output_schema` property set to `null` plus
`row.ai_failed == true`. These keys are always available to the destination
templates, so no template-reference detection or per-field allowlist is
needed. DLQ records strip both synthetic keys before persistence and replay;
they are never sent with the AI-only shape into another destination.

The run result and CLI summary include the additive counter
`ai_rows_delivered_without_ai`. A destination failure for such a row is an
ordinary destination failure. Failed model rows are never written to the
`skip_unchanged` cache. With an incremental sync, a row delivered without AI
is considered delivered and is **not retried** merely because its model call
failed; use the normal source/destination replay mechanisms if a later model
attempt is required.

Before any AI provider call, drt checks each configured `sync.mask` field on
the first non-empty batch after destination lookups, `computed_fields`, and
`field_mappings`. If a field is absent from every row in that batch, the AI
sync fails closed and names only the configured field (never a row value), so
a typo cannot send that column to the model. A present field whose value is
`null` is valid. The same check applies to realtime, batch, and dry-run AI
paths. Syncs without `sync.ai` keep their existing best-effort masking and
emit one warning per run for a field absent from that first non-empty batch.
A source whose rows omit a key entirely (rather than returning `null`) can be
refused when the field only appears in later batches; return the key in every
row, for example with an explicit column in the source query.

`sync.mask` applies to source-row values and to AI lookup result columns whose
names match configured mask fields. It is not applied to values the model
generates, including values copied into `output_columns`; configure the output
schema and destination deliberately if generated values need different
handling.

AI preflight and execution read the source separately and do not retain a
source snapshot between those phases. If source data changes after preflight,
an `on_missing: error` lookup can therefore fail during execution after model
calls for earlier rows have already happened. The error does not claim that the
run made no model calls; use a stable source snapshot when that guarantee is
required.

The durable PR 2 sidecar is an additive recovery capability, separate from the
`skip_unchanged` cache and the frozen state protocol. It stores one atomic,
sync-scoped pending record under `.drt/state/ai-batch/` for local state, or the
equivalent conditional object-store namespace for GCS/S3. Its
`AiBatchPostMaskRow` snapshot is by contract the complete user row after
`sync.mask`; it is not a generic request or provider-payload container.
`sync.mask` transforms only configured fields, so columns not selected for
masking remain verbatim in the snapshot. The local sidecar therefore may
persist any such unmasked user column at
`.drt/state/ai-batch/<sync>.json`; GCS and S3 use the equivalent conditional
object-store namespace. The record contains only that snapshot, strict JSON
cursor/identity metadata, opaque custom IDs, run/config fingerprints, provider
batch ID when known, and lease timestamps. Unknown record fields are rejected,
and snapshots/cursors reject tuples, sets, bytes, non-finite numbers, and other
values outside the JSON data model. The sidecar cannot verify that the caller
applied `sync.mask`, so operators must configure masking for every field that
must not be retained there.
Its lifecycle is `prepared → submitting → accepted → in_progress → ended →
applied`; a lost create response becomes blocking `submission_unknown`. A
process exit while the record is still `prepared` is recoverable: the next run
atomically scrubs and replaces that never-submitted manifest before creating a
new batch. Active leases refuse a second claimant and expired leases may be
reclaimed. The
manifest is scrubbed when application reaches `applied`. The initial sidecar
expiry is 24 hours, but an `ended` batch with unconsumed results is retained for
Anthropic's 29-day result-retention window so it remains resumable. Warehouse state
backends remain unsupported because their sidecar compare-and-swap guarantees
are not established. The Anthropic adapter's isolated create, status, streamed
results and cancel operations, plus engine submission, polling, recovery and
destination wiring, are tested with fake transports.

The sidecar JSON has `schema_version: 1`; a missing or unknown version is a
content-free, fail-closed error and there are no migrations. Its audit trail is
limited to 8 entries. Applied-row identity history is stored as an identity
count plus a SHA-256 digest, never as a per-row hash list. Manifest cursors are
only `null`, a string of at most 1024 characters, an integer, or a finite
floating-point value; a two-value window must use explicit typed fields rather
than a cursor collection.

`submission_unknown` has an operator-only reconciliation capability in the
sidecar. The operator may confirm that the provider accepted the batch (and
must supply its provider batch ID), or confirm that it was never submitted;
the latter moves the record to `expired` so normal cleanup/recycle can proceed.
Accepted reconciliation restores the original record lifetime from the
reconciliation time. An expired record that still has a provider batch ID may
only be cleaned up/recycled with `provider_batch_terminal=True`, after the
operator has confirmed that provider batch is terminal; that confirmation is
recorded in the cleanup audit event.
Both choices require bounded, non-empty actor and reason references, use a
compare-and-swap fencing token, and write an audit event. Actor and reason
references are limited to 256 characters. Reconciliation never submits a
batch and is rejected from every other state. The `drt ai-batch` commands never
call the provider.

### Anthropic batch execution

Batch mode is deliberately narrow: only `drt run` may submit it, and it refuses
backfill, `--threads > 1`, staged destinations, `destination.manage_table`,
`state.idempotency`, the audit trail, `incremental_strategy: diff`, and any
configuration that would require more than one provider batch. It also accepts
only the explicit keyed SQL allowlist: PostgreSQL, DuckDB, Snowflake,
BigQuery, Databricks, and SQL Server, each with `destination.upsert_key`; the
last five additionally require `destination.mode: merge`. ClickHouse,
Redshift, files, storage, message/webhook/email, and every insert/append target
are refused. `sync.mode: replace` and `sync.mode: mirror` are refused as
destructive replay modes. The whole source is read and guarded before the create
request. A known provider batch ID is
saved before polling; a crash or destination failure resumes that same batch
and never creates a replacement. An ambiguous create becomes
`submission_unknown` and remains blocked until the sidecar is reconciled.

Before creating a new provider batch, drt refuses the complete input when any
`destination.upsert_key` column is NULL or when two rows have the same key
tuple. The refusal happens before the provider submission, so it cannot create
a paid batch. This check applies to composite keys as one tuple.

`sync.hooks` cannot be combined with `sync.ai.mode: batch`. This is rejected
during configuration validation and again at the engine boundary, before source
extraction or any AI provider call.

Delivery is at-least-once into the keyed target. A crash after a destination
write, or a lease expiring during a long load, may replay a result; the
allowlisted keyed upsert/merge target makes that replay converge. After a lost
lease, delivery is still at-least-once: drt records the returned destination
result before surfacing the lease error, but leaves the provider batch
replayable. A hung state-store call can stall the run while that result is being
persisted. The `ended` sidecar is marked `applied` and cleaned only after every
successful AI result has been delivered by the destination. Any destination
failure keeps the paid batch pending, regardless of `on_error: skip` or
`on_error: fail`; the watermark does not advance. The next run resumes that
same provider batch and does not submit a new paid batch.

#### Batch recovery

- **`submission_unknown`:** check the provider batch list, then use
  `drt ai-batch resolve <sync> --accepted <batch-id> --reason <text>` or
  `drt ai-batch resolve <sync> --never-submitted --reason <text>`. Both ask for
  confirmation unless `--yes` is passed. A wrong `--never-submitted` can pay
  twice, and a wrong batch ID cannot be corrected later. These commands never
  call Anthropic or inspect it automatically; do not delete the record by hand.
- **Permanently failing destination rows:** rerun to retry delivery of the same
  paid results. If the provider batch is terminal and the rows are intentionally
  being abandoned, first confirm that no `drt run` for the sync is still active,
  including one stalled in a state-store call. Only then use `drt ai-batch
  discard <sync> --yes`; it scrubs the recovery manifest and permits a future
  run to start fresh. It refuses active or ambiguous submissions. Expired
  results require the same operator confirmation; an expired lease alone does
  not prove that a run has stopped.

`drt ai-batch status` prints only bounded state, batch ID, timestamps, counts,
and next-action guidance; it never prints keys, prompts, or row values.
`drt run --dry-run` does not submit or poll a batch. Recovery CLI commands do
not submit, poll, or cancel a provider batch. All automated
coverage uses fake clients or `httpx.MockTransport`; no paid API call is made.

```yaml
sync:
  mask:
    email: redact
  ai:
    provider: anthropic
    mode: realtime
    model: claude-sonnet-5-5
    prompt: 'Classify this customer: {{ row | tojson_safe }}'
    # Use exactly one of prompt and prompt_file.
    # prompt_file: prompts/classify-customer.md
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
    # Anthropic Message Batches (one provider batch per sync)
    # mode: batch
    # batch:
    #   max_requests: 10000
    #   poll_interval: 60s
```

OpenAI API and verified OpenAI-compatible endpoints use the same shape:

```yaml
sync:
  ai:
    provider: openai
    mode: realtime
    model: gpt-4.1-mini
    prompt: 'Classify this customer: {{ row | tojson_safe }}'
    output_schema:
      type: object
      properties: {segment: {type: string}}
      required: [segment]
      additionalProperties: false
    auth: {api_key_env: OPENAI_API_KEY}
```

For `provider: openai_compatible`, `base_url` is required and the endpoint
must be explicitly verified for strict structured output:

```yaml
    provider: openai_compatible
    base_url: https://llm.example.test/v1
    allow_private_hosts: false  # set true only for an intentionally private/local endpoint
    compatible_profile:
      strict_json_schema: true
```

Compatible endpoints do not claim portable token counting. When
`max_input_tokens` is omitted, drt does not call a token counter and runs
without an input-token limit; `max_rows` and the other sync guards still
apply. If `max_input_tokens` is explicitly configured, preflight fails closed
because the endpoint has no verified exact counter; drt never substitutes a
character-based estimate. HTTPS is required for API-key delivery. Literal
localhost, loopback, private, and link-local addresses require the explicit
`allow_private_hosts: true` opt-in; only an opted-in loopback endpoint may use
plain HTTP. Validation checks the literal host in `base_url` only: drt does not
resolve hostnames. The API key is sent to whatever endpoint the operator
configures, so a hostname that resolves to a private range is the operator's
responsibility; DNS-time checks would also be inherently racy. URL userinfo,
query/fragment credentials, cloud-metadata targets, and cross-origin redirects
are rejected.

The block is strict: unknown fields, unsupported providers/modes, malformed
Jinja, and invalid JSON Schema are rejected by `drt validate`. The reserved
`mode: batch` is accepted only with `provider: anthropic`; its bounded
`batch.max_requests` and positive `batch.poll_interval` settings are validated.
The engine and isolated Anthropic adapter
checks provider request-count and serialized-body bounds, maps streamed results
by custom_id, and reports ambiguous creation as delivery-unknown without an
automatic retry. Batch mode also requires an atomic AI
sidecar-capable state backend (local, GCS, or S3), rejects replace/mirror and
append-only destinations, and is never allowed with `drt apply --exact`.
top-level `ai` row namespace cannot be used by declared columns, mappings, or
keys. `skip_unchanged: true` requires `sync.ai.key` or a destination
`upsert_key`; its durable sidecar behavior is described below.
`sync.ai` cannot be combined with `sync.mode: replace` or `sync.mode: mirror`:
those modes can change or delete destination rows before a failed AI row is
known. An incremental sync also cannot use an append-only
`destination.mode: insert`, because replay after an AI failure would duplicate
rows; use `destination.mode: merge` with an `upsert_key` instead.

### Mapping output to destination columns

By default, a successful model response is delivered unchanged under the
reserved top-level `ai` key. `output_columns` is an optional mapping from
top-level `output_schema.properties` names to destination columns. Set
`include_ai: false` when the nested JSON object should not also be delivered:

```yaml
sync:
  ai:
    output_schema:
      type: object
      properties:
        segment: {type: string}
        explanation: {type: string}
      required: [segment, explanation]
      additionalProperties: false
    output_columns:
      segment: customer_segment
      explanation: customer_explanation
    include_ai: false # default: true
```

Only declared top-level schema properties may be mapped. Destination names
must be distinct and must not collide with source columns, `field_mappings`
columns, metadata columns, keys, or the reserved `ai` namespace. These checks
run during `drt validate`, before extraction or model spend. At runtime, drt
also refuses a mapped target that is already present in an actual row,
case-insensitively, before prompt rendering or token counting. Optional schema
properties are omitted from the mapped column when the provider omits them;
an explicit JSON `null` is delivered as `NULL`.

Mapped AI columns are validated during configuration, before extraction or any
provider call. Each mapped property must have one determinable JSON type: a
single scalar type, an object, or an array. Nullable forms are supported when
there is exactly one non-null type; mixed unions, `$ref`, and mixed-type
`enum`/`const` schemas are rejected. Scalar columns retain their scalar type,
while objects and arrays map to destination JSON. Destination-specific schema
or type incompatibility is still detected when the generated record is sent
to that destination. When introducing a mapping, try it with a small
`max_rows` first.

The mapping is applied consistently to fresh realtime results, validated
`skip_unchanged` cache hits, Anthropic batch results and batch cache hits. The
mapped columns are part of the ordinary destination record, so they also flow
into managed-table schema reconciliation and are retained in DLQ records for
replay. Cache sidecars continue to store the validated AI object rather than
the destination-shaped row.

drt checks the mapping against the output schema, not against the destination
table. A column whose type cannot hold the value fails at write time, after the
model has been called. Before a large run, try one row with
`drt run --select <sync> --limit 1`.

### Run-level narrative snapshot, chunk/reduce, and artifact execution (ADR 0032)

`sync.ai.narrative` uses one run-scoped post-mask snapshot. A
`drt run --dry-run` or `drt plan` performs one source extraction,
applies the normal lookup/computed-field/mapping/mask order, and materializes
the bounded post-mask rows in process memory. It then canonicalizes the rows in
the configured `order_by` order (using `snapshot_key` as an explicit tie
breaker when configured) and reports only the row count, ordering and SHA-256
digest. Source arrival order is never used. Missing order fields and duplicate
order keys fail closed.

The snapshot metadata is safe to include in dry-run output, plan JSON and run
results; raw rows and prompts are not included. The chunk/reduce plan
partitions by bounded row count, serialized bytes and provider token estimates,
reserves the complete call/input/output budget before generation, and validates
both bounded chunk outputs and the configured final schema. On a real `drt run`,
generation happens only after the destination has finalized a complete,
failure-free run. The only supported delivery is an explicit `run_artifact`
path such as `narratives/{sync_name}/{sync_run_id}.json`; the artifact contains
the validated output and bounded metadata, never the prompt, input rows, chunk
summaries, credentials or raw provider errors. `on_error: skip` is the only
supported narrative policy: a budget, provider, validation or artifact error
leaves the table run successful and records a bounded warning. Narrative
capture stops at the first narrative limit, while normal extraction and
destination delivery continue for every row. A skipped narrative is not
retried automatically, even when the normal watermark advances. `skip_unchanged`,
destination-row delivery, Slack/alert delivery, Claude Code, and batch mode are
not supported yet. OpenAI-compatible endpoints do not provide the verified
token estimate required by preflight. Gemini is supported for narrative and
group-summary execution: drt removes the internal `maxLength`/`maxItems`
keywords from Gemini requests and validates those bounds locally on each
response; a violation fails closed and skips the summary.
`on_error: fail` is rejected during configuration validation as not supported
yet. Before any provider generation, `drt run` requires the artifact writer and
reuses an existing matching run-scoped artifact without calling the provider
again. Concurrent runs with the same `sync_run_id`, or a crash after
generation but before the atomic artifact write, can both pay for generation
twice; no separate durable generation ledger is used. A delivery-unknown or
otherwise skipped narrative is not retried automatically.

### Repository prompt files

Use `prompt_file` when a prompt is easier to review as a version-controlled
file:

```yaml
sync:
  ai:
    provider: openai
    mode: realtime
    model: gpt-4.1-mini
    prompt_file: prompts/classify-customer.md
    output_schema:
      type: object
      properties: {segment: {type: string}}
      required: [segment]
```

Exactly one of `prompt` and `prompt_file` is required. The file path is
relative to the project root, not the current working directory or sync YAML;
absolute paths, URI schemes, `..` traversal, environment/Jinja expressions,
symlinked files or directories, non-regular files, oversized files, invalid
UTF-8, empty files, and invalid Jinja are rejected by `drt validate`. Reads
are bounded to 1 MiB and do not follow symlinks. The file uses the same strict
sandboxed Jinja environment as an inline prompt and receives only the
post-mask `row`; it cannot include another file or access the filesystem.

At runtime drt re-reads and hashes the file before any provider call. Its
normalized project-relative path, byte size, and SHA-256 are safe metadata in
dry-run output; prompt contents are not printed or persisted. The content hash
and path also participate in `skip_unchanged`, so renaming or changing any
part of the file invalidates cached model output. Masking and rendering order
remain unchanged: computed fields → lookups → field mappings → `sync.mask` →
prompt rendering.

### Static context blocks

Use `context` for small, reviewed repository-owned material that should be
available beside every row prompt:

```yaml
sync:
  ai:
    prompt: 'Classify this customer: {{ row | tojson_safe }}'
    context:
      - name: classification-rubric
        file: prompts/classification-rubric.md
      - name: product-taxonomy
        text: |
          Use only these categories: core, premium, enterprise.
```

The list order is stable and names must be unique. Each block has exactly one
of `text` or `file`; both are literal static content, not Jinja templates, and
block names are not prompt variables. Context files use the same project-root,
no-traversal, no-symlink, regular-file, bounded UTF-8 rules as `prompt_file`.
Remote URLs, environment interpolation and dynamic/row-templated context are
rejected. Context is operator-owned reviewed input: `sync.mask` applies only to
rows, not to context.

Every uncached row's provider-native token guard includes the complete system
context, rendered post-mask prompt and output schema. Context names, sizes,
paths and SHA-256 hashes may appear in dry-run metadata; context content never
appears in logs, plans, run results, alerts or DLQ entries. Changing a block's
name, order, text, file path or file content invalidates `skip_unchanged`.

Prompt preparation follows the normal sync pipeline:

`computed_fields` → destination lookups → `field_mappings` → `sync.mask` →
prompt rendering.

Masking therefore happens before a prompt can see a value, including values
added by a lookup. The prompt uses the project's strict sandboxed Jinja
renderer and only receives `row`.

`drt run --dry-run` renders one prompt for each eligible row and reports the
prompt count and provider-native token estimate without a generation call. For
OpenAI, the `responses/input_tokens` estimate includes the system/user messages
and structured output schema, then adds a conservative safety margin. Gemini
uses its native count. Compatible endpoints report no input-token estimate when
the limit is omitted; an explicitly configured limit fails closed without a
verified counter.
`max_rows` is checked before any model spend. `max_input_tokens` is also
checked for providers with a configured token limit. Prompt previews are
omitted unless `--verbose` is requested, and are bounded and redacted.
`--dry-run --diff` may still show deterministic source changes, but does not
invent an AI result.

The preflight consumes the source stream without retaining its rows. Once the
guards pass, the ordinary dry-run pipeline re-extracts the source for its load
pass. This means preflight and dry-run can observe different source snapshots
if the source changes between extractions: the AI prompt count and any enabled
token estimate come from the preflight extraction, while the dry-run rows and
diff come from the second extraction. This is a known phase-one limitation.
The execution/generation phase also re-extracts the source and enforces the AI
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

Cache storage is best-effort. If a cache read or write raises an exception, drt
treats the read as a miss or continues after the write, emits one bounded
warning for that operation in the run result/logs, and carries on without cache
support. The warning names only the sync, operation (`read` or `write`), and
exception class; the exception text and cached/model data are not exposed.

### `deliver_if` (owner-approved first slice)

Use `deliver_if` to deliver only rows whose validated per-row AI output has an
exact value:

```yaml
sync:
  ai:
    prompt: 'Classify {{ row | tojson_safe }}'
    output_schema:
      type: object
      properties:
        segment: {type: string}
      required: [segment]
    deliver_if:
      path: segment
      equals: qualified
```

`path` must name a declared, required top-level property in `output_schema`.
`equals` is one exact JSON value. The first slice intentionally has no
expressions, comparisons, regex, AND/OR, or source-field predicates. Invalid
shapes are configuration errors.

The condition is evaluated after the provider result is schema-validated and
attached under `row.ai`, including `skip_unchanged` cache hits. A non-matching
row is a normal skip: it is not a failure, DLQ entry, destination input, or
idempotency-ledger mark. A fresh non-matching result is still cached by
`skip_unchanged`, and changing only `deliver_if` does not invalidate that cache.
The text summary reports `AI deliver_if skipped`; JSON and `run_results.json`
report `rows_skipped_ai_filter`.

In incremental cursor mode, a filtered row may be passed by the cursor, so
loosening the condition later does not resend rows whose cursor was already
passed. `--limit` retains its existing behavior and never advances the
watermark.

`deliver_if` cannot be combined with `on_failure: deliver_without_ai`: a row
whose AI call failed has no condition value to evaluate. Likewise,
`output_columns` cannot be combined with `deliver_without_ai`, because degraded
rows do not have safely renderable mapped values for destination templates.

This slice is supported for ordinary realtime `drt run` and opted-in realtime
MCP/serve/integration execution for providers those entry points permit. The
experimental `claude_code` provider remains a normal-`drt run`-only path, as
documented above. It is
refused before extraction/provider work for mirror and replace modes, batch
AI, dry-run, `drt plan`, `drt apply`/exact replay, backfill, and staged
destinations. `drt retry` remains refused for `sync.ai` by the existing
fail-closed retry behavior; it does not rerun AI or re-evaluate the condition,
and deliver_if-filtered rows never enter the DLQ.

### OpenTelemetry metadata spans

When OpenTelemetry tracing is configured, each realtime provider generation
call emits one child span beneath `drt.sync.run`: `chat <model>` for Anthropic,
OpenAI and verified OpenAI-compatible providers, or
`generate_content <model>` for Gemini. The span follows the logical generation
call, not individual HTTP retries. A valid `skip_unchanged` cache hit emits no
generation span because no provider call occurs.

AI spans are metadata-only. They contain the ADR 0028 allowlist for operation,
verified provider identity, request/response model metadata, provider host and
port, JSON output type, max output tokens, bounded finish/error metadata,
provider-reported usage, and the bounded `drt.ai.outcome`. They never contain
prompts or context, `row.ai`, customer keys or key hashes, headers, full URLs,
provider bodies, or raw exception text. Span/exporter failures are isolated and
cannot change retries, destination writes, DLQ behavior, cache writes, or
watermarks. Content tracing and batch lifecycle spans are not enabled.

The sidecar contains model output, which may be sensitive. Protect and retain
it according to the configured state backend's security and retention policy;
it is never written to the destination, plan payload, logs, run results, or
DLQ.

The provider contract is internal and provider-neutral. It covers request
rendering, output schema, token estimation, error classification, usage
reporting, and the outcomes `success`, `refusal`, `invalid_output`,
`retryable`, and `delivery_unknown`. The OpenAI adapters use base-dependency
`httpx`; no vendor SDK or new extra is needed. The optional
`pip install 'drt-core[ai]'` extra remains for Anthropic and is imported
lazily. A documented rate-limit 429 (`rate_limit_exceeded` or `slow_down`) may
retry with bounded backoff and a valid `Retry-After`; quota and billing 429s
are fatal. A proven pre-send transport failure may retry; timeouts, resets,
5xx responses and dropped responses after send become delivery-unknown and are
not replayed. Unknown 429 bodies are delivery-unknown.

Provider HTTP configuration/authentication failures (400, 401, 403 and 404)
are run-level fatal errors, not row-level DLQs. Under `on_error: fail`, the
first refusal, invalid output, or delivery-unknown result stops the run before
the next batch, finalization, or sync-state/watermark persistence. Under
`on_error: skip`, the failed row goes to the DLQ and the watermark is capped at
that row's position for the rest of the run. Prompts and credentials are not
put in the DLQ, but the failed row itself, after `sync.mask`, is stored there
for retry; mask sensitive columns accordingly.

If graceful shutdown cancels AI rows, the run restores the durable watermark
from before the run rather than inferring a safe value from row order. Confirmed
non-staged deliveries remain successful, but they are sent through the
destination again on the next run; `skip_unchanged` can avoid model spend for
those rows only when their destination confirmation already wrote the AI
sidecar. A staged destination does not finalize interrupted buffers, so its
rows are not checkpointed and are not added to that sidecar.

If graceful shutdown cancels AI rows, the run restores the durable watermark
from before the run rather than inferring a safe value from row order. Confirmed
non-staged deliveries remain successful, but they are sent through the
destination again on the next run; `skip_unchanged` can avoid model spend for
those rows only when their destination confirmation already wrote the AI
sidecar. A staged destination does not finalize interrupted buffers, so its
rows are not checkpointed and are not added to that sidecar.

With `on_error: fail`, a shared stop flag prevents workers from starting new
provider calls once they observe the flag. A worker that already passed that
check can race with the failure and start its call anyway; at most
`sync.ai.concurrency - 1` such calls may still be made and billed after the
failure. For a fatal provider error, HTTP calls already in flight cannot be
force-cancelled, so drt ignores their results and waits for at most one second
for them to exit before returning the fatal error.

The OpenAI API adapter follows [structured outputs](https://developers.openai.com/api/docs/guides/structured-outputs), [input token counting](https://developers.openai.com/api/docs/guides/token-counting), and [rate-limit](https://developers.openai.com/api/docs/guides/rate-limits) documentation. It sends Chat Completions `response_format` with `json_schema` and `strict: true`, validates the complete response against the configured schema, and rejects unsupported schema keywords before spend.

OpenAI data handling: API data is not used to train OpenAI models unless the
customer opts in. Abuse-monitoring logs may contain prompts and responses and
are retained for up to 30 days by default; endpoint application-state
exceptions and retention controls still apply. For OpenAI-compatible endpoints,
retention and training behavior is **unverified** and remains the operator's
server/gateway policy. drt never logs, stores, or places API keys in URLs, and
does not put prompts, outputs, raw provider errors, or key material in
run-results, alerts, or DLQ entries.

The adapter follows Anthropic's [structured outputs](https://platform.claude.com/docs/en/build-with-claude/structured-outputs), [token counting](https://platform.claude.com/docs/en/api/beta/messages/count_tokens), [prompt caching](https://platform.claude.com/docs/en/build-with-claude/prompt-caching), and [stop-reason](https://platform.claude.com/docs/en/build-with-claude/handling-stop-reasons) documentation. The SDK's [retry configuration](https://platform.claude.com/docs/en/cli-sdks-libraries/sdks/python) is set to `max_retries=0`.

## `claude_code` provider (experimental)

The `claude_code` provider is an explicit, experimental opt-in for macOS and
Linux (on Windows, run drt in WSL). It runs the
unmodified `claude` executable installed and signed in by the operator, once
per row, from a fresh empty temporary working directory. It deliberately does
not set `CLAUDE_CONFIG_DIR`: a new config directory has no subscription login,
because Claude Code login is keyed to the normal config directory (including
the macOS keychain / `~/.claude/.credentials.json`). `--setting-sources project`
then limits settings discovery to the empty project directory, so user and
local customizations are not loaded while the normal subscription login remains
usable.

The invocation is `-p` with `--output-format json --json-schema <schema>` and
the required CLI isolation flags `--setting-sources project`,
`--strict-mcp-config`, `--disable-slash-commands`, `--tools ""`,
`--no-session-persistence`, `--max-turns 3`, and
`--permission-mode dontAsk`. drt sets
`CLAUDE_CODE_SKIP_PROMPT_HISTORY=1` as an additional session-history guard.
The provider checks `claude --version` and `claude --help` before the first
model request and refuses a binary that does not document the required
isolation and structured-output flags with `claude binary too old: upgrade`.
`--max-turns 3` is passed on every invocation (structured output can need more
than one turn, so a row may use more of your usage limit), but is not required to
appear in `claude --help` because current Claude Code accepts it without
listing it there. The provider is serialized to one child
process at a time; `sync.ai.concurrency` defaults to 1 for this provider and
cannot exceed 4. This limit is local to one drt process; it does not coordinate
separate drt processes that share the same Claude login. Those processes can
collide while refreshing the login. Schedule runs so they do not overlap.

`--bare` is intentionally not used: Claude Code's headless documentation says
that bare mode does not use a claude.ai subscription login. The empty cwd and
selected setting source are containment measures, not an OS-level security
boundary; managed policy and environment-level behavior remain outside drt's
control.

The official documentation relied on here is quoted and linked for auditability:

> “loads only managed settings and `--settings`.”
>
> “Use `""` to disable all” and “The flag doesn’t affect MCP tools.”
>
> “Disable all skills and commands for this session.”
>
> “Skip the MCP servers configured in places such as `.mcp.json`,
> `~/.claude.json`, or a plugin.”
>
> “Disable session persistence so sessions are not saved to disk and cannot be
> resumed.”
>
> “The `CLAUDE_CODE_SKIP_PROMPT_HISTORY` environment variable does the same in
> any mode.”
>
> “In this mode, Claude Code doesn’t use your claude.ai login” (about
> `--bare`).

Sources: [headless mode](https://code.claude.com/docs/en/headless) and the
[CLI reference](https://code.claude.com/docs/en/cli-reference). These links
are authoritative for the quoted behavior. drt does not send an empty
`CLAUDE_CONFIG_DIR`, `--settings`, or `--mcp-config`, and does not claim to
disable telemetry because no documented telemetry-disable variable was found.

`claude_code` cannot be combined with `on_failure: deliver_without_ai`.
Non-zero exits, expired or missing login, a missing binary, and workspace/setup
failures remain fatal: no destination write is attempted and an incremental
watermark is not advanced.
The child explicitly sets `CLAUDE_CODE_SKIP_PROMPT_HISTORY=1`; it is not
inherited from the parent.

```yaml
sync:
  ai:
    provider: claude_code
    mode: realtime
    enabled: true
    acknowledge_experimental: true
    binary: /usr/local/bin/claude
    model: claude-sonnet       # optional
    effort: low                # optional
    max_budget_usd: 0.05       # optional client-side budget hint
    timeout: 120s              # optional; drt's process timeout
    env_passthrough:           # optional; additional named variables to pass
      - MY_CLAUDE_ENDPOINT
      # CI only: set this after `claude setup-token`.
      # - CLAUDE_CODE_OAUTH_TOKEN
    prompt: 'Classify this customer: {{ row | tojson_safe }}'
    output_schema:
      type: object
      properties: {segment: {type: string}}
      required: [segment]
```

This is a compliance boundary: drt never reads, stores, forwards, or asks for
Claude credentials or session tokens, never offers a login flow, and does not
put credential values, prompts, output, or stderr in logs, the DLQ, or
`run_results.json`. drt never creates, copies, reads, stores, or modifies
Claude credential files; it simply starts Claude Code with the operator's
existing login environment. The child receives only an allowlist of runtime
variables: standard process variables, locale/terminal/proxy/TLS settings, and
explicitly requested safe names. `ANTHROPIC_API_KEY` and
`ANTHROPIC_AUTH_TOKEN` are never forwarded, even if a caller tries to name
them, because they override subscription authentication. Proxy variables
containing URL userinfo (for example,
`http://user:password@proxy.example`) are omitted by default. If that proxy
credential is intentionally required, list the exact variable in
`env_passthrough` to opt it in; this passes the parent value unchanged. The
`env_passthrough` setting passes names, not authored values. Unrelated parent
secrets are not passed to the child.

The only provider-specific credential variable accepted by `env_passthrough`
is the exact name `CLAUDE_CODE_OAUTH_TOKEN`. For CI, the documented operator
flow is `claude setup-token`, followed by making that operator-owned token
available to the job under `CLAUDE_CODE_OAUTH_TOKEN` and listing that name in
the config. drt only forwards the existing value; it never reads, stores,
logs, or validates the token. The exact-name exception is intentional despite
the normal credential-like-name rejection. Other accepted names are
`MY_CLAUDE_ENDPOINT`, `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, and their
lowercase proxy spellings. A subscription login remains usable because the
normal Claude config directory is not replaced.

The [Anthropic legal and compliance page](https://code.claude.com/docs/en/legal-and-compliance)
states that OAuth authentication is for ordinary individual use by purchasers
of Claude subscription plans; Team and Enterprise use is governed by
Commercial Terms. Before using this provider in CI, the operator must confirm
with their organisation that the intended use is covered by the applicable
Commercial Terms and internal policy. Shared or unattended automation should
otherwise use the `anthropic` provider or an API-key/cloud-provider setup.
A launch failure proven to happen before the child process starts may retry.
Invalid CLI flags are reported by Claude Code on stderr before the run starts;
drt recognizes the usage/unknown option shape as a fatal pre-send configuration
error and never retries it. Once a child has started, another exit or timeout is
delivery-unknown and is never automatically replayed. Child stdout is capped at
8 MiB and stderr is retained only in a small bounded buffer for classification;
exceeding the stdout cap kills the process group and reports `invalid_output`.
If Claude Code reports `another Claude Code process is refreshing the login`,
the child has already launched, so drt records a row-level DLQ outcome with
category `login_refresh_conflict` and does not retry it automatically. Keep the
provider's default `sync.ai.concurrency: 1`; this protects only concurrent
children within the current drt process. Resolve any competing process and
only then start a new run if the failed row should be attempted again.
`total_cost_usd`, when reported by Claude Code, is retained only as a
client-side estimate, not as a billing fact.

The inline `--json-schema` argument is limited to 64 KiB after UTF-8 encoding.
Claude Code's headless documentation documents the inline JSON option but no
schema-file alternative, so larger schemas are rejected during config
validation.

For JSON results, only `is_error: true` together with the documented
`stop_reason: refusal` is treated as a model refusal. Other error results are
kept content-free and classified from documented status/subtype fields: known
HTTP retry classes can retry, known client errors are fatal, and unclassified
post-launch errors remain delivery-unknown. The headless page does not fully
describe every error payload; the provider follows the fuller official Python
Agent SDK result-field reference where available.

`enabled: false` is rejected, and setting
`DRT_DISABLE_CLAUDE_CODE_PROVIDER` disables the provider with a clear error.
Each run emits one experimental-provider startup warning, not one warning per
row. Operators remain responsible for their own sign-in, organisation
approval, and applicable Anthropic terms and policies.

### `skip_unchanged`

When enabled, drt hashes the post-mask rendered prompt together with the
provider, model, output schema, and model-relevant AI configuration. The hash
and the validated `row.ai` result are stored in a sync-scoped `ai` sidecar of
the configured state backend. Local state uses `.drt/state/ai/<sync>.json`;
GCS and S3 use an equivalent conditional object. Sidecar writes are atomic.
Warehouse state backends and any backend without this atomic capability refuse
the option.

A matching entry reuses its cached `row.ai` values and still sends the row
through the normal destination pipeline. Cache hits do not consume `max_rows`
or `max_input_tokens`, and stale, corrupt, or fingerprint-mismatched entries
are treated as misses. `cache_ttl` defaults to no expiry and accepts values
such as `7d` or `1 hour`. Entries are written only after validated model output
and destination acceptance; a complete failure-free run prunes identities no
longer present in the source. The sidecar is cleared by `drt state reset`.

The Claude Code fingerprint includes forwarded environment names and the values
of non-secret endpoint-like variables such as `MY_CLAUDE_ENDPOINT` and proxy
settings. Credentials, tokens, credential-bearing endpoint values, and the
Claude login account are excluded. Therefore, switching the Claude account or
organisation, or changing a forwarded token, can still reuse cached output
produced under the previous account. To force fresh calls, clear that sync's AI
sidecar with `drt state reset <sync>` (local state is
`.drt/state/ai/<sync>.json`), or change a fingerprinted field such as the prompt
or model.

The sidecar may contain sensitive model output. It is never written to the
destination, plans, logs, run results, or DLQ.
## Text next to categorical fields

AI output is per row. The provider returns one JSON object, and drt merges that
object under the reserved `row.ai` key before the destination write. A category
and a short explanation can therefore travel together:

```yaml
output_schema:
  type: object
  properties:
    segment:
      type: string
      enum: [low, medium, high]
    explanation:
      type: string
      description: One short explanation for the selected segment.
  required: [segment, explanation]
  additionalProperties: false
```

This is the portable form: the category is constrained by `enum`, while the
description guides the model but is not itself a length or style constraint.
For a successful row, the destination-side record has the following shape:

```json
{
  "customer_id": 1,
  "ai": {
    "segment": "high",
    "explanation": "Annual value is above the high-value threshold."
  }
}
```

### Nullable or omitted narrative text

The nullable/optional shape depends on the selected provider's validator. The
following are the exact boundaries enforced by this repository before a model
call:

- **OpenAI and verified OpenAI-compatible endpoints:** strict mode requires
  every object property to appear in `required` and every object to set
  `additionalProperties: false`. To allow no explanation value, keep the
  property required and allow JSON `null`; the model must return
  `"explanation": null`, not omit the key:

  ```yaml
  provider: openai
  output_schema:
    type: object
    properties:
      segment:
        type: string
        enum: [low, medium, high]
      explanation:
        type: [string, 'null']
    required: [segment, explanation]
    additionalProperties: false
  ```

  Leaving `explanation` out of `required`, omitting
  `additionalProperties: false`, or omitting the key from the response is
  rejected by the strict schema boundary.

- **Gemini:** drt's Gemini subset accepts `anyOf`, `type: null`, and does not
  require every property to be listed in `required`. This permits an actually
  omitted explanation or an explicit `null`:

  ```yaml
  provider: gemini
  output_schema:
    type: object
    properties:
      segment:
        type: string
        enum: [low, medium, high]
      explanation:
        anyOf:
          - type: string
          - type: 'null'
    required: [segment]
  ```

  Gemini still rejects schema keywords outside its implemented subset (for
  example `pattern`, `minLength`, `maxLength`, and boolean subschemas). The
  complete response is checked against the authored JSON Schema after the
  provider returns it.

- **Anthropic:** drt applies the base JSON Schema validation and has no
  additional Anthropic-specific schema validator in this boundary. An
  optional property can therefore be left out of `required`, and a nullable
  property can use the same `anyOf` or `type: [string, 'null']` form. The
  adapter passes that schema to Anthropic and validates the returned object
  with `Draft202012Validator`; any provider-side API restriction remains a
  provider response rather than a rule added by drt.

Use the schema form supported by the provider you selected. If the same sync
must work with all three providers, use the first, fully required example.

### Writing `row.ai.explanation`

`sync.field_mappings` is a single-pass rename of top-level source keys. It runs
before the AI call and does not extract nested paths, so this does **not** map
the result to a SQL column:

```yaml
sync:
  field_mappings:
    ai.explanation: explanation # not a supported nested-path mapping
```

For a SQL destination, the default engine can persist the whole nested result
in one JSON/JSONB column when that column is configured as JSON. For example,
PostgreSQL accepts an explicit JSON-column allowlist:

```yaml
destination:
  type: postgres
  # connection fields omitted
  table: customer_enrichment
  json_columns: [ai]
```

That writes `segment` and `explanation` inside the destination's `ai` column;
it does not create separate columns. Use `output_columns` above when dedicated
columns are wanted. `field_mappings` and `computed_fields` still cannot read
AI output because both run before the AI step.

Templated destinations can address the nested value after the AI merge. In a
REST record request, use the existing `body_template` syntax and JSON-encode
the value:

```yaml
destination:
  type: rest_api
  url: https://api.example.test/customer-enrichment
  method: POST
  body_template: |
    {
      "customer_id": {{ row.customer_id }},
      "segment": {{ row.ai.segment | tojson_safe }},
      "explanation": {{ row.ai.explanation | tojson_safe }}
    }
```

Slack's text destination uses its existing `message_template` field in the
same way:

```yaml
destination:
  type: slack
  webhook_url_env: SLACK_WEBHOOK_URL
  message_template: |
    *{{ row.customer_name }}* — {{ row.ai.segment }}
    {{ row.ai.explanation }}
```

Google Sheets has no body/message template. It derives headers from the
top-level record keys and stringifies each cell, so the nested result appears
as one `ai` column rather than separate `segment` and `explanation` columns.
The Slack template above is the text-destination pattern for a destination
that supports templating; Sheets needs a top-level shape if separate columns
are required.

The runnable [AI enrichment example](../../examples/ai_enrich_dry_run/) uses
the required `segment` + `explanation` schema and writes the resulting nested
record to JSONL. It is a dry-run-safe way to validate the configuration before
connecting a real provider or destination.

## One narrative for a whole table

For a table-level narrative, make the aggregation an ordinary SQL or dbt
model, then use the normal per-row `sync.ai` step on its single output row. The
SQL model owns the numbers; the model owns only the prose. A useful shape is a
stable period key plus counts, shares, and explicit week-over-week deltas:

```sql
SELECT
    report_week,
    total_events,
    success_share,
    total_events_wow_delta,
    success_share_wow_delta
FROM weekly_table_rollup
WHERE report_week = (SELECT max(report_week) FROM weekly_table_rollup)
```

Every selected column is sent to the provider, including during `--dry-run`,
which calls its token-counting endpoint. Select only figures you may share.

The sync can then use a keyed merge so the same period is updated on a rerun:

```yaml
name: weekly_table_narrative
model: ref('weekly_table_rollup')

destination:
  type: duckdb
  database: ./data/narrative.duckdb
  table: weekly_narratives
  mode: merge
  upsert_key: [report_week]

sync:
  mode: full
  ai:
    provider: anthropic
    mode: realtime
    model: claude-sonnet-5-5
    key: report_week
    skip_unchanged: true
    prompt: >-
      Write one concise explanation of this week's table metrics. The numeric
      fields are authoritative SQL outputs: {{ row | tojson_safe }}
      Do not invent, recalculate, or change any number. Return prose only.
    output_schema:
      type: object
      properties:
        explanation: {type: string}
      required: [explanation]
      additionalProperties: false
```

`sync.ai.key` makes `report_week` the durable AI identity, while the
destination `upsert_key` makes it the delivery identity. `skip_unchanged`
reuses the cached prose when the post-mask prompt and model configuration are
unchanged; if any metric changes, the rendered prompt changes and the cache is
missed. The cached output is still sent through the merge, so the SQL numbers
can be updated without duplicating the period row. The local, GCS, and S3
state backends support this atomic AI sidecar; a warehouse state backend does
not.

The default output is the top-level SQL columns next to the reserved `ai`
object, for example `total_events` beside `ai.explanation`. Add
`output_columns` to copy selected properties into dedicated destination
columns, and set `include_ai: false` to omit the nested object. Configure the
destination's JSON column appropriately when retaining `ai` (DuckDB infers
this from a pre-created `JSON` column; PostgreSQL uses `json_columns: [ai]`).

`drt run --dry-run` renders and counts prompts without generating or writing,
but it still calls the configured provider's token-counting endpoint for every
uncached row. Therefore this example, like the existing
[AI dry-run example](../../examples/ai_enrich_dry_run/), needs the provider's
API key for a non-empty preview with the current code. It makes no generation
request; `drt validate` remains completely local. A real run needs the key and
writes one prose result per aggregate row.

This recipe does not make the numbers trustworthy merely by putting them in
the prompt. The model can still misstate a number in its explanation, so keep
the SQL fields as the source of truth and treat the prose as a lossy summary.
The run-level narrative below is a separate, explicitly delivered capability;
it does not turn per-row AI into an arbitrary collection-wide prompt. ADR 0032
keeps its aggregation, budgeting, caching and delivery boundaries distinct.

## Group summaries (B1)

Group summaries are a separate realtime AI mode from both per-row enrichment
and the one-result-per-run `sync.ai.narrative` boundary. Set `group_by` to the
post-mask columns that define a group. drt sends one bounded request per group;
it does not calculate counts, sums, percentages, or other metrics. Put those
facts in the source SQL (usually a `GROUP BY` relation) and let the model only
explain the supplied rows.

```yaml
sync:
  ai:
    provider: anthropic
    mode: realtime
    model: claude-sonnet-5-5
    prompt: >-
      Summarize this group without recalculating its SQL-owned facts:
      {{ group | tojson_safe }} {{ rows | tojson_safe }}
    output_schema:
      type: object
      properties: {summary: {type: string}}
      required: [summary]
      additionalProperties: false
    group_by: [segment]
    max_groups: 100
    max_rows_per_group: 1000
    max_group_input_bytes: 262144
    max_input_tokens: 100000
    max_output_tokens: 512
    max_total_output_tokens: 25600
    on_error: skip
    group_summary_delivery:
      type: run_artifact
      path: summaries/{sync_name}/{sync_run_id}.json
```

The first slice supports realtime `drt run` and `drt run --dry-run` only. It
rejects batch, plan/apply, AI compare/preview, run-level narrative, warehouse
lookups, degraded row delivery, and providers without a bounded token and
structured-schema contract with a clear “not supported yet” validation error.
The complete group snapshot is bounded and canonically ordered before the
first generation call. If any group, row, byte, input-token, or reserved
output-token budget fails, no model call is made. Rows are masked before they
are grouped and rendered; prompts, rows, and model outputs never enter logs,
run results, plans, DLQ records, or ordinary alerts. Validated summaries are
written only to the explicit run artifact.

Group summaries support only `on_error: skip`; `fail` is rejected as not
supported yet. This policy is independent of the normal sync `on_error`: a
group-summary cap, provider, schema, capture, or artifact error records one
bounded warning, skips the summaries, delivers ordinary rows, and leaves the
normal watermark behavior unchanged. Skipped summaries are not automatically
retried.

There are no automatic provider retries for group calls. The complete
preflight reservation is therefore a real ceiling: each group gets at most
one generation attempt. Before any paid call, `drt run` requires the explicit
artifact writer and checks for a matching run-scoped artifact. A valid existing
artifact is reused without another provider call. Concurrent runs with the
same `sync_run_id`, or a crash after generation but before the artifact write,
can still pay twice; there is no separate generation ledger.

## Run-level narrative configuration (v1.6, artifact execution)

ADR 0032 defines a separate run-level narrative boundary. `drt run` executes
the bounded artifact slice when `delivery.type: run_artifact` is configured.
Dry-run and plan remain provider-free; use the ordinary aggregate-row recipe
when a narrative should be written as a normal destination row instead.

The accepted shape is intentionally bounded and explicit:

```yaml
sync:
  ai:
    # The ordinary per-row AI fields remain present for the existing step.
    provider: anthropic
    model: claude-sonnet-5-5
    prompt: "unused by the narrative boundary"
    output_schema: {type: object}
    narrative:
      input: prepared_rows
      prompt_file: prompts/weekly-segment-narrative.md
      output_schema:
        type: object
        properties:
          narrative: {type: string}
        required: [narrative]
        additionalProperties: false
      order_by: [week, segment]
      max_rows: 5000
      max_chunks: 50
      max_calls: 51
      max_input_tokens: 100000
      max_output_tokens: 512
      max_total_output_tokens: 25600
      skip_unchanged: false # narrative sidecar caching is not supported yet
      key: weekly-segment-distribution
      on_error: skip
      delivery:
        type: run_artifact
        path: narratives/{sync_name}/{sync_run_id}.json
```

Only `input: prepared_rows` and `delivery.type: run_artifact` are executable in
this slice. The prompt source must be exactly one inline Jinja template or a
bounded UTF-8 project-relative `prompt_file`; absolute paths, URIs, traversal,
symlinks, interpolation in file paths, and credential-like artifact paths are
rejected. `order_by` or `snapshot_key` is required so later execution cannot
rely on source arrival order. Artifact paths must include both run-scoped
placeholders and end in `.json`.

`row_ai_outputs`, dynamic retrieval, remote prompts, destination rows, Slack or
alert delivery, narrative caching, and batch mode are not supported yet. The
additive `NarrativeCapableAiClient` seam leaves the frozen `Source`,
`Destination`, `StateManager`, and existing `AiClient` Protocol surfaces
unchanged.

## Google Gemini provider

Set `provider: gemini` to use the Gemini Developer API through the native
`generateContent` REST method. `model` remains required and has no default.
Gemini uses the `x-goog-api-key` header; the key is read from
`auth.api_key_env`, which defaults to `GEMINI_API_KEY`, and is never placed in
the URL or operational output.

```yaml
sync:
  ai:
    provider: gemini
    mode: realtime
    model: gemini-2.5-flash
    prompt: 'Classify this customer: {{ row | tojson_safe }}'
    output_schema:
      type: object
      properties:
        segment: {type: string}
      required: [segment]
    auth:
      api_key_env: GEMINI_API_KEY
```

The current Gemini REST reference uses the `responseJsonSchema` generation
field and says: “Use `responseJsonSchema` rather than this field.” The older or
client spelling `responseSchema` is **unverified** as interchangeable and is
not sent by drt. The request also sets `responseMimeType: application/json`.
Gemini supports only a subset of JSON Schema. Before any generation spend, drt
rejects the documented unenforced constraints `minLength`, `maxLength`,
`minProperties`, `maxProperties`, `uniqueItems`, `contains`, `minContains`,
and `maxContains`, plus the documented ignored `default` annotation, including
the snake_case variants where applicable. The complete authored schema is
still validated against JSON Schema after a response is received. The
run-level narrative and group-summary paths omit `maxLength` and `maxItems`
from Gemini requests, then enforce those two limits locally against the
original schema. Any local schema failure is fail-closed and follows the
existing `on_error: skip` policy.

`countTokens` receives the full GenerateContent request shape before the first
generation call. If Gemini cannot return a non-negative input count, the
`max_input_tokens` guard fails closed; drt does not invent a local tokenizer
bound or an undocumented schema/framing margin. Successful usage maps
`promptTokenCount` and `candidatesTokenCount` to the provider-neutral usage
fields. `thoughtsTokenCount` is retained only as provider metadata and is not
added to output tokens.

Gemini prompt or candidate policy blocks such as `SAFETY`, `BLOCKLIST`,
`PROHIBITED_CONTENT`, and `SPII` are refusals. `MAX_TOKENS` and `CONTINUATION`
are invalid output; only `STOP` with valid JSON that passes the full schema is
success. Unknown finish reasons, malformed JSON, missing content, and schema
failures are invalid output. A documented rate-limit 429 is retryable with a
valid `Retry-After` honored when present; quota or billing exhaustion is fatal,
an unrecognized 429 is delivery-unknown, and 5xx responses, timeouts, and
resets after send remain delivery-unknown. Client-level retries are disabled;
the shared bounded engine policy owns retry attempts.

### Gemini data handling and verification status

Google documents that free-tier content is used to improve products and
paid-tier content is not. Retention details beyond that pricing statement and
a generation idempotency key are **unverified**. These are provider terms, not
claims made by drt; review Google's current [pricing/data handling
documentation](https://ai.google.dev/gemini-api/docs/pricing) for the account
tier being used.

The REST field spelling, supported schema subset, usage fields, token-counting
request, and 429 guidance above were checked against Google's current
[structured output](https://ai.google.dev/gemini-api/docs/structured-output),
[GenerateContent reference](https://ai.google.dev/api/generate-content),
[token guide](https://ai.google.dev/gemini-api/docs/tokens), and
[troubleshooting](https://ai.google.dev/gemini-api/docs/troubleshooting)
pages. Live model compatibility and billing/account behavior are not claimed
by the fake-client test suite; Gemini narrative and group-summary support has
not been verified live.

## Reviewing AI output before delivery

`drt plan --select <sync> --include-values --recipient <age key> --generate-ai --out plan.json`
calls the model (it spends), prints the generated `row.ai` values for changed
rows, and seals the reviewed rows in the encrypted payload. `drt apply --exact`
delivers those rows without calling the model again.

Before the first model call drt consumes the complete post-transform, post-mask
source snapshot, checks the payload row cap, and reads the destination once with
an empty `row.ai` stand-in. NULL or duplicate keys, unsupported destination
values, or an unreadable destination therefore stop the plan before anything is
spent. The 10 MiB payload cap is also checked against the snapshot without
`row.ai`; generated output is unknowable until after the model call, so a plan
can still become unavailable if the final reviewed payload crosses that
remaining limit. `row.ai` is an object, so DuckDB destinations cannot be planned
with `--generate-ai`; `drt run` still writes to them.

Destinations with `manage_table: true`, `on_schema_change` or `version_column` are
not supported with `--generate-ai` yet. The
source is read once, so the rows that were checked are the rows the model sees.

The review prints at most 50 rows and shortens values over 500 characters. The
authenticated `plan.json` records the hidden and shortened counts under
`ai.review`, without storing the values. `drt apply --exact` refuses before any
destination write when either count is non-zero and reports both counts without
printing output values. An operator who accepts that incomplete review must
pass `--accept-partial-review`; the flag is invalid without `--exact` and on a
non-AI plan. MCP does not expose exact replay or payload decryption, so its
`drt_apply` path cannot bypass this check.

The review lists and counts only the rows the plan marks as changed. Exact
apply replays the whole snapshot, so rows the plan found unchanged are sent
again with the values the destination already held when the plan was made. If
one of them changes at the destination before apply, the drift check reports it;
raising `--allow-drift-pct` lets the snapshot value overwrite that change.
