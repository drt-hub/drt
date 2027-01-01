# ADR 0032 — Run-level AI narrative

- **Status:** Accepted 2026-12-29 (owner approved; acceptance does not approve cloud spend or live smokes)
- **Issue:** [#1455](https://github.com/drt-hub/drt/issues/1455)
- **Relates to:** [ADR 0023](0023-non-idempotent-create-retries.md) (retry
  safety), [ADR 0028](0028-ai-enrichment-step.md) (provider-neutral AI,
  masking, budgets, sidecars and the deferred narrative), and [ADR 0030](0030-finalize-only-after-success.md)
  (completion and finalization boundaries).

## Context

`sync.ai.output_schema` already supports per-row structured output, including a
free-text explanation stored under `row.ai`. This ADR addresses a different
product: one explanation about the table or run as a whole, such as “how the
segments are distributed this week.” It must not turn a run into one enormous
prompt or make the model the system of record for counts.

The fourth amendment to ADR 0028 explicitly deferred this feature. It names the
missing decisions: the aggregation phase and input, ordering and snapshot
contract, a second token/output budget, chunk-and-reduce limits, identity and
cache policy, delivery target, privacy, persistence and replay semantics. This
ADR proposes those boundaries for the v1.6 track in `ROADMAP.md`.

### Verified facts in this checkout

- The current `sync.ai` implementation is per-row. It renders only the
  post-mask row, calls a provider, validates the response, and merges the
  result under `row.ai`.
- The preparation order is `computed_fields` → destination lookups →
  `field_mappings` → `sync.mask` → prompt rendering. The model must not see a
  pre-mask copy of a row.
- The current provider-neutral `AiClient` exposes request rendering, token
  estimation, error classification, generation and usage reporting. The
  configured providers are Anthropic, OpenAI, OpenAI-compatible and Gemini.
  Anthropic batch has a capability seam, but batch execution currently fails
  closed before provider work.
- Current AI preflight consumes the source stream to count rows and estimate
  tokens, then the normal execution path re-extracts the source. The guide
  documents that these extractions can observe different source snapshots.
- `max_rows` and `max_input_tokens` are checked before generation. Runtime
  spend is also reserved under a lock. The existing `skip_unchanged` cache is
  keyed by an explicit row identity plus a request fingerprint and is available
  only where the state backend can provide the additive atomic AI sidecar
  capability (currently local, GCS and S3 in the checked-in factory).
- Normal logs, run results, alerts and DLQ records exclude prompts, model
  output, API keys and raw provider exception text. The AI output is removed
  from generic DLQ record payloads.
- `drt plan` and `drt apply` fail closed for executable AI. Dry-run can render
  and count prompts but does not generate output. State and watermark
  persistence is performed by the observer after the engine body completes.
- ADR 0023 classifies an operation, not merely an HTTP verb. A proven
  pre-send failure may retry; a timeout, reset, ambiguous response or other
  failure after a non-idempotent request may have been accepted is
  delivery-unknown and must not be blindly replayed.

### Assumptions for this proposal

- A narrative is useful only when its input represents one coherent run
  snapshot. A best-effort mixture of two source extractions is not a valid
  narrative input.
- Operators can make a source query or dbt model produce deterministic,
  aggregate-shaped rows. The repository does not currently prove the
  semantics of every warehouse's snapshot isolation or SQL ordering, so those
  guarantees must be explicit in the implementation and documentation.
- A run-level narrative may be sensitive even after masking. A delivery target
  is therefore an explicit opt-in, not a reason to relax ADR 0028 section 5.

## Decision

### 1. Scope and recommendation

Add a provider-neutral, additive `sync.ai.narrative` capability in v1.6. It
produces one validated narrative result for one completed sync run. It does
not change the frozen `Source`, `Destination` or `StateManager` Protocols.

The first implementation should accept a bounded stream of **prepared rows**
from the same sync, where “prepared” means after lookups, computed fields,
field mappings and masking. The documented and recommended input is a small
deterministic aggregate relation produced by the user's SQL or dbt model. A
common implementation is one aggregate row containing counts and percentages;
the model turns those facts into prose but does not calculate the facts.

The first delivery target should be an explicit run artifact. A keyed
destination-row target can follow once its write and replay contract is
specified. Slack-style messages and alerts remain later targets because they
are human-visible external side effects with no generic deduplication proof.

For the first implementation, Gemini and OpenAI-compatible providers are
explicitly rejected. Gemini does not accept the bounded chunk schema's
`maxLength`/`maxItems` constraints, while OpenAI-compatible endpoints do not
provide the verified token estimate needed to reserve narrative spend. The
simplest safe boundary is configuration validation rather than provider-
specific schema translation or a guessed tokenizer.

This is a proposed design, not an implementation promise. The ordinary-sync
recipe at the end of this ADR is usable today and should be documented even if
the full narrative lifecycle is not immediately implemented.

### 2. Input alternatives

| Input | Benefits | Risks | Recommendation |
|---|---|---|---|
| Post-mask rows | Matches the existing pipeline and can describe arbitrary row-level facts. | Large token volume; ordering and snapshot identity become part of the feature; the model may miscount; retaining rows for preflight is privacy-sensitive. | Keep as the provider-neutral input contract, but require strict budgets and a coherent snapshot. Prefer an aggregate-shaped source. |
| Validated `row.ai` outputs | Reuses per-row enrichment and can summarize classifications or explanations already produced. | Compounds model errors, spends twice, couples two nondeterministic stages, and makes cache invalidation and partial failure much harder. | Do not make it a first-release input. Consider it later as an explicit opt-in with a fingerprint of the validated outputs. |
| Deterministic aggregates from the user's SQL/dbt model | Small, reproducible, auditable and cheap; counts, percentages and deltas remain database facts. | Requires the user to model the metrics and may need a separate narrative sync when the detailed table is also being loaded. | **Preferred.** SQL/model code computes numbers; the model explains them. This is more correct than asking a model to count rows, less expensive, and reviewable with ordinary SQL tests. |

The model may describe a number supplied in the input, but the narrative
schema must not treat a model-generated number as authoritative. If an output
schema contains metrics for display, they should be copied from the
deterministic input or validated against it by code; the model is not allowed
to silently invent replacement totals.

### 3. Bounded chunk-and-reduce algorithm and pre-spend guards

The logical execution shape is:

```text
post-mask prepared input
  → deterministic ordering and snapshot digest
  → bounded chunks
  → one structured chunk summary per chunk
  → deterministic metrics + chunk summaries
  → one structured final reduction
  → validated narrative result
```

For a one-row aggregate input, the chunk stage is one call or can be skipped
and the final call is the only generation. For a larger input:

1. Build chunks in deterministic order. Each chunk is bounded by row count,
   serialized bytes and provider-faithful input tokens.
2. The chunk schema contains bounded observations and source references, not
   authoritative recomputed totals. Numeric facts that can be expressed in
   SQL remain in a deterministic metrics object supplied to the final prompt.
3. The final reduction receives the bounded chunk outputs plus those
   deterministic metrics. It returns the configured narrative schema.
4. The implementation rejects a chunk or final response that is malformed,
   refused, truncated or outside its schema. It never “repairs” a narrative by
   making another unbounded call.

Before the first provider generation call, preflight must construct or safely
bound the complete call plan and check all of these limits:

- `max_rows`: total prepared input rows, including rows that will be placed in
  chunks;
- `max_chunks`: maximum chunk calls;
- `max_calls`: chunk calls plus the final reduction call;
- `max_input_tokens`: the sum of provider-faithful input-token estimates for
  every chunk and final request, including static context and output schemas;
- `max_output_tokens`: the per-call ceiling; and
- `max_total_output_tokens`: the reserved sum of all chunk and final output
  ceilings.

The provider's native counter is preferred. If a provider cannot establish a
safe estimate for the complete request shape, the narrative fails closed
before spend. Prompt caching, a presumed provider discount, or a local
character estimate does not satisfy a guard. The same limits are reserved
again during execution so concurrent work cannot exceed them.

### 4. Ordering and snapshot

#### Ordering alternatives

- Trust source iteration order: rejected; SQL results without an explicit
  order are not a stable narrative input.
- Sort by the complete serialized row: deterministic for unique rows, but
  ambiguous for duplicate rows and needlessly exposes every field to the
  ordering implementation.
- Require `order_by` fields plus a deterministic tie-breaker: preferred. The
  key is applied after masking, and duplicate keys fail closed unless the
  source supplies a unique ordinal or the user includes one in the model.

The proposed config therefore requires `order_by` for more than one input row,
or an explicit `snapshot_key` that is itself unique and ordered. The canonical
serialized row still contributes to the input digest, but source arrival order
never does.

#### Snapshot alternatives

- Re-extract during preflight and execution: rejected for the narrative; the
  current guide already documents that those extractions can differ.
- Depend on undocumented warehouse snapshot isolation: rejected as a generic
  contract.
- Materialize the bounded post-mask input once, then use that same snapshot
  for budgeting, the normal destination load and narrative generation:
  preferred for the first implementation. The snapshot is run-scoped,
  protected, deleted after completion, and never placed in ordinary logs,
  run results or DLQ records.

For a very large detailed table, the preferred operational design is still a
user-owned aggregate model that produces a small relation. The implementation
may later add a warehouse-native snapshot/staging capability, but it must not
pretend that a second extraction is the same run.

### 5. Cache and `skip_unchanged`

Narrative caching is not row caching. Its identity is the tuple:

```text
(sync name, narrative key, canonical ordered input digest,
 provider, model, prompt/context fingerprints, schemas, reducer settings)
```

The input digest is computed from the masked, ordered prepared input and the
deterministic metrics object. It must not be a hash of only the first row or
of unmasked data. The narrative request fingerprint includes chunking,
ordering and budget-relevant settings so changing the reducer cannot reuse an
old result.

`skip_unchanged: true` reuses a validated narrative result only when the full
identity and fingerprint match. A cache hit still performs the selected
idempotent delivery, such as writing the current run artifact. It must not
send a duplicate Slack message or alert by default. Such a target would need
an explicit `replay_cached: true` and its own reviewed delivery key.

The existing `AiCacheStore` is a useful precedent, but a narrative entry needs
an additive capability because it is run-scoped rather than keyed by a source
row. Cache entries should contain the validated output, input/config
fingerprint, delivery type and creation time. A generated result that has not
yet been delivered may be retained in a protected pending sidecar with a
short, explicit TTL so a safe artifact/table delivery can resume without
calling the model again. It is not a successful cache entry until delivery is
confirmed. An ambiguous provider generation is never cached.

Recommendation: support `skip_unchanged` first for local, GCS and S3-style
atomic sidecars; reject it for a backend that cannot prove atomic update and
secure retention. Do not broaden the frozen state Protocol.

### 6. Lifecycle, load/finalize ordering and partial runs

The recommended lifecycle is:

```text
prepare + mask + materialize snapshot
  → preflight all narrative budgets
  → load the normal destination from that snapshot
  → finalize the normal destination
  → generate chunk summaries and final narrative
  → deliver the narrative
  → observer completion and state/watermark persistence
```

The narrative runs after destination `load` and `finalize`, because “what the
run delivered” is a more useful and safer claim than “what the source once
contained.” It runs before `on_sync_completed`, so its required/optional
outcome is visible to history and state persistence. Budget failure happens
before destination load; generation and delivery happen only after a complete
source and successful destination finalization.

The narrative has an explicit `on_error` policy:

- `skip` is recommended by default for an informational narrative. A provider
  refusal, invalid output, delivery-unknown result or delivery failure records
  a bounded warning and leaves the successfully delivered table run
  successful. No automatic model replay occurs.
- `fail` is available when the narrative is part of the run's required
  contract. The destination may already have committed, so drt marks the run
  partial/failed and does not advance the watermark. It does not roll back a
  generic destination and does not submit the same narrative again
  automatically.

If extraction, row AI, destination load or destination finalization is partial
or failed, the narrative is skipped, not generated from partial data, and no
narrative cache entry or delivery is credited. A later explicit run or replay
may recompute it from a new, identified snapshot. A pending sidecar can resume
only a known, validated result and a delivery operation whose idempotency is
proven.

### 7. Delivery targets and retry safety

| Target | Advantages | Main failure/replay risk | Recommendation |
|---|---|---|---|
| Run artifact | Auditable and naturally associated with `sync_run_id`; a fixed run-specific object/file can be written atomically. | The narrative is sensitive and current `run_results.json` intentionally excludes AI content. | **First target.** Require explicit opt-in, keep prompts/input out, write only the validated narrative and bounded metadata, and use a stable `(sync, sync_run_id, narrative fingerprint)` key. |
| Destination table row | Queryable and useful to downstream systems; keyed merge can be replay-safe. | Generic destination writes may be blind creates, and the current single-sync destination path has no generic second-destination transaction. | Support later through a dedicated keyed delivery contract, or use the recipe below as a separate one-row sync. Require a proven natural/upsert key. |
| Slack-style destination | Immediate human visibility. | Webhook POST deduplication is unverified; an ambiguous response can post the message twice. | Later and opt-in only. Treat post-send ambiguity as delivery-unknown and DLQ/manual-review it; never blindly resend. |
| Alert | Fits degraded-run notification workflows. | Alert dispatch is another external side effect, and duplicate pages are operationally harmful. | Later. Deliver only through an alert backend with a stable dedup key and explicit severity policy; otherwise record a bounded alert failure without automatic replay. |

Every provider generation call follows ADR 0023: only a proven pre-send
failure may retry. A timeout, reset, ambiguous 5xx or process loss after the
request may have been accepted makes the narrative outcome
`delivery_unknown`; drt must not regenerate the same chunk or submit a second
logical narrative automatically. A known successful model result may be
reused for an idempotent artifact or keyed table delivery, but the model call
and the delivery call are separate commit boundaries.

Before any provider generation, the supported run path requires its artifact
writer and checks the run-scoped artifact. A valid matching artifact is reused
without another provider call. This is deliberately not a durable generation
ledger: a crash after generation but before the atomic artifact write can
regenerate the narrative on a later attempt.

Required narrative failure (`on_error: fail`) is rejected for append-only
`destination.mode: insert`, including `sync.mode: full`. Otherwise the normal
destination rows could commit, the narrative could fail, and a rerun could
append those rows a second time. Use a keyed merge destination or
`on_error: skip` for that shape.

### 8. Masking and privacy

The narrative input is post-mask only. This includes values added by lookups,
and includes the rows used to compute the input digest. Static prompt/context
files remain operator-owned input and are not automatically masked, as ADR
0028 already documents.

Prompts, masked input rows, chunk summaries, final narrative text, keys and
raw provider errors must not appear in normal logs, OTel metadata spans,
alerts, generic DLQ entries or ordinary run results. Diagnostics use only
stable references, counts, provider/model identifiers and bounded error
categories. Content tracing remains outside this ADR and remains subject to
the two-key owner decision in ADR 0028.

An explicitly selected run-artifact target is the exception for the validated
narrative itself: the user asked for that output to be delivered there. The
artifact must not include the prompt, input snapshot, chunk summaries, raw
provider response or credentials, and it must inherit the configured state or
artifact retention/access policy. The default delivery remains no artifact.

### 9. Dry-run, plan and apply

`drt run --dry-run` may extract the prepared input and report only safe
metadata: row count, ordered-input digest, chunk count, estimated input
tokens, reserved output tokens, guard outcomes, cache hit/miss counts and
delivery type. It never calls the model or writes a delivery target. A
bounded, explicitly requested local preview follows the existing AI preview
rules and is not persisted.

`drt run --dry-run --diff` may show deterministic source/destination changes
and whether the narrative fingerprint would be a cache hit. It must never
invent a narrative value.

`drt plan` records the deterministic narrative plan and guard results only;
the narrative result is unavailable/non-deterministic. `drt apply` and
`drt apply --exact` remain fail-closed for narrative generation. Exact apply
must not make a provider call, create an asynchronous job or deliver a future
narrative as a side effect. If a future owner decision allows applying a
captured narrative artifact, it must define single-use claims and a separate
privacy/replay contract first.

### 10. Proposed configuration shape

The exact Pydantic names are implementation work, but the boundary should be
additive and strict:

```yaml
sync:
  ai:
    provider: openai
    model: gpt-4.1-mini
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
      skip_unchanged: true
      key: weekly-segment-distribution
      on_error: skip
      delivery:
        type: run_artifact
        path: narratives/{sync_name}/{sync_run_id}.json
```

The narrative prompt must use the same safe inline/prompt-file loader and
post-mask-only context as `sync.ai`. Provider credentials remain environment
or secret-provider references. `input: row_ai_outputs`, dynamic retrieval,
remote prompts, arbitrary file inclusion, and a second destination list are
not part of this initial shape.

`key` identifies the narrative product, not a source row. It must be stable
within a sync and cannot be used to override a changed input digest. The
artifact path must be contained and validated like other project-owned paths;
it must not permit traversal or credential material.

### 11. Provider coverage

The first implementation should use the existing realtime `AiClient` contract
for Anthropic, OpenAI, Gemini and verified OpenAI-compatible endpoints. It
must reuse each adapter's structured-output validation, token counting,
bounded rate limiting and ADR 0023 error classification. There is no provider
default and no implied model default.

Anthropic Message Batches are not required for the first narrative slice.
Using them would introduce asynchronous submission recovery and another
non-idempotent create boundary already identified in ADR 0028. A later
amendment may add batch reduction only after the existing batch lifecycle is
implemented and its provider-specific contract is verified. `claude_code`,
server tools, retrieval and agent behavior remain outside scope.

### 12. Tests and fake-client policy

All PR and CI tests use fake clients, fake clocks where useful and local/fake
sidecars. No prompt, output, credential or trace is sent to a live provider.

Tests must cover:

- post-mask ordering, lookup values, static-context exclusion and the absence
  of unmasked data from every narrative request;
- deterministic ordering, duplicate tie handling, snapshot digest stability,
  changed-snapshot invalidation and no reliance on source arrival order;
- chunk partitioning by rows, serialized bytes and provider token estimate;
- `max_rows`, `max_chunks`, `max_calls`, input-token and total-output-token
  guards before the first generation call, including cache-hit exclusions;
- one-row aggregate input, multi-chunk reduction, out-of-order fake results,
  malformed/refused/truncated outputs and final-schema validation;
- cache hit/miss, changed prompt/schema/model/order, pending-result recovery,
  atomic sidecar behavior and secure pruning;
- load/finalize-before-narrative ordering, skip on partial destination runs,
  required versus optional narrative failure, watermark behavior and
  observer completion ordering;
- ADR 0023 pre-send retry versus commit-then-drop delivery-unknown, with an
  assertion that no second logical model call is submitted after ambiguity;
- artifact idempotent writes, keyed-table delivery rejection without a
  proven key, Slack/alert delivery-unknown handling, and no duplicate cached
  notification by default; and
- prompt, input, chunk summary, output, key and raw exception redaction from
  logs, run results, alerts, DLQ, plans, default spans and failed tests.

Live smoke is manual, owner-approved, non-production and bounded by explicit
row, token, call and spend limits. Fake-client green status does not prove
provider billing, retention or model compatibility.

### 13. Implementation PR breakdown

| PR | Slice | Main acceptance criteria |
|---:|---|---|
| 1 | Config and capability seam | Add strict `sync.ai.narrative` validation, safe prompt source, schemas, budgets, order/delivery fields and no frozen Protocol changes. |
| 2 | Snapshot and deterministic plan | Materialize or otherwise prove one post-mask snapshot, canonical ordering/digest, safe dry-run/plan metadata and fail-closed source behavior. |
| 3 | Chunk/reduce engine | Build bounded chunk and final requests, reserve all budgets before spend, validate outputs and reuse the provider-neutral client/fake seam. |
| 4 | Lifecycle and sidecar | Place narrative after load/finalize, add optional/required outcome policy, pending-result recovery, narrative cache and observer/state ordering. |
| 5 | Run-artifact delivery and privacy | Implement atomic artifact delivery, stable run key, redaction, retention guidance and ADR 0023 fault tests. |
| 6 | Additional targets, if approved | Add only a proven keyed table target first; Slack-style and alert targets require separate delivery/replay evidence and should not be bundled into the first release. |
| 7 | Documentation recipe and live smoke | Document the ordinary aggregated-model recipe, provider verification status, cost limits and owner-approved non-production smoke. |

## Consequences

- SQL/dbt remains the source of truth for counts and metrics; the model adds
  readable explanation rather than silently performing analytics.
- A narrative is bounded and auditable, but it adds latency, cost and another
  post-finalize failure boundary.
- A required narrative can leave a successfully written destination with no
  advanced watermark because drt cannot roll back an arbitrary destination.
  The default informational policy therefore skips narrative failure without
  pretending the narrative exists.
- Snapshot materialization and protected pending sidecars add storage and
  retention obligations. They are safer than re-extracting a moving source or
  regenerating a billed nondeterministic answer.
- Run artifacts are a tractable first target. Human-visible webhooks and
  alerts need explicit deduplication semantics and are not made safe by the
  existence of a DLQ.

## Non-goals

- Per-row text or categorical output; `output_schema` already covers it.
- Letting the model calculate authoritative counts, percentages, joins or
  financial totals.
- An unbounded “send the whole table to the model” mode.
- Dynamic retrieval, web search, tools, agents, memory or conversation state.
- Automatic replay of an ambiguous provider generation or blind notification.
- Exactly-once semantics across a model provider, a destination and state.
- Making `drt plan` or `drt apply` execute nondeterministic model work.
- Content-bearing OTel traces, Langfuse integration or provider-specific batch
  mode in the first narrative slice.
- A new core orchestrator or a second destination list.

## Could an ordinary aggregated sync solve this today?

Yes, for the most valuable first use case.

Create a warehouse/dbt model that emits one deterministic aggregate row, then
run an ordinary `sync.ai` sync over that model with one structured narrative
field in `output_schema` and a keyed destination such as a table or file. The
existing realtime path already provides post-mask prompt rendering, provider
token guards, structured output validation and `skip_unchanged`. A Slack-style
destination can also be used only with the existing retry-safety caveat: an
ambiguous webhook response may duplicate the message.

This recipe does not provide a generic run artifact, a lifecycle hook after a
different detailed table sync, or a cross-system snapshot/delivery contract.
It also cannot make `drt plan`/`drt apply` execute the model. Those gaps are
exactly why the full run-level capability needs a separate ADR and
implementation.

Recommendation: document this recipe as the first step and use it to validate
the product demand. If users only need “one aggregate row in, one narrative
out,” the recipe may be sufficient and the full v1.6 feature should remain
optional rather than becoming a large abstraction without evidence.

## Open questions and recommendations

1. **Should raw post-mask rows be accepted in the first implementation?**
   **Recommendation:** accept the provider-neutral shape but document and
   test aggregate-shaped input first. Consider rejecting a raw input whose
   configured row/token budgets cannot be proven before load.
2. **Should validated `row.ai` outputs be a first-class input?**
   **Recommendation:** no. Add it only after its double-spend, cache and
   provenance semantics are measured.
3. **Where should the snapshot live?** **Recommendation:** start with a
   bounded protected run-local/sidecar snapshot whose cleanup is observable;
   add warehouse-native materialization only with dialect-specific evidence.
4. **Should an optional narrative failure advance the watermark?**
   **Recommendation:** yes, when the normal destination completed and
   `on_error: skip` is selected; record the bounded failure and do not cache or
   deliver a narrative. `on_error: fail` must not advance it.
5. **Should cached output be sent to Slack or alerts?** **Recommendation:**
   no by default. Require `replay_cached: true` and a stable delivery key after
   a target-specific duplicate-safety review.
6. **Should a narrative be generated before or after destination finalization?**
   **Recommendation:** after finalization and before observer completion; do
   not describe a partial destination as a complete table.
7. **Should the feature use Anthropic Message Batches?** **Recommendation:**
   no in the first slice. Reuse realtime adapters until the existing batch
   submission/recovery design has shipped and a provider-specific amendment
   proves the additional lifecycle safe.
8. **Is a generic run artifact worth implementing if the aggregate recipe is
   enough?** **Recommendation:** only if owner review identifies a need for a
   narrative attached to a different detailed sync. Otherwise keep the
   documented recipe and defer the new lifecycle.
