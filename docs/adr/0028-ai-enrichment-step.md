# ADR 0028 — AI enrichment step (`ai:` block)

- **Status:** Accepted 2026-12-14 (owner approved). The 2026-12-10 amendment (experimental `claude_code` provider) stays proposed until its implementation lands; the second amendment (OpenAI, OpenAI-compatible, Gemini) is accepted.
- **Issue:** [#1406](https://github.com/drt-hub/drt/issues/1406)
- **Relates to:** [ADR 0007](0007-protocol-stability-policy.md) (frozen
  Protocols), [ADR 0023](0023-non-idempotent-create-retries.md) (retry safety),
  and [ADR 0024](0024-rust-and-distribution-roadmap.md) (lazy imports and
  optional distribution dependencies).

## Context

drt can transform, validate and load warehouse rows, but it has no declarative
step for calling a language model to enrich a row. Issue #1406 proposes an
`ai:` block that can render a prompt from a row, request structured output and
place the result back into the row before the destination write. This is a
billed, external, non-deterministic operation, so it cannot be treated like a
pure field mapping or like an ordinary idempotent HTTP request.

The first release must be deliberately narrow. It is intended for bounded,
auditable realtime enrichment, not an agent runtime. The provider contract must
also follow current Anthropic documentation: JSON output is sent through
`output_config.format` with `type: "json_schema"`; the response is read from
the text content block ([structured outputs](https://platform.claude.com/docs/en/build-with-claude/structured-outputs)).
Anthropic exposes `POST /v1/messages/count_tokens` for counting a message
without creating it ([API reference](https://platform.claude.com/docs/en/api/http/beta/messages/count_tokens)).
The current docs list `end_turn`, `max_tokens`, `stop_sequence`, `tool_use`,
`pause_turn`, `refusal`, and `model_context_window_exceeded` among the
`stop_reason` values ([stop reasons](https://platform.claude.com/docs/en/build-with-claude/handling-stop-reasons)).
These facts are time-sensitive and implementation tests must pin the SDK/API
version; this ADR does not promise that future model IDs or response shapes
remain unchanged.

## Decision

### 1. Phase 1 scope and configuration boundary

For v1.5, add an additive `ai:` block on a sync with these capabilities:

- `provider: anthropic` only;
- `mode: realtime` only: one bounded request per eligible row, in the normal
  sync path;
- a configured model, prompt template, JSON Schema output contract and
  optional prompt-cache setting; when enabled, the adapter uses Anthropic's
  documented `cache_control` mechanism only on a stable prompt prefix
  ([prompt caching](https://platform.claude.com/docs/en/build-with-claude/prompt-caching));
- provider rate limits and bounded retries;
- row-level DLQ handling for refusal, truncated/invalid structured output and
  non-retryable provider failures;
- dry-run prompt rendering with token estimates, without a generation call;
- pre-spend guards `max_rows` and `max_input_tokens`; and
- `skip_unchanged`, backed by durable state described below.

The model is required in configuration; this ADR does not select a permanent
default. Anthropic's current model overview lists IDs such as
`claude-opus-5-5`, `claude-sonnet-5-5` and `claude-haiku-5-5`
([models overview](https://platform.claude.com/docs/en/models/overview)); the
accepted set and lifecycle must be validated by the provider adapter rather
than inferred from a prefix.

The first config shape is conceptually:

```yaml
sync:
  ai:
    provider: anthropic
    mode: realtime
    model: claude-sonnet-5-5
    prompt: "Classify this customer: {{ row | tojson }}"
    output_schema: {type: object, properties: {segment: {type: string}}, required: [segment]}
    max_rows: 1000
    max_input_tokens: 200000
    skip_unchanged: true
```

The exact Pydantic names may change during implementation, but provider-specific
fields stay behind the `ai` namespace and secrets remain environment/secret
provider references. The frozen `Source`, `Destination` and `StateManager`
Protocols do not change.

### 2. Provider neutrality and later providers

Phase 1 ships only the `anthropic` provider. The configuration shape and the
internal adapter contract must remain provider-neutral: an adapter renders the
request, carries the structured-output schema, counts or estimates tokens,
classifies errors under the ADR 0023 retry-safety rules, and reports usage.
Anthropic-specific fields and SDK types must not leak into that contract.

These semantics differ per vendor: structured-output semantics, refusal
signalling, token counting and retry-safety classification each require
verification. Each later provider is therefore a separate follow-up decision.
Candidates are:

- OpenAI API (structured outputs; details unverified here);
- Google Gemini API (response schema; details unverified here);
- Vertex AI, Amazon Bedrock and Azure-hosted models (provider-specific
  integrations; details unverified here); and
- OpenAI-compatible endpoints, including local servers such as vLLM and
  Ollama (compatibility and semantics unverified here).
- Decision-style models that return typed answers with probabilities instead of
  generated text, such as TypeSafe AI's Jev (early access; vendor claims are
  unverified here). These fit classification and scoring fields, not text
  generation, so they would be a different adapter kind rather than a drop-in
  provider.

Every supported provider needs its own ADR 0023-style classification entry and
fake-client test tier. No provider other than Anthropic is promised for v1.5.

### 3. Ordering and output namespace

The AI step runs after the existing row preparation pipeline:

`computed_fields` → destination lookups → `field_mappings` → `sync.mask` →
prompt rendering → AI call → merge output.

Lookups and mappings therefore operate on their existing source/destination
names. Masking is mandatory before prompt rendering, including values added by
lookups. A prompt must never receive a pre-mask copy through a second template
context. The model result is merged only under `row.ai.<field>` (or the
equivalent nested `ai` object), never into arbitrary top-level source columns;
collisions with `ai` are rejected before extraction.

### 4. Nondeterminism, `plan`/`--diff`, and retry classification

An AI call is not idempotent merely because the prompt is identical: it can
produce a different result and can incur another bill. Under ADR 0023's
commit-aware policy, the provider adapter classifies only a proven pre-send or
pre-acceptance transport failure as automatically retryable. After request bytes
may have left the process, a timeout, connection reset or ambiguous 5xx is
delivery-unknown and goes to the row DLQ; it is not replayed automatically by
default. A response with `stop_reason: "refusal"` is a successful API response,
not a transport retry, and is DLQ'd as a refusal. `max_tokens` and schema
validation failures are invalid/truncated output, not blind retries. Any future
provider-specific replay exception needs a separate verified safety decision.

`drt plan` and `drt run --dry-run --diff` never generate model output or spend
generation tokens. They render the post-mask prompt, show a redacted prompt
preview only when requested, and report token estimates and guard outcomes.
They report AI changes as unavailable/non-deterministic rather than pretending
to produce a stable change set. `--diff` may show source-side deterministic
changes and the AI prompt/hash decision, but it must not claim the future
`row.ai.*` value. `drt apply --exact` cannot apply a plan containing an AI
generation result unless a later ADR defines a captured, approved output
artifact; Phase 1 rejects that case.

`skip_unchanged` uses a stable configured row identity (the sync key, or an
explicit AI key) and a canonical hash of the post-mask rendered prompt plus
model, schema and relevant AI config fingerprints. These hashes, and the
cached `row.ai` result needed to reuse a skipped row, live in a sync-scoped
`ai` sidecar namespace of the configured state backend—not in the destination,
plan payload, logs or DLQ. Local state may use `.drt/state/ai/<sync>` and object
stores/warehouse backends must use an equivalent namespaced key. State writes
are atomic and retain the existing backend's security and retention rules.
Missing state, changed fingerprints or a changed prompt are cache misses.

### 5. Cost, rate limits and privacy

`max_rows` and `max_input_tokens` are checked before the first generation call.
The preflight must count the eligible rows and obtain provider-faithful input
token estimates (Anthropic's count-tokens operation is the preferred adapter
path); if it cannot establish a safe estimate, it fails closed rather than
spending. The guard covers retries and excludes skipped rows. Rate limiting is
provider/account scoped, bounded across worker threads, and retries honor
server-provided delay where available; no retry policy may bypass the guard.

Prompts, model output, API keys and raw provider exception text are excluded
from normal logs, run results, alerts and DLQ entries. Refusal/invalid-output
entries contain only a stable row reference/hash, provider/model, bounded error
category, stop reason and attempt metadata. `--verbose` is the explicit local
diagnostic escape hatch for prompt/output details, subject to the existing
secret redaction rules and the privacy posture of [#696](https://github.com/drt-hub/drt/issues/696).

### 6. Later work and explicit non-goals

The following are not v1.5 Phase 1 commitments: Anthropic batch mode, the
`claude_code` provider, server tools, and Bedrock, Vertex or Foundry provider
adapters. They may be separate ADRs or amendments after Phase 1 evidence.

`claude_code` is specifically **not planned** until the owner decides. Shared
or unattended automation should use an API key and an auditable API boundary;
embedding a user-oriented Claude Code/session credential in a general sync
would create a compliance and ownership ambiguity. This ADR does not authorize
that integration.

## Dependency and implementation shape

The Anthropic SDK is an optional dependency extra, imported lazily only when an
`ai.provider: anthropic` sync is selected. Missing extras produce the same
actionable install error used by other optional connectors. Provider calls live
behind a small internal adapter/fakeable seam; the engine receives structured
success, refusal, invalid-output, retryable and delivery-unknown outcomes
without importing the SDK at module import time.

## Test tiers and cost policy

The tier wording follows ADR 0026/0027: all PR tests use a fake or mocked
Anthropic client; no live API calls or API keys are used in CI. Unit tests cover
ordering and masking, schema validation, stop reasons, retry classification,
rate limiting, guard-before-spend, sidecar state, privacy redaction, lazy
imports and deterministic dry-run rendering. Contract tests use a fake client
that can commit-then-drop, refuse, truncate and return malformed output.

Live smoke is manual and narrowly scoped, only with owner approval, explicit
spend limits and a non-production account/key. A green fake-client suite never
claims live provider compatibility. The live test must pin the SDK/API version,
model ID and schema behavior it actually verifies.

## Consequences

- AI enrichment is composable with existing mappings, lookups, masking and
  destinations without changing frozen Protocols.
- Realtime calls remain bounded and reviewable, but they add latency, provider
  availability risk and billed work to a sync.
- Plans and diffs stay honest by separating deterministic source changes from
  non-deterministic model results.
- Sidecar state enables `skip_unchanged` while making state retention and
  protection part of the operator's existing state-backend responsibility.
- Phase 1 has one provider and no agent/tool/cloud-provider portability; those
  constraints are intentional evidence gates, not hidden compatibility claims.

## Open questions for implementation follow-up

1. Which stable row identity is mandatory when a sync has no `upsert_key`?
   Recommendation: require an explicit `ai.key` and fail closed; do not hash
   the entire row by default because masking and column order can change it.
2. Should `count_tokens` run per row or on a bounded preflight sample plus a
   conservative upper bound? Recommendation: use exact per-row counts for
   `max_input_tokens` until measured rate-limit/cost evidence justifies a safe
   aggregate optimization.
3. Which state backends can provide atomic sidecar compare-and-swap semantics?
   Recommendation: start with local, GCS/S3 and already-supported warehouse
   state implementations that can prove it; reject `skip_unchanged` elsewhere.

## Amendment (2026-12-10) — experimental `claude_code` provider

- **Status:** Proposed amendment
- **Decision owner/date:** The repository owner decided on 2026-12-10 that
  company use requires this opt-in provider. This amendment supersedes the
  Phase 1 non-goal that `claude_code` was not planned until an owner decision;
  it does not rewrite or expand the `anthropic` provider.
- **Provider/config:** Add `provider: claude_code` under `sync.ai`. It requires
  `enabled: true`, `acknowledge_experimental: true`, and `binary` (the
  installed `claude` executable or an explicit path). `model`, `effort`,
  `max_budget_usd`, and `timeout` are optional. Selection is explicit; emit one
  startup warning per run, never one per row. `enabled: false` and
  `DRT_DISABLE_CLAUDE_CODE_PROVIDER` are kill switches, with either one
  disabling the provider.

  ```yaml
  sync:
    ai:
      provider: claude_code
      enabled: true
      acknowledge_experimental: true
      binary: /usr/local/bin/claude
      model: claude-sonnet
      effort: low
      max_budget_usd: 0.05
      timeout: 120s
  ```

- **Compliance boundary:** drt executes only the unmodified `claude` binary the
  user installed and signed in to. drt never reads, stores, forwards, or asks
  for Claude credentials or session tokens, never offers a login flow, and
  passes no credential value in its config, arguments, logs, or outputs. The
  child may use whatever authentication it is configured for: API key,
  Bedrock/Vertex/Foundry environment, or the user's own Claude sign-in. The
  [Anthropic legal/compliance page](https://code.claude.com/docs/en/legal-and-compliance)
  says “OAuth authentication is intended exclusively for purchasers of Claude
  Free, Pro, Max, Ultra, Team, and Enterprise subscription plans” and that
  developers building products with the Agent SDK should use API-key
  authentication. It also says developers may not “collect, store, or
  intermediate Claude.ai credentials or session tokens.”

  Shared or unattended automation must use `provider: anthropic` or an API-key
  / cloud-provider setup. Advertised subscription limits assume ordinary,
  individual use; drt makes no claim about what any plan permits and points
  operators to Anthropic's applicable [Terms](https://www.anthropic.com/legal/consumer-terms)
  and Usage Policy. A user's own sign-in to the unmodified binary remains the
  user's responsibility and agreement with Anthropic.

- **Isolation and invocation:** Create an empty temporary working directory;
  never run in the project or source checkout. Start one process per row, with
  an implementation-wide concurrency bound of one, no batch mode, and no
  prompt-caching control. drt enables no tools by default; do not pass
  `--allowedTools`; use
  `--permission-mode dontAsk` and `--permission-prompts none`. `--bare` cannot
  be used with a subscription login, so the subscription path has a residual
  risk from non-bare user-level hooks/MCP discovery. Mitigate with the empty
  cwd and documented empty `--settings '{}'` and `--mcp-config '{}'` flags;
  document that this does not make non-bare execution a security boundary.
  The [headless docs](https://code.claude.com/docs/en/headless) say
  “--bare will become the default for -p in a future release”; this future
  change must be reviewed before relying on it.

- **Input/output and cost:** Invoke `claude -p` with
  `--output-format json --json-schema <schema>`, and accept only
  `structured_output` matching the configured schema. `model`, `effort`, and
  `max_budget_usd` are passed only when set. Record `total_cost_usd` as a
  client-side estimate, never as a billing fact: the docs say these figures
  “are client-side estimates” and can differ from the bill. Respect the
  documented 10MB stdin cap (“Piped stdin is capped at 10MB”) and timeout /
  background-work ceiling. Never put prompts, model output, or credential
  material in logs, DLQ entries, or `run_results.json`.

- **Retries and tests:** A launch failure before input is sent may be
  classified as pre-send retryable; any process that exits after input begins
  is delivery-unknown and is never auto-replayed, exactly as ADR 0023 requires.
  CI uses a fake `claude` binary script to assert argv, empty cwd, stdin,
  structured-output parsing, warning/kill-switch behavior, and redaction. CI
  uses no real Claude binary, credentials, subscription login, or live calls.
  Non-bare behavior, including future changes to discovery or defaults, is a
  standing compatibility risk and requires re-verification before release.

## SECOND AMENDMENT (2026-12-12) — major providers next

- **Status:** Accepted 2026-12-12 (merged as #1432); it does not
  rewrite the Phase 1 or `claude_code` amendments above.
- **Decision:** implement providers in this order: **(1) OpenAI API, (2)
  OpenAI-compatible HTTPS endpoints, (3) Google Gemini API**. PR 1 and PR 2a
  are merged on `main`; all three adapters implement the existing `AiClient`
  surface (`render_request`, `output_schema`, `estimate_tokens`,
  `classify_error`, `generate`, `report_usage`) and the existing engine policy.
  `model` remains required and has no default. Credentials are API-key
  environment variables only, read just in time and never stored, logged, or
  placed in a URL.

### Shared safety rules

`Draft202012Validator` is necessary but insufficient. Each adapter must reject,
at configuration/preflight time and before any generation spend, every schema
keyword its provider cannot honor; response JSON is still validated against the
full configured schema. `success` means a complete provider response and valid
object; refusal, truncation/content filtering, malformed JSON, missing content,
or schema failure map to `refusal` or `invalid_output`, never to a blind retry.
Only a transport failure proven before request bytes leave the process is
`retryable`. A timeout, reset, dropped response, or returned 408/429/5xx after
send is `delivery_unknown` unless that provider's documented contract proves
pre-acceptance; 400/401/403/404/422 are fatal configuration/auth/request
errors. When a retry is justified, honor a valid `Retry-After` and the shared
bounded backoff; disable SDK retries. This is the ADR 0023 rule, even where a
vendor SDK would retry more broadly.

### 1. OpenAI API (`provider: openai`)

- **Request/schema:** use Chat Completions `response_format` with
  `type: json_schema`, `strict: true`. OpenAI says, “Structured Outputs
  constrains completed, non-refusal model output to your supplied JSON Schema,”
  and requires `additionalProperties: false`; strict mode also requires every
  object field to be `required`. Reject `allOf`, `not`, `dependentRequired`,
  `dependentSchemas`, `if/then/else`, unsupported type-specific keywords,
  missing required fields, extra properties, and provider enum/size limits
  before spend. [Structured Outputs](https://developers.openai.com/api/docs/guides/structured-outputs).
- **Outcomes/usage:** `message.refusal` is `refusal`; `finish_reason=length` or
  `content_filter` is `invalid_output`; `stop` plus valid JSON is `success`.
  Report `prompt_tokens`/`completion_tokens` (or Responses
  `input_tokens`/`output_tokens`) into `AiUsage`; the API documents these usage
  fields in its [Chat Completions reference](https://developers.openai.com/api/reference/typescript/resources/chat/subresources/completions/methods/create).
- **Preflight/auth/retry:** use the official input-token count endpoint: it
  “returns the exact count the model will receive,” so its bound is zero when
  the exact request shape is counted; count failure is fail-closed. Default
  `auth.api_key_env` is `OPENAI_API_KEY`; model IDs are explicit. OpenAI
  documents 429/503 and `Retry-After`, but no generation idempotency guarantee
  was verified for this step, so a returned 429/5xx is `delivery_unknown` under
  ADR 0023, not automatically replayed. [Token counting](https://developers.openai.com/api/docs/guides/token-counting)
  and [rate limits](https://developers.openai.com/api/docs/guides/rate-limits).
- **Data:** OpenAI says API data is not used to train unless opted in, while
  abuse-monitoring logs may contain prompts/responses and are retained up to
  30 days by default; endpoint application-state exceptions and retention
  controls still apply. [Data controls](https://developers.openai.com/api/docs/guides/your-data).

### 2. OpenAI-compatible endpoints (`provider: openai_compatible`)

- **Endpoint/auth:** require `base_url` and `model`; require `https` except
  an explicitly local `localhost` endpoint. Validation checks the literal host
  only: reject literal private/link-local addresses and named cloud-metadata
  targets, but do not resolve hostnames. The API key is sent to whatever
  endpoint the operator configures; a hostname that resolves to a private range
  is the operator's responsibility, and DNS-time checks would be inherently
  racy. Reject URL userinfo, query/fragment credentials, and redirects that
  change origin. Use `auth.api_key_env` (default `OPENAI_API_KEY`) even when a
  local server accepts a dummy key.
- **No false portability:** share the OpenAI adapter only for an endpoint
  profile verified to honor `response_format.type=json_schema` with strict
  semantics. vLLM says its `guided_json` output follows a JSON schema, while
  Ollama says it “supports a subset of the OpenAI API” and its cloud “currently
  does not support structured outputs”; therefore Ollama, gateways, and other
  servers are not assumed equivalent. Reject a schema outside the verified
  profile before spend; if strict capability is unknown, reject the sync rather
  than downgrade to JSON mode. Validate output, refusal fields, finish reasons,
  and usage fields defensively: for a verified OpenAI-shaped endpoint,
  `message.refusal` is `refusal`, `length`/`content_filter` is `invalid_output`,
  and `stop` plus valid JSON is `success`; missing/unknown signals are
  `invalid_output`, not success. [vLLM](https://docs.vllm.ai/en/v0.11.1/serving/openai_compatible_server/),
  [Ollama compatibility](https://docs.ollama.com/api/openai-compatibility),
  [Ollama structured outputs](https://docs.ollama.com/capabilities/structured-outputs).
- **Tokens/retry/data:** no portable preflight token-count API or documented
  error bound was verified. Do not use characters/4 or a tokenizer estimate as
  a hard guard; unless the selected endpoint exposes a verified exact counter,
  `max_input_tokens` fails closed before generation. Treat provider HTTP
  errors and idempotency keys as endpoint-specific and **unverified**; only
  proven pre-send failures retry. Retention/training behavior is the operator's
  server/gateway policy and is **unverified** in the compatibility contract.

### 3. Google Gemini API (`provider: gemini`)

- **Request/schema:** use native GenerateContent JSON output with
  `responseMimeType: application/json` and the documented schema field
  (`responseJsonSchema` in the current API reference; `responseSchema` is an
  older/client spelling and is **unverified** as interchangeable). Google says
  Gemini supports “a subset of the JSON Schema specification.” The supported
  subset includes object `properties`/`required`/`additionalProperties`, arrays,
  primitive types, enum, numeric bounds and `minItems`/`maxItems`; reject
  unsupported or ignored constraints such as `minLength`, `maxLength`,
  `minProperties`, `maxProperties`, `uniqueItems`, `contains`, `minContains`,
  and `maxContains` before spend. [Structured output](https://ai.google.dev/gemini-api/docs/structured-output)
  explicitly says ignored constraints must be checked in the application.
- **Outcomes/usage:** `promptFeedback.blockReason` or candidate
  `finishReason` `SAFETY`, `BLOCKLIST`, `PROHIBITED_CONTENT`, `SPII`, or
  equivalent policy blocks map to `refusal`; `MAX_TOKENS`/`CONTINUATION` map
  to `invalid_output`; `STOP` plus valid JSON maps to `success`; unknown or
  `MALFORMED_RESPONSE` maps to `invalid_output`. Report
  `usageMetadata.promptTokenCount` and `candidatesTokenCount` (including
  `thoughtsTokenCount` only as provider metadata, not `AiUsage.output_tokens`).
  [GenerateContent reference](https://ai.google.dev/api/generate-content).
- **Preflight/auth/retry:** default `auth.api_key_env` is `GEMINI_API_KEY`, sent
  as `x-goog-api-key`; model IDs are explicit. `countTokens` runs the model
  tokenizer before generation and returns input-only counts, but no documented
  upper-bound error for schema/framing overhead was verified; count the full
  request where supported, otherwise fail closed for `max_input_tokens` (no
  claimed local error bound). Gemini recommends exponential backoff for 429
  and 503; `Retry-After` support was not verified in the official docs, so
  honor it if present, but returned 429/503 remains `delivery_unknown` unless
  pre-acceptance is proven. [Token guide](https://ai.google.dev/gemini-api/docs/tokens),
  [retry guidance](https://ai.google.dev/gemini-api/docs/troubleshooting).
- **Data/idempotency:** Google documents that free-tier content is used to
  improve products and paid-tier content is not; retention details beyond that
  pricing statement and a generation idempotency key are **unverified**.
  [Pricing/data handling](https://ai.google.dev/gemini-api/docs/pricing).

### Decision: HTTP 429 (maintainer, 2026-12-12)

The conservative rule above (a returned 429 after send is `delivery_unknown`) is
**superseded for rate-limit rejections**. A documented rate-limit 429 is
retryable for OpenAI, OpenAI-compatible endpoints and Gemini, as it is for the
Anthropic adapter (PR 2a): bounded retries, honor a valid `Retry-After`, shared
backoff. `insufficient_quota`, billing and other quota-exhaustion errors stay
fatal (stop the run, no per-row DLQ spam). 5xx responses and timeouts or resets
after send stay `delivery_unknown` (ADR 0023). Each adapter must verify the
vendor's 429 body shapes against its documentation before implementation and
classify anything it cannot recognise as `delivery_unknown`, not retryable.

### Delivery plan and test gate

PR 2d: add config/schema capability validation and one lazy, `httpx`-based
OpenAI/OpenAI-compatible adapter (prefer existing `httpx` over a vendor SDK;
the REST surface is simple and this keeps extras small). No new vendor SDK
extra is needed: `httpx` is already a base dependency; provider modules remain
lazy, and `drt-core[ai]` continues to cover the existing Anthropic SDK. Include
fake-client
tests for every outcome, schema rejection, exact-count/fail-closed behavior,
Retry-After, SSRF URL checks, and commit-then-drop faults. PR 2e: add the lazy
`httpx` Gemini adapter, native schema validator, count/usage mapping and the
same fault matrix. CI uses only fake clients—no keys and no live calls. Live
smoke is owner-approved, non-production, pinned to model/API versions, and
bounded by explicit row, token, request, and spend limits. Vendor behavior
listed as **unverified** must not be promoted by a fake-client test.

## FOURTH AMENDMENT (2026-12-19) — prompt files, static context and tracing

- **Status:** Accepted 2026-12-19 (owner approved sections 1-3, 5 and metadata-only tracing; per-run narrative stays deferred; content tracing is NOT approved and needs a separate owner decision)
- **Issue:** [#1455](https://github.com/drt-hub/drt/issues/1455)
- **Decision owner/date:** Proposed for owner review on 2026-12-19. This
  amendment is additive. It does not change the ordering/masking contract in
  section 3, the privacy defaults in section 5, the experimental
  `claude_code` amendment, the major-provider decisions in the second
  amendment, or the Anthropic batch lifecycle in the third amendment.
- **Scope:** define repository-owned prompt files, optional static context
  blocks, the output boundary, and metadata-only OpenTelemetry tracing for AI
  calls. No provider, destination, state, or frozen Protocol is changed by
  this document alone.

The implementation references below were checked on 2026-12-19. The current
OpenTelemetry GenAI conventions are in a separate repository and are marked
Development rather than Stable; the main semantic-conventions page now points
there. See the [GenAI conventions repository](https://github.com/open-telemetry/semantic-conventions-genai),
the [current client-inference span document](https://github.com/open-telemetry/semantic-conventions-genai/blob/main/docs/gen-ai/client-inference.md),
the [current events document](https://github.com/open-telemetry/semantic-conventions-genai/blob/main/docs/gen-ai/gen-ai-events.md),
and the [current metrics document](https://github.com/open-telemetry/semantic-conventions-genai/blob/main/docs/gen-ai/gen-ai-metrics.md).
Langfuse's current [OTLP/OpenTelemetry ingestion documentation](https://langfuse.com/integrations/native/opentelemetry)
verifies an OTLP/HTTP endpoint at `/api/public/otel`, HTTP/JSON and
HTTP/protobuf support, no gRPC support, authenticated headers (the current
examples use a Bearer secret key and project ID), and the
`x-langfuse-ingestion-version: 4` header for real-time v4 ingestion. Those
facts do not make Langfuse a required backend or prove that every GenAI
attribute is mapped identically in every Langfuse deployment.

### 1. `prompt_file`

#### Configuration

Add one additive field beside the existing inline `prompt`:

```yaml
sync:
  ai:
    provider: openai
    mode: realtime
    model: gpt-4.1-mini
    prompt_file: prompts/classify-customer.md
    output_schema:
      type: object
      properties:
        segment: {type: string}
        explanation: {type: string}
      required: [segment, explanation]
      additionalProperties: false
```

Exactly one of `prompt` and `prompt_file` is required. They are mutually
exclusive; there is no precedence rule that could make a refactor silently
switch the prompt source. `prompt_file` is a scalar project-relative path,
not a URI, environment-variable expression, secret reference, or Jinja
expression. The existing inline `prompt` behavior remains byte-for-byte
compatible.

The file is read as bounded UTF-8 text and parsed with the same strict,
sandboxed Jinja environment as inline prompts. The only Jinja variable is
`row`, after the existing pipeline has completed:

```text
computed_fields → destination lookups → field_mappings → sync.mask
                 → prompt_file rendering → AI call
```

No filesystem, environment, project, provider, secret, destination, or
unmasked-row object is added to the template context. A file cannot include
another file. A template may use the existing safe filters, including
`tojson_safe`, but it cannot read arbitrary files or execute code.

#### Path and symlink rules

- Resolve the path relative to the project root, never the process working
  directory or the directory containing the sync YAML.
- Reject absolute paths, empty paths, URL schemes, `..` components, and any
  normalized path outside the project root. The root itself is not a file.
- Reject a symlink file or a symlinked directory component. Do not follow a
  symlink merely because its resolved target happens to remain inside the
  project. This prevents a later repository change from turning a reviewed
  path into an unreviewed path.
- Require a regular file, a bounded size, and valid UTF-8. Devices, sockets,
  FIFOs, binary content, and remote fetches are rejected.
- `drt validate` must perform the same path checks and read/hash the file; a
  missing, unreadable, changed-during-read, oversized, non-UTF-8, or
  symlinked file is a configuration error, not a row-level AI failure.
  Runtime preflight must re-check the path and hash. If the file changes
  between validation and preflight, fail closed before provider spend.

The implementation should use a no-follow read or an equivalent directory-
descriptor-safe operation where the platform provides one, and must re-check
the resolved path immediately before reading. If it cannot guarantee the
no-symlink rule on a platform, it must reject `prompt_file` there rather than
silently weakening the boundary.

#### Fingerprints and dry-run output

The existing `_ai_request_fingerprint` already hashes the rendered request,
provider, model, schema and model-relevant request settings. For
`prompt_file`, extend the canonical fingerprint with a prompt-source object:

```json
{
  "kind": "file",
  "path": "prompts/classify-customer.md",
  "sha256": "<full-content-hash>"
}
```

The rendered post-mask prompt remains in the fingerprint as it does for an
inline prompt. Including both the normalized project-relative path and the
full file-content hash makes a file rename, file-content change, or a change
to an otherwise currently-unused template section an explicit cache miss.
The hash is metadata only; raw file content is never written to the sidecar,
logs, plans, run results, alerts, or DLQ.

`skip_unchanged` therefore reuses a result only when the identity, rendered
prompt, prompt-file descriptor/hash, provider, model, output schema and other
request-relevant settings all match. The same descriptor/hash is recorded in
the prepared batch manifest and config fingerprint when the third amendment's
`mode: batch` is used; it never permits a changed file to reinterpret an old
batch result.

`drt run --dry-run` and `--dry-run --diff` report, in the existing bounded
metadata output:

- `prompt_source: inline` or `prompt_source: file`;
- the normalized project-relative path for a file prompt;
- file byte size and content SHA-256 (or a clearly labelled shortened display
  form); and
- the usual prompt count, token guard result, and cache hit/miss counts.

They do not print the file contents. The existing explicit verbose prompt
preview remains bounded and redacted. A diff may show that the prompt-source
hash changed and that rows are cache misses, but it must not claim a future
AI output.

#### Validation and documentation surfaces

Prompt-file existence, path safety, UTF-8 decoding, size, and Jinja syntax
are checked during config loading, so `drt validate` fails before source
extraction. Runtime preflight repeats the content hash check because a
validated working tree can change before a run. A missing row field remains a
row/template error under the existing execution policy; it is not made a
configuration error merely because the template lives in a file.

`drt docs` and lineage must not treat a prompt file as a warehouse source,
destination, or data-lineage edge. The catalog may expose only safe metadata
such as `prompt_source: file`, the project-relative path, and the content
hash, subject to the catalog's existing label/privacy rules. It must not
embed prompt text, rendered rows, output values, or provider credentials.
The prompt file is a repository dependency for review, not a data dependency
that changes the lineage graph.

**Recommendation:** accept `prompt_file` with the shape and fail-closed path,
symlink, validation, fingerprint, dry-run, and docs behavior above. It solves
reviewability and prompt length without introducing remote prompt management
or a second rendering language.

### 2. Optional named static context blocks

Accept a deliberately narrow context surface beside the row:

```yaml
sync:
  ai:
    prompt_file: prompts/classify-customer.md
    context:
      - name: classification-rubric
        file: prompts/classification-rubric.md
      - name: product-taxonomy
        text: |
          Use only the product categories listed below.
          Categories: core, premium, enterprise.
```

`context` is an ordered list of uniquely named blocks. Each block has exactly
one of `text` or `file`; both are literal static content and are not Jinja
templates. The adapter receives the blocks in order as a stable preamble or
provider-native system content, followed by the rendered row prompt. The
names are for deterministic framing, diagnostics, and fingerprinting; they
are not variables in the prompt template. This avoids making context files a
second arbitrary template context and prevents a row from using context to
escape masking or read the filesystem.

Context files use the same project-relative, no-traversal, no-symlink,
regular-file, bounded-UTF-8 rules as `prompt_file`. Static context is not row
data, so `sync.mask` cannot transform it. A context file containing personal
or confidential information is therefore an operator-owned reviewed input;
drt must say so and must never imply that row masking protects it. Context
blocks are still excluded from normal logs, plans, run results, alerts, DLQ
entries, and default traces.

Every uncached row's provider-faithful token count includes the complete
effective request: all static context blocks, the rendered post-mask prompt,
provider framing, and the output schema. Static content is counted for every
row even when a provider may offer prompt caching; this is the conservative
`max_input_tokens` guard and does not depend on a best-effort cache hit. Cache
hits retain the existing exclusion from spend guards. If token counting or a
safe serialized request cannot be established, preflight fails closed.

The request fingerprint includes an ordered canonical list of
`{name, kind, path, sha256}` for file blocks and `{name, kind, sha256}` for
text blocks, as well as the effective rendered request. Names, order, text
changes, file renames, and file-content changes therefore invalidate
`skip_unchanged` and an in-flight batch config fingerprint. Only hashes and
bounded metadata are exposed in dry-run output.

**Recommendation:** accept only these static blocks. Reject row-templated
blocks, remote URLs, environment interpolation, arbitrary file inclusion,
and per-row context fetched from a service. They would create a second data
pipeline with unclear masking order, unbounded token/cost behavior, more
privacy obligations, and a new delivery/retry boundary. If a future feature
needs retrieval or dynamic context, it should be a separate provider-neutral
capability and ADR rather than an expansion of `context`.

### 3. Output: per-row text versus a run-level narrative

Per-row free text is already supported by the structured-output contract. A
sync can place categorical and explanatory fields together under `row.ai`:

```yaml
output_schema:
  type: object
  properties:
    segment:
      type: string
      enum: [low, medium, high]
    explanation:
      type: string
      description: One short explanation for the assigned segment.
  required: [segment, explanation]
  additionalProperties: false
```

The provider adapter still validates the complete object against the schema;
the description is guidance, not a substitute for a provider-enforced
constraint. The destination receives the existing nested `row.ai` output and
the existing privacy rules continue to apply. The guide should add this
example and a second example showing a nullable/optional narrative field
where the selected provider's schema subset permits it.

A run-level narrative or aggregate mode is different. It would need a
defined aggregation phase over many post-mask rows or many validated
`row.ai` outputs; an ordering/snapshot contract; a second token and output
budget; a maximum number of rows or a chunk-and-reduce algorithm; a
deterministic identity and cache policy; and a delivery target. The target
could be a destination record, a run artifact, history, an alert, or a new
file, each with different privacy, retry, and exactly-once semantics. A single
unbounded prompt would also defeat the current `max_rows`/`max_input_tokens`
preflight model.

**Recommendation:** document and support per-row free text through
`output_schema`; defer run-level narrative/aggregate mode. It is not a field
shape extension but a new run lifecycle and delivery product. Revisit only
with an owner-approved design for bounded aggregation, token guards,
redaction, persistence, replay, and a concrete delivery surface.

### 4. OpenTelemetry tracing

#### Default per-call span

For `mode: realtime`, create one child span around each provider generation
call, beneath the existing `drt.sync.run` span. The span represents the
logical model call, not each internal HTTP retry attempt. A proven retryable
rate-limit retry may add a bounded event or counter, but must not emit a new
logical row span for every attempt. A cache hit makes no provider call and
does not emit a fake generation span; it may be counted by the existing
result counters.

Use low-cardinality names aligned with the current GenAI conventions:

- `chat <model>` for Anthropic/OpenAI-shaped chat calls;
- `generate_content <model>` for Gemini GenerateContent calls; and
- a documented custom operation name only where the provider cannot use one
  of those well-known values.

The default attribute allowlist is:

| Attribute | Use |
| --- | --- |
| `gen_ai.operation.name` | `chat` or `generate_content` |
| `gen_ai.provider.name` | Verified provider identity only; do not infer the actual backend from an API-compatible shape |
| `gen_ai.request.model` | Configured model ID |
| `gen_ai.response.model` | Provider-reported model, when available |
| `server.address` / `server.port` | Provider host and port only; never a URL with credentials, query, or row data |
| `gen_ai.output.type` | `json` for the structured-output request |
| `gen_ai.request.max_tokens` | Configured output-token ceiling, when applicable |
| `gen_ai.response.finish_reasons` | Bounded provider finish/stop reasons |
| `gen_ai.response.id` | Provider response identifier, when available and safe |
| `gen_ai.usage.input_tokens` / `gen_ai.usage.output_tokens` | Provider-reported usage when available |
| `gen_ai.usage.cache_write.input_tokens` / `gen_ai.usage.cache_read.input_tokens` | Only when the provider reports these values |
| `error.type` | Bounded error category only, on an error |
| `drt.ai.outcome` | `success`, `refusal`, `invalid_output`, `retryable_exhausted`, `delivery_unknown`, or `fatal` |

The `gen_ai.*` conventions are currently Development, not a stable contract;
the implementation must pin the convention/schema version it targets and
keep provider-specific mappings in one small observability module. Do not
assume that a Langfuse version, collector, or other backend will preserve an
attribute merely because it accepts OTLP. `gen_ai.input.messages` and
`gen_ai.output.messages` are explicitly opt-in content-bearing attributes in
the current conventions and are not part of the default allowlist.

Anthropic batch mode follows the third amendment's lifecycle rather than
pretending that one HTTP submit is one generation per row. It may emit
bounded `drt.ai.batch.submit`, `drt.ai.batch.poll`, and `drt.ai.batch.results`
spans with request count, status, and usage aggregates. It must not attach
custom IDs, row identities, prompts, outputs, or the batch manifest. Per-row
terminal outcomes remain in the existing bounded result/DLQ surfaces.

#### What is never attached by default

The default AI span must never contain the rendered prompt, prompt-file or
context contents, model output, `row.ai` values, raw or hashed customer keys,
API keys, authorization headers, full provider URLs, raw provider response
bodies, raw exception text, or arbitrary row attributes. It must not use
`record_exception` with a provider exception whose message could contain
request content. Errors are represented by a bounded category and span
status. The implementation must also ensure that an AI provider exception
propagated to the existing `drt.sync.run` span is sanitized so the existing
generic exception-recording behavior does not reintroduce raw provider text.

This is an observability extension of the existing `drt.observability.otel`
tracer, not a second exporter or a Langfuse client. Callers use
`drt.observability.get_tracer()` and the existing provider initialization,
OTLP/gRPC configuration, no-op fallback, batch processor, and shutdown
flush. Instrumentation is best effort: every span creation, attribute write,
status update, and exporter-related operation is isolated behind a safe
wrapper. A tracer/exporter failure is logged only through the existing bounded
observability warning path and can never fail, cancel, retry, or change the
outcome of a sync. The current tracer already falls back to no-op when the
extra/configuration is unavailable and catches exporter initialization and
shutdown errors; the AI code must preserve that property.

The current drt exporter is OTLP/gRPC, while Langfuse's current ingestion
documentation says gRPC is not supported. Therefore direct drt-to-Langfuse
export is **not verified by this amendment** and should not be advertised as
working: it needs an OTLP/HTTP exporter or an operator-managed collector
bridge, which is a separate implementation choice. Langfuse documentation
also shows different authentication examples across its endpoint and
migration pages (Basic auth in the endpoint guide; Bearer plus project-id in
the migration example), so the exact headers must be verified for the
operator's Langfuse deployment rather than inferred by drt.

#### Explicit content tracing is a separate decision

Do not add content capture to the default tracing flag. If an owner later
approves it, use two independent gates: a project-level
`observability.otel.capture_ai_content: true` and a per-sync
`sync.ai.capture_trace_content: true`, plus an explicit acknowledgement in
configuration or the CLI that masked prompts and model outputs will leave the
process. Both gates must be present; either absent means metadata-only.

The opt-in design would attach only the post-mask effective input and
validated output, bounded by an explicit byte limit and serialized using the
current GenAI input/output message shape or a documented Langfuse mapping.
It would still never attach unmasked rows, keys, credentials, raw errors, or
context that was not explicitly included in the effective request. The
operator must also configure an exporter and retention/access policy that
they control. Disabling content capture must be a hard boundary, not a
best-effort redaction pass after a full payload has already been attached.

This needs owner sign-off against ADR 0028 section 5 because the existing
privacy decision excludes prompts and model output from normal operational
artifacts, and OTLP exporters can forward them to a third-party collector.
Langfuse's v4 ingestion guidance describes observation input/output fields
and explicitly requires additional propagation for some trace-level filters;
that is useful interoperability evidence, not authorization to turn on
content capture. No implementation should accept a Langfuse-specific content
flag before that owner decision.

Langfuse prompt management is out of scope. `prompt_file` means a
version-controlled local file whose content is read, hashed, and reviewed by
drt. drt will not fetch Langfuse-managed prompts, resolve prompt labels or
versions, add a Langfuse SDK, or make prompt-management availability part of
sync validation. Remote prompt management would introduce another auth,
network, retention, cache-fingerprint, and failure boundary and needs its own
ADR.

#### Verification status

**Verified from current documentation:**

- OpenTelemetry GenAI conventions have moved to the dedicated repository;
  the current documents identify `gen_ai.operation.name`, provider/model,
  request/response, finish-reason, and usage attributes, and mark the GenAI
  conventions Development. Input/output message attributes are opt-in and
  content-bearing. The [repository README](https://github.com/open-telemetry/semantic-conventions-genai)
  also documents the development schema URL pattern.
- Langfuse accepts traces through OTLP/HTTP at
  `/api/public/otel` (or its `/v1/traces` trace endpoint), supports JSON and
  protobuf over HTTP, does not support gRPC, uses authenticated headers, and
  documents `x-langfuse-ingestion-version: 4` for real-time v4 ingestion. See
  the [Langfuse OTLP guide](https://langfuse.com/integrations/native/opentelemetry)
  and [v4 migration guide](https://langfuse.com/integrations/native/opentelemetry/migration-to-v4).

**Not verified and not promised by this amendment:**

- that the GenAI conventions will keep these names, requirement levels, or
  schema URL across a future release;
- that Langfuse will map every provider-specific or custom `drt.*` attribute,
  preserve attributes on every span, deduplicate retries, or retain data for
  any particular period;
- that a configured collector forwards, samples, redacts, or encrypts AI
  spans as the operator expects; or
- that Langfuse prompt management is compatible with drt's local prompt
  fingerprint, masking, or dry-run contract.

### 5. Implementation PR breakdown

| PR | Slice | Main acceptance criteria |
|---:|---|---|
| 1 | Prompt-source config and safe loader | Add mutually exclusive `prompt`/`prompt_file`, bounded UTF-8 reads, project-root/no-traversal/no-symlink checks, syntax validation, and clear fail-closed errors. |
| 2 | Fingerprints and dry-run/docs surfaces | Include prompt-file metadata/hash in realtime and batch fingerprints; show only safe source metadata in dry-run/diff; keep `drt docs`/lineage content-free and free of false source edges. |
| 3 | Static context blocks | Add ordered named `text`/`file` blocks, literal-only semantics, masking/token-guard accounting, fingerprinting, size limits, and provider-neutral request framing. Reject dynamic/remote context. |
| 4 | OTel metadata spans | Add the per-call allowlist, provider mappings, bounded outcome/error categories, batch lifecycle spans, and safe wrappers around `drt.observability.get_tracer()`. Prove tracing cannot alter sync outcomes. |
| 5 | Guide and output examples | Document per-row categorical plus free-text schemas, prompt-file/context examples, privacy/path rules, and the deferred run-level narrative decision. |
| 6 | Owner-gated content tracing, if approved | Only after explicit privacy approval: implement the two-key opt-in, post-mask/content limits, message-shape mapping, exporter warnings, and a separate review of ADR 0028 section 5. |

### 6. Test tiers

All automated tests use fake providers, fake state backends where needed, and
fake/in-memory OpenTelemetry exporters. No test sends a prompt, output, key,
or trace to OpenAI, Anthropic, Gemini, Langfuse, or any other live endpoint.

- **Config unit tests:** inline/file mutual exclusion; project-relative paths;
  absolute and traversal rejection; symlink file and parent rejection;
  regular-file/UTF-8/size checks; Jinja syntax and strict `row`-only context;
  changed-during-read/hash mismatch; and validation before source extraction.
- **Engine/fingerprint tests:** post-mask ordering; static context ordering;
  exact token accounting for prompt plus context; cache hit exclusions;
  fingerprint invalidation for file content/name/context order/name/content;
  realtime and batch manifest fingerprints; and safe dry-run/diff metadata
  with no content leakage.
- **Privacy tests:** prompt, context, output, key, authorization header, raw
  response body, and raw exception text are absent from sidecars, plans, run
  results, alerts, DLQs, logs, and default spans. AI exceptions reaching the
  parent run span are bounded.
- **Tracing unit tests:** an in-memory exporter asserts span names, parentage,
  allowlisted GenAI attributes, usage/outcome mapping, bounded error types,
  absence of content attributes, cache-hit behavior, and batch submit/poll
  metadata. An exporter that raises is injected to prove the sync still
  succeeds or fails for its own real reason.
- **Failure-isolation tests:** missing OTel extras, invalid exporter setup,
  exporter backpressure/exception, and shutdown failure all remain no-op or
  warnings and never change provider retry, DLQ, watermark, destination, or
  cache behavior.

Live provider, live collector, and live Langfuse smoke are not CI gates. Any
future manual smoke must be owner-approved, use masked non-production data,
bounded spend, and verify the pinned OTel/exporter/Langfuse versions without
promoting unverified backend mapping to a drt contract.
### 7. Open questions and recommendations

1. **Should the prompt file live beside the sync YAML or at project root?**
   **Recommendation:** project root is the only base. It is unambiguous across
   CLI, orchestrator, and docs execution; users can still organize files under
   `prompts/` or beside a sync with an explicit path.
2. **Should symlinks be followed when they remain inside the project?**
   **Recommendation:** no. Reject symlink components and fail closed on
   platforms without a safe no-follow read.
3. **Should context blocks be Jinja templates or expose `context.<name>` to
   the prompt?** **Recommendation:** no. Keep blocks literal and ordered;
   dynamic context belongs to a future retrieval capability with its own
   masking and spend contract.
4. **Should static context be masked?** **Recommendation:** no automatic
   masking is possible without inventing semantics for reviewed static prose;
   document it as operator-owned sensitive input and keep it out of default
   artifacts/traces.
5. **Should free-text output be a new output mode?** **Recommendation:** no;
   add examples for ordinary `type: string` fields in `output_schema`.
6. **Should a run produce an aggregate narrative?** **Recommendation:** defer
   until aggregation, token limits, caching, persistence, delivery, replay,
   and privacy are designed and owner-approved as a separate lifecycle.
7. **Should content tracing be enabled when an OTLP endpoint is configured?**
   **Recommendation:** never by default. Require the two-key opt-in and owner
   sign-off against section 5 before implementing it.
8. **Should drt integrate with Langfuse prompt management now?**
   **Recommendation:** no. Keep repository-owned `prompt_file` local and
   content-hashed; treat remote prompt management as a separate ADR.
