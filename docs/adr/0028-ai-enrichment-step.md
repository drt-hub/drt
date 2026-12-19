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
  child may use its local Claude sign-in, or variables explicitly named in
  `env_passthrough`; credential-bearing parent environment variables are not
  inherited. The
  [Anthropic legal/compliance page](https://code.claude.com/docs/en/legal-and-compliance)
  says “OAuth authentication is intended exclusively for purchasers of Claude
  Free, Pro, Max, Ultra, Team, and Enterprise subscription plans” and that
  developers building products with the Agent SDK should use API-key
  authentication. It also says developers may not “collect, store, or
  intermediate Claude.ai credentials or session tokens.”

  Shared or unattended automation must use `provider: anthropic` or an API-key
  / cloud-provider setup. OAuth is for ordinary individual use; Team and
  Enterprise use is governed by Commercial Terms. Operators must confirm with
  their organisation that CI use is covered. drt never reads, stores, or
  modifies credentials. For CI, the operator may run `claude setup-token` and
  explicitly list `CLAUDE_CODE_OAUTH_TOKEN`; drt forwards that existing value
  without inspecting or storing it. `ANTHROPIC_API_KEY` and
  `ANTHROPIC_AUTH_TOKEN` are never forwarded.

- **Isolation and invocation:** Create an empty temporary working directory;
  never run in the project or source checkout. Do not set `CLAUDE_CONFIG_DIR`:
  replacing it with an empty directory would discard the operator's
  subscription login. Use `--setting-sources project` from the empty cwd so
  project settings are the only selected source, and pass
  `--strict-mcp-config`, `--disable-slash-commands`, `--tools ""`,
  `--no-session-persistence`, `--max-turns 1`, and
  `--permission-mode dontAsk`. The provider verifies every required flag in
  `claude --help` before launch. `--bare` cannot be used with a subscription
  login. Claude Code concurrency defaults to one and is capped at four; the
  pre-send launch-failure path may retry, but a launched child reporting the
  shared-login-refresh diagnostic is not auto-retried.

- **Accepted limitations:** The `skip_unchanged` fingerprint includes forwarded
  environment names and non-secret endpoint-like values, such as
  `MY_CLAUDE_ENDPOINT` and proxy settings. Credentials, tokens,
  credential-bearing endpoint values, and the Claude login account never enter
  fingerprints. Changing the account, organisation, or forwarded token can
  therefore reuse the prior account's cache until the sync's AI sidecar is
  cleared with `drt state reset <sync>` or a fingerprinted field changes. The
  concurrency limit is per drt process, so separate processes sharing one login
  can still collide; such a refresh collision is a `login_refresh_conflict`
  DLQ row and is never auto-retried. Schedule runs without overlap.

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
