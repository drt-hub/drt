# ADR 0028 — AI enrichment step (`ai:` block)

- **Status:** Proposed (amendment of 2026-12-10 below: experimental `claude_code` provider, also proposed)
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

`destination lookups` → `computed_fields` → `field_mappings` → `sync.mask` →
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
