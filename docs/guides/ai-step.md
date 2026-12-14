# AI enrichment step (`sync.ai`)

Status: **executes for `drt run`**. A realtime run renders the post-mask
prompt, calls the configured Anthropic, Google Gemini, or experimental Claude Code provider per row, and merges the structured
result under `row.ai`. `drt plan`/`drt apply`, MCP execution, `drt serve`,
`drt retry`, `drt test`/`drt build`, and library/orchestrator execution remain
fail-closed; they never call the model. `skip_unchanged` requires a stable
identity and uses the configured state's atomic AI sidecar.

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
`upsert_key`; its durable sidecar behavior is described below.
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
prompt count and provider-native token estimate without a generation call.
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
execution/generation phase in PR 2 will also re-extract the source, and will
enforce the AI guards again during execution.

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

## `claude_code` provider (experimental)

The `claude_code` provider is an explicit, experimental opt-in. It runs the
unmodified `claude` executable installed and signed in by the user, once per
row, in an empty temporary working directory and with a separate empty
`CLAUDE_CONFIG_DIR`. It invokes `-p` with structured JSON output and passes the
documented print-mode session boundary `--no-session-persistence`, plus the
isolation flags documented by the installed CLI: `--safe-mode`, `--restricted`,
`--tools ""`, `--disallowedTools "mcp__*"`, `--disable-slash-commands`,
`--strict-mcp-config`, `--permission-mode dontAsk`,
`--permission-prompts none`, `--settings '{}'`, and `--mcp-config '{}'`.
The provider checks `claude --help` and only sends an optional isolation flag
when that installed binary documents it; environment isolation remains the
fallback if an optional flag is absent. The provider is serialized to one
child process at a time.

`--bare` is intentionally not used: Claude Code's headless documentation says
that bare mode does not use a claude.ai subscription login. The provider checks
`claude --version` and `claude --help` before the first model request. It
refuses binaries that do not document the required session/output flags with
`claude binary too old: upgrade`; optional isolation flags are omitted when
absent rather than invented. The installed CLI's help output is the source of
truth for the flags actually sent.

The documented guarantees are narrower than a sandbox: `--safe-mode` disables
customizations, while `--restricted` ignores user, project, and local settings
but still permits managed settings and command-line settings. Organization-
managed settings and environment-level behavior therefore remain residual
risk. The empty working/config directories are useful containment, but they
are not an OS-level security boundary.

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
are authoritative for the quoted behavior. drt does not send the undocumented
empty `--setting-sources` value. Those pages also list no documented
telemetry-disable environment variable, so drt does not claim to disable
telemetry. The child explicitly sets `CLAUDE_CODE_SKIP_PROMPT_HISTORY=1`; it is
not inherited from the parent.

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
      # Use this only when the isolated child cannot use the operator's login.
      # - ANTHROPIC_API_KEY
    prompt: 'Classify this customer: {{ row | tojson_safe }}'
    output_schema:
      type: object
      properties: {segment: {type: string}}
      required: [segment]
```

This is a compliance boundary: drt never reads, stores, forwards, or asks for
Claude credentials or session tokens, never offers a login flow, and does not
put credential values, prompts, output, or stderr in logs, the DLQ, or
`run_results.json`. `CLAUDE_CONFIG_DIR` points to a new empty temporary
directory; it is not a copy or symlink of the operator's Claude config, so
user/project settings, hooks, MCP configuration, memory, and plugins cannot be
loaded from there. The child otherwise receives only an allowlist of runtime
variables: standard process variables, locale/terminal/proxy/TLS settings, and
an explicitly requested API key. Credential-bearing provider and cloud
variables are not inherited from the parent. Proxy variables containing URL userinfo (for example,
`http://user:password@proxy.example`) are omitted by default. If that proxy
credential is intentionally required, list the exact variable in
`env_passthrough` to opt it in; this passes the parent value unchanged. The
`env_passthrough` setting passes names, not authored values. Unrelated parent
secrets are not passed to the child.
For an explicit boundary, the only names accepted here are
`ANTHROPIC_API_KEY`, `MY_CLAUDE_ENDPOINT`, `HTTP_PROXY`, `HTTPS_PROXY`,
`NO_PROXY`, and their lowercase proxy spellings (`http_proxy`, `https_proxy`,
`no_proxy`). Credential-like names and all other names are rejected during
config validation. A subscription login remains usable when Claude Code finds
the operator's existing OS-keychain credential; drt does not copy credentials
into the isolated directory. If an installation stores its login only in the
normal Claude config directory, use an operator-owned `ANTHROPIC_API_KEY` and
list that variable explicitly in `env_passthrough`; drt passes the existing
value unchanged and never reads or persists it.
A launch failure before input is sent may retry. Invalid CLI flags are reported
by Claude Code on stderr before the run starts; drt recognizes the usage/unknown
option shape as a fatal pre-send configuration error and never retries it. Once
a child has started and input has begun, another exit or timeout is
delivery-unknown and is never automatically replayed. Child stdout is capped at
8 MiB and stderr is retained only in a small bounded buffer for classification;
exceeding the stdout cap kills the process group and reports `invalid_output`.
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
row. Shared or unattended automation should use the `anthropic` provider or an
API-key/cloud-provider setup. Subscription plan limits assume ordinary
individual use; drt makes no claim about what any plan permits. Operators are
responsible for their own sign-in and applicable Anthropic terms and policies.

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

The sidecar may contain sensitive model output. It is never written to the
destination, plans, logs, run results, or DLQ.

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
still validated against JSON Schema after a response is received.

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
by the fake-client test suite.
