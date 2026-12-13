# AI enrichment step (`sync.ai`)

Status: **executes for `drt run`**. A realtime run renders the post-mask
prompt, calls the configured Anthropic model per row, and merges the structured
result under `row.ai`. `drt plan`/`drt apply`, MCP execution, `drt serve`,
`drt retry`, `drt test`/`drt build`, and library/orchestrator execution remain
fail-closed; they never call the model. `skip_unchanged` is reserved for PR 2b
and is rejected at execution time with a clear “not available yet” error.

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
    prompt_cache: false       # cache only drt's stable system prefix
    concurrency: 4            # bounded per-sync worker count (1–32)
    max_output_tokens: 1024
```

The block is strict: unknown fields, unsupported providers/modes, malformed
Jinja, and invalid JSON Schema are rejected by `drt validate`. The reserved
top-level `ai` row namespace cannot be used by declared columns, mappings, or
keys. `skip_unchanged: true` requires `sync.ai.key` or a destination
`upsert_key`; its durable sidecar behavior is part of the later execution PR.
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
row, in an empty temporary working directory. It invokes `-p` with structured
JSON output and passes the documented print-mode session boundary
`--no-session-persistence`, plus the strongest subscription-compatible
isolation flags currently documented by Claude Code: `--restricted`, `--tools ""`,
`--disallowedTools "mcp__*"`, `--disable-slash-commands`,
`--strict-mcp-config`, `--settings '{}'`, and `--mcp-config '{}'`. It also
passes `--setting-sources ""`; the CLI reference documents the accepted
sources, but does not explicitly document the empty value, so that particular
interpretation is unverified and is not the primary boundary. The provider is
serialized to one child process at a time.

`--bare` is intentionally not used: Claude Code's headless documentation says
that bare mode does not use a claude.ai subscription login. The provider checks
`claude --version` and then performs a no-op print-mode flag probe for
`--no-session-persistence` before the first model request. It refuses binaries
older than v2.1.259, the minimum version explicitly documented for
`--permission-prompts none`, and refuses a binary that rejects the session
flag. Both paths fail with `claude binary too old: upgrade` rather than
weakening the flags or treating the binary as delivery-unknown. The individual
introduction versions of the other isolation flags are not published in the
CLI reference, so they remain covered by the real invocation's fail-closed
unknown-option handling.

The documented guarantees are narrower than a sandbox: `--restricted` loads
managed settings and command-line settings, and the CLI reference does not
promise that managed policy can be suppressed. Organization-managed settings
and environment-level behavior therefore remain residual risk. The empty
working directory is useful containment, but it is not an OS-level security
boundary.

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
are authoritative for the quoted behavior. The empty `--setting-sources`
behavior, the no-op probe invocation, and the exact unknown-option exit code are
unverified because those details are not stated in the referenced pages. Those
pages also list no documented telemetry-disable environment variable, so drt
does not claim to disable telemetry. The child explicitly sets
`CLAUDE_CODE_SKIP_PROMPT_HISTORY=1`; it is not inherited from the parent.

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
    prompt: 'Classify this customer: {{ row | tojson_safe }}'
    output_schema:
      type: object
      properties: {segment: {type: string}}
      required: [segment]
```

This is a compliance boundary: drt never reads, stores, forwards, or asks for
Claude credentials or session tokens, never offers a login flow, and does not
put credential values, prompts, output, or stderr in logs, the DLQ, or
`run_results.json`. The child receives only an allowlist of runtime variables:
standard process variables, locale/terminal/proxy/TLS settings, and `XDG_*`.
Credential-bearing provider and cloud variables are not inherited from the
parent. Proxy variables containing URL userinfo (for example,
`http://user:password@proxy.example`) are omitted by default. If that proxy
credential is intentionally required, list the exact variable in
`env_passthrough` to opt it in; this passes the parent value unchanged. The
`env_passthrough` setting passes names, not authored values. Unrelated parent
secrets are not passed to the child.
For an explicit boundary, the only names accepted here are
`MY_CLAUDE_ENDPOINT`, `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, and their
lowercase proxy spellings (`http_proxy`, `https_proxy`, `no_proxy`). Credential-
like names and all other names are rejected during config validation.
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
