# ADR 0033 — AI tools and group summaries

- **Status:** Accepted (owner, 2027-01-01): staged path A1, then B1; A2 deferred.
  The first A1 slice is limited to read-only warehouse/database queries; HTTP
  and MCP resources need a later approval.
- **Relates to:** [ADR 0028](0028-ai-enrichment-step.md) (row AI), [ADR 0032](0032-run-level-ai-narrative.md) (one narrative per run), [ADR 0014](0014-exact-replay-apply.md) (replay), and the PR #1545 proposal for reviewable AI generation in `drt plan`.

## What works today

- `sync.ai` performs bounded structured generation per row. The order is
  computed fields → destination lookups → field mappings → `sync.mask` → prompt.
  Validated output is merged under `row.ai`.
- Static, repository-owned context blocks are supported. There is no general
  model-driven tool call, per-row HTTP/database lookup, or MCP tool call.
  Existing destination lookups are declarative and destination-specific.
- Source SQL can already use `GROUP BY`, so deterministic counts and aggregates
  should normally be computed there. drt has no executable group-summary step.
  ADR 0032 currently provides a snapshot/plan boundary for a future one-run
  narrative; it is not a per-group execution contract.
- Realtime and the narrow Anthropic provider-batch path execute through
  `drt run`. `drt plan`/`apply` remain fail-closed for AI. PR #1545 proposes an
  explicit realtime `drt plan --generate-ai` path with exact replay; it is not
  accepted by this ADR.

## Context and semantics

### A. Per-row external information

For each prepared, post-mask row, an AI step may obtain read-only information
from a declared warehouse/database query, HTTP API, or MCP server tool. The
configuration must say whether each result is `context` (available to the model
only) or `output` (validated and copied under a namespaced `row.ai.tools.*`
field). Context-only data is not destination data and is not included in normal
logs, plans, run results, alerts, DLQ records, or state.

### B. Group-level summaries

A group step forms groups from user-chosen columns and produces one bounded
summary per group. Group keys and input rows are canonicalized and ordered; the
model explains supplied facts but is not the system of record for counts.
`GROUP BY` in source SQL remains the preferred way to compute facts and reduce
data before the model. A drt grouping projection is useful when the same
prepared rows must produce several summaries, but it must not silently change
SQL semantics.

This is distinct from ADR 0032: group summaries produce many keyed outputs
within a sync, while a run-level narrative produces one explanation for one
coherent run snapshot. They may share snapshot, ordering, masking, budget, and
artifact machinery, but have separate identities and delivery contracts.

## Options

| Option | Advantages | Risks | Recommendation |
|---|---|---|---|
| Declarative pre-model enrichment fetched by drt | Stable call graph; easy allowlisting, batching, caching, preflight, and plan review; works with `context` or `output`. | Less adaptive; users must declare keys, queries, endpoints, and schemas. | **Start here.** |
| Model-driven tool calling | Flexible for unfamiliar or conditional lookups; fewer bespoke prompt templates. | Nondeterministic calls, prompt injection, data exfiltration, unbounded spend, difficult replay, and provider-specific semantics. | Defer until the declarative path has evidence and a separate security contract. |
| User SQL/dbt `GROUP BY` plus a narrative | Deterministic, cheap, reviewable, and correct for metrics. | Requires the user to model the aggregate relation. | **Preferred input for B.** |

## Proposed staged path

1. **A1 — declarative row enrichment.** Add named, read-only resources with
   typed parameters, a stable result schema, `context`/`output` selection,
   optional key deduplication, and bounded batch fetching. The model never
   chooses a resource, URL, SQL statement, MCP server, or tool name.
2. **B1 — grouped summaries.** Accept an explicit `group_by` column list over
   post-mask prepared rows, or an explicitly aggregate-shaped source relation.
   Require deterministic group ordering, bounded groups/rows, and a separate
   group identity. Prefer a run artifact or other explicit target until a
   replay-safe row destination is defined. Align snapshot guarantees with ADR
   0032; do not reuse its one-narrative identity.
3. **A2 — optional model-driven tools.** Permit only explicitly enabled,
   read-only tools with typed arguments and results. Every model-selected call
   is still subject to the same policy, limits, trace, and replay rules; a
   model response can never grant itself a new tool or permission.

## Safety and operability requirements

- Existing `max_rows`, `max_input_tokens`, output-token, concurrency, and
  provider-rate guards remain in force. Add independent `max_tool_calls_per_row`,
  `max_total_tool_calls`, `max_groups`, `max_rows_per_group`, result-byte, and
  (where applicable) per-group limits. Preflight must reserve the worst-case
  bound before paid work; runtime reservations cover retries and fail closed on
  an unknown cost.
- All resources are default-deny allowlists. A warehouse/database entry names
  an approved read-only query or procedure and its parameter schema; HTTP names
  allowed hosts, paths, methods, redirects, and response limits; MCP names the
  server and exact tools. No model-supplied URL, SQL, server, tool, header, or
  credential is accepted. Mutating tools are out of scope.
- Row, group, and tool results are untrusted data. Masking happens before
  lookup prompts and model prompts. Delimit external values, keep instructions
  separate, and treat prompt-injection text as data: it cannot alter the
  allowlist, limits, output routing, or apply decision. Credentials never come
  from row values or tool results, and raw values stay out of ordinary
  observability surfaces.
- Declarative calls and group inputs receive canonical fingerprints. A plan
  records the allowlisted resource identities, schemas, fingerprints, estimated
  calls/tokens, and redacted group metadata—not secrets or raw tool results.
  The PR #1545 proposal is the baseline: generation needs explicit opt-in,
  reviewable output, and an age-encrypted exact-replay payload; `apply --exact`
  delivers approved values without regenerating them. A non-exact apply must
  refuse rather than call tools or the model again. Model-driven calls are not
  eligible for plan/apply until their complete reviewed output and trace can be
  captured under the same guarantee.
- Provider batch mode may use A1 if all lookups finish before submission and
  the frozen, post-mask results are included in the bounded manifest. A group
  summary may use batch only when each group is a deterministic manifest item.
  Dynamic model-driven tool loops are realtime-only initially; batch mode must
  never hide extra calls or submit a second provider batch.

## Consequences and non-goals

This preserves SQL as the deterministic computation layer, keeps the first new
surface auditable, and gives users an explicit choice between model context and
destination output. It adds configuration and preflight work, and declarative
resources will not cover every agent-like workflow. No general agent runtime,
write-capable tool, unrestricted web search, or change to frozen protocols is
proposed here. Implementation should follow only after review of this ADR and
separate provider/security tests.
