# ADR 0033 — AI tools and group summaries

- **Status:** Accepted (2027-01-01): A1 and the narrow B1 group-summary slice;
  A2 deferred.
- **A1 scope:** read-only warehouse/database queries only. HTTP and MCP
  resources require a later ADR amendment.
- **Relates to:** [ADR 0028](0028-ai-enrichment-step.md),
  [ADR 0032](0032-run-level-ai-narrative.md), and
  [ADR 0014](0014-exact-replay-apply.md).

## Decision

The first A1 slice adds declarative, static per-row warehouse enrichment to the
existing realtime row AI step. The model never chooses SQL, a resource, a
server, or a tool. Each declared query executes once through the existing
frozen `Source.extract` protocol, is bounded and indexed in memory, and is
joined to the prepared post-mask row before prompt rendering. SQL is never
templated with row values.

A1 is supported by realtime `drt run`, `drt run --dry-run`, and `drt
ai-preview`. Batch mode, plan generation, AI compare, and other unsupported
entry points fail closed before lookup or model work.

## Exact A1 configuration keys

The exact YAML shape is:

```yaml
sync:
  ai:
    lookups:
      - name: segment
        query: "SELECT segment_id, tier FROM segments"
        match:
          segment_id: segment_id       # post-mask row field -> result column
        columns: [tier]                # explicit returned-column allowlist
        use: context                   # context | output
        max_result_rows: 1000          # default: 1000
        on_missing: "null"             # "null" | "error"; default: "null"
```

`lookups` is a list of objects with exactly these keys:

| Key | Type / default | Meaning |
|---|---|---|
| `name` | identifier string, required | Unique namespace below `row.ai.tools`. |
| `query` | static string, required | One read-only `SELECT` or `WITH` statement; no row values or templating. |
| `match` | non-empty map, required | Unmasked prepared row field to unmasked result-column mapping; composite keys are allowed. |
| `columns` | non-empty string list, required | Explicit result columns exposed by the lookup. |
| `use` | `context` or `output`, required | Context is model-only; output is destination-facing. |
| `max_result_rows` | positive integer, default `1000` | Hard cap on rows indexed from the query. |
| `on_missing` | `null` or `error`, default `null` | A missing row match becomes a null tool value or fails closed before model spend. |

Result values are presented to the model as untrusted, delimited lookup data
and are addressable in templates as `row.ai.tools.<name>`. `context` keeps those
values out of direct destination delivery only: the model can copy them into
its structured output, so operators must not put values there that the
destination must never receive. Context values are removed before destination
writes and never enter logs, plans, run results, alerts, DLQ records, cache
values, audit records, or state. `output` values are kept under
`row.ai.tools.<name>` and only the configured `columns` are copied.

Duplicate match keys, a result over `max_result_rows`, a missing declared
result column, an unsafe/mutating query, or a query error fails closed before
any model call. Lookup values participate in the per-row `skip_unchanged`
fingerprint. If no lookups are configured, the existing fingerprint payload is
unchanged. Lookup data also counts toward the existing input-token guard.

## B1 group summaries

B1 uses `sync.ai.group_by` over post-mask prepared rows and produces one
structured summary per group. The exact first-slice budget keys are
`max_groups`, `max_rows_per_group`, `max_group_input_bytes`, the existing
`max_input_tokens` and `max_output_tokens`, and `max_total_output_tokens`.
Groups and their rows are canonicalized and ordered before request planning;
the complete plan is token-estimated and reserved before the first provider
generation. A failed budget or schema/token preflight makes no provider call.

The model never computes authoritative counts or sums. Those remain columns in
the source SQL or aggregate relation supplied as group input. Masking occurs
before grouping, and prompts, rows, and validated outputs are excluded from
normal logs, plans, run results, DLQ records, and alerts. Validated outputs may
only be delivered through the explicit `group_summary_delivery` run artifact.

The first slice is realtime `drt run` / `drt run --dry-run` only. Batch,
plan/apply, `drt ai-preview`, AI compare, A1 lookups, run-level narrative,
degraded row delivery, and providers without the bounded token and structured
schema contract are rejected as not supported yet at the relevant config or
entry-point boundary. Group summaries support only `on_error: skip`; `fail` is
rejected as not supported yet. Cap, provider, schema, capture, and artifact
failures produce a bounded warning, skip the optional summaries, and do not
change ordinary row delivery or watermark behavior. Skipped summaries are not
automatically retried.

Group generation is one-shot: there are no automatic provider retries, so the
preflight reservation is a real ceiling. Before paid calls, the run requires
an artifact writer and reuses a valid matching run-scoped artifact. Concurrent
runs with the same `sync_run_id`, or a crash after generation and before the
atomic artifact write, can pay twice; no durable generation ledger is claimed.

This remains distinct from ADR 0032: B1 produces many keyed summaries within a
sync, while the narrative produces one explanation for one run snapshot.

## A2 and other deferred work

Model-driven tools, HTTP resources, MCP resources, unrestricted web search,
write-capable tools, and plan/apply regeneration are not part of A1. Frozen
`Source`, `Destination`, `StateManager`, and `AiClient` protocols are unchanged.
