# ADR 0033 — AI tools and group summaries

- **Status:** Accepted (2027-01-01): A1 first, B1 later; A2 deferred.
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

## Group summaries and deferred work

Group summaries remain deferred. When implemented, B1 must use explicit
post-mask `group_by` fields or an aggregate-shaped source relation, deterministic
ordering and bounded group inputs, and a separate replay-safe delivery
contract. SQL `GROUP BY` remains the preferred deterministic computation layer.

Model-driven tools, HTTP resources, MCP resources, unrestricted web search,
write-capable tools, and plan/apply regeneration are not part of A1. Frozen
`Source`, `Destination`, `StateManager`, and `AiClient` protocols are unchanged.
