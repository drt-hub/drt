# AI warehouse approval gate

Use two DuckDB syncs when model output must be reviewed before it reaches a
downstream table:

1. An enrichment sync reads the source table, runs `sync.ai`, and writes the
   source columns plus the model result into an `enriched_records` table. The
   model result can stay in the reserved `ai` JSON column or use
   `sync.ai.output_columns` for dedicated destination columns; this recipe
   keeps it in `ai` so the approval query can compare the current structured
   result directly.
2. A delivery sync reads `enriched_records`, joins an `approvals` table, and
   writes only matching rows to `approved_records`. It has no `sync.ai` step.

The runnable version is in
[examples/ai_approval_gate](../../examples/ai_approval_gate/). Both targets use
`upsert_key: [record_id]`. Enrichment uses `destination.mode: merge`; publish
uses `sync.mode: replace` so a non-empty approved snapshot removes rows that
are no longer currently approved.

## Approve the value, not the row

The approvals table should contain the value approved for each key:

```sql
CREATE TABLE approvals (
  record_id INTEGER PRIMARY KEY,
  approved_value VARCHAR
);
```

The delivery model must compare the current result with that value:

```sql
SELECT e.record_id, e.source_value, e.ai
FROM enriched_records AS e
JOIN approvals AS a
  ON a.record_id = e.record_id
 AND json_extract_string(e.ai, '$.value') = a.approved_value;
```

Do not put `approved = true` on `enriched_records` and filter on that flag.
The enrichment merge updates only the columns delivered by the first sync. A
flag that is not delivered survives a later regeneration, so a newly generated
value could be sent as if it were still approved. Comparing the current value
to the separately stored approved value makes regeneration fail closed. When a
reviewer approves the new candidate, update `approvals.approved_value` and run
the delivery sync again.

DuckDB's replace implementation deliberately treats a zero-row source as a
no-op. Therefore, if every row is unapproved, the publish sync alone does not
empty `approved_records`. After verifying that the approval query succeeded and
that zero approved rows is intentional, run this reconciliation SQL:

```sql
DELETE FROM approved_records;
```

Do not describe the replace sync as handling the zero-row case automatically;
the explicit reconciliation is part of this recipe's contract.

## Rows that leave the source

`sync.ai` cannot use `sync.mode: mirror`. If the source is a full snapshot and
rows may disappear, remove their rows from `enriched_records` separately. A
DuckDB `sync.hooks.pre_extract` statement is one option for the realtime example:

```yaml
sync:
  hooks:
    pre_extract:
      - sql: |
          DELETE FROM enriched_records
          WHERE record_id NOT IN (SELECT record_id FROM source_records)
```

Alternatively, run equivalent cleanup SQL in a scheduler after first checking
that the source extract is healthy. The empty-source danger is important: a
successful query that returns zero rows makes the `NOT IN` predicate match every
result row. A source outage, permission problem hidden by an upstream staging
job, or an accidentally empty table can therefore delete the whole enrichment
table. Add a row-count/health guard or use a separately verified scheduled job
before enabling destructive cleanup. The hook is not a workaround for AI mirror
support; it is an operator-owned cleanup step.

## Where values can remain

Approving or deleting a row from the delivery target does not erase every copy
of a model value:

- With `sync.ai.skip_unchanged: true`, validated model output is also kept in
  drt's per-sync AI cache (`.drt/state/ai/` for local state). It can be reused
  until its TTL expires or the cache is reset/pruned.
- A failed AI or destination row can create a DLQ entry when DLQ is enabled.
  The AI-safe DLQ path omits the generated `ai` field for AI-enriched failures,
  but it can still retain the source record and failure metadata; inspect and
  clear the queue under your retention policy.
- The enrichment destination retains the latest generated value. Publish uses a
  replacement snapshot, so it removes rows omitted by a non-empty approval
  query. If the query returns zero rows, use the explicit reconciliation SQL
  above; DuckDB intentionally leaves the old table unchanged in that case.

Provider retention and logs are outside drt's control as well; use masking and
the provider's data-retention controls for sensitive prompts.

## Verification boundary

This recipe is verified end to end only with a local, file-backed DuckDB source
and DuckDB destinations. The repository test injects a deterministic fake AI
client, so it makes no model or network calls. It checks revoked approvals, the
all-unapproved reconciliation, and that an unchanged enrichment rerun makes no
model calls.

The example's `sync.ai.skip_unchanged: true` stores validated output in drt's
per-sync AI cache and reuses it when the rendered prompt and model configuration
are unchanged. `sync.ai.max_rows` remains a per-run guard, not a cumulative
budget across reruns.

BigQuery is **not verified for this recipe**. Do not infer BigQuery support from
the SQL shape or from the general AI and destination capability docs; validate
the exact source/destination setup against a real BigQuery account before using
it there.
