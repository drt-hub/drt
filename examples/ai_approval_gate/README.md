# AI approval gate: DuckDB → DuckDB

This example keeps model output in a local DuckDB table and delivers only the
currently approved output to a second table. It uses two ordinary syncs:

1. `enrich_records` reads `source_records`, runs `sync.ai`, and keyed-merges
   the source columns plus the one JSON `ai` column into `enriched_records`.
   `skip_unchanged` reuses validated output when the prompt and model inputs
   have not changed.
2. `publish_approved_records` joins `enriched_records` to `approvals` and
   replaces `approved_records` with only rows whose current `ai.value` equals
   the approved value. This sync has no AI step.

The approval is a value, not a boolean on `enriched_records`. If a later AI run
regenerates a row, the merge updates `ai` but does not update `approvals`; the
second sync therefore stops delivering that row until someone approves its new
value. Because publish is a replacement snapshot, a revoked or regenerated row
is removed when the publish query still returns another approved row.

DuckDB treats a replace run whose query returns zero rows as a no-op so that an
empty or failed-looking extract cannot erase a table accidentally. If no rows
are currently approved, reconcile the published table explicitly after checking
that the approval query was healthy:

```bash
python - <<'PY'
import duckdb

with duckdb.connect("data/approval_gate.duckdb") as connection:
    connection.execute("DELETE FROM approved_records")
PY
```

The `sync.ai.max_rows` setting in the enrichment config is a per-run guard, not
a cumulative budget. Each rerun may process up to that many eligible rows;
`skip_unchanged` prevents unchanged rows from making another model call.

Install DuckDB and the AI extra, then stage the example-local profile:

This recipe needs DuckDB 1.3 or newer: the publish sync replaces a table that
has a primary key, which older versions reject.

```bash
pip install 'drt-core[duckdb,ai]' 'duckdb>=1.3'
mkdir -p .demo-home/.drt
cp profiles.yml.example .demo-home/.drt/profiles.yml
python seed.py
env HOME="$PWD/.demo-home" drt validate
```

Run the enrichment sync first:

```bash
env HOME="$PWD/.demo-home" drt run --select enrich_records --output json
```

Inspect the candidates, then approve an exact value in the separate approvals
table. The value to copy is the JSON `value` property, not the whole JSON
object:

```bash
python - <<'PY'
import duckdb

with duckdb.connect("data/approval_gate.duckdb") as connection:
    print(connection.execute(
        """
        SELECT record_id, json_extract_string(ai, '$.value') AS candidate
        FROM enriched_records
        ORDER BY record_id
        """
    ).fetchall())
    # Replace this with the exact candidate approved by a human.
    connection.execute(
        "UPDATE approvals SET approved_value = ? WHERE record_id = ?",
        ["<copy an exact candidate here>", 1],
    )
PY
env HOME="$PWD/.demo-home" drt run --select publish_approved_records --output json
```

The generated value depends on the configured model. The repository test runs
the same two syncs with a deterministic fake AI client; it makes no model or
network calls.

See [the approval-gated AI warehouse guide](../../docs/guides/ai-warehouse-approval.md)
for regeneration, cleanup, cache, DLQ, and verification boundaries.
