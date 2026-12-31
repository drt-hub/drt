# AI approval gate: DuckDB → DuckDB

This example keeps model output in a local DuckDB table and delivers only the
currently approved output to a second table. It uses two ordinary syncs:

1. `enrich_records` reads `source_records`, runs `sync.ai`, and keyed-merges
   the source columns plus the one JSON `ai` column into `enriched_records`.
2. `publish_approved_records` joins `enriched_records` to `approvals` and
   keyed-merges only rows whose current `ai.value` equals the approved value.
   This sync has no AI step.

The approval is a value, not a boolean on `enriched_records`. If a later AI run
regenerates a row, the merge updates `ai` but does not update `approvals`; the
second sync therefore stops delivering that row until someone approves its new
value.

Install DuckDB and the AI extra, then stage the example-local profile:

```bash
pip install 'drt-core[duckdb,ai]'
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
