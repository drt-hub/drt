# Whole-table narrative: DuckDB rollup → keyed DuckDB merge

This example produces one narrative for the latest week in an `events` table.
The SQL model computes the counts, shares, and week-over-week deltas. The
ordinary `sync.ai` step receives that one aggregate row and writes only an
`ai.explanation` prose object beside the SQL-owned numbers.

The destination is a pre-created DuckDB table with `report_week` as its primary
key. `destination.mode: merge` and `upsert_key: [report_week]` make reruns
update the same week instead of inserting a duplicate. `sync.ai.key` gives the
AI sidecar the same stable identity, and `skip_unchanged: true` reuses prose
when the rendered prompt and model configuration have not changed. A changed
SQL metric changes the prompt, so the cached explanation is regenerated.

Week-over-week deltas compare with the immediately preceding calendar week, not
the most recent observed week. If that calendar week has no events, the delta
fields are `NULL` rather than comparing across the gap.

Install DuckDB, stage the local profile, and inspect the configuration:

```bash
pip install 'drt-core[duckdb,ai]'
mkdir -p .demo-home/.drt
cp profiles.yml.example .demo-home/.drt/profiles.yml
python seed.py
env HOME="$PWD/.demo-home" drt validate
```

`seed.py` resets the demo events each time but keeps narratives that were
already generated.

**What leaves your machine:** both the preview and the real run send every
column of the rollup row to the provider. The `SELECT` list in
`weekly_table_rollup.sql` is the allowlist, so keep it to figures you may share,
and check the provider's data-retention terms before using real metrics.

Preview without generating text or writing to the destination:

```bash
env HOME="$PWD/.demo-home" drt run --dry-run --verbose
```

The current implementation does not make a non-empty AI dry-run keyless:
`drt run --dry-run` renders prompts and makes no generation request or
destination write, but it calls the configured provider's token-counting
endpoint for each uncached row. With this Anthropic configuration,
`ANTHROPIC_API_KEY` is therefore required for the preview, just as it is in
the existing `ai_enrich_dry_run` example. `drt validate` is local and needs no
API key. A real run requires the key and writes one row to
`data/narrative.duckdb`.

```bash
env HOME="$PWD/.demo-home" drt run --output json
```

Inspect the result:

```bash
python - <<'PY'
import duckdb

with duckdb.connect("data/narrative.duckdb", read_only=True) as connection:
    print(connection.execute("SELECT * FROM weekly_narratives").fetchall())
PY
```

The numeric columns remain SQL outputs. The model is instructed to write only
`ai.explanation`, but it can still misstate a number in that prose; treat the
SQL columns as authoritative. This is not a built-in run-level narrative:
ADR 0028's fourth amendment defers a separate aggregation, budgeting, caching,
and delivery lifecycle for narratives over arbitrary run rows.
