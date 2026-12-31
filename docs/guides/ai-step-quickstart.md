# AI step quickstart

Start with a local source and destination. This example uses three files and
does not need a source table: the model is a small DuckDB query.

Install the extras first:

```bash
pip install 'drt-core[duckdb,ai]'
```

Create `~/.drt/profiles.yml`:

```yaml
local:
  type: duckdb
  database: ./data/ai-first-run.duckdb
```

Create `drt_project.yml`:

```yaml
name: ai-first-run
version: "0.1"
profile: local
```

Create the local destination file and its target table. The primary key makes
the destination merge idempotent if the sync is ever rerun:

```bash
python -c "import duckdb; from pathlib import Path; Path('data').mkdir(exist_ok=True); c=duckdb.connect('data/ai-first-run.duckdb'); c.execute('CREATE TABLE IF NOT EXISTS main.enriched_customers (customer_id INTEGER PRIMARY KEY, email VARCHAR, annual_value INTEGER, ai JSON)'); c.close()"
```

Create `syncs/enrich_customers.yml`:

```yaml
name: enrich_customers
model: |
  SELECT * FROM (VALUES
    (1, 'alpha@example.test', 1200),
    (2, 'beta@example.test', 450),
    (3, 'gamma@example.test', 800)
  ) AS customers(customer_id, email, annual_value)

destination:
  type: duckdb
  database: ./data/ai-first-run.duckdb
  table: main.enriched_customers
  mode: merge
  upsert_key: [customer_id]

sync:
  mode: full
  batch_size: 3
  on_error: fail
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
    max_rows: 3
    max_input_tokens: 1000
    max_output_tokens: 128
    skip_unchanged: true
    key: customer_id
    auth:
      api_key_env: ANTHROPIC_API_KEY
```

## Review without writing destination rows

From the directory containing `drt_project.yml`:

```bash
drt validate
```

This validates the project and sync YAML. It does not extract rows, contact the
AI provider, or call a model.

To try the actual prompt on this example's three rows, set
`ANTHROPIC_API_KEY` and use the CLI-only preview:

```bash
drt ai-preview enrich_customers --rows 3
```

This performs real model generation and can incur provider charges. It reads
the source query and any destination lookup tables, but writes no destination
rows or state. `--rows` defaults to 5 and has a hard maximum of 20; it caps
model calls and rows returned, but does not add a SQL limit, so the source query
can still scan and bill its full result. Use `--output json` (or `-o json`) for
machine-readable output; `--profile`/`-p` overrides the project profile and
`--vars` supplies project-variable overrides.

For a no-generation preview that only estimates input tokens and checks the
AI guards, set `ANTHROPIC_API_KEY` and run:

```bash
drt run --select enrich_customers --dry-run --verbose
```

For a realtime AI step, this dry-run extracts the source rows, renders bounded
prompt previews, and calls the provider's input-token counting endpoint so it
can report an estimate and check the AI guards. With Anthropic, that is the
`messages.count_tokens` endpoint; it is not a generation request. The dry-run
does not call `generate`, create `row.ai` output, call `destination.load`, write
destination rows, or advance the watermark. It can still contact the provider
and may write the normal `target/drt/run_results.json` run artifact. Use
`drt validate` when you want a config-only check with no source extraction or
provider call.

`drt plan` is not an AI preview: the current command rejects syncs with
`sync.ai` and never calls the model. `drt test` and `drt test --dry-run` are
not alternatives for this sync either: the current AI execution gate rejects
both before destination tests run. In general, `drt test --dry-run` only
previews configured post-sync destination tests; it does not extract source
rows or render AI prompts, and this example defines no destination tests.

## Send once

The config already has exactly three inline rows. Do not use `--limit` as a
review step: it is a real run that generates model output and writes rows (it
only prevents the watermark from advancing). Run the sync once after reviewing:

```bash
drt run --select enrich_customers
```

This one real run generates one structured result per eligible row and writes
the enriched rows to `main.enriched_customers`. Do not blindly rerun it: a
rerun can call the model again and append duplicates in an append-only
destination. This example uses `destination.mode: merge` with the
`customer_id` primary key, so destination rows converge instead of duplicating;
`sync.ai.skip_unchanged` also reuses successful cached output instead of
generating it again. `customer_id` only selects the cache entry: a change to any
value sent to the model (here `email` or `annual_value`), to the prompt, model or
output schema, or a deleted local AI cache causes a new model call.

Output is cached only after the destination write succeeds. If delivery fails,
the run is interrupted, or the cache cannot be written, the next run can pay for
the same rows again.

## Keep the spend bounded

- `max_rows` stops the run before generation when more than that many eligible
  rows would be processed.
- `max_input_tokens` stops it before generation when the summed input-token
  estimate would exceed the limit.

Both limits apply to one run. They are not a cumulative budget across retries or
reruns; set a spend limit with your provider for that. Keep both small while
developing. A dry-run checks these guards before the real run checks them again.
