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

Create the local destination file and its target table:

```bash
python -c "import duckdb; from pathlib import Path; Path('data').mkdir(exist_ok=True); c=duckdb.connect('data/ai-first-run.duckdb'); c.execute('CREATE TABLE IF NOT EXISTS main.enriched_customers (customer_id INTEGER, email VARCHAR, annual_value INTEGER, ai JSON)'); c.close()"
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
    auth:
      api_key_env: ANTHROPIC_API_KEY
```

## Check before sending

From the directory containing `drt_project.yml`:

```bash
drt validate
```

This validates the project and sync YAML. It does not extract rows, contact the
AI provider, or call a model. For a fuller preview, set `ANTHROPIC_API_KEY` and
run:

```bash
drt run --select enrich_customers --dry-run --verbose
```

The dry-run extracts rows, renders bounded prompt previews, and calls the
provider's input-token counting endpoint so it can report an estimate. It does
not call the generation endpoint, create AI output, or write destination rows.

## Run a few rows, then send

The config has three inline rows. To sample a larger source safely, use the
existing run limit; it freezes watermarks for that invocation:

```bash
drt run --select enrich_customers --limit 3
```

After reviewing the result, send the rows with the normal run:

```bash
drt run --select enrich_customers
```

The real run generates one structured result per eligible row and writes the
enriched rows to `main.enriched_customers`.

## Keep the spend bounded

- `max_rows` stops the run before generation when more than that many eligible
  rows would be processed.
- `max_input_tokens` stops it before generation when the summed input-token
  estimate would exceed the limit.

Keep both small while developing. A dry-run checks these guards before the
real run checks them again.
