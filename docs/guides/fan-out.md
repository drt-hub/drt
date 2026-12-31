# Fan out one model to multiple destinations

The supported fan-out pattern is **N ordinary syncs**: give each destination a
unique sync name, repeat the same `model`, and share a tag.

```yaml
# syncs/customers_to_csv.yml
name: customers_to_csv
tags: [customers_fanout]
model: ref('active_customers')

destination:
  type: file
  path: ./output/customers.csv
  format: csv

sync:
  mode: full
```

Create another sync with the same `model` and `tags`, but a different `name`
and destination. Then run both legs with:

```bash
drt run --select tag:customers_fanout
```

## Minimal runnable example

The repository includes this example in [`examples/fan-out`](../../examples/fan-out/).
It uses a real local DuckDB source and two file destinations, so it needs no
service credentials:

```bash
cd examples/fan-out
pip install 'drt-core[duckdb]'
mkdir -p .demo-home/.drt data
cp profiles.yml.example .demo-home/.drt/profiles.yml
python -c "import duckdb; duckdb.connect('data/source.duckdb').close()"
env HOME="$PWD/.demo-home" drt validate
env HOME="$PWD/.demo-home" drt run --select tag:customer_fanout --threads 2
```

The two syncs execute the same model against DuckDB and write
`output/active_customers.csv` and `output/active_customers.jsonl`.

## State and failure isolation

Each sync is its own recovery unit. State, incremental watermark, history,
dead-letter queue, retry target, and idempotency namespace are keyed by the
sync name. There is no group watermark: one successful leg never advances a
failed or lagging leg.

Fan-out is not atomic. If the CSV leg succeeds and the JSONL leg fails, drt
does not roll back the CSV write. Retry or re-run the failed leg by name:

```bash
drt run --select active_customers_to_jsonl
drt retry active_customers_to_jsonl  # only rows already in its DLQ
```

`drt run --failed` uses persisted status, but a fatal exception can happen
before a new status is saved. Use `--select <sync-name>` when the exact leg is
known.

## Tags and threads

`--select tag:customers_fanout` selects the tagged syncs; it does not create a
new group or dependency. With `--threads N`, selected syncs may run
concurrently:

```bash
drt run --select tag:customers_fanout --threads 2
```

Each leg still performs its own source query. drt does not extract once and
broadcast a shared snapshot, cache extracted rows for other legs, or guarantee
that changing source tables are observed identically. Materialize a stable
model before the run if that matters.

## What drt does not do

This pattern provides no `destinations:` list, shared watermark, cross-
destination transaction/rollback, or dependency scheduler. A shared tag and
filename order do not establish ordering. Put dependencies, retries, and
blocking rules in an orchestrator such as Dagster, Airflow, Prefect, or CI;
each task should invoke one ordinary drt sync.
