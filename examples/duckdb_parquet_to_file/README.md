# DuckDB Parquet → JSONL

This small, offline example reads a synthetic local Parquet file with DuckDB
and syncs the rows to a local JSONL destination. It makes no API or cloud
calls. The optional AI sync is kept out of `syncs/*.yml` until you copy it in;
that step requires your own provider key and is not part of the default run.

## Run it locally

From this directory:

```bash
pip install 'drt-core[duckdb]'
mkdir -p .demo-home/.drt
cp profiles.yml.example .demo-home/.drt/profiles.yml
python seed.py
env HOME="$PWD/.demo-home" drt validate
env HOME="$PWD/.demo-home" drt run
cat output/events.jsonl
```

The default run reads `data/events.parquet` using `read_parquet` and writes
three synthetic rows to `output/events.jsonl`.

## Optional AI step

Install the AI extra, then copy the opt-in config, validate it, and run it only
when you intend to call Anthropic:

```bash
pip install 'drt-core[duckdb,ai]'
cp syncs/optional_ai_enrich_events.yml.example syncs/ai_enrich_events.yml
env HOME="$PWD/.demo-home" drt validate
env HOME="$PWD/.demo-home" drt run --select ai_enrich_events
```

`drt validate` is local-only. The AI run makes provider requests and can incur
charges; set `ANTHROPIC_API_KEY` first. The AI output is written to
`output/events_enriched.jsonl`.

## S3 status

The `parquet_path` project var is deliberately local by default. Today drt's
DuckDB source does not support an S3 Parquet path end to end: `DuckDBProfile`
only opens the configured `database` string, and drt does not load DuckDB's
`httpfs` extension or configure S3 credentials before executing the model SQL.
Do not set `database: s3://...`—the current source passes it to DuckDB as a
database filename, not as an object-store connection.

DuckDB itself can read `s3://...` through `read_parquet` when `httpfs` is
installed and configured, but that capability was not available to this
offline drt run and is not a drt source feature. See the guide for the
verification details and a design proposal.
