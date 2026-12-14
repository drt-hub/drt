# Pre-extract hook: DuckDB refresh → JSONL

This example uses a file-backed DuckDB source hook to rebuild a small staging
table immediately before extraction. The hook runs:

```sql
CREATE OR REPLACE TABLE refreshed_customers AS ...
```

Install DuckDB, stage the local profile, seed the raw table, and run the normal
write path:

```bash
pip install 'drt-core[duckdb]'
mkdir -p .demo-home/.drt
cp profiles.yml.example .demo-home/.drt/profiles.yml
python seed.py
env HOME="$PWD/.demo-home" drt validate
env HOME="$PWD/.demo-home" drt run --output json
cat output/refreshed.jsonl
```

Use `drt run` for this example. A dry-run records `pre_extract` as skipped and
does not execute its SQL. `--full-refresh` is rejected when a pre-extract hook
is configured, and hooks cannot be combined with `sync.backfill` in v1. Project
level hooks and `post_load` are accepted for forward compatibility but are not
executed in this release. The hook runs on the source connection before the
model query, so this example deliberately uses a file-backed DuckDB profile;
DuckDB `:memory:` profiles do not share state between the hook and extraction
connections.

See [SQL hooks configuration](../../docs/guides/sync-hooks.md) for the complete
execution and safety contract.

An actual local run produced this JSON summary and JSONL output (run IDs and
timings omitted here because they are generated per invocation):

```text
"name": "refresh_customers",
"status": "success",
"rows_extracted": 3,
"rows_synced": 3,
"rows_failed": 0,
"succeeded": 1,
"failed": 0

{"customer_id": 1, "name": "Ada Lovelace", "annual_value": 1200, "segment": "priority"}
{"customer_id": 2, "name": "Grace Hopper", "annual_value": 450, "segment": "standard"}
{"customer_id": 3, "name": "Katherine Johnson", "annual_value": 800, "segment": "standard"}
```
