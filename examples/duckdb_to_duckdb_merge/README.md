# DuckDB → DuckDB keyed merge

This is a completely local keyed merge. The source and destination are separate
DuckDB files. The destination table is pre-created with a primary key, then drt
updates the existing row and inserts the new row from the source.

Install DuckDB, stage the source profile, and seed both files:

```bash
pip install 'drt-core[duckdb]'
mkdir -p .demo-home/.drt
cp profiles.yml.example .demo-home/.drt/profiles.yml
python seed.py
env HOME="$PWD/.demo-home" drt validate
env HOME="$PWD/.demo-home" drt run --output json
```

Inspect the merged destination:

```bash
python - <<'PY'
import duckdb

with duckdb.connect("data/target.duckdb", read_only=True) as connection:
    for row in connection.execute(
        "SELECT customer_id, name, plan FROM customers ORDER BY customer_id"
    ).fetchall():
        print(row)
PY
```

`destination.mode: merge` is local DuckDB's keyed upsert mode. The target table
must already exist, and `upsert_key` must identify a primary-key or unique-key
constraint in that table; drt does not create the table for you.

An actual local run produced this JSON summary and these destination rows (run
IDs and timings omitted here because they are generated per invocation):

```text
"name": "merge_customers",
"status": "success",
"rows_extracted": 2,
"rows_synced": 2,
"rows_failed": 0,
"succeeded": 1,
"failed": 0

(1, 'Ada Lovelace', 'enterprise')
(2, 'Grace Hopper', 'team')
(3, 'Linus Torvalds', 'team')
```
