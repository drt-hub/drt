# DuckDB Source and Destination

> Read tables/views from a local DuckDB database file (or an in-memory DB) as a
> drt sync **source**. Install with `drt-core[duckdb]`.

## Profile (`~/.drt/profiles.yml`)

```yaml
warehouse:
  type: duckdb
  database: warehouse.duckdb   # file path, or ":memory:"
```

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `type` | `"duckdb"` | — | Required |
| `database` | string | `:memory:` | Path to the `.duckdb` file, or `:memory:` for an ephemeral in-process DB |

## Notes

- `drt-core[duckdb]` — DuckDB is an optional dependency for both the source and
  destination.
- `TIMESTAMPTZ` / `TIMESTAMP WITH TIME ZONE` destination columns require the
  `pytz` package for DuckDB's Python client to read them back. It is included by
  `drt-core[duckdb]`; without it, a diff or plan cannot read the destination.
- Each sync's `model` SQL is executed against this database; reference any table
  or view it contains.
- `drt init --template duckdb_to_rest` scaffolds a runnable DuckDB → REST project.
- `:memory:` only holds data created in the same process, so it's for tests/demos
  rather than persisted pipelines.

## Destination (local file only)

The `duckdb` destination writes to a pre-created local DuckDB table. This first
slice supports append-only `insert` and keyed `merge` using parameterized,
transactional batches:

```yaml
destination:
  type: duckdb
  database: ./data/warehouse.duckdb
  table: main.users
  mode: merge                 # insert (default) | merge
  upsert_key: [id]            # required for merge; PRIMARY KEY or UNIQUE
```

Relative destination paths resolve against the project directory. Empty and
`:memory:` databases are rejected because each load opens a fresh connection.
`md:`, `motherduck:` and `scheme://` database URIs are rejected; MotherDuck
support lands only after the live verification planned in ADR 0026 PR 7. The
destination does not yet implement managed tables, replace/mirror, backfill or
hooks, and it does not create the target table. `drt test`,
`drt run --dry-run --diff`, and `drt plan` read existing target rows through a
read-only DuckDB connection; these commands never create the database file or
write to it. DuckDB destination planning is available for the supported
insert/merge write shapes when the sync has an `upsert_key`.

Diff and plan read-back keys support only integer, default-collation `VARCHAR`,
`BOOLEAN`, `DATE`, and naive `TIMESTAMP` columns. `DECIMAL` keys and `VARCHAR`
keys with a non-default collation are reported as unavailable because their
Python read-back values cannot guarantee the destination's key equality.
JSON-typed columns cannot be used in `upsert_key`.

Writes use explicit transactions per engine batch. A failed batch is rolled
back; `on_error: skip` isolates and skips failing rows, while `on_error: fail`
reports the failing row and marks later rows unattempted. Local file lock
contention fails fast with an actionable error and no automatic retry.

## References

- [DuckDB documentation](https://duckdb.org/docs/)

## Streaming extraction ([#765](https://github.com/drt-hub/drt/issues/765))

Rows are read in `fetch_size` batches rather than materialised whole, so peak memory tracks the batch
instead of the result set — roughly a 3.5× reduction on a 300k-row extract. Measured figures for
every source are collected in [Extraction memory](../research/extraction-memory.md).

"It's a local file" does not make buffering free: the cost this removes is holding every row as a Python
object, which a local file incurs just as readily as a remote warehouse.

DuckDB uses an explicit `fetchmany` loop rather than iterating, because its result object has no
`__iter__`.

```yaml
  fetch_size: 10000   # rows per batch (default: 10000)
```

Memory scales with `fetch_size x row width`, not row count — lower it for very wide rows, not for big tables.
