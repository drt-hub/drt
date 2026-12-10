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
- Each sync's `model` SQL is executed against this database; reference any table
  or view it contains.
- `drt init --template duckdb_to_rest` scaffolds a runnable DuckDB → REST project.
- `:memory:` only holds data created in the same process, so it's for tests/demos
  rather than persisted pipelines.

## Destination (local file only)

The `duckdb` destination writes to a pre-created local DuckDB table. It supports
append-only `insert`, keyed `merge`, and local-file `sync.mode: replace` using
parameterized writes:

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
destination does not yet implement managed tables, mirror, replace swap/staging,
backfill or hooks, and it does not create the target table. Replace truncates the
target on the first non-empty batch and keeps one transaction open across every
batch, committing only in `finalize_sync()`. A failed batch, source exception, or
reset rolls the replacement back and leaves the original table unchanged. The
first step is a transactional `DELETE`, rather than DuckDB's non-transactional
`TRUNCATE` behavior.
`sync.guards.max_deletes` and `max_delete_pct` are enforced before truncation;
other advanced guard finalization is not supported. `drt test`,
`drt run --dry-run --diff`, and `drt plan` read existing target rows through a
read-only DuckDB connection; these commands never create the database file or
write to it. DuckDB destination planning is available for the supported
insert/merge/replace write shapes when the sync has an `upsert_key`.

JSON-typed columns are compared as serialized text during diff and plan reads.
The comparison uses the same serialization as the writer; formatting-only
differences are therefore reported as changes. JSON-typed columns cannot be
used in `upsert_key`.

Insert and merge writes use explicit transactions per engine batch. Replace
writes use one transaction for the whole sync rather than committing after each
batch. Under `on_error: skip`, row savepoints isolate failing rows; under
`on_error: fail`, any failed batch rolls back the entire replacement and marks
later rows unattempted. Local file lock contention fails fast with an actionable
error and no automatic retry.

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
