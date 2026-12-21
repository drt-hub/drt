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
  `drt-core[duckdb]`; without it, a diff or plan reports the read-back as
  unavailable rather than guessing a timezone.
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

## Type-fidelity contract

This table is the local-file destination contract. Every mapping below is
covered by a real DuckDB integration test; it does not describe a conversion
that is merely plausible from the DuckDB documentation. The target table is
pre-created, so DuckDB's declared column type is authoritative.

| Python/source value | DuckDB target column | Read-back value used by the destination | Diff/plan status |
|---|---|---|---|
| `None` | Any nullable target type | `None` | Exact for otherwise-supported types |
| `bool` | `BOOLEAN` | `bool` | Exact |
| `int` | Signed/unsigned integer types, including `HUGEINT` | `int` | Exact when the value is in the declared range |
| `Decimal` | `DECIMAL(p,s)` / `NUMERIC(p,s)` | `Decimal` at the declared scale | Exact if the numeric value fits `p,s` after trailing zeroes are normalized; zeroes beyond `s` are accepted, but non-zero digits that need rounding are row errors |
| `float` | `DOUBLE` | `float` | Exact, including `NaN`, `+inf`, and `-inf`; `NaN` compares equal to `NaN` for diff purposes |
| `float` | `REAL` / `FLOAT` | Python `float` after DuckDB float32 conversion | Writes are supported and intentionally round to float32 because the operator chose a 32-bit target; exact diff/plan is unavailable when that round-trip changes the source value |
| naive `datetime.datetime` | `TIMESTAMP` | naive `datetime.datetime` | Exact |
| timezone-aware `datetime.datetime` | `TIMESTAMP` or `DATE` | — | Row error: drt never drops the timezone into a target without timezone support |
| timezone-aware `datetime.datetime` | `TIMESTAMPTZ` / `TIMESTAMP WITH TIME ZONE` | aware `datetime.datetime` in the connection session timezone | Compared as UTC instants, independent of session timezone; requires `pytz` for the DuckDB Python read-back adapter |
| naive `datetime.datetime` | `TIMESTAMPTZ` / `TIMESTAMP WITH TIME ZONE` | — | Row error: drt rejects it rather than interpreting it in a session timezone |
| `datetime.date` | `DATE` | `datetime.date` | Exact |
| naive `datetime.time` | `TIME` | `datetime.time` | Exact |
| `uuid.UUID` | `UUID` | `uuid.UUID` | Exact |
| `bytes` | `BLOB` | `bytes` | Exact |
| `str` | `VARCHAR` / `TEXT` / `CHAR` | `str` | Exact, including Unicode, NUL bytes, and long values; `VARCHAR` remains unavailable as an `upsert_key` because collation/key equality is not part of this contract |
| `dict`, `list`, `bool`, `int`, `float`, `Decimal`, or an already-serialized `str` | `JSON` | JSON text (`str`) | Write-supported; Decimal values remain JSON numbers with exact decimal digits; unavailable for diff/plan because source Python shape and DuckDB JSON text are not the same exact representation |
| `list` | DuckDB `LIST` / `ARRAY` | Python `list` | Write-supported when the declared element type accepts the values; nested Decimal values are rejected before writing; unavailable for diff/plan |
| `dict` | DuckDB `STRUCT` or `MAP` | Python `dict` | Write-supported when the declared fields/key/value types accept the values; nested Decimal values are rejected before writing; unavailable for diff/plan |

The writer only custom-serializes `JSON`: Python JSON-shaped values are encoded
as JSON text, and every Decimal at any nesting depth is rendered as a JSON
number without converting through binary float. Non-finite Decimals are row
errors. For DECIMAL/NUMERIC columns, drt reads the declared precision and scale
from DuckDB's catalog before writing: a Decimal with too many fractional digits
or too many integer digits is a row error, so DuckDB never gets a chance to
silently round it. Trailing zeroes are removed for this check, so values such
as `Decimal("0.000")` fit `DECIMAL(10,2)` and are bound as `0.00`; only
non-zero digits that would be lost are rejected. A Decimal with a positive
exponent is normalized to the destination scale before binding. Decimal values nested inside LIST, ARRAY,
STRUCT, or MAP values are rejected as row errors rather than being passed to
DuckDB's coercion path.

`REAL` and `FLOAT` are 32-bit DuckDB types. Writes accept ordinary Python
floats and DuckDB rounds them to float32; that precision loss is intentional
when the target table was declared with a 32-bit type. `DOUBLE` remains the
exact 64-bit floating-point target. Exact diff/plan deliberately stays stricter:
if a REAL/FLOAT round-trip changes the source float, diff and plan report it as
unavailable instead of pretending the values are equal.

Temporal writes are strict about timezone fidelity. An aware `datetime` is
accepted only by `TIMESTAMPTZ` / `TIMESTAMP WITH TIME ZONE`; writing it to
`TIMESTAMP` or `DATE` is a row error rather than a silent timezone drop. A
naive `datetime` is rejected for TIMESTAMPTZ as well, so drt never relies on
the connection's session `TimeZone` to invent an instant.

All other rows use DuckDB's parameter binding directly. That means a write can
still be rejected by DuckDB for a target schema mismatch. `on_error: skip`
isolates these type errors and continues; `on_error: fail` reports the bad row
and rolls back the batch. JSON remains deliberately unavailable to diff and
plan, including when nested Decimals are encoded losslessly, so review output
never claims exact comparison for a JSON value it cannot compare.

Diff and plan are deliberately narrower than writes. `INTERVAL`, JSON, LIST,
STRUCT, MAP, and other unlisted DuckDB logical types return an unavailable
result with a reason naming the column and type. A source value whose Python
type would require DuckDB to coerce it—such as a string into `BOOLEAN`, an
aware datetime into `TIMESTAMP`, a non-exact float into `REAL`, or a DECIMAL
that needs rounding—is also unavailable. No plan/dry-run diff silently casts
source values to make them match.

`upsert_key` read-back accepts exact integer, DECIMAL, BOOLEAN, DATE, TIME,
UUID, BLOB, naive TIMESTAMP, and TIMESTAMPTZ columns. JSON and VARCHAR keys,
and keys whose equality depends on an unverified or unsupported coercion, fail
closed before a keyed read.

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
