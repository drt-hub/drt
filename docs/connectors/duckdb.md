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

The `duckdb` destination writes to a local DuckDB table. With the default
`manage_table: false`, the table must already exist. With `manage_table: true`,
drt can create a missing table and apply the selected schema-change policy.
The database file itself must already exist in both cases: drt never creates it, so
a mistyped path fails instead of writing to a new, empty database. To create one:
`python -c "import duckdb; duckdb.connect('app.duckdb').close()"`.

The destination supports append-only `insert`, keyed `merge`, and
staged local-file `replace` and destination-strategy `sync.mode: mirror` using
parameterized, transactional batches. Mirror requires `destination.upsert_key`;
it upserts every observed source row, then deletes destination rows whose key
was not observed. The delete is skipped for an empty, interrupted, limited, or
partially failed run, and runtime delete guards are transactional.

```yaml
destination:
  type: duckdb
  database: ./data/warehouse.duckdb
  table: main.users
  mode: merge                 # insert (default) | merge
  upsert_key: [id]            # required for merge; PRIMARY KEY or UNIQUE
sync:
  match_policy: update_only   # upsert (default) | update_only | create_only
  write_policy: fill_empty    # overwrite (default) | fill_empty
```

For a full replacement, set `sync.mode: replace` with
`sync.replace_strategy: truncate` (the default). drt first writes every batch to a
temporary table. Only after the whole source has been read does one transaction
delete the old rows and insert the new ones, so an error, an interruption or a crash
leaves the old rows in place. The table itself is never dropped or renamed, and keeps
its constraints, defaults, indexes and views.

- An empty source, or a run in which every row was rejected, leaves the old rows.
- With `on_error: skip`, rows that drt rejects before the final step are reported and
  the remaining rows replace the table. Rows that break a table constraint, such as a
  duplicate key, are only found in the final step: the run then fails and the old rows
  stay, also with `on_error: skip`.
- A table with a `PRIMARY KEY` or `UNIQUE` constraint needs the `duckdb` package 1.3 or
  later. A table with a separate `CREATE UNIQUE INDEX` is refused, because DuckDB
  rejects rows that keep their key in that case; use a constraint instead.
- `drt retry` refuses `replace`, because the failed rows are not a full snapshot.
- `state.audit_trail` records nothing for `replace`, because rows reach the target only
  after the last batch. The same applies to `replace_strategy: swap` elsewhere.

For mirror, set the sync mode and keep the same key:

```yaml
sync:
  mode: mirror
destination:
  type: duckdb
  database: ./data/warehouse.duckdb
  table: main.users
  upsert_key: [id]
```

Relative destination paths resolve against the project directory. Empty and
`:memory:` databases are rejected because each load opens a fresh connection.
`md:`, `motherduck:` and `scheme://` database URIs are rejected; MotherDuck
support lands only after the live verification planned in ADR 0026 PR 7. The
destination supports opt-in managed `CREATE TABLE` / nullable `ADD COLUMN`
DDL, staged replace, and destination-strategy mirror, but not tracked/diff mirror
strategies, mirror scope, or backfill. A destination `post_load` hook may contain
exactly one statement, with an optional final semicolon. DuckDB has no server-side
statement timeout, so drt uses the Python connection's `interrupt()` from a
bounded watchdog; timeout, driver failure, and commit uncertainty are never
reported as success. The hook runs on a fresh file connection in one explicit
transaction and rolls back on failure. Hooks are at-least-once: a retry may repeat
a committed side effect, so use idempotent SQL keyed by `run_id` or `sync_run_id`.
DuckDB has no native query-history tags; the universal SQL comment is the only
drt-level attribution. `fill_empty`, or
non-default `match_policy`. `replace_strategy: swap` is refused because the
local implementation never renames the target. `drt test`,
`drt run --dry-run --diff`, and `drt plan` read existing target rows through a
read-only DuckDB connection; these commands never create the database file or
write to it. `destination.table` is either `table` or `schema.table`; three-part
`catalog.schema.table` names are rejected because this local destination has no
catalog support. On keyed `merge`, `sync.match_policy: update_only` updates only
existing keys and `create_only` inserts only new keys; a non-matching row is
skipped and counted as `skipped_no_match`. `sync.write_policy: fill_empty`
updates only NULL or space-only target values (new rows are inserted normally).
Both policies are rejected for append-only `insert`; non-default `match_policy`
is also rejected for `mirror`, while `fill_empty` is applied to mirror's keyed
upsert pass before the delete pass. DuckDB destination planning is available
for the supported insert/merge/mirror write shapes when the sync has an
`upsert_key`.

A preview checks each value against its column type. It does not predict rows that the
load rejects for a duplicate `upsert_key` within a batch or a NULL in a `NOT NULL`
column; the load reports those as failed.

### Managed tables and permissions

DuckDB's local-file destination has no server-side roles, grants, or privilege
catalog. Read, write, and managed-table `CREATE` / `ALTER` access are ordinary
file-system permissions on the `.duckdb` file (and its containing directory).
The process running drt must be able to read and write that path; no SQL grant
setup is required or available.

Managed-table introspection uses DuckDB's catalog table functions directly:
`duckdb_tables()` resolves the target relation, `duckdb_columns()` reads column
types, nullability, and defaults, and `duckdb_constraints()` verifies the
configured merge key matches an existing `PRIMARY KEY` or `UNIQUE` constraint.
Each lookup is restricted with `database_name = current_database()` so an
attached database containing the same schema and table cannot satisfy the
check. drt does not use `information_schema` for DuckDB catalog checks.

## Type-fidelity contract

This table is the local-file destination contract. Every mapping below is
covered by a real DuckDB integration test; it does not describe a conversion
that is merely plausible from the DuckDB documentation. For an existing target
table, DuckDB's declared column type is authoritative. With `manage_table: true`,
drt creates the table from the declared contract or supported value-inference
rules before this type-fidelity check.

| Python/source value | DuckDB target column | Read-back value used by the destination | Diff/plan status |
|---|---|---|---|
| `None` | Any declared target type, including unsupported types | `None` | Exact: no value can be altered |
| `bool` | `BOOLEAN` | `bool` | Exact |
| `int` | Signed/unsigned integer types, including `HUGEINT` / `UHUGEINT` | `int` | Exact only when the value is in the declared range; floats, bools and strings are rejected |
| `int` or `Decimal` | scalar `DECIMAL(p,s)` / `NUMERIC(p,s)` | `Decimal` at the declared scale | Exact if the numeric value fits `p,s` after trailing zeroes are normalized; zeroes beyond `s` are accepted, but non-zero digits that need rounding are row errors; floats, strings and other Python types are row errors |
| `float` or exactly representable `int` | `DOUBLE` | `float` | Exact, including `NaN`, `+inf`, and `-inf`; `NaN` compares equal to `NaN` for diff purposes |
| `float` or exactly representable `int` | `REAL` / `FLOAT` | Python `float` | Exact only when the value is representable by DuckDB float32; non-exact floats and ints are rejected |
| naive `datetime.datetime` | `TIMESTAMP` | naive `datetime.datetime` | Exact |
| timezone-aware `datetime.datetime` | `TIMESTAMP`, `DATE`, or `TIME` | — | Row error: drt never drops the timezone into a target without timezone support |
| timezone-aware `datetime.datetime` | `TIMESTAMPTZ` / `TIMESTAMP WITH TIME ZONE` | aware `datetime.datetime` in the connection session timezone | Compared as UTC instants, independent of session timezone; requires `pytz` for the DuckDB Python read-back adapter |
| naive `datetime.datetime` | `TIMESTAMPTZ` / `TIMESTAMP WITH TIME ZONE` | — | Row error: drt rejects it rather than interpreting it in a session timezone |
| `datetime.date` | `DATE` | `datetime.date` | Exact |
| `datetime.date` | `TIMESTAMP`, `TIMESTAMPTZ`, or `TIME` | — | Row error: dates are accepted only by `DATE` |
| `datetime.datetime` | `DATE` | — | Row error: drt does not allow datetime-to-date truncation |
| naive `datetime.time` | `TIME` | `datetime.time` | Exact |
| `uuid.UUID` | `UUID` | `uuid.UUID` | Exact |
| `bytes` | `BLOB` | `bytes` | Exact |
| `str` | `VARCHAR` / `TEXT` / `CHAR` | `str` | Exact, including Unicode, NUL bytes, and long values; usable as an `upsert_key` only when the target table has DuckDB's default binary collation |
| `str` | `ENUM` | `str` | Exact, including as an `upsert_key`, when the value is one of the labels declared by the target type; other strings are row errors |
| `dict`, `list`, `bool`, `int`, `float`, `Decimal`, or an already-serialized `str` | `JSON` | JSON text (`str`) | Write-supported; Decimal values remain JSON numbers with exact decimal digits; unavailable for diff/plan because source Python shape and DuckDB JSON text are not the same exact representation |
| `list` | DuckDB `LIST` / `ARRAY` containing only `VARCHAR`, `ENUM`, integer, `BOOLEAN`, or `DOUBLE` children | Python `list` | Write-supported when the declared element type accepts the values; unavailable for diff/plan |
| `dict` | DuckDB `STRUCT` or `MAP` containing only `VARCHAR`, `ENUM`, integer, `BOOLEAN`, or `DOUBLE` children | Python `dict` | Write-supported when the declared fields/key/value types accept the values; unavailable for diff/plan |

The writer only custom-serializes `JSON`: Python JSON-shaped values are encoded
as JSON text, and every Decimal at any nesting depth is rendered as a JSON
number without converting through binary float. Non-finite Decimals are row
errors. For DECIMAL/NUMERIC columns, drt reads the declared precision and scale
from DuckDB's catalog before writing: a Decimal with too many fractional digits
or too many integer digits is a row error, so DuckDB never gets a chance to
silently round it. Trailing zeroes are removed for this check, so values such
as `Decimal("0.000")` fit `DECIMAL(10,2)` and are bound as `0.00`; only
non-zero digits that would be lost are rejected. A Decimal with a positive
exponent is normalized to the destination scale before binding. DECIMAL and
NUMERIC accept only Python `int` and `Decimal` values (plus `None` for nullable
columns). A string such as `"12.34"` is a row-level error rather than an
implicit cast; cast it in the model SQL before it reaches the destination.

DECIMAL, NUMERIC, FLOAT, REAL, and temporal types are supported only as scalar
columns. A nested LIST, ARRAY, STRUCT, or MAP whose declared type
contains any of those types—or another type not listed as a supported nested
leaf—is rejected as a row error with `nested DECIMAL/temporal values are not
supported yet`. For supported nested types, drt walks every leaf through the
same compatibility check used by scalar columns. Nested containers made only
from strings, integers, booleans, and DOUBLE remain write-supported. A top-level
`NULL` is accepted for every declared type, including these unsupported nested
types, because no value can be altered.
Nested detection follows DuckDB's structured relation type metadata, so STRUCT
field names such as `date`, `timestamp`, and `decimal` do not by themselves
make an otherwise-supported nested type unsupported.

`REAL` and `FLOAT` are 32-bit DuckDB types. A Python float or int is accepted
only when its float32 representation is exactly equal to the source value;
otherwise drt rejects it before DuckDB can round it. `DOUBLE` accepts Python
floats and ints only when the integer is exactly representable as a 64-bit
float.

Temporal writes are strict about both type and timezone fidelity. A
timezone-aware `datetime` is accepted only by `TIMESTAMPTZ` / `TIMESTAMP WITH
TIME ZONE`; a naive `datetime` is accepted only by `TIMESTAMP`. A `date` is
accepted only by `DATE`, and a `datetime` is not truncated into `DATE`. A
timezone-aware `datetime` is also rejected for `TIME`. These rules prevent
session-dependent interpretation and silent truncation. Strings are not parsed
or implicitly cast for any DATE/TIME/TIMESTAMP/TIMESTAMPTZ column; they are
row-level errors with a direction to cast in the model SQL.

All other rows use DuckDB's parameter binding directly. That means a write can
still be rejected by DuckDB for a target schema mismatch. `on_error: skip`
isolates these type errors and continues; `on_error: fail` reports the bad row
and rolls back the batch. JSON remains deliberately unavailable to diff and
plan, including when nested Decimals are encoded losslessly, so review output
never claims exact comparison for a JSON value it cannot compare.

Diff and plan are deliberately narrower than writes. `INTERVAL`, JSON, LIST,
STRUCT, MAP, UNION, ARRAY, and other unlisted DuckDB logical types return an
unavailable result with a reason naming the column and type. Nested containers
that contain DECIMAL, FLOAT/REAL, or a temporal type use the same unavailable
contract as the write path and report `nested DECIMAL/temporal values are not
supported yet`. A source value whose Python
type would require DuckDB to coerce it—such as a string into `BOOLEAN`, an
aware datetime into `TIMESTAMP`, a non-exact float into `REAL`, or a DECIMAL
that needs rounding—is also unavailable. No plan/dry-run diff silently casts
source values to make them match. `NULL` is the exception: it is accepted for
any declared type, including unsupported types, and all-`NULL` source columns
may still be compared because no value can be altered.

`upsert_key` read-back accepts exact integer, DECIMAL, BOOLEAN, DATE, TIME,
UUID, BLOB, ENUM, naive TIMESTAMP, and TIMESTAMPTZ columns. VARCHAR keys are accepted
only when the target table has no explicit collation and the read connection's
default collation is DuckDB's binary default. A table with any explicit
`COLLATE` clause is conservatively unavailable because DuckDB's catalog does not
expose the per-column collation needed to prove key equality. JSON and keys
whose equality depends on an unverified or unsupported coercion fail closed
before a keyed read.

For the exact diff contract, DECIMAL values are normalized to the target scale
before comparison, so `Decimal("1.2")`, `Decimal("1.20")`, and the stored
`DECIMAL(10,2)` value compare equal. Non-zero digits that would be rounded, an
overflow in the declared precision, or a Python type that DuckDB would coerce
make the result unavailable; drt never reports an unchanged row from such an
ambiguous comparison. TIMESTAMPTZ values are normalized to UTC instants, so
different aware timezones compare equal when they identify the same instant;
NULL remains equal only to NULL. Under the binary VARCHAR contract, Python
string equality is used, so case, accents, trailing spaces, NUL bytes, and
Unicode normalization differences are distinct unless the strings are exactly
equal. Non-binary collations remain unavailable.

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
