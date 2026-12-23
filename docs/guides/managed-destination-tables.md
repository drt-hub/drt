# Managed destination tables

PostgreSQL, MySQL, ClickHouse, SQL Server, and local DuckDB destinations can opt into a pre-load schema check and narrowly managed DDL
([#760](https://github.com/drt-hub/drt/issues/760),
[ADR 0016](../adr/0016-managed-destination-tables.md)). This first release can create a missing
table or append nullable columns. It never drops, renames, or changes the type of a column.

```yaml
destination:
  type: postgres                 # postgres, mysql, clickhouse, sqlserver, or duckdb
  table: public.users_enriched
  upsert_key: [id]
  manage_table: true             # strict boolean; default false
  on_schema_change: fail         # fail | ignore | append_new_columns
```

The first check runs after drt has a destination-facing batch and has applied field mappings,
masking, computed fields, and metadata columns, but before that batch is written. drt remembers
the observed column set for the run. If a later batch introduces a key, drt re-introspects and
applies the same `fail`, `ignore`, or `append_new_columns` policy before writing that batch for
PostgreSQL, MySQL, ClickHouse, SQL Server, and DuckDB.
Existing configs that declare neither key keep the previous path byte-for-byte: no new schema
probe or DDL. Set `on_schema_change` explicitly when you want drift checking on a pre-provisioned
table without granting CREATE permission.

## Behaviour

| Destination state | `fail` | `ignore` (all managed SQL destinations) | `append_new_columns` |
|---|---|---|---|
| Table missing, `manage_table: true` | Create it | Create it | Create it |
| Table missing, `manage_table: false` | Error naming the table | Same | Same |
| Source has a new column | Error naming columns | Warn and load only shared columns | Add nullable columns, then load |
| Destination column absent from source | Allowed when nullable or defaulted; otherwise error | Same | Same |
| Incompatible type, when source metadata is available | Error with migration guidance | Error for shared columns; ignored new columns are not checked | Error with migration guidance |

PostgreSQL, MySQL, and SQL Server creation/appends use declared `sync.columns` types when present,
then source cursor metadata when a source exposes it, then a portable fallback. Declarations are
mapped through `sync.field_mappings` before destination DDL is built. SQL Server uses
`NVARCHAR(MAX)` as its fallback and maps JSON to canonical JSON text without claiming a native
JSON type. ClickHouse uses the same declarations and source metadata, but has no text fallback:
it infers the supported ClickHouse type from Python values and refuses an unmappable or all-null
column.
DuckDB maps declared portable types to `VARCHAR`, `DOUBLE`, `BIGINT`, `BOOLEAN`, `TIMESTAMPTZ`,
`DATE`, or `JSON`; source DuckDB metadata is used before value inference for columns without a
declaration.

| `sync.columns[].type` | PostgreSQL | MySQL | ClickHouse | SQL Server |
|---|---|---|---|---|
| `string` | `TEXT` | `TEXT` | `Nullable(String)` | `NVARCHAR(MAX)` |
| `number` | `NUMERIC` | `DECIMAL(65, 30)` | `Nullable(Float64)` | `DECIMAL(38, 18)` |
| `integer` | `BIGINT` | `BIGINT` | `Nullable(Int64)` | `BIGINT` |
| `boolean` | `BOOLEAN` | `BOOLEAN` | `Nullable(Bool)` | `BIT` |
| `timestamp` | `TIMESTAMPTZ` | `DATETIME(6)` | `Nullable(DateTime64(6))` | `DATETIME2(7)` |
| `date` | `DATE` | `DATE` | `Nullable(Date)` | `DATE` |
| `json` | `JSONB` | `JSON` | `Nullable(String)` | `NVARCHAR(MAX)` |

A MySQL string or fallback `upsert_key` uses `VARCHAR(255)` because MySQL cannot make an
unrestricted `TEXT` column a primary key. SQL Server string, JSON, and fallback keys use
`NVARCHAR(450)` because SQL Server cannot index `NVARCHAR(MAX)`. SQL Server managed tables require
a case-insensitive target database collation; drt probes `N'a' = N'A' COLLATE DATABASE_DEFAULT`
once per run and rejects a case-sensitive database before any managed DDL. Within that supported
boundary, SQL Server matches identifiers case-insensitively and verifies an existing merge table's exact, unfiltered PRIMARY KEY or UNIQUE
index. A newly created table gets a primary key from
`upsert_key`, so PostgreSQL `ON CONFLICT` and MySQL `ON DUPLICATE KEY` remain usable. For an
existing MySQL table, drt verifies before writing that one PRIMARY or UNIQUE index covers exactly
the configured `upsert_key` columns. PostgreSQL continues to rely on `ON CONFLICT` to report a
missing matching constraint; drt does not add or change constraints on an existing table.

Type compatibility is deliberately a coarse family check. It compares text, integer, number,
boolean, timestamp, date, JSON, binary, and array families; it does **not** compare integer width,
character length, decimal precision/scale, or timestamp timezone semantics. Pre-provision narrower
types carefully: the database remains responsible for rejecting overflow, rounding, truncation, or
timezone-loss cases that pass the family check. SQL Server additionally allows standard conversion
targets such as `uniqueidentifier`, `money`, and `smallmoney` when the source family is convertible;
the write remains authoritative and only known unsafe pairs are rejected during reconciliation.

If two runs create the same missing SQL Server table at the same moment, one of them can fail
before writing any rows; run it again.

When SQL Server generates a primary key from `upsert_key`, drt sums the declared key widths before
emitting `CREATE TABLE`. A generated clustered key over 900 bytes is rejected in both preview and
execution with guidance to pre-create the table. `NVARCHAR(450)` already consumes the full
900-byte allowance; drt does not create a nonclustered alternative and does not rely on SQL
Server's variable-length-key warning.

`append_new_columns` always adds nullable columns. PostgreSQL, MySQL, ClickHouse, SQL Server, and DuckDB `ignore`
removes unshared columns from every batch in the run, emits a warning, and does not type-check
those ignored columns; SQL Server still type-checks the shared ones. A non-null destination column with no default must still be
present in the source under every policy.

ClickHouse is conservative about values when it must infer a DDL type without a declaration or
source metadata: Python `str`, `int`, `float`, `bool`, `date`, `datetime`, and JSON objects/lists
map to `String`, `Int64`/`UInt64`/`Int128` as required by the observed integer range, `Float64`,
`Bool`, `Date`, `DateTime64(6)`, and `String` respectively. Declared `UInt8`/`UInt16`/`UInt32`/
`UInt64` (and wider ClickHouse UInt types) retain their width and are range-checked before DDL.
`Decimal` batches become a `Decimal(P,S)` type derived from the largest integer and fractional
parts, capped at ClickHouse `Decimal128` precision 38; values outside that range become encoded
as `String`. Mixed or unsupported values, and an all-null column, are refused with a message
telling the operator to declare `sync.columns[].type` or cast the model output. For an existing
`String` column, dict/list values require a declared `sync.columns[].type: json`; without that
declaration drt refuses the batch instead of guessing and potentially writing the wrong encoding.
Existing columns are checked by family before any ALTER or INSERT, and drt never retypes them.
A managed ClickHouse table with an `upsert_key` uses `ReplacingMergeTree ORDER BY` that key;
`destination.version_column` optionally supplies a monotonic UInt/Int/DateTime version to
`ReplacingMergeTree(version_column)`. Without it, replacement is merge-time and nondeterministic;
drt emits that fact in the create-time log and plan. Every key and version value must be present
and non-null before CREATE or ALTER. Without an upsert key it uses `MergeTree ORDER BY tuple()`.
ReplacingMergeTree settles duplicates only during merges, so reads that require one row per key
should use `FINAL` or `argMax`.

Managed ClickHouse tables with an `upsert_key` use full-row ReplacingMergeTree replacement, not
partial updates. Every source record must therefore include every destination column, including
nullable or defaulted columns; otherwise an omitted value can replace a destination-only value
with its default during a merge. Sparse records fail before INSERT. Use a complete model output or
migrate to a write path with explicit partial-update semantics.

### DuckDB-specific inference and transaction boundary

DuckDB managed DDL uses the actual values from every row in the first destination batch, not just
the first row. `bool`, bounded integers, `DOUBLE`, exact `DECIMAL(precision, scale)`, temporal
values, UUID, `BLOB`, `VARCHAR`, and JSON values map through the DuckDB type-fidelity contract in
`drt/destinations/duckdb_types.py`. Mixed scalar families, unsupported values, integer overflow,
lossy decimal shapes, and all-NULL columns fail with an actionable error; drt never silently
widen or round a managed value. DuckDB identifiers are quoted component-by-component and
resolved case-insensitively, including schema-qualified tables. A created merge table gets a
primary key over `upsert_key`; an existing merge table must already have an exactly matching
PRIMARY KEY or UNIQUE constraint.

For DuckDB, all CREATE/ALTER statements for one preparation are one committed DDL transaction.
The row load is a separate transaction, so a load failure can leave the fully prepared schema in
place, but the run remains failed and cannot be reported as a successful delivery. A DDL failure
rolls back the complete DDL transaction and the table is not reported as created.

DuckDB destination names are limited to `table` or `schema.table`; `catalog.schema.table` is not
supported. A missing DuckDB database file is a precondition failure for load, dry-run, and plan;
none of those paths creates the file.

## Dry runs and plans

`drt run --dry-run` prints each `DDL would run` statement and includes `ddl` in JSON output; it does
not execute DDL. `drt plan` includes the same safely quoted statements in its terminal, Markdown,
and sealed JSON output. Apply refuses if recomputing the plan produces different DDL. A missing
table without `manage_table: true` is an unavailable plan result, not an unhandled planner error.

Executed statements are recorded as the omit-when-absent `ddl` field in run history, including
warehouse-backed `_drt_history` stores when their optional column can be added. MCP `drt_plan`,
`drt_run_sync`, and `drt_apply` responses expose the same `ddl` list. A DLQ retry that executes DDL
also returns and prints it and writes a history entry for that schema change.

`drt docs generate` publishes explicitly authored `manage_table` and
`on_schema_change` values in manifest schema v7 and on the destination and sync
pages. Unset Pydantic defaults are omitted, so the catalog distinguishes an
operator declaration from default behavior.

Exact replay stores rows, not connector cursor metadata. DDL typed only by optional source metadata
therefore cannot be reproduced and exact apply fails clearly. Declare the columns in `sync.columns`
when a managed-table plan must support `--include-values`; config-declared portable types are fully
reproducible.

## Privileges

- Table creation requires `CREATE` on the target schema/database.
- Appending columns requires `ALTER` on the target table.
- The pre-load check requires access to `information_schema.columns` (or SQL Server's `sys`
  catalog); MySQL upserts also read `information_schema.statistics`, and SQL Server merges read
  primary/unique index metadata from `sys.indexes`.

These bullets apply to the server-backed SQL destinations. DuckDB local files
have no roles or grants: read, write, `CREATE`, and `ALTER` are controlled by
the operating system's permissions on the `.duckdb` file and its containing
directory. DuckDB checks its own catalog table functions — `duckdb_tables()`,
`duckdb_columns()`, and `duckdb_constraints()` — scoped to
`database_name = current_database()`; it does not use `information_schema` or
SQL grants.

Grant only the operation selected by the config. A role without DDL privileges can keep using a
pre-provisioned table with neither key, or enable drift checking with `manage_table: false` and
  `on_schema_change: fail` / `ignore` for PostgreSQL, MySQL, ClickHouse, and SQL Server, while retaining only metadata-read and data-write grants. DDL
permission failures stop before the affected batch is written and name the missing `CREATE` or
`ALTER` privilege. Other DDL failures retain the database error after best-effort credential
redaction.

## Non-goals and transaction boundary

- Snowflake, BigQuery, Databricks, and non-SQL destinations reject these keys instead of silently
  ignoring them.
- Column drops, renames, type migrations, and constraint/index management on existing tables are
  not performed.
- DDL is not atomic with the load. drt executes compatible ClickHouse DDL before writing rows; a
  later load failure leaves the created table or appended nullable columns in place. SQL Server
  runs all reconciliation `CREATE`/`ALTER` statements for one batch in one explicit transaction,
  commits once before the write, and rolls the whole reconciliation back on failure. ClickHouse
  `CREATE TABLE shadow AS live` preserves the managed engine during replace swaps. DuckDB's DDL
  transaction is atomic across its own CREATE/ALTER statements, but deliberately separate from
  the load transaction for the same committed-schema/failed-load boundary.
