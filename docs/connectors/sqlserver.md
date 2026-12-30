# SQL Server

SQL Server is available as both a source and a destination. The destination uses
the existing `pymssql` extra and SQL authentication only; Azure AD, managed
identity, ODBC/DSN, and drt-level TLS flags are not claimed.

## Destination

```yaml
destination:
  type: sqlserver
  host_env: SQLSERVER_HOST
  port: 1433
  database_env: SQLSERVER_DATABASE
  user_env: SQLSERVER_USER
  password_env: SQLSERVER_PASSWORD
  schema: dbo
  table: activation.users
  mode: merge                 # insert | merge
  upsert_key: [user_id]       # required for merge
  manage_table: true          # optional; create/reconcile the table before loading
  on_schema_change: append_new_columns  # fail | ignore | append_new_columns
```

`table` is a one- or two-part database-local name. Unqualified names use
`schema` (default `dbo`); three- and four-part names are rejected. Identifiers
are bracket-quoted and values are parameterized.

`mode: merge` performs a transaction-scoped `UPDATE` with `UPDLOCK, HOLDLOCK`
followed by `INSERT` only when no row was updated. `MERGE` is intentionally not
used. Duplicate or NULL keyed records are rejected before the first write.
The target must already have an unfiltered PRIMARY KEY or UNIQUE constraint
whose key columns are exactly `upsert_key`; drt checks this through SQL Server
metadata before every merge. This constraint check is mandatory even when
`introspect_schema: false` (that setting only disables type/schema inspection),
so merge performs this one key-metadata read before writing.
`mode: insert` is append-only and does not imply idempotency.

### Match and write policies

SQL Server keyed merges support all three `sync.match_policy` values:

```yaml
sync:
  match_policy: update_only  # upsert | update_only | create_only
  write_policy: fill_empty   # overwrite | fill_empty
```

`update_only` updates only an existing key and counts a missing destination row
as `skipped_no_match`; it never inserts. `create_only` inserts only when the
configured key is absent and leaves an existing row untouched. The existence
probe uses SQL Server's ordinary key equality, so case-insensitive collations
and trailing-space rules match the target unique key. A collision on another
unique constraint remains a normal row failure rather than being misclassified
as a policy skip.

Both policies require `destination.mode: merge`; SQL Server rejects them with
append-only `mode: insert`, `sync.mode: replace`, or `sync.mode: mirror` during
configuration validation. SQL Server also rejects `fill_empty` for append-only
destinations because there is no existing value to preserve.

`fill_empty` updates a destination column only when it is NULL. For character
columns, blank and space-only values are empty too. Non-character values such
as numeric zero are preserved. New rows are inserted normally, and
`write_policy_overrides` can select individual non-key columns.

The sync-level `mode: replace` is supported with both `replace_strategy: truncate`
(the default) and `replace_strategy: swap`:

```yaml
sync:
  mode: replace
  replace_strategy: swap      # truncate (default) | swap
```
With `replace_strategy: truncate`, each batch commits separately, so readers can
see an empty or partly loaded table while the sync runs. With `replace_strategy:
swap`, readers continue to see the old complete table until cutover; the staged
replacement is not visible through the target name. With `on_error: skip`, rows
that fail are missing from the replacement until a later run succeeds, and the
run reports them as failed.

A model that returns no rows leaves the table as it is, like `mode: replace` on every
other destination.
### Managed destination tables

`manage_table` and `on_schema_change` follow the shared managed-table contract: a missing table
is created only when `manage_table: true`, and `append_new_columns` adds nullable columns with
`ALTER TABLE ... ADD`. drt never drops, renames, retypes, or changes constraints. SQL Server uses
bracket-quoted, schema-qualified DDL; declared `sync.columns` types take precedence over source
cursor metadata, with a conservative `NVARCHAR(MAX)` fallback. String, JSON, and fallback key
columns are bounded to `NVARCHAR(450)` so a generated PRIMARY KEY remains indexable. Existing
`mode: merge` tables must already have an exact, unfiltered PRIMARY KEY or UNIQUE index covering
`upsert_key`; drt verifies it but never creates or changes it. Identity, computed, rowversion, and
temporal generated columns are treated as destination-generated and cannot be supplied by the
model output. SQL Server identifiers are matched case-insensitively, while key-value duplicate
checks also respect the target column collation.

`drt run --dry-run` and `drt plan` show managed `CREATE TABLE` / `ALTER TABLE` statements without
executing them. SQL Server remains partial plan coverage because mirror and full target diff
support are not implemented.

With `on_error: skip`, SQL Server writes the batch in one transaction first. If
one row fails, the batch is rolled back and replayed row by row, with one
transaction and commit per row. Successful rows are retained, failed rows are
reported with their original batch index, and merge rows replay both the locked
`UPDATE` and conditional `INSERT` together. A commit failure, rollback failure,
or lost connection during replay is delivery-unknown: the load stops, the
connection is reset, and no ordinary skippable row error is recorded. This
replay is required because some SQL Server errors can roll back the whole
transaction even with `XACT_ABORT OFF`, so named-transaction recovery is not
reliable for this destination.

Only these SQL Server error numbers are treated as row-level failures during
replay: `245` (conversion), `8115` (arithmetic overflow), `8152` and `2628`
(string or binary truncation), `515` (NULL in a non-nullable column), `547`
(constraint), and `2601` and `2627` (duplicate keys). The number is read from
`pymssql`'s `exception.args[0]`; the DB-Lib message text is not used as the
classification key. Deadlocks (`1205`), invalid objects or columns (`208`,
`207`), permission failures (`229`, `230`), syntax errors (`102`, `156`), and
unknown SQL Server numbers abort the batch without attributing the same error
to every row. Connection/timeout failures, including `OperationalError`,
`InterfaceError`, `MSSQLDriverException`, `20003`, `20006`, `20047`, and
`08S01`, are delivery-unknown and reset the connection.

`replace_strategy: truncate` issues `TRUNCATE TABLE` once, then inserts each batch
in its own transaction. A later failed or interrupted batch can therefore leave
an empty or partial replacement, matching the documented multi-batch truncate
contract on the other SQL destinations. Use `replace_strategy: swap` when the
original table must remain intact until the complete replacement is ready.

Swap stages into a run-unique `<table>__drt_swap_<suffix>` table. At cutover,
`finalize_sync` atomically renames the live table to the matching
`<table>__drt_old_<suffix>`, renames the shadow to the live name, and drops that
run's old table in the same transaction. No explicit `BEGIN TRANSACTION` is
issued because `pymssql` already owns the open transaction. A failed old-table
drop rolls both renames back, so a failed cutover leaves the original table
available and does not leave an old-name object blocking the next run. The
fixed names `<table>__drt_swap` and `<table>__drt_old` are never touched, and
concurrent runs do not share a shadow.

The target must already exist and be a plain table. Before staging, drt performs
read-only metadata checks. Immediately before cutover, it takes a
schema-modification lock on the target and refuses if SQL Server reports a view,
procedure, function, trigger on another table, or synonym referencing the target
by name. The same fail-closed metadata check refuses anything that `SELECT INTO`
would lose: security
predicates/policies, temporal current/history tables, memory optimization,
change tracking, CDC, replication, partitioning, graph/ledger or
external/FileTable features, masking, column encryption, extended properties,
non-default compression, full-text indexes, constraints, indexes, defaults,
identity, table permissions, triggers, and computed/rowversion/sparse columns. drt also
fingerprints every target column and the relevant table options when the shadow
is created, then compares that fingerprint under the cutover lock. Any schema or
option drift refuses the cutover. The promoted table keeps the live table's
`LOCK_ESCALATION` setting. Use
`replace_strategy: truncate` (or remove the dependency/feature) instead; drt
does not recreate these features and does not touch the live table after a
preflight refusal.

Only one swap per table runs at a time: drt holds an application lock until the
cutover, and a second run fails before writing. Tables on a non-default
filegroup, with non-default table options, or with an individual owner are also
refused.

A login that is not `db_owner` also needs these two grants for `swap`:

```sql
GRANT VIEW DEFINITION TO <user>;
GRANT SELECT ON sys.sql_expression_dependencies TO <user>;
```

Without them SQL Server hides dependencies and security policies, so drt cannot
prove that the table is safe to replace and refuses the swap.

If cutover fails and rollback is confirmed, drt drops only this run's shadow in
a separate transaction. If the cutover commit or rollback delivery is unknown,
it drops nothing and reports the exact target, shadow, and old-table names for
manual inspection.

A run that fails before the cutover drops its own shadow. A shadow (or, after an
unknown cutover outcome, an old table) can still remain if the process is killed
or the DROP fails. Once 3 such tables exist for a target, the next run stops
before creating another. Find them with (after checking that no run is still
active):

```sql
SELECT s.name AS schema_name, t.name AS table_name
FROM sys.tables AS t
JOIN sys.schemas AS s ON s.schema_id = t.schema_id
WHERE s.name = N'dbo'
  AND (t.name LIKE N'users__drt_swap[_]%' OR t.name LIKE N'users__drt_old[_]%');
```

Only drop a listed shadow after confirming its run is no longer using it.
`replace_strategy: truncate` first performs a read-only preflight. It refuses
before issuing any destructive statement, naming the reason, when the target is
referenced by a foreign key, has a security policy, is system-versioned/temporal,
or the executing principal lacks the `ALTER` permission required by
`TRUNCATE TABLE`. If the safety or permission metadata cannot be verified, drt
also refuses; it never falls back silently to `DELETE`.

After the preflight, drt issues `TRUNCATE TABLE` once and inserts each batch in
its own transaction. The resulting failure/interruption contract is explicit:

- A preflight refusal leaves the existing table and its rows unchanged.
- If the first batch fails before its transaction commits, a confirmed rollback
  leaves the existing table unchanged. If transaction delivery is unknown, the
  table may contain either the old rows or a partial replacement and must be
  inspected before replay.
- Once a batch commits, those rows are durable. A later failed or interrupted
  run leaves the committed replacement prefix in the table; it does not restore
  earlier rows. With `on_error: skip`, rows that replay successfully in the
  failed batch may also be committed, while failed rows are omitted. The old
  rows are gone even if every new row fails, and an interruption during this
  row-by-row retry can leave the table empty or partly filled.
- An interruption never triggers a finalize-time repair or a hidden `DELETE`.
  Resume deliberately with another replace run after inspecting the table.

`sync.mode: mirror` uses the destination strategy only. It requires
`destination.upsert_key`, forces the keyed update-then-insert path even when
`destination.mode: insert` is configured, and stages observed keys in a
collision-safe per-run table. Staging inserts are chunked under the
conservative 2,000-bound-value budget; finalization uses a `NOT EXISTS` delete
against that table and drops it on success or refusal. `tracked`, `diff`,
`mirror.scope`, incremental snapshot diff, `fill_empty`, and windowed backfill
are rejected during configuration validation.

Mirror finalization runs only after a complete, failure-free, non-`--limit`
extraction. Empty sources, partial row failures, and interruptions leave the
destination rows untouched. `sync.guards.max_deletes` and
`sync.guards.max_delete_pct` are checked in the same transaction as the
delete, like the PostgreSQL and MySQL mirror implementations.

The mirror `DELETE` is an ordinary SQL Server `DELETE`: foreign keys with
`ON DELETE CASCADE` / `SET NULL` and DELETE triggers on the target still apply,
so it can change other tables. The delete guards count only rows deleted from
the target itself. Check the target's foreign keys and triggers before you
enable mirror.

Do not run two mirror syncs of the same table at once. SQL Server does not take
a per-table mirror lock: two runs can each finish their upserts and then delete
rows observed by the other run. PostgreSQL and MySQL have the same limitation;
the per-run staging table only prevents staging-table name collisions.

If the process is killed, loses power, or otherwise cannot run its cleanup hook,
one staging table can remain. Find orphaned SQL Server mirror tables by name
(after stopping mirror runs for the database):

```sql
SELECT SCHEMA_NAME(schema_id) AS schema_name, name
FROM sys.tables
WHERE CHARINDEX('__drt_mirror_keys_', name) > 0;
```

The tables are named like `<target>__drt_mirror_keys_<uuid>`. Inspect an orphan
before dropping it with `DROP TABLE [schema].[name]`.

The connector reserves a conservative 2,000 bound-value budget. Complex Python
dict/list values are encoded as canonical JSON text; SQL Server has no native
JSON type claim here.

Requires: `pip install drt-core[sqlserver]`.

## Source

> Read from a Microsoft SQL Server database as a drt sync **source** (via
> `pymssql`).

## Profile (`~/.drt/profiles.yml`)

```yaml
mssql_prod:
  type: sqlserver
  host: sql.example.com
  port: 1433
  database: analytics
  user: drt_reader
  password_env: MSSQL_PASSWORD
  schema: dbo
```

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `type` | `"sqlserver"` | — | Required |
| `host` | string | — | Server hostname |
| `port` | int | `1433` | SQL Server default port |
| `database` | string | — | Database name |
| `user` | string | — | Username |
| `password_env` | string \| null | null | Env var holding the password (preferred) |
| `password` | string \| null | null | Inline password (not recommended) |
| `schema` | string | `dbo` | Default schema for unqualified table names |

## Notes

- Requires the extra: `pip install drt-core[sqlserver]` (pulls in `pymssql`).
- Prefer `password_env` over an inline `password`.
- Each sync's `model` SQL runs against the database; qualify tables as
  `schema.table` or rely on the profile's `schema`.

## Retry on transient extract failures ([#766](https://github.com/drt-hub/drt/issues/766))

Opening the connection and running the query are retried automatically (3 attempts,
exponential backoff from 1s, capped at 60s). No configuration — it is always on.

**Retried** (pymssql):

- `OperationalError` — connection refused, the server restarting, or an **Azure SQL failover**
  moving the database between replicas.
- `InterfaceError` — the driver's connection object went bad.

**Not retried:** `ProgrammingError` (bad SQL, missing table), `DataError`, `IntegrityError`,
`NotSupportedError`. pymssql follows PEP 249 exactly, so these are *siblings* of
`OperationalError` under `DatabaseError` — matching the two specific classes rather than the
base is what keeps a SQL typo from being retried three times.

⚠️ **Scope: connection + query execution + fetching the result set only.** A failure *after the
first row has been yielded* is not retried and fails the sync — those rows are already loaded
into the destination and cannot be un-sent. See
[API_REFERENCE](../llm/API_REFERENCE.md#source-side-retry-766) for the full rationale.

## References

- [SQL Server documentation](https://learn.microsoft.com/en-us/sql/)
- [pymssql documentation](https://www.pymssql.org/)

## Streaming extraction ([#765](https://github.com/drt-hub/drt/issues/765))

Rows are read in `fetch_size` batches rather than materialised whole, so peak memory tracks the batch
instead of the result set — roughly a 4× reduction on a 300k-row extract. Measured figures for
every source are collected in [Extraction memory](../research/extraction-memory.md).

```yaml
  fetch_size: 10000   # rows per batch (default: 10000)
```

Memory scales with `fetch_size x row width`, not row count — lower it for very wide rows, not for big tables.
