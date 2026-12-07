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

`sync.mode: replace` uses a transactional SQL Server delete on the first
destination batch, followed by inserts across all batches. Mirror mode is not
supported in this release because bounded finalization staging has not been
implemented; it fails before the first write. `replace_strategy: swap`, custom
destination hooks, and windowed backfill are also not supported in this first
release. Managed tables are opt-in with `manage_table: true`; drt only creates
missing tables and nullable new columns, and never alters existing constraints,
types, generated columns, or identity behavior.

The connector reserves a conservative 2,000 bound-value budget. Complex Python
dict/list values are encoded as canonical JSON text (`nvarchar(max)` for managed
tables); SQL Server has no native JSON type claim here.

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
