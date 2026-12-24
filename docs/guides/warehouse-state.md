# Warehouse-backed state, history, and DLQ (Postgres, Snowflake, Databricks, BigQuery)

[Remote state on GCS or S3](remote-state.md) makes run state, execution history, and the dead
letter queue (DLQ) durable and shareable across a team — but the data stays opaque JSON/JSONL
objects, not something you can query. `state.backend: warehouse` is a second, separate tier:
it writes the same three things into tables in an existing warehouse connection instead, so
`drt`'s own operational data becomes SQL-queryable alongside the data the project already syncs.

This is [ADR 0005](../adr/0005-state-location-and-write-grants.md)'s step 4 — the
observability half of the state-location split, distinct from GCS/S3's durability half (step 2).
Postgres ([#920](https://github.com/drt-hub/drt/issues/920)), Snowflake
([#1106](https://github.com/drt-hub/drt/issues/1106)), and Databricks
([#1108](https://github.com/drt-hub/drt/issues/1108)), and BigQuery
([#1107](https://github.com/drt-hub/drt/issues/1107)) connections are supported today.
`state.idempotency`/
`state.audit_trail.enabled` remain Postgres-only ([#1099](https://github.com/drt-hub/drt/issues/1099)/
[#1100](https://github.com/drt-hub/drt/issues/1100)) — enabling either on a Snowflake,
Databricks, or BigQuery `connection_profile` fails loudly at startup rather than silently doing
nothing.

## Quick start

```yaml
# drt_project.yml
state:
  backend: warehouse
  connection_profile: pg_analytics   # names an entry in profiles.yml
```

```yaml
# ~/.drt/profiles.yml
pg_analytics:
  type: postgres
  host: localhost
  dbname: analytics
  user: analyst
  password_env: PG_PASSWORD
  managed_schema: _drt   # default shown — see below
```

`connection_profile` names an **existing** profile — this backend does not take its own
connection fields (no `host`/`user`/`password` under `state:`) the way `gcs`/`s3` take their own
`bucket`. It reuses whatever connection that profile already resolves to, whether or not that
same profile is also used as a sync's source.

Install the matching extra before running drt — a base `drt-core` install does not pull in the
warehouse drivers:

```bash
pip install 'drt-core[postgres]'   # or [snowflake], [databricks], [bigquery]
```

## Configuration reference

| Field | Default | Required | Meaning |
|---|---|---|---|
| `backend` | `local` | no | Set to `warehouse` to enable this tier. |
| `connection_profile` | `null` | yes, for `warehouse` | Name of a `profiles.yml` entry. Rejected under every other backend. |

The managed schema name is **not** a `state:` field — it lives on the connection profile itself
(`managed_schema`, default `_drt` on every dialect — `PostgresProfile.managed_schema`,
`SnowflakeProfile.managed_schema` inside `database`, `DatabricksProfile.managed_schema` inside
`catalog`, `BigQueryProfile.managed_schema` inside `project`; see
[the Postgres connector guide](../connectors/postgres.md#as-a-source--drts-own-managed-bookkeeping-schema-960)),
not a second, independent `state.schema` knob. Two projects that intentionally share one
connection should give each project's profile a distinct `managed_schema` — the same
isolation convention `gcs`/`s3` already use via a distinct `prefix` (see
[Concurrency and known limitations](#concurrency-and-known-limitations) below).

## Tables

Three tables, created under `managed_schema`, one per persistence surface:

| Table | Shape | Backs |
|---|---|---|
| `_drt_runs` | One row per sync, upserted | `StateStore` — `drt status`, `--full-refresh`, incremental cursors |
| `_drt_history` | One row per run, append-only | `HistoryStore` — `drt status --history`, the docs manifest's `runs` data |
| `_drt_dlq` | One row per dead-letter entry | `DlqBackend` — `drt retry` |

These are drt-managed tables — do not write to them directly except for read-only observability
queries. Their exact columns are not a stable public API.

### Optional history columns (`guards`, `plan_id`, `approved_by`, `exact`, `ddl`)

`_drt_history` can carry **optional, additive columns** for fields that were added to
`HistoryEntry` after your table was created. The first is `guards` (a `TEXT`/`STRING` column holding
JSON): a forced run-time change-guard override, recorded as `{"tripped": [...], "forced": true}`. It
is also kept in `target/drt/run_results.json` and in local or GCS/S3 object-store history. `plan_id` and
`approved_by` (same column type) record which reviewed plan a `drt apply` run applied and who approved it;
`exact` is JSON text (`true`) when that apply replayed an encrypted payload. They stay empty for an
ordinary `drt run`. `ddl` is JSON text containing the managed-destination-table statements that the
run executed; it is absent when the run executed no DDL.

How an existing table is handled — it is *your* table, and the role drt connects with may not be
allowed to alter it:

- **Column present:** it is written and read.
- **Column absent:** the first *append* tries `ALTER TABLE ... ADD COLUMN guards` once (Postgres,
  Snowflake and BigQuery use `IF NOT EXISTS`; Delta uses `ADD COLUMNS`). A read never alters a table;
  rows written before the column existed read back as no overrides.
- **Cannot be added** (no `ALTER` privilege): drt logs one warning and carries on without the column.
  History is best-effort, so this never fails a sync or `drt status --history`. To record it anyway,
  add a `TEXT` (`STRING` on Databricks and BigQuery) column named `guards`, `plan_id`, `approved_by`
  `exact` or `ddl` yourself.
- Pre-provisioned tables (the escape hatch below) need no change: the columns in the `CREATE TABLE`
  examples still work as they are, and these columns are simply optional extras.

## Escape hatch and reversibility

Same discipline as the managed-table primitive underneath this backend
([#960](https://github.com/drt-hub/drt/issues/960)): an admin can pre-create the schema and all
three tables, grant the sync role/principal no `CREATE` privilege at all, and every write still
succeeds — drt probes for existence before issuing any `CREATE` statement, live-verified on every
shipped dialect with a role/principal that has `CREATE` fully revoked. The DDL is dialect-specific
(column types, identifier syntax, and the grant vocabulary itself all differ) — pick the block
below matching your `connection_profile`'s `type`.

### Postgres

```sql
CREATE SCHEMA _drt;
CREATE TABLE _drt._drt_runs (
    sync_name TEXT PRIMARY KEY,
    last_run_at TEXT NOT NULL,
    records_synced BIGINT NOT NULL,
    status TEXT NOT NULL,
    error TEXT,
    last_cursor_value TEXT
);
CREATE TABLE _drt._drt_history (
    sync_name TEXT NOT NULL,
    started_at TEXT NOT NULL,
    completed_at TEXT NOT NULL,
    duration_seconds DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL,
    records_synced BIGINT NOT NULL,
    records_failed BIGINT NOT NULL,
    errors JSONB NOT NULL DEFAULT '[]',
    cursor_value_used TEXT,
    dry_run BOOLEAN NOT NULL DEFAULT FALSE,
    run_id TEXT,
    sync_run_id TEXT
);
CREATE TABLE _drt._drt_dlq (
    id TEXT PRIMARY KEY,
    sync_name TEXT NOT NULL,
    record JSONB NOT NULL,
    error_message TEXT NOT NULL,
    http_status INTEGER,
    ts TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    sync_run_id TEXT
);
GRANT USAGE ON SCHEMA _drt TO retl_user;
GRANT SELECT, INSERT, UPDATE, DELETE ON _drt._drt_runs, _drt._drt_history, _drt._drt_dlq
  TO retl_user;
```

Note there is deliberately no `BIGSERIAL`/identity column anywhere in this schema: an implicit
sequence needs its own `GRANT USAGE` that the plain table grants above don't cover, which the
live escape-hatch test caught as a real failure (`permission denied for sequence`) before this
shape was settled on. `_drt_history` needs no id column at all; `_drt_dlq` orders by
`(ts, id)` instead of a sequence.

### Snowflake

Unquoted identifiers fold to uppercase — the DDL below and drt's own probes agree on this without
needing to match case. `managed_schema` lives inside `database` (see [Configuration
reference](#configuration-reference) above), so substitute your own database name for `DRT_DB`.

```sql
CREATE SCHEMA DRT_DB._drt;
CREATE TABLE DRT_DB._drt._drt_runs (
    sync_name TEXT PRIMARY KEY,
    last_run_at TEXT NOT NULL,
    records_synced BIGINT NOT NULL,
    status TEXT NOT NULL,
    error TEXT,
    last_cursor_value TEXT
);
CREATE TABLE DRT_DB._drt._drt_history (
    sync_name TEXT NOT NULL,
    started_at TEXT NOT NULL,
    completed_at TEXT NOT NULL,
    duration_seconds DOUBLE NOT NULL,
    status TEXT NOT NULL,
    records_synced BIGINT NOT NULL,
    records_failed BIGINT NOT NULL,
    errors VARIANT NOT NULL DEFAULT PARSE_JSON('[]'),
    cursor_value_used TEXT,
    dry_run BOOLEAN NOT NULL DEFAULT FALSE,
    run_id TEXT,
    sync_run_id TEXT
);
CREATE TABLE DRT_DB._drt._drt_dlq (
    id TEXT PRIMARY KEY,
    sync_name TEXT NOT NULL,
    record VARIANT NOT NULL,
    error_message TEXT NOT NULL,
    http_status INTEGER,
    ts TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    sync_run_id TEXT
);
GRANT USAGE ON DATABASE DRT_DB TO ROLE retl_role;
GRANT USAGE ON SCHEMA DRT_DB._drt TO ROLE retl_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA DRT_DB._drt TO ROLE retl_role;
```

Unlike Postgres, Snowflake's `GRANT` does not accept a comma-separated list of table names — it takes exactly one `ON TABLE <name>` or the whole-schema form above. `_drt` holding only these three drt-managed tables is what makes the whole-schema grant equivalent to naming them individually.

`errors`/`record` are `VARIANT`, not a JSON-typed text column — Snowflake's write path
(`PARSE_JSON(...)`) and read path both expect this type; a plain `TEXT` column here breaks the
warehouse-state write, not just narrows a type.

### Databricks

Unquoted identifiers are case-preserving (not case-folding) on Unity Catalog, unlike Snowflake —
the DDL below just needs to match the literal casing configured in `managed_schema`.
`managed_schema` lives inside `catalog`; substitute your own catalog for `drt_catalog`. Databricks
has no single combined DML grant covering `INSERT`/`UPDATE`/`DELETE` — `MODIFY` is Unity Catalog's
equivalent.

```sql
CREATE SCHEMA drt_catalog._drt;
CREATE TABLE drt_catalog._drt._drt_runs (
    sync_name STRING,
    last_run_at STRING NOT NULL,
    records_synced BIGINT NOT NULL,
    status STRING NOT NULL,
    error STRING,
    last_cursor_value STRING
) USING DELTA;
CREATE TABLE drt_catalog._drt._drt_history (
    sync_name STRING NOT NULL,
    started_at STRING NOT NULL,
    completed_at STRING NOT NULL,
    duration_seconds DOUBLE NOT NULL,
    status STRING NOT NULL,
    records_synced BIGINT NOT NULL,
    records_failed BIGINT NOT NULL,
    errors VARIANT NOT NULL,
    cursor_value_used STRING,
    dry_run BOOLEAN NOT NULL,
    run_id STRING,
    sync_run_id STRING
) USING DELTA;
CREATE TABLE drt_catalog._drt._drt_dlq (
    id STRING,
    sync_name STRING NOT NULL,
    record VARIANT NOT NULL,
    error_message STRING NOT NULL,
    http_status INT,
    ts STRING NOT NULL,
    attempts INT NOT NULL,
    sync_run_id STRING
) USING DELTA;
GRANT USE CATALOG ON CATALOG drt_catalog TO `retl_principal`;
GRANT USE SCHEMA ON SCHEMA drt_catalog._drt TO `retl_principal`;
GRANT SELECT, MODIFY ON SCHEMA drt_catalog._drt TO `retl_principal`;
```

No `PRIMARY KEY` on `sync_name`/`id` — Delta Lake does not enforce primary-key constraints (an
informational-only declaration at best, on runtimes that even accept the syntax), so `replace()`/
`save_sync()`/`append()`'s own probe-before-write logic is what actually prevents duplicate rows,
not the schema. `errors`/`record` are `VARIANT`, matching Snowflake's shape above, for the same
reason (drt's write path emits it, a plain `STRING` column breaks the write rather than just
narrowing a type).

### BigQuery

`managed_schema` is a BigQuery dataset inside the profile's `project`. Identifiers are validated
and backtick-quoted by drt; every state/history/DLQ value is sent as a named query parameter.
`errors` and `record` are intentionally plain `STRING` columns containing JSON text.

```sql
CREATE SCHEMA `drt-project._drt` OPTIONS(location = 'US');
CREATE TABLE `drt-project._drt._drt_runs` (
    sync_name STRING NOT NULL,
    last_run_at STRING NOT NULL,
    records_synced INT64 NOT NULL,
    status STRING NOT NULL,
    error STRING,
    last_cursor_value STRING
);
CREATE TABLE `drt-project._drt._drt_history` (
    sync_name STRING NOT NULL,
    started_at STRING NOT NULL,
    completed_at STRING NOT NULL,
    duration_seconds FLOAT64 NOT NULL,
    status STRING NOT NULL,
    records_synced INT64 NOT NULL,
    records_failed INT64 NOT NULL,
    errors STRING NOT NULL,
    cursor_value_used STRING,
    dry_run BOOL NOT NULL,
    run_id STRING,
    sync_run_id STRING
);
CREATE TABLE `drt-project._drt._drt_dlq` (
    id STRING NOT NULL,
    sync_name STRING NOT NULL,
    record STRING NOT NULL,
    error_message STRING NOT NULL,
    http_status INT64,
    ts STRING NOT NULL,
    attempts INT64 NOT NULL,
    sync_run_id STRING
);
```

For automatic first-use bootstrap, the principal needs project-level permissions to create query
jobs and datasets; a dataset creator owns datasets it creates. For the least-privilege escape
hatch, an admin can pre-create the dataset and three tables above, grant the runtime principal
`roles/bigquery.dataEditor` on that dataset plus `roles/bigquery.jobUser` on the project, and omit
dataset-create permission entirely. Adjust the DDL location to the profile's `location`.

Reversible by design ([ADR 0005](../adr/0005-state-location-and-write-grants.md#decision)
Decision 4): switch `state.backend` back to `local`/`gcs`/`s3` — the three tables are simply no
longer read or written, and `DROP TABLE`/`DROP SCHEMA` when convenient (or leave them, harmlessly
idle) is entirely operator-driven. No code path deletes them automatically.

**One case needs care before switching.** `state.backend` and `sync.watermark.storage` are
independent scopes (see [Project state and sync watermarks are
independent](remote-state.md#project-state-and-sync-watermarks-are-independent)) — except for an
incremental sync that leaves `sync.watermark.storage` unset. That sync falls back to reading its
cursor from the project's own `StateStore` (`_drt_runs` here), so switching `state.backend` away
from `warehouse` mid-flight points that fallback at a *different*, empty store: the next run has
no stored cursor and will either replay from the beginning or, with `watermark.default_value`
set, resume from that default rather than where the warehouse-backed run actually left off.
Syncs with an explicit `sync.watermark.storage` are unaffected. Reseed the new store's cursor
(`drt run --cursor-value <value>` once) or copy `_drt_runs`' `last_cursor_value` for the affected
syncs before switching.

## Concurrency and known limitations

Every write is atomic per statement, though the mechanism differs by dialect. On Postgres, a
single `INSERT ... ON CONFLICT DO UPDATE` or a plain `DELETE` is atomic via Postgres's own row
lock, and `DlqBackend.replace()` wraps its delete-and-replace in one transaction. Snowflake has no
`ON CONFLICT`, so writes use `MERGE` instead, and `replace()` wraps its `DELETE`-then-`INSERT` in
an explicit transaction (`conn.autocommit(False)`) since this connector otherwise autocommits each
statement individually. Databricks/Delta Lake has **no multi-statement transactions at all** — a
stronger constraint than Snowflake's autocommit default, and one with no scratch-table workaround
either (an operator may pre-provision the three tables and grant only DML, the same escape hatch
Postgres/Snowflake preserve). `replace()` instead deletes ids absent from the new set by explicit
id and upserts the rest via a `MERGE` sourced from a `VALUES` table constructor, chunked to a
parameter budget — a single chunk is one atomic Delta commit, but a `replace()` spanning more than
one chunk is not atomic as a whole. What's still guaranteed: a crash mid-`replace()` never leaves
the queue empty or destroys entries outside the chunk that failed. BigQuery also has no
multi-statement transaction across query jobs. Its `replace()` uses chunked `MERGE ... USING
UNNEST(@rows)` statements and only then explicitly deletes stale IDs, so it has the same
upsert-before-delete safety property. Its DLQ `append()` uses the same struct-array `MERGE`, with
chunks bounded by both row count and encoded parameter size; DLQ rows match on the per-queue
`(sync_name, id)` identity. BigQuery and Databricks `save_sync()` use a client-side existence
probe followed by `UPDATE` or `INSERT` (Databricks `append()` is also a chunked `MERGE`). Two
concurrent writers on a probe-then-act state path touching the same `sync_name` can both observe
absence and both insert, producing a duplicate row (mirroring the already-accepted "concurrent
runs of the same sync" limitation below, not a new failure class). The same probe-then-act window
has a second, narrower shape for `save_sync()` specifically: if
`drt state reset` deletes that sync's row between the probe and the `UPDATE`, the `UPDATE` matches
zero rows and `save_sync()` returns normally — the run appears to have persisted state while the
row (and its cursor) is actually gone, rather than raising or retrying. This needs a genuinely
concurrent `reset()` and `save_sync()` against the same `sync_name` to trigger, which is already an
unusual operational pattern; it's called out here rather than silently left as a surprise.
Every other write on every dialect — Postgres's `ON CONFLICT`, Snowflake's `MERGE`/transaction,
Databricks' `append()`/`replace()`/`reconcile()`, and BigQuery's
`append()`/`replace()`/`reconcile()` — is atomic per statement with no such window. Across all of
this, unlike the [GCS/S3 backends](remote-state.md), there is no client-side read-modify-write
*retry* cycle, so this backend **never raises `StateContentionError`** — the failure class that
error exists to prevent (a writer silently clobbering another's read-modify-write and getting no
signal) does not apply here, whether or not a given write is itself atomic.

Two limitations are shared with every other state backend, not unique to `warehouse` — checked
against `gcs`/`s3`'s own behavior rather than solved here:

- **No enforced per-project namespace.** Rows key by `sync_name` alone. Two drt projects
  sharing one `connection_profile` + `managed_schema` with a common sync name will collide,
  exactly like two projects sharing one GCS/S3 bucket with no `prefix` set would. Give each
  project's profile its own `managed_schema` the same way you'd give each project its own
  `prefix`.
- **Concurrent runs of the same sync can move a cursor backward.** A slower run's write can
  commit after a faster, newer run's — atomic per statement, but still last-writer-wins across
  statements. `drt/engine/observer.py`'s single-process monotonicity check does not close this
  cross-process window for any backend; it needs a compare-and-set primitive none of the four
  backends' `StateStore` implementations currently have.

### The idempotency ledger and full snapshots

`state.idempotency` skips rows that an earlier run already delivered. `mode: replace` and
`mode: mirror` delete every row a run does not send, so drt does not use the ledger for
them. Versions 1.0.0 to 1.4.3 did use it with `mirror` and with `replace_strategy:
truncate`: the second run removed the rows it had skipped and still reported success. If
you used that combination, upgrade and run the sync once more; the full snapshot restores
the missing rows.

### The idempotency ledger and destinations that overwrite by key

The ledger prevents duplicates at destinations that append or send messages. PostgreSQL,
MySQL and any destination with `mode: merge` overwrite by `upsert_key`, so sending a row
again is harmless, and drt does not use the ledger for them by default. Versions 1.0.0 to
1.4.3 did, with `upsert_key` as the ledger key: once a row had been delivered, later
changes to it were skipped until the ledger entry expired after seven days. If you used
that combination, upgrade and run the sync once more. A sync that extracts only changes
(`mode: incremental` or `incremental_strategy: diff`) does not read the skipped changes
again by itself, so reload those rows with a full run.

Outside `replace` and `mirror`, an explicit `sync.idempotency_key` still applies, and so
does the `upsert_key` default for destinations that append. The exceptions are
`staged_upload` and `salesforce_bulk`, which never use the ledger: they confirm delivery
only once, for the whole job. A row whose key was already delivered is skipped even when
other columns changed. To deliver changes too, put a
column that changes with the row in the key:
`idempotency_key: "{{ row.id }}:{{ row.updated_at }}"`.

## Project state and sync watermarks are independent

Same rule as [remote state](remote-state.md#project-state-and-sync-watermarks-are-independent):
`state.backend` and `sync.watermark.storage` are different scopes. A project can use
`state.backend: warehouse` while an individual sync keeps `watermark.storage: local` (or
`gcs`/`bigquery`), and vice versa.

## What this isn't

- **Not a replacement for GCS/S3 durability.** If the only problem is "a CI runner's disk
  disappears," [remote state](remote-state.md) solves that without a warehouse write grant —
  see ADR 0005's Decision 2 for why that ordering matters.
- **Not warehouse-managed watermark storage.** `sync.watermark.storage: bigquery` is a separate,
  already-shipped mechanism predating this backend, for a different Protocol
  (`WatermarkStorage`, not `StateStore`).

## See also

- [ADR 0005 — Where drt's state lives, and what it costs the operator](../adr/0005-state-location-and-write-grants.md)
- [Remote state on GCS or S3](remote-state.md)
- [Postgres connector — managed bookkeeping schema](../connectors/postgres.md#as-a-source--drts-own-managed-bookkeeping-schema-960)
- [Sync execution history](sync-history.md)
- [Dead Letter Queue](dead-letter-queue.md)
