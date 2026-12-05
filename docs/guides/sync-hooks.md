# SQL hooks configuration (not yet executed)

> **Configuration-only preview:** drt accepts and validates the fields below,
> but this release does **not execute hooks**. Do not rely on these statements
> for refreshes, cleanup, auditing, or correctness until the later ADR 0022
> execution slices ship.

Sync hooks use ordered object lists under `sync.hooks`:

```yaml
sync:
  hooks:
    pre_extract:
      - sql: "CALL refresh_stage('{{ sync_name }}', '{{ run_id }}')"
        timeout: 5m
    post_load:
      - sql: "CALL publish('{{ sync_name }}', {{ rows_synced }})"
        timeout: 2m
```

Project hooks are top-level `drt_project.yml` fields and target the project
source profile:

```yaml
on_run_start:
  - sql: "CALL begin_run('{{ run_id }}')"
on_run_end:
  - sql: "CALL finish_run('{{ run_id }}', '{{ status }}')"
    timeout: 10m
```

Every list item must be an object with non-blank `sql`. `timeout` uses drt's
duration vocabulary (`30s`, `5m`, `1 hour`), defaults to `5m`, applies per
statement in the future executor, and may not exceed `1h`. Scalar SQL entries
and empty phase lists are invalid.

Templates are strict. Every phase receives `run_id`, `rows_synced`, `status`,
and `var('name', default)`. Sync phases also receive `sync_name` and
`sync_run_id`; those names are undefined in run-level hooks. Hook `var()` reads
only checked-in project `vars:` plus process-owned `DRT_VAR_*` values. CLI
`--vars` and MCP invocation vars cannot alter hook SQL. `${ENV_VAR}` expansion
is supported.

The accepted connector matrix is deliberately narrow:

- `pre_extract`, `on_run_start`, and `on_run_end`: BigQuery, ClickHouse,
  Databricks, DuckDB, MySQL, PostgreSQL, Redshift, Snowflake, SQLite, SQL Server.
- `post_load`: PostgreSQL, MySQL, ClickHouse, Snowflake, Databricks.

REST API, Delta Lake, and Iceberg sources are rejected for source/run hooks.
BigQuery and non-queryable destinations are rejected for `post_load`. Hook
configuration cannot be combined with `sync.backfill` in v1.

Raw hook SQL is omitted from generated docs artifacts. Plans and fingerprints
carry digests and phase names only. `drt validate` scans hook SQL for known
hardcoded credential patterns; use `${ENV_VAR}` references instead.

See [ADR 0022](../adr/0022-sync-hooks.md) for the complete lifecycle and future
execution contract.
