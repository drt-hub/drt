# SQL hooks configuration

`pre_extract` is executed once, on a fresh connection to the configured source,
after the sync watermark/model/query tags are resolved and before extraction,
but only for the normal write path of `drt run` in this release. `drt run
--dry-run` records the hook as skipped and does not execute SQL.
Statements run in order, do not retry internally, and use the configured
per-statement timeout (default `5m`, maximum `1h`). A failure or timeout fails
the sync before extraction and does not advance state or the watermark. The
Timeout enforcement is best effort: when the driver exposes cancellation, drt
requests that the statement be cancelled; otherwise the error is reported as
`timeout not enforceable; the statement may still be running`. A timeout never
claims that the statement was stopped. BigQuery puts the timeout on the query
job configuration, including job submission, and makes one best-effort cancel
request after a timeout. It does not wait for or confirm termination, so the
stable outcome is `hook_timed_out`; the statement may still be running.
source hook capability is available for BigQuery, Databricks, DuckDB, MySQL,
PostgreSQL, Redshift, SQLite, and SQL Server.
Registered plugin source types may opt in by implementing the optional
`SqlHookSource.execute_hook` capability; built-in connector eligibility remains
the static matrix below and does not import optional drivers during validation.
SQLite and DuckDB `:memory:` profiles are rejected for source hooks because
the hook and extraction open separate connections and therefore see different
in-memory databases. Use a file-backed profile when hooks are needed.

`--full-refresh` is rejected for a sync with `sync.hooks.pre_extract` or
project hooks. Use `drt run` without `--full-refresh`; reset the watermark
explicitly first if you need to.

Configured `sync.hooks` are rejected before extraction through `drt build`,
`drt plan`, `drt apply`, `drt serve`, MCP `run_sync`, Airflow/Prefect,
Dagster resources/assets/sensors, `drt retry`, and direct library calls. These
entry points report `sync.hooks are not supported through <entry point> yet
(ADR 0022 PR 4)`; they do not silently skip hooks. The shared invocation runner
in PR 4 will widen execution beyond `drt run`.

`post_load`, `on_run_start`, and `on_run_end` are accepted and validated for
forward compatibility, but are still not executed in this release; they
belong to later ADR 0022 slices.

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
statement, and may not exceed `1h`. Scalar SQL entries and empty phase lists
are invalid.

Templates are strict. Every phase receives `run_id`, `rows_synced`, `status`,
and `var('name', default)`. Sync phases also receive `sync_name` and
`sync_run_id`; those names are undefined in run-level hooks. Hook `var()` reads
only checked-in project `vars:` plus process-owned `DRT_VAR_*` values. CLI
`--vars` and MCP invocation vars cannot alter hook SQL. `${ENV_VAR}` expansion
is supported.

The accepted connector matrix is deliberately narrow:

- `pre_extract`, `on_run_start`, and `on_run_end`: BigQuery, Databricks, DuckDB,
  MySQL, PostgreSQL, Redshift, SQLite, SQL Server.
- `post_load`: PostgreSQL, MySQL, ClickHouse, Snowflake, Databricks.

REST API, Delta Lake, and Iceberg sources are rejected for source/run hooks.
BigQuery and non-queryable destinations are rejected for `post_load`. Hook
configuration cannot be combined with `sync.backfill` in v1.

Raw hook SQL is omitted from generated docs artifacts. Plans and fingerprints
carry digests and phase names only. `drt validate` scans hook SQL for known
hardcoded credential patterns; use `${ENV_VAR}` references instead. Hook
outcomes expose only phase, statement index, and status; SQL and driver error
text are never included.

See [ADR 0022](../adr/0022-sync-hooks.md) for the complete lifecycle and future
execution contract.
