# SQL hooks configuration

`pre_extract` is executed once, on a fresh connection to the configured source,
after the sync watermark/model/query tags are resolved and before extraction.
`post_load` is executed once, on a fresh connection to the configured
destination, after destination finalizers and guards but before diff/state and
watermark promotion. Both phases execute on the normal write path of `drt run`,
or through MCP/`drt serve` when the server owner explicitly enables hooks;
`drt run --dry-run` and server dry-runs record them as skipped and do not
execute SQL. `drt run --limit` loads only part of the rows, so it records
`post_load` as skipped too (`pre_extract` still runs).
Project-level `on_run_start` and `on_run_end` execute once per normal `drt run`
invocation against the source profile. `on_run_start` completes before the
first sync is submitted; `on_run_end` starts only after every submitted sync
has settled, including in-flight work after `--fail-fast` or interruption.
Dry-runs skip both project phases without opening a hook connection.
Statements run in order, do not retry internally, and use the configured
per-statement timeout (default `5m`, maximum `1h`). A failure or timeout fails
`pre_extract` before extraction and does not advance state or the watermark. A
`post_load` failure is a partial failure: destination work may already be
committed, but state, diff baseline, and watermark are not advanced. PostgreSQL
destination hooks set `SET LOCAL statement_timeout = <ms>` inside the hook
transaction before each statement. PostgreSQL's `57014` (`query_canceled`) is
reported as a timeout outcome. PostgreSQL and Redshift source-hook bounds rely
on the server-side `statement_timeout`; a network partition can leave the
client waiting beyond the configured hook timeout, subject to the driver's
connection/keepalive settings. BigQuery source hooks
submit one query job per statement with both a server-side `job_timeout_ms` and
a client-side `result(timeout=...)` bound. On a client timeout or interrupt drt
requests cancellation and confirms `done()` before reporting a timeout. If
BigQuery does not confirm a terminal state, the outcome is failed/unknown and
the hook is never automatically retried.
MySQL's `max_execution_time` covers read-only `SELECT` only, so MySQL uses a
second, short-lived connection to issue `KILL QUERY` against the hook session for
DML and other supported statements. The killer connection has bounded
connect/read/write timeouts. If it cannot issue the kill, drt closes the active
connection and reports an unknown outcome because the statement may still be
running. Check the database before replaying it. MySQL rollback only applies to
transactional tables such as InnoDB; drt does not inspect table engines, so use
transactional tables when rollback is required.

Snowflake destination hooks use the server-side
`STATEMENT_TIMEOUT_IN_SECONDS` session parameter before each statement and run
the phase with autocommit disabled. Snowflake accepts only one DML statement
per item: `INSERT`, `UPDATE`, `DELETE`, or `MERGE` (including CTE-wrapped DML).
`SELECT`, `CALL`, DDL, transaction/session-control statements, and
multi-statement text are rejected before execution because their timeout or
transaction behavior cannot be proven under this contract.

Databricks destination hooks accept exactly one item per `post_load` phase. The
item must be one `INSERT`, `UPDATE`, `DELETE`, or `MERGE` statement, with a
server-side `SET STATEMENT_TIMEOUT = <seconds>` applied immediately before it.
The fresh Databricks SQL Connector session stays in its default autocommit
mode: the DML statement is the transaction boundary, and drt does not issue
`BEGIN`, `COMMIT`, or `ROLLBACK`. Delta Lake and managed Apache Iceberg provide
the documented single-statement ACID guarantee; do not use a foreign or other
non-transactional table for a hook that requires that guarantee. Databricks
timeouts and connection/transport losses are timeout or unknown outcomes, not
successes, and the hook is never automatically retried. Native session
`query_tags` carry the run id on connector versions that support them; the
universal SQL comment remains available for attribution. This capability is
not live-verified in the current release; use the credential-gated smoke test
for workspace verification.

DuckDB destination hooks accept exactly one authored statement per `post_load`
phase, with any SQL shape and at most one final semicolon. They run on a fresh
file-backed connection inside one explicit transaction. DuckDB has no native
statement timeout, so drt starts a bounded interrupt watchdog and calls the
connection's `interrupt()` at the deadline. A confirmed interrupt is reported as
`timeout`; a driver or commit/connection failure is failed or unknown and is
never treated as success. The hook transaction rolls back on failure, but the
destination write and hook are separate commit boundaries, so a failed
`post_load` remains partial and retry is at-least-once. DuckDB's SQL comment is
the only query attribution surface.

Hook statements receive the same base query-tag payload as the sync's extract
and write queries. The `post_load` comment additionally includes the execution
`sync_run_id`; connectors with a native query-tag mechanism receive the same
payload. Tag keys and values are sanitised before rendering so comment terminators,
newlines, and semicolons cannot change the statement sent to the driver.
PostgreSQL validates the final tagged statement, not only the raw template, so
a tag cannot bypass its single-statement guard.

Hooks are at-least-once. If a `post_load` hook completes and a later step in
the sync fails, the result carries a warning that retry or replay may execute
the hook's committed side effects again, and the observer surfaces the same
warning. Make hook SQL idempotent when a retry could repeat its side effects.
Source hook capability is available for BigQuery, Databricks, DuckDB, MySQL,
PostgreSQL, Redshift, SQLite, and SQL Server.
If the connection drops during `COMMIT`, drt reports the hook as failed although
the database may already have committed it.
Registered plugin source types may opt in by implementing the optional
`SqlHookSource.execute_hook` capability; built-in connector eligibility remains
the static matrix below and does not import optional drivers during validation.
SQLite and DuckDB `:memory:` profiles are rejected for source hooks because
the hook and extraction open separate connections and therefore see different
in-memory databases. Use a file-backed profile when hooks are needed.

## Grants, replay safety, and query history

Hooks run as the configured source or destination identity. There is no
additional drt service account or privilege escalation. Grant only the
database connection/login privilege and the schema, table, view, function, or
procedure privileges required by the authored SQL. Pre-provision objects when
possible and avoid granting CREATE, ALTER, DROP, or broad catalog access just
because a hook might need it. PostgreSQL's transaction-local
statement_timeout does not need an extra grant. MySQL's timeout watchdog uses a
second connection as the same identity to issue KILL QUERY; that identity must
be allowed to kill the hook session, otherwise drt closes the active connection
and reports an unknown outcome. Test the actual role, not an admin role, before
enabling a timeout-sensitive hook.

Hooks are at-least-once operations, not an exactly-once ledger. drt does not
retry a hook statement, but a rerun after a timeout, connection loss, partial
post_load, or an orchestrator retry can execute already-committed side effects
again. Prefer idempotent database operations such as keyed upserts,
INSERT ... ON CONFLICT, INSERT ... ON DUPLICATE KEY UPDATE, idempotent
refreshes, or a durable ledger keyed by run_id/sync_run_id. A successful hook
followed by a later sync failure is still replayable; inspect the target before
retrying.

Every hook statement receives the universal SQL comment. The comment includes
hook_phase, and post_load also carries the execution sync_run_id; PostgreSQL
exposes the base payload through application_name, and MySQL exposes it through
the connection's program_name attribute. The warehouse or database's own
query/activity history is therefore the source of truth for execution-time
attribution and may retain the full SQL, including secrets embedded in authored
SQL. drt's history, plans, run results, logs, and docs artifacts intentionally
retain only safe hook outcomes and never publish hook SQL. DuckDB has no native
warehouse query-history surface; its file and driver logs are the available
local evidence, while the SQL comment remains the only drt-level tag.

The local smoke suite is the executable contract for these seams:

- file-backed DuckDB exercises a real source hook commit and asserts phase
  rollback;
- PostgreSQL proves transactional source hooks, native session tags, source
  timeout classification, and destination timeout plus fast-statement paths;
- MySQL proves source timeout cancellation and native program_name exposure,
  while destination smokes cover transactional rollback and the KILL QUERY
  watchdog.

The container cases require Docker and the optional psycopg2/pymysql drivers.
They are skipped when Docker is unavailable; they are not substitutes for
credential-gated warehouse smokes.

`--full-refresh` is rejected for a sync with `sync.hooks.pre_extract` or
project hooks. Use `drt run` without `--full-refresh`; reset the watermark
explicitly first if you need to.

Configured `sync.hooks` are rejected before extraction through `drt build`,
`drt retry`, and direct library calls. `drt plan` and apply verification
replans validate and bind hooks but remain hook-free: they never execute SQL.
Normal `drt apply` requires the operator-owned `--allow-hooks` flag (off by
default) for a hook-bearing change. Without it, apply refuses before claiming
the plan and tells the operator to pass `--allow-hooks`. With it, apply claims
the plan before running source hooks, re-verifies the hook-free plan afterward,
and passes an already-executed marker into the real sync so `pre_extract`
cannot run twice. If source hooks have already run when re-verification refuses
the apply, the refusal says so; they will run again on a new apply. Hooks used
by apply must therefore be idempotent. Interactive confirmation lists the hook
phases that will run.
Airflow, Prefect, and supported Dagster
resource/asset APIs also reject them by default; their
owners must pass the explicit code-level `allow_hooks=True` opt-in. Dagster
components and sensors remain fail-closed. MCP and `drt serve` require the
server-owner `--allow-hooks` setting. These entry points report
`sync.hooks are not supported through <entry point> yet (ADR 0022 PR 4)` when
not opted in; they do not silently skip hooks. All opt-ins use the shared
invocation runner and are never client/request arguments.

Project run hooks (`on_run_start` / `on_run_end`) are supported by `drt run`,
MCP, `drt serve`, Airflow, Prefect, and the Python Dagster resource/asset APIs
when their owner-controlled hook opt-in is enabled. Normal CLI and MCP apply
also execute project/source hooks after the plan claim when their corresponding
owner-controlled `--allow-hooks` setting is enabled. They remain rejected as
not executed yet through direct library calls, `drt build`, `drt plan`, Dagster
components and sensors, and `drt retry`.

The realtime entry points handle a failed `on_run_end` differently from the
CLI: once the sync has completed, MCP, `drt serve`, Airflow, Prefect, and
Dagster return
the completed sync result instead of raising, because retrying could deliver
the rows again. The result contains only content-safe `run_hook_failure`
metadata and a warning is logged; hook SQL and driver error text are omitted.
For Dagster, materialization events may already have been emitted when the
failure occurs, so the failure is reported only in the warning log and not in
Dagster's result.
If the sync itself raises, its original exception is still raised. The CLI
continues to report a failed `on_run_end` as an invocation failure, as before.
Exact replay skips `on_run_start`, `pre_extract`, and `on_run_end` because it
has no real source; it still runs destination `post_load` after replay
finalization.

`post_load`
is supported for PostgreSQL, MySQL, Snowflake, Databricks, and registered plugin
destinations that declare the `SqlHookDestination.execute_hook` capability in
this slice.
Destinations without the SQL-hook capability are rejected during validation and
again before a direct engine run with `post_load is not supported for <type>
yet.`

MySQL follows PostgreSQL's one-statement, transactional DML/`SELECT` contract.
`CREATE`, `ALTER`, `DROP`, `TRUNCATE`, transaction-control, and other utility
statements are rejected before execution: MySQL DDL can implicitly commit, so
allowing it would make rollback and replay semantics differ. MySQL supports
`INSERT`, `UPDATE`, `DELETE`, `REPLACE`, `VALUES`, `SELECT`, and `WITH` forms
that the server accepts as one statement, but all `SELECT ... INTO` forms are
rejected. A failed `post_load` still leaves
state and watermark promotion untouched, while already-committed destination
work and a completed hook remain at-least-once on retry.

If `post_load` fails during `drt apply`, do not try to recover by applying a new
plan. The destination rows are already committed, while state and the watermark
are not. For both full and incremental syncs, a new plan may therefore be a
no-op: no-op apply does not rerun the hook or advance state. Fix the hook, then
run `drt run --select <sync-name>` for that sync. This is intentionally an
operator-directed recovery path; drt does not build a post-load replay path.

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

Hook SQL is operator-authored trusted code, with the same trust boundary as the
sync YAML and raw model SQL. The guard is an accident-prevention measure, not a
defense against a malicious operator or SQL: it prevents an accidental
transaction-control command, timeout change, or second statement from ending
the hook transaction or changing its timeout. It is not a complete SQL
security boundary. For example, `SELECT set_config('statement_timeout', '0',
true)`, functions that perform their own transaction control, and `DO`/`CALL`
bodies remain residual risks and are documented rather than claimed to be
prevented. Use code review and least-privilege database roles accordingly.

For PostgreSQL destinations, the server validates each ordinary hook statement
with `PREPARE`, `EXECUTE`, and `DEALLOCATE`. PostgreSQL therefore accepts only
one prepared `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, or `VALUES`
statement; `COMMIT`, `ROLLBACK`, `BEGIN`, `SET`, `RESET`, and multi-statement
strings are rejected without exposing SQL text in the outcome. A hook statement
may have one semicolon only as its final non-whitespace character. A semicolon
anywhere else is rejected textually, including inside a string literal, comment,
or dollar-quoted body; drt does not try to parse or tokenize hook SQL. Anything
that needs semicolons should live in a SQL function or view that the hook calls.
The one supported utility form is `REFRESH MATERIALIZED VIEW` followed by one
or two plain or double-quoted identifiers, with no comment, backslash, or other
extra syntax. `REFRESH MATERIALIZED VIEW CONCURRENTLY` is rejected because
hooks run inside a transaction block. `CALL`, `DO`, DDL, `VACUUM`, and other
utility statements are not supported for PostgreSQL destinations yet. Other
source connectors retain their backend-specific SQL behavior.

Configuration validation does only cheap, parser-free checks: SQL must be
non-blank, no longer than 64 KiB, and a statement beginning with `REFRESH` must
match the supported utility form. It does not attempt to tokenize SQL.

Templates are strict. Every phase receives `run_id`, `rows_synced`, `status`,
and `var('name', default)`. Sync phases also receive `sync_name` and
`sync_run_id`; those names are undefined in run-level hooks. Hook `var()` reads
only checked-in project `vars:` plus process-owned `DRT_VAR_*` values. CLI
`--vars` and MCP invocation vars cannot alter hook SQL. `${ENV_VAR}` expansion
is supported.

The accepted connector matrix is deliberately narrow:

- `pre_extract`: BigQuery, Databricks, DuckDB, MySQL, PostgreSQL, Redshift,
  SQLite, SQL Server.
- `on_run_start` and `on_run_end`: `drt run` and the opted-in realtime entry
  points, including the Python Dagster resource/asset APIs; other entry points
  refuse them before execution. Dagster runs both phases once around one
  `DagsterDrtResource.run()` invocation, even when that invocation selects
  multiple sync assets.
- `post_load`: PostgreSQL, MySQL, Snowflake, Databricks, DuckDB, and registered plugin destinations that declare the
  `SqlHookDestination.execute_hook` capability.

 REST API, Delta Lake, and Iceberg sources are rejected for source/run hooks.
 Destinations without the SQL-hook capability are rejected for `post_load` in
 this slice; warehouse destinations are follow-ups. Hook
configuration cannot be combined with `sync.backfill` in v1.

For `on_run_end`, `rows_synced` is the aggregate of successful destination rows.
The status is `success` only when every selected sync completed successfully;
failed or skipped syncs produce `partial` when the invocation delivered any
rows and `failed` otherwise. A signal produces `interrupted`. `drt run`
force-exits 30 seconds after the signal. That budget covers in-flight syncs and
`on_run_end` together, whatever the hook's own `timeout` says, so keep cleanup
that must survive an interruption short: a hook cut off this way may not commit,
and `run_results.json` may not be written. Cancellation exceptions such as
`KeyboardInterrupt`, `asyncio.CancelledError`, and other non-`Exception`
`BaseException` values reach `on_run_end` as `interrupted` and are re-raised
unchanged. A failed
`on_run_start` submits no syncs and suppresses `on_run_end`; a failed
`on_run_end` changes the `drt run` invocation exit to failure but does not
rewrite the per-sync state or history already persisted. The realtime behavior
is described above.

When `post_load` runs, its template receives `status: success` for a clean load
or `status: partial` when `on_error: skip` allowed row failures to continue.
It runs after a successful zero-row load and after a partial `on_error: skip`
load. It is skipped after interruption, contract failure, a fatal lookup or
`on_error: fail`, a finalizer exception, or an unforced guard trip.

Raw hook SQL is omitted from generated docs artifacts. The raw-YAML docs tab
replaces every hook `sql` value with `« hook SQL omitted »` before rendering,
including block scalars, aliases, and `--full-labels` generation. The JSON
manifest exposes only `pre_extract_configured` and `post_load_configured`
booleans; it never carries hook SQL. Plans and fingerprints carry digests and
phase names only. `drt validate` scans hook SQL for known hardcoded credential
patterns; use `${ENV_VAR}` references instead.

Hook outcomes in `SyncResult`, history, `run_results.json`, alerts, and OTel
spans expose only `phase`, one-based `index`, `status`,
`duration_seconds`, and an optional bounded `error_code`. Rendered SQL,
template values, parameters, query results, and driver error text are never
included. Project run-hook outcomes are grouped under the invocation-level
`hooks` object in `run_results.json`. `HookObserver` (compact event) and
`HookDetailObserver` (the same safe mapping) are separate optional
capabilities; neither changes the frozen `SyncObserver` Protocol, and an
observer failure never changes the sync outcome.

See [ADR 0022](../adr/0022-sync-hooks.md) for the complete lifecycle and future
execution contract.
