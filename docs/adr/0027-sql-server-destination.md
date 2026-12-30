# ADR 0027 — SQL Server destination

> Amendment for issue [#1461](https://github.com/drt-hub/drt/issues/1461): SQL
> Server now supports `sync.mode: replace` with `replace_strategy: truncate`
> and a plain-table `replace_strategy: swap`, plus `sync.mode: mirror` with a
> staged destination diff. Keyed merge also supports `sync.match_policy` and
> `sync.write_policy: fill_empty`. The implementation and SQL Server 2022
> container tests are in `drt/destinations/sqlserver.py`,
> `tests/integration/local_sql/test_sqlserver_destination_smoke.py`, and
> `tests/integration/local_sql/test_sqlserver_policy_smoke.py`.

- **Status:** Accepted 2026-12-14 (owner approved; insert, keyed merge, managed tables,
  truncate replace, plain-table swap, staged mirror, `match_policy`, and `fill_empty`
  shipped in v1.5.4)
- **Issue:** TBD
- **Relates to:** [ADR 0007](0007-protocol-stability-policy.md) (frozen
  Protocols and additive capabilities), [ADR 0016](0016-managed-destination-tables.md)
  (managed destination tables), [ADR 0021](0021-windowed-backfill.md) (windowed
  backfill), [ADR 0022](0022-sync-hooks.md) (hook executor capability), and
  [ADR 0023](0023-non-idempotent-create-retries.md) (retry safety).

## Context

### What this repository supports today

SQL Server is currently a source connector, not a destination. The source
module is explicitly documented as using `pymssql`, requires the optional
`sqlserver` extra, and accepts `host`, `port`, `database`, `user`,
`password_env`, and `schema` (`drt/sources/sqlserver.py:1-14`). Its
`SQLServerProfile` has the same SQL-auth-shaped fields, defaults port `1433`
and schema `dbo`, and has no destination, TLS, Azure AD, or generated-column
settings (`drt/config/profiles.py:229-245`). Profile loading and dumping also
only round-trip those source fields (`drt/config/credentials.py:537-567`).

The source imports `pymssql` lazily and connects with `server`, stringified
`port`, `user`, `password`, and `database` (`drt/sources/sqlserver.py:146-165`).
It streams the cursor, keeps the connection open for iteration, and closes the
cursor and connection in `finally` (`drt/sources/sqlserver.py:71-127`). Its
retry classifier retries only the driver's `OperationalError` and
`InterfaceError`, excludes login failures by message, and does not retry after
the first row has been yielded (`drt/sources/sqlserver.py:29-69`,
`drt/sources/sqlserver.py:80-83`). These are useful source precedents, not
proof that the same classifications are correct for destination writes.

The built-in registry registers SQL Server only in the source table
(`drt/connectors/registry.py:436-458`). The destination table has PostgreSQL,
MySQL, Snowflake, Databricks and BigQuery among its SQL-shaped entries, but no
SQL Server entry (`drt/connectors/registry.py:357-434`). The existing extra is
`sqlserver = ["pymssql>=2.3"]` (`pyproject.toml:68-78`), and CI installs it
alongside the other SQL extras (`.github/workflows/ci.yml:40-58`).

**Implementation status (2026-12-23):** The preceding context records the
pre-destination baseline. The destination is now registered and shipped with
SQL-auth `insert`, keyed `merge`, managed tables, `replace_strategy: truncate`,
plain-table `replace_strategy: swap`, and staged destination mirror. Azure SQL,
Synapse, and Fabric Warehouse remain unverified or unsupported as stated below.

### The destination seam and reusable SQL machinery

The frozen `Destination` Protocol has one write method:
`load(records, config, sync_options) -> SyncResult` (`drt/destinations/base.py:142-173`).
It requires row-level failures to be recorded in `SyncResult` and
batch/connection failures to propagate. New destination behavior must therefore
use additive capabilities rather than widening that Protocol, in accordance
with ADR 0007.

The relevant optional capabilities are:

- `WindowedBackfillCapable`, which is fail-closed and requires an explicit
  `backfill_unsupported_reason()` decision (`drt/destinations/base.py:192-235`);
- `ManagedDestinationTableCapable`, which supplies read-only/real
  `prepare_table()` and cleanup `reset_write_state()` hooks
  (`drt/destinations/base.py:248-276`);
- `ModeCapable`, which gates only `replace` and `mirror`
  (`drt/destinations/base.py:332-354`);
- `QueryableDestination`, which is only the scalar-query capability used by
  `drt test`; true destination diff and failure-row reads use additional paths
  (`drt/destinations/base.py:470-510`); and
- `StagedDestination`, which is for asynchronous upload/job destinations and
  is not a fit for a synchronous SQL Server connection
  (`drt/destinations/base.py:357-410`).

`BaseSqlDestination` already owns per-sync schema state, managed-table
preparation, contiguous record-signature handling, replace/mirror orchestration,
and cleanup (`drt/destinations/sql_base.py:142-185`, `:588-600`). Its normal
load path validates records and mirror scope, calls `prepare_table()`, opens a
dialect connection, dispatches to dialect hooks, accumulates mirror keys, and
always closes the cursor and connection (`drt/destinations/sql_base.py:602-688`).
`finalize_sync()` performs the mirror delete pass and resets state even when
finalization fails (`drt/destinations/sql_base.py:734-836`). SQL Server's
truncate replace has no destructive finalize step.
The mirror helper deliberately skips deletion when no records were observed
(`drt/destinations/sql_base.py:838-878`). SQL Server should reuse these seams,
but a concrete class must not inherit a capability until every hook it declares
is implemented and verified.

The shared SQL helpers currently quote MySQL/ClickHouse names with backticks and
PostgreSQL names with double quotes; they also centralize mirror guards and
query-tag comments (`drt/destinations/sql_utils.py:16-42`, `:90-199`,
`:202-284`). SQL Server needs a separate bracket-quoting helper; reusing the
wrong quote style would be a correctness and injection boundary.

### Existing destination patterns

PostgreSQL uses keyed `ON CONFLICT` writes, explicit transaction commits,
savepoints for row-level `on_error: skip`, and `replace`/`mirror` support
(`drt/destinations/postgres.py:288-392`, `:528-564`, `:899-1025`). MySQL uses
keyed duplicate-key writes, row savepoints, explicit commit, and its own
replace/mirror locking and swap hooks (`drt/destinations/mysql.py:881-1044`,
`:591-632`). Snowflake's standalone config exposes `mode: insert|merge` and
`upsert_key` (`drt/config/destinations_sql.py:23-70`), while its destination
implements keyed writes, replace, mirror, and the advanced-mode declaration
(`drt/destinations/snowflake.py:175-187`, `:246-353`, `:355-476`, `:528-634`).
Snowflake and Databricks use `MERGE` for keyed warehouse writes; Snowflake's
implementation chunks parameterized merge inputs and falls back to single-row
writes for attribution (`drt/destinations/snowflake.py:355-476`). Managed-table
fields currently belong to the PostgreSQL/MySQL shared config, not Snowflake's
standalone config (`drt/config/destinations_sql.py:183-235`, `:251-261`).
These are patterns to compare against, not evidence that SQL Server accepts the
same SQL, transaction, trigger, or result-count behavior.

ADR 0016 defines the repository-wide managed-table contract: creation and
schema additions are opt-in, checks happen before a batch write, additions are
nullable, removals/type migrations/constraint management are not performed,
and dry-run/plan report DDL without executing it
(`docs/adr/0016-managed-destination-tables.md:23-75`, `:83-89`). The shared SQL
base commits managed DDL before loading and rolls back/report errors with
privilege context (`drt/destinations/sql_base.py:440-476`).

The destination guide requires lazy driver imports, a helpful missing-extra
error, a `_connect()` seam, guaranteed connection cleanup, and rollback/cursor
recovery for database destinations (`docs/guides/building-a-destination.md:181-207`).
It also requires `ModeCapable` to be declared by the concrete destination only
after complete `replace`/`mirror` machinery exists, and says registry wiring is
the single connector-dispatch path (`docs/guides/building-a-destination.md:209-245`,
`:249-262`).

### SQL Server-specific facts and the verification boundary

The repository proves only that the existing source uses `pymssql` and SQL
authentication-shaped fields. It does not contain a SQL Server destination,
destination tests, a SQL Server container smoke fixture, or driver-level tests
for write SQL. The following vendor behaviors are therefore requirements to
**verify before implementation**, not established repository facts:

- the exact `pymssql` support and keyword names for encryption, certificate
  validation, server name indication, connection timeouts, and cancellation;
- the behavior of the SQL Server `MERGE` statement under concurrent writers,
  duplicate source keys, triggers, `OUTPUT`, and serializable/key-range locks;
- the exact effects of `IDENTITY`, `rowversion`, computed columns, filtered or
  included unique indexes, collations, and schema metadata as exposed through
  `pymssql`;
- the 2100-parameter ceiling and any driver-specific placeholder expansion;
- transactional behavior of `TRUNCATE TABLE`, `DELETE`, and DDL, and
  errors that leave a transaction doomed or a response ambiguous;
- SQL Server, Azure SQL Database, Azure Synapse, and Microsoft Fabric Warehouse
  compatibility for every chosen statement and capability; and
- whether any connection/TDS behavior differs between the SQL Server versions
  and deployment modes the owner wants to support.

The ADR uses the SQL Server design vocabulary where it is necessary to make a
decision, but each such item remains explicitly marked **verify before
implementation** unless this checkout already proves it.

### Backfill, plan/diff, hooks, and retry safety

ADR 0021 admits only explicitly declared, synchronously keyed destinations to
windowed backfill. Its current proven set is PostgreSQL/MySQL with a key and
Snowflake/Databricks/BigQuery in keyed merge mode; insert variants are excluded
(`docs/adr/0021-windowed-backfill.md:744-768`). The engine also requires every
destination-facing key component to be present/non-NULL and unique within a
window (`docs/adr/0021-windowed-backfill.md:820-839`). Its equality contract
does not emulate database coercion or collation, and its MySQL rule excludes
string keys because collation/padding can disagree with the engine
(`docs/adr/0021-windowed-backfill.md:844-872`).

SQL Server deployments commonly use case-insensitive default collations, which
would create the same key-equality hazard as MySQL; that statement is a vendor
fact to **verify before implementation** against the target database and index
metadata. The initial SQL Server backfill stance should therefore be narrower
than ordinary sync support: integer, target-typed, non-null, exact unique keys
only, with string/UUID/date keys refused until collation and canonical equality
are proven.

`drt plan` and dry-run are read-only paths. `QueryableDestination` alone is not
enough for a true destination diff, and managed-table preparation must report
would-be DDL without creating or altering the target
(`drt/destinations/base.py:486-497`; `docs/adr/0016-managed-destination-tables.md:65-75`).
SQL Server should add the query.py read paths needed for keyed read-back before
claiming full plan/diff coverage.

ADR 0022's first destination hook set is PostgreSQL, MySQL, ClickHouse,
Snowflake and Databricks; SQL Server is not in that destination set
(`docs/adr/0022-sync-hooks.md:106-141`). A scalar test query is not an arbitrary
hook executor. SQL Server destination hooks should remain unsupported until it
implements the separate hook capability's timeout, cancellation, transaction,
tagging, and error contract.

ADR 0023 classifies retryability by operation and commit ambiguity, not by
HTTP verb. A lost response after a write may represent a committed operation,
and the idempotency ledger cannot close that in-call window
(`docs/adr/0023-non-idempotent-create-retries.md:111-141`, `:143-167`). A keyed
SQL upsert can converge on replay when the same key and payload are used, but a
driver error during or after commit remains delivery-unknown. Append-only
insert is blind-create behavior and must not receive an automatic retry after
the statement may have reached the server.

### Local smoke wiring and cost policy

The local SQL integration directory currently has Docker gating through
`require_docker()` and testcontainers-based Postgres/MySQL tests
(`tests/integration/local_sql/conftest.py:1-18`; for example,
`tests/integration/local_sql/test_skip_rollback_dataloss_smoke.py:20-25`). CI
installs the SQL drivers and runs the normal pytest suite, while local SQL smoke
tests use the runner's Docker daemon without cloud credentials
(`.github/workflows/ci.yml:40-58`, `:121-123`). No SQL Server local-container
fixture is present in this checkout.

## Decision

### 1. Add a `sqlserver` destination using the existing `pymssql` extra

Add `SQLServerDestinationConfig` and `SQLServerDestination`, registered under
`type: sqlserver` in the lazy connector registry. Keep the source profile and
destination config as separate types: the source profile is a dataclass used by
`SQLServerSource`, while destination configs are Pydantic members of the
destination union. The destination config should initially mirror the
source's connection fields:

```yaml
destination:
  type: sqlserver
  host_env: SQLSERVER_HOST       # literal host may be supported like other SQL configs
  port: 1433
  database_env: SQLSERVER_DATABASE
  user_env: SQLSERVER_USER
  password_env: SQLSERVER_PASSWORD
  schema: dbo
  table: activation.users
  mode: merge                    # insert | merge
  upsert_key: [user_id]
  manage_table: false
  on_schema_change: fail
```

The exact env-backed versus literal field conventions must follow the existing
destination config patterns and be validated with the current secret-resolution
helpers; do not introduce raw secret storage. The SQL Server profile dumper
already writes `password_env` rather than the resolved password
(`drt/config/credentials.py:554-567`), and the destination must preserve that
principle.

Use `pymssql`, because it is already the repository's SQL Server driver,
already covered by the `sqlserver` extra and CI installation, and its source
connection/retry lifecycle is an immediately testable precedent. Do not add
`pyodbc` in the first release. PyODBC's driver-manager, installed ODBC driver,
DSN, authentication, encryption, and parameter behavior would be a second
connection stack. Those differences are **verify before implementation** items,
not a reason to make the first destination support two drivers.

SQL authentication only is in scope for the first release: username plus
password or `password_env`. Azure AD, managed identity, integrated security,
federated auth, and token acquisition are out of scope and **not verified**.

Do not guess a TLS configuration surface. The first release must either use the
driver/server defaults and document that no drt-level TLS control is claimed,
or add only options whose exact `pymssql` names and semantics are proven by a
local SQL Server test. `encrypt`, `trust_server_certificate`, CA paths,
timeouts, and hostname verification are all **verify before implementation**;
the recommended secure default, if the chosen driver supports it, is encrypted
transport with certificate verification and no trust override. A config flag
must not imply that behavior until it is verified.

### 2. Use `UPDATE`-then-`INSERT`, not SQL Server `MERGE`, for keyed upserts

The first implementation uses a transaction-scoped two-step keyed write:

1. Validate that each input key is present, non-NULL, and unambiguous for the
   write path. For normal syncs, reject duplicate keys in the batch rather than
   silently choosing an order; ADR 0021 already requires uniqueness inside a
   backfill window.
2. `UPDATE` the matching target row using parameterized predicates on the
   complete key. The target read/update path must use the locking/isolation
   pattern proven by the SQL Server integration test to protect the subsequent
   insert decision.
3. If the update affected no row, `INSERT` the row under the same transaction
   and key-range protection.
4. Commit only after the complete destination batch succeeds; roll back the
   batch on a fatal error.

The concrete SQL should use `UPDLOCK`/`HOLDLOCK` or an equivalent transaction
isolation strategy only after the target index and driver behavior are verified.
The intended safety property is a single transaction that prevents two writers
from both observing a missing key and inserting it. The exact hint placement,
deadlock behavior, and key-range coverage are **verify before implementation**.

This is preferred over `MERGE` because the repository needs explicit row
attribution, predictable batch replay recovery, and a small dialect surface. The
official SQL Server guidance also warns that `MERGE` can have complicated
concurrency issues, can fail when multiple source rows match one target row,
and may need `HOLDLOCK` for some unique-key races; those vendor semantics are
still **verify before implementation** for the supported server/driver matrix.
Do not use `MERGE` merely to match Snowflake or Databricks. A future staged
set-based implementation may be considered only after concurrency, duplicate
source-key, trigger, `OUTPUT`, and rollback tests prove it is safer or materially
necessary.

### 3. Quote identifiers with brackets and require a schema-qualified target

Implement a SQL Server-specific helper that splits a qualified name into
components, quotes each component as `[name]`, doubles a literal `]` as `]]`,
rejects empty components, and never interpolates an unquoted table or column
name. A destination target is one database-local `schema.table`; an unqualified
table uses the configured `schema` default (`dbo` for compatibility with the
existing SQL Server profile), and three- or four-part names are rejected in the
first release. Values always use driver parameters and are never identifier-
quoted as values.

Schema qualification is required for deterministic catalog introspection,
managed DDL, mirror finalization, and plan read-back. The implementation must
also reject a configured column name that is absent from the source/table
metadata rather than silently generating a different relation. Catalog query
names, case folding, and whether bracketed names preserve the target's exact
case are **verify before implementation** against real SQL Server.

### 4. Bound every statement by the 2100-parameter limit and retain row attribution

Treat 2100 as a hard vendor limit to **verify before implementation** with the
selected driver, and use a conservative internal budget of 2000 bound values
per statement until the test proves the exact usable ceiling. Batch sizing is
based on the total parameters in the generated statement, not merely row count:

```text
rows_per_statement = max(1, floor(2000 / parameters_per_row))
```

If an update and insert statement use different parameter counts, calculate the
limit for each independently. A statement with a large record shape must split
or use the single-row fallback; it must never exceed the budget. Keep the
engine's configured batch boundary as the outer transaction boundary, and split
inside it only as needed for the parameter budget.

Use one explicit transaction per `load()` batch. Under `on_error: skip`, first
attempt the complete batch in that transaction. On the first row failure,
roll back the batch, restore the pre-batch result counters, and replay every
row in order with one transaction and commit per row. Record an ordinary
`RowError` only after that row's rollback succeeds; preserve each original
batch index. Merge replay keeps the `UPDATE` and conditional `INSERT` for one
row in the same transaction. Under `on_error: fail`, keep the single batch
transaction and roll it back on the first failure. Any replay commit failure,
replay rollback failure, or lost connection is delivery-unknown: reset the
connection, stop the load, and do not record an ordinary skippable row error.

Amendment — 2026-12-12: a real SQL Server 2022 container with `pymssql`
2.3.13 verified that a conversion error such as Msg 245 can drop `@@TRANCOUNT`
to zero even with `XACT_ABORT OFF`; the following `SAVE TRANSACTION` then fails
with Msg 628 and named rollback fails with Msg 3903. Wrapping the row in
`BEGIN TRY`/`BEGIN CATCH` instead leaves the transaction uncommittable (Msg
3998). SQL Server therefore cannot provide reliable per-row savepoint recovery
for this error class, and the batch-rollback/row-replay design above is
required. The PostgreSQL/MySQL savepoint pattern remains a dialect-specific
pattern and is not inherited here.

### 5. Use conservative types and never write generated columns implicitly

The first managed-table mapping is a proposed mapping, not a vendor guarantee:

| Source family | Proposed SQL Server type | First-release rule |
|---|---|---|
| `bool` | `bit` | Preserve `bool` as boolean; do not treat it as `int`. **verify before implementation**. |
| integer | `bigint` | Widen only when the target contract permits it; **verify before implementation**. |
| decimal/number | `decimal(p,s)` from a declared contract | Never infer precision/scale from one row; fallback precision/scale is an owner decision and **verify before implementation**. |
| timestamp | `datetime2(7)` | Bind a target-compatible precision; timestamp/offset semantics are **verify before implementation**. |
| date | `date` | Reject lossy conversion. **verify before implementation**. |
| text | `nvarchar(max)` | Avoid `varchar` code-page assumptions; exact driver Unicode behavior is **verify before implementation**. |
| JSON object/list | `nvarchar(max)` containing canonical JSON | No native JSON claim; serialize consistently and **verify before implementation**. |
| UUID | `uniqueidentifier` only when the declared target contract says so | Do not use UUID keys for backfill before canonical equality is proven. **verify before implementation**. |
| bytes | `varbinary(max)` | Driver binding and round-trip are **verify before implementation**. |

For an existing table, introspect identity, computed, rowversion/timestamp,
nullable, default, type, and unique-key metadata before writing. Identity,
rowversion/timestamp, and computed columns are read-only by default: omit them
only when the destination-facing schema contract clearly identifies them as
generated, otherwise fail before the first write with an actionable error. Do
not enable `SET IDENTITY_INSERT` in the first release. Its permission,
transaction, session, and concurrency semantics are **verify before
implementation**.

Managed creation may create ordinary writable columns and a primary/unique key
needed by `mode: merge` only when `manage_table: true`; it must not silently
create or alter an existing constraint. The exact DDL syntax and metadata
classification for identity, computed, rowversion, defaults, and generated
columns are **verify before implementation**.

### 6. Support replace while mirror remains explicitly bounded

The destination may declare `ModeCapable` only for modes with concrete tests.
The first-release behavior is:

- `sync.mode: replace` supports `replace_strategy: truncate`. It first
  checks foreign-key references, security policies, system-versioned metadata,
  and the `ALTER` permission required by `TRUNCATE TABLE`; inability to verify
  any check is a refusal before deletion. It issues one transactional
  `TRUNCATE TABLE` and commits each loaded batch independently, so a later
  failure can leave a partial replacement. `replace_strategy: swap` stages a
  plain target table with a run-unique short-suffix name and uses two quoted
  `sp_rename` calls plus the old-table `DROP` in one transaction during
  `finalize_sync`. The old name uses the same suffix, so fixed
  `__drt_swap`/`__drt_old` names are never touched; an application lock lets only
  one swap per table run at a time. Before staging and again at cutover,
  `sys.sql_expression_dependencies` (plus synonym metadata) is checked for
  views, procedures, functions, and triggers on other tables that reference the
  target by name; such targets are refused with an actionable
  `replace_strategy: truncate` suggestion. A schema-modification lock is taken
  at the start of cutover, so the dependency and metadata checks cannot race a
  concurrent `CREATE VIEW` or other DDL. The same fail-closed metadata check
  runs before staging and at cutover, and refuses security predicates/policies,
  temporal current/history tables, memory-optimized tables, change tracking,
  CDC, replication, partitioning, graph/ledger tables, external/FileTables,
  data masking, column encryption, extended properties, non-default
  compression, constraints, indexes, defaults, identity, table permissions,
  triggers, and computed/rowversion/sparse columns. drt does not recreate rejected
  features; it recommends `replace_strategy: truncate` instead. If cutover
  fails and rollback is confirmed, only this run's shadow is dropped in a
  separate transaction. An unknown cutover commit or rollback outcome performs
  no cleanup and reports the exact target, shadow, and old-table names. Container
  tests cover truncate batches, successful cutover, failed-load preservation,
  pre-existing shadow preservation, dependency refusal, interleaved runs,
  failed-drop rollback, metadata refusal before and after staging, lock/DDL
  serialization, and delete-guard refusal.
- `sync.mode: mirror` uses a collision-safe, per-run relation in the target
  schema. The relation is created with `SELECT TOP (0) ... INTO` so key columns
  retain the target's SQL Server types, and observed keys are inserted in
  chunks of at most 2,000 bound values. Finalization deletes with a `NOT
  EXISTS` anti-join and drops the staging relation on success, refusal, or
  interruption cleanup. The engine invokes the destructive finalizer only for
  a complete, failure-free, non-limited extraction; an empty source creates no
  staging relation and therefore cannot wipe the target.
- Only `mirror.strategy: destination` without `mirror.scope` is supported.
  `tracked`, `diff`, snapshot-diff, `fill_empty`, and windowed-backfill
  combinations are rejected at config validation rather than silently falling
  back to a different delete algorithm. Runtime `max_deletes` and
  `max_delete_pct` guards count and protect the same transactional delete.
- `sync.write_policy: fill_empty` and non-default `match_policy` are supported
  on keyed `destination.mode: merge`. `update_only` uses the matched-row
  `UPDATE` result; `create_only` uses a normal-equality, collation-aware
  existence probe before inserting; policy skips are reported as
  `skipped_no_match`. `fill_empty` uses target type metadata so character
  blanks are conditional while non-character non-NULL values (including zero)
  remain unchanged. Append-only, replace, and mirror shapes are rejected before
  any write. `match_policy` is also rejected for mirror by the shared sync
  validator, preserving the PostgreSQL/MySQL mirror contract.

### 7. Managed DDL follows ADR 0016; query read-back and plan coverage remain separate

As of the v1.5.4 plan item for issue #1461, `manage_table` and `on_schema_change`
follow ADR 0016 for SQL Server. Managed creation and nullable additions use
bracket-quoted, schema-qualified T-SQL; declared portable types take precedence,
source cursor metadata is the next fallback, and `NVARCHAR(MAX)` is the final
fallback. String/JSON/fallback key columns are bounded to `NVARCHAR(450)`.
Existing merge targets must still have a full, exact primary/unique key matching
`upsert_key`; drt verifies but never changes that constraint. Identity, computed,
rowversion, and temporal generated columns are excluded from managed writes.
The shared SQL base commits DDL before loading and records executed statements.
Dry-run and plan paths return the DDL without executing it.
**Implementation status (2026-12-23):** Managed SQL Server tables are shipped
in v1.5.0. The paragraph above is the accepted design record; the shipped
implementation follows it for `manage_table` and `on_schema_change`.

Implement `QueryableDestination` for `drt test`, then add SQL Server cases to
the destination read paths used by true diff and failure-row sampling. A
destination that implements only the scalar Protocol must be documented as
having degraded diff behavior, exactly as the Protocol docstring requires.
`drt plan`, dry-run, and exact replay must not create a table, alter schema,
write a row, or mutate destination state while reading back the target.

### 8. Declare backfill, retry, and hook capabilities conservatively

`WindowedBackfillCapable` is declared only for `mode: merge` with a verified
full unique/non-null integer key, synchronous commit, deterministic update
semantics, and a target collation/equality relation admitted by ADR 0021. The
initial recommendation is to refuse string, UUID, date/time, decimal, nullable,
collated, and case-insensitive keys. The case-insensitive/collation test is
mandatory because it is the SQL Server analogue of the MySQL hazard described
in ADR 0021; the vendor default-collation claim remains **verify before
implementation**.

Retry policy is operation-specific:

- connection establishment before a write statement is sent may use a
  separately tested setup retry;
- a keyed update/insert replay after a proven pre-commit failure may be
  allowed, but only if the same key/payload and transaction outcome are known;
- any error after statement transmission, commit, or connection loss at the
  commit boundary is delivery-unknown and is surfaced without an automatic
  resend; and
- append-only `mode: insert` is blind-create/append behavior and is not
  windowed-backfill capable or automatically retried after an ambiguous write.

Do not add SQL Server destination hook execution in the first release. Join the
ADR 0022 destination hook capability only after a separate executor proves
timeouts, cancellation, transaction boundaries, query tagging, redaction, and
error attribution on the selected driver. SQL Server source hooks and
destination hooks are separate claims; the existing source-hook research does
not authorize destination hooks.

### 9. Register lazily and add only local, no-cloud smoke coverage

Add the config and destination to the lazy registry tables; do not add a
connector-specific branch to CLI or MCP code. Add a connector doc and the
registry's normal plan-coverage/documentation surfaces when code lands. There
is no ADR index in `docs/adr` in this checkout, so no index update is required
for this ADR alone.

The first real integration tier must be a SQL Server container in
`tests/integration/local_sql`, gated by `require_docker()`, with no cloud
credentials or hosted service. It must cover the selected driver, SQL auth,
TLS setting actually exposed, identifier quoting, schema qualification,
insert/upsert, duplicate keys, parameter splitting, batch rollback and
row-by-row replay,
transaction rollback, generated columns, managed DDL, replace, mirror, plan
read-back, and retry-ambiguity classification. Azure SQL Database, Azure
Synapse, and Fabric Warehouse live smoke is **out of scope and not verified**;
the connector must not claim those targets merely because they speak a TDS-like
protocol.

## Non-goals

- Adding a second SQL Server driver or an ODBC/DSN abstraction in the first
  release.
- Azure AD, managed identity, integrated security, or token-based auth.
- Azure SQL Database, Azure Synapse, or Microsoft Fabric Warehouse support;
  each is **not verified**.
- A generic SQL Server `MERGE` implementation, trigger/output integration, or
  a claim that `MERGE` is safe under all concurrency patterns.
- Automatic `IDENTITY_INSERT`, writes to rowversion/computed columns, or
  inferred precision/scale that can silently lose data.
- Cross-database or four-part targets, cross-server writes, or distributed
  transactions. Swap remains limited to the plain-table metadata contract
  above; it does not claim Azure SQL, Synapse, or Fabric behavior.
- SQL Server as a warehouse state/history/DLQ backend. Destination support and
  state-backend support are separate capabilities in this repository.
- Destination-side arbitrary hooks in the first release.
- Cloud spend or vendor-hosted live smoke for a non-priority connector.

## Alternatives

| Alternative | Why not the recommendation |
|---|---|
| `pyodbc` first | It adds a driver-manager and installed-ODBC-driver dependency, plus a second auth/TLS/parameter stack. Those semantics are **verify before implementation**; the repo already standardizes the source on `pymssql`. |
| Support both `pymssql` and `pyodbc` | Doubles the test matrix and makes SQL, TLS, error, cancellation, and retry claims driver-dependent before either path has destination coverage. |
| SQL Server `MERGE` | Concise set-based SQL, but duplicate-source matching, concurrency/key-range locking, triggers, `OUTPUT`, and platform restrictions are **verify before implementation**. It weakens the first implementation's row-attribution and recovery story. |
| `UPDATE` then `INSERT` without locking | Simpler, but two writers can race on a missing key. The destination must prove the locking/isolation pattern; an unlocked version is rejected. |
| Row-by-row autocommit | Easier attribution, but it breaks batch atomicity and increases the ambiguous-commit surface. Batch-first writes with row-by-row replay only after a failure preserve the normal atomic path. |
| `TRUNCATE` for every replace | Potentially fast, but foreign-key, identity, trigger, permission, and transaction semantics are **verify before implementation**. Use only after container tests; otherwise use the conservative transactional delete path. |
| `sp_rename` shadow swap | Implemented only for plain tables after live verification of quoted renames, transaction rollback, schema-modification locking, and guard refusal. Tables with metadata that `SELECT INTO` would lose are rejected before staging and again at cutover. |
| Temp-table/TVP bulk upsert immediately | Could reduce round trips, but temp connection lifetime, TVP support, permissions, generated-column handling, and the 2100-parameter interaction are **verify before implementation**. Start with a correctness path and add set-based staging only with tests. |
| Claim Synapse/Fabric/Azure SQL compatibility from TDS similarity | Protocol similarity does not prove statement, transaction, DDL, MERGE, or driver behavior. These targets are explicitly not verified. |

## Consequences

Positive consequences:

- The destination reuses the repository's SQL base lifecycle and additive
  capability model without changing frozen Protocols.
- Keyed writes have a clear concurrency and retry-safety design centered on an
  explicit transaction, unique key, and delivery-unknown boundary.
- Bracket quoting, schema qualification, generated-column rules, and parameter
  budgeting are explicit before implementation can accidentally encode them.
- Managed tables, plan/diff, mirror, and backfill are independently gated, so a
  working insert path cannot silently imply unsupported advanced behavior.
- Local container smoke is repeatable and incurs no Azure or other cloud spend.

Costs and risks:

- `UPDATE`-then-`INSERT` may use more statements than a `MERGE` or staged bulk
  path until a proven set-based optimization is added.
- Row-by-row replay after a batch failure and conservative 2000-parameter budgeting may reduce throughput.
- The first backfill allowlist will be narrow, especially for string keys and
  collations.
- SQL-auth-only and no TLS-control claim may be insufficient for some operators;
  the correct response is a verified additive capability, not guessed flags.
- Replace remains unsupported because the current `BaseSqlDestination`
  connection lifecycle cannot keep a destructive first-batch operation atomic
  across later batches. Mirror and true diff require more than a basic `load()`
  method and remain unsupported until SQL Server has a bounded staging design.

**Implementation status (2026-12-23):** This limitation note predates v1.5.0.
`replace_strategy: truncate` is supported, and `replace_strategy: swap` is
supported for plain tables. Mirror and true diff remain unsupported.

## Compatibility

This is additive for existing users. No existing profile, destination type,
frozen Protocol, or sync configuration changes. A new `type: sqlserver`
destination is unavailable until its config and registry entry land. Existing
`type: sqlserver` source profiles remain source-only and continue using the
current `pymssql` path.

**Implementation status (2026-12-23):** The compatibility paragraph records
the pre-shipping state. `type: sqlserver` is now also a destination; the source
profile remains source-only.

The destination must fail closed when an unsupported capability is requested:

- `mode: insert` never implies keyed upsert or backfill safety;
- `mode: merge` without a usable key fails before extraction/write;
- `replace` fails unless `ModeCapable` declares the requested value; SQL Server
  deliberately does not declare `mirror` until bounded finalization staging is
  implemented;
- `manage_table`/`on_schema_change` use the ADR 0016 managed-table capability;
- `drt plan` reports unavailable/degraded coverage when read-back is not
  implemented; and
- Azure SQL/Synapse/Fabric Warehouse are documented as **not verified**, not as
  supported aliases.

## Implementation plan

| Phase | Work | Exit criteria |
|---|---|---|
| 0. Owner decisions and driver probe | Confirm `pymssql`, SQL auth scope, TLS stance, supported SQL Server version, schema/table naming, generated-column policy, and whether any target is Azure/Synapse/Fabric. Probe exact driver connect/transaction/error behavior. | Decisions recorded; every unverified vendor item has a test or remains explicitly unsupported. |
| 1. Config and registry | Add destination config, lazy destination module, env-secret resolution, bracket quoting, connection/test-connection path, and `[sqlserver]` extra reuse. | Validation, no-secret config round trips, missing-extra error, registry/CLI/MCP discovery tests pass. |
| 2. Insert and keyed write core | Implement parameterized insert and transaction-scoped `UPDATE`-then-`INSERT`; reject duplicate/null keys; implement parameter budget, batch rollback with row-by-row replay, row errors, rollback, and delivery-unknown handling. | Unit driver doubles plus SQL Server container prove commit/rollback, row attribution, duplicate handling, 2100-boundary splits, and concurrent-key behavior. |
| 3. Managed tables and types | Implement catalog introspection, conservative mappings, identity/rowversion/computed exclusion/error rules, `manage_table`, and dry-run/plan DDL reporting. | ADR 0016 matrix passes against a real container; no destructive schema changes; reset state is proven on all exits. |
| 4. Query and plan/diff | Implement `QueryableDestination`, keyed target read-back, query.py fetch paths, diff limitations, and plan coverage. | `drt test`, dry-run diff, plan, and exact-replay read-only tests show no writes/DDL. |
| 5. Replace and mirror | Prove transactional truncate and plain-table `sp_rename` swap; keep mirror deferred until bounded finalization staging and delete guards are independently proven. | Container tests cover truncate batches, swap cutover/failure, metadata refusal, delete guards, and restart cleanup. |
| 6. Backfill and hooks | Add `WindowedBackfillCapable` only for the verified integer-key subset. Add destination hooks only if ADR 0022's executor contract is implemented. | Backfill allowlist and key-equality tests pass; hooks remain rejected unless fully verified. |
| 7. Documentation and drift | Add connector docs, plan coverage, README/skill inventory entries, local smoke wiring, and any generated indexes if introduced. | `scripts/check_drift.sh`, docs tests, full unit suite, and local SQL smoke pass; no cloud smoke is added. |

**Implementation status (2026-12-23):** The insert, keyed merge, managed-table,
and truncate-replace slices are complete in v1.5.0. Plain-table swap is now an
Unreleased/v1.5.4 addition; mirror remains deferred.

## Test tiers and cost policy

| Tier | Scope | Cost/requirement | Status for this ADR |
|---|---|---|---|
| Unit | Config validation, lazy import, quoting, type mapping, parameter budgeting, SQL construction, row-error indexing, retry classification, capability gates, and no-secret serialization. | No network, no cloud. | Required. |
| Driver-double contract | Simulated batch rollback/replay, commit/rollback, 2100-boundary, generated-column metadata, duplicate-key, connection failure, and ambiguous-commit paths. | No network, no cloud. | Required but insufficient alone for SQL validity. |
| Local SQL Server container | Real `pymssql` connection, SQL auth, insert/merge, locking, transactions, types, managed DDL, truncate replace, plan read-back, and cleanup. | Docker only; no cloud spend. Add to `tests/integration/local_sql` and gate with `require_docker()`. | Required before claiming the corresponding capability. |
| CI | Run unit/driver-double tests in the existing CI SQL-extra install; run the container tier when the runner's Docker daemon is available, otherwise skip with the established local-smoke gate. | Existing CI runner; no new hosted service. | Required wiring. |
| Live cloud/vendor smoke | Azure SQL Database, Azure Synapse, Fabric Warehouse, or other hosted SQL Server variants. | Prohibited for this non-priority connector under this ADR. | **Not verified; out of scope.** |

Cost policy: this ADR authorizes no new cloud spend. A cloud smoke request is a
separate owner decision and must not be implied by a green local-container
test. TDS compatibility, Azure SQL behavior, Synapse/Fabric Warehouse behavior,
driver package behavior outside the tested matrix, and vendor limits remain
**verify before implementation**.

## Decisions for the owner

Recommended answers for this draft:

1. **Driver:** approve `pymssql` and reuse `drt-core[sqlserver]`; defer pyodbc.
2. **Authentication:** SQL username/password only in v1; defer Azure AD,
   managed identity, and integrated security.
3. **TLS:** do not expose guessed flags; first verify the exact `pymssql`
   controls, then default to encrypted/verified transport if supported. Keep
   unsupported TLS controls out of the config.
4. **Keyed upsert:** approve transaction-scoped `UPDATE`-then-`INSERT` with
   proven `UPDLOCK`/`HOLDLOCK` or equivalent; do not use `MERGE` in v1.
5. **Duplicate keys:** reject duplicate upsert keys in a batch, including
   normal syncs; never depend on accidental source order.
6. **Identifiers:** approve `[ ]` quoting per component and schema-qualified
   two-part targets; default schema `dbo`; reject three-/four-part names.
7. **Batching:** reserve a 2000-parameter internal budget until the selected
   driver/server test proves the usable 2100 limit; split by parameter count.
8. **Generated columns:** never enable `IDENTITY_INSERT`; treat identity,
   rowversion, computed, and other generated columns as read-only unless a
   later verified opt-in is approved.
9. **Types:** use declared contracts where available; otherwise conservative
   `datetime2(7)`, `nvarchar(max)` for text/JSON, `bit`, `bigint`, and
   target-declared decimal/UUID types, all verified by container round-trips.
10. **Replace:** support the proven transactional truncate path with its
    fail-closed preflight and a plain-table `sp_rename` swap. Swap uses
    run-unique shadow/old names, takes a schema-modification lock before its
    cutover checks, drops the old table in the rename transaction, and refuses
    every table feature not preserved by `SELECT INTO` before staging and at
    cutover. A confirmed rollback cleans only this run's shadow in a separate
    transaction; an unknown outcome leaves all names for inspection. Recommend
    `replace_strategy: truncate` when the table object must remain stable.
11. **Mirror:** require a key and non-empty-source guard; implement a bounded
    server-side anti-join; defer `tracked`/`diff` until independently tested.
12. **Managed tables:** follow ADR 0016, default off/fail, nullable additions
    only, and no existing constraint/type migration.
13. **Backfill:** admit only synchronous keyed merge with integer, non-null,
    target-typed unique keys; reject strings until collation equality is
    proven. This is the recommended SQL Server analogue of ADR 0021's MySQL
    caution.
14. **Hooks:** do not claim destination hooks in v1; add them only through the
    separate ADR 0022 executor capability.
15. **Platform scope:** explicitly do not claim Azure SQL, Synapse, or Fabric
    Warehouse; live smoke is out of scope and must remain documented as **not
    verified**.
16. **Cost:** approve local Docker/container smoke only and authorize no new
    cloud spend for this connector.
