# ADR 0026 — DuckDB and MotherDuck destination

- **Status:** Accepted 2026-12-14 (owner approved; local DuckDB destination shipped in v1.5.0; MotherDuck remains rejected)
- **Issue:** TBD
- **Relates to:** [ADR 0005](0005-state-location-and-write-grants.md) (state
  location and write grants), [ADR 0007](0007-protocol-stability-policy.md)
  (frozen Protocols and additive capabilities), [ADR 0016](0016-managed-destination-tables.md)
  (managed destination tables), [ADR 0021](0021-windowed-backfill.md) (windowed
  backfill), [ADR 0022](0022-sync-hooks.md) (hook executor capability), and
  [ADR 0023](0023-non-idempotent-create-retries.md) (retry safety).

**Implementation status (2026-12-30):** The local DuckDB destination is shipped
with `insert`, keyed `merge`, managed tables, read-back, type-fidelity checks,
staged `sync.mode: replace` with `replace_strategy: truncate`,
destination-strategy `sync.mode: mirror`, and keyed windowed backfill for
pre-existing integer/VARCHAR targets. Replace uses a session-local staging table
and one final target `DELETE` + `INSERT` transaction; mirror upserts observed
keys and deletes absent keys only after a complete, successful run. The target
relation is never dropped or renamed. Tracked/diff mirror, mirror scope, hooks,
non-default `match_policy`, and MotherDuck remain unsupported.

## Context

### What this repository supports today

DuckDB is a source connector and a local-file destination. `DuckDBSource`
asserts `DuckDBProfile`, imports the optional `duckdb` driver lazily, connects to
`config.database`, streams with `fetchmany(config.fetch_size)`, and closes its
connection in `finally` (`drt/sources/duckdb.py:23-63`). The profile is only
`type`, `database` and `fetch_size`, with `database` documented as a local path
or `:memory:` (`drt/config/profiles.py:72-80`). The built-in registry registers
`duckdb` in both source and destination tables. The destination supports
transactional append/keyed writes and local managed CREATE/ALTER DDL; MotherDuck
remains unverified and rejected.

The source-side path already leaves room for MotherDuck, but this is not a
verified MotherDuck integration. `credentials.py` treats `md:` and
`motherduck:` as remote DuckDB database strings and leaves them untouched during
project-relative path resolution (`drt/config/credentials.py:88-92`,
`drt/config/credentials.py:112-143`). It then passes the string through the
ordinary `DuckDBProfile` loader/dumper, which has no token field
(`drt/config/credentials.py:348-360`). The repository's warehouse trigger
research explicitly says that `duckdb.connect("md:...")` is currently only a
passthrough accident, that drt has no MotherDuck profile, and that no live
MotherDuck behavior has been established (`docs/research/warehouse-trigger-matrix.md:408-440`).

DuckDB support is already an optional extra, not a core dependency:
`duckdb>=0.10` is declared under `[project.optional-dependencies].duckdb`
(`pyproject.toml:68-78`). The destination should reuse that extra and lazy
import behavior. It must not add an SDK or require MotherDuck credentials for a
local file.

### The destination seam and existing SQL machinery

The frozen `Destination` Protocol is only `load(records, config,
sync_options) -> SyncResult` (`drt/destinations/base.py:130-162`). The repository
uses additive structural capabilities for everything beyond that method:

- `WindowedBackfillCapable` is fail-closed and requires an explicit
  `backfill_unsupported_reason()` (`drt/destinations/base.py:181-225`).
- `ManagedDestinationTableCapable` owns `prepare_table()` and
  `reset_write_state()` for read-only schema checks and DDL reporting
  (`drt/destinations/base.py:237-265`).
- `ModeCapable` gates `replace` and `mirror`; ordinary `full`, `incremental` and
  `upsert` do not need declaration (`drt/destinations/base.py:321-343`).
- `QueryableDestination` is the narrow scalar-query capability used by `drt
  test`; it is not a general SQL executor, and its docstring explicitly says
  that true diff and failure-row storage need additional read paths
  (`drt/destinations/base.py:459-501`).
- `PendingFlushCapable` is only for asynchronous destinations; a synchronous
  DuckDB write should not implement it (`drt/destinations/base.py:165-179`).

`BaseSqlDestination` already owns per-sync mutable state, heterogeneous-batch
column handling, managed-table preparation, replace/mirror orchestration and
finalization; dialect-specific connection, quoting and write SQL intentionally
remain in subclasses (`drt/destinations/sql_base.py:1-19`, `:142-185`). Shared
SQL helpers provide identifier quoting, mirror guards and query-tag comments
(`drt/destinations/sql_utils.py:16-42`, `:90-199`, `:202-284`). DuckDB should
reuse these seams, but it must not inherit `ModeCapable` or unrelated SQL-base
orchestration. DuckDB implements the additive managed-table capability on its
concrete class and proves it against real DuckDB files. The destination guide makes this explicit:
advanced modes must be declared on the concrete class, and SQL validity needs
real database tests rather than only mocks (`docs/guides/building-a-destination.md:199-245`).

The closest destination patterns are:

- PostgreSQL uses keyed `INSERT ... ON CONFLICT`, supports `replace` and
  `mirror`, implements `QueryableDestination`, and declares keyed writes safe
  for windowed backfill (`drt/destinations/postgres.py:146-160`, `:267-286`,
  `:288-337`, `:528-530`). Its config requires `upsert_key` and optionally
  enables `manage_table` and `on_schema_change`
  (`drt/config/destinations_sql.py:223-235`).
- Snowflake and Databricks expose `mode: insert|merge`, require a key for
  merge/mirror, implement `replace`/`mirror`, and use `MERGE` for keyed writes
  (`drt/config/destinations_sql.py:23-70`, `:105-148`; `drt/destinations/snowflake.py:175-185`,
  `:360-470`, `:528-534`; `drt/destinations/databricks.py:196-208`, `:500-644`,
  `:772-778`).
- BigQuery uses streaming insert and temp-table `MERGE`, has replace/mirror and
  mirror diff support, and adds native job labels for query tags
  (`drt/destinations/bigquery.py:1-37`, `:69-81`, `:910-925`). It is intentionally
  only partial for `drt plan`: append-only insert is plan-able, while merge,
  mirror and replace need target read-back that it does not currently expose
  (`drt/engine/plan_coverage.py:14-35`, `:70-84`).

### Retry safety, transactions and local concurrency

ADR 0023 classifies retry behavior by the operation's commit semantics rather
than by HTTP verb. Its ledger is check-then-send-then-mark, and it cannot close
the ambiguous-success window inside one destination call
(`drt/state/idempotency.py:21-30`, `:125-169`; `docs/adr/0023-non-idempotent-create-retries.md:111-139`).
DuckDB is not an HTTP blind-create destination. A local DuckDB `execute()` or
transaction is synchronous from drt's point of view, so the proposed connector
must not route SQL writes through the HTTP retry helper. A driver exception
before commit is retryable only when the connector can prove that no commit
occurred; an error at or after a commit boundary is delivery-unknown and must
surface for operator retry/reconciliation. This classification is a design
requirement, not a claim that every DuckDB or MotherDuck transport failure can
be distinguished.

The repository's own research records DuckDB as single-writer for local files,
with file locking and read-only multi-reader behavior, but this is research
input rather than a destination implementation (`docs/research/warehouse-trigger-matrix.md:415-435`).
The ADR does not claim a specific MotherDuck isolation, read-scaling, token,
connection-pool, free-tier, quota or concurrent-writer guarantee. Those facts
are **unverified in this checkout** and must be checked against the selected
DuckDB driver and current MotherDuck documentation before implementation.

### Backfill, plan/diff and hooks are capability contracts

ADR 0021 requires a destination to opt into windowed backfill only when replay
is safe, and its current allowlist is PostgreSQL, MySQL, Snowflake, BigQuery and
Databricks (`tests/unit/test_backfill_destinations.py:29-47`). A keyed DuckDB
`ON CONFLICT` path is a candidate for the same capability; append-only insert is
not. The current engine still treats this capability as explicit and
fail-closed (`drt/engine/sync.py:615-618`).

`drt plan` is read-only and recomputes the destination-facing change set; the
plan path must never create a DuckDB table, write state or mutate a MotherDuck
database (`docs/adr/0021-windowed-backfill.md:131-140`). A DuckDB destination
can make plan/dry-run diff honest by implementing keyed target read-back. That
is distinct from source-side `incremental_strategy: diff`: only BigQuery,
PostgreSQL, Snowflake and Databricks currently expose a `SnapshotDiffSource`
path in this repository (`drt/sources/bigquery.py:23`, `:374-510`; `drt/sources/postgres.py:23`,
`:386-556`; `drt/sources/snowflake.py:27`, `:413-583`; `drt/sources/databricks.py:26`,
`:433-619`). DuckDB source support for two-sided windows exists, but its source
does not currently implement snapshot diff (`drt/sources/duckdb.py:20-61`).

ADR 0022 separates arbitrary hook execution from `QueryableDestination`: the
first planned destination hook set is PostgreSQL, MySQL, ClickHouse, Snowflake
and Databricks, while DuckDB was initially listed only among source-hook candidates
(`docs/adr/0022-sync-hooks.md:106-141`, `:227-249`). A DuckDB destination must
not claim hook support merely because it can run a scalar query. It may join the
  `SqlHookDestination` capability later only after timeout/cancellation,
  transaction, error and query-tag behavior satisfy ADR 0022's executor contract.
  That proof now exists for local file-backed DuckDB: the destination accepts
  one statement, uses an explicit phase transaction, and bounds execution with
  the Python driver's `interrupt()` watchdog. MotherDuck and ephemeral
  Delta/Iceberg adapters remain excluded.

### State, history, DLQ and idempotency

The warehouse state factory currently supports PostgreSQL, Snowflake, Databricks
and BigQuery only; it rejects other profiles and permits the idempotency ledger
and compliance audit trail only on PostgreSQL
(`drt/state/factory.py:59-77`, `:129-211`). The ledger is an optional warehouse
capability, not a property of every SQL destination
(`drt/state/factory.py:19-35`; `drt/state/idempotency.py:125-169`).

The existing warehouse implementations are deliberately dialect-specific, not
generic SQL wrappers: PostgreSQL owns the five drt tables and atomic
`ON CONFLICT` row upserts (`drt/state/warehouse.py:1-38`), Snowflake replaces
that with `MERGE` and explicit transactions around multi-statement operations
because its connector autocommits by default (`drt/state/warehouse_snowflake.py:1-33`),
Databricks has no multi-statement transactions and avoids runtime scratch-table
DDL (`drt/state/warehouse_databricks.py:1-31`), and BigQuery has no
multi-statement transaction across query jobs (`drt/state/warehouse_bigquery.py:1-19`).
That variation is direct evidence against adding a DuckDB/MotherDuck state
backend as an incidental part of a destination connector.

This ADR recommends **no DuckDB/MotherDuck warehouse state backend in the first
destination release**. A local state backend would put mutable drt bookkeeping
inside the same single-writer file as the target and make concurrent drt
processes contend for one lock. A MotherDuck state backend would require
verified remote transaction/isolation, DDL, JSON, concurrent-writer and
credential semantics for state, history, DLQ and the optional ledger—not merely
successful target writes. Existing local, GCS/S3 and supported warehouse state
backends remain the safer choice. The destination may itself be DuckDB while
state remains local/object-store/PostgreSQL/etc.; that separation is intentional.

## Decision

### 1. Add one `duckdb` destination type, with a database URI that may be local or remote

Add a concrete `DuckDBDestinationConfig` and `DuckDBDestination`, registered as
`type: duckdb`. Reuse the source profile type `duckdb` for source-side local and
MotherDuck access; do not add a second `motherduck` profile or destination type
in the first release. The existing remote-database recognition and the single
DuckDB driver make one connector less surprising, and a future alias can be
added additively if vendor-specific configuration later proves necessary.

Proposed destination shape:

```yaml
destination:
  type: duckdb
  database: ./data/warehouse.duckdb  # local file in the first destination slice
  table: mart.users
  mode: merge                         # insert | merge
  upsert_key: [id]                    # required for merge and sync.mode: mirror
  manage_table: true
  on_schema_change: append_new_columns # fail | ignore | append_new_columns
  token_env: MOTHERDUCK_TOKEN         # remote only; name of an environment variable
```

`database` is a path/URI, not a free-form SQL identifier. Relative local paths
resolve against the project directory using the existing path rules. In the
current local-file destination slice, empty and `:memory:` databases are
rejected because each load opens a fresh connection; the source profile may
still use `:memory:`. `md:` and
`motherduck:` are accepted as remote forms only after a live driver check proves
both forms and their normalization rules. Until then, the implementation must
fail with a clear "remote URI semantics unverified" error rather than silently
treating a remote string as a local path.

There is no inline `token` field. `token_env` names an environment variable and
the implementation resolves it through the existing secret-resolution rules
(`drt/config/credentials.py:156-232`). The resolved value is passed to the
DuckDB connection using the driver setting named `motherduck_token` only after
that exact driver contract is verified. The default environment variable name,
whether a lowercase `motherduck_token` is accepted, whether `MOTHERDUCK_TOKEN`
is required, and whether the driver accepts `config=` versus a DSN parameter are
all **verify-before-implementation** items. Profiles and generated examples
must store only `token_env`, never the token value; the existing profile writer's
principle is that profile files contain env-var names rather than secrets
(`drt/config/credentials.py:648-672`).

Extend `DuckDBProfile` additively with the same optional `token_env` only if the
verified driver requires it for source-side MotherDuck reads. Keep `type:
duckdb`; a `type: motherduck` alias would duplicate path resolution, registry,
docs and capability matrices without adding a proven capability.

### 2. Match the warehouse destination mode vocabulary, using DuckDB-native keyed SQL

The destination config uses `mode: insert|merge`, matching BigQuery, Snowflake
and Databricks. The engine's `sync.mode` remains the existing `full`,
`incremental`, `upsert`, `replace` or `mirror` policy.

- `mode: insert` issues parameterized `INSERT` and is append-only. It is not
  eligible for windowed backfill unless a future explicit append replay policy
  is designed.
- `mode: merge` requires a non-empty `upsert_key` and uses
  `INSERT ... ON CONFLICT (<keys>) DO UPDATE` with a real primary/unique
  constraint. Do not use `MERGE` in the first implementation unless a
  compatibility test proves it is needed; `ON CONFLICT` keeps the local and
  remote path closer to one tested SQL shape. Composite keys are supported.
- `sync.mode: replace` uses `replace_strategy: truncate` only. DuckDB stages
  source rows in a temporary table tied to the writer connection, and
  `finalize_sync` performs one explicit transaction that deletes and reinserts
  into the existing target relation. The target's constraints, types, defaults,
  indexes, and dependent views therefore survive. The engine calls finalization
  only after complete extraction; reset/connection close discards abandoned
  staging. `replace_strategy: swap` is refused because this implementation never
  renames the target.
- `sync.mode: mirror` remains unsupported. It is refused rather than treated as
  a keyed merge, because DuckDB has no implemented safe delete-finalization
  contract for this destination slice.
- `sync.write_policy: fill_empty` is not declared initially. Add it only after
  DuckDB type-aware tests prove NULL/empty-string behavior for scalar and JSON
  columns; otherwise reject it rather than silently overwriting values.

The destination declares `ModeCapable`, `QueryableDestination`,
`ManagedDestinationTableCapable` and `WindowedBackfillCapable` separately and
only when the corresponding implementation slice is complete. It does not
change any frozen Protocol.

### 3. Use explicit synchronous transactions and bounded parameterized batches

Open one destination connection for the sync write state, reuse it across batch
loads and finalization, and close/reset it from `reset_write_state()` on every
exit path. Ordinary insert/merge batches use parameterized `executemany` (or
equivalent bounded parameter batches) and explicit commits at the existing
destination batch boundary. Replace and mirror keep the destructive operation
and its finalization in an explicit transaction wherever the verified DuckDB
driver supports that boundary; if a DDL operation auto-commits, the connector
must document the non-atomic seam and fail guards closed.

Start with `executemany`, not an Arrow or Appender fast path. The engine already
hands a destination a bounded `list[dict]`, heterogeneous-batch handling is
load-bearing in `BaseSqlDestination`, and Arrow/Appender behavior for sparse
rows, JSON, defaults, transactions and MotherDuck is not established here.
Benchmark an Arrow/appender path later only if it preserves the same column
signature, error attribution and transaction contract.

Retry classification is SQL-specific: no automatic HTTP-style retry around a
write. A connection failure before the first statement may be retried only by a
future explicitly classified connection setup helper; a failure during or after
a transaction commit is delivery-unknown. The destination must leave the
transaction rolled back when the driver proves it is still active, reset its
write state, and surface an actionable error otherwise. This is the DuckDB
application of ADR 0023's operation-based retry rule, not a claim that a lost
remote MotherDuck connection is always knowable.

### 4. Make local-file and MotherDuck concurrency conservative

For a local database path, use a process-local mutex keyed by the canonical
database path and rely on DuckDB's own writer lock across processes. If another
process holds the file, fail fast with a stable destination error that names the
database and recommends serializing writers or using a separate file. Do not
poll/retry a locked file automatically: the lock error is not evidence that no
previous write committed, and hidden retries would make the commit boundary
ambiguous.

For `md:`/`motherduck:` connections, use one write connection per sync and no
drt promise of cross-process serialization, read scaling, transaction
isolation, connection pooling or multi-writer behavior until MotherDuck and the
selected DuckDB driver are live-verified. A process-local same-target mutex is
still useful to prevent accidental `--threads` overlap inside one drt process,
but it is not a distributed lock. Concurrent remote readers/writers remain
operator/vendor behavior and must be documented as such.

### 5. Implement managed tables and conservative type mapping

`manage_table` and `on_schema_change` follow ADR 0016 and the existing
`ManagedDestinationTableCapable` contract. Missing tables may be created only
when `manage_table: true`; existing tables are introspected before writes;
`fail`, `ignore` and `append_new_columns` have the same meaning as PostgreSQL
and MySQL. drt never drops or retypes existing columns and never adds a missing
constraint to an existing table. A merge target without a usable unique/primary
constraint on every `upsert_key` fails before the first write.

The initial managed-table mapping is deliberately conservative and must be
validated against the installed DuckDB driver:

| Source value family | Proposed DuckDB type | Rule |
|---|---|---|
| bool | `BOOLEAN` | Never treat `bool` as an integer. |
| int | `BIGINT` / `HUGEINT` | Infer from every row; detect overflow before binding. |
| float | `DOUBLE` | Preserve NULL; do not stringify. |
| `Decimal` | `DECIMAL` with a verified precision/scale policy | Refuse lossy inference. |
| date/datetime | `DATE` / `TIMESTAMP` | Normalize aware datetimes as the engine already does for state. |
| bytes | `BLOB` | Bind bytes, not repr text. |
| dict/list | `JSON` only when the driver and target version prove it | Otherwise require an explicit existing column type. |
| unknown/all-null | no inferred DDL | Require a declared contract or pre-created table. |

`DESCRIBE`/`PRAGMA` metadata, identifier quoting, JSON binding and unique-key
introspection are implementation details to be proven with local DuckDB tests;
the ADR does not assume that DuckDB metadata strings match PostgreSQL,
Snowflake or Databricks.

### 6. Make read-back, dry-run, plan and diff honest

The destination implements `QueryableDestination` with a fully quoted table
name and scalar test query. It also implements the destination read helpers
needed by `drt/engine/diff.py`: keyed reads for change classification, full key
reads for destination mirror preview, and target reads for replace planning.
The plan coverage declaration should be `available` only after those helpers
and real SQL tests exist; until then it is `partial` or `unavailable`, never an
optimistic entry.

`drt run --dry-run --diff`, `drt plan`, plan recomputation inside `apply`, and
config validation perform no writes, no table creation, no mirror temp-table
creation and no state/history/DLQ mutations. Managed-table preparation returns
would-run DDL exactly as the existing `SyncResult.ddl` path does. `mirror` and
`replace` previews must use the same delete/key predicates as execution, with
the existing distinct mirror-delete labels described in
`docs/guides/dry-run-and-diff.md:56-75`.

### 7. Declare backfill only for keyed merge

Implement `WindowedBackfillCapable` only for `mode: merge` with a non-empty,
validated `upsert_key` and a pre-existing exact PRIMARY KEY/UNIQUE constraint
whose key columns are NOT NULL and have integer/VARCHAR target types. Its
reason for `mode: insert` is append-only replay risk. Managed-table creation is
rejected for backfill because the target proof must complete before extraction.
The key-equality contract is recorded in ADR 0021 and covered by the backfill
allowlist tests plus real DuckDB target-preflight and replay tests.
`PendingFlushCapable` is not needed: DuckDB writes are synchronous once the
driver call returns, subject to the delivery-unknown caveat at a
connection/commit failure.

This does not make `sync.backfill` generally available today. ADR 0021 is
accepted but its execution slices are still evolving; the new destination joins
the allowlist only when the engine's current feature gate and the destination
tests agree.

### 8. Add query tags and hooks through existing additive capabilities

Every destination SQL statement receives the universal comment tag through the
shared `TaggedCursor`/`tag_query` seam (`drt/destinations/sql_utils.py:202-284`).
DuckDB has no verified native job/session tagging in this repository, so the
comment is the only initial attribution. If MotherDuck exposes a native tag,
add it only after live verification and retain the comment for consistency.

The destination does not initially implement `SqlHookDestination`. Once ADR
0022's executor capability exists, add DuckDB only if the driver provides a
real per-statement timeout and cancellation/connection-close behavior, explicit
transaction handling, safe error classification and the same query-tag path.
`QueryableDestination.execute_test_query()` must not be repurposed for hooks.

### 9. Do not add DuckDB/MotherDuck warehouse state in this release

State, history, DLQ and the optional idempotency ledger continue to use the
configured state backend, independent of the destination database. No
`DuckDBWarehouseStateStore`, `MotherDuckWarehouseStateStore`, or state-factory
special case is added in the destination PR. Reconsider only in a separate ADR
after real tests prove concurrent process behavior, schema migration, remote
transactionality and a safe ledger implementation. In particular, a destination
upsert key does not make DuckDB a warehouse state backend.

### 10. Keep the dependency and connector registration small

Reuse `drt-core[duckdb]`; do not add a MotherDuck SDK or a mandatory core
dependency. Add the config class to the destination union, the lazy registry
destination table, generated schema and plan-coverage matrix. The lazy registry
is the required extension point: built-in implementation modules are imported
only when selected (`drt/connectors/registry.py:26-43`, `:293-299`), so adding
DuckDB must not import the driver for users who do not install the extra.

## Warehouse connector capability levels

This is the capability baseline for the warehouse/table connectors present in
the repository. “Diff” distinguishes source snapshot-diff extraction from
destination plan/dry-run read-back. “Hooks” records the ADR 0022 design status,
not an assumption that an accepted ADR has already been implemented. “Live
smoke” means a checked-in real-I/O smoke, not a mock or a unit test.

| Connector | Source / destination | Modes | Diff | Warehouse state backend | Windowed backfill | Hooks | Query tags | Live smoke / references |
|---|---|---|---|---|---|---|---|---|
| BigQuery | Source + destination (`registry.py:438-440`, `:422-425`) | Destination `insert|merge`; `replace|mirror` (`bigquery.py:1-26`, `:910-912`) | Source snapshot diff; destination plan **partial** (`sources/bigquery.py:374-510`, `plan_coverage.py:80-84`) | Yes: state/history/DLQ; no ledger/audit (`state/factory.py:191-203`) | Yes, keyed merge only (`tests/unit/test_backfill_destinations.py:29-47`) | Source `pre_extract` hooks supported with server-side job timeout, client cancellation, and terminal-state confirmation; destination hook excluded until executor/read-back work (`0022:14-23`) | Native BigQuery labels plus SQL comment (`bigquery.py:918-925`) | `tests/integration/dwh/test_bigquery_*_smoke.py`; gated in `tests/integration/dwh/README.md:1-21` |
| Snowflake | Source + destination | Destination `insert|merge`; `replace|mirror` (`config/destinations_sql.py:23-50`, `snowflake.py:528-530`) | Source snapshot diff; destination plan available (`sources/snowflake.py:413-583`, `plan_coverage.py:77-79`) | Yes; no ledger/audit (`state/factory.py:165-177`) | Yes, keyed merge only | Source + destination hook candidate in ADR 0022 (`0022:227-249`) | Native `QUERY_TAG` plus SQL comment (`sources/snowflake.py:227-246`, `sql_utils.py:202-268`) | `tests/integration/dwh/test_snowflake_*_smoke.py` |
| Databricks | Source + destination | Destination `insert|merge`; `replace|mirror` (`config/destinations_sql.py:105-145`, `databricks.py:772-778`) | Source snapshot diff; destination plan available (`sources/databricks.py:433-619`, `plan_coverage.py:77-79`) | Yes; no ledger/audit (`state/factory.py:178-190`) | Yes, keyed merge only | Source + destination hook candidate in ADR 0022 | Native `query_tags` plus SQL comment (`sources/databricks.py:237-263`, `sql_utils.py:202-268`) | `tests/integration/dwh/test_databricks_*_smoke.py` |
| PostgreSQL | Source + destination | Keyed upsert; `replace|mirror` (`postgres.py:146-160`, `:528-530`) | Source snapshot diff; destination plan available and managed DDL preview | Yes, including ledger/audit (`state/factory.py:141-164`) | Yes, keyed upsert | Source + destination hook candidate in ADR 0022 | SQL comment; no native tag in source (`sources/postgres.py:203-204`) | `tests/integration/local_sql/*`; warehouse state and ledger smokes |
| MySQL | Source + destination | Keyed upsert; `replace|mirror` (`mysql.py:106-117`, `:590`) | No source snapshot diff; destination plan available | No warehouse state backend in factory | Yes, keyed upsert | Source + destination hook candidate in ADR 0022 | SQL comment; source tags unused (`sources/mysql.py:118-118`) | Local SQL smoke suite, including managed/match policy |
| ClickHouse | Source + destination | `replace|mirror` (`clickhouse.py:92-92`) | No source snapshot diff; destination plan available; mirror diff supported | No warehouse state backend in factory | No destination backfill declaration | Source + destination hook candidate in ADR 0022 | SQL comment via `tag_query`; source tags unused (`sources/clickhouse.py:104-115`) | `tests/integration/local_sql/test_clickhouse_runtime_guards_smoke.py` |
| DuckDB (local destination managed-table slice) | Source + local-file destination (`duckdb.py`; registry source and destination tables) | Destination `insert|merge`; staged `replace` with `truncate`; destination-strategy `mirror`; no tracked/diff mirror or scope | No source snapshot diff; destination plan available through read-only keyed target rows, physical replace-delete preview, and managed DDL preview (`destinations/query.py`, `engine/plan_coverage.py`) | No | Yes, keyed merge only; existing exact key constraint and integer/VARCHAR target types required | Source `pre_extract` and local file-backed destination `post_load` hooks; one statement with interrupt watchdog; MotherDuck remains deferred | SQL comment only; source and destination have no native tag | `tests/unit/test_duckdb_destination_config.py`, `tests/unit/test_duckdb_destination_hooks.py`, `tests/integration/test_duckdb_destination.py`, `tests/integration/test_duckdb_destination_hooks.py` |
| SQLite | Source only (`sqlite.py:23-75`; registry source table) | None | No source snapshot diff; no destination plan | No | Source query shape support | Source hook candidate in ADR 0022; no destination | SQL comment only | Unit/source tests; no warehouse smoke |
| Redshift | Source only (`redshift.py:30-144`; registry source table) | None | No source snapshot diff implementation | No | Source query shape support | Source hook candidate in ADR 0022; no destination | SQL comment only; source tags unused | No checked-in Redshift live smoke |
| SQL Server | Source only (`sqlserver.py:26-124`; registry source table) | None | No source snapshot diff implementation | No | Source query shape support | Source hook candidate in ADR 0022; no destination | SQL comment only; source tags unused | No checked-in SQL Server live smoke |
| Delta Lake | Source only (`deltalake.py:33-91`; registry source table) | No snapshot diff; ephemeral DuckDB/Arrow query | No destination | No | Source query shape support | Explicitly rejected for hooks because an external session cannot see the registered Arrow object (`0022:110-117`, `:227-232`) | SQL comment only | Source unit tests; no writer smoke |
| Iceberg | Source only (`iceberg.py:42-84`; registry source table) | No snapshot diff; ephemeral DuckDB/Arrow query | No destination | No | Source query shape support | Explicitly rejected for hooks for the same ephemeral-registration reason | SQL comment only | Source unit tests; no writer smoke |

**Implementation status (2026-12-30):** This table is a historical baseline.
SQL Server is now also registered as a destination with `insert`, keyed
`merge`, managed tables, and truncate replacement. DuckDB now also has staged
truncate replacement and keyed local windowed backfill; the row above records
its current local-file limits.

The proposed DuckDB destination targets the BigQuery/Snowflake/Databricks
destination tier where local semantics make it sensible: insert/merge,
replace/mirror after real verification, keyed plan/diff, managed tables,
queryable read-back, and keyed windowed backfill. It does not imply that all
source-side snapshot-diff, remote concurrency, hook, or warehouse-state
features become symmetric automatically.

## Non-goals

- A separate MotherDuck SDK, hosted control plane, account provisioning flow,
  free-tier/quota promise, or vendor-specific scheduler.
- Inline MotherDuck tokens, credentials in YAML, or a `motherduck_token` literal
  field that stores secret material.
- A second `motherduck` connector type in the first release.
- Distributed locking, cross-process coordination, or a claim-before-send
  idempotency ledger for local files or MotherDuck.
- Making DuckDB a supported warehouse state/history/DLQ backend in this ADR.
- Automatic HTTP-style retries around DuckDB SQL writes or guessing whether a
  lost MotherDuck connection committed.
- Arrow/Appender optimization before correctness, sparse-row behavior,
  transaction boundaries and real-driver tests are established.
- Supporting arbitrary DuckDB extensions, custom collations, remote object-store
  credentials, or every DuckDB logical type in inferred managed-table DDL.
- Claiming MotherDuck token names, URI aliases, read scaling, free-tier limits,
  isolation, concurrency, or connection semantics without verification.
- Changing the frozen `Source`, `Destination`, `QueryableDestination`,
  `StateManager`, `HistoryStore` or `DlqBackend` Protocols.

## Test tiers and cost policy

Owner constraint (2026-12-03): anything that is not a priority incurs **no
recurring or new cloud cost**. Live smoke already costs real money (the
Snowflake smoke account measured about $15 a month in September 2026, and the
Databricks workspace needs a manual start, #1368), so every new connector
declares its evidence tier up front, in the style of #1223 and #1282:

| Tier | Where it runs | Cost | Used here |
|---|---|---|---|
| A. Local | Normal `pytest` on every PR, including forks; no secrets | None | DuckDB local-file destination (real DuckDB, never a mock: a mock cannot prove SQL validity, #908). ClickHouse and SQL Server via testcontainers when those connectors are scheduled. |
| B. Cheap live | Nightly or manual, upstream repository only, credential-gated no-op | Small, capped by a budget alarm | MotherDuck (optional; free-tier limits are **unverified** and must be checked before any account is created). |
| C. Expensive live | Manual or weekly, narrowed to the needed test file | Material | Redshift and any warehouse needing a provisioned cluster. Not scheduled. |

Rules: no tier-B or tier-C job is added, and no cloud account is created, until
the owner approves the specific spend; connector PRs that need live evidence
ship as "not live-verified" and say so in their docs until then; AWS-based
smoke (Redshift, Athena) uses GitHub OIDC role assumption, not long-lived
keys, and shares one account with a budget alarm.

## Alternatives considered

### A. Add only a local-file destination

This is the smallest implementation and would avoid remote credential and
MotherDuck uncertainty. It would also leave the existing `md:` passthrough
behavior unexplained and force users to invent a second connector later. The
recommended URI-shaped config keeps one SQL implementation while making remote
behavior explicitly gated and documented.

### B. Add a separate `motherduck` destination and profile

This would make remote configuration visibly distinct, but it duplicates the
DuckDB driver, source, registry, schema and capability matrix. The repository
already treats remote DuckDB database strings as a profile-path concern, and no
MotherDuck-specific semantics are verified here. Rejected for the first release;
an alias can be added later without changing `type: duckdb` projects.

### C. Use `MERGE` everywhere

Snowflake, Databricks and BigQuery use `MERGE`, but their remote engines need
different staging and transaction strategies. A local DuckDB destination can
use keyed `INSERT ... ON CONFLICT`, which is closer to the existing PostgreSQL
path and avoids choosing a DuckDB `MERGE` version floor before testing. Keep
`MERGE` as a follow-up option if real MotherDuck behavior or DuckDB performance
requires it.

### D. Implement an Arrow/Appender fast path first

Arrow/Appender may improve throughput, especially for bulk local loads, but it
would introduce unverified behavior for sparse records, JSON, constraints,
transactions, per-row errors and remote connections. The current engine already
provides bounded batches. Correct parameterized SQL and real integration tests
are the better first boundary; benchmark an optimized path later.

### E. Store drt state in the same DuckDB/MotherDuck database

This would make a self-contained destination attractive, but it couples target
write locks to state/history/DLQ/ledger writes and would make a MotherDuck state
backend depend on unverified remote semantics. Existing state backends already
solve durability and cross-process sharing. Rejected for this ADR.

### F. Let DuckDB implement only the frozen `Destination` method

This would be compatible but would silently leave `drt test`, plan/diff,
managed tables, advanced modes and backfill unavailable or incorrectly inferred.
The capability model exists precisely to make those claims explicit. Rejected;
implement each additive capability only with its own tests.

### G. Rely on mocks for SQL correctness

Mocks are useful for dispatch, error accounting and capability checks, but they
cannot reject invalid DuckDB SQL, expose DDL auto-commit behavior or prove file
locking. The existing local SQL and DWH smoke suites explicitly use real
connections for these reasons (`tests/integration/dwh/README.md:1-21`).
Rejected as the sole validation strategy.

## Consequences

- DuckDB becomes a first-class destination using the existing optional extra,
  registry, SQL base, capability and docs patterns.
- Local `.duckdb` files become writable targets with conservative single-writer
  behavior. A second writer fails clearly instead of being hidden behind retry.
- MotherDuck support is useful but deliberately bounded: URI/token handling,
  remote concurrency and native tagging remain verification gates, not implied
  guarantees.
- Keyed merge, target read-back and managed DDL can make DuckDB plan/diff and
  windowed backfill as strong as the tested SQL contract, but append-only and
  unknown-type paths remain explicitly limited.
- Replace and mirror are destructive or delete-capable. They require real SQL
  tests, shared guard predicates, empty-source protection and read-only previews
  before being added to the advertised capability set.
- The destination connection remains separate from the configured state backend;
  operators must choose state durability appropriate to their deployment.
- There is no new core dependency or MotherDuck account integration, but the
  `duckdb` extra's supported version floor becomes a compatibility contract for
  destination SQL once implementation lands.
- A future hook implementation will need a separate capability and timeout/
  cancellation proof. Queryability alone does not make arbitrary hook SQL safe.
- Documentation and plan coverage must distinguish “implemented and live-tested”
  from “driver syntax likely supports it”; this ADR intentionally leaves several
  MotherDuck facts unverified.

## Compatibility

Existing source profiles remain valid. `type: duckdb`, local `database`,
`:memory:`, `fetch_size`, relative-path resolution and source streaming behavior
are unchanged. Adding optional `token_env` to the source profile is additive and
only affects remote DuckDB URIs; local profiles do not require it. No existing
destination config parses as `type: duckdb`, so the new destination union member
does not change an existing destination's meaning.

No frozen Protocol changes are needed. The destination opts into
`ModeCapable`, `QueryableDestination`, `ManagedDestinationTableCapable` and
`WindowedBackfillCapable` structurally. Unsupported capabilities fail closed;
there is no silent fallback from merge to insert, from plan to an unverified
partial plan, or from a locked file to an automatic retry.

The new `token_env`, table-management, mode and destination fields are
additive, must be included in config fingerprints/schema generation, and must
omit secret values from profiles, docs, plans, history, alerts and
`run_results.json`. Existing state backends, idempotency behavior and retry
semantics are unchanged. `CHANGELOG.md` and `ROADMAP.md` should be updated only
when implementation lands, not for this Proposed ADR alone.

## Implementation plan

| PR | Slice | Main acceptance criteria |
|---:|---|---|
| 1 | Fact-check and config contract | Verify the installed DuckDB version floor, `md:`/`motherduck:` aliases, remote token setting name, `token_env` resolution, connection kwargs, and MotherDuck current limits/connection semantics. Add config/profile models with no inline secrets, generated schema, fingerprint coverage and source-profile round trips. Do not claim unverified facts in docs. |
| 2 | Local destination foundation | Add lazy `DuckDBDestination`, `type: duckdb` config/registry wiring, local connection ownership, process-local same-path mutex, stable locked-file error, SQL comment tags, explicit transactions, parameterized `executemany`, empty-batch behavior and reset cleanup. Real local DuckDB tests must exercise insert and error/rollback paths. |
| 3 | Keyed merge and type/schema contract | Implement quoted identifiers, composite-key `ON CONFLICT`, unique-key validation, heterogeneous column signatures, conservative Python-to-DuckDB binding, managed table creation and `on_schema_change`. Real tests cover defaults, NULLs, sparse rows, JSON/bytes/date/time, hostile identifiers, duplicate keys and transaction rollback. |
| 4 | Read-back, plan and dry-run diff | Implement `QueryableDestination` plus the exact target row/key helpers used by `drt test`, `drt run --dry-run --diff` and `drt plan`. Add an honest `plan_coverage.py` entry only after the unit tests and real SQL smoke prove each declared status. Prove no writes or DDL happen in preview paths. |
| 5 | Replace, mirror and guards | Add `ModeCapable` only for tested modes. Implement replace truncate first; add swap only after real DDL/transaction verification. Implement destination/tracked mirror, optional source-diff mirror, scope, empty-source protection, delete guards and cleanup. Test concurrent same-target threads and interrupted/failing finalization. |
| 6 | Backfill and retry classification | Add keyed-merge `WindowedBackfillCapable` and ADR 0021 key-equality documentation/tests. Integrate SQL-specific connection/commit error classification without HTTP retry. Test resume after batch failure, duplicate-safe replay, delivery-unknown errors and local lock contention. |
| 7 | MotherDuck smoke and hook decision | Add optional, credential-gated `dwh_smoke`/remote smoke only after owner supplies current credentials and the vendor/driver contract is verified. Exercise source and destination `md:`/`motherduck:` forms, token handling, read/write connection behavior, remote merge/replace/mirror and cleanup. Separately decide whether DuckDB can implement ADR 0022's hook executor; do not enable hooks based on mocks. |
| 8 | Documentation and release bookkeeping | Add a connector guide, MotherDuck verification notes, retry-safety entry, plan-coverage entry, capability matrix updates, examples, and local/remote test instructions. Update `ROADMAP.md` when scheduled and `CHANGELOG.md` when shipped; include no claim about free-tier limits or token semantics that was not verified. |
| 9 | State backend follow-up (separate ADR, if desired) | Only if measured local/remote concurrency and migration tests justify it: design DuckDB/MotherDuck state/history/DLQ/ledger separately, with explicit grants, locking, schema migration, retention and cross-process guarantees. Do not fold it into the destination PR. |

## Next destination candidates

Recommended order after DuckDB destination parity:

1. **Redshift destination** — closest implementation path because
   `RedshiftSource` already uses the PostgreSQL wire/driver family; reuse only
   proven SQL behavior and add a Redshift live smoke before advertising modes.
2. **SQL Server destination** — source exists, but MERGE, identifier, transaction,
   rowcount and retry semantics need a dialect-specific implementation and real
   SQL Server validation.
3. **Athena destination** — defer until a write target and transaction/replace
   model are explicit; Athena is not automatically a mutable table destination
   merely because it is queryable.
4. **Delta Lake writer** — decide whether drt owns a local/object-store table
   writer or delegates to a catalog service; source-side ephemeral DuckDB/Arrow
   registration is not a write contract.
5. **Iceberg writer** — follow Delta only after commit, catalog, object-store,
   schema-evolution and concurrent-writer semantics are designed and live-tested.

**Implementation status (2026-12-23):** This candidate list predates the v1.5.0
SQL Server destination. SQL Server is no longer a destination candidate here;
the remaining candidates are historical follow-ups.

This order prioritizes reuse of existing driver boundaries and evidence. It does
not promise that every candidate should become a destination; Athena and
Delta/Iceberg need a separate feasibility decision before connector work.

## Decisions for the owner

Recommended answers for this Proposed ADR:

1. **Use one `duckdb` destination for local DuckDB and MotherDuck URIs?**
   **Recommended: yes.** Keep `database` as the path/URI and avoid a second
   connector until vendor-specific behavior requires one.
2. **Reuse `type: duckdb` for MotherDuck sources rather than adding
   `type: motherduck`?** **Recommended: yes.** Add an optional `token_env` to the
   existing profile only after verifying the driver connection contract.
3. **Allow inline MotherDuck tokens?** **Recommended: no.** Use `token_env` only;
   never serialize token material into YAML, profiles, plans or artifacts.
4. **What is the public token convention?** **Recommended: `token_env` names an
   environment variable, with the driver receiving a resolved
   `motherduck_token`; verify the exact environment variable spelling and
   connection keyword before implementation.** Do not assert free-tier limits
   or token behavior until verified.
5. **Use `INSERT ... ON CONFLICT` or `MERGE` for keyed writes?**
   **Recommended: `INSERT ... ON CONFLICT` first.** It is the smaller tested
   SQL surface and aligns with PostgreSQL; add `MERGE` only if a verified
   DuckDB/MotherDuck requirement or benchmark justifies it.
6. **What DuckDB version floor should the destination use?** **Recommended:
   retain the existing `duckdb>=0.10` extra initially, then raise it only if
   real SQL tests prove a higher floor is required.** Record the exact floor from
   the compatibility matrix; do not guess from current vendor marketing.
7. **Support all five sync modes?** **Recommended: support ordinary insert,
   keyed merge, replace truncate and mirror only as each capability is real-
   tested; do not advertise swap or fill-empty until their transaction/type
   contracts are proven.**
8. **How should a locked local file behave?** **Recommended: fail fast with a
   stable actionable error, with no automatic write retry.** Use a process-local
   mutex for same-process overlap and DuckDB's own cross-process lock.
9. **Should MotherDuck writes be distributed-lock coordinated by drt?**
   **Recommended: no in v1.** Serialize same-target work within one process and
   document cross-process behavior as vendor-dependent until live evidence says
   otherwise.
10. **Use `executemany` or Arrow/Appender first?** **Recommended:
    parameterized `executemany`/bounded batches.** Optimize only after real
    correctness, sparse-row and transaction tests.
11. **Should DuckDB become a warehouse state backend now?** **Recommended: no.**
    Keep state/history/DLQ/ledger independent and design any DuckDB/MotherDuck
    backend in a separate ADR after concurrency and migration evidence.
12. **Should DuckDB destination implement ADR 0022 hooks in the first PR?**
    **Recommended: no.** Add `SqlHookDestination` only after the driver proves
    per-statement timeout/cancellation, transaction and tag semantics; scalar
    queryability is insufficient. This recommendation applied to the initial
    destination PR and is superseded for local file-backed DuckDB by the
    2027-01-02 follow-up, whose real-file smoke proves the required contract.
13. **When is windowed backfill eligible?** **Recommended: keyed `mode: merge`
    only, with explicit DuckDB key-equality tests and the same fail-closed
    capability registration used by ADR 0021.**
14. **What should ship in the roadmap/changelog?** **Recommended: this ADR is
    only Proposed; update `ROADMAP.md` when scheduled and `CHANGELOG.md` when
    code and live/local smoke coverage land.**
15. **What should be next after DuckDB?** **Recommended order: Redshift,
    SQL Server, Athena feasibility, Delta writer feasibility, Iceberg writer
    feasibility.**
