# ADR 0031 — Delta Lake, Iceberg, and Athena destination writers

- **Status:** Accepted 2026-12-29 (owner approved; acceptance does not approve cloud spend or live smokes)
- **Date:** 2026-12-20
- **Issue:** [#1403](https://github.com/drt-hub/drt/issues/1403)
- **Relates to:** [ADR 0007](0007-protocol-stability-policy.md) (frozen
  destination Protocol and additive capabilities), [ADR 0016](0016-managed-destination-tables.md)
  (schema-management contract), [ADR 0021](0021-windowed-backfill.md) (key
  safety), [ADR 0023](0023-non-idempotent-create-retries.md) (ambiguous
  commits and replay), [ADR 0024](0024-rust-and-distribution-roadmap.md),
  [ADR 0026](0026-duckdb-and-motherduck-destination.md), [ADR 0027](0027-sql-server-destination.md),
  and [ADR 0030](0030-finalize-only-after-success.md).

## Decision summary

The owner should approve two direct lakehouse destinations as the first
implementation track:

1. **Delta Lake:** write local or object-store tables with the `deltalake`
   delta-rs bindings. Use Delta transactions, application transaction markers,
   and the provider-specific concurrency requirements rather than wrapping
   writes in the generic HTTP retry helper.
2. **Apache Iceberg:** write catalog-backed tables with PyIceberg. Use a local
   filesystem warehouse plus a SQLite SQL catalog for the no-cloud evidence
   tier; use REST or AWS Glue catalogs for cloud deployments.

Athena should be a later, explicitly Iceberg-only execution option. It should
not be a third generic lakehouse writer and it should not be used for the first
local implementation. A direct PyIceberg commit is cheaper, has no Athena
query-start polling, and is testable without an AWS account. An Athena path is
useful where IAM, Glue governance, or Athena-native DML is a requirement, but
it needs S3 staging, query execution, polling, and a small AWS account.

This ADR is a feasibility and design decision only. It does not add config,
connectors, dependencies, schemas, or tests.

## Evidence boundary

The labels below are deliberate:

- **Verified in repository** means this checkout proves the claim by source,
  tests, or an existing ADR.
- **Verified in current upstream documentation** means the linked upstream
  documentation was fetched on 2026-12-20. It is evidence about the library or
  service, not proof that drt has integrated it.
- **Unverified** means the claim needs a real implementation test, a live
  provider check, or both before it can become a supported drt guarantee.

The GitHub API was unavailable from the working environment while researching
#1403. The issue URL and the owner-approved `ROADMAP.md` row are retained as
the issue references; the technical scope below is based on the request and
the repository's existing source/profile design.

## What exists today

The repository has read-only connectors, not destination writers:

- `drt/sources/deltalake.py` lazily loads `DeltaTable(...).to_pyarrow_dataset()`
  and registers the dataset in DuckDB. It passes resolved `storage_options`
  and supports local paths, S3, and GCS locations.
- `drt/sources/iceberg.py` calls `load_catalog(...)`, loads one table, and
  materializes `scan().to_arrow()` before registering it in DuckDB. It passes a
  resolved `catalog_uri`, `warehouse`, and `properties` mapping.
- `DeltaLakeProfile` contains `location`, optional SQL table name, and
  `storage_options`; `IcebergProfile` contains table identifier, catalog URI,
  warehouse, catalog name, and catalog properties.
- `pyproject.toml` already has separate `deltalake` and `iceberg` extras, but
  their current lower bounds (`deltalake>=0.17`, `pyiceberg>=0.7`) are not
  evidence that the writer APIs needed below are available at every allowed
  version. The implementation must raise the lower bounds to the versions
  actually covered by its real-engine tests.

The source tests intentionally mock the optional libraries for unit coverage.
They include one real local Delta read test, but there is no real destination
write path, writer test, plan read-back, Athena connector, or cloud smoke in
this checkout.

## Library feasibility

### Delta Lake / delta-rs

**Verified in current upstream documentation:** `deltalake` can create a table
and append or overwrite a PyArrow table. `write_deltalake` accepts Arrow tables
or record-batch iterators; `schema_mode="merge"` adds columns and fills absent
columns with null, while `schema_mode="overwrite"` replaces the schema. The
Delta-rs writer documentation also exposes merge, update, delete, and
`replaceWhere` operations.

Relevant evidence:

- [Writing Delta Tables](https://delta-io.github.io/delta-rs/latest/usage/writing/)
- [Merging a table](https://delta-io.github.io/delta-rs/latest/usage/merging-tables/)
- [Append/overwrite tables](https://delta-io.github.io/delta-rs/latest/usage/appending-overwriting-delta-lake-table/)
- [Delta-rs transactions](https://delta-io.github.io/delta-rs/latest/how-delta-lake-works/delta-lake-acid-transactions/)

**Verified in current upstream documentation:** Delta-rs uses optimistic,
non-locking MVCC. It writes data files and then commits a transaction-log entry;
conflicting writers fail rather than silently clobbering the log. The table
format supplies single-table atomic visibility, not a transaction spanning
multiple Delta tables. Safe concurrency depends on storage primitives. For
AWS S3, the current Delta-rs guidance uses a DynamoDB locking provider; opting
into unsafe rename is explicitly a different contract.

**Verified in current upstream documentation:** Delta-rs supports application
transactions. `Transaction(app_id, version)` can be attached to append, merge,
update, and delete commits. Reading `transaction_version` and writing through
the same `DeltaTable` snapshot lets a retry distinguish “committed already”
from “not committed”; a conflicting application transaction is rejected. This
is the strongest direct fit for ADR 0023's ambiguous-commit rule.

Relevant evidence:

- [Idempotent writes with application transactions](https://delta-io.github.io/delta-rs/latest/usage/writing/idempotent-writes/)
- [Writing to S3 with a locking provider](https://delta-io.github.io/delta-rs/latest/usage/writing/writing-to-s3-with-locking-provider/)
- [Delta object-store credentials](https://delta-io.github.io/delta-rs/latest/usage/loading-table/)

**Unverified for drt:** the exact Python signatures and exception taxonomy at
the supported implementation version; whether every desired merge/delete
shape accepts the same commit properties; the behavior of every supported S3,
GCS, Azure, S3-compatible, and local filesystem backend; and the result of
concurrent writers under each backend. These must be tested before a connector
claims the corresponding capability.

### Apache Iceberg / PyIceberg

**Verified in current upstream documentation:** PyIceberg writes through a
catalog. It supports `append`, full `overwrite`, streaming append/overwrite
from an Arrow `RecordBatchReader` (with current documented partitioning limits),
predicate deletes, partial overwrites, and upsert. Upsert matches identifier
fields and can update existing rows and insert missing rows. Current API
reference/source also exposes `join_cols` and `snapshot_properties` for upsert,
which is useful for a drt batch marker.

Relevant evidence:

- [PyIceberg Python API: writing, deletes, overwrite, and upsert](https://py.iceberg.apache.org/api/)
- [Current `Table.upsert` API](https://github.com/apache/iceberg-python/blob/main/pyiceberg/table/__init__.py)
- [PyIceberg configuration and catalog support](https://py.iceberg.apache.org/configuration/)
- [Iceberg optimistic concurrency](https://iceberg.apache.org/spec/?h=changing#optimistic-concurrency)

**Verified in current upstream documentation:** PyIceberg supports REST, SQL,
Hive, Glue, and DynamoDB catalog types. SQLite-backed SQL catalogs are
explicitly development-only because SQLite is not a concurrency solution. A
local file warehouse plus SQLite catalog is nevertheless an appropriate
repeatable evidence tier for writer behavior, metadata, schema evolution, and
read-back.

**Unverified for drt:** the minimum PyIceberg release containing every chosen
API, upsert behavior for all partitioning and identifier-field shapes, the
exact `CommitFailedException` versus `CommitStateUnknownException` behavior
through each catalog, and whether a provider's commit retry can be safely
replayed after a lost response. PyIceberg's optimistic commit protocol is not a
drt-level exactly-once guarantee by itself.

## Catalogs and credentials

| Writer | Local evidence | Cloud deployment | Credential design |
|---|---|---|---|
| Delta | A local filesystem table at a temporary path; no catalog is required by Delta-rs. | A table URI such as `s3://`, `gs://`, or an Azure URI. AWS S3 safe concurrent writes require the Delta-rs locking setup or an owner-approved equivalent. | Reuse the existing `storage_options` mapping and `*_ENV` expansion. Never put resolved secrets in project YAML. Delta-rs documents environment, metadata/web identity, profile, and explicit storage options; it does not read the user's local AWS config/credentials files as a general source. |
| Iceberg | `warehouse: file:///...` and `type: sql` with `uri: sqlite:///...`. A local PostgreSQL SQL catalog is a useful second local integration tier. | REST catalog for a service-managed catalog; AWS Glue for an AWS-native catalog and S3 warehouse. | Keep catalog properties separate from object-store properties. Resolve `*_ENV` values before calling `load_catalog`; support AWS role/profile/default credential-chain behavior through the selected library, with explicit properties only where required. |

For Iceberg, the catalog commit and the object-store file commit are one logical
table snapshot but may involve different credentials and failure surfaces. A
successful file upload before a failed catalog commit can leave an unreferenced
file; a successful catalog commit with a lost client response is an ambiguous
delivery. The writer must not report these as ordinary per-row errors.

## Proposed destination contract

The implementation should add two destination types, `deltalake` and `iceberg`,
with a common Arrow conversion helper but separate concrete writers. The
illustrative shape is:

```yaml
destination:
  type: deltalake
  location: ./data/activation/users
  mode: merge                 # insert | merge
  upsert_key: [user_id]
  schema_mode: fail           # fail | merge; exact name is implementation work
  storage_options:
    AWS_REGION: us-east-1
```

```yaml
destination:
  type: iceberg
  table: activation.users
  catalog_name: local
  catalog_uri: sqlite:////tmp/iceberg/catalog.db
  warehouse: file:///tmp/iceberg/warehouse
  mode: merge                 # insert | merge
  upsert_key: [user_id]
  properties: {}
```

These snippets are design notation, not accepted configuration. The exact
fields, secret resolution, registry wiring, schema generation, and error text
belong to implementation PRs. No user-facing schema changes are made by this
ADR.

All records in a destination batch should become one Arrow table or a bounded
sequence of Arrow record batches. Conversion must be by column union across the
whole batch, not `records[0]`, and must preserve explicit nulls and sparse rows.
The writer must validate keys before writing: every key component is present,
non-null, and unique within the batch. The existing ADR 0021 equality rules
remain the baseline; no lakehouse writer may silently rely on a different
collation or coercion rule.

### Type mapping and schema evolution

**Verified in current upstream documentation:** both libraries use Arrow as a
primary interchange surface. PyIceberg documents Arrow-to-Iceberg type mapping,
field IDs, and schema evolution; Delta-rs accepts Arrow input and supports
append/overwrite schema merge.

The implementation should define and test a portable first matrix:

| drt/Arrow value | Delta / Iceberg first-release stance |
|---|---|
| null, boolean, signed integers, float/double, string, binary | Supported with nullability preserved |
| date and timestamp | Supported after choosing one UTC/unit normalization and testing round trips |
| decimal | Supported only when precision/scale are explicit and round-trip tested |
| list, map, struct | Supported only through Arrow nested types with real-engine tests |
| Python `dict`/`object` without a deterministic Arrow schema, union types, arbitrary custom classes | Fail with a configuration/value error; do not stringify silently |

For new columns, the default should follow ADR 0016's conservative contract:
explicit opt-in, nullable additions, no automatic drop, no implicit type
migration. For Delta this maps to `schema_mode="merge"`; for Iceberg it maps to
an additive field-ID schema update. Renames, drops, incompatible changes,
partition-spec changes, and identifier-field changes need explicit operations
and are non-goals for the first writer PR.

## Sync modes and deletion semantics

The engine's `sync.mode` and a destination's low-level write mode must remain
distinct. The proposed mapping is:

| drt behavior | Delta-rs design | PyIceberg design | First implementation |
|---|---|---|---|
| Insert / append | `write_deltalake(..., mode="append")` | `table.append(arrow)` | Support, with no claim that replay is safe without a batch marker |
| Keyed merge / upsert | Delta `merge` with an equality predicate over all `upsert_key` columns; update matched rows and insert unmatched rows | `table.upsert(..., join_cols=upsert_key)` where the table/API version supports it; otherwise require table identifier fields equal to `upsert_key` | Support only after duplicate-key, null-key, sparse-update, and composite-key tests |
| Replace | Full-table overwrite in one table transaction | `table.overwrite(arrow)` or the equivalent full overwrite transaction | Support after empty-source, schema, and commit-failure tests |
| Mirror | Read the destination key set, compute the source complement, then delete missing keys in the same finalization contract as other mirror destinations | Read the destination key set and issue predicate/delete-file operations or a safe overwrite; PyIceberg has delete and partial overwrite primitives, but the efficient composite-key mirror shape is not yet proven | **Not in the first writer PR.** Add only after a lakehouse delete capability and guard contract are proven |

`mode: insert` must never be silently upgraded to a keyed merge. `sync.mode:
replace` and `sync.mode: mirror` must be rejected unless the concrete writer
declares the corresponding capability, matching the existing `ModeCapable`
seam. A failed mirror delete must leave the table at its previous committed
snapshot; it must not advance the source watermark as if the mirror completed.

Delta has a useful native delete/merge vocabulary, but the exact anti-join
builder needed for mirror still needs a real API test. Iceberg's row-level
delete behavior depends on table format version and delete mode; the first
writer must not claim Athena-compatible row-level semantics merely because a
local PyIceberg delete passed.

## Retry safety and ambiguous commits

ADR 0023 classifies an operation by whether a retry can repeat a side effect.
Lakehouse commits are not ordinary per-record HTTP calls, so the destination
must own the commit boundary and must not use generic `with_retry()` around a
mutating commit.

### Delta

Each drt load should carry a fresh marker in Delta commit custom metadata,
including a UUID and run ID, for example:

```text
drt.app_id = drt/delta/<fresh-uuid>
drt.run_id = <run-id>
```

The marker must be attached to the same Delta commit as the data. It is never
used to skip a fresh load before its commit attempt, because a later run may
have the same batch number and content as an earlier run. A response lost after
commit is delivery-known only when the exact marker is read from bounded fresh
table history; otherwise it is delivery-unknown and follows ADR 0023. Delta
application transaction IDs are not added per batch, avoiding unbounded txn
metadata growth.

The marker does not make two different UUIDs idempotent, does not provide a
multi-table transaction, and does not repair an S3 deployment that
has opted out of safe concurrent commit primitives.

### Iceberg

Each write should include deterministic snapshot properties such as the drt
sync name, run ID, logical batch number, and a content hash where the selected
PyIceberg API supports them. The writer may retry a failed commit only when it
can distinguish a conflict before commit from an unknown commit state. On an
unknown state it must reload the catalog table and inspect the committed
snapshot properties and table contents. If the marker cannot prove that this
exact batch committed, the result is delivery-unknown: do not blindly append or
upsert it again; surface the rows through the same explicit replay/DLQ policy
as ADR 0023.

This is intentionally stricter than “the catalog normally retries.” Catalog
retry settings can make a transient conflict cheaper, but they do not by
themselves prove whether the previous attempt committed. The implementation
must test the selected catalog's exception and retry behavior, including a
simulated lost response and a real concurrent commit where available.

### Finalization and state

Until ADR 0030's outcome-aware engine seam is implemented for these writers,
the connector must not call a successful finalization path after an ambiguous
table commit. A batch- or table-level commit result must be reported before
watermark advancement. A failed or unknown replace/mirror commit must leave
the previous committed table snapshot visible and must not be treated as
`on_error: skip` row success.

## Plan and diff read-back

The first implementation should add an additive lakehouse read capability,
not make `Destination` wider. It should answer:

- read the target schema and current table version/snapshot;
- fetch rows by a complete, validated key set where the engine can do so;
- return the current key and projected field values using the same Arrow type
  normalization as writes; and
- expose a stable snapshot/version token for plan verification.

Delta can use its Arrow dataset path and DuckDB for repeated scans. Iceberg can
use catalog table scans; the current source's eager `to_arrow()` is correct but
not a scalability claim, so the destination must bound or stream read-back
where the library supports it.

The plan matrix should be honest:

| Write shape | Initial plan/diff stance |
|---|---|
| Append-only insert | Unavailable: the destination cannot say which append rows a plan would create without an application ledger |
| Keyed merge | Available when key equality, target read-back, and schema are supported; compare create/update/no-op rows |
| Replace | Available only with a full destination key read and a stable target snapshot; show creates, updates, and deletes |
| Mirror | Unavailable until the final delete algorithm and guard counts are implemented and verified |
| Athena execution | Unavailable in the first Athena PR unless the staged source and target read-back are both represented in the plan |

Plans must record the target snapshot/version and re-read it before apply. A
plan that saw a different catalog snapshot is stale. For Athena, a plan must
not hide a future query charge or pretend that an SQL statement was validated
locally.

## Athena path

### What Athena can do

**Verified in current AWS documentation:** Athena engine version 3 supports
Iceberg `INSERT`, `UPDATE`, `DELETE`, and transactional `MERGE INTO`. Athena's
Iceberg updates/deletes use format-v2 positional delete files and snapshot
isolation; Athena currently uses merge-on-read for these operations even when
table properties request copy-on-write. `MERGE INTO` can combine update, delete,
and insert clauses in one transaction.

Relevant evidence:

- [Athena Iceberg table updates](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-updating-iceberg-table-data.html)
- [Athena `MERGE INTO`](https://docs.aws.amazon.com/athena/latest/ug/merge-into-statement.html)
- [Athena Iceberg `INSERT INTO`](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-insert-into.html)
- [Athena Iceberg `DELETE`](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-delete.html)

Athena is not the recommended writer for Delta tables in this ADR. Standard
Athena SQL support and the tested DML contract here are Iceberg-specific;
Athena for Spark or any separate Delta support would be a different product
and evidence track.

### Two implementation options

| Option | Strengths | Costs and risks | Recommendation |
|---|---|---|---|
| Direct PyIceberg files + catalog commit | No Athena query charge; local and cloud catalog tests use the same writer; native snapshot marker; no query polling; works naturally with drt batches | Needs object-store/catalog credentials and a real catalog for cloud concurrency; PyIceberg API/version compatibility must be pinned and tested | **First choice for the Iceberg destination** |
| Stage Arrow/Parquet records to S3, then Athena `INSERT`/`MERGE` into Glue Iceberg | Uses Athena-native IAM/governance and DML; `MERGE` gives one transactional update/delete/insert statement | Requires staging cleanup, Glue/Athena permissions, query start/poll/retry, query-result location, SQL escaping/size controls, and a second commit boundary; failure after staging or after Athena commit is ambiguous | **Later optional Athena path** |
| Generate files directly and ask Athena to discover them | Cheap file write, but files are not a table commit until Iceberg metadata/catalog is updated; raw Parquet discovery is not an Iceberg upsert contract | Easy to produce orphan/unregistered files and bypass snapshot/manifest semantics | **Reject as an Athena writer design** |

The Athena path should therefore be an optional `iceberg` execution backend, not
a third generic destination. It should be added only after the direct writer
has a stable staging/read-back contract. Whether the public configuration is
`destination.engine: athena` or a separate `type: athena` is an implementation
decision for that PR; this ADR recommends `type: iceberg` plus an explicit
engine field so table identity and mode semantics remain shared.

### Athena cost

**Verified in current AWS documentation:** standard Athena SQL is priced by
data scanned at **$5/TB** in the pricing examples, with S3 requests, storage,
and result-object charges separate. The current pricing page also documents
capacity/DPU pricing as a separate model. Athena Iceberg `INSERT INTO` is
charged by data scanned in the `SELECT` phase; Iceberg update/delete operations
are charged by data scanned, and `MERGE` should be costed as a target/source
scan rather than as a free commit.

Relevant evidence:

- [Amazon Athena pricing](https://aws.amazon.com/athena/pricing/)
- [Athena Iceberg `INSERT INTO` pricing behavior](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-insert-into.html)
- [Athena `UPDATE` pricing behavior](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-update.html)

For owner planning, a query scanning 1 GiB is approximately `$5 / 1024`, or
about $0.0049, under the $5/TB model before S3 and Glue charges. This is an
estimate, not a price guarantee: workgroup settings, capacity reservations,
regions, minimums, result reuse, and future AWS pricing can change the bill.
The Athena smoke must record Athena's reported bytes scanned and query cost
inputs rather than infer cost from rows written.

## Test and evidence tiers

The owner-approved roadmap requires local proof before cloud work. The exact
claim boundary is:

### Tier 0 — no optional library or cloud

Run on every PR. Test configuration validation, lazy import errors, Arrow
column-union conversion, key validation, schema-policy validation, plan
availability decisions, error classification, and deterministic batch-marker
construction. Fakes are allowed for missing libraries and network/catalog
providers, but these tests do not prove a writer.

### Tier 1 — real local files and engines, no cloud

Run on every PR that touches the writers, with the real `deltalake`, PyArrow,
PyIceberg, and a real DuckDB/SQL engine where used. The table lists what can be
proven locally, not what has shipped: the first Delta writer covers insert and
keyed merge into existing tables only, without plan/diff read-back.

| Locally provable | Not locally provable |
|---|---|
| Delta create, append, overwrite, keyed merge, delete, empty input, schema add/fail, Arrow type round trip, local custom-metadata marker read-back, and plan/diff read-back | S3 atomic rename/locking, IAM, cloud credential refresh, object-store consistency, and behavior of every Delta backend |
| Iceberg local `file://` warehouse, SQLite SQL catalog, append, overwrite, upsert, delete, snapshot properties, schema evolution, identifier/composite-key validation, and plan/diff read-back | SQLite concurrency, REST/Glue auth, cloud catalog commit behavior, S3 orphan cleanup, and production concurrent-writer guarantees |
| Pre-commit versus post-commit exception policy using a controlled test seam; no automatic replay after an unknown commit | That a real network timeout happened after a provider committed; that requires live fault injection or provider evidence |

SQLite must be explicitly marked development-only in tests. A local PostgreSQL
SQL catalog can add real SQL-catalog behavior, but it still does not prove Glue
or REST semantics.

### Tier 2 — small live AWS account

Owner-approved and cost-capped. Verify S3 + Glue credentials, catalog/table
creation, direct PyIceberg writes, Athena engine 3 `INSERT` and `MERGE`, query
polling, IAM failures, bytes scanned, and cleanup. This is the minimum tier
needed before calling the Athena path supported. It needs an S3 bucket, Glue
permissions, Athena query-results location, and a spend cap; no production data
is required.

### Tier 3 — concurrency and compatibility

Optional follow-up. Exercise concurrent Delta S3 writers with the documented
DynamoDB lock, concurrent Iceberg writers through the chosen REST/Glue catalog,
conflict/unknown-commit recovery, large partitioned tables, compaction, and
provider-specific credentials. Do not promote Tier 1 results into Tier 3
guarantees.

## Recommended implementation PR breakdown

1. **Core seam and config:** add a small lakehouse destination capability,
   shared Arrow batch conversion, deterministic batch metadata, lazy optional
   imports, destination registry entries, and explicit `insert`/`merge`
   validation. Add no mirror claim yet.
2. **Delta writer:** implement local/path and object-store configuration,
   append, keyed merge, full replace, schema policy, Delta application
   transactions, and real local tests. Document S3 locking as a deployment
   requirement.
3. **Iceberg writer:** implement catalog loading, local SQL/SQLite evidence,
   append, keyed upsert, replace, schema evolution, snapshot properties, and
   real local tests. Pin the PyIceberg minimum to the tested API.
4. **Read-back and plan/diff:** add the additive query capability, snapshot
   tokens, keyed reads, schema reads, and plan coverage. Keep append and any
   unproven mirror shape unavailable rather than returning partial plans.
5. **Mirror/delete capability:** only after a design review of composite-key
   deletion, guards, empty-source behavior, and ambiguous commit recovery;
   implement and test Delta and Iceberg separately if their semantics differ.
6. **Athena backend:** stage bounded Arrow/Parquet input to S3, issue Iceberg
   `INSERT`/`MERGE` through Athena engine 3, poll with an operation-specific
   timeout, classify unknown query outcomes as delivery-unknown, and run the
   Tier 2 smoke with a spend cap. Do not silently fall back to direct writes.
7. **Operational follow-up:** compaction/VACUUM guidance, orphan-file
   cleanup, cloud credential recipes, and a live compatibility matrix. These
   are not prerequisites for the local writer PRs.

## Non-goals

- Spark, JVM, Flink, Databricks, or a Rust rewrite of the drt engine.
- A generic lakehouse catalog abstraction that hides Delta paths and Iceberg
  catalogs behind one inaccurate config shape.
- Athena as a Delta writer, Athena for Spark, or raw Parquet writes presented
  as Iceberg commits.
- Multi-table or cross-catalog atomic transactions.
- Blind automatic retries after an ambiguous Delta, Iceberg, or Athena commit.
- Automatic column drops, incompatible type migrations, partition-spec
  redesign, identifier-field redesign, or arbitrary custom catalog plugins in
  the first release.
- Full `mirror`, `fill_empty`, managed-table DDL, or windowed-backfill claims
  before their lakehouse-specific equality and delete contracts are proven.
- Treating local SQLite or a successful mocked Athena response as cloud
  concurrency or cost evidence.

## Consequences

Direct writers add useful local, open-format destinations without requiring a
cloud account, but they also expose storage and catalog commit semantics that
cannot be reduced to ordinary row-level retries. The design is therefore
slightly more explicit: direct writers first, plan/read-back only where the
target can answer it, mirror later, and Athena only as an opt-in Iceberg cloud
execution path. This preserves ADR 0023's safety posture while giving the owner
a small, repeatable path to approve or reject before implementation begins.
