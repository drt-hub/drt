# ADR 0029 — Redshift destination

- **Status:** Accepted 2026-12-29 (owner approved; acceptance does not approve cloud spend or live smokes)
- **Issue:** [#1402](https://github.com/drt-hub/drt/issues/1402)
- **Relates to:** [ADR 0007](0007-protocol-stability-policy.md) (frozen
  Protocols and additive capabilities), [ADR 0016](0016-managed-destination-tables.md)
  (managed destination tables), [ADR 0021](0021-windowed-backfill.md) (windowed
  backfill), and [ADR 0023](0023-non-idempotent-create-retries.md) (retry
  safety).

## Context

Redshift is source-only today. `RedshiftSource` uses lazy `psycopg2`, the
PostgreSQL wire protocol, port 5439, `dbname`, username/password fields, and a
server-side cursor (`drt/sources/redshift.py`; `drt/config/profiles.py:123-145`).
The existing `redshift` extra is `psycopg2-binary`; there is no destination
config, implementation, or destination registry entry.

That source precedent is not enough for a destination. AWS says PostgreSQL
drivers are not tested or supported for Redshift and recommends Redshift-
specific drivers, which provide Redshift data types and IAM/federated auth
support ([AWS connection guidance](https://docs.aws.amazon.com/redshift/latest/mgmt/configuring-connections.html)).
The AWS Python connector is `redshift_connector`, is DB-API 2.0, and is
installable from PyPI ([driver](https://docs.aws.amazon.com/redshift/latest/mgmt/python-redshift-driver.html),
[installation](https://docs.aws.amazon.com/redshift/latest/mgmt/python-driver-install.html)).

Redshift's constraints, SQL and storage model also differ from PostgreSQL:

- primary, unique and foreign-key constraints are informational and are not
  enforced ([constraints](https://docs.aws.amazon.com/redshift/latest/dg/c_best-practices-defining-constraints.html));
  duplicate protection must therefore be implemented by drt;
- `MERGE` is documented and supports a temporary source table, but a source
  row may not match multiple target rows ([MERGE](https://docs.aws.amazon.com/redshift/latest/dg/r_MERGE.html));
- AWS recommends S3 `COPY` for large loads, but `COPY` requires an existing
  table and an S3/IAM object path ([COPY](https://docs.aws.amazon.com/redshift/latest/dg/t_loading-tables-from-s3.html));
- identifiers are double-quoted and normally folded to lowercase; case
  sensitivity is a session/cluster setting ([names and identifiers](https://docs.aws.amazon.com/redshift/latest/dg/r_names.html)); and
- a SQL statement is limited to 16 MiB, while prepared statements allow at
  most 32,767 parameters ([INSERT](https://docs.aws.amazon.com/redshift/latest/dg/r_INSERT_30.html),
  [PREPARE](https://docs.aws.amazon.com/redshift/latest/dg/r_PREPARE.html)).

## Decision

### 1. Use `redshift_connector`; support password and IAM auth, with SSL on

Add a lazy `redshift_connector` optional extra for the destination. Keep the
source on `psycopg2` until a separate source migration is approved. The
destination profile should use `host`, `port` (default 5439), `database`,
`user`, `schema`, `auth: password|iam`, `password_env` for password auth, and
the minimum `region`/cluster or Serverless identity fields required by the
connector for IAM. Secret values remain environment/provider-backed; no token
or password is written to YAML.

Password auth is retained for parity and simple local configuration. IAM is
the preferred deployment path because AWS documents IAM support in the
connector, including temporary credentials. Exact AWS credential-chain,
cluster-vs-Serverless parameter, refresh, and role-assumption behavior is
**unverified** until tested with the selected connector version. The driver
configuration documents `iam`, `password`, `region`, `ssl`, and `sslmode`; AWS
recommends `verify-full`, and the current driver default is `verify-full`
([connector options](https://docs.aws.amazon.com/redshift/latest/mgmt/python-configuration-options.html)).
Set `ssl=true` and `sslmode=verify-full` by default. Do not expose
`ssl_insecure` in the first release. Certificate bundle overrides and all
driver-version differences are **unverified**.

### 2. Start with parameterized INSERT; use staged `MERGE` for keyed writes

The first release supports destination `mode: insert|merge` and rejects
`sync.mode: replace|mirror`. `mode: insert` uses parameterized row inserts
(`executemany` or an equivalent driver batch) in a transaction. It does not
pretend to be a high-throughput warehouse loader. AWS explicitly says large
loads should use `COPY`; S3 staging, object cleanup, IAM role selection,
cross-region behavior, and COPY error attribution are deferred and
**unverified** for drt.

`mode: merge` requires a non-empty `upsert_key` and an existing target table.
Within one transaction, create a connection-scoped temporary staging table,
insert the batch into it, lock the target table, validate that source keys are
unique, validate that the affected target keys are not already duplicated, then
execute a parameter-free, identifier-quoted `MERGE` from staging into the target.
The standard form is `WHEN MATCHED THEN UPDATE` plus `WHEN NOT MATCHED THEN INSERT`.
Redshift's target table is not aliased in this statement; the `ON` clause uses
the quoted target table name and `SET` uses unqualified target columns.
Do not use `REMOVE DUPLICATES`: it can repair target duplicates, which would be
an unrequested data mutation. The exact temporary-table DDL, catalog metadata
queries, and `redshift_connector` batch binding are **unverified**.

Because Redshift does not enforce primary keys, neither a declared primary key
nor a unique constraint is a sufficient safety check. drt must reject duplicate
source keys, fail if relevant target keys are duplicated, and never claim that
the target constraint prevents duplicates. Concurrent external writers require
the live transaction test described below.

### 3. Keep transactions explicit and classify commit ambiguity

Each load batch owns `BEGIN`, its staging/DML, `COMMIT`, and cleanup. On a
known pre-commit failure, roll back and surface a batch error. The first
`mode: insert` slice deliberately has no per-row replay or skip path: every
`INSERT` failure rolls back the transaction and raises, regardless of
`on_error`. `on_error: skip` is therefore accepted by the shared sync config
but is not honoured for Redshift write failures; a missing table, permission
error, or other failed batch can never be skipped to advance the watermark.
Redshift documents snapshot/serializable
isolation and serializable conflicts that roll back a transaction
([isolation](https://docs.aws.amazon.com/redshift/latest/dg/c_serial_isolation.html));
the initial merge path should use the strictest verified transaction setting.
Whether the selected connector exposes that setting reliably is **unverified**.

Cursor and connection close failures are cleanup warnings only: after a
successful commit they do not replace success, and after a
`DeliveryUnknownError` they do not mask the original ambiguity.

Apply ADR 0023's delivery-unknown rule: an exception after statement bytes may
have reached Redshift, a lost response, a connection drop during `COMMIT`, or
an uncertain driver state must not trigger an automatic replay. Surface the
run for reconciliation or operator retry. A proven pre-send connection failure
may be retried. Authentication, invalid SQL, type errors, permission errors,
and duplicate-key validation failures are not retryable. Driver exception and
SQLSTATE mappings, including whether serializable error 1023 is safely
retryable before commit, are **unverified** and require a live probe.

### 4. Quote identifiers and use target metadata as the type contract

Quote every schema, table, and column component with Redshift double quotes;
never interpolate user values into SQL. Resolve columns from catalog metadata,
reject ambiguous case collisions, and quote the returned target spelling.
Do not enable case-sensitive identifiers automatically. Redshift's default
folding and mixed-case behavior must be tested against the supported target
configuration before any case-preserving claim is made.

No managed tables in the first release, like the SQL Server proposal. The
destination rejects `manage_table` and `on_schema_change`; operators create and
migrate the target table. This avoids unverified DDL, distribution/sort-key,
identity, permissions, and schema-evolution policy. A later ADR 0016 capability
must be additive and independently tested.

For an existing table, bind values according to catalog type rather than
inferring a schema from `records[0]`:

| Python/source value | Initial target rule |
|---|---|
| `bool`, `int`, `Decimal`, `float` | Bind to compatible target boolean/integer/decimal/floating type; reject overflow and do not silently choose precision/scale. |
| `date`, `datetime` | Bind to target `DATE`, `TIMESTAMP`, or `TIMESTAMPTZ`; `TIMESTAMP` requires a naive `datetime` and `TIMESTAMPTZ` requires a timezone-aware `datetime`. Live type/binding behavior remains **unverified**. |
| `str`, `bytes` | Bind to compatible `VARCHAR`/`CHAR`/`VARBYTE`; target length and encoding errors fail rather than truncate. |
| `dict`, `list` | For a target `SUPER` column, serialize JSON and apply `JSON_PARSE`; otherwise reject unless an explicit future mapping is configured. |
| `None` | Bind NULL and let the target contract decide nullability. |

AWS documents `SUPER` for semi-structured values, up to 16 MB per object, and
`JSON_PARSE` for INSERT/UPDATE ingestion ([SUPER](https://docs.aws.amazon.com/redshift/latest/dg/r_SUPER_type.html),
[JSON_PARSE](https://docs.aws.amazon.com/redshift/latest/dg/JSON_PARSE.html)).
The connector's Python-to-SUPER binding and exact large-string limits are
**unverified**; test them before claiming arbitrary JSON support.

### 5. Bound batches; do not claim `COPY` throughput

Expose the repository's `batch_size`, but split any generated statement by
both parameter count and UTF-8 SQL size. Use a conservative internal budget
below 32,767 parameters and 16 MiB until driver tests establish the usable
boundary; for `N` columns, the theoretical parameter bound is
`floor(32767 / N)`. The actual `executemany` behavior, server-side expansion,
and practical row-size limit are **unverified**. Row-level attribution is
preferred over giant multi-row SQL.

### 6. Plan/diff and modes are capability-gated

`mode: insert` may report append-only plan coverage without reading the target.
`mode: merge` needs read-back by `upsert_key` for a truthful diff and plan; add
that path only after metadata, NULL, case, SUPER, and duplicate-target behavior
are tested. `QueryableDestination` alone is not a general diff executor.
Plans and dry runs must not create temporary tables, write rows, alter schema,
or mutate Redshift state. `replace`, `mirror`, tracked mirror, destination
mirror, and windowed backfill remain rejected until each has a Redshift-specific
staging and concurrency design.

## What not to claim

- Do not claim PostgreSQL compatibility makes the current `psycopg2` source
  driver a supported destination driver.
- Do not claim primary keys or unique constraints prevent duplicates.
- Do not claim `MERGE` is universally GA across every Redshift deployment or
  connector version; AWS documents the command, but product/version scope is
  **unverified** here.
- Do not claim S3 `COPY`, COPY throughput, exactly-once delivery, or safe replay
  after an ambiguous commit.
- Do not claim support for Redshift Serverless, provisioned clusters, data
  sharing, external tables, or Iceberg tables beyond the exact live-tested
  matrix; unsupported target variants are **unverified**.
- Do not claim JSON/SUPER round-trip, case-sensitive identifiers, transaction
  conflict retry, or parameter limits from a Postgres test.
- Do not claim managed-table creation, replace, mirror, backfill, hooks, or
  warehouse-backed drt state/history/DLQ in the first destination release.

## Test tiers and cost policy

There is no cloud spend authorization and no live Redshift in CI. Unit tests,
SQL construction tests, catalog-fixture tests, driver doubles, and a local
Postgres container may prove generic lifecycle, quoting mechanics, batching
bookkeeping, whole-batch rollback state machines, and cleanup handling. Postgres is
not a faithful Redshift stand-in: it cannot prove Redshift `MERGE` grammar or
duplicate-match rules, informational-only constraints, `SUPER`/`JSON_PARSE`,
Redshift identifier folding/settings, Redshift transaction isolation and
serializable error 1023, `redshift_connector` auth/TLS/binding, Redshift's
16 MiB/32,767 limits, temporary-table/catalog behavior, or S3 `COPY`.

Before claiming the corresponding capability, an owner-approved live account
must test password and IAM auth, SSL verification, target metadata and quoted
names, INSERT and staged MERGE with duplicate source/target keys, transaction
rollback and injected commit ambiguity, serializable conflicts, type and SUPER
round trips, batch/statement boundaries, plan read-back, and cleanup. S3 COPY
would additionally require an owner-approved bucket, IAM role, object cleanup,
and a separate cost decision. None of that is a CI requirement under this ADR.

## Implementation plan

| PR slice | Scope | Exit criteria |
|---|---|---|
| 1 — narrow first PR | Add `RedshiftDestinationConfig`, lazy `redshift_connector` extra/import, password/IAM config validation, SSL defaults, identifier quoting helpers, and registry wiring. No writes yet. | No-secret round trips, missing-extra error, capability rejection, and unit/driver-double tests pass; no cloud dependency. |
| 2 | Implement existing-table `mode: insert` with parameterized batches, explicit transactions, whole-batch rollback on INSERT failure, conservative batch limits, and delivery-unknown surfacing. | SQL construction and driver doubles cover boundaries; no claim beyond generic write lifecycle. PostgreSQL-compatible local smoke may cover the generic SQL path, but this slice is not verified against a live Redshift service. |
| 3 | Implement staged `mode: merge`, catalog type reads, source/target duplicate preflights, and `SUPER` mapping. | Driver doubles cover the transaction, quoting, type contract, duplicate checks, bounded staging, and ambiguity rules; a PostgreSQL-compatible smoke covers only generic SQL mechanics. This slice is **not verified against a live Redshift service**. |
| 4 | Add keyed read-back, plan/diff coverage, and narrow backfill admission if convergence is proven. | Read-only plan/diff tests; capability matrix updated; unsupported modes still fail closed. |
| 5 | Revisit COPY/S3, managed tables, replace/mirror, and destination hooks in separate ADRs or follow-up slices. | Separate owner decision, cost approval, and Redshift-specific evidence for each capability. |
