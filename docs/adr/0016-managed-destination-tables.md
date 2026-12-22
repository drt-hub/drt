# ADR 0016 — Managed destination tables: `manage_table` and `on_schema_change`

- **Status:** Accepted 2026-10-28 (owner confirmed the proposals — see "Decisions").
- **Issue:** [#760](https://github.com/drt-hub/drt/issues/760) (epic [#1227](https://github.com/drt-hub/drt/issues/1227)).
- **Relates to:** [ADR 0005](0005-state-location-and-write-grants.md) (warehouse writes are opt-in; cursor
  incremental stays first-class); [ADR 0017](0017-column-contracts.md) (declared columns inform the
  types); #317 (`introspect_schema()`); #542 (boundary tests documenting today's failures); #695
  (privilege docs).

## Context

SQL/warehouse destinations need the target table to exist with the right columns, and the INSERT
column list comes from the first record's keys. Two consequences: every new sync starts with
hand-written DDL, and when the model adds or drops a column drt fails inside the driver (or loads a
subset) — there is no drt-level drift policy. #760 asks for an opt-in create-if-missing and an
explicit policy for new columns.

Two commitments from ADR 0005 must not break: the read-only, cursor-based path stays first-class
(this is an *addition*), and turning the option back off must keep working (no one-way door).

## Decision

### 1. Two independent, opt-in keys on SQL destinations

```yaml
destination:
  type: postgres
  table: public.users_enriched
  manage_table: true            # default false: CREATE TABLE IF NOT EXISTS before the first load
  on_schema_change: fail        # fail (default) | ignore | append_new_columns
```

`manage_table` absent or false is exactly today's behaviour. `on_schema_change` is meaningful with
or without `manage_table`. Non-SQL destinations reject both keys at validate time (an error, not a
warning: silently ignoring a drift policy is how drift gets through).

### 2. The check runs before any record is loaded

For each new batch shape (at the same point ADR 0017's contract check uses) drt compares the
destination-facing record keys with the table's columns and decides before writing that batch.
The known column set is retained across the run, so a sparse late column triggers reconciliation
once without making stable batches repeat the probe:

| Situation | `fail` | `ignore` | `append_new_columns` |
|---|---|---|---|
| Table missing, `manage_table: true` | create | create | create |
| Table missing, `manage_table: false` | error naming the table | same | same |
| Source has a column the table lacks | error naming the columns | load the shared columns, warn | `ALTER TABLE ADD COLUMN` (nullable), then load |
| Table has a column the source lacks | allowed if nullable/defaulted, else error | same | same |
| Column type incompatible | error with guidance | not checked | error with guidance |

Removals and type migrations are **never** performed by drt: they fail with guidance. That is the
line that keeps this safe enough to be opt-in rather than dangerous.

### 3. Types

Created PostgreSQL and MySQL columns take their type from the declared contract (ADR 0017) when
there is one, otherwise from source cursor metadata, otherwise a portable fallback (`TEXT` /
`VARIANT` / `STRING`). ClickHouse additionally infers its small supported type set from Python
batch values because its HTTP path has no portable text fallback: Decimal batches become bounded
`Decimal(P,S)` values and unrepresentable Decimals become String values. Added columns are always
nullable.

Compatibility remains a coarse type-family check. For ClickHouse it covers string, integer, float,
boolean, date, datetime, decimal, and JSON-as-String families and runs before any ALTER or INSERT,
including under `ignore`; drt never retypes an existing column. Postgres and MySQL retain their
existing `ignore` behavior for type checks. Width, precision/scale, and
timestamp timezone semantics are intentionally not compared; the operator and database retain
responsibility for narrower pre-provisioned types. A ClickHouse upsert key must be present and
non-null in every source record before CREATE or ALTER. Dict/list values for an existing String
column require a declared JSON column type so a fresh destination instance can reconstruct the
managed encoding safely.

SQL Server managed tables are supported only when the target database catalog collation is
case-insensitive. drt probes the database default collation once per run and fails before DDL on a
case-sensitive database; it does not maintain a second case-sensitive matching implementation.
SQL Server accepts standard conversion targets such as `uniqueidentifier`, `money`, and
`smallmoney` when the conversion is a known-safe pair and leaves value-level conversion to the
write. A generated SQL Server primary key is checked against the 900-byte clustered-key limit by
summing its declared widths; over-limit keys fail in preview and creation with guidance to
pre-create the table. No nonclustered fallback is generated.

### 4. Dry-run, plan and privileges

- `--dry-run` and `drt plan` report the DDL they *would* run and never execute it. A plan whose
  destination table is missing is reported as such, not as an error.
- Required privileges (CREATE, ALTER) are documented per warehouse; a missing privilege is a
  pre-load error naming it, extending the #695 guide.
- Executed DDL is recorded on the run (additive history field, omit-when-absent, ADR 0013 style)
  so "who added this column, when" is answerable.
- Exact replay can reproduce contract-declared types because they remain in config. It refuses
  typed DDL that depended only on ephemeral source cursor metadata, which is not stored in the
  replay payload.

### 5. Phasing

Postgres and MySQL first, with ClickHouse following through the same additive capability while
keeping its HTTP insert path separate, and SQL Server now following through the DB-API SQL base
with bracket-quoted T-SQL DDL. Snowflake, BigQuery, and Databricks remain future phases.
`plan_coverage` gets a line per destination as it lands. Each SQL dialect keeps its DDL behind its
existing destination seam; ClickHouse intentionally does not inherit the DB-API `sql_base` path.

## Non-goals

- Dropping or renaming columns, type migrations, index/constraint management (`upsert_key` must
  already be a constraint the engine can use; creating one is out of scope).
- DDL for SaaS destinations (HubSpot properties etc.) — future per-connector work.
- Atomicity of DDL with the load: most warehouses auto-commit DDL, so the order is
  check → DDL → load, and a failed load leaves the (compatible) new columns in place. SQL Server
  is the deliberate exception for reconciliation: its batch's `CREATE`/`ALTER` statements run in
  one explicit transaction and roll back together on failure, but that transaction still commits
  before row loading begins.

## Consequences

- One config surface, default off; existing syncs unchanged.
- The pre-load error for drift replaces driver stack traces with a message naming columns.
- drt can now alter a customer's table when asked: the opt-in, the nullable-only additions and the
  recorded DDL exist to keep that auditable.

## Decisions

Confirmed by the maintainer on 2026-10-28, all as proposed:

1. `on_schema_change` defaults to `fail`.
2. A missing table with `manage_table: false` is a clear pre-load error.
3. Initial release: Postgres + MySQL; ClickHouse follows as a dialect-specific implementation
   with value inference, family checks, nullable-only additions, and the same shared-column
   filtering semantics for `on_schema_change: ignore`.
4. Executed DDL is recorded in run history (additive).
