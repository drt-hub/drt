# ClickHouse Destination

> Insert records into ClickHouse tables via the HTTP interface using `clickhouse-connect`.
> Deduplication is handled by ClickHouse's `ReplacingMergeTree` engine at merge time;
> the normal upsert path performs simple INSERTs.

`sync.match_policy: update_only` is the one narrowed policy supported by this
destination. It reads the physical keys, then applies matching rows with
synchronous `ALTER TABLE ... UPDATE` mutations; missing keys are skipped. The
mutation path is expensive because ClickHouse rewrites affected parts.

`sync.match_policy: create_only` is rejected during configuration validation.
ClickHouse has no atomic keyed insert or uniqueness constraint that drt can rely
on, and `ReplacingMergeTree` resolves duplicate keys only during eventual
merges. Filtering existing keys before an INSERT therefore cannot guarantee
that an existing logical row remains untouched.

## YAML Example

```yaml
destination:
  type: clickhouse
  host_env: TARGET_CH_HOST
  port: 8123
  database_env: TARGET_CH_DATABASE
  user_env: TARGET_CH_USER
  password_env: TARGET_CH_PASSWORD
  table: analytics_scores
```

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `type` | `"clickhouse"` | — | Required |
| `connection_string_env` | string \| null | null | Env var with full DSN (takes precedence) |
| `host` / `host_env` | string | — | Hostname (direct or env var) |
| `port` | int | `8123` | HTTP interface port. **Use `8443` for HTTPS** and set `secure: true`. |
| `database` / `database_env` | string | — | Database name |
| `user` / `user_env` | string | `default` | Username |
| `password` / `password_env` | string | `""` | Password |
| `table` | string | — | Target table (e.g. `analytics_scores` or `db.analytics_scores`) |
| `upsert_key` | list[str] \| null | null | With `manage_table: true`, creates a `ReplacingMergeTree` ordered by these columns. Existing tables are never retyped. **Required** for `sync.mode: mirror`. |
| `version_column` | string \| null | null | Optional monotonic UInt/Int/DateTime column passed to `ReplacingMergeTree(version_column)` for deterministic winner selection. The column must be present and non-null in every managed batch. |
| `secure` | bool | `false` | Use HTTPS/TLS for the connection. Set the port explicitly for your deployment (typically `8443`). |
| `manage_table` | bool | `false` | Opt in to CREATE/ALTER schema management before the first append/upsert write. |
| `on_schema_change` | `fail` \| `ignore` \| `append_new_columns` | `fail` | Policy for source columns absent from the target. `ignore` warns and omits them; additions are nullable; drt never drops or retypes columns. |

## Authentication

**Option 1: Individual fields (recommended)**
```yaml
host_env: TARGET_CH_HOST
database_env: TARGET_CH_DATABASE
user_env: TARGET_CH_USER
password_env: TARGET_CH_PASSWORD
```

**Option 2: Connection string (DSN)**
```yaml
connection_string_env: CLICKHOUSE_DSN
# e.g. clickhouse+http://user:pass@host:8123/db
```

**HTTPS:**
```yaml
secure: true
port: 8443
```

## Managed destination tables

ClickHouse can opt into the managed-table contract from [ADR 0016](../adr/0016-managed-destination-tables.md):

```yaml
destination:
  type: clickhouse
  database: analytics
  table: scores
  upsert_key: [id]
  version_column: updated_at  # optional monotonic UInt/Int/DateTime column
  manage_table: true
  on_schema_change: append_new_columns
```

When the target is missing, drt previews or executes a quoted `CREATE TABLE IF NOT EXISTS`.
With `upsert_key`, the conservative engine is `ReplacingMergeTree ORDER BY` the key; setting
`version_column` produces `ReplacingMergeTree(version_column)`, while omitting it keeps the
backward-compatible unversioned engine. Without a key it is `MergeTree ORDER BY tuple()`.
Key and version columns are non-null so the generated engine expressions are valid on stock
ClickHouse, while other created columns are `Nullable(...)`.

Managed tables are intentionally limited to append/upsert-family syncs: plain `MergeTree`
without `upsert_key`, or `ReplacingMergeTree` with `upsert_key` and an optional
`version_column`. `manage_table`, `on_schema_change`, and `version_column` are rejected with
`sync.mode: mirror` or `sync.mode: replace`; use an unmanaged, pre-provisioned table for those
destructive modes. An existing versioned table must use `ReplacingMergeTree` with the configured
version column, or drt refuses the load.

The inferred types are deliberately small: `String`, `Int64`, `Float64`, `Bool`, `Date`,
`DateTime64(6)`, bounded `Decimal(P,S)`, and JSON objects/lists represented as `String`. Decimal
precision and scale are derived from the batch and capped at Decimal128 precision 38; a Decimal
that cannot be represented is encoded as String. An unmappable Python value or an all-null column
without a declared/source type fails before DDL or inserts. `append_new_columns` uses `ALTER TABLE
... ADD COLUMN IF NOT EXISTS ... Nullable(...)`; `fail` stops before writing and `ignore` loads only shared columns. Existing columns are checked by type family before any ALTER or
INSERT, and no policy drops or retypes one. For an existing String column, dict/list values must
have a declared `sync.columns[].type: json`; otherwise drt refuses the batch rather than guessing
at the encoding.

`drt run --dry-run` and `drt plan` show the same CREATE/ALTER statements without executing them.

`ReplacingMergeTree` deduplication is merge-time behavior, not an update-in-place operation. Without
`version_column`, the winner among duplicate keys is nondeterministic at merge time; drt records
that warning in the create-time log and plan. With a monotonic version column, the largest version
wins. Readers that need one settled row per key should use `FINAL` or an explicit
`argMax`/aggregation query; the insert retry token behavior is unchanged.

## Deduplication strategy

ClickHouse deduplicates with `ReplacingMergeTree` at **merge time** — the destination INSERTs rows as-is and the table engine collapses duplicates by the `ORDER BY` keys when it merges parts. Create the destination table with:

```sql
CREATE TABLE analytics_scores (
    user_id UInt64,
    score Float64,
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY user_id;
```

For a pre-provisioned table, `upsert_key` remains a declaration used by mirror and the existing
insert/diff paths; drt does not alter that table's engine or ordering.

## Common Patterns

**Replace mode (TRUNCATE + INSERT):**
```yaml
sync:
  mode: replace
```

Managed-table options are not valid with replace; the target must be provisioned separately.

**Zero-downtime replace via staging swap:**
```yaml
sync:
  mode: replace
  replace_strategy: swap   # default: truncate
```

drt creates a shadow table `{table}__drt_swap_<random>` (a new name for each run) via `CREATE TABLE shadow AS original` — which clones the engine, partitioning, `ORDER BY`, and column definitions — populates it across batches, then issues `EXCHANGE TABLES original AND shadow` from `finalize_sync`. `EXCHANGE TABLES` is **atomic since ClickHouse 21.8**, so readers of the original table never see an empty state. The (now-orphan) shadow that holds the previous generation's data is dropped in a separate transaction.

Caveats:
- `EXCHANGE TABLES` requires ClickHouse **≥ 21.8**.
- A run that fails drops its own shadow. A shadow can still remain if the process is killed, ClickHouse is unreachable, or the DROP itself fails (no `DROP TABLE` privilege, or a table larger than the server's `max_table_size_to_drop`). Later runs do not remove it, and once 3 shadows exist for a table the next run stops before creating another one. Use `drt clean --orphans` to preview only the exact legacy name `{table}__drt_swap` and current names `{table}__drt_swap_<16 hex>` for each configured table. It cannot tell a leftover from the shadow of a running sync, so use `--execute` only after confirming that no sync of that table is running. The command never matches a broad `__drt_swap` prefix or another configured table.

Same `replace_strategy: swap` is supported on Postgres (transactional `ALTER TABLE ... RENAME`) and MySQL (atomic `RENAME TABLE` in a single statement).

**Mirror mode (differential delete, [#340](https://github.com/drt-hub/drt/issues/340) Step 3 — v0.7.7+):**

```yaml
sync:
  mode: mirror
destination:
  type: clickhouse
  table: analytics.scores
  upsert_key: [user_id]   # required for mirror (was informational only)
```

Mirror mode likewise does not accept ClickHouse managed-table options. The target must be
provisioned separately with the desired engine and ordering.

Mirror INSERTs every source row (same as `full`), then issues a single `ALTER TABLE ... DELETE WHERE <upsert_key> NOT IN (<observed>)` **mutation** from `finalize_sync` that removes destination rows whose key was not observed. The mutation runs with `mutations_sync=1` so the call blocks until the mutation finishes.

The ClickHouse implementation uses clickhouse_connect's native `{name:Type}` parameter substitution with `Array(String)` (single-column key) or `Array(Tuple(String, ...))` (composite key) — so unlike Postgres / MySQL where the placeholder list is assembled manually, the call site is a single parameter dict. Both column references and parameter values are coerced via `toString()` so the comparison works regardless of the source column type — at the cost of not using any index on the upsert_key column. Mirror mode is therefore intended for **small/medium reference tables**, not high-volume fact tables.

> Mutations in ClickHouse **rewrite affected parts** and are expensive. The temp-table strategy ([#340 follow-up](https://github.com/drt-hub/drt/issues/340)) is the planned shape for high-cardinality cases.

Comparison:

| Mode | New rows | Updated rows | Removed-from-source rows | Cost shape |
|---|---|---|---|---|
| `upsert` / `full` | INSERT (dedup at merge) | INSERT (dedup at merge) | stay in destination | INSERT per row |
| `replace` | INSERT | INSERT | DELETEd as side effect | TRUNCATE + INSERT all |
| **`mirror`** | INSERT (dedup at merge) | INSERT (dedup at merge) | **DELETEd via `ALTER TABLE ... DELETE` mutation** | INSERT per row + 1 mutation |

Safety guards:

- **Empty source short-circuit** — if no batch ever delivered records, the DELETE mutation is skipped. A transient empty source (auth failure mid-extract, vendor outage) cannot wipe the destination.
- **Failed rows excluded from the key set** — only successfully INSERTed keys count as "observed source state"; a row that failed during INSERT won't cause its destination counterpart to be deleted.
- **`upsert_key` required at load time** — `load()` raises `ValueError` before any INSERT if mirror mode is requested without a populated `upsert_key`. Fail-fast: the misconfiguration is surfaced before any row touches ClickHouse.
- **Run-time change guards** — `ALTER TABLE ... DELETE` is an asynchronous mutation that reports no row count, so with `sync.guards.max_deletes` / `max_delete_pct` drt runs a `count()` over the mutation's exact WHERE predicate first and refuses *before* the mutation if a limit is exceeded (nothing is deleted). The count cannot be re-verified after the mutation, so a concurrent writer between the count and the mutation is a documented residual. Tracked mirror takes its percentage denominator from the state table (unscoped runs only; a scoped run fails the percentage closed — use `max_deletes`); diff has no baseline. Replace-swap compares live keys absent from the shadow (compared as `(isNull(col), ifNull(toString(col), ''))` pairs, so a NULL key never equals any real value) before `EXCHANGE TABLES` and drops the shadow on a refusal. `drt run --force-guards` proceeds and records the override.
- **Composite keys supported** — `upsert_key: [tenant_id, user_id]` produces `(toString(\`tenant_id\`), toString(\`user_id\`)) NOT IN {keys:Array(Tuple(String, String))}`.

Memory constraint: the in-process key set is memory-bound to source key cardinality. Mirror as shipped today is appropriate for small/medium reference tables.

Same `sync.mode: mirror` is supported on **Postgres**, **MySQL**, **Snowflake**, **Databricks**, and **BigQuery**.

**Match policy:** ClickHouse supports `update_only` in the append/upsert-family
modes (`full`, `upsert`, and `incremental`) when `destination.upsert_key` is
configured. A missing key is counted as `skipped_no_match`, not an error. The
`create_only` policy is intentionally unavailable for the eventual-merge and
non-atomicity reasons above; it fails before extraction or destination I/O.

For `update_only`, each `upsert_key` column must already exist in ClickHouse and
must be an integer type or `String`, optionally wrapped in `Nullable(...)` and/or
`LowCardinality(...)`. Source key values must be Python `int` or `str` values of
the matching type. drt validates every record and reads `system.columns` before
the existence probe or any write; every record must contain all key columns and
at least one non-key column to update. `skipped_no_match` counts are based on
that pre-write existence check and assume no concurrent delete/reinsert of the
same keys between the check and the mutation.

**Diff mirror (`mirror.strategy: diff`, [#1110](https://github.com/drt-hub/drt/issues/1110)/[#1177](https://github.com/drt-hub/drt/issues/1177)) — delete only source-snapshot removals:**

```yaml
sync:
  mode: mirror
  incremental_strategy: diff
  mirror:
    strategy: diff
```

This composes mirror deletion with source-side snapshot diff: added and changed rows follow the normal ClickHouse INSERT path, while `finalize_sync` deletes exactly the keys classified as removed. The DELETE reuses the synchronous mutation above with `IN {keys:Array(String)}` for a single key or `IN {keys:Array(Tuple(String, ...))}` for a composite key. A removal-only run still executes the mutation even though no records were loaded in that run; an empty removed-key list issues no mutation. `--dry-run --diff` previews the same removed-key list without scanning ClickHouse.

Like the Postgres, MySQL, and Snowflake implementations, `strategy: diff` does not accept `mirror.scope`: the source snapshot comparison has already produced an exact row-level removal set, so there is no destination-side delete set left to narrow.

**Tracked mirror (`mirror.strategy: tracked`, [#686](https://github.com/drt-hub/drt/issues/686)/[#692](https://github.com/drt-hub/drt/issues/692)) — for tables the application also writes to:**

```yaml
sync:
  mode: mirror
  mirror:
    strategy: tracked   # default: "destination" (the NOT IN behaviour above)
```

Same Census-style semantics as the other three dialects (see the [Postgres tracked-mirror section](postgres.md) for the full write-up): drt persists the set of `upsert_key` tuples it has itself synced in a drt-managed `_drt_synced_keys` table, and each run deletes only `previously-synced − current-source` keys.

Two ClickHouse-specific notes:

- The state table is created with `ENGINE = MergeTree ORDER BY (sync_name, key_hash)` — ClickHouse requires an explicit engine, unlike Postgres/MySQL/Snowflake. Existence is checked via `EXISTS TABLE` (skip CREATE when a pre-provisioned table is already there, mirroring [#695](https://github.com/drt-hub/drt/issues/695)'s pattern on the other dialects), and reads/writes go through `client.query()`/`client.insert()`/mutation `ALTER TABLE ... DELETE`, matching how the rest of this connector already talks to ClickHouse.
- **No cross-statement transaction.** The other three dialects commit the target DELETE and the state rewrite together; ClickHouse mutations and inserts here are each their own statement. The target DELETE always runs *first*, so a failure partway through degrades safely — either a stale key gets deleted again next run (a harmless no-op) or the state table reads back empty and the existing "no prior state" baseline path takes over (WARN, re-baseline, no wrongful deletes) rather than ever deleting something it shouldn't.

**Scoped mirror (`mirror.scope`, [#687](https://github.com/drt-hub/drt/issues/687)/[#692](https://github.com/drt-hub/drt/issues/692)):** `scope: [parent_id]` restricts the mirror DELETE to rows whose scope values appeared in this run's source — the fit for 1:N regeneration. Composable with `strategy: tracked` ([#694](https://github.com/drt-hub/drt/issues/694)) provided `scope` is a subset of `upsert_key`. See the [Postgres scoped-mirror section](postgres.md) for the full semantics — identical on ClickHouse, built on the same `{name:Type}`-parameterized mutation shape already used for the plain mirror DELETE above.

One divergence from that shared write-up ([#890](https://github.com/drt-hub/drt/issues/890)/[#906](https://github.com/drt-hub/drt/issues/906)): on Postgres/MySQL/Snowflake, tracked+scoped keys written before this SQL-side narrowing existed are healed lazily — a later run backfills the missing scope value at the cost of one plain `UPDATE`, since the row is already fetched and decoded for the diff. ClickHouse's equivalent, `ALTER TABLE ... UPDATE`, is a mutation that rewrites parts rather than a cheap per-row write, so drt does not do this automatically here. Those older keys keep falling through to the Python-side filter — still correct, just not narrowed in SQL — until an operator clears the sync's rows from `_drt_synced_keys` and lets the next run re-baseline (the first run after a re-baseline deletes nothing). Keys tracked after the upgrade get the full SQL-side narrowing from the start.

## Identifier quoting

ClickHouse identifier quoting applies consistently across all SQL command paths thanks to the `_quote_ident` helper introduced in v0.7.7 ([PR #598](https://github.com/drt-hub/drt/pull/598)) for the mirror DELETE and extended in v0.7.8 ([PR #610](https://github.com/drt-hub/drt/pull/610)) to every remaining path:

- `scores` → `` `scores` ``
- `analytics.scores` → `` `analytics`.`scores` ``

This means `table: analytics.scores` renders correctly on `TRUNCATE TABLE`, `DROP TABLE`, `CREATE TABLE ... AS`, `EXCHANGE TABLES`, `client.insert(table, ...)` (clickhouse-connect interpolates the table argument raw into `INSERT INTO {table} ... FORMAT Native` so the destination pre-quotes it), `get_row_count`, and the mirror `ALTER TABLE ... DELETE`. Reserved words, mixed case, and database-qualified addressing all work without per-path quoting concerns.

The pre-v0.7.8 `get_row_count` path used `".`".join(...)` and rendered `` `db.`scores` `` (3 backticks) — a syntax error on the server that surfaced as `Code: 62` against ClickHouse 24.8 ([#512](https://github.com/drt-hub/drt/issues/512)). Upgrade to `drt-core>=0.7.8` if you use database-qualified table addressing on ClickHouse.

## As a source — retry on transient extract failures ([#766](https://github.com/drt-hub/drt/issues/766))

When ClickHouse is the **source** of a sync, opening the connection and running the model query
are retried automatically (3 attempts, exponential backoff from 1s, capped at 60s). No
configuration — it is always on, and separate from the `sync.retry` knobs that govern the load
side.

**Retried** (`clickhouse_connect.driver.exceptions`):

- `OperationalError` — "an unexpected disconnect occurs".
- `InterfaceError` — "errors related to the database interface rather than the database itself".
- Additionally, because ClickHouse is reached over an **HTTP interface**, raw `httpx` failures
  can surface instead of a driver class. Those need no special handling: drt's retry loop
  natively catches `httpx.TransportError` and the retryable status codes (429/500/502/503/504),
  and the driver-exception classification is purely additive to that.

**Not retried:** `ProgrammingError` (table not found, syntax error), `DataError`,
`IntegrityError`, `NotSupportedError`. clickhouse-connect follows PEP 249, so these are siblings
of `OperationalError` under `DatabaseError` — matching the specific classes keeps a SQL typo from
being retried. Note `StreamClosedError` subclasses `ProgrammingError`, so it is correctly treated
as permanent.

⚠️ **Scope: connection + query execution + fetching the result set only.** A failure *after the
first row has been yielded* is not retried and fails the sync — those rows are already loaded
into the destination and cannot be un-sent. See
[API_REFERENCE](../llm/API_REFERENCE.md#source-side-retry-766) for the full rationale.

## Notes

- Requires `pip install drt-core[clickhouse]` (uses `clickhouse-connect`)
- **Query tagging** ([#768](https://github.com/drt-hub/drt/issues/768)): queries get the leading `/* drt app=drt sync=<name> run_id=<id> ... */` comment. ClickHouse's native `log_comment` setting is not changed, so readonly and constrained-setting users retain the same query behavior; disabled tagging sends no comment. See `query_tagging` in `docs/llm/API_REFERENCE.md`.
- Each record is inserted individually to enable row-level error tracking (consistent with PostgreSQL and MySQL destination patterns)
- For deduplication on the INSERT path, **create the destination table with `ReplacingMergeTree`**, or set `manage_table: true` so drt creates it from `upsert_key`
- `drt test` validators (row_count, not_null, freshness, unique, accepted_values, query) work with ClickHouse
- `--dry-run` shows row count diff for `mode: replace`
