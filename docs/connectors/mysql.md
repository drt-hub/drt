# MySQL Destination

> Upsert records into MySQL tables using `INSERT ... ON DUPLICATE KEY UPDATE`.

## YAML Example

```yaml
destination:
  type: mysql
  host_env: MYSQL_HOST
  port: 3306
  dbname_env: MYSQL_DATABASE
  user_env: MYSQL_USER
  password_env: MYSQL_PASSWORD
  table: interviewer_learning_profiles
  upsert_key: [user_id, company_id]
```

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `type` | `"mysql"` | — | Required |
| `connection_string_env` | string \| null | null | Env var with full connection string (takes precedence) |
| `host` / `host_env` | string | — | Hostname (direct or env var) |
| `port` | int | `3306` | Port number |
| `dbname` / `dbname_env` | string | — | Database name |
| `user` / `user_env` | string | — | Username |
| `password` / `password_env` | string | — | Password |
| `table` | string | — | Target table (e.g. `mydb.scores` for schema-qualified) |
| `upsert_key` | list[str] | — | Columns for `ON DUPLICATE KEY UPDATE` (must have a UNIQUE / PRIMARY KEY constraint) |
| `ssl` | SslConfig \| null | null | SSL/TLS config |
| `json_columns` | list[str] \| null | null | Columns containing JSON values (encoded as JSON strings via `_serializer`) |

## `post_load` SQL hooks

MySQL supports `sync.hooks.post_load` with the same one-statement transactional
contract as PostgreSQL for DML and `SELECT`. MySQL's `max_execution_time` does
not cover DML, so drt starts a watchdog and uses a second connection to issue
`KILL QUERY` for the hook session at the configured deadline. The second
connection has bounded network timeouts; if cancellation cannot be issued, drt
closes the active connection and reports an unknown hook outcome: the statement
may still be running. Check the database before replaying it.

Rollback only applies to transactional tables, such as InnoDB tables. A failed
hook can leave changes in a non-transactional table. drt does not inspect table
engines for hooks; use transactional tables when rollback is required.

DDL and transaction-control statements are rejected before execution. MySQL DDL
may implicitly commit, which would violate the rollback contract. Use a stored
routine only when its behavior is known to remain within the transactional
contract; hook SQL is trusted operator code and should be idempotent because a
completed hook can run again on retry or replay.

## Authentication

**Option 1: Individual fields (recommended)**
```yaml
host_env: MYSQL_HOST
dbname_env: MYSQL_DATABASE
user_env: MYSQL_USER
password_env: MYSQL_PASSWORD
```

**Option 2: Connection string**
```yaml
connection_string_env: MYSQL_URL
# e.g. mysql://user:pass@host:3306/dbname
```

**SSL (mTLS):**
```yaml
ssl:
  enabled: true
  ca_env: MYSQL_SSL_CA      # path to CA cert
  cert_env: MYSQL_SSL_CERT  # path to client cert
  key_env: MYSQL_SSL_KEY    # path to client key
```

## Common Patterns

**Upsert by composite key:**
```yaml
table: user_skills
upsert_key: [user_id, skill_id]
```

The MySQL connector serialises `dict` / `list` values to JSON strings via the shared `_serializer` module (consolidated in v0.7.5 alongside Postgres) — both encode through `json.dumps`.

**Schema-aware by default (`introspect_schema: true`).** At sync start drt reads `INFORMATION_SCHEMA.COLUMNS` for the target table once and routes each value by the column's real type — so a `dict`/`list` lands as JSON in a `JSON` column with **no configuration**. Introspection is best-effort: if `information_schema` isn't readable (locked-down grants) or the table doesn't exist yet, drt silently falls back to encoding every complex value. Set `introspect_schema: false` to disable it.

MySQL is supported by [managed destination tables](../guides/managed-destination-tables.md): opt-in
create-if-missing, pre-load drift checks, and nullable column appends. The guide lists the required
`CREATE` / `ALTER` privileges and explains why a fallback-typed primary key uses `VARCHAR(255)`.

Use `json_columns` to **override** introspection with an explicit allowlist — it always takes priority and surfaces an early error when an unlisted column carries a complex value:

```yaml
json_columns: [preferences, metadata]
```

**Match policy (`match_policy`, [#757](https://github.com/drt-hub/drt/issues/757)) — only-update / only-create:**

```yaml
sync:
  mode: upsert
  match_policy: update_only   # upsert (default) | update_only | create_only
destination:
  type: mysql
  table: crm.contacts
  upsert_key: [tenant_id, contact_id]
```

The default `upsert` policy inserts missing rows and updates existing rows.
`match_policy` can narrow that behavior when either half would be harmful:

- **`update_only`** emits `UPDATE ... SET ... WHERE <upsert_key>`, so a row
  missing from MySQL is skipped instead of inserted. It requires at least one
  non-key column and `SELECT` access to the target: MySQL reports rows changed,
  not rows matched, so drt performs a key-existence probe only when an UPDATE
  reports zero. That keeps an existing row whose values were already identical
  classified as a success rather than a false no-match.
- **`create_only`** uses a normal `INSERT`. Because MySQL uses the same `1062`
  response for every PRIMARY or UNIQUE constraint, drt verifies a duplicate
  against the configured `upsert_key`: an existing match is counted as skipped,
  while a collision on some other unique constraint remains a normal row error.
  drt deliberately does not use `INSERT IGNORE`, because MySQL can turn invalid
  values into warnings and insert coerced data, and it does not use a no-op
  `ON DUPLICATE KEY UPDATE`, because that would activate UPDATE triggers on rows
  promised to remain untouched.
  `create_only` also assumes `upsert_key` is backed by a PRIMARY or UNIQUE index:
  without one MySQL raises no `1062`, so the plain `INSERT` would add the duplicate
  row (the same assumption the default `upsert` already makes via
  `ON DUPLICATE KEY UPDATE`).

Both policies require a non-empty `upsert_key` and `SELECT` access to the target
table (the probes run only for ambiguous zero-row updates or duplicate inserts).
Policy-declined rows increment `SyncResult.skipped` and its `skipped_no_match`
breakdown; they are not errors. The policies compose with field mappings, masks,
and lookups, but are rejected for `mode: replace` and `mode: mirror`, whose write
semantics are incompatible.

**Replace mode (TRUNCATE + INSERT):**
```yaml
sync:
  mode: replace
```

**Zero-downtime replace via staging swap:**
```yaml
sync:
  mode: replace
  replace_strategy: swap   # default: truncate
```

drt creates a shadow table `{table}__drt_swap`, populates it across batches, then issues a single atomic `RENAME TABLE` from `finalize_sync` — MySQL guarantees the multi-table `RENAME TABLE original TO old, shadow TO original` is atomic in one statement, so readers of the original table never see an empty or half-populated state. Immediately before the rename, drt reads the live target's next `AUTO_INCREMENT` value and applies it to the shadow, so generated IDs do not restart after a swap.

Requirements: the destination user needs `CREATE`, `ALTER`, `DROP`, and `RENAME` privileges on the schema.

Caveats:
- Only one swap per table runs at a time: drt holds a `GET_LOCK` named lock until the cutover, and a second run fails before writing.
- `CREATE TABLE ... LIKE` does not keep the `DATA DIRECTORY` or `INDEX DIRECTORY` table options, so a swap moves such a table to the default location. Use `replace_strategy: truncate` for it.
- Views are resolved by name, so a view on the table reads the new table after the swap.
- Swap is refused when the target has incoming or outgoing foreign keys, or any triggers. `CREATE TABLE ... LIKE` does not copy foreign keys or triggers, and an incoming foreign key follows the renamed target to `{table}__drt_old`, where it prevents the cleanup drop. For outgoing foreign keys or triggers, use `replace_strategy: truncate`; for an incoming foreign key, truncate is not safe either — use `sync.mode: upsert` / `full`, or remove/change the dependency. MySQL shows a trigger only to a user with the `TRIGGER` privilege on the table. Without that privilege drt cannot detect triggers, and a swap drops them: grant `TRIGGER` to the destination user, or check with `SHOW TRIGGERS` as an administrator before using swap.
- drt checks those objects before staging and again immediately before the rename. A stale `{table}__drt_old` from an older failed run is also refused before staging.
- If a post-rename `DROP TABLE {table}__drt_old` fails, drt attempts to rename the tables back and remove the shadow. If that recovery fails, stop concurrent runs and inspect both tables before retrying.
- An interrupted swap can leave `{table}__drt_swap` or `{table}__drt_old`. Use `drt clean --orphans` first without `--execute` to preview the exact configured shadow. The command never lists or drops `{table}__drt_old`, because that table may contain the only surviving copy of the pre-swap data. The live swap's named-lock session raises its `wait_timeout` to the server maximum and is checked before each batch and cutover, so `--execute` refuses the shadow while that lock is held; an unexpected lock-session disconnect fails the sync closed. Recover or compare `__drt_old` manually as a DBA before removing it.

### Recovering a stuck swap

Versions before this guard could publish the new table and leave the original as
`{table}__drt_old`, with child foreign keys pointing at the old name. Stop the
sync and take an administrative backup first. Inspect both objects with:

```sql
SHOW CREATE TABLE {table};
SHOW CREATE TABLE {table}__drt_old;
```

If the old data should be restored, put the original object back and then remove
the replacement after checking it:

```sql
RENAME TABLE {table} TO {table}__drt_recovery,
             {table}__drt_old TO {table};
DROP TABLE {table}__drt_recovery;
```

If the new data should be kept, first recreate on `{table}` every required
foreign key and trigger shown by `SHOW CREATE TABLE {table}__drt_old`. Then
change each child constraint that still references `{table}__drt_old` to
reference `{table}`, verify the application reads the new table, and only then
drop `{table}__drt_old`. Have a DBA perform this step: the exact
`ALTER TABLE ... DROP FOREIGN KEY ... ADD CONSTRAINT ...` definitions must come
from the affected child tables, and dropping the old table first can destroy the
only copy of the original constraints/triggers.

Same `replace_strategy: swap` is supported on Postgres (transactional `ALTER TABLE ... RENAME`) and ClickHouse (atomic `EXCHANGE TABLES`, requires CH 21.8+).

**Mirror mode (differential delete, [#340](https://github.com/drt-hub/drt/issues/340) Step 2 — v0.7.7+):**

```yaml
sync:
  mode: mirror
destination:
  type: mysql
  table: hr.employees
  upsert_key: [employee_id]   # required for mirror
```

Mirror upserts every source row (same as `full`), then issues a single end-of-sync DELETE that removes destination rows whose `upsert_key` was not observed in the source. The MySQL implementation builds the `NOT IN` list with explicit `%s` placeholders because pymysql does not auto-expand a `tuple-of-tuples` parameter the way psycopg2 does:

- **single-column** form: `DELETE FROM \`<table>\` WHERE \`<key>\` NOT IN (%s, %s, ...)` with a flat values list
- **composite** form: `DELETE FROM \`<table>\` WHERE (\`c1\`, \`c2\`) NOT IN ((%s, %s), (%s, %s), ...)` with values flattened row-major

The same `_quote_ident` helper that v0.7.4 ([PR #514](https://github.com/drt-hub/drt/pull/514)) hardened across all replace / insert / upsert / row-count paths is reused for the DELETE — `mydb.scores` correctly renders as `` `mydb`.`scores` `` regardless of which mode you use.

Mirror is appropriate when **rows disappearing from the source should disappear from the destination** — master tables (employees / SKUs / permissions) where deletions need to propagate without the TRUNCATE / re-insert cost of `replace` mode.

Comparison:

| Mode | New rows | Updated rows | Removed-from-source rows | Cost shape |
|---|---|---|---|---|
| `upsert` / `full` | upsert | upsert | stay in destination | upsert per row |
| `replace` | INSERT | INSERT | DELETEd as side effect | TRUNCATE + INSERT all |
| **`mirror`** | upsert | upsert | **DELETEd by upsert_key NOT IN (...)** | upsert per row + 1 DELETE |

Safety guards:

- **Empty source short-circuit** — if no batch ever delivered records, the DELETE is skipped. A transient empty source (auth failure mid-extract, vendor outage) cannot wipe the destination.
- **Run-time change guards** — `sync.guards.max_deletes` and
  `max_delete_pct` execute the final mirror DELETE inside the finalize
  transaction, judge its authoritative affected-row count, and roll it back on
  a trip. Destination mirror first counts the exact scoped percentage baseline;
  tracked mirror counts its staged-state baseline, while diff mirror has no
  percentage baseline and fails closed. Guarded finalization also verifies that
  the target table—and `_drt_synced_keys` for tracked mirror—uses InnoDB; an
  unknown or non-transactional engine is refused before DELETE because rollback
  cannot provide the safety contract. `drt run --force-guards` proceeds and
  records the override. Replace-swap is guarded by locked-table counts before
  the swap (and also requires an InnoDB target); replace-truncate is not.
- **Failed rows excluded from the key set** — only successfully upserted keys count as "observed source state"; a row that failed during upsert won't cause its destination counterpart to be deleted.
- **`upsert_key` required** — load() raises `ValueError` before any write if `destination.upsert_key` is empty.
- **Composite keys supported** — `upsert_key: [tenant_id, employee_id]` produces `WHERE (tenant_id, employee_id) NOT IN (...)`.

Memory constraint: the in-process key set is memory-bound to source key cardinality. For tables with **more than a few million keys** the temp-table strategy ([#340 follow-up](https://github.com/drt-hub/drt/issues/340)) will be more appropriate. Mirror as shipped today is appropriate for small/medium reference tables.

**Tracked mirror (`mirror.strategy: tracked`, [#686](https://github.com/drt-hub/drt/issues/686)) — for tables the application also writes to:**

```yaml
sync:
  mode: mirror
  mirror:
    strategy: tracked   # default: "destination" (the behaviour described above)
```

Instead of diffing against the whole destination table (only correct when drt exclusively owns it), `tracked` persists the set of `upsert_key` tuples drt has itself synced in a drt-managed `_drt_synced_keys` table (created lazily in the target's database) and deletes only `previously-synced − current-source` keys — so rows the application wrote are never deletion candidates. First run baselines without deleting; lost state re-baselines with a WARN; target delete + state rewrite share one transaction. See the [Postgres tracked-mirror section](postgres.md) for the full semantics — the MySQL implementation is identical apart from placeholder building (explicit `%s` lists).

**Required destination privileges ([#695](https://github.com/drt-hub/drt/issues/695)):** tracked mirror needs `DELETE` on the target plus grants on the state table, beyond the `mode: full` set (`SELECT, INSERT, UPDATE`). This bit a real least-privilege MySQL rollout (`(1142, "CREATE command denied to user … for table '_drt_synced_keys'")`):

```sql
-- target table: DELETE is the tracked-mirror addition
GRANT SELECT, INSERT, UPDATE, DELETE ON `analytics`.`scores` TO 'retl_user'@'%';
-- state table: pre-provision it once as an admin to skip the CREATE grant
CREATE TABLE IF NOT EXISTS `analytics`.`_drt_synced_keys` (
  sync_name VARCHAR(255) NOT NULL,
  key_hash  CHAR(64)     NOT NULL,
  key_json  TEXT         NOT NULL,
  PRIMARY KEY (sync_name, key_hash)
) ENGINE=InnoDB;
GRANT SELECT, INSERT, DELETE ON `analytics`.`_drt_synced_keys` TO 'retl_user'@'%';
-- table-level grants can be issued before the table exists
```

Two MySQL-specific traps:

1. **The DELETE grant fails late, not on the first run.** The first run baselines and issues no deletes, so a missing `DELETE` privilege only detonates on the *first real generation change* — potentially weeks after rollout. Grant it up front.
2. **`CREATE TABLE IF NOT EXISTS` still needs `CREATE` — MySQL checks the privilege *before* the existence check**, so pre-creating `_drt_synced_keys` alone did not historically avoid the grant. Since v0.8.x drt first probes `information_schema.tables` and **skips the CREATE entirely when the table already exists**, so an admin can pre-provision the state table (SQL above) and run the sync user with **no DDL privilege** — the sanctioned pattern for "no CREATE for app users" hardening.

Tracked mirror uses a temporary staging table to compute the state diff server-side when the user has `CREATE TEMPORARY TABLES`. That database-scoped privilege is optional: when it is unavailable, drt transparently reads the sync's state and computes the same diff client-side. The no-DDL pre-provisioning contract above therefore stays intact, with the tradeoff that a very large `_drt_synced_keys` set uses correspondingly more process memory during the fallback.

**Scoped mirror (`mirror.scope`, [#687](https://github.com/drt-hub/drt/issues/687)):** `scope: [parent_id]` restricts the mirror DELETE to rows whose scope values appeared in this run's source — the stateless fit for 1:N regeneration (delete stale children under regenerated parents, never touch rows under unobserved parents). Composable with `strategy: tracked` ([#694](https://github.com/drt-hub/drt/issues/694)) for co-writer-safe 1:N regeneration, provided `scope` is a subset of `upsert_key`. See the [Postgres scoped-mirror section](postgres.md) for the full semantics — identical on MySQL.

Same `sync.mode: mirror` is supported on **Postgres** (Step 1 — psycopg2's tuple-of-tuples auto-expansion), **ClickHouse** (Step 3 — `ALTER TABLE ... DELETE WHERE` mutation with `mutations_sync=1`), and **Snowflake** (Step 4 — forces the MERGE write path regardless of `config.mode`). BigQuery follows once contributor PR [#584](https://github.com/drt-hub/drt/pull/584) lands. `mirror.strategy: tracked` is currently **Postgres + MySQL only**.

## Schema-qualified table identifiers

MySQL identifier quoting applies consistently across all paths thanks to the `_quote_ident` helper hardened in v0.7.4 ([PR #514](https://github.com/drt-hub/drt/pull/514)):

- `scores` → `` `scores` ``
- `mydb.scores` → `` `mydb`.`scores` ``

This means you can write `table: mydb.scores` without worrying about reserved words, mixed case, or schema-qualified addressing being mis-quoted on any of the replace / insert / upsert / row-count / swap / mirror paths.

## As a source — retry on transient extract failures ([#766](https://github.com/drt-hub/drt/issues/766))

When MySQL is the **source** of a sync, opening the connection and running the model query are
retried automatically (3 attempts, exponential backoff from 1s, capped at 60s). No configuration
— it is always on, and separate from the `sync.retry` knobs that govern the load side.

**Retried** (pymysql):

- `InterfaceError` — always; pymysql raises it when its own connection object is unusable.
- `OperationalError` **only** with a client-side connection errno: `2002` (can't connect via
  socket), `2003` (can't connect to host), `2006` (server has gone away), `2013` (lost connection
  during query), `2055`.

**Not retried:** anything else. Unlike the [Postgres source](postgres.md), `OperationalError` is
*not* retried on class alone — pymysql overloads it across both the client errno space and the
server's, where it also covers permanent conditions like **1045 access denied** and **1049
unknown database**. Retrying a bad password three times is pure waste and can trip an
account-lockout policy. An `OperationalError` with no usable errno is treated as permanent:
failing fast beats retrying something unclassifiable.

⚠️ **Scope: connection + query execution + fetching the result set only.** A failure *after the
first row has been yielded* is not retried and fails the sync — those rows are already loaded
into the destination and cannot be un-sent. See
[API_REFERENCE](../llm/API_REFERENCE.md#source-side-retry-766) for the full rationale.

## Notes

- Requires `pip install drt-core[mysql]` (uses `pymysql`)
- **Query tagging** ([#768](https://github.com/drt-hub/drt/issues/768)): every query gets the leading `/* drt app=drt sync=<name> run_id=<id> ... */` comment and PyMySQL's bounded `program_name` connection attribute by default; a `program_name` in the connection URL is preserved. The driver omits connection attributes when an older server does not advertise support; disabled tagging sends neither. See `query_tagging` in `docs/llm/API_REFERENCE.md`.
- `upsert_key` columns must have a UNIQUE or PRIMARY KEY constraint on the target table
- `drt test` validators (row_count, not_null, freshness, unique, accepted_values, query) work with MySQL
- `--dry-run` shows row count diff for `mode: replace`
- The connection uses `charset: utf8mb4` and `autocommit: false` by default so multi-statement work runs in a single transaction
