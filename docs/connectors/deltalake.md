# Delta Lake source and destination

Read [Delta Lake](https://delta.io/) tables from a local path, S3, or GCS as a drt source, or write batches to an existing Delta table without a warehouse in between.

```bash
pip install drt-core[deltalake]
```

drt loads the Delta table with the [`deltalake`](https://pypi.org/project/deltalake/) (delta-rs) bindings into Arrow, registers it in an in-memory DuckDB, and runs your model SQL against it — so column selection and incremental cursor filters work like any other source.

The destination uses the same delta-rs bindings and supports append (`mode: insert`) and keyed upsert (`mode: merge`) against an existing table. Each `load()` attaches a fresh UUID and run id as Delta commit custom metadata. That marker is checked only after an exception: a failed commit is accepted only when the exact marker can be read back; otherwise drt raises delivery-unknown and never blindly retries the mutation. Replaying an insert after delivery-unknown can append duplicate rows because Delta append has no drt idempotency key; prefer `mode: merge` with `upsert_key` when replay safety matters.

The check reads the newest 10,000 commits. If more commits than that land before it runs, a write that did succeed is reported as delivery unknown; with `mode: insert`, check the table before rerunning so the batch is not appended twice.

The `deltalake` extra needs `deltalake>=1.6.0` (earlier releases accepted `>=0.17`). This also applies if you only use the Delta source.

With `mode: insert`, delivery is intentionally **at least once**: each engine batch
commits independently, and there is no transaction spanning the whole run. If a
later batch is rejected after an earlier batch committed, the run does not advance
the watermark, so the next run appends the earlier batch again
([#1439](https://github.com/drt-hub/drt/issues/1439)). Use keyed `mode: merge` when
a rerun must not duplicate rows.

## Profile (`~/.drt/profiles.yml`)

```yaml
lakehouse:
  type: deltalake
  location: s3://my-bucket/delta/users     # local path, s3://…, or gs://…
  table: users                             # SQL name to query it as (default: last path segment)
  storage_options:                         # optional cloud auth (delta-rs storage options)
    AWS_ACCESS_KEY_ID_ENV: AWS_KEY          # a key ending in _ENV is read from that env var
    AWS_SECRET_ACCESS_KEY_ENV: AWS_SECRET
```

| Field | Required | Notes |
|---|---|---|
| `type` | ✅ | `deltalake` |
| `location` | ✅ | Delta table root — local path, `s3://bucket/table`, or `gs://bucket/table` |
| `table` | — | SQL name the table is registered under. Defaults to the last path segment of `location`. |
| `storage_options` | — | Passed to delta-rs for cloud auth. Any key ending in `_ENV` is resolved from the named environment variable (e.g. `AWS_ACCESS_KEY_ID_ENV: AWS_KEY` → `AWS_ACCESS_KEY_ID` = `$AWS_KEY`). |

See the [delta-rs storage docs](https://delta-io.github.io/delta-rs/usage/loading-table/) for the full set of S3 / GCS / Azure options.

## Use it in a model

```sql
-- models/active_users.sql
SELECT id, email, updated_at
FROM users
WHERE updated_at > '{{ cursor }}'
```

```yaml
# syncs/users_to_hubspot.yml
source:
  profile: lakehouse
  model: active_users
```

## Destination

```yaml
destination:
  type: deltalake
  location: ./data/activation/users
  mode: merge                 # insert or merge
  upsert_key: [user_id]       # required for merge
  schema_mode: fail           # fail or merge for nullable new columns
```

`location` must be a local path to an existing Delta table. Writing to S3, GCS or Azure is
not supported yet and is rejected: safe concurrent commits there have not been verified.
Reading from object stores as a source is unaffected. `schema_mode: fail` rejects new
columns; `schema_mode: merge` adds nullable columns and never changes or drops
existing types. Merge source keys must be present, non-null, and unique within
the batch. A merge updates only columns present in the batch; rows in one merge
batch must have the same column set. `replace`, `mirror`, managed tables, hooks, match policies,
`fill_empty`, and plan/read-back are not supported and are rejected or marked
unavailable at config/plan time. When writing, every variable named by an `_ENV`
option must be set; drt stops instead of using other credentials on the host.

## Notes

- The whole table is read into memory, then filtered by your SQL in DuckDB — fine for moderate tables; for very large tables prefer a narrow `SELECT` + an incremental cursor.
