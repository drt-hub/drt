# Redis Destination

Write warehouse rows into an online Redis cache or feature-serving store. Each
row is upserted to one key rendered from that row. The first version supports
standalone Redis only, with no deletes, replace, mirror, or cluster mode.

## Installation

```bash
pip install 'drt-core[redis]'
```

## YAML example

```yaml
destination:
  type: redis
  url_env: REDIS_URL
  key_template: "feature:user:{{ user_id }}"
  value_format: json
  ttl_seconds: 3600
```

Set `REDIS_URL` outside the project YAML. Use `redis://` for an unencrypted
connection or `rediss://` for TLS; TLS is selected by the URL scheme. Optional
username and password environment-variable references can be configured when
the URL does not contain credentials:

```yaml
destination:
  type: redis
  url_env: REDIS_URL
  username_env: REDIS_USERNAME
  password_env: REDIS_PASSWORD
  key_template: "profile:{{ row.id }}"
  value_format: hash
```

Credentials and resolved URLs are never written to errors or logs.

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `type` | `"redis"` | — | Required |
| `url_env` | string | — | Environment/secret reference for a `redis://` or `rediss://` URL |
| `key_template` | string | — | Jinja template rendered with row fields and the full row under `row` |
| `value_format` | `json` or `hash` | `json` | Store the complete row as one JSON string, or write row fields with `HSET` |
| `ttl_seconds` | positive integer | null | Optional expiration applied to each written key |
| `username_env` | string | null | null | Optional environment/secret reference for the Redis username |
| `password_env` | string | null | null | Optional environment/secret reference for the Redis password |

`value_mode`, `format`, and `ttl` are accepted as compatibility aliases for
`value_format` and `ttl_seconds`. A missing, null, or empty rendered key is a
row failure. An existing key must already have the Redis type selected by
`value_format`; a mismatched key is left untouched and recorded as a safe
per-row failure rather than being deleted or replaced. Hash writes update the
fields present in the row and do not remove other fields already on the key.
Duplicate rendered keys within one run follow normal upsert semantics: the
last row written wins.

## Sync modes

Redis is an upsert-only destination. Use `full`, `incremental`, or `upsert`
sync modes. `replace`, `mirror`, and cluster mode are rejected during config
validation; Redis never deletes keys as part of a sync.

Rows are handled independently. With `sync.on_error: skip`, later rows still
run after a failed write. With `sync.on_error: fail`, later rows are reported
as unattempted skips. Re-running the same row converges on the same key, but a
partial run is not transactional across keys.

## Notes

- The `redis` extra is optional and imported only when a non-empty batch is sent.
- `drt run --dry-run` previews the normal engine payload without connecting to Redis.
- TTL is applied to each key written in that load; a later upsert refreshes the
  TTL. Omitting `ttl_seconds` clears any existing expiry as part of the write,
  for both JSON and hash values. Hash upserts do not remove stale fields that
  are absent from the newer row, so use a different key or an explicit cleanup
  operation when fields must disappear.

## Limits

- A key field that is missing or null is a row error. If you write a fallback in
  the template yourself, such as `{{ user_id | default('unknown') }}`, that
  fallback is used, and rows sharing it overwrite each other.
- The key type check and the write are separate commands. Do not let another
  writer change the type of the same keys while a sync runs.
