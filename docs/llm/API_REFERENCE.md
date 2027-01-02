# drt API Reference

Single-file reference for all configuration fields. Optimized for LLM use — use this to generate valid drt YAML without hallucinating field names.

---

## `drt_project.yml`

```yaml
name: my-project          # required: project identifier
version: "0.1"            # optional, default: "0.1"
profile: default          # optional, default: "default" — maps to ~/.drt/profiles.yml
                          # Override at runtime: drt run --profile prd  or  DRT_PROFILE=prd drt run
history:                  # optional: sync execution history (#276)
  enabled: true           # default: true — set to false to disable history altogether
  retention_days: 30      # default: 30 — entries older than this are pruned on each append
  max_entries: 500        # default: 500 — remote backends cap entries per sync; local ignores it
state:                    # optional: persistence backend (#756, #920); see docs/guides/remote-state.md
  backend: local          # default: local; gcs, s3, and warehouse are available
  # backend: gcs required fields: bucket. optional: prefix.
  # backend: s3 required fields: bucket. optional: prefix, region, aws_profile,
  #   aws_access_key_id_env, aws_secret_access_key_env, aws_session_token_env,
  #   endpoint_url (S3-compatible endpoints — MinIO, R2, etc.).
  # backend: warehouse required fields: connection_profile (names a profiles.yml
  #   entry — Postgres, Snowflake, Databricks, or BigQuery). See
  #   docs/guides/warehouse-state.md.
  # Every field above is rejected when backend is local; bucket is required
  # for both gcs and s3, the six S3-only fields are rejected under gcs, and
  # connection_profile is only valid under warehouse.
  idempotency: false      # optional (#1099), warehouse + Postgres only; per-record ledger (not used by mode: replace / mirror)
  audit_trail:            # optional (#1100), warehouse + Postgres only
    enabled: false
    retain_days: 30       # required and > 0 when enabled
    fields: [customer_id] # required/non-empty when enabled; destination-facing, post-mask fields
vars:                     # optional: project vars (#783) — reviewed, in-repo defaults
  lookback_days: 7        # referenced as {{ var('lookback_days') }}
  hubspot_pipeline: default
query_tagging:            # optional: cost-attribution query tagging (#768)
  enabled: true           # default: true — every query gets an SQL comment/label; false disables
  extra:                  # optional: merged into every tag payload
    team: growth
on_run_start:             # accepted/validated; execution is deferred (ADR 0022 PR 3+)
  - sql: "CALL begin_run('{{ run_id }}')"
    timeout: 5m           # optional; positive per-statement duration, max 1h
on_run_end:               # same strict, ordered, non-empty object-list shape
  - sql: "CALL finish_run('{{ run_id }}', '{{ status }}')"
```

With the local backend, history is stored under `.drt/history/<sync_name>.jsonl` (one file per sync, JSONL format).
Inspect via `drt status --history` or the `drt_get_history` MCP tool. `drt status --check` (or `drt_get_status(check=True)`) judges freshness against `alerts.on_stale` and exits 1 when a sync is stale.
State backend selection is documented in `docs/guides/remote-state.md`; it is independent of `sync.watermark.storage`.

### Query tagging (#768)

When enabled, the base payload is `app=drt`, `sync=<name>`, `run_id=<id>`, and the configured
`extra` keys. The paths add tags as follows:

| Path | Tags added to the base payload |
| --- | --- |
| Source extract and destination load/finalizer queries | none |
| `pre_extract` hook SQL | `hook_phase=pre_extract` |
| `post_load` hook SQL | `sync_run_id=<engine execution id>`, `hook_phase=post_load` |

The universal fallback is a leading SQL comment that every dialect understands. BigQuery,
Snowflake, Databricks, PostgreSQL, and MySQL additionally get native tagging
(BigQuery job `labels`, Snowflake session `QUERY_TAG`, Databricks `query_tags`, PostgreSQL
`application_name`, and MySQL `program_name` connection attributes),
so the engine's query history/activity views can attribute work per sync without grepping SQL
text. Native values are sanitized and bounded for each engine; the SQL-comment fallback remains
in place. ClickHouse, DuckDB, and SQL Server use only the universal comment.
`sync_run_id` is therefore not emitted on extract, destination load/finalizer, or `pre_extract`
paths by default. `extra` is merged with drt's base payload and wins on key collisions, except
that `post_load` always carries the engine's own `sync_run_id`; `run_id` is the query-attribution
id and `sync_run_id` is the per-sync execution id. Set `query_tagging.enabled: false`
to turn it off entirely. Do not put secrets in `query_tagging.extra`, because tag values may be
sent in SQL comments or warehouse query metadata.

### Project vars (#783)

Anything project-shaped — a default lookback window, a campaign tag, the pipeline id that
differs between sandbox and prod — belongs in `vars:` rather than an environment variable.
Reference them with `{{ var('name') }}` or `{{ var('name', default) }}` in **model SQL** and
**YAML string fields** (alongside `${ENV}`):

```yaml
# syncs/users.yml
model: |
  SELECT * FROM mart_users
  WHERE updated_at > CURRENT_DATE - {{ var('lookback_days') }}
destination:
  type: hubspot
  pipeline: "{{ var('hubspot_pipeline') }}"
```

```bash
drt run --vars 'lookback_days: 1, hubspot_pipeline: sandbox'
```

**Precedence** (highest first): `--vars` > `DRT_VAR_<NAME>` env var > project `vars:`.
An undefined var with no default is a **validate-time** error — `drt validate` reports it per
file (including vars used inside `model:` SQL) instead of failing halfway through a run.

Vars are **scalar-shaped**: a rendered var becomes a string that pydantic coerces to the
field's type (`{{ var('lookback_days') }}` → `"7"` → `7`). A list/dict var interpolated into a
YAML field renders as its Python repr and will fail that field's validation — use one var per
scalar, the same shape `${ENV}` substitution already has.

`var()` joins the deliberately tiny SQL template surface (`cursor_value` / `watermark`) and
composes with it in a single render. Full Jinja control flow and macros are an explicit
non-goal — the surface stays predictable. Var values interpolate into SQL text exactly like
`${ENV}` does: they are reviewed project config, not user input.

---

## `~/.drt/profiles.yml`

```yaml
default:
  type: bigquery            # "bigquery" | "duckdb" | "sqlite" | "postgres" | "redshift" | "clickhouse" | "snowflake" | "mysql" | "databricks" | "sqlserver"
  project: my-gcp-project   # BigQuery: GCP project ID
  dataset: analytics        # BigQuery: dataset name
  location: US              # optional: "US" (default), "EU", "asia-northeast1", etc.
  method: application_default  # "application_default" | "keyfile"
  keyfile: ~/.drt/sa.json   # only when method=keyfile

# DuckDB example:
duckdb_local:
  type: duckdb
  database: ./data/local.duckdb
  dataset: main

# SQLite example:
sqlite_local:
  type: sqlite
  database: ./data/local.db     # path to .sqlite/.db file, or ":memory:"

# PostgreSQL example:
prod_pg:
  type: postgres
  connection_string_env: DATABASE_URL   # env var with postgres:// URL
  dataset: public

# Redshift example:
redshift_prod:
  type: redshift
  host: my-cluster.xxx.us-east-1.redshift.amazonaws.com
  port: 5439              # default: 5439
  dbname: analytics
  user: analyst
  password_env: REDSHIFT_PASSWORD
  schema: public          # default: "public"

# ClickHouse example:
ch_prod:
  type: clickhouse
  host: localhost
  port: 8123              # default: 8123 (HTTP interface)
  database: default
  user: default
  password_env: CLICKHOUSE_PASSWORD

# REST API example (source):
api_users:
  type: rest_api
  url: https://api.example.com/users
  auth:                       # optional — bearer | api_key | basic | oauth2_client_credentials
    type: bearer
    token_env: USERS_API_TOKEN
  pagination:                 # optional — offset | cursor | link_header
    type: offset
    limit: 100
  result_path: data.items     # optional dot-path to the records array
  incremental:                # optional (#767) — used by mode: incremental syncs
    start_param: updated_since  # request param that receives the last watermark value
```

### Managed bookkeeping schema (#960)

Postgres, Snowflake, Databricks, and BigQuery profiles accept
`managed_schema: _drt` (the default). It names drt's own schema/dataset for
snapshot-diff baselines and warehouse-backed state tables; it is not the
default schema for `model:` queries. The location is inside the Postgres
database, Snowflake database, Databricks catalog, or BigQuery project from the
same profile. drt can create the schema/tables, or an administrator can
pre-provision them and grant only the documented table-level permissions.

```yaml
warehouse_source:
  type: snowflake             # also postgres | databricks | bigquery
  # ... normal connection fields ...
  managed_schema: _drt
```

---

## `.drt/secrets.toml` (optional)

Local secret store for development. Gitignored by default.

Resolution order: explicit YAML value > environment variable > secrets.toml
> provider URI

`secrets.toml` can be stored as `secrets.toml.enc` using age encryption. When
the encrypted file exists, drt decrypts it in memory with `DRT_SECRETS_KEY` and
gives it precedence over plaintext. See
[`docs/guides/secrets-encryption.md`](../guides/secrets-encryption.md).

```toml
[destinations.mysql]
MYSQL_PASSWORD = "local-dev-password"

[destinations.github_actions]
GH_TOKEN = "ghp_xxxx"

[sources.snowflake]
SNOWFLAKE_PASSWORD = "dev-password"
# Key-pair auth (#737, preferred — new accounts enforce MFA on passwords):
# point private_key_env at a var holding the PEM private key contents.
SNOWFLAKE_PRIVATE_KEY = """-----BEGIN PRIVATE KEY-----
..."""
```

---

## Secret provider URIs (#782)

Any `*_env` field can be a `scheme://...` URI instead of a plain env var
name — tried last in the resolution order above, once explicit/env/toml
have all come back empty:

```yaml
password_env: "aws-sm://prod/drt/snowflake#password"
```

| Scheme | Extra | Example |
|---|---|---|
| `aws-sm://` | `drt-core[aws-secrets]` | `aws-sm://prod/drt/snowflake#password` |
| `gcp-sm://` | `drt-core[gcp-secrets]` | `gcp-sm://projects/p/secrets/drt-sf/versions/latest#password` |
| `vault://` | `drt-core[vault]` | `vault://secret/data/drt/snowflake#password` (`#key` required) |

See [Secret Provider URIs](../guides/secret-provider-uris.md) for IAM/policy
snippets, the caching behaviour, and `drt serve`-specific caveats.

---

## Environment variable substitution

Use `${VAR}` syntax in any string field of sync YAML (not just `model:`):

```yaml
model: SELECT * FROM `${GCP_PROJECT}.${BQ_DATASET}.users`
destination:
  url: "https://${API_HOST}/api/v1/contacts"
sync:
  watermark:
    bucket: ${PIPES_GCS_BUCKET}
```

Raises an error if the variable is not set. Supported since v0.6.1 for all string fields (previously only `model:`).

---

## State-aware selection and run artifacts

`state:modified` and `state:new` compare current sync files (and a referenced
local model SQL file) with `syncs[].config_hash` in a schema-v3 manifest:

```bash
drt docs generate --format json --output ci-baseline
drt run --select state:modified --state ci-baseline/manifest.json --dry-run --diff
```

The selectors also work with `drt build`, `drt test`, and `drt validate`.
`--state` is required; a missing/unreadable baseline fails open by selecting
all current syncs, while a readable schema-v1/v2 manifest fails with a request
to regenerate it. Environment/profile/project-var value changes are not part
of the per-sync file hash.

Every `drt run` that resolves a sync list writes
`target/drt/run_results.json`, independent of console `--output`. Use
`--target-path <dir>` to relocate it. The artifact wraps the same per-sync
result entries in `{schema_version, invocation, results}` and omits raw
exception text; it is not written for a preflight failure before sync
selection succeeds. `drt test` and `drt build` do not write this artifact.

---

## `syncs/<name>.yml` — Full Schema

```yaml
name: notify_slack          # required: unique sync identifier (matches filename)
description: "..."          # optional: human-readable description
model: ref('new_users')     # required: ref('table') | raw SQL | path to .sql file

destination:                # required: see Destination Configs below
  type: rest_api
  # ... destination-specific fields

sync:                       # optional: all fields have defaults
  mode: full                # "full" (default) | "incremental" | "upsert" | "replace" | "mirror". replace/mirror: Postgres, MySQL, ClickHouse, Snowflake, Databricks, BigQuery; SQL Server supports replace (truncate or plain-table swap) and destination-strategy mirror; DuckDB supports staged truncate replace and destination-strategy mirror
  replace_strategy: truncate # "truncate" (default) | "swap"; only valid with mode: replace; SQL Server accepts truncate or plain-table swap; DuckDB accepts truncate only
  match_policy: upsert      # optional (#757): "upsert" (default) | "update_only" (only touch rows that already exist — no-match rows are SKIPPED, counted in SyncResult.skipped with a skipped_no_match breakdown; `drt run` prints "N skipped (M no match)" and --output json adds rows_skipped / rows_skipped_no_match) | "create_only" (only insert rows that don't exist — existing rows untouched). Applies to the upsert write path (mode: full/upsert/incremental); rejected for replace/mirror; fails fast on destinations that don't implement it. Postgres + MySQL + ClickHouse (update_only only) + DuckDB + SQL Server (destination.mode: merge) + HubSpot + Intercom + Klaviyo profiles + Pipedrive + Salesforce Bulk (Salesforce requires destination.operation: upsert; create_only needs a custom writable external ID); ClickHouse rejects create_only because ReplacingMergeTree merges are eventual and its insert path is not atomic; other SaaS destinations follow per-PR
  write_policy: overwrite  # optional (#1238): "overwrite" (default) | "fill_empty"; fill only NULL/blank destination values, new rows in full; rejected for replace
  write_policy_overrides:  # optional: exact destination column/property name -> policy
    lifecycle_stage: overwrite
  mirror:                   # optional (#686): mirror-mode delete behaviour — only valid with mode: mirror
    strategy: destination   # "destination" (default: compare with whole target) | "tracked" (delete only drt-owned keys; unsupported on BigQuery) | "diff" (delete exact source-snapshot removals)
    scope: [parent_id]      # optional: restrict deletes to observed scope values. Works with destination/tracked; tracked+scope on Postgres/MySQL/Snowflake/ClickHouse/Databricks. Rejected with strategy: diff
  incremental_strategy: cursor # "cursor" (default) | "diff" (#755). diff requires mode: upsert|mirror, no cursor_field, a destination upsert_key, and a Postgres/Snowflake/Databricks/BigQuery source
  diff:                     # only with incremental_strategy: diff; omitted means hash_columns: all
    hash_columns: all       # "all" or a non-empty list; key columns are excluded from all
  cursor_field: updated_at  # required when mode=incremental — column name for watermark
  backfill:                 # optional ADR 0021 fixed half-open windows; cursor strategy only
    window: 1d              # positive duration for timestamp cursors, positive int for numeric
    start: "2025-01-01T00:00:00Z" # required first-run lower bound
    end: "2025-04-01T00:00:00Z"   # optional fixed exclusive ceiling
  hooks:                    # pre_extract/PostgreSQL/MySQL post_load execute in drt run, opted-in MCP, and opted-in serve
    pre_extract:            # source hook; ordered, non-empty object list
      - sql: "CALL refresh_stage('{{ sync_name }}', '{{ run_id }}')"
        timeout: 5m         # optional; default 5m, positive, maximum 1h
    post_load:              # destination hook; same strict object shape
      - sql: "CALL publish({{ rows_synced }})"
        timeout: 2m
  watermark:                # optional: remote watermark storage for stateless environments
    storage: local          # "local" (default) | "gcs" | "bigquery"
    bucket: my-bucket       # GCS only
    key: watermarks/s.json  # GCS only
    project: my-project     # BigQuery only
    dataset: my_dataset     # BigQuery only
    default_value: "2026-01-01 00:00:00"  # optional: fallback cursor for first run (v0.6.2)
    lag: "1 hour"           # optional (#759): overlap window — re-read this far behind the stored watermark to catch late-arriving rows. Duration string for timestamp cursors ("1 hour", same grammar as freshness.max_age) or positive int for numeric cursors. Storage-sourced watermarks only (never --cursor-value / default_value); the persisted watermark is never lagged. Overlap rows are RE-SENT each run — destination must tolerate duplicates (upsert_key)
  batch_size: 100           # default: 100 — rows per destination call
  on_error: fail            # "fail" (default) | "skip"
  computed_fields:          # optional (#763): declarative derived columns {field_name: jinja_template}
    full_name: "{{ row.first_name }} {{ row.last_name }}"   # reads SOURCE column names, like cursor_field / lookups
    signup_ms: "{{ (row.signup_ts.timestamp() * 1000) | int }}"
    source_system: "drt-${ENV}"          # constants and ${VAR} substitution both work
    # transform order: computed_fields -> field_mappings -> mask -> metadata_columns. A SINGLE-EXPRESSION template keeps the
    # Python value's type ({{ row.n * 1000 }} -> 5000, not "5000"); anything with surrounding text renders
    # as a string. A computed field can never read another (order-independent, like field_mappings).
    # Writing an existing column name replaces it in place and reads the ORIGINAL value (phone -> E.164).
    # Same Jinja env / filters / StrictUndefined as body_template. Syntax is validated at config load;
    # a missing column is a run-time error under on_error (skip = drop the row, fail = stop and name the field).
    # WARNING: a null passed THROUGH a filter renders as the string "None" (Jinja stringifies before
    # filtering) — write {{ (row.phone or '') | replace('-','') }} (parens matter: | binds tighter than
    # or, so an unparenthesized fallback only applies the filter to '', not to a non-null row.phone).
    # A bare {{ row.phone }} stays null.
  field_mappings:           # optional (#415): declarative column rename {source_column: destination_field}
    user_id: id             # applied after extraction + cursor tracking + lookups + computed_fields
    full_name: name         # cursor_field / lookups / computed_fields use SOURCE names; upsert_key / destination columns use MAPPED names
  mask:                     # optional (#427/#660): PII masking — obscure fields before they reach the destination
    email: hash             # "hash" (SHA-256 hex) | "redact" ("[REDACTED]"); keys reference the DESTINATION-facing name (post field_mappings)
    name: { strategy: truncate, length: 2 }  # object form for parameterised strategies (truncate keeps the first N chars)
    # runs as the last SOURCE-DATA transform (after computed_fields and field_mappings); nulls pass through; works on every destination; source SQL untouched
  ai:                       # optional (#1406, ADR 0028): realtime or one-batch execution for `drt run`; MCP/serve require server-owner opt-in
    provider: anthropic     # anthropic | gemini | openai | openai_compatible | claude_code
    mode: realtime           # `realtime` or `batch`; batch is Anthropic-only and `drt run` only
    on_failure: error        # `error` (default) | `deliver_without_ai` (realtime template destinations only)
    model: claude-sonnet-5-5  # required; no permanent default
    prompt: "Classify: {{ row | tojson_safe }}"  # exactly one of prompt / prompt_file
    # prompt_file: prompts/classify-customer.md  # project-relative UTF-8 Jinja file
    lookups:                              # optional: static read-only source queries, realtime only
      - name: segment
        query: "SELECT segment_id, tier FROM segments"  # exactly one SELECT/WITH; no row templating
        match: {segment_id: segment_id}                 # prepared row field -> result column
        columns: [tier]                                 # explicit result-column allowlist
        use: context                                    # `context` is model-only; `output` stays in row.ai.tools
        max_result_rows: 1000                           # default: 1000
        on_missing: "null"                              # `null` (default) | `error`
    # Lookups run once through the SQL source, then join in memory after mask.
    # Queries must be one static read-only SELECT/WITH; no templating or row values.
    # Realtime `drt run`/`drt run --dry-run` only; batch, plan, and non-SQL sources reject them.
    output_schema: {type: object, properties: {segment: {type: string}}, required: [segment]}
    output_columns:                       # optional: output_schema property -> destination column
      segment: customer_segment           # only declared top-level properties; targets must be unique
    include_ai: true                      # optional, default true; also deliver the nested `ai` object
    deliver_if:                            # optional exact match against one required top-level output property
      path: segment
      equals: qualified
    max_rows: 1000
    max_input_tokens: 200000
    skip_unchanged: false   # true requires ai.key or destination.upsert_key
    key: customer_id        # optional stable row identity
    cache_ttl: 7d            # optional sidecar expiry; default: no expiry
    batch:                    # only with mode: batch; one provider batch per sync
      max_requests: 10000     # positive, <= 100000; operator bound
      poll_interval: 60s      # positive duration; status-poll interval
    # AnthropicAdapter bounds one streamed results response at 256 MiB total
    # by default; max_result_bytes may lower that adapter-level limit.
    auth: {api_key_env: ANTHROPIC_API_KEY}  # Gemini defaults to GEMINI_API_KEY; OpenAI to OPENAI_API_KEY
    base_url: https://llm.example.test/v1  # required for openai_compatible
    allow_private_hosts: false             # compatible endpoints only; explicit private/local opt-in
    compatible_profile: {strict_json_schema: true}  # required for openai_compatible
    # unknown fields are rejected; prompt sees the post-mask row only
    # skip_unchanged caches validated row.ai output in the atomic state sidecar
    # output_columns/include_ai are validated before extraction/model spend and apply to
    # realtime, cache-hit, batch, DLQ, and managed-table delivery paths.
    # deliver_if filters schema-valid fresh results and cache hits before destination delivery;
    # on_failure: deliver_without_ai cannot be combined with deliver_if or output_columns.
    narrative:                 # ADR 0032: bounded run-level artifact narrative
      # Gemini and openai_compatible are not supported for narrative yet.
      input: prepared_rows     # only accepted input shape
      prompt: "Summarize: {{ rows | tojson_safe }}"  # exactly one of prompt / prompt_file
      # prompt_file: prompts/weekly-narrative.md  # bounded, project-relative UTF-8 Jinja file
      output_schema: {type: object, properties: {narrative: {type: string}}, required: [narrative], additionalProperties: false}
      order_by: [week, segment]  # or snapshot_key: unique_ordered_id
      max_rows: 5000
      max_chunks: 50
      max_calls: 51
      max_input_tokens: 100000
      max_output_tokens: 512
      max_total_output_tokens: 25600
      skip_unchanged: false    # true is not supported yet
      key: weekly-summary       # required narrative product identity
      on_error: skip            # only supported narrative policy; fail is not supported yet
      delivery:                 # optional explicit delivery
        type: run_artifact      # only supported target in this slice
        path: narratives/{sync_name}/{sync_run_id}.json
      # narrative execution fails closed before extraction/provider calls until a later ADR 0032 slice.
    group_by: [segment]        # B1: one bounded summary request per post-mask group
    max_groups: 100
    max_rows_per_group: 1000
    max_group_input_bytes: 262144
    max_total_output_tokens: 25600
    on_error: skip            # only supported group-summary policy; fail is not supported yet
    group_summary_delivery:
      type: run_artifact
      path: summaries/{sync_name}/{sync_run_id}.json
    # Group summaries are realtime run/dry-run only; batch, plan/apply,
    # compare/preview, lookups, narrative, and claude_code are not supported yet.
    # Calls are one-shot; skipped summaries are not automatically retried.
     # real `drt run` requires the explicit run_artifact delivery above; dry-run/plan never call a provider.
  metadata_columns:         # optional (#762): opt-in engine-injected bookkeeping columns {synced_at, run_id, sync_name}
    synced_at: _drt_synced_at  # UTC run-start timestamp, ISO 8601 — one value per run_sync() call, shared by every row it writes
    run_id: _drt_run_id        # CLI-invocation-level id; null for library callers of run_sync() that pass none
    sync_name: _drt_sync_name  # the sync's own name — off by default even when the other two are set
    ai_provider: _drt_ai_provider        # optional; configured provider, null for legacy cache provenance
    ai_model: _drt_ai_model              # optional; provider-reported model, otherwise null
    ai_template_hash: _drt_ai_template   # optional; prompt/context/schema hash, never row values
    ai_generated_at: _drt_ai_generated   # optional; generation time; cache hits retain the original value
    # runs LAST of every transform (after mask) — column names here are already destination-facing (chosen
    # directly, not derived), and values are engine bookkeeping, not source data, so nothing to rename/mask.
    # Target column must already exist on the destination (dict enrichment, not DDL). Flows to every
    # destination that takes a list[dict], including file/blob. A DLQ'd record's columns reflect the
    # ORIGINAL failed attempt — drt retry resends the stored record verbatim, values are not refreshed.
  idempotency_key: "{{ row.id }}" # optional (#1099): per-record key for state.idempotency's Postgres warehouse ledger; defaults to upsert_key for destinations that append; no default for postgres, mysql or destination mode: merge, which overwrite by key; ignored with mode: replace / mirror and by staged_upload / salesforce_bulk
  dlq:                      # optional (#278): Dead Letter Queue — persist per-record load failures for replay
    enabled: false          # default: false (opt-in) — writes FULL records to .drt/dlq/<sync>.jsonl (a PII decision)
    max_records: 10000      # default: 10000 — cap queue size; oldest entries dropped past this (0 = unbounded)
  rate_limit:               # sync-level pacing (applied unless destination overrides)
    requests_per_second: 10 # default: 10 — set to 0 to disable rate limiting; float allowed (2.5 = one request per 0.4s)
    burst: null             # optional (#769): default null = strict minimum interval between requests.
                            # An integer >= 1 lets idle time accumulate up to N requests' worth of
                            # credit, spendable back-to-back — smooths bursty batches without
                            # raising the sustained rate. null is byte-identical to pre-#769 behaviour.
  retry:                    # sync-level retry (applied unless destination overrides)
    max_attempts: 3         # default: 3
    initial_backoff: 1.0    # default: 1.0 seconds
    backoff_multiplier: 2.0 # default: 2.0 — set to 1.0 for linear/constant backoff
    max_backoff: 60.0       # default: 60.0 seconds
    retryable_status_codes: [429, 500, 502, 503, 504]  # default as shown
    # Retry-After (#769): when a retryable HTTP response (429/503 from Slack,
    # HubSpot, Intercom, Zendesk, …) sends a `Retry-After` header (delay-seconds
    # or HTTP-date), drt waits max(retry_after, computed_backoff), capped by
    # max_backoff — honouring the server instead of retrying too early/late.
    # Header-less responses and network errors keep pure exponential backoff.

# Per-destination retry override (#277): set `retry:` inside any HTTP
# destination block to override `sync.retry` for that destination only.
# Priority order: destination.retry > sync.retry > RetryConfig defaults.
# destination:
#   type: notion
#   retry_creates: false    # default; Notion page creation is blind (ADR 0023)
#   retry:
#     max_attempts: 7       # only this destination retries 7 times

# Per-destination rate limit override (#769): set `rate_limit:` inside any HTTP
# destination block to override `sync.rate_limit` for that destination only.
# Priority order: destination.rate_limit > sync.rate_limit > RateLimitConfig defaults.
# destination:
#   type: hubspot
#   rate_limit:
#     requests_per_second: 4  # only this destination is paced at 4/s
#     burst: 8
#
# Limiters are SHARED PER ENDPOINT across a whole `drt run`, so `--threads 4`
# against one HubSpot portal now paces 4 concurrent syncs through ONE bucket
# instead of four independent ones (which previously allowed 4x the intended
# rate). The endpoint identity is the real quota holder — the HubSpot portal
# (token, NOT object_type), the Slack webhook, the Zendesk subdomain, the
# Airtable base (not table), the REST API host. When two syncs sharing an
# endpoint ask for different rates, the LOWEST rate wins for all of them.
#
# Connectors with a known vendor ceiling clamp to it even if you configure
# higher: HubSpot 9/s, Zendesk 11/s, GitHub Actions 5/s, Notion 3/s.
# Configuring a LOWER rate than the ceiling is always honoured.

tests:                      # optional: post-sync validation (DB destinations only)
  - row_count:
      min: 1                # optional: minimum expected rows
      max: 10000            # optional: maximum expected rows
  - not_null:
      columns: [id, name]   # required: columns that must not contain NULLs
  - freshness:
      column: updated_at    # required: timestamp column to check
      max_age: "7 days"     # required: human-readable max age ("24 hours", "7 days", etc.)
  - unique:
      columns: [id]         # required: columns that must be unique
  - accepted_values:
      column: status        # required: column to check
      values: [active, inactive, pending]  # required: allowed values
  - name: no_negative_totals          # optional on every type; required label for query (#779)
    query: "SELECT * FROM {{ table }} WHERE total < 0"  # arbitrary SQL: returns FAILING rows, 0 = pass
    severity: warn                    # optional on every type: "warn" | "error" (default)
```

For a realtime run, `SyncResult.ai_rows_skipped_unchanged` and the matching
`run_results.json` field count cache hits; those rows still pass through the
destination load with their cached `row.ai` values.

`SyncResult.ai_rows_delivered_without_ai` and the matching
`run_results.json` field count rows accepted by a supported template
destination after a row-level realtime AI failure when
`on_failure: deliver_without_ai` is enabled. `SyncResult.skipped_ai_filter`
and `rows_skipped_ai_filter` count rows rejected by `deliver_if`; those rows
never reach the destination, DLQ, or idempotency ledger. Cache read/write
failures are non-fatal and add a bounded warning to the result, once per
operation per run, while the run continues without cache support.

`sync.backfill` executes sequential `[low, high)` cursor windows and resumes
from the exclusive boundary checkpoint written after each fully consumed,
finalized, DLQ-flushed, destination-acknowledged window. Empty windows advance.
Missing/null/out-of-range source cursors always fail the window; `on_error:
skip` applies only to destination row failures. Slice 3 execution is limited to
`drt run` and MCP `drt_run_sync`. Dry-run/diff, `--limit`, `--cursor-value`,
`drt run --backfill-start/--backfill-end` (MCP `backfill_start`/`backfill_end`) override the range of exactly one selected `sync.backfill` sync: integers for a numeric backfill, ISO-8601 instants for a timestamp one; a start below the checkpoint is a bounded replay that never moves the checkpoint back; mutually exclusive with `--cursor-value`, `--full-refresh` and `--limit`.
`--full-refresh`, build, serve, library default, Airflow/Prefect/Dagster,
test, plan/apply, exact replay, and retry are refused. Same-sync concurrent runs
and downgrading drt against backfill-written state are unsupported. Use `drt
state reset`, never hand-edit state; `--runs` retains the cursor/boundary pair
and `--watermark` clears both. See `docs/guides/windowed-backfill.md`.

`sync.hooks` cannot be combined with `sync.backfill`. Hook SQL is preserved for
strict phase-aware rendering and is not affected by CLI/MCP invocation vars.
`pre_extract` executes once on a fresh source connection before extraction for
the SQL source connectors listed in `docs/guides/sync-hooks.md`; dry-run, plan,
exact replay, and backfill skip it. PostgreSQL `post_load` executes once after
destination finalization and guards, before state promotion. MySQL `post_load`
uses a bounded second-session `KILL QUERY` watchdog for DML and rejects DDL and
transaction-control statements because MySQL may implicitly commit them. If the
kill cannot be issued, the hook outcome is unknown because the statement may
still be running. Rollback applies only to transactional tables such as InnoDB;
drt does not inspect table engines.
`on_run_start` and `on_run_end` execute for normal `drt run` and normal CLI
apply when enabled by the applicable owner-controlled entry point. `drt run`
opts into hooks and realtime AI by design. MCP and
`drt serve` use the same runner only when the server owner starts them with
`--allow-hooks` and/or `--allow-ai-execution`; those are server settings, not
MCP request fields, and both default to off. Airflow, Prefect, and dagster-drt
remain fail-closed. Dry-run never executes hooks. With the server-owner
`--allow-ai-execution` setting, an AI dry-run may call the provider's token-count
endpoint for rendered prompts but never generates model output; without that
setting, `sync.ai` is rejected before source extraction.

`drt apply` has its own operator-controlled `--allow-hooks` flag, defaulting to
off. A hook-bearing change is refused before the plan is claimed unless the
flag is passed. Apply confirmation lists the configured hook phases that will
execute; exact replay lists only destination `post_load`, because source and
project phases have no source to run against. Planning and apply verification
replans never execute hook SQL.

### Write policy (`sync.write_policy`, #1238)

`write_policy: fill_empty` writes a column only when the destination's value is
NULL, an empty string or only spaces; an existing value is never replaced (new rows
are inserted in full). `write_policy_overrides` sets one column the other way. A
non-text column is empty only when NULL; a stored `0` is a value. Supported on
**PostgreSQL and MySQL** (upsert and `update_only`), **DuckDB** (keyed merge,
including `update_only`), **Snowflake** (the upsert
`MERGE` path, including mirror), and **Databricks** (the staging-sourced Delta
`MERGE`, composed with sparse-row presence flags, including mirror), and
**BigQuery** (each typed-temp-table sparse `MERGE`, including mirror), and
**HubSpot** (fail-closed batch read of ≤100 IDs, then filtered PATCH; new records
POSTed in full). Snowflake, Databricks, and BigQuery do not support `update_only`;
HubSpot does. Other destinations fail fast. Snowflake, Databricks, BigQuery, and
DuckDB require destination `mode: merge` for an ordinary upsert
(`sync.mode: mirror` forces it); `mode: insert` is refused rather than silently
ignoring the policy. Databricks and BigQuery semi-structured columns are empty
only when SQL NULL. BigQuery determines text columns from the target schema. If
the target table does not exist (`NotFound`), it uses NULL-only semantics because
there is no schema yet; any other schema lookup failure fails the batch.
Duplicate source keys that match one target row can make Databricks or BigQuery
reject the ambiguous `MERGE`. Destination diff/plan applies `fill_empty`, validates
source override names, counts `kept_values`, and models repeated keys as
first-writer-wins only for PostgreSQL, MySQL, Snowflake, and Databricks. HubSpot
models repeated IDs first-writer-wins in its live read/filter path and reports
exact kept-property counts in `SyncResult.kept_values`. BigQuery and HubSpot are
not queryable destinations, so `drt plan` and `--dry-run --diff` report them as
unsupported and do none of those preview operations (HubSpot API-backed diff is
tracked by #472).
Rejected for `mode: replace`. A name in `write_policy_overrides` that is not a
column of the destination table is an error (nothing written; needs introspection),
and supported plan/diff destinations report it as unavailable when the source does
not produce it. HubSpot instead validates exact, case-sensitive override names
once against its properties API when the token has schema access; 401/403/404,
unusable responses, transport failures, and exhausted 5xx retries skip this
best-effort validation with a warning.

```yaml
sync:
  mode: upsert
  write_policy: fill_empty
  write_policy_overrides:
    lifecycle_stage: overwrite
```

### Column contracts (`columns:` / `contract:`, v1.3, #761/#896)

```yaml
columns:                          # optional; presence declares the model's output
  - {name: email, type: string, description: Primary identifier}
  - {name: lifetime_value, type: number}   # string|number|integer|boolean|timestamp|date|json
contract:
  enforced: true                  # fail the run before anything is loaded
  on_extra_columns: fail          # fail (default) | ignore | drop
  # source: dbt                   # derive columns from an ENFORCED dbt model contract
```

The first extracted batch is checked before the first destination write; a violation is an
ordinary failed run (and a failed `drt plan`). `source: dbt` resolves an unqualified
`ref('model')` through `target/manifest.json` once at load time (`--manifest-path` on
`validate`/`run`/`plan`/`apply`/`docs generate`); a hand-written `columns:` block wins; a model
without an enforced dbt contract, a missing manifest, an ambiguous ref or an unmappable type is a
validation error. Guide: `docs/guides/column-contracts.md`.

### Managed destination tables (`manage_table` / `on_schema_change` / `version_column`, v1.3, #760)

PostgreSQL, MySQL, ClickHouse, SQL Server, and DuckDB destinations (other destinations reject the keys at validation):

```yaml
destination:
  type: postgres
  table: public.users_enriched
  upsert_key: [id]
  manage_table: true              # CREATE TABLE if missing (default false)
  on_schema_change: fail          # fail (default) | ignore | append_new_columns
  # ClickHouse only: optional monotonic version for ReplacingMergeTree
  # version_column: updated_at
```

With `manage_table: false`, the destination table must already exist. With `manage_table: true`,
drt creates a missing table. Checked after the first batch (and per batch) before the write. Created columns take their type from
the declared `columns:` (else `TEXT`); added columns are nullable; drt never drops, renames or
retypes. `drt plan` and `--dry-run` report the DDL without running it; executed DDL is recorded in
run history. Guide: `docs/guides/managed-destination-tables.md`.

PostgreSQL, MySQL, ClickHouse, SQL Server, and DuckDB managed tables support all three schema-change policies.
With `ignore`, new source columns are warned about, omitted from the write, and not type-checked.
SQL Server uses bracket-quoted T-SQL, maps portable types to `BIGINT`, `DECIMAL(38, 18)`, `BIT`,
`DATETIME2(7)`, `DATE`, and `NVARCHAR(MAX)`, and bounds string/JSON/fallback key columns to
`NVARCHAR(450)` for indexability. Existing merge tables must already have an exact PRIMARY KEY or
UNIQUE index on `upsert_key`; drt never changes constraints or drops/retypes columns.

### Catalog metadata (`meta:`, v1.3, #1226)

`meta: {owner, owner_email, maturity: high|medium|low}` has no runtime effect; it feeds the docs
site, the manifest (schema v8; `owner_email` only with `--full-labels`) and dbt exposures (never the
e-mail). Freshness is *declared* via `alerts.on_stale` and checked with `drt status --check`.

### Change guards (`sync.guards`, #1218)

Limits on how much one run may change. They are evaluated against the change set
`drt plan` computes: `drt plan` reports a trip (exit code unchanged) and
`drt apply` refuses to write (`--force-guards` overrides and is recorded in
`run_results.json`). PostgreSQL/MySQL/Snowflake (and Databricks/BigQuery/ClickHouse, which count first because they cannot roll a DELETE back) run mirror DELETEs in a transaction (Snowflake opens an explicit `BEGIN`; it autocommits otherwise), judge
the actual affected-row count and roll back on a trip; guarded swaps count
missing keys under a table lock. A refusal is a failed run (exit 1), commits no
delete/swap, and does not advance the watermark. `drt run --force-guards`
proceeds and records `guards: {tripped: [...], forced: true}`. MCP
`force_guards=true` additionally requires and records `approved_by`; apply force
is bounded to the reviewed trip and refuses a larger late value. Unknown keys
are rejected, so a typo cannot silently disable a guard. Percentage decisions
use exact decimal arithmetic (display remains rounded).

```yaml
sync:
  mode: mirror
  guards:
    max_creates: 10000     # rows to create (incl. append-only inserts)
    max_deletes: 500       # rows to delete (mirror / replace)
    max_delete_pct: 10     # deletes as % of the rows the delete pass looked at
    max_updates_pct: 50    # updates as % of source rows
```

A percentage that cannot be evaluated (a delete strategy that does not report
how many rows it looked at, such as `strategy: diff`) trips the guard instead of
passing; use `max_deletes` there. Destination mirror counts the exact scoped
DELETE and baseline; tracked mirror counts its staged state diff; replace-swap
compares live and shadow row counts and drops a refused shadow. Replace-truncate
is unguarded at run time. `max_creates` and `max_updates_pct` remain plan/apply-only.

### Snapshot-diff incremental and diff mirror (#755/#1110)

`incremental_strategy: diff` is for curated models that have no reliable
watermark column. Postgres, Snowflake, Databricks, and BigQuery sources
materialize the full query result under the profile's `managed_schema` and
classify added, changed, and removed rows with server-side joins on
`destination.upsert_key`. Added/changed rows take the normal upsert path.

```yaml
destination:
  type: bigquery
  project: target-project
  dataset: serving
  table: customers
  mode: merge
  upsert_key: [id]

sync:
  mode: mirror
  incremental_strategy: diff
  diff:
    hash_columns: [email, plan]  # or all (default)
  mirror:
    strategy: diff
```

The source baseline advances only after a successful, non-dry-run,
**unlimited** delivery. `--limit` sends a prefix without promoting the full
snapshot, so skipped rows remain eligible on the next run. Same-sync overlap
is unsupported (best-effort replacement detection exists, but it is not a
lock). This strategy requires source-warehouse create/write/drop privileges;
cursor incremental remains the read-only alternative.

`mirror.strategy: diff` consumes only the exact removed-key set and works on
Postgres, MySQL, Snowflake, ClickHouse, Databricks, and BigQuery destinations.
It requires `incremental_strategy: diff` and rejects `mirror.scope`.

### Dry-run diff: omission semantics (#1138)

`drt run --dry-run --diff` preserves the distinction between a missing field
and an explicit `null`. For an upsert/partial update, an omitted destination
column is left untouched; replace mode reports the column as `<default>`
because the rebuilt row receives the target's declared default; append-only
writes are labelled INSERT. JSON output carries the same action/field
semantics. Mirror previews also report the destination-key scan, including a
completed scan that found no deletions and a scan that was unavailable.

### `query` — custom SQL tests (#779)

Escape hatch for anything the five fixed types can't express. `{{ table }}` renders to the
qualified destination table; the contract is **failing-rows**, not a count — the query returns
the rows that violate the assertion, and zero rows means pass. Runs only on queryable
destinations, same gate as every other type. Same trust model as `model:` SQL: this is project
config the operator writes and reviews, not runtime user input.

### `severity` — `warn` | `error` (default), on every test type (#779)

`severity: warn` runs the test and reports + counts a failure, but never fails `drt test`'s (or
`drt build`'s) exit code — `--output json` lists every warn-severity failure under a top-level
`warnings` array so CI can still see it without treating it as fatal. `severity: error` (the
default, and the only behavior before #779) fails the run exactly as today.

### `drt test --store-failures` (#779)

```bash
drt test --store-failures                        # up to 10 failing rows per failed test
drt test --store-failures --store-failures-limit 50
```

Writes up to N failing rows per failed test to `.drt/test_failures/<sync>/<test>.jsonl` (a
debugging **snapshot of the current run** — each run overwrites the file, and a test that now
passes has its stale sample removed). **`sync.mask` (#427) is applied before anything is
written** — masked columns are masked in the failure file, never the raw value. `row_count` has
no per-row failure concept, so nothing is written for it. Off by default.

---

## `unit_tests` — offline transform-pipeline tests (#780)

A sibling of `tests:` at the top level of a sync file, not nested under it — `tests:` queries the
**destination** after a real sync; `unit_tests:` never touches a destination at all.

```yaml
name: users_to_hubspot
model: ref('users')
destination: { type: hubspot, api_key_env: HUBSPOT_KEY, object_type: contacts }

sync:
  field_mappings: { first: given_name }
  mask: { email: hash }

unit_tests:                                   # optional: offline transform-pipeline tests
  - name: masks_email_and_renames             # required: label, shown in output
    given:                                    # required: fixture rows (>= 1), source column names
      - { id: 1, email: "alice@example.com", first: "Alice", last: "Doe" }
    expect:                                   # required: expected rows (>= 1), destination-facing names
      - { id: 1, given_name: "Alice" }        # subset match — undeclared keys in the real
                                               # output are ignored (see below)
```

```bash
drt test --unit                          # text
drt test --unit --output json            # json
drt test --unit --select users_to_hubspot --fail-fast
```

**What it runs.** `given` rows are pushed through the *real* engine transform chain —
`field_mappings` → `mask` (and any other stage the engine applies before `destination.load()`) —
via a fake source and a capturing destination, so `given` uses **source** column names (the same
names `cursor_field` and `lookups` read) and `expect` uses **destination-facing** names
(post-rename, post-mask). No network call, no credential, no destination connection.

**`expect` is a subset match per row**, not exact-record equality — only the keys a test declares
are checked, so a sync's source columns growing later doesn't break every existing unit test. Row
**count** is still checked exactly: a transform that drops or duplicates a row is exactly what a
unit test exists to catch.

**Not supported yet:** a sync whose destination has `lookups:` configured — lookups resolve
against the real destination, and there is no fake for that. `drt test --unit` reports it as a
failed test (not a crash) naming the reason. Mutually exclusive with `--dry-run` and
`--store-failures`, which are destination-connected concepts unit tests don't have.

Prior art: dbt unit tests (`given` / `expect` YAML, no live data); Census / Hightouch mapper
previews with sample records.

---

## Source-side retry (#766)

The `sync.retry` / `destination.retry` knobs above apply to the **load** side. Since #766 the
**extract** side retries too: a transient warehouse hiccup while opening the connection or
running the query no longer fails the whole sync. This needs no configuration — it is always on,
using the `RetryConfig` defaults (3 attempts, 1.0s initial backoff, ×2 multiplier, 60s cap).

### Scope boundary — read this before relying on it

**Retries cover establishing the connection, executing the query, and fetching the result set.
A failure after the first row has been yielded is *not* retried, and propagates.**

Every source's `extract()` is a generator. Before the first row is emitted, nothing has left the
source, so re-running the query is safe and produces the same result set. Once rows have been
yielded, the engine has already handed them to the destination — and **loaded rows cannot be
un-sent**. Re-running the query would re-emit them (duplicates); skipping them would require a
stable ordering and offset the query does not promise. That is a checkpointing problem, not a
retry problem, and it is deliberately out of scope here.

So: "drt retries the source" does **not** mean every extract failure is covered. A connection
dropped 40,000 rows into a 100,000-row read still fails the sync.

### What counts as transient

Each source classifies its own driver's exceptions — a predicate, not a list of exception types,
because transient-ness often depends on an attribute rather than the class (Snowflake's `390114`
and a permanent error can be the very same class).

| Source | Retried | Not retried |
|---|---|---|
| `postgres` | psycopg2 `OperationalError` (connection refused, server closed the connection, failover/restart), `InterfaceError` | `ProgrammingError`, `DataError`, `IntegrityError`, **auth failures** |
| `redshift` | Same psycopg2 classification (cluster failover, a paused serverless workgroup resuming, WLM dropping an idle session) | Same as Postgres, incl. **auth failures** |
| `mysql` | pymysql `InterfaceError`; `OperationalError` **only** with client errnos 2002 / 2003 / 2006 / 2013 / 2055 (connection lost, server gone away) | Everything else, incl. errno 1045 access denied and 1049 unknown database |
| `snowflake` | `OperationalError` (network / service availability, incl. `RevocationCheckError`); `DatabaseError` with errno **390114** (`Authentication token has expired`) | `ProgrammingError` (SQL compilation, missing table, insufficient privileges) |
| `databricks` | `databricks.sql.exc.OperationalError`; `RequestError` — the **SQL warehouse cold start**, where a stopped warehouse takes minutes to resume and the first requests fail while it does | `ProgrammingError`, `DatabaseError`, `NotSupportedError` |
| `sqlserver` | pymssql `OperationalError` (connection refused, server restarting, Azure SQL failover), `InterfaceError` | `ProgrammingError`, `DataError`, `IntegrityError`, `NotSupportedError` |
| `clickhouse` | clickhouse-connect `OperationalError` (unexpected disconnect), `InterfaceError`; plus raw `httpx.TransportError` / retryable statuses via the HTTP interface | `ProgrammingError` (incl. `StreamClosedError`), `DataError`, `IntegrityError` |
| `rest_api` | `retryable_status_codes` (429/500/502/503/504) and transport errors, per page request; `Retry-After` honoured (#769) | 4xx — it won't succeed on repeat, and retrying burns API quota |

Snowflake's `390114` and the Databricks cold start are not hypothetical: both were observed
during the [#654](https://github.com/drt-hub/drt/issues/654) real-warehouse smoke programme.

**Authentication failures are never retried** on Postgres / Redshift / MySQL, even though those
drivers file them under an otherwise-retryable class (psycopg2 puts `InvalidPassword` under
`OperationalError`; pymysql puts errno 1045 there). Three rapid attempts with a bad credential
can trip an account-lockout policy — turning a config typo into an outage.

### Sources deliberately excluded

- **DuckDB / SQLite** — local files. "Transient" isn't a meaningful category; retrying a locked
  file just delays the error.
- **BigQuery** — `google-cloud-bigquery` already retries internally. A second layer would
  multiply the backoff and make the effective timeout far longer than either layer intends.
- **Delta Lake / Iceberg** — covered by [#679](https://github.com/drt-hub/drt/issues/679).

### No config knob (yet)

`extract()` receives a `ProfileConfig`, not `SyncOptions`, so `sync.retry` is not reachable from
inside a source. The defaults ship the resilience; a per-profile `retry:` field is a deliberate
follow-up rather than part of #766.

---

## Streaming extraction (#765)

SQL sources read through a **server-side cursor** in `fetch_size` batches rather than materialising
the result set with `fetchall()`. Peak memory tracks the batch, not the table.

```yaml
# ~/.drt/profiles.yml
pg:
  type: postgres
  # ...
  fetch_size: 10000     # rows per server round trip (default: 10000)
```

| Source | Mechanism | `fetch_size` |
|---|---|---|
| Postgres | named cursor, `itersize` | yes |
| Redshift | named cursor, `itersize` | yes |

Peak memory tracks the batch rather than the result set — an order of magnitude lower on a 300k-row
extract. Measured figures for every source: [Extraction memory](../research/extraction-memory.md).

**Sizing.** Memory scales with `fetch_size x row width`, not row count — lower it for very wide
rows, not for big tables. There is deliberately no value that restores the old behaviour: buffering
the whole result set client-side is what this removes.

### Lifecycle — the part that matters when adding a source

A server-side cursor is only valid while its connection is open, which breaks the #766 pattern of
closing the connection inside the retried unit. The shape every streaming source follows:

```python
def _connect_and_execute():  # retried: connect + execute only
    conn = self._connect(config)
    try:
        cur = conn.cursor(name="drt_extract")  # named => server-side
        cur.itersize = config.fetch_size
        cur.execute(query)
        return conn, cur
    except BaseException:
        conn.close()  # a failed attempt cleans up after itself
        raise


conn, cur = with_retry(_connect_and_execute, RetryConfig(), retry_on=self._is_transient)
try:
    columns = []
    for row in cur:
        if not columns:  # description is None until the first batch
            columns = [d[0] for d in cur.description]
        yield dict(zip(columns, row))
finally:
    conn.close()  # also runs on GeneratorExit
```

Three traps, each of which is invisible to a mocked test and only shows up against a real server:

1. **`cur.description` is `None` until the first batch arrives.** `DECLARE` does not touch the
   server, so there is no column metadata after `execute()` — unlike a plain cursor. Reading it up
   front raises `TypeError: 'NoneType' object is not iterable`.
2. **An abandoned generator leaks.** `--limit` / `--fail-fast` stop consuming mid-stream; without
   the `finally`, the server-side cursor stays open (confirmed in `pg_cursors`). `GeneratorExit`
   is what makes the `finally` fire.
3. **Session-scoped setup needs a plain cursor.** `DECLARE <name> CURSOR FOR SET ...` is a syntax
   error, so Redshift's `SET search_path` runs on a separate plain cursor — still effective,
   because it is session state.

⚠️ **The connection is held for the whole load**, not just the extract. A sync is therefore more
exposed to idle-session reapers and failovers mid-load, and per #766 those failures are *not*
retried once a row has been yielded.

---

## State reset (#776)

drt keeps three kinds of durable state. Each is cleared separately — there is
no "reset everything" switch.

| what | where | cleared by |
|---|---|---|
| watermark | `.drt/watermarks.json`, or GCS / BigQuery | `--full-refresh`, or `state reset --watermark` |
| run state | `.drt/state.json` (status, rows, fallback cursor) | `state reset --runs` |
| tracked-mirror keys | `_drt_synced_keys`, **in the destination** | `state reset --tracked-mirror` |

```bash
drt run --select users --full-refresh      # re-read everything, then persist a fresh watermark
drt state show [sync]                      # stored watermark + last run
drt state reset users --watermark --runs   # combine levels explicitly
drt state reset users --tracked-mirror     # see the warning below
```

MCP: `drt_state_show`, `drt_state_reset`, and `full_refresh` on `drt_run_sync`.

**`--full-refresh` is watermark-only.** It does not touch tracked-mirror
state. dbt's flag is the mental model users arrive with — "re-read
everything" — and folding a destination-side re-baseline into it would make a
routine backfill quietly change deletion semantics.

⚠️ **`--tracked-mirror` re-baselines the destination.** Afterwards the next
mirror pass treats whatever is currently in the target as drt's own, so rows
written by the application (or another pipeline) become deletion candidates.
That is the exact scenario tracked mirror (#686) exists to prevent, which is
why it must be named explicitly and is never implied by another flag.

**Both watermark sources are cleared together.** `engine/sync.py` resolves a
cursor from `watermark_storage` first and from `StateManager.last_cursor_value`
only when no storage is configured — an `elif`, so exactly one applies per
project. Clearing one alone would make a reset silently ineffective in the
other configuration, and "no watermark backend" is the default.

**Guards.** `drt state reset` with no level exits 2 rather than assuming all
of them. In a non-interactive context it refuses without `--yes`, with an
error that names the flag (previously such commands aborted with a bare
`Aborted.`; `drt profile remove` now shares the same helper).

Out of scope, deliberately: destination **data** deletion (never), DLQ purge
(`drt retry --clear`), history pruning (retention config).

## Alerts (`alerts:` on a sync)

```yaml
alerts:
  on_failure:                      # hard failure (#414) — fires when the sync errors out
    - { type: slack, webhook_url_env: SLACK_WEBHOOK_URL }
    - { type: webhook, url_env: PAGERDUTY_URL }   # webhook covers PagerDuty etc.
  on_stale:                        # sync-level freshness (#1224) — evaluated by `drt status --check`
    max_age: 6h                    # age of the last successful run (30m, 6h, 2d, 1w)
    never_run: warn                # warn | error — no run on record at all
    channels: []                   # used by `drt status --check --notify`
  on_degraded:                     # partial degradation (#784) — thresholds on post-sync metrics
    channels:                      # same channel types as on_failure; empty => JSON-only (CI)
      - { type: slack, webhook_url_env: SLACK_WEBHOOK_URL }
    conditions:                    # mapping metric -> threshold; exactly one of gt/lt/gte/lte/eq
      row_errors_pct: { gt: 1 }    # failed / rows_extracted, as % (0 when nothing extracted)
      duration_seconds: { gt: 300 }# whole-sync wall time SLA (skipped if unmeasured)
      rows_extracted: { eq: 0 }    # empty-source guard ("succeeds" with no rows)
      dlq_depth: { gt: 500 }       # DLQ backlog for this sync, cumulative across runs
```

- **`row_errors_pct` is `failed / rows_extracted`** — `skipped` is deliberately excluded (a skipped
  row is a normal outcome via `match_policy` / `--limit` / `lookups.check_only`); a "too many skipped"
  signal would be a separate future condition. When `rows_extracted == 0` the rate is `0%`, so an
  empty source is caught only by the `rows_extracted` condition, never a false `100%`.
- Multiple tripped conditions **coalesce into one alert per sync per run**. `--output json` adds
  `conditions_tripped: [{metric, operator, threshold, actual}, …]` so CI can react without parsing Slack.
- Evaluated post-sync at the CLI seam, so `drt build` inherits it. `on_failure` is unchanged.

---

## Destination Configs

### `type: duckdb` (local destination)

```yaml
destination:
  type: duckdb
  database: ./data/warehouse.duckdb  # local file path; in-memory is unsupported
  table: main.users                  # local table or schema.table; no catalog support
  mode: merge                        # insert (default) | merge
  upsert_key: [id]                   # required for merge; PRIMARY KEY or UNIQUE
  manage_table: true                 # optional managed CREATE/ALTER
  on_schema_change: append_new_columns # fail | ignore | append_new_columns
sync:
  match_policy: update_only           # upsert (default) | update_only | create_only
  write_policy: fill_empty             # overwrite (default) | fill_empty
```

Relative paths resolve against the project directory. Empty and `:memory:`
databases are rejected because each load opens a fresh connection. `md:`,
`motherduck:` and `scheme://` URIs are rejected; MotherDuck support lands only
after the live verification planned in ADR 0026 PR 7. `sync.mode: replace` is supported
with `replace_strategy: truncate`: DuckDB stages every batch in a temporary session table,
then performs one target `DELETE` + `INSERT` transaction only after the source stream
completes. The target object is never dropped or renamed. Destination-strategy `mirror`
is supported with a keyed merge target; tracked/diff mirror, scope, and backfill in mirror
mode are rejected. Keyed `merge` supports `match_policy: update_only` / `create_only`,
`write_policy: fill_empty`, and windowed backfill; `insert`, replace, and mirror
combinations with those policies are rejected at config validation. Managed CREATE/ALTER is previewed by plan and
dry-run, and is applied only for `fail`, `ignore`, or `append_new_columns`.

### `type: rest_api`

```yaml
destination:
  type: rest_api
  url: "https://hooks.example.com/webhook"   # required
  method: POST                               # "GET"|"POST"|"PUT"|"PATCH"|"DELETE", default: POST
  headers:                                   # optional dict
    Content-Type: "application/json"
    X-Custom-Header: "value"
  body_template: |                           # optional Jinja2 template → request body
    {
      "user_id": "{{ row.id }}",
      "email": "{{ row.email }}"
    }
  auth:                                      # optional — see Auth Configs
    type: bearer
    token_env: MY_API_TOKEN
  retry_creates: false                       # default; true restores duplicate-risk blind POST replay
  native_idempotency_key: "{{ sync_name }}:{{ row.id }}" # optional (#897), record mode
  native_idempotency_header: Idempotency-Key # default; change for APIs using another header
```

`body_mode` (#770) — send N records per request instead of one-request-per-row, for bulk endpoints:

```yaml
destination:
  type: rest_api
  url: "https://api.example.com/bulk"
  body_mode: batch                           # default: record (one row per request)
  max_records_per_request: 100               # optional — splits the engine's sync.batch_size chunk further
  batch_template: |                          # required when body_mode: batch — rows=<post-mapping records>
    {"records": {{ rows | tojson_safe }}}
  error_path: "results"                      # optional dotted path to an index-aligned response list;
                                              # null = success, non-null = that row's error (skip/fail per on_error)
  native_idempotency_key: "{{ sync_name }}:{{ request_id }}" # batch mode: row is unavailable; request_id is stable across retries of one HTTP chunk
```
Rate limiting is charged once per outer request in batch mode (a request now buys N records of throughput);
`on_error: fail` stops after the first sub-chunk containing any failure. See `docs/connectors/rest-api.md`.

`native_idempotency_key` is rendered once before drt's retry loop and sent in
`native_idempotency_header`. It protects against an ambiguous HTTP response
only when the receiving API actually deduplicates that header and the rendered
record-mode value is non-empty. Batch POST remains blind: its generated
`request_id` is local to one chunk/run and proves no receiver behavior. Unkeyed
record POST and every batch POST stop after an ambiguous transport failure or
retryable 5xx with a delivery-unknown RowError. HTTP 429 and proven pre-send
connection failures remain retryable. `retry_creates: true` restores blind POST
replay with a warning. Several other
fire-and-forget destination configs accept the field only so `drt validate`
can warn that their APIs offer no mechanism to wire it to; do not treat a
warning-only field as retry protection.

### `type: slack`

```yaml
destination:
  type: slack
  webhook_url: "https://hooks.slack.com/..."   # provide webhook_url OR webhook_url_env
  webhook_url_env: SLACK_WEBHOOK_URL           # env var name
  message_template: "New user: {{ row.name }} ({{ row.email }})"  # Jinja2, default: "{{ row }}"
  block_kit: false                             # true = message_template is Block Kit JSON
  retry_creates: false                         # default; true can duplicate messages
```

Block Kit example:
```yaml
  block_kit: true
  message_template: |
    {
      "blocks": [
        {
          "type": "section",
          "text": {"type": "mrkdwn", "text": "*New user:* {{ row.name }}"}
        }
      ]
    }
```

Slack Incoming Webhook POST is blind: no documented replay key or returned
message timestamp. Ambiguous failures become delivery-unknown RowErrors after
one POST; inspect Slack before replay. 429 and proven pre-send connection errors
still retry. `retry_creates: true` restores the legacy replay with a warning.

### `type: discord`

```yaml
destination:
  type: discord
  webhook_url: "https://discord.com/api/webhooks/..."  # provide webhook_url OR webhook_url_env
  webhook_url_env: DISCORD_WEBHOOK_URL                 # env var name
  message_template: "New user: {{ row.name }} ({{ row.email }})"  # Jinja2, default: "{{ row }}"
  embeds: false                                        # true = message_template is embeds JSON
  retry_creates: false                                 # default; true can duplicate messages
```

Embeds example:
```yaml
  embeds: true
  message_template: |
    {
      "embeds": [
        {
          "title": "{{ row.title }}",
          "description": "{{ row.description }}",
          "color": 3447003
        }
      ]
    }
```

Discord Execute Webhook POST is blind: the documented parameters expose no
idempotency key (`wait` confirms; it does not deduplicate). Ambiguous failures
become delivery-unknown RowErrors after one POST; inspect Discord before replay.
429 and proven pre-send connection errors still retry. `retry_creates: true`
restores the legacy replay with a warning.

### `type: github_actions`

```yaml
destination:
  type: github_actions
  owner: myorg                    # required: GitHub org or user
  repo: myapp                     # required: repository name
  workflow_id: deploy.yml         # required: workflow filename or numeric ID
  ref: main                       # default: "main" — branch/tag to run on
  inputs_template: |              # optional Jinja2 template → JSON object for workflow inputs
    {
      "environment": "{{ row.env }}",
      "version": "{{ row.version }}"
    }
  auth:
    type: bearer
    token_env: GITHUB_TOKEN       # needs actions:write permission
  retry_creates: false            # default; true can start a second workflow run
```

`workflow_dispatch` carries no idempotency key, so it is a blind create: an
ambiguous failure becomes a delivery-unknown RowError after one request (429 and
proven pre-send connection errors still retry). `retry_creates: true` restores
the legacy replay with a warning.

### `type: hubspot`

```yaml
destination:
  type: hubspot
  object_type: contacts           # contacts | companies | deals | custom object name/ID
  id_property: email              # default: "email" — upsert deduplication key
  properties_template: |          # optional Jinja2 template → JSON object of HubSpot properties
    {
      "email": "{{ row.email }}",
      "firstname": "{{ row.first_name }}",
      "lastname": "{{ row.last_name }}",
      "company": "{{ row.company }}"
    }
  auth:
    type: bearer
    token_env: HUBSPOT_TOKEN      # Private App token with CRM write scope
  retry_creates: false            # default; true allows duplicate-risk blind replay
```

HubSpot supports `sync.write_policy: fill_empty` for `mode: full`, `upsert`, and
`incremental`, including `write_policy_overrides` and every `match_policy`. It
performs one rate-limited, retried batch read per ≤100 rendered records. A 207 is
accepted only when absent results have `OBJECT_NOT_FOUND` errors whose non-empty
ID lists contain only requested inputs; one error may group multiple IDs. Any
other error, status absent or not exactly `COMPLETE`, or missing/malformed
`results` fails the group closed. Batch read and PATCH-by-`idProperty` require a
unique-valued property or `hs_object_id`; a non-unique property such as
`dealname` produces row errors and no writes. Existing non-empty fill-only
properties are omitted from PATCH, while
new records are POSTed in full; a POST-409 create race is a row error that asks
the operator to re-run, never an unfiltered PATCH.

Every HubSpot update (PATCH) is addressed by `id_property` and leaves it out of
the body, because HubSpot rejects read-only properties in an update. The
read-only `hs_object_id` therefore works as `id_property` for existing companies
and deals with `match_policy: update_only` (with or without `fill_empty`).
Creates still POST every rendered property, `id_property` included. An update
with nothing beyond `id_property` is never sent as an empty PATCH: `update_only`
skips the row without a request, and an `upsert` POST answered with 409
completes the write.

Property names are lowercase and case-sensitive. Override names are checked once
per object type and resolved token through the properties API when accessible,
and validation is skipped with a warning otherwise. Duplicate IDs within one
load are first-writer-wins; across engine batches they rely on the next read
seeing the previous write, so a small stale window is possible. Rate limiting
counts logical operations, not internal
retries or the default-policy POST-409-to-PATCH fallback. A row with nothing to
write beyond `id_property` is skipped without incrementing `skipped_no_match`;
the aggregated `SyncResult.kept_values` counts kept properties and `drt run`
prints them. This leg is mock-verified only, not verified against a live HubSpot
account. HubSpot has no `drt plan` / `--dry-run --diff` support today (#472).

After a lost create response or retryable 5xx, drt searches the same standard or
custom object type with an exact `EQ` filter on the rendered `id_property`. One
result is accepted and receives an ID-addressed update for `upsert`; multiple IDs
are refused, and no result fails delivery-unknown because HubSpot documents search
index lag after creates. A missing/empty `id_property` is a blind create and also
fails closed. HTTP 429 and proven pre-send connection failures remain retryable,
as do searches, batch reads, and addressed updates. `retry_creates: true` permits
a blind replay after a miss and emits a duplicate-object-risk warning. See the
[HubSpot connector docs](../connectors/hubspot.md) for recovery steps and the
mock-only verification boundary.

### `type: intercom`

```yaml
destination:
  type: intercom
  properties_template: |
    {
      "role": "user",
      "external_id": "{{ row.customer_id }}",
      "email": "{{ row.email }}",
      "name": "{{ row.name }}"
    }
  auth:
    type: bearer
    token_env: INTERCOM_TOKEN
  retry_creates: false                  # default; true allows duplicate-risk blind replay
  retry:                                # optional: overrides sync.retry as a whole
    max_attempts: 3
    initial_backoff: 1.0
  rate_limit:                           # optional: overrides sync.rate_limit as a whole
    requests_per_second: 10
sync:
  mode: upsert
  match_policy: upsert                  # upsert | update_only | create_only
```

`upsert` creates a contact and follows Intercom's duplicate `409` ID with an
addressed update; `create_only` treats a duplicate conflict as a policy skip;
`update_only` uses a rendered Intercom `id` directly or searches with exact `=`
filters on rendered `external_id` and/or `email`. Multiple search matches fail
closed. After a lost create response or retryable 5xx, drt performs the same exact
search: one contact is accepted (and updated for `upsert`), multiple IDs are a
RowError, and no match fails delivery-unknown because Intercom says a new contact
can take minutes to appear in search. HTTP 429 and proven pre-send connection
failures remain retryable. `retry_creates: true` permits a blind replay after a
miss and warns about duplicate-contact risk. See the
[Intercom connector docs](../connectors/intercom.md).

### `type: zendesk`

```yaml
destination:
  type: zendesk
  subdomain_env: ZENDESK_SUBDOMAIN       # e.g. "acme" for acme.zendesk.com
  email_env: ZENDESK_EMAIL               # Zendesk user email
  api_token_env: ZENDESK_API_TOKEN       # Zendesk API token
  object: user                           # "user" (default) | "organization"
  id_field: zendesk_user_id              # optional: source field copied to Zendesk id
  custom_fields_template: |              # optional: JSON object for custom fields
    {
      "health_score": "{{ row.health_score }}",
      "plan": "{{ row.plan }}"
    }
  retry_creates: false                   # default; true restores blind replay (duplicate risk)
```

Replay safety is endpoint-specific. A **user** request is replay-safe only when every row
carries a non-blank string `email` or `external_id` (a user `id`, including one copied by
`id_field`, is not a create-or-update-many match key). An **organization** is replay-safe
only with a valid positive numeric `id` or a non-blank string `external_id` (`email` and
`name` do not count). Any other row is a blind create: an ambiguous failure becomes a
delivery-unknown RowError after one request; `retry_creates: true` restores the replay.

> Users are upserted through `users/create_or_update_many` in 100-record batches. Organizations use `organizations/create_or_update` per row. Custom fields are sent as `user_fields` or `organization_fields`.

### `type: jira`

```yaml
destination:
  type: jira
  base_url_env: JIRA_BASE_URL           # env var → e.g. https://myorg.atlassian.net
  email_env: JIRA_EMAIL                 # env var → Jira account email
  token_env: JIRA_API_TOKEN             # env var → Jira API token
  project_key: "PROJ"                   # Jira project key (supports Jinja2)
  issue_type: "Task"                    # default: "Task" (supports Jinja2)
  summary_template: "Alert: {{ row.title }}"         # required: Jinja2 template
  description_template: "Details: {{ row.body }}"    # required: Jinja2 template
  issue_id_field: issue_id              # default: "issue_id" — if present in row, updates the issue; otherwise creates
  retry_creates: false                  # default; true can create a duplicate issue
```

Issue creation is blind (no documented idempotency key): ambiguous failures become
delivery-unknown RowErrors after one POST. Updates address one issue id and keep
normal retries. `retry_creates: true` restores blind create replay with a warning.

> **Create vs Update:** If the row contains the `issue_id_field` column (default: `issue_id`), the destination updates that Jira issue (PUT). Otherwise, it creates a new issue (POST). Description is rendered as Atlassian Document Format (ADF) for Jira REST API v3.

### `type: google_sheets`

```yaml
destination:
  type: google_sheets
  spreadsheet_id: "1BxiMVs0XRA5nFMd..."   # required: Google Sheets ID from URL
  sheet: "Sheet1"                           # default: "Sheet1"
  mode: overwrite                           # "overwrite" (default) | "append"
  credentials_path: /path/to/sa-key.json   # service account JSON keyfile
  credentials_env: GOOGLE_SA_KEY_PATH      # or: env var pointing to keyfile
```

> `overwrite` clears the sheet then writes header + data rows. `append` adds data rows only.

Google Sheets columns are positional. The first batch fixes the column set as
the first-seen union of all keys in that batch; missing values become empty
cells. A later batch that introduces a new column fails with `column mismatch`
instead of silently dropping it. Increase `sync.batch_size` when sparse fields
may first appear late.

### `type: postgres` (destination)

```yaml
# Option A: connection string via env var
destination:
  type: postgres
  connection_string_env: DATABASE_URL  # env var with postgres://user:pass@host:5432/dbname
  table: public.analytics_scores       # required: target table
  upsert_key: [id]                     # required: columns for ON CONFLICT

# Option B: individual parameters
destination:
  type: postgres
  host_env: TARGET_PG_HOST           # env var for host (or use host:)
  port: 5432                         # default: 5432
  dbname_env: TARGET_PG_DBNAME       # env var for database name
  user_env: TARGET_PG_USER           # env var for user
  password_env: TARGET_PG_PASSWORD   # env var for password
  table: public.analytics_scores     # required: target table
  upsert_key: [id]                   # required: columns for ON CONFLICT
  ssl:                               # optional: SSL/TLS connection
    enabled: true
    ca_env: PG_SSL_CA                # env var for CA cert path
    cert_env: PG_SSL_CERT            # env var for client cert path
    key_env: PG_SSL_KEY              # env var for client key path
```

> Uses `INSERT ... ON CONFLICT (upsert_key) DO UPDATE SET ...` for idempotent writes.
> `connection_string_env` takes precedence over individual parameters when both are set.

### `type: mysql`

```yaml
# Option A: connection string via env var
destination:
  type: mysql
  connection_string_env: MYSQL_URL     # env var with mysql://user:pass@host:3306/dbname
  table: analytics.scores              # required: target table
  upsert_key: [id]                     # required: columns for ON DUPLICATE KEY

# Option B: individual parameters
destination:
  type: mysql
  host_env: TARGET_MYSQL_HOST        # env var for host
  port: 3306                         # default: 3306
  database_env: TARGET_MYSQL_DB      # env var for database
  user_env: TARGET_MYSQL_USER        # env var for user
  password_env: TARGET_MYSQL_PASS    # env var for password
  table: analytics.scores            # required: target table
  upsert_key: [id]                   # required: columns for ON DUPLICATE KEY
  ssl:                               # optional: SSL/TLS connection
    enabled: true
    ca_env: MYSQL_SSL_CA             # env var for CA cert path
    cert_env: MYSQL_SSL_CERT         # env var for client cert path
    key_env: MYSQL_SSL_KEY           # env var for client key path
```

> Uses `INSERT ... ON DUPLICATE KEY UPDATE ...` for idempotent writes.
> `connection_string_env` takes precedence over individual parameters when both are set.

### `type: sqlserver` (destination)

```yaml
destination:
  type: sqlserver
  host_env: TARGET_SQLSERVER_HOST       # or host:
  port: 1433                            # default: 1433
  database_env: TARGET_SQLSERVER_DB     # or database:
  user_env: TARGET_SQLSERVER_USER       # or user:
  password_env: TARGET_SQLSERVER_PASS   # or password:
  schema: dbo                            # default for unqualified table names
  table: activation.users                # one- or two-part name
  mode: merge                            # insert | merge
  upsert_key: [user_id]                  # required for merge
```

> Uses transaction-scoped `UPDATE`-then-`INSERT` with `UPDLOCK, HOLDLOCK`; it
> never uses SQL Server `MERGE`. `sync.mode: replace` supports
> `replace_strategy: truncate` and plain-table `replace_strategy: swap`. SQL Server
> preflights truncate safety and refuses swap when a `SELECT INTO` shadow would
> lose metadata. Mirror,
> tracked/diff mirror strategies, hooks, and windowed backfill are unsupported.

### `type: clickhouse` (destination)

```yaml
destination:
  type: clickhouse
  host: localhost                      # or host_env
  port: 8123                           # default: 8123 (HTTP)
  database: default                    # required
  user: default                        # or user_env
  password_env: CH_PASSWORD            # env var for password
  table: analytics.scores             # required: target table
  upsert_key: [id]                     # optional: deduplication via ReplacingMergeTree
  secure: false                        # true = HTTPS
  connection_string_env: CH_CONN       # alternative: full connection string
```

### `type: bigquery` (destination)

```yaml
destination:
  type: bigquery
  project: my-gcp-project
  dataset: serving
  table: customer_scores
  location: US                         # optional
  method: application_default          # default; or keyfile
  # keyfile: /path/to/service-account.json # only with method: keyfile
  mode: merge                          # insert (default) | merge
  upsert_key: [id]                     # required for merge and sync.mode: mirror

sync:
  mode: mirror                         # also supports replace
  # replace_strategy: swap             # replace only: truncate (default) | swap
  # mirror: {strategy: diff}           # requires incremental_strategy: diff
```

BigQuery `sync.mode: replace` uses load jobs; `replace_strategy: swap` builds a
per-run shadow and atomically copies it over the target. Mirror forces MERGE,
supports composite keys and `mirror.scope`, and stages observed keys for one
end-of-sync anti-join delete. `mirror.strategy: tracked` is unsupported;
`strategy: diff` stages only source-snapshot removals. The target table must
already exist.

### `lookups` (DB destinations: postgres, mysql, clickhouse)

Resolve foreign key values by querying the destination DB during sync.
Available on all database destination types.

```yaml
destination:
  type: mysql                          # or postgres, clickhouse
  # ... connection fields ...
  table: child_table
  upsert_key: [parent_id, code]
  lookups:                             # optional: FK resolution via destination DB
    parent_id:                         # column to populate in the destination
      table: parent_table              # destination DB table to query
      match:                           # { destination_column: source_column }
        user_id: user_id
      select: id                       # column to fetch from the lookup table
      on_miss: skip                    # "skip" (default) | "fail" | "null"
```

- **`table`** (required): destination DB table to look up
- **`match`** (required): mapping of `{ destination_column: source_column }` — supports composite keys
- **`select`** (required): column to fetch from the lookup table
- **`on_miss`** (optional, default `"skip"`):
  - `skip` — skip the row and log a warning
  - `fail` — treat as an error (respects `sync.on_error`)
  - `null` — set the target column to NULL
- **`drop_match_columns`** (optional, default `true`): remove match source columns from the INSERT after FK resolution. Set to `false` if the match columns also exist in the destination table.

Multiple lookups can be defined per sync. Each executes one SELECT query before the batch loop.

### `type: teams`

```yaml
destination:
  type: teams
  webhook_url_env: TEAMS_WEBHOOK_URL   # env var for Incoming Webhook URL
  message_template: "New alert: {{ row.message }}"  # Jinja2 plain text
  adaptive_card: false                 # true = message_template is Adaptive Card JSON
  retry_creates: false                 # default; true can duplicate messages/workflow triggers
```

Teams Incoming Webhook / Workflows POST is blind: Microsoft documents no client
dedup key. Ambiguous failures become delivery-unknown RowErrors after one POST;
inspect Teams and the workflow run history before replay. 429 and proven
pre-send connection errors still retry. `retry_creates: true` restores the
legacy replay with a warning.

### `type: parquet`

```yaml
destination:
  type: parquet
  path: output/data.parquet            # required: output file path
  compression: snappy                  # "snappy" (default) | "gzip" | "zstd" | "none"
  partition_by: [region, date]         # optional: partition columns
```

> Requires: `pip install drt-core[parquet]`

### `type: file`

```yaml
destination:
  type: file
  path: output/data.csv               # required: output file path
  format: csv                          # "csv" | "json" | "jsonl"
```

> No extra dependencies — uses stdlib csv and json.

### `type: linear`

```yaml
destination:
  type: linear
  token_env: LINEAR_API_KEY            # env var for Linear API key
  team_id: "TEAM-ID"                   # required: Linear team ID
  title_template: "{{ row.title }}"    # Jinja2 template for issue title
  description_template: "{{ row.body }}"  # Jinja2 template for description
  retry_creates: false                 # default; true can create a duplicate issue
```

`issueCreate` is treated as blind (no verified replay key): ambiguous failures become
delivery-unknown RowErrors after one request; 429 and proven pre-send connection
errors still retry. `retry_creates: true` restores the legacy replay with a warning.

### `type: sendgrid`

```yaml
destination:
  type: sendgrid
  api_key_env: SENDGRID_API_KEY        # env var for SendGrid API key
  from_email: alerts@example.com       # required: sender email
  to_field: email                      # row field for recipient email
  subject_template: "Alert: {{ row.title }}"  # Jinja2 template
  body_template: "{{ row.message }}"   # Jinja2 template for email body
  retry_creates: false                 # default; true can send duplicate email
```

SendGrid Mail Send is blind. `batch_id` controls scheduled-send grouping and
`custom_args` are event metadata; neither is documented as a replay-dedup key.
Ambiguous failures become delivery-unknown RowErrors after one POST; inspect
SendGrid activity before replay. 429 and proven pre-send connection errors still
retry. `retry_creates: true` restores the legacy replay with a warning.

### `type: twilio`

```yaml
destination:
  type: twilio
  account_sid_env: TWILIO_ACCOUNT_SID
  auth_token_env: TWILIO_AUTH_TOKEN
  from_number: "+15551234567"
  to_template: "{{ row.phone }}"
  message_template: "Your order {{ row.order_id }} shipped."
  retry_creates: false                 # default; true can send/bill duplicate SMS
```

Twilio's classic Messages create endpoint is blind: its request contract has no
documented client replay key. `I-Twilio-Idempotency-Token` applies to Twilio's
outbound webhook retries, not this API request. Ambiguous failures become
delivery-unknown RowErrors after one POST; inspect Twilio message logs before
replay. 429 and proven pre-send connection errors still retry.
`retry_creates: true` restores the legacy replay with a warning.

### `type: staged_upload`

For APIs that require file upload → job trigger → poll for completion
(e.g. Amazon Marketing Cloud, Salesforce Bulk API 2.0).

```yaml
destination:
  type: staged_upload
  format: csv                          # "csv" | "json" | "jsonl"
  rate_limit_key: vendor-account-a     # optional stable, non-secret quota identity; public YAML alias for internal rate_limit_key_override
  stage:
    url: "https://upload.example.com/files"
    method: POST
    auth:
      type: bearer
      token_env: API_TOKEN
    response_extract:
      upload_id: "uploadId"            # extract from response JSON
  trigger:
    url: "https://api.example.com/jobs"
    method: POST
    body_template: '{"uploadId": "{{ upload_id }}"}'
    auth:
      type: bearer
      token_env: API_TOKEN
    response_extract:
      job_id: "jobId"
  poll:                                # optional — omit for fire-and-forget
    url: "https://api.example.com/jobs/{{ job_id }}"
    method: GET
    auth:
      type: bearer
      token_env: API_TOKEN
    status_field: "status"
    success_values: ["SUCCEEDED"]
    failure_values: ["FAILED"]
    interval_seconds: 30               # default: 30
    timeout_seconds: 3600              # default: 3600
```

When `rate_limit_key` is unset, staged upload derives its limiter identity
from the rendered poll hostname (or trigger hostname without polling). Set it
when one vendor quota spans regional hosts or independent accounts share a
host. Configs with the same explicit key share one limiter bucket.

---

### `type: pipedrive`

No extra package is needed.

```yaml
destination:
  type: pipedrive
  api_token_env: PIPEDRIVE_API_TOKEN     # default; or api_token (prefer the env var)
  base_url: https://api.pipedrive.com/api/v2   # optional, https only: this is the default
  object: person                         # person | organization | deal
  match_field: email                     # person: email | name | phone; organization: name; deal: title
  retry_creates: false                   # default; true allows duplicate-risk blind create replay
  retry:                                 # optional: overrides sync.retry as a whole
    max_attempts: 3
    initial_backoff: 1.0
  rate_limit:                            # optional: overrides sync.rate_limit as a whole
    requests_per_second: 5
sync:
  mode: full                             # full/incremental/upsert; replace/mirror rejected
  match_policy: upsert                   # upsert | update_only | create_only
  field_mappings:
    customer_tier: 9d5bd2d0f3a3c5ee1b2c3d4e5f60718293a4b5c6   # Pipedrive custom-field key
```

Each row is looked up with an exact search on `match_field`; persons use `email`,
`name`, or `phone`, organizations use `name`, and deals use `title`. One match is updated
(`PATCH`), no match is created (`POST`), and more than one match is a RowError with
nothing written. `name`, `title`, `owner_id`, `org_id`, `visible_to` and `label_ids` pass
through where supported, `email`/`phone` become person contact lists (sent only when a person is created), and every other column goes to
`custom_fields`, so `field_mappings` must rename it to the relevant 40-character key (an
unknown key is rejected by the destination and becomes a per-row error). The token is sent in
the `x-api-token` header. If a create response is lost or returns 5xx, drt re-searches by
the exact `match_field`: one result is success, multiple results are a RowError, and no
result fails delivery-unknown because the search index may lag. `retry_creates: true`
allows a blind replay after a miss and can create a duplicate; 429 and pre-send connection
failures remain retryable without it. Each row costs about 25 API tokens (search 20 + write 5). See
[Pipedrive connector docs](../connectors/pipedrive.md).

### `type: redis`

Requires `pip install 'drt-core[redis]'`. Redis is a standalone, upsert-only
destination: `full`, `incremental`, and `upsert` are supported; `replace`,
`mirror`, deletes, and cluster mode are rejected.

```yaml
destination:
  type: redis
  url_env: REDIS_URL
  key_template: "profile:{{ row.customer_id }}"
  value_format: json                    # `json` (default) | `hash`
  ttl_seconds: 3600                     # optional positive integer
  username_env: REDIS_USERNAME           # optional
  password_env: REDIS_PASSWORD           # optional
```

`url_env` must resolve to a `redis://` or `rediss://` URL. `json` stores the
whole row with `SET`; `hash` writes row fields with `HSET`. A missing or null
rendered key is a row error, and Redis never deletes keys as part of a sync.

### `type: sqs`

Requires `pip install 'drt-core[sqs]'`; boto3 is optional and lazily imported.

```yaml
destination:
  type: sqs
  queue_url_env: SQS_QUEUE_URL            # required: environment/secret reference to queue URL
  region: us-east-1                      # optional: boto3's default when omitted
  message_group_id_field: customer_id    # required for FIFO; omit for standard queues
  deduplication_id_field: event_id       # FIFO only; optional with content-based deduplication
  retry:                                # optional: overrides sync.retry as a whole
    max_attempts: 3
    initial_backoff: 1.0
  rate_limit:                           # optional: overrides sync.rate_limit as a whole
    requests_per_second: 20
    burst: 5
sync:
  mode: full                            # full/incremental/upsert append; replace/mirror rejected
```

FIFO is inferred from the **resolved queue URL** ending in `.fifo`.
Standard queues reject both FIFO ID fields. ID values must render as
1–128 ASCII letters, digits, or punctuation; missing, Unicode, whitespace,
and control-character IDs fail locally with a RowError.
The resolved URL keys request pacing by queue, account, and regional endpoint;
environment aliases for the same queue share one limiter.

HTTP 200 responses are checked per entry. Successful entries are never included
in partial-failure retries; sender faults fail immediately, while transient
failed entries alone retry with destination > sync > default settings.
Within a run, FIFO sends at most one pending entry per group and blocks later
entries after a permanent failure. Use SQL `ORDER BY` for extraction order.
Delivery is at least once: earlier batches remain delivered after a hard
failure, so consumers should be idempotent. See [SQS connector docs](../connectors/sqs.md).

---

## Auth Configs

Auth configs are used inside destination configs under the `auth:` key.

### Bearer Token

```yaml
auth:
  type: bearer
  token_env: MY_TOKEN     # recommended: name of env var containing the token
  token: "sk-..."         # not recommended: hardcoded token (use token_env instead)
```

→ Sends `Authorization: Bearer <token>` header.

### API Key

```yaml
auth:
  type: api_key
  header: X-API-Key       # default: "X-API-Key" — header name
  value_env: MY_API_KEY   # recommended: env var name
  value: "abc123"         # not recommended: hardcoded value
```

→ Sends `<header>: <value>` header.

### Basic Auth

```yaml
auth:
  type: basic
  username_env: API_USERNAME   # required: env var name
  password_env: API_PASSWORD   # required: env var name
```

→ Sends `Authorization: Basic <base64(username:password)>` header.

### `type: google_ads`

```yaml
destination:
  type: google_ads
  customer_id: "1234567890"            # required: Google Ads customer ID (no hyphens)
  conversion_action: "customers/1234567890/conversionActions/987"  # required
  gclid_field: gclid                   # row field for click ID (default: "gclid")
  conversion_time_field: conversion_time  # row field for timestamp
  conversion_value_field: revenue      # optional: row field for conversion value
  currency_code: JPY                   # default: USD
  developer_token_env: GOOGLE_ADS_DEVELOPER_TOKEN
  native_idempotency_key: "{{ row.order_id }}" # optional: ClickConversion.orderId; a reused key is successful deduplication
  cloud_project_id: "my-gcp-project"   # optional (#1157): the GCP project owning this config's OAuth client credentials -- the real rate-limit quota boundary under Google's Cloud-project-based access model; when unset, falls back to sharing a bucket per developer_token_env
  auth:
    type: oauth2_client_credentials
    token_url: "https://oauth2.googleapis.com/token"
    client_id_env: GOOGLE_ADS_CLIENT_ID
    client_secret_env: GOOGLE_ADS_CLIENT_SECRET
```

### `type: klaviyo` — replay-safe profiles and safe historical events

```yaml
destination:
  type: klaviyo
  api_key_env: KLAVIYO_API_KEY
  endpoint: event                       # profile (default) | event
  email_field: email
  metric_name_field: event_name         # or metric_name: Purchased
  unique_id_field: event_id             # required for events; stable dedup id
  time_field: occurred_at               # optional
  value_field: amount                   # optional
  backfill: true                        # event only: record history without firing live flows
  revision: "2026-07-15"                # default and minimum when backfill=true
  retry_creates: false                   # duplicate-risk profile/list escape hatch
```

Use `backfill: true` for a first full event load or historical
`--cursor-value` replay so Klaviyo still records metrics/segmentation events
without re-triggering customer-facing automations. It is rejected for profile
mode and with a revision older than `2026-07-15`; turn it back off for live
incremental events.

For `endpoint: profile`, default `upsert` uses Klaviyo's native email-keyed
`POST /api/profile-import` create-or-update endpoint, so retries reuse the same
logical identity. `create_only` uses `POST /api/profiles/` and reconciles an
ambiguous response with an exact email filter; `update_only` uses the same lookup
and an ID-addressed PATCH. One match is accepted, multiple matches are refused,
and a miss fails delivery-unknown because read visibility may lag. List-membership
POSTs use the same fail-closed reconciliation rule. `retry_creates: true` allows
a blind replay after a miss and emits a duplicate-risk warning. 429 and proven
pre-send connection failures remain retryable; searches and ID-addressed updates
keep normal retries. These paths are mock-verified only; no live Klaviyo account
was available. Non-default match policies are rejected for `endpoint: event`.
Event retries are keyed by the required stable `unique_id_field` together with
the profile and metric, matching Klaviyo's documented deduplication tuple;
`backfill` remains part of the unchanged retried payload.

### `type: meta_conversions`

```yaml
destination:
  type: meta_conversions
  pixel_id: "123456789012345"          # required: Meta Pixel/data-source id
  access_token_env: META_CONVERSIONS_ACCESS_TOKEN
  api_version: v25.0                    # configurable Graph API version
  action_source: website               # default: website
  event_name: Purchase                  # exactly one of fixed/field name
  # event_name_field: event_name
  event_time_field: occurred_at         # required: Unix-seconds row field, real transaction time
  event_id_field: event_id              # required: pair with the browser Pixel event id (Pixel<->server dedup; server<->server retry dedup is not documented)
  event_source_url_field: page_url
  email_field: email                    # normalized + SHA-256 → user_data.em[]
  phone_field: phone                    # digits only + SHA-256 → user_data.ph[]
  client_ip_address_field: client_ip    # plain text; never hashed
  client_user_agent_field: user_agent   # plain text; never hashed
  fbc_field: fbc                        # plain text; never hashed
  fbp_field: fbp                        # plain text; never hashed
  value_field: revenue
  currency: USD
```

---

## Auth Configs

Auth configs are used inside destination configs under the `auth:` key.

### OAuth2 Client Credentials

```yaml
auth:
  type: oauth2_client_credentials
  token_url: "https://auth.example.com/oauth/token"  # required
  client_id_env: OAUTH_CLIENT_ID       # required: env var name
  client_secret_env: OAUTH_CLIENT_SECRET  # required: env var name
  scope: "contacts.write"             # optional
```

→ Exchanges client credentials for an access token, caches until expiry. Sends `Authorization: Bearer <access_token>` header.

---

## Complete Examples

### Slack notification — incremental

```yaml
name: new_user_slack
description: "Notify Slack when new users sign up"
model: ref('users')

destination:
  type: slack
  webhook_url_env: SLACK_WEBHOOK_URL
  message_template: ":wave: New user: *{{ row.name }}* ({{ row.email }})"

sync:
  mode: incremental
  cursor_field: created_at
  batch_size: 50
  on_error: skip
  rate_limit:
    requests_per_second: 5
```

### Discord notification — incremental

```yaml
name: new_order_discord
description: "Notify Discord when new orders arrive"
model: ref('orders')

destination:
  type: discord
  webhook_url_env: DISCORD_WEBHOOK_URL
  message_template: ":package: New order #{{ row.order_id }} from {{ row.customer_name }} (${{ row.total }})"

sync:
  mode: incremental
  cursor_field: created_at
  batch_size: 50
  on_error: skip
  rate_limit:
    requests_per_second: 5
```

### HubSpot contacts upsert — full

```yaml
name: sync_contacts_hubspot
description: "Keep HubSpot contacts in sync with DWH"
model: ref('active_customers')

destination:
  type: hubspot
  object_type: contacts
  id_property: email
  properties_template: |
    {
      "email": "{{ row.email }}",
      "firstname": "{{ row.first_name }}",
      "lastname": "{{ row.last_name }}",
      "company": "{{ row.company_name }}",
      "lifecyclestage": "customer"
    }
  auth:
    type: bearer
    token_env: HUBSPOT_TOKEN

sync:
  mode: full
  batch_size: 100
  on_error: skip
  retry:
    max_attempts: 5
    initial_backoff: 2.0
```

### GitHub Actions deploy trigger

```yaml
name: trigger_deploy
description: "Trigger deploy workflow for approved releases"
model: "SELECT env, version FROM releases WHERE approved = true AND deployed = false"

destination:
  type: github_actions
  owner: myorg
  repo: myapp
  workflow_id: deploy.yml
  ref: main
  inputs_template: |
    {
      "environment": "{{ row.env }}",
      "version": "{{ row.version }}"
    }
  auth:
    type: bearer
    token_env: GITHUB_TOKEN

sync:
  mode: incremental
  cursor_field: approved_at
  on_error: fail
```

### Google Sheets export — overwrite

```yaml
name: export_to_sheets
description: "Export user data to Google Sheets"
model: ref('users')

destination:
  type: google_sheets
  spreadsheet_id: "1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgVE2upms"
  sheet: "Sheet1"
  mode: overwrite
  credentials_path: /path/to/sa-key.json

sync:
  mode: full
  batch_size: 100
```

### PostgreSQL upsert

```yaml
name: sync_scores
description: "Upsert analytics scores to target Postgres"
model: ref('user_scores')

destination:
  type: postgres
  host_env: TARGET_PG_HOST
  dbname_env: TARGET_PG_DBNAME
  user_env: TARGET_PG_USER
  password_env: TARGET_PG_PASSWORD
  table: public.analytics_scores
  upsert_key: [user_id]

sync:
  mode: incremental
  cursor_field: updated_at
  on_error: skip
```

### MySQL upsert

```yaml
name: sync_leads_mysql
description: "Upsert lead scores to target MySQL"
model: ref('lead_scores')

destination:
  type: mysql
  host_env: TARGET_MYSQL_HOST
  database_env: TARGET_MYSQL_DB
  user_env: TARGET_MYSQL_USER
  password_env: TARGET_MYSQL_PASS
  table: marketing.lead_scores
  upsert_key: [lead_id]
  ssl:
    enabled: true
    ca_env: MYSQL_SSL_CA

sync:
  mode: upsert
  batch_size: 200
  on_error: skip
```

### REST API with custom auth header

```yaml
name: push_to_webhook
model: ref('events')

destination:
  type: rest_api
  url: "https://api.example.com/events"
  method: POST
  headers:
    Content-Type: "application/json"
  body_template: |
    {
      "event_id": "{{ row.id }}",
      "type": "{{ row.event_type }}",
      "occurred_at": "{{ row.created_at }}"
    }
  auth:
    type: api_key
    header: X-API-Key
    value_env: EXAMPLE_API_KEY

sync:
  batch_size: 50
  rate_limit:
    requests_per_second: 20
  retry:
    max_attempts: 3
    retryable_status_codes: [429, 500, 502, 503, 504]
  on_error: skip
```
