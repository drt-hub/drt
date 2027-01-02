---
name: drt-create-sync
description: >
  Generate a drt sync YAML configuration file. Use this skill whenever a user
  wants to create a new drt sync, connect a data warehouse table to an external
  service, or set up a Reverse ETL pipeline with drt.
---

Create a drt sync YAML configuration file for the user.

## Steps

1. Ask the user for the following (or infer from context if already provided):
   - **Source table or SQL**: what data to sync (e.g. `ref('new_users')` or a SQL query)
   - **Destination**: where to send it (Slack, Discord, Microsoft Teams, REST API, HubSpot, Pipedrive, GitHub Actions, Google Sheets, PostgreSQL, MySQL, SQL Server (`type: sqlserver`; insert, keyed merge, replace with truncate or plain-table swap, and destination-strategy mirror), ClickHouse, DuckDB local file, Snowflake, Databricks Delta Lake, BigQuery, Parquet, CSV/JSON/JSONL, Amazon S3, Amazon SQS, Apache Kafka, Redis, Google Cloud Storage (GCS), Azure Blob Storage, Jira, Linear, SendGrid, Amplitude, Mixpanel, Klaviyo, Meta Conversions API, Notion, Twilio, Intercom, Zendesk, Google Ads, Email SMTP, Elasticsearch/OpenSearch, Staged Upload (async bulk APIs), Salesforce Bulk, Airtable, or other)
   - **Sync mode**: full (every run), incremental (cursor/watermark-based), upsert (dedup by key), replace (full-table rebuild), or mirror (upsert + delete removed rows; requires `upsert_key`). Replace/mirror are supported on Postgres, MySQL, ClickHouse, Snowflake, Databricks, and BigQuery; SQL Server also supports replace with truncate or a plain-table swap, plus destination-strategy mirror; DuckDB supports replace with `replace_strategy: truncate` and destination-strategy mirror. DuckDB stages all batches and cuts over once the source completes, preserving the target table object; `replace_strategy: swap` is refused. Mirror `strategy: destination` (default) compares with the whole target; `strategy: tracked` deletes only rows drt previously synced and can combine with `scope` on all five non-BigQuery warehouse destinations; `strategy: diff` deletes exact removals from snapshot-diff incremental and works on all six, but rejects `scope`. BigQuery does not support `tracked`.
   - **Incremental strategy**: use the default cursor strategy (`mode: incremental` + `cursor_field`) when the model has a reliable monotonic column. For a Postgres, Snowflake, Databricks, or BigQuery source without one, offer `mode: upsert` (or `mirror`) + `incremental_strategy: diff` + destination `upsert_key`; optionally set `diff.hash_columns` to a non-empty list instead of `all`. This materializes full snapshots in the source profile's `managed_schema`, needs warehouse create/write/drop privileges, and same-sync runs must not overlap. `--limit` never promotes the snapshot baseline.
   - **Match policy (optional)**: `sync.match_policy` (v0.8.1, #757) narrows the upsert write path (`mode: full` / `upsert` / `incremental`) to one side — `update_only` touches only rows that already exist in the destination (no-match rows are **skipped, not created** — the CRM enrichment case: push warehouse-computed fields into records reps already made), `create_only` inserts only rows that don't yet exist (existing left untouched). On supported paths, skips are counted in `SyncResult.skipped` / `skipped_no_match` (shown as `… N skipped (M no match)`), not errors. Rejected for `mode: replace` / `mirror`; fails fast on destinations that don't implement it. Supported on **Postgres, MySQL, HubSpot, Intercom, Pipedrive, Salesforce Bulk, and Klaviyo's `endpoint: profile` only**; Klaviyo's `endpoint: event` requires `match_policy: upsert` — `update_only` / `create_only` become per-row errors, so `on_error: skip` can send no events while an incremental watermark advances. Salesforce Bulk requires `destination.operation: upsert` and a non-empty `external_id_field` (or Salesforce `Id` where valid). Do not infer support for another destination.
   - **Don't overwrite what people entered (optional)**: `sync.write_policy: fill_empty` (v1.2, #1238) makes an upsert write a column only where the destination's value is **empty** — NULL, `''`, or spaces-only text; a stored `0` is a value, not empty. The CRM-enrichment case: fill industry/segment from the warehouse without clobbering a rep's edits. Use `write_policy_overrides: {col: overwrite}` for columns that must always be refreshed. Supported on Postgres, MySQL, Snowflake, Databricks, BigQuery and HubSpot; rejected with `destination.mode: insert` and `sync.mode: replace` (validated at config time; `create_only` has nothing to fill, and `update_only` is only on Postgres, MySQL and HubSpot). See `docs/guides/write-policy.md`
   - **Change guards for destructive syncs (optional)**: for `mirror` or `replace`, add `sync.guards: {max_deletes: N, max_delete_pct: P}` (v1.2, #1218) so a bad run cannot delete unbounded rows; `max_creates` / `max_updates_pct` apply to `drt plan` / `drt apply`. A tripped guard fails the run loudly (it never silently clips). Run-time enforcement covers the destinations listed in `docs/guides/plan.md`. See that guide before promising a destination
   - **Declare the model's columns and enforce them (optional)**: a sync can carry `columns: [{name, type, description}]` (portable types `string, number, integer, boolean, timestamp, date, json`) and `contract: {enforced: true, on_extra_columns: fail|ignore|drop}` (v1.3, #761). The first extracted batch is checked **before any write**, so a renamed or retyped model column fails the run instead of reaching HubSpot or a production table. With a dbt project, `contract: {enforced: true, source: dbt}` derives the columns from an *enforced* dbt model contract in `target/manifest.json` (#896; only an unqualified `ref('model')`, no local `syncs/models/<name>.sql` override). A hand-written `columns:` block wins over dbt. See `docs/guides/column-contracts.md`.
   - **Let drt create the destination table (optional)**: PostgreSQL, MySQL, ClickHouse, SQL Server, and DuckDB destinations accept `manage_table: true` and `on_schema_change: fail | ignore | append_new_columns` (v1.3, #760, default `fail`). With `manage_table: false`, the table must already exist; with `true`, drt creates a missing table and may add nullable columns. With `ignore`, new source columns are warned about and omitted from writes. It **never** drops, renames or retypes. `drt plan` / `--dry-run` show the DDL without running it. SQL Server needs CREATE/ALTER privileges; DuckDB uses file-system permissions. Other destinations reject both keys. See `docs/guides/managed-destination-tables.md`.
   - **Ownership and freshness (optional)**: `meta: {owner, owner_email, maturity}` (catalog only; the e-mail is personal data and never reaches dbt exposures) and `alerts.on_stale: {max_age: 6h}`; `drt status --check` exits non-zero for a stale or never-run sync (v1.3, #1224/#1226; see `docs/guides/alerts.md`).
   - **Frequency intent**: helps set `batch_size` and `rate_limit`
   - **Column renames (optional)**: if source column names differ from destination field names, use `sync.field_mappings: {source_column: destination_field}` (#415) instead of aliasing in SQL — applied just before the destination, so `cursor_field` / lookups / `computed_fields` use source names while `upsert_key` / destination columns use the mapped names
   - **Derived columns (optional)**: if the destination needs a shape the warehouse model shouldn't own (a concatenated `full_name`, E.164 phone, epoch-millis timestamp, an environment stamp), use `sync.computed_fields: {field_name: "<jinja>"}` (#763) rather than adding a destination-specific column to the dbt mart. Reads source column names as `{{ row.col }}`; same Jinja env / filters / `StrictUndefined` as `body_template`. Transform order is `computed_fields` → `field_mappings` → `mask`. A **single-expression** template keeps the Python value's type (`{{ row.n * 1000 }}` → `5000`, not `"5000"`); anything with surrounding text renders as a string. A computed field can never read another one (order-independent). Writing an existing column name replaces it in place and reads the original value. ⚠️ A null passed *through a filter* renders as the string `"None"` — write `{{ (row.phone or '') | replace('-','') }}`. See `docs/guides/computed-fields.md`
   - **PII masking (optional)**: to obscure a field before it reaches the destination without touching the source SQL, use `sync.mask` (v0.7.10, #427/#660). Flat form for parameter-less strategies — `sync.mask: {email: hash, ssn: redact}` (`hash` = SHA-256 hex, `redact` = `[REDACTED]`); object form for `truncate` — `sync.mask: {name: {strategy: truncate, length: 2}}` (keeps the first N chars). Runs at the same seam as `field_mappings` (after the rename), so mask keys reference the destination-facing field name; nulls pass through, works on every destination. See `docs/guides/pii-masking.md`
   - **AI prompt source and static context (optional)**: `sync.ai` requires exactly one of inline `prompt` or a repository-relative `prompt_file` (bounded UTF-8 Jinja, no `..`, URI, environment/Jinja expression, symlink or remote fetch). The file is rooted at the project, sees only the post-mask `row`, and is read/hashed during `drt validate` and again before provider spend; path, size and SHA-256 are safe dry-run metadata, and content changes invalidate `skip_unchanged`. `sync.ai.context` is an ordered list of uniquely named literal `text`/`file` blocks; it is not Jinja, is not row data, and uses the same project-relative no-traversal/no-symlink/bounded-UTF-8 rules. Dry-run shows only names, sizes, paths and hashes. See `docs/guides/ai-step.md`
   - **AI output and failure policy (optional)**: `sync.ai.output_columns` maps declared top-level `output_schema.properties` to distinct destination columns; set `include_ai: false` to omit the nested `ai` object. `sync.ai.deliver_if` is an exact match against one required top-level AI property and skips non-matches without sending them to the destination or DLQ. `on_failure: deliver_without_ai` is realtime-only, defaults to fail-closed, and is limited to Slack, Discord, Teams, SMTP email, and Twilio template payloads; it cannot be combined with `output_columns` or `deliver_if`. Validate mapped output with `drt ai-preview <name> --rows 5` (CLI-only, real provider calls, max 20 rows) before a larger run. Compare prompt versions with the CLI-only `drt ai-compare <name> --examples examples.yml --version baseline=prompt.j2`; it never reads the sync source or writes destinations. Cache read/write failures are non-fatal: drt emits one bounded warning per operation and continues without cache support. See `docs/guides/ai-step.md`
   - **Run-level narrative (optional)**: `sync.ai.narrative` summarizes the complete post-mask run after destination finalization and writes only an explicit `delivery.type: run_artifact` JSON artifact. Require `order_by` or `snapshot_key`; `on_error: skip` is the only supported policy, and narrative budget/provider/artifact failures never fail the normal row sync. Prompts, input rows, chunk summaries and provider errors are never logged or placed in `run_results.json`. Capture stops at a narrative limit but all rows still deliver; skipped narratives are not retried even when the watermark advances. Narrative cache sidecars, destination-row/Slack/alert delivery, batch mode and Claude Code are not supported yet. See `docs/guides/ai-step.md`
   - **Bookkeeping columns (optional)**: to mark *when* a row synced, *which run* produced it, or *which sync* owns it, use `sync.metadata_columns: {synced_at: _drt_synced_at, run_id: _drt_run_id, sync_name: _drt_sync_name}` (#762) — any subset of the three. Plain dict enrichment at the engine seam (not DDL), so the target column must already exist on the destination. Runs **last** of every transform, after `mask` — the opposite end from `computed_fields`, since these are engine bookkeeping values, not derived from source data. See `docs/guides/metadata-columns.md`
   - **AI provenance columns (optional)**: when `sync.ai` is configured, `metadata_columns` may also map `ai_provider`, `ai_model`, `ai_template_hash`, and `ai_generated_at` to destination columns. These are per-row provenance values; cache hits retain the original values, and legacy cache entries without provenance write `null`. The target columns must already exist.
   - **Project vars (optional)**: values that differ between environments (a lookback window, a campaign tag) can live in a `vars:` block in `drt_project.yml` and be referenced as `{{ var('name') }}` / `{{ var('name', default) }}` in the model SQL and in YAML string fields (v0.8.0, #783). Override per run with `drt run --vars 'lookback_days: 1'` (precedence: `--vars` > `DRT_VAR_<NAME>` env > project `vars:`). An undefined var with no default is a `drt validate` error
   - **Operational persistence (optional)**: Postgres, Snowflake, Databricks, and BigQuery profiles accept `managed_schema: _drt`. Project `state: {backend: warehouse, connection_profile: <profile>}` stores run state, history, and DLQ there. This is separate from `sync.watermark.storage`. Any `*_env` field may instead contain an `aws-sm://`, `gcp-sm://`, or `vault://` secret-provider URI when the matching extra is installed.
   - **Retry safety / quota identity (optional)**: classify each create as keyed, reconcilable, or blind before enabling retries. A delivery-unknown result means the request may have committed; search the destination before replaying its DLQ row. `destination.retry_creates` defaults to `false` and restores blind replay only when duplicate risk is an explicit availability trade-off. REST APIs can send `native_idempotency_key` through `native_idempotency_header`; Google Ads maps it to `orderId`. Do not claim protection for destinations where `drt validate` says the field is unwired. For `staged_upload`, set public YAML field `rate_limit_key` to a stable, non-secret quota identity when regional hosts share a vendor quota or independent accounts share a host. See `docs/guides/retry-safety.md` for the per-destination table.
   - **Sparse positional outputs**: Google Sheets fixes its columns from the first batch's first-seen key union. A field first appearing in a later batch fails with `column mismatch`; increase `sync.batch_size` so sparse fields appear in batch one. For historical Klaviyo events, use `backfill: true` (revision `2026-07-15` or newer) to avoid firing live flows, then turn it off for live incremental events.

2. Generate a valid sync YAML using the exact field names from `docs/llm/API_REFERENCE.md`.

3. Output the YAML in a code block and suggest where to save it: `syncs/<name>.yml`

4. Show the commands to check, preview, then run it:
   ```bash
   drt validate                          # YAML schema check
   drt list                              # confirm the new sync is discovered
   drt run --select <name> --dry-run --diff  # preview actions/field changes — no data written
   drt run --select <name> --dry-run --diff --diff-fields id,score  # show selected fields; keys are always included
   drt plan <name> --out plan.json       # (v1.2) reviewable change set; then `drt apply plan.json` — SQL databases/warehouses only
   drt run --select <name> --limit 10    # real send, capped at 10 rows
   drt run --select <name>               # full run
   ```
   `drt list` is worth the extra line: sync discovery is glob-based, so a file
   saved outside `syncs/` or with a mismatched `name:` validates cleanly and then
   silently never runs.

   For the smallest working AI example, use `docs/guides/ai-step-quickstart.md`. If model output must be reviewed before a downstream table receives it, use the two-sync `docs/guides/ai-warehouse-approval.md` recipe; it keeps enrichment and approved delivery separate.

5. If the sync declares a `tests:` block, show how to run it after the sync:
   ```bash
   drt test --select <name>    # post-sync validation (row counts, freshness, unique, custom SQL)
   drt build --select <name>   # run + test in one pass
   ```

6. If the sync uses `computed_fields`, `field_mappings`, and/or `mask` (anything that reshapes a record before it
   reaches the destination), **offer** to generate a top-level `unit_tests` block too (#780) — one or
   two fixture rows through the transform, verified with zero credentials and zero network:
   ```yaml
   unit_tests:
     - name: <describes what it checks>
       given:
         - { <source columns with example values> }
       expect:
         - { <destination-facing columns, after field_mappings/mask> }
   ```
   `given` uses the sync's **source** column names; `expect` uses the **destination-facing**
   names (after the rename and the mask both run) — see `docs/guides/sync-unit-tests.md` for the
   full ordering rule. Optional, not generated by default — offer it, and skip silently if the
   user declines or the sync has no transforms worth verifying offline. If accepted, add to the
   command list from step 4:
   ```bash
   drt test --unit --select <name>   # verify the transform, before ever touching the destination
   ```

## Rules

For B1 group summaries, use `sync.ai.group_by` for one bounded summary per
post-mask group and `group_summary_delivery.type: run_artifact` for validated
output. Counts and sums belong in source SQL. This is not `sync.ai.narrative`;
batch, plan/apply, compare/preview, lookups, degraded row delivery, and
providers without bounded token/schema support are rejected as not supported
yet. Gemini is supported for bounded narratives and group summaries: its
internal `maxLength`/`maxItems` schema bounds are removed from requests and
checked locally; violations fail closed and skip the summary. Set
`sync.ai.on_error: skip`; `fail` is not supported yet. Group calls are
not automatically retried, and a skipped summary is not retried automatically.
The run reuses a matching existing artifact before spending; concurrent or
crashed runs can still pay twice. See `docs/guides/ai-step.md`.

- Use `type: bearer` + `token_env` (never hardcode tokens)
- Default `on_error: skip` for Slack/webhooks, `on_error: fail` for critical syncs
- For incremental mode, always include `cursor_field`
- For Amazon SQS (`type: sqs`), install `drt-core[sqs]` and set `queue_url_env`. Delivery appends messages in `full`, `incremental`, or `upsert`; `replace`/`mirror` are unsupported. A resolved URL ending in `.fifo` requires `message_group_id_field`; `deduplication_id_field` is optional only with queue content-based deduplication. Standard queues reject both fields. FIFO IDs must be 1–128 ASCII letters, digits, or punctuation. Use SQL `ORDER BY` for per-group order and idempotent consumers for at-least-once delivery. Destination `retry`/`rate_limit` override sync settings; pacing is shared per resolved queue URL. See `docs/connectors/sqs.md`.
- For Redis (`type: redis`), install `drt-core[redis]` and set `url_env` to a `redis://` or `rediss://` URL, with optional username/password env references. Use `key_template` with row fields and `value_format: json|hash`; `ttl_seconds` is optional. It is standalone upsert-only: `replace`, `mirror`, deletes, and cluster mode are unsupported. See `docs/connectors/redis.md`.
- For Apache Kafka (`type: kafka`), install `drt-core[kafka]`; require `bootstrap_servers_env`, `topic` and explicit `auth.type: none|ssl|sasl_plain|sasl_scram`. SASL uses TLS and `username_env`/`password_env`; SCRAM defaults to SHA-512. Optional `key_field` must contain a non-null, non-empty scalar excluding booleans. JSON delivery appends in `full`, `incremental` or `upsert`; reject `replace`/`mirror`. `delivery_timeout_s` defaults to 30; timeouts are row errors and purged work can still have reached Kafka. Fatal/auth/config errors abort even with `on_error: skip`. Producer idempotence defaults on but does not deduplicate reruns/replays; use idempotent consumers. Rate limits count messages per broker-list/topic with a hashed bucket identity. See `docs/connectors/kafka.md`.
- For Zendesk (`type: zendesk`), user bulk writes poll the accepted job until completion; polling is retried, but the accepted POST is never re-posted. Users are safely keyed only by a non-blank string `email` or `external_id`; organizations use a positive numeric `id` or non-blank string `external_id`. A blind row is not automatically delivery-unknown: an ambiguous write, an unverifiable user-bulk result when any user is unkeyed, a poll timeout, or exhausted poll transport is delivery-unknown; an all-keyed failed/unverifiable bulk result remains replayable. Inspect Zendesk before replaying a delivery-unknown result. `retry_creates: true` restores duplicate-risk replay. See `docs/connectors/zendesk.md`.
- For Salesforce Bulk (`type: salesforce_bulk`), `sync.match_policy: update_only|create_only` requires `destination.operation: upsert` and a non-empty `external_id_field`; Salesforce Bulk resolves existing external IDs before sending the allowed subset and reports no-match rows as skips. Do not combine it with `replace` or `mirror`.
- For Pipedrive (`type: pipedrive`), set `api_token_env` (default `PIPEDRIVE_API_TOKEN`); only `object: person` is supported. Each row is looked up with an exact search on `match_field` (`email`, `name` or `phone`) and then updated or created; more than one match is a row error. `match_policy: update_only|create_only` is supported; `replace`/`mirror` are unsupported. Columns other than `name`, `owner_id`, `org_id`, `visible_to`, `label_ids`, `email` and `phone` go to `custom_fields`, so rename them to Pipedrive's 40-character field keys with `sync.field_mappings`. Each row costs about 25 API tokens (search 20 + write 5). See `docs/connectors/pipedrive.md`.
- For snapshot-diff incremental, use `mode: upsert|mirror`, omit `cursor_field`, and include a destination `upsert_key`
- Use `ref('table_name')` when the source is a single DWH table; raw SQL when filtering or joining
- Jinja2 templates use `{{ row.<column_name> }}` — column names must come from the user

## Reference

See `docs/llm/API_REFERENCE.md` for all fields, types, and defaults.

## Windowed backfill rollout

`sync.backfill: {window, start, end?}` is only for `mode: incremental` cursor syncs using a non-empty `destination.upsert_key` and the proven keyed merge/upsert backfill capability on PostgreSQL, MySQL, Snowflake, Databricks, or BigQuery; Snowflake, Databricks, and BigQuery also require `destination.mode: merge`. It is not for `incremental_strategy: diff`, blind/API/message/file destinations, or unsupported connectors. It executes only through `drt run` and MCP `drt_run_sync`. Dry-run/diff, `--limit`, `--cursor-value`, `--full-refresh`, build, serve, library calls, Airflow/Prefect/Dagster, test, plan/apply, exact replay, and retry are unsupported and must be reported as refusals, not workarounds. Use `drt state reset`, never hand-edit checkpoint files; same-sync concurrent runs and downgrading against backfill-written state are unsupported. To replay or cap one run without editing YAML use `drt run --select <sync> --backfill-start … --backfill-end …` (exactly one selected sync; a start below the checkpoint replays without moving it back).
