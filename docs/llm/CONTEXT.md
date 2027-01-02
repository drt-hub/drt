# drt — LLM Context

This document is optimized for LLM consumption. It gives you the full context needed to help users configure, debug, and extend drt.

For the generated SQL/warehouse destination capability matrix, including test evidence tiers,
see [`docs/guides/destination-capability-matrix.md`](../guides/destination-capability-matrix.md).

## What is drt?

**drt** (data reverse tool) is a CLI tool that syncs data from a data warehouse to external services, declaratively via YAML.

```
dlt (load into DWH) → dbt (transform) → drt (activate out of DWH)
```

- **Category:** Reverse ETL
- **Tagline:** "Reverse ETL as code — no UI, no lock-in, no per-row bill."
- **Install:** `pip install drt-core` or `uv add drt-core`
- **Package name:** `drt-core` (PyPI) — CLI command is `drt`
- **Current version:** v1.5.1

## What shipped in v1.5

- `sync.ai` supports Anthropic realtime enrichment on `drt run`; `drt run --dry-run` renders prompts and estimates input tokens without generating model output, with `max_rows` and `max_input_tokens` guards.
- `sync.hooks.pre_extract` runs ordered SQL before extraction on the normal `drt run` path for supported SQL sources.
- DuckDB supports a local destination with `insert`, keyed `merge`, and destination-strategy `mirror`, plus opt-in managed tables with `manage_table` / `on_schema_change`.
- SQL Server supports a keyed destination `merge` using env-var credentials and a matching PRIMARY KEY or UNIQUE constraint, plus opt-in managed tables with `manage_table` / `on_schema_change`.

## What shipped in v1.5.1

- AI output can be mapped to destination columns with `sync.ai.output_columns`, the nested `ai` object can be omitted with `include_ai: false`, and `sync.ai.deliver_if` can filter on an exact validated output value.
- B1 group summaries use `sync.ai.group_by` for one bounded, masked summary per group and write validated results only to an explicit `group_summary_delivery` run artifact; SQL remains authoritative for counts and sums, and this is distinct from `sync.ai.narrative`.
- Realtime AI failures can opt into template-only degraded delivery with `on_failure: deliver_without_ai`; cache read/write failures are non-fatal and reported as bounded warnings.
- `metadata_columns` can record per-row AI provider, model, template hash, and generation time; `drt ai-preview` and CLI-only `drt ai-compare` support bounded prompt evaluation without destination writes.
- `drt_run_sync` preserves delivery counts in partial failures and reports AI filter/degraded-delivery counters. The AI first-run quickstart and warehouse approval recipe document the local and human-gated workflows.
- `sync.ai.narrative` can run on `drt run` only with an explicit project-relative `run_artifact` delivery. It uses the complete post-mask snapshot after destination finalization, enforces row/chunk/call/input/output budgets, writes only validated output plus bounded metadata, and never puts prompts, input rows or model output in ordinary run results. Dry-run/plan remain provider-free; Gemini and OpenAI-compatible providers, narrative cache sidecars, destination rows, Slack/alerts, batch mode and Claude Code are not supported yet. `on_error: skip` is the only supported narrative policy: narrative budget/provider/artifact failures warn and do not fail the normal row sync; capture stops at a limit and all rows still deliver. A skipped narrative is not retried even when the watermark advances. A matching existing run artifact is reused before provider generation, but concurrent runs with the same run id or a crash between generation and the atomic write can pay for generation twice because there is no separate durable generation ledger.

## What drt is NOT

drt's competitive set is commercial reverse-ETL tools (Census, Hightouch,
RudderStack Reverse ETL, and similar), not dlt or dbt — those are adjacent
pipeline stages. Against that competitive set, four things are deliberately
excluded from `drt-core`, not merely unbuilt — see
[ADR 0011](../adr/0011-subtraction-positioning-vs-reverse-etl.md):

- Not a data loader (that's dlt)
- Not a transformer (that's dbt)
- Not a scheduler — it runs via CLI or cron, not a built-in scheduler
- Not a SaaS / hosted runtime — fully self-hosted OSS (Apache 2.0); data
  goes straight from your warehouse to the destination, never through a
  drt-hosted intermediary, and there is no per-row bill
- Not a UI or dashboard — config-as-code (YAML, git-reviewable) is the
  product, not a placeholder for one
- Not an audience/segmentation builder — building the record set to sync is
  a SQL/dbt-modeling problem; drt syncs exactly what the sync config's
  `model` field points it at (raw SQL or a dbt-style reference)
- Not a gatekept connector catalog: installed `drt.sources` and
  `drt.destinations` plugins register types that can be named directly in
  profiles/sync YAML (#997). `drt plugins list` reports every discovered
  entry point and isolates a broken plugin instead of taking down the CLI.

## Architecture

```
drt_project.yml          # project config (source profile, vars:)
syncs/*.yml              # one file per sync definition

CLI (drt run)
  → Config Parser        # parse + validate YAML via Pydantic
  → Source               # extract rows from DWH
  → Engine (sync.py)     # batch, orchestrate, track cursor
  → Destination          # load rows to external service
  → State Manager        # persist last run result to .drt/state.json
```

## Project Structure

```
my-project/
├── drt_project.yml       # required: project name + source profile (+ optional vars:)
├── syncs/
│   ├── notify_slack.yml  # one sync per file
│   └── update_hubspot.yml
└── syncs/models/
    └── active_users.sql  # optional: custom SQL (overrides ref())
```

## Sources (where data comes from)

| Source | Extra | Notes |
|--------|-------|-------|
| BigQuery | `drt-core[bigquery]` | Uses ADC or keyfile. Supports `location` and `managed_schema` |
| DuckDB | `drt-core[duckdb]` | Local `.duckdb` source file; destination supports `insert`, keyed `merge`, `match_policy`, `fill_empty`, destination-strategy `mirror`, and optional managed tables |
| SQLite | (core) | Built-in `sqlite3`, no extra dependencies. Local `.sqlite` files or `:memory:` |
| PostgreSQL | `drt-core[postgres]` | Supports `managed_schema` for drt-owned bookkeeping tables |
| Redshift | `drt-core[redshift]` | PostgreSQL wire protocol via psycopg2. Supports `schema` (search_path). Port defaults to 5439. |
| ClickHouse | `drt-core[clickhouse]` | HTTP interface via `clickhouse-connect`. Supports host, port, database, user, password_env. |
| Snowflake | `drt-core[snowflake]` | Supports account, user, private_key_env (key-pair, preferred — #737) / password_env, database, schema, warehouse, role, managed_schema |
| MySQL | `drt-core[mysql]` | Uses pymysql. Supports host, port, dbname, user, password_env |
| Databricks | `drt-core[databricks]` | SQL Warehouse via databricks-sql-connector. Supports Unity Catalog, access_token_env, managed_schema |
| SQL Server | `drt-core[sqlserver]` | Microsoft SQL Server via pure-Python pymssql. Supports host, port, database, user, password_env |
| Delta Lake | `drt-core[deltalake]` | Delta tables from a local path, S3, or GCS (no warehouse in between) |
| Apache Iceberg | `drt-core[iceberg]` | Iceberg tables through a REST, SQL, Hive, or local catalog |
| REST API | (core) | Read records from an HTTP API |

Source is configured in `~/.drt/profiles.yml` (dbt-style):

```yaml
default:
  type: bigquery
  project: my-gcp-project
  dataset: analytics
  location: US             # optional: "US" (default), "EU", "asia-northeast1", etc.
```

## Destinations (where data goes)

| Destination | `type` value | Notes |
|-------------|-------------|-------|
| REST API (generic) | `rest_api` | Any HTTP endpoint |
| Slack Webhook | `slack` | Incoming webhook, Block Kit support |
| Discord Webhook | `discord` | Plain text or rich embeds via webhook URL |
| Microsoft Teams | `teams` | Incoming Webhook, Adaptive Card support |
| GitHub Actions | `github_actions` | workflow_dispatch trigger |
| HubSpot CRM | `hubspot` | Contacts / Deals / Companies upsert |
| Pipedrive | `pipedrive` | Search-then-update/create persons, organizations, or deals; exact match keys are `email`/`name`/`phone` for persons, `name` for organizations, and `title` for deals |
| Zendesk | `zendesk` | Users / organizations upsert |
| Google Sheets | `google_sheets` | Overwrite or append. Requires `drt-core[sheets]` |
| PostgreSQL (upsert) | `postgres` | INSERT ... ON CONFLICT DO UPDATE. Requires `drt-core[postgres]` |
| MySQL (upsert) | `mysql` | INSERT ... ON DUPLICATE KEY UPDATE. Requires `drt-core[mysql]` |
| SQL Server (upsert) | `sqlserver` | Transaction-scoped keyed merge. Requires `drt-core[sqlserver]` and a PRIMARY KEY or UNIQUE constraint on `upsert_key` |
| DuckDB (local) | `duckdb` | Local table with `insert`, keyed `merge`, or destination-strategy `mirror`; keyed merge supports `match_policy` and `fill_empty` (and mirror applies `fill_empty` to its upsert pass); managed tables are optional. Requires `drt-core[duckdb]` |
| Redis | `redis` | Standalone upsert-only cache writes using a per-row key template and JSON or hash values; optional TTL. Requires `drt-core[redis]` |
| ClickHouse | `clickhouse` | HTTP client via clickhouse-connect. Requires `drt-core[clickhouse]` |
| Parquet file | `parquet` | Local Parquet files. Requires `drt-core[parquet]` |
| CSV/JSON/JSONL file | `file` | Local files, no extra dependencies |
| Jira | `jira` | Create/update issues via REST API v3 |
| Linear | `linear` | Create issues via GraphQL API |
| SendGrid | `sendgrid` | Transactional emails via v3 Mail Send API |
| Google Ads | `google_ads` | Offline click conversion upload |
| Meta Conversions | `meta_conversions` | Batched server-side Pixel conversion events |
| Staged Upload | `staged_upload` | Async bulk APIs: file upload → job trigger → poll |
| Notion | `notion` | Append rows to Notion databases |
| Twilio SMS | `twilio` | Send SMS per row via Twilio Messages API |
| Intercom | `intercom` | Create/update contacts via Intercom REST API v2 |
| Email SMTP | `email_smtp` | Send emails via SMTP (plain text or HTML) |
| Salesforce Bulk API 2.0 | `salesforce_bulk` | Upsert via Bulk API 2.0 with CSV serialization |
| Snowflake | `snowflake` | INSERT / MERGE upsert. Requires `drt-core[snowflake]` |
| Databricks | `databricks` | INSERT / MERGE, replace, and mirror into Delta tables. Requires `drt-core[databricks]` |
| BigQuery | `bigquery` | INSERT / MERGE, load-job replace, and mirror. Requires `drt-core[bigquery]` |
| Amplitude | `amplitude` | Identify API (user properties) or HTTP V2 API (events). No extra dependencies. |
| Airtable | `airtable` | Append or upsert records into an Airtable base table. No extra dependencies |
| Klaviyo | `klaviyo` | Upsert profiles or track events. No extra dependencies |
| Mixpanel | `mixpanel` | Profile-set (`/engage`) or events (`/import`). No extra dependencies |
| Elasticsearch / OpenSearch | `elasticsearch` | Bulk-index rows via the `_bulk` API. No extra dependencies |
| Amazon S3 | `s3` | CSV / JSON / JSONL / Parquet objects, optional gzip. Requires `drt-core[s3]` |
| Google Cloud Storage | `gcs` | CSV / JSON / JSONL / Parquet objects, optional gzip. Requires `drt-core[gcs]` |
| Azure Blob Storage | `azure_blob` | CSV / JSON / JSONL / Parquet blobs, optional gzip. Requires `drt-core[azure]` |
| Amazon SQS | `sqs` | JSON messages to a standard or FIFO queue, boto3 credential chain. Requires `drt-core[sqs]` |

## CLI Commands

```bash
drt init                          # interactive project wizard
drt init --from-dbt target/manifest.json  # scaffold selected dbt models
drt init --from-ossie model.yaml          # scaffold keyed Apache Ossie datasets (#1254)
drt list                          # list sync definitions
drt validate                      # validate all sync YAMLs
drt run                           # run all syncs
drt run --select <sync-name>      # run one sync
drt run --dry-run                 # preview without writing data
                                   # pre_extract SQL hooks are skipped in dry-run/plan/exact/backfill
drt plan <sync> --out plan.json   # save the full, reviewable change set (read-only; v1.2, #1216)
drt apply plan.json               # apply a plan only if recomputing it gives the same change set (#1217)
drt plan --all --out-dir plans    # plan every sync (CI); `drt apply plans/` applies the directory (#1219)
drt deploy github-actions --with-plan  # scaffold the PR plan comment + apply-on-merge workflows (#1219)
drt plan <sync> --include-values --recipient age1...  # also write an age-encrypted payload next to the plan (opt-in, v1.3, #1221)
drt apply plan.json --exact        # write exactly the staged rows (CLI only, not MCP); sidecar deleted after success
drt status --check                 # exit 1 when a sync is stale or never ran (alerts.on_stale, v1.3, #1224)
drt deploy cloud-run-job | k8s-cronjob  # scheduler scaffolds + docs/guides/scheduling.md (v1.3, #1225)
drt run --verbose                 # show row-level error details on failure
drt run --output json             # structured JSON output for CI/scripting
drt run --log-format json         # structured JSON logging to stderr
drt run --profile prd             # override profile (or DRT_PROFILE env var)
drt run --select 'users_*'        # glob selection (#771)
drt run --select tag:<tag>        # run syncs matching a tag (repeat --select to union)
drt run --select destination:hubspot  # select by destination type (#771)
drt run --exclude <name-or-selector>  # subtract from the selection (#771)
drt run --select state:modified --state <manifest.json>  # run definitions changed since a schema-v3 docs manifest (#772); also works with build/test/validate
drt run --failed                  # re-run only syncs whose last status != success (#773; record-level replay is `drt retry`)
drt run --limit 10                # sampled run (#774): extract at most N rows; watermark does NOT advance; refused for mirror/replace
drt run --fail-fast               # stop scheduling after first failure (#775); remaining syncs report status=skipped; also on drt test
drt run --threads 4               # parallel sync execution
drt run --cursor-value '2026-01-01 00:00:00'  # legacy/ad-hoc one-bound recovery; refused by sync.backfill
drt run --select <sync> --backfill-start 2026-01-01T00:00:00Z --backfill-end 2026-02-01T00:00:00Z  # range override for exactly one sync.backfill sync (ADR 0021 s5); never moves the checkpoint back
# drt run also writes target/drt/run_results.json (#778) -- dbt run_results.json-style durable per-invocation record, independent of --output (written in text mode too), for every invocation that resolves a sync list (including no-op runs) -- NOT written for a preflight failure before syncs are known (bad project/profile/vars, --diff without --dry-run), matching dbt's own run_results.json. Reuses the same per-sync entries --output json's syncs array builds, minus raw error text (dropped, not redacted -- error_type/error_stage/error_suggestion stay). --target-path <dir> relocates it (default target/drt/, deliberately not dbt's own target/)
drt test                          # run post-sync validation tests
drt test --select <sync-name>     # test a specific sync
drt test --store-failures         # sample up to N failing rows/failed test (#779); sync.mask applied
drt test --unit                   # run unit_tests fixture rows through transforms; no credentials/network (#780)
drt build                         # run + test per sync in one pass (#777); test failure = sync failed (no rollback); sequential
drt build --select tag:crm --fail-fast
drt sources                       # list available source connectors
drt destinations                  # list available destination connectors
drt plugins list                  # list installed entry-point plugins and load failures (#297/#997)
drt status                        # show recent sync results
drt status --output json          # JSON output for status
drt mcp run                       # start MCP server (requires drt-core[mcp]); hooks/AI are off by default
drt mcp run --allow-hooks         # server-owner opt-in for configured SQL hooks; not an MCP tool argument
drt mcp run --allow-ai-execution  # server-owner opt-in for configured realtime AI calls; not an MCP tool argument
drt serve --port 8080             # HTTP webhook endpoint — POST /sync/<name> answers 202 + run id (poll GET /runs/<id>, or ?wait=true for the result); same-sync triggers coalesce, different syncs run concurrently, nothing accepted is dropped (#854). Auth: --auth none|bearer|hmac|oidc, applied to every route except GET /health (GET /runs/<id> included; under hmac a POST signs its raw body while a GET signs the request path under a derived key, so a signature is bound to one run id and cannot be replayed as a POST, #936)
drt serve --allow-hooks          # server-owner opt-in for configured SQL hooks; off by default
drt serve --allow-ai-execution   # server-owner opt-in for configured realtime AI calls; off by default
drt serve --auth oidc --oidc-audience <aud> --oidc-email <email>  # OIDC JWT verification for Pub/Sub push (#903) — needs drt-core[serve-oidc]; verifies signature against Google's rotating public keys, requires email_verified:true for --oidc-email, fails closed (401) if the extra isn't installed. Google-specific: no --oidc-issuer override, since verify_oauth2_token only ever fetches Google's own certs
drt docs generate                 # static docs site to target/docs/ (html; also --format mermaid|json|dbt-exposures). dbt-exposures prints deterministic ref()-only dbt exposure YAML to stdout (#781). Destination labels are docs-safe by default (#696): object identity (table/channel/sheet/bucket) stays, endpoints/hosts/phones/emails do not
drt docs generate --full-labels   # verbatim describe() labels + unredacted error text + runs[].approved_by — trusted/internal hosting only (#696/#698/#1222)
drt docs generate --history-depth 20  # recent runs per sync embedded in the manifest from .drt/history (schema v2, #698; default 10, 0 disables, --no-state omits). Since v1.3.1 (manifest schema v7, ADR 0019) sync pages show that history (status, rows, plan_id, guard outcome, exact replay; approver only with --full-labels), destination and sync pages show `drt plan` coverage, the sync page says whether its column contract is hand-written or dbt-derived and shows manage_table / on_schema_change, and projects with 8+ syncs get an owner/maturity/tag filter. From v1.3.2 the Overview lists every sync in a table (name, destination, status, last run, plan coverage; cards on narrow screens) with the 8+ sync filter directly above it. With `source.type: postgres` (and `pip install drt-core[docs]`), v1.3.3 also lists the physical tables a raw-SQL model reads (manifest schema v8, `syncs[].sources`). `drt_get_manifest` returns the same manifest
drt docs generate --inline        # html only: emit the whole catalog as ONE self-contained navigable HTML object — inlined CSS/JS + in-page (#hash) navigation (Elementary single-file model), zero sub-resource AND zero inter-object requests — so it renders and navigates on an authenticated object store (GCS storage.cloud.google.com / S3 presigned URLs) where per-object auth breaks the multi-file output's assets and cross-links (#818/#821). Display byte-identical to the default; default output stays multi-file
drt deploy github-actions --schedule "40 3 * * *"  # scaffold .github/workflows/drt-sync.yml — drt-action wired, extras inferred, required secrets enumerated (#785)
```

## MCP Server

drt exposes its operations as MCP tools so LLMs can trigger syncs, check status, and validate configs without a terminal.

```bash
pip install drt-core[mcp]
drt mcp run   # starts stdio MCP server
```

### Available MCP tools

| Tool | Description |
|------|-------------|
| `drt_list_syncs` | Returns all sync definitions (name, model, destination type, mode) |
| `drt_run_sync(sync_name, dry_run=False)` | Runs a sync; returns success/failed counts and errors. AI results may include `rows_skipped_ai_filter` for `sync.ai.deliver_if` and `ai_rows_delivered_without_ai` for the opt-in degraded delivery policy; a partial failure keeps these delivery counters when available. Cache read/write failures are non-fatal and appear as bounded warnings. Configured SQL hooks and realtime AI require the MCP server to be started with the server-owner `--allow-hooks`/`--allow-ai-execution` flags; clients cannot enable them per call. Dry-run skips hooks; with the AI setting enabled, it may call the provider's token-count endpoint for rendered prompts but never generates model output. |
| `drt_run_test(sync_name=None, unit=False)` | Runs destination tests, or offline `unit_tests` when `unit=True`; runtime values and raw errors are removed from the response |
| `drt_get_status(sync_name=None)` | Returns last run result(s); cursor values and raw errors are redacted |
| `drt_state_show(sync_name=None)` | Returns last-run state without the stored cursor value |
| `drt_state_reset(...)` | Explicitly resets watermark, run, and/or tracked-mirror state |
| `drt_plan(sync_name, redact_keys=False, max_entries=100)` | Read-only change set (keys, actions, counts, tripped guards) + `plan_id`; never row values |
| `drt_apply(plan_id, approved_by, ...)` | Applies a plan fetched with `drt_plan` only if recomputing it matches; `approved_by` is mandatory; call only after a human approved. A hook-bearing no-op succeeds without running hooks and says so in `message`; hook templates never receive this call's `vars`. |
| `drt_get_history(sync_name=None, limit=20)` | Returns past execution entries with cursor values removed and errors reduced to runtime categories |
| `drt_validate()` | Validates all sync YAMLs; returns valid list and errors dict. `manifest_path`, when supplied, must resolve to a file inside the MCP project. |
| `drt_get_schema(schema_type="sync")` | Returns JSON Schema for "sync" or "project" config |
| `drt_list_connectors()` | Lists all available sources and destinations |
| `drt_dlq(sync_name=None)` | Inspects failed records persisted for replay |
| `drt_retry(sync_name, ...)` | Replays or clears a sync's DLQ |
| `drt_get_manifest(...)` | Returns the machine-readable docs/lineage manifest. Runtime cursor values and error text stay redacted, even with `full_labels`; unsafe paths return a structured content-free error. |
| `drt_list_profiles()` | Lists credential profile names and source types without secrets |
| `drt_test_profile(name)` | Tests a source profile connection |
| `drt_doctor()` | Returns structured environment diagnostics |

The MCP server reads from the current working directory (the drt project root).

For a minimal local AI setup, start with [the AI first-run quickstart](../guides/ai-step-quickstart.md). When model output needs a human approval gate before publication, use [the warehouse approval recipe](../guides/ai-warehouse-approval.md), which separates enrichment from approved delivery. `drt ai-preview` and `drt ai-compare` are deliberately CLI-only: they perform explicit provider generation and are not exposed as MCP tools.

## Orchestration

drt provides built-in helpers for Airflow and Prefect (no separate package needed), plus a first-class Dagster integration (`dagster-drt` on PyPI).

- **Airflow**: `drt.integrations.airflow` — `run_drt_sync()` + `DrtRunOperator`. See `docs/guides/using-with-airflow.md`.
- **Prefect**: `drt.integrations.prefect` — `run_drt_sync()` + `drt_sync_task`. See `docs/guides/using-with-prefect.md`.
- **Dagster**: `pip install dagster-drt`. See below.

## Orchestration: dagster-drt

Community-maintained Dagster integration. Install: `pip install dagster-drt`

```python
from dagster import AssetExecutionContext, Definitions
from dagster_drt import drt_assets, DagsterDrtResource, DagsterDrtTranslator


# Basic usage — @drt_assets decorator + DagsterDrtResource
@drt_assets(project_dir="path/to/drt-project")
def my_syncs(context: AssetExecutionContext, drt: DagsterDrtResource):
    yield from drt.run(context=context)


defs = Definitions(
    assets=[my_syncs],
    resources={"drt": DagsterDrtResource(project_dir="path/to/drt-project")},
)

# Pipes-based remote execution (Cloud Run, K8s, etc.)
from dagster_drt import build_drt_asset_specs

specs = build_drt_asset_specs(project_dir=".")
# Use specs with @multi_asset + PipesClient
```

The v0.4 API also includes:

- `build_drt_change_sensor()` for event-driven runs from metadata-only Delta
  Lake, Iceberg, Snowflake, or SQL Server change signals. Snowflake requires
  both `watch_table=` and an explicit `minimum_interval_seconds=`; SQL Server
  requires `watch_table=` to validate table-level Change Tracking.
- Plain `@op` execution through `DagsterDrtResource.run(context=...,
  sync_names=[...])`, which emits asset materializations without requiring an
  `@drt_assets` definition.
- `DrtEventIterator`, returned by `run()`, with chainable
  `.fetch_row_count()` source-side verification.
- `DrtSyncComponent` for declarative `defs.yaml` assets and `dg scaffold defs`.

## AI Skills for Claude Code

Five skills available via the Claude Code plugin marketplace:

```bash
/plugin marketplace add drt-hub/drt
/plugin install drt@drt-hub
```

| Skill | File | Purpose |
|-------|------|---------|
| `drt-create-sync` | `skills/drt/skills/drt-create-sync/SKILL.md` | Generate sync YAML from user intent |
| `drt-debug` | `skills/drt/skills/drt-debug/SKILL.md` | Diagnose and fix failing syncs |
| `drt-review-sync` | `skills/drt/skills/drt-review-sync/SKILL.md` | Plan a sync, explain the change set, apply only after human approval |
| `drt-init` | `skills/drt/skills/drt-init/SKILL.md` | Guide through project initialization |
| `drt-migrate` | `skills/drt/skills/drt-migrate/SKILL.md` | Migrate from Census/Hightouch to drt |
| `drt-troubleshoot` | `skills/drt/skills/drt-troubleshoot/SKILL.md` | Walk a setup through end-to-end diagnosis |

Slash command versions also available in `.claude/commands/` for manual installation.

## Key Concepts

### Sync Modes

**Full sync** (default): Extract all rows and send to destination on every run.

**Incremental sync**: Extract only new/updated rows using a watermark column.
- Set `sync.mode: incremental` and `sync.cursor_field: <column>`
- `cursor_field` is **required** when `mode: incremental` — omitting it raises a validation error
- `cursor_field` must be a valid SQL identifier (letters, digits, underscores, dots only)
- drt saves `last_cursor_value` in `.drt/state.json` after each run
- Next run automatically injects `WHERE <cursor_field> > '<last_value>'`
- Cursor comparison uses numeric ordering when possible (handles integer/float cursors correctly)
- **Template variable**: Use `{{ cursor_value }}` (or `{{ watermark }}`) in model SQL for flexible WHERE placement. When present, auto-injection is skipped.
- **Remote watermark storage**: For stateless environments (e.g., Cloud Run Jobs), set `sync.watermark.storage` to `gcs` or `bigquery` to persist cursor values externally instead of `.drt/state.json`.
- **Overlap window** (#759): `sync.watermark.lag` re-reads a window behind the stored watermark (`"1 hour"` for timestamp cursors — same grammar as `freshness.max_age` — or a positive int for numeric cursors) so late-arriving rows are re-synced. Applies only to storage-sourced watermarks (never `--cursor-value` or `default_value`), and the persisted watermark itself is never lagged. Overlap rows are re-sent every run, so the destination must tolerate duplicates (e.g. `upsert_key`).
- **Windowed backfill** (ADR 0021 slice 3): `sync.backfill: {window, start, end?}` on a cursor-based incremental sync executes sequential half-open `[low, high)` ranges and checkpoints the exclusive `high` only after complete extraction, exact destination outcome accounting, finalization, DLQ flush, and optional async acknowledgement. Empty windows advance; missing/null/out-of-range source cursors always fail. Resume reads the same store the checkpoint observer writes. Only `drt run` and MCP `drt_run_sync` execute it today. Dry-run/diff, limit/cursor/full-refresh overrides, build, serve, library default, Airflow/Prefect/Dagster, test, plan/apply, exact replay, and retry refuse before extraction. Same-sync concurrent runs and downgrade against backfill-written state are unsupported. Use `drt state reset`, not hand editing: `--runs` retains the cursor/boundary pair and `--watermark` clears both. A timestamp lag beyond the enabled ledger's seven-day retention warns about possible duplicate overlap delivery.
- **REST API source** (#767): set `incremental: {start_param: updated_since}` on the `rest_api` profile — the engine hands the watermark to the source, which sends it as a request query param so the API filters server-side. Without `start_param`, `mode: incremental` re-extracts the full endpoint every run (warning logged).

**Snapshot-diff incremental** (#755): For a model without a reliable cursor, set
`sync.mode: upsert` (or `mirror`), `sync.incremental_strategy: diff`, and a
destination `upsert_key`. Postgres, Snowflake, Databricks, and BigQuery sources
materialize the full model under the profile's `managed_schema`, compare it to
the last successful baseline in warehouse SQL, and send only added/changed
rows. `sync.diff.hash_columns` is `all` by default or an explicit non-empty
column list. Removed keys can drive `sync.mirror.strategy: diff`. The baseline
advances only after a successful, non-dry-run, unlimited run; `--limit` never
promotes it. This opt-in strategy needs source-warehouse write privileges and
same-sync runs must not overlap.

**Upsert mode**: Semantic alias for `mode: full` when `upsert_key` is set. Makes YAML intent explicit.
- Set `sync.mode: upsert` — behaves identically to `mode: full`

**Replace mode**: Rebuild the destination table from the full source snapshot.
- Set `sync.mode: replace`
- `upsert_key` is not required (no conflict resolution needed)
- Useful for junction/mapping tables where deleted source rows must be removed from destination
- Supported by Postgres, MySQL, ClickHouse, Snowflake, Databricks, BigQuery, SQL
  Server, and DuckDB. SQL Server's truncate strategy commits batches
  independently;
  its swap strategy keeps the original table until finalize-time cutover and is
  limited to plain tables whose metadata would not be lost. DuckDB's truncate strategy stages all batches in a temporary
  session table and commits one target DELETE + INSERT only after complete
  extraction; the target relation is never dropped or renamed.
- `replace_strategy: swap` uses a staging/shadow table for an atomic cutover
  on supported warehouse destinations, including SQL Server for plain targets.
  DuckDB does not support it.

**Mirror mode** (#340 — v0.7.7): Upsert every source row, then DELETE destination rows whose `upsert_key` tuple was not observed in the source — application-side differential delete. Lighter than `replace` (no TRUNCATE / re-insert), heavier than `upsert` (extra DELETE pass).
- Set `sync.mode: mirror`
- `destination.upsert_key` is **required** (used to identify which rows to DELETE)
- Supported destinations: Postgres, MySQL, ClickHouse, Snowflake, Databricks,
  and BigQuery.
- **`strategy: destination` (default):** compares with the destination and is
  correct when drt owns the whole target. `scope: [parent_id]` can narrow
  deletes to parents observed in this run.
- **`strategy: tracked`:** deletes only rows drt previously synced, using
  `_drt_synced_keys`; safe for co-written tables. It can be combined with
  `scope` on Postgres, MySQL, Snowflake, ClickHouse, and Databricks, but is
  unsupported on BigQuery and SQL Server.
- **`strategy: diff`:** deletes exactly the removal keys produced by
  `incremental_strategy: diff`; supported on every mirror-capable SQL
  destination except SQL Server. It requires that incremental strategy and
  rejects `scope` because the source removal set is already exact.
- Safety: if the source produces no batches with records, the DELETE is skipped — a transient empty source can't wipe the destination

### Managed bookkeeping and shared state

Postgres, Snowflake, Databricks, and BigQuery source profiles expose
`managed_schema` (default `_drt`). It is a schema/dataset owned by drt for
opt-in bookkeeping such as snapshot-diff baselines and warehouse-backed
state; it does not change how `model:` SQL resolves tables. Operators may let
drt create its tables or pre-provision them and grant only table-level access.

At project level, `state.backend: warehouse` plus `connection_profile` stores
run state, history, and the DLQ as `_drt_runs`, `_drt_history`, and `_drt_dlq`
under that profile's `managed_schema`. All four warehouses above are
supported. Postgres additionally supports `state.idempotency` and
`state.audit_trail`; those two capabilities fail loudly on the other three.

Secrets can remain outside env vars: any `*_env` field can name an
`aws-sm://`, `gcp-sm://`, or `vault://` provider URI (with the matching
optional extra). Resolution order is explicit YAML, environment, local
secrets file, then provider URI.

### Model Reference

The `model` field in a sync can be:
- `ref('table_name')` — expands to `SELECT * FROM <dataset>.<table_name>`
- Raw SQL — `SELECT id, email FROM analytics.users WHERE active = true`
- drt checks `syncs/models/<name>.sql` first; if found, uses that file's content

### Jinja2 Templates

Destination configs support Jinja2 templating with `{{ row.<field> }}`:

```yaml
body_template: |
  {"text": "New user: {{ row.name }} ({{ row.email }})"}
```

The `row` variable contains all columns from the current record as a dict.

### Error Handling

- `on_error: fail` (default) — stop the entire sync on first failure
- `on_error: skip` — log the error, continue with remaining records

### Rate Limiting

```yaml
sync:
  rate_limit:
    requests_per_second: 10  # default: 10
```

### Retry

```yaml
sync:
  retry:
    max_attempts: 3           # default: 3
    initial_backoff: 1.0      # seconds
    backoff_multiplier: 2.0   # exponential: 1s, 2s, 4s...
    max_backoff: 60.0         # cap at 60s
    retryable_status_codes: [429, 500, 502, 503, 504]
```

## State File

`.drt/state.json` stores the result of the last run per sync:

```json
{
  "notify_slack": {
    "sync_name": "notify_slack",
    "last_run_at": "2026-03-30T12:00:00",
    "records_synced": 42,
    "status": "success",
    "last_cursor_value": "2026-03-30T11:59:00"
  }
}
```
