# Examples

Ready-to-run drt configurations. Each directory is a self-contained project.

| Example | Source | Destination | Notes |
|---|---|---|---|
| [fan-out](./fan-out/) | SQLite | Two local files | **Multi-destination pattern** — one model, independently named syncs, shared tag, zero credentials |
| [review-demo](./review-demo/) | DuckDB | PostgreSQL | **Plan/apply showcase** — local CRM, guards, no cloud credentials |
| [quickstart](./quickstart/) | DuckDB | httpbin.org/post | **Start here** — zero external credentials |
| [duckdb_parquet_to_file](./duckdb_parquet_to_file/) | DuckDB + local Parquet | JSONL file | **Offline Parquet example** — optional AI config; S3 boundary documented |
| [ai_enrich_dry_run](./ai_enrich_dry_run/) | DuckDB | JSONL file | AI prompt/token preview with spend guards; a real run needs `ANTHROPIC_API_KEY` |
| [ai_table_narrative](./ai_table_narrative/) | DuckDB | DuckDB | SQL rollup → one AI explanation; keyed merge and `skip_unchanged` |
| [ai_approval_gate](./ai_approval_gate/) | DuckDB | DuckDB | Two-sync review gate: enrich into JSON, then deliver only an approved value |
| [duckdb_ai_lookups](./duckdb_ai_lookups/) | DuckDB | DuckDB | Static read-only AI lookup joins; validate and dry-run without an API key |
| [pre_extract_hook](./pre_extract_hook/) | DuckDB | JSONL file | Refresh a DuckDB table in `sync.hooks.pre_extract` before extraction |
| [duckdb_to_duckdb_merge](./duckdb_to_duckdb_merge/) | DuckDB | DuckDB | Local keyed merge into a pre-created table; zero external credentials |
| [sqlserver_merge](./sqlserver_merge/) | DuckDB | SQL Server | Keyed merge; requires a SQL Server instance and env-var credentials |
| [duckdb_to_slack](./duckdb_to_slack/) | DuckDB | Slack | Requires `SLACK_WEBHOOK_URL` |
| [notify_slack](./notify_slack/) | DuckDB | Slack | Alert-style notification pattern |
| [bigquery_to_hubspot](./bigquery_to_hubspot/) | BigQuery | HubSpot | Requires GCP + HubSpot credentials |
| [bigquery_to_github_actions](./bigquery_to_github_actions/) | BigQuery | GitHub Actions | Incremental dispatch with a reconciliation sweep |
| [duckdb_to_google_sheets](./duckdb_to_google_sheets/) | DuckDB | Google Sheets | Requires GCP service account |
| [sqlite_to_google_sheets](./sqlite_to_google_sheets/) | SQLite | Google Sheets | Requires GCP service account |
| [postgres_to_slack](./postgres_to_slack/) | PostgreSQL | Slack | Incremental sync, requires `SLACK_WEBHOOK_URL` |

Start with `quickstart/` if you are new to drt — it requires no cloud accounts and
runs end-to-end in about 5 minutes.
