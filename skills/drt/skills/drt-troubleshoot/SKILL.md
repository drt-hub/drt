---
name: drt-troubleshoot
description: >
  Walk a drt setup through a full top-to-bottom diagnostic checklist when
  something is off but the failing layer isn't obvious. Use this when a user
  says "drt isn't working", a sync silently does nothing, results look wrong,
  or they want to verify a fresh setup end-to-end — broader than /drt-debug,
  which fixes a specific known error.
---

Systematically isolate which layer of a drt setup is failing, then hand off
the specific fix.

`/drt-debug` is reactive — the user has an error message and wants it fixed.
`/drt-troubleshoot` is for when the symptom is vague ("nothing happens",
"the data looks wrong", "I just set this up and want to confirm it works").
Walk the layers **top to bottom**, confirming each one is green before
moving on. The first layer that fails is where the problem lives — stop
there and fix it (or invoke `/drt-debug` for a known error pattern).

## The checklist

Run these in order. Each step has a "✅ green when" condition — only proceed
to the next step once the current one is green.

### 1. Environment

```bash
drt doctor
```

Checks Python version, the `~/.drt/profiles.yml` file, the active
`drt_project.yml`, installed extras, and common env-var gotchas (v0.7+).

- **✅ green when:** every line is ✅ (extras you don't use can be ❌ — only
  the ones your source/destination need must be installed).
- **🔴 common failures:** missing `drt-core[<extra>]` for your connector;
  `~/.drt/profiles.yml` not found (run `drt init`); wrong Python (<3.10).

### 2. Profile + credentials

```bash
drt profile list                 # confirm the profile in drt_project.yml exists
drt profile show <name>          # inspect it (secrets masked)
echo "$YOUR_PASSWORD_ENV"        # confirm the referenced env vars are actually set
drt plugins list                 # installed extensions and isolated load failures
```

- **✅ green when:** the profile named in `drt_project.yml` exists in
  `profiles.yml`, and every `${VAR}` / `*_env` it references resolves to a
  non-empty value in the shell.
- **🔴 common failures:** profile name mismatch (`drt run --profile <name>`
  or `DRT_PROFILE` to override); env var unset or exported in a different
  shell; secret hardcoded in YAML instead of an env reference (`drt validate`
  flags this since v0.7.5).
- **Secret-provider URIs:** `aws-sm://`, `gcp-sm://`, and `vault://` values in
  `*_env` fields are provider references, not shell variables. Check the
  matching optional extra plus IAM/path when one does not resolve.

### 3. Connectivity

```bash
drt profile test <name>          # round-trip the SOURCE connection (SELECT 1)
drt validate                     # also surfaces connection issues where supported
```

`drt profile test` is the cheapest way to separate "can't reach the
warehouse" from "the data is wrong" — it runs a real connection check against
the source. For the destination side, `drt validate` exercises a live
connection where supported; otherwise a one-off manual check works (`psql` /
`curl -X POST <url>` / the warehouse console).

- **✅ green when:** the source warehouse and the destination both accept a
  connection with the configured credentials.
- **🔴 common failures:** wrong host/port/account; firewall / VPN; expired
  token; for BigQuery, `GOOGLE_APPLICATION_CREDENTIALS` unset or pointing at
  a stale keyfile; for non-US BigQuery datasets, a missing `location`.

### 4. Config validity

```bash
drt validate                     # JSON-Schema + semantic checks on every sync YAML
drt list                         # confirm your sync is actually discovered
```

- **✅ green when:** `drt validate` reports 0 errors and `drt list` shows the
  sync you expect.
- **🔴 common failures:** sync file outside `syncs/`; YAML indentation; a
  `model: ref('table')` pointing at a table that doesn't exist; an
  `upsert`/`mirror` mode without the required `upsert_key`; deprecation
  warnings (v0.7.2+) that will become errors.
- **Managed features:** `incremental_strategy: diff` requires
  `mode: upsert|mirror`, no `cursor_field`, a destination `upsert_key`, and a
  Postgres/Snowflake/Databricks/BigQuery source. `state.backend: warehouse`
  requires `connection_profile`; both use that profile's `managed_schema`.

### 5. Dry run (the data preview)

```bash
drt run --select <name> --dry-run            # config parses, rows extract, nothing is written
drt run --select <name> --dry-run --diff     # record-level preview for queryable destinations (v0.7.1+)
drt run --select <name> --dry-run --diff --diff-fields id,score # display-only field filter; keys stay visible
```

This is the single most useful step for "the sync runs but the data looks
wrong" — it shows exactly what would be written without touching the
destination.

For sparse records, omission is meaningful: an upsert preserves a missing
field, replace displays `<default>`, and append-only output is labelled INSERT.
An explicit null remains a real null write (#1138).

- **✅ green when:** the row count is what you expect and the previewed
  records / `--diff` look correct.
- **🔴 common failures:** 0 rows (the source query / `model` filters
  everything out, or `mode: incremental` already consumed the watermark —
  inspect it with `drt state show <name>`, which also covers remote
  watermark backends; for a legacy/ad-hoc one-bound recovery probe use
  `--cursor-value` (refused when `sync.backfill` is configured), or start over
  with `drt run --full-refresh` when the stored cursor is wrong rather than
  merely advanced, v0.8.4+); `{{ row.field }}`
  referencing a column the source doesn't return (use `tojson_safe` for
  datetime/Decimal/UUID, v0.7.6+); wrong column names in the template.
- **Snapshot diff:** the first run correctly emits every row because no
  baseline exists. Later runs still materialize the full model but emit only
  added/changed rows. Confirm create/write/drop access to `managed_schema`,
  prevent same-sync overlap, and remember `--limit` leaves the baseline
  unchanged.

### 6. First real run

```bash
drt run --select <name> --limit 10           # sampled real send (#774) — load ≤10 rows, eyeball the destination
drt run --select <name> --verbose            # row-level error detail
drt status                                   # what actually happened
drt status --output json                     # machine-readable, for CI
```

`--limit N` really loads at most N rows (Census/Hightouch "test with sample
records"), so you can inspect them in the destination UI before opening the
tap. The watermark never advances on a sampled run, and it's refused for
`mode: mirror` / `replace` (a sampled mirror would delete the rows it skipped).
For a snapshot-diff upsert, the snapshot baseline also never advances on a
limited run.
When verifying a whole project, add `--fail-fast` (#775) so a systemic failure
(expired credential, warehouse down) stops after the first sync instead of
burning quota — skipped syncs report `status: "skipped"` in `--output json`.

- **✅ green when:** `result.success` equals the dry-run row count and
  `result.failed` is 0.
- **🔴 common failures:** rate limit (429 — lower `rate_limit.requests_per_second`;
  HubSpot max 9/s, GitHub Actions 5/s); per-row auth/permission errors
  (`on_error: skip` to see the full failure count instead of stopping at the
  first); partial success where some rows fail validation downstream.
- **Staged Upload 429s:** set `destination.rate_limit_key` to the stable,
  non-secret quota identity when one vendor quota spans several hosts or
  separate accounts share one host.
- **Google Sheets `column mismatch`:** the first batch fixes the positional
  column union. Normalize sparse records or raise `sync.batch_size` so a
  later-only field appears in batch one; missing known fields become blanks.
- **Recovering partial failures:** enable the dead letter queue
  (`sync.dlq.enabled: true` + `on_error: skip`, v0.7.9+) so failed records
  persist to `.drt/dlq/<sync>.jsonl` instead of being dropped. `drt status`
  shows the queue depth; `drt retry <sync>` re-sends just the failures once
  you've fixed the root cause. See `docs/guides/dead-letter-queue.md`.
- **`drt retry` refuses `sync.mode: replace` (v1.4.3+):** a replay would empty
  the table and load only the failed rows. Reload everything with
  `drt run --select <sync>`, then discard the queue with
  `drt retry <sync> --clear`. Versions up to 1.4.2 do not refuse and can delete
  delivered rows, so never retry a replace sync there.
- **Delivery unknown:** a row error that says delivery is unknown means the
  destination may already have accepted the create. Search the destination
  before replaying that DLQ row; do not blindly run `drt retry`. The default
  `destination.retry_creates: false` prevents an automatic second attempt after
  an ambiguous create; it does not prevent an explicit `drt retry` DLQ replay.
  Set it to `true` only as an explicit duplicate-risk opt-in. Use the
  per-destination table in
  `docs/guides/retry-safety.md` to classify the write as blind, keyed, or
  reconcilable.
- **Re-running whole syncs that failed:** `drt retry` replays *records* from
  the DLQ; `drt run --failed` (#773) re-runs the *syncs* whose last status
  wasn't `success` — the sync-level recovery loop after you've fixed config.
  It exits 0 (with a note) when nothing failed, so it's safe in CI.
- **Noticing degradation before it's an incident:** a DLQ that keeps growing,
  a creeping row-error rate, or a source that silently returns nothing are all
  *successful* runs, so `alerts.on_failure` never fires. `alerts.on_degraded`
  (v0.8.3+) adds thresholds on `dlq_depth`, `row_errors_pct`,
  `duration_seconds`, and `rows_extracted` (`{eq: 0}` catches the empty
  source) — e.g. `dlq_depth: {gt: 100}` pages once the backlog outgrows what
  a single `drt retry` will clear. `--output json` reports which conditions
  tripped in `conditions_tripped`, so CI can gate on it without a paging
  target. See `docs/guides/alerts.md`.

### 7. Post-sync correctness

```bash
drt test --select <name>                     # freshness / unique / accepted_values tests, if defined
drt test --unit --select <name>              # offline unit_tests fixtures through transforms
```

- **✅ green when:** all declared tests pass (or there are none — that's not a
  failure, just no assertions).
- **🔴 common failures:** the sync reported success but downstream `unique` /
  `freshness` tests fail — the data moved but isn't what was expected. This
  usually points back to the source query (step 5), not the sync itself.
- **Run artifact:** CI can inspect `target/drt/run_results.json` even when the
  console used text mode. It omits raw exception text and is not written for a
  preflight failure before sync selection; `--target-path` relocates it.

## When you've found the failing layer

- **A specific error message** → switch to `/drt-debug` for the known-pattern
  fix.
- **Silent / wrong-data** → the dry-run step (5) almost always localises it;
  fix the source query or template and re-run the checklist from step 5.
- **Still stuck after the checklist** → capture `drt doctor`, the sync YAML,
  `drt_project.yml`, and `drt run --verbose --output json` output, and open a
  discussion / issue with that bundle.

## Reference

- `docs/llm/CONTEXT.md` — architecture and key concepts
- `docs/llm/API_REFERENCE.md` — all config fields
- `docs/connectors/` — per-connector auth, sync modes, and gotchas
- `/drt-debug` — the companion skill for fixing a specific error once this
  checklist has localised it

## Windowed backfill rollout

`sync.backfill: {window, start, end?}` is only for `mode: incremental` cursor syncs using a non-empty `destination.upsert_key` and the proven keyed merge/upsert backfill capability on PostgreSQL, MySQL, Snowflake, Databricks, or BigQuery; Snowflake, Databricks, and BigQuery also require `destination.mode: merge`. It is not for `incremental_strategy: diff`, blind/API/message/file destinations, or unsupported connectors. It executes only through `drt run` and MCP `drt_run_sync`. Dry-run/diff, `--limit`, `--cursor-value`, `--full-refresh`, build, serve, library calls, Airflow/Prefect/Dagster, test, plan/apply, exact replay, and retry are unsupported and must be reported as refusals, not workarounds. Use `drt state reset`, never hand-edit checkpoint files; same-sync concurrent runs and downgrading against backfill-written state are unsupported.
