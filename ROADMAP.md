# Roadmap

> **SSoT for upcoming releases.** For shipped releases, see [CHANGELOG.md](CHANGELOG.md) and [GitHub Releases](https://github.com/drt-hub/drt/releases). For issue-level tracking, see each version's [milestone](https://github.com/drt-hub/drt/milestones).

Targets are indicative, not guarantees. Scope may shift between versions — when that happens, this file is updated first and issues are re-labeled to match.

---

## v0.7 — Production Ready ✅ Shipped 2026-05-06

Released as **v0.7.0** on 2026-05-06. See [CHANGELOG.md](CHANGELOG.md#070---2026-05-06) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.0) for the full feature list.

Tail items continue in [v0.7.1](#v071--production-ready-follow-up--shipped-2026-05-07) below.

---

## v0.7.1 — Production Ready Follow-up ✅ Shipped 2026-05-07

Released as **v0.7.1** on 2026-05-07. See [CHANGELOG.md](CHANGELOG.md#071---2026-05-07) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.1) for the full feature list.

Tail items continue in [v0.7.2](#v072--production-ready-follow-up-2--shipped-2026-05-11) below.

---

## v0.7.2 — Production Ready Follow-up #2 ✅ Shipped 2026-05-11

Released as **v0.7.2** on 2026-05-11. See [CHANGELOG.md](CHANGELOG.md#072---2026-05-11) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.2) for the full feature list.

Followup items continue in their own issues (#482 telemetry retention cleanup, #483 swap-path psycopg2.sql migration).

---

## v0.7.3 — Postgres Patch ✅ Shipped 2026-05-17

Released as **v0.7.3** on 2026-05-17. See [CHANGELOG.md](CHANGELOG.md#073---2026-05-17) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.3) for the full feature list.

Strict patch release — cherry-pick of PR #498 (Postgres schema-qualified `Identifier()` composition fix, closing #442) on top of the v0.7.2 line. No new features, no breaking changes. v0.8 work continues in parallel.

---

## v0.7.4 — MySQL Patch ✅ Shipped 2026-05-23

Released as **v0.7.4** on 2026-05-23. See [CHANGELOG.md](CHANGELOG.md#074---2026-05-23) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.4) for the full feature list.

Strict patch release — cherry-pick of PR #514 (MySQL `_quote_ident` applied across all SQL paths, closing #511) on top of the v0.7.3 release line. MySQL counterpart to the Postgres `Identifier()` fix that shipped in v0.7.3. PR #514 originally landed on `main` two days after the v0.7.3 tag, so the wheel published as `drt-core==0.7.3` did **not** contain it; v0.7.4 is the release that actually delivers the fix. No new features, no breaking changes. v0.8 work continues in parallel.

---

## v0.7.5 — Production Ready follow-up #3 + Tech Foundation Hardening ✅ Shipped 2026-05-25

Released as **v0.7.5** on 2026-05-25. See [CHANGELOG.md](CHANGELOG.md#075---2026-05-25) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.5) for the full feature list.

Closes the **Tech Foundation Hardening epic** ([#538](https://github.com/drt-hub/drt/issues/538), 11 child issues): CI nightly + publish gate + CodeQL + pip-audit + SBOM, DuckDB E2E harness + boundary tests, `ErrorFormatter` / `--detailed` / `--template` UX, plus load-bearing refactors (`SyncObserver` engine seam, destinations serializer + config base class consolidation, `cli/main.py` split Phase 1). Also ships the accumulated work since v0.7.4 — REST API source polish, sync catalog (#499 P1+P2), MCP test tool, OTel Phase 1 config, hardcoded secret detection, lookup ambiguity warning, orphan shadow cleanup, `drt init` "Next steps:" block. No new connectors, no breaking changes — drop-in upgrade from v0.7.2 / v0.7.3 / v0.7.4.

---

## v0.8.3 — Diff Polish ✅ Shipped 2026-07-27

Released as **v0.8.3** on 2026-07-27. See [CHANGELOG.md](CHANGELOG.md#083---2026-07-27) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.8.3) for the full feature list.

**Theme: seeing what a run will do — and what it quietly did.** `--dry-run --diff` now previews the **mirror `DELETE` pass** ([#693](https://github.com/drt-hub/drt/issues/693)) across all three strategies, read-only and labelled distinctly from a replace-mode rebuild — previously the destructive half of a `mode: mirror` sync was invisible until it ran. The same preview got cheaper: the destination lookup batches by source primary keys instead of scanning the whole table ([#470](https://github.com/drt-hub/drt/issues/470)). **`alerts.on_degraded`** ([#784](https://github.com/drt-hub/drt/issues/784)) adds thresholds on the failure modes that *succeed* (creeping error rate, SLA breach, empty source, growing DLQ), and **`drt test`** gains custom SQL `query` tests, `severity: warn`, and `--store-failures` ([#779](https://github.com/drt-hub/drt/issues/779)). Internally the Postgres/MySQL destinations shed their duplicated orchestration into a shared base ([#719](https://github.com/drt-hub/drt/issues/719), closed) and the MCP server / `schema.py` / `run.py` were split along the same lines ([#723](https://github.com/drt-hub/drt/issues/723)). No breaking changes — drop-in upgrade from v0.8.2.

*Deferred, still open:* `--diff-fields` (#471) and API-based SaaS diff (#472) remain feedback-gated parking spots; Delta/Iceberg predicate pushdown (#679) is a source-side perf item tracked separately.

---

## v0.8.2 — Navigable docs hosting (single-object `--inline`) ✅ Shipped 2026-07-21

Released as **v0.8.2** on 2026-07-21. See [CHANGELOG.md](CHANGELOG.md#082---2026-07-21) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.8.2) for the full feature list.

**A focused follow-up completing v0.8.1's `--inline` ([#818](https://github.com/drt-hub/drt/issues/818)).** v0.8.1 made each `drt docs` page self-contained (fixing *styling* on an authenticated GCS / S3 object URL) but left the site multi-object, so navigation still dead-ended — a per-object authenticated viewer isn't a web server and the relative inter-object links break. `drt docs generate --inline` now emits the **entire catalog as one navigable HTML object** ([#821](https://github.com/drt-hub/drt/issues/821), the Elementary single-file model): overview, DAG, and every sync / source / destination / tag become `<section>`s with in-page `#hash` navigation, so it both renders *and* navigates from a single authenticated object URL — zero sub-resource and zero inter-object requests. Per-page display byte-identical to the default multi-file output (unchanged). No breaking changes — drop-in upgrade from v0.8.1.

---

## v0.8.1 — Reverse-ETL activation (`match_policy`) + docs hosting + hardening ✅ Shipped 2026-07-21

Released as **v0.8.1** on 2026-07-21. See [CHANGELOG.md](CHANGELOG.md#081---2026-07-21) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.8.1) for the full feature list.

**A follow-up release on the v0.8.0 line, themed around reverse-ETL activation semantics.** **`sync.match_policy`** ([#757](https://github.com/drt-hub/drt/issues/757)) brings Census/Hightouch-style `update_only` / `create_only` to the upsert write path — touch only rows a CRM already has (enrichment, no junk contacts) or only insert new ones (seed once, never overwrite) — shipping on **Postgres** (clean `rowcount` skip detection) and **HubSpot** (POST-409 / PATCH-404), with match-policy skips named via a new `SyncResult.skipped_no_match` counter surfaced in `drt run` and `--output json`. **`drt docs generate --inline`** ([#818](https://github.com/drt-hub/drt/issues/818)) emits self-contained HTML (CSS/JS inlined, no `assets/`) so the catalog renders on an authenticated object store (GCS `storage.cloud.google.com` / S3 presigned URLs) where per-object auth 401s relative asset fetches — display byte-identical to the default multi-file output. **Manifest schema v2** ([#698](https://github.com/drt-hub/drt/issues/698)) carries per-sync run history, declared column facts (`field_mappings` + `mask`), and DLQ depth, with embedded error text redacted by default. Plus hardening: tracked mirror pre-provisions its `_drt_synced_keys` state table without a `CREATE` grant ([#695](https://github.com/drt-hub/drt/issues/695)), and HTTP retries honour the server's `Retry-After` header ([#769](https://github.com/drt-hub/drt/issues/769)). No breaking changes — drop-in upgrade from v0.8.0.

---

## v0.8.0 — `drt docs` site + developer-experience pull-in wave ✅ Shipped 2026-07-17

Released as **v0.8.0** on 2026-07-17. See [CHANGELOG.md](CHANGELOG.md#080---2026-07-17) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.8.0) for the full feature list.

**The release gate was the `drt docs` site** ([#499](https://github.com/drt-hub/drt/issues/499)), and it reaches its designed form: the static HTML catalog gains an ownership-zone lineage DAG rendered as **static SVG** from a deterministic layout engine ([#701](https://github.com/drt-hub/drt/issues/701)/[#796](https://github.com/drt-hub/drt/pull/796), replacing runtime Mermaid), a single-`:root` token design system with light/dark theming and connector badges ([#704](https://github.com/drt-hub/drt/pull/704)), empty/error states ([#751](https://github.com/drt-hub/drt/pull/751)), an as-written YAML tab ([#752](https://github.com/drt-hub/drt/pull/752)), an a11y/finishing pass ([#753](https://github.com/drt-hub/drt/pull/753)), **byte-identical regeneration** for diffability ([#697](https://github.com/drt-hub/drt/issues/697)), and two architecture ADRs under `docs/adr/` ([#500](https://github.com/drt-hub/drt/issues/500)). It is **security-hardened by default** ([#696](https://github.com/drt-hub/drt/issues/696)): destination labels and node ids no longer leak endpoints / phone numbers / emails / bucket names into a hosted site — the first hash-of-`describe()` node-id design was caught brute-forceable in review and replaced with safe-label-derived ids; MCP's `drt_get_manifest` inherits the safe default with a `full_labels` opt-in ([#807](https://github.com/drt-hub/drt/pull/807)). Alongside it, a wave of **dbt/dlt-familiar developer experience**: project `vars:` + `{{ var('name') }}` + `--vars` ([#783](https://github.com/drt-hub/drt/issues/783)), `drt build` (run + test in one pass, [#777](https://github.com/drt-hub/drt/issues/777)), `--fail-fast` / `--limit` / `--failed` on `drt run` ([#775](https://github.com/drt-hub/drt/issues/775)/[#774](https://github.com/drt-hub/drt/issues/774)/[#773](https://github.com/drt-hub/drt/issues/773)), dbt-style selection v2 (globs, `--exclude`, `destination:`, [#771](https://github.com/drt-hub/drt/issues/771)), incremental REST API extraction ([#767](https://github.com/drt-hub/drt/issues/767)), late-arrival `watermark.lag` ([#759](https://github.com/drt-hub/drt/issues/759)), and `drt deploy github-actions` scaffolding ([#785](https://github.com/drt-hub/drt/issues/785)). Config internals were split for maintainability (`models.py` → destination/sync-option modules [#798](https://github.com/drt-hub/drt/pull/798); profiles → `profiles.py` [#799](https://github.com/drt-hub/drt/pull/799)), and CI hardened so the full matrix runs on every PR ([#801](https://github.com/drt-hub/drt/issues/801)). No breaking changes — drop-in upgrade from v0.7.11.

---

## v0.7.11 — Databricks write fix + native paramstyle, docs-site engine, real-warehouse validation ✅ Shipped 2026-07-10

Released as **v0.7.11** on 2026-07-10. See [CHANGELOG.md](CHANGELOG.md#0711---2026-07-10) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.11) for the full feature list.

**The urgency lever is Databricks**: v0.7.10 wheels break every parameterised Databricks write on databricks-sql-connector >=3.0 (native paramstyle forwards `%s` unexpanded, [#706](https://github.com/drt-hub/drt/issues/706)), and this release ships both the interim fix and the forward migration to native `?` markers with a staging anti-join for mirror deletes ([#707](https://github.com/drt-hub/drt/issues/707)). **Snowflake key-pair authentication** (`private_key_env`, [#737](https://github.com/drt-hub/drt/issues/737)) lands just in time — new Snowflake accounts enforce MFA on password sign-ins (hit live on the org smoke account), and a `TYPE = SERVICE` user with an RSA key pair is the sanctioned programmatic path. Databricks writes are also **batched into multi-row `VALUES` chunks** ([#734](https://github.com/drt-hub/drt/issues/734)) — a 127–255× round-trip reduction that the 300-key mirror probe motivated. It also finally puts `drt docs generate --format html` ([#510](https://github.com/drt-hub/drt/issues/510)) in a published wheel (it missed the v0.7.10 tag — [#715](https://github.com/drt-hub/drt/issues/715)), joined by the docs-site UI follow-ups ([#704](https://github.com/drt-hub/drt/pull/704)) and the deterministic DAG layout engine ([#713](https://github.com/drt-hub/drt/pull/713)). MCP reaches CLI parity — DLQ/retry, docs manifest, profile diagnostics ([#718](https://github.com/drt-hub/drt/issues/718)); schema-aware serialization gains its Databricks STRUCT/ARRAY/MAP/VARIANT leg ([#317](https://github.com/drt-hub/drt/issues/317) via [#680](https://github.com/drt-hub/drt/pull/680)); and the [#654](https://github.com/drt-hub/drt/issues/654) real-warehouse smoke epic closes with Snowflake / Databricks / BigQuery all live-validated (both mirror legs included), plus provisioning scripts, runbook, and a daily cost digest ([#738](https://github.com/drt-hub/drt/pull/738)). README modernised + Japanese i18n retired ([#712](https://github.com/drt-hub/drt/pull/712)); destination-layer dedup tranches ([#719](https://github.com/drt-hub/drt/issues/719)/[#722](https://github.com/drt-hub/drt/issues/722)). No breaking changes — drop-in upgrade from v0.7.10.

---

## v0.7.10 — Co-writer-safe mirror + lakehouse sources + PII masking ✅ Shipped 2026-07-02

Released as **v0.7.10** on 2026-07-02. See [CHANGELOG.md](CHANGELOG.md#0710---2026-07-02) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.10) for the full feature list.

**Mirror grows co-writer-safe delete semantics — the biggest correctness gap vs the SaaS tools closes.** `sync.mirror.strategy: tracked` ([#686](https://github.com/drt-hub/drt/issues/686)) adopts Census/Hightouch semantics: deletions are computed against the keys drt itself previously synced (drt-managed `_drt_synced_keys` state table in the destination, first-run baseline, lost-state re-baseline), so `mode: mirror` is finally safe on operational tables the application also writes to. `sync.mirror.scope` ([#687](https://github.com/drt-hub/drt/issues/687)) adds the stateless variant for 1:N parent/child regeneration — deletes restricted to parents observed in the run. Both Postgres + MySQL first (#317-style phasing). Sources: **Delta Lake + Apache Iceberg** ([#172](https://github.com/drt-hub/drt/issues/172) / [#173](https://github.com/drt-hub/drt/issues/173)) read lakehouse tables from local / S3 / GCS. Engine: **PII masking** `sync.mask` ([#427](https://github.com/drt-hub/drt/issues/427)) with hash / redact / truncate ([#660](https://github.com/drt-hub/drt/issues/660)). Correctness: **#317 Layer 3 schema-aware serialization** lands for Postgres / MySQL (INFORMATION_SCHEMA introspection) and Snowflake (`PARSE_JSON`); Databricks leg in flight ([#680](https://github.com/drt-hub/drt/pull/680)). Destinations: **Klaviyo** ([#418](https://github.com/drt-hub/drt/issues/418)) + **Airtable** ([#419](https://github.com/drt-hub/drt/issues/419)). Growth-adjacent: **VS Code extension** ([#293](https://github.com/drt-hub/drt/issues/293)) with bundled-schema drift CI guard, refreshed Quickstart GIF ([#377](https://github.com/drt-hub/drt/issues/377)), official site + X badges, first Japanese doc under `docs/` ([#95](https://github.com/drt-hub/drt/issues/95)) + weekly i18n staleness audit. Hardening: `~/.drt` credentials `0o600` ([#650](https://github.com/drt-hub/drt/issues/650)), OTel Phase 3 engine spans + batch export, gated real-warehouse smoke harness ([#674](https://github.com/drt-hub/drt/issues/674)), `drt destinations` 9-connector listing fix. No breaking changes — drop-in upgrade from v0.7.9.

---

## v0.7.9 — Cloud Destinations land + Dead Letter Queue + `drt profile` ✅ Shipped 2026-06-17

Released as **v0.7.9** on 2026-06-17. See [CHANGELOG.md](CHANGELOG.md#079---2026-06-17) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.9) for the full feature list.

**The largest accumulation since v0.7.0 — the v0.8 "Cloud Destinations" half lands early on the 0.7 line.** Six new destinations: **Amazon S3** ([#168](https://github.com/drt-hub/drt/issues/168)), **Google Cloud Storage** ([#169](https://github.com/drt-hub/drt/issues/169)), **Azure Blob Storage** ([#170](https://github.com/drt-hub/drt/issues/170)) (csv/json/jsonl/parquet + gzip, on a shared blob serialiser), **Databricks Delta Lake** ([#167](https://github.com/drt-hub/drt/issues/167)), **BigQuery** ([#165](https://github.com/drt-hub/drt/issues/165) — the oldest open connector request, building on [@PFCAaron12](https://github.com/PFCAaron12)'s [#584](https://github.com/drt-hub/drt/pull/584)), and **Elasticsearch / OpenSearch** ([#420](https://github.com/drt-hub/drt/issues/420)). Reliability: the **Dead Letter Queue** + `drt retry` ([#278](https://github.com/drt-hub/drt/issues/278)) persists per-record failures for replay. CLI: **`drt profile`** ([#423](https://github.com/drt-hub/drt/issues/423)) manages credential profiles. Engine: **`sync.mode: replace`** (truncate + zero-downtime swap) on Snowflake ([#434](https://github.com/drt-hub/drt/issues/434)) and Databricks ([#643](https://github.com/drt-hub/drt/issues/643)), **`sync.field_mappings`** declarative column renaming ([#415](https://github.com/drt-hub/drt/issues/415)), and Snowflake made fully queryable for `--diff` / `lookups` / `drt test` ([#468](https://github.com/drt-hub/drt/issues/468)). Tooling/hygiene: a state-based **docs/skills/MCP drift audit** + weekly workflow (connector-docs backlog now burned to **zero**), MCP server catch-up (`drt_doctor` + `compute_diff` parity), OpenTelemetry Phase 2 (NoOpTracer global provider, [#531](https://github.com/drt-hub/drt/issues/531)), and the **`/drt-troubleshoot`** skill ([#369](https://github.com/drt-hub/drt/issues/369)). No breaking changes — drop-in upgrade from v0.7.8. **v0.8.0 now reduces to the Growth / README push** (hero redesign, Quickstart GIF, blogs, Discord/X, VS Code extension) + the INFORMATION_SCHEMA correctness epic ([#317](https://github.com/drt-hub/drt/issues/317)).

---

## v0.7.8 — Mixpanel destination + ClickHouse identifier fix + empty-batch contract completion ✅ Shipped 2026-06-05

Released as **v0.7.8** on 2026-06-05. See [CHANGELOG.md](CHANGELOG.md#078---2026-06-05) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.8) for the full feature list.

**Community follow-up patch.** Two contributor PRs accumulated since v0.7.7 — a new **Mixpanel destination** ([#608](https://github.com/drt-hub/drt/pull/608) by [@Pawansingh3889](https://github.com/Pawansingh3889), people_set + import_events endpoints, EU residency, deterministic `$insert_id`, closes [#417](https://github.com/drt-hub/drt/issues/417)) and a **ClickHouse `_quote_ident` identifier fix** ([#610](https://github.com/drt-hub/drt/pull/610) by [@yodakanohoshi](https://github.com/yodakanohoshi)) that closes the ClickHouse leg of the qualified-identifier fix family alongside Postgres ([#498](https://github.com/drt-hub/drt/pull/498)) / MySQL ([#514](https://github.com/drt-hub/drt/pull/514)). The ClickHouse fix is the urgency lever — v0.7.7 users running `database.table` syntax hit a server-side `Code: 62` syntax error from `get_row_count`'s malformed identifier. Also completes the **empty-batch contract suite** ([#604](https://github.com/drt-hub/drt/pull/604)–[#606](https://github.com/drt-hub/drt/pull/606), 25 of 25 registered destinations) which surfaced a real bug in `staged_upload.finalize()` fixed in the same PR, ships user-facing **`sync.mode: mirror` documentation** ([#607](https://github.com/drt-hub/drt/pull/607)), the post-#608 Mixpanel wiring ([#609](https://github.com/drt-hub/drt/pull/609)), and i18n marker bump ([#603](https://github.com/drt-hub/drt/pull/603)). BigQuery destination is in flight ([#584](https://github.com/drt-hub/drt/pull/584)) and will trigger v0.7.9. No breaking changes — drop-in upgrade from v0.7.7. v0.8 Cloud Destinations work continues in parallel.

---

## v0.7.7 — `sync.mode: mirror` across SQL destinations ✅ Shipped 2026-06-01

Released as **v0.7.7** on 2026-06-01. See [CHANGELOG.md](CHANGELOG.md#077---2026-06-01) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.7) for the full feature list.

The first user-facing addition since v0.7.6 is the **`sync.mode: mirror`** differential-delete sync mode ([#340](https://github.com/drt-hub/drt/issues/340)), shipping in four landings across **Postgres (#596)**, **MySQL (#597)**, **ClickHouse (#598)**, and **Snowflake (#599)** — all four SQL destinations now upsert source rows and then DELETE destination rows whose `upsert_key` was not observed in the source, without the TRUNCATE / re-insert overhead of `replace` mode. BigQuery follows once the contributor PR #584 lands (then v0.7.8). Also lands the **`cli/main.py` split completion** — Phase 2b PR (a) + PR (b) + tighten finish the 1706 → 164 LOC split (-90%) begun in v0.7.5 — plus a `FakeSource` + destination contract test framework (#592–#595), a CI `check-changelog-required` guard (#590), a GCS storage import mypy fix (#588), and CI install line extension that unlocked ~102 silently-skipped SQL destination tests (raised total coverage 82.68 → 85.29). No breaking changes — drop-in upgrade from v0.7.6. v0.8 Cloud Destinations work continues in parallel.

---

## v0.7.6 — Small follow-up ✅ Shipped 2026-05-28

Released as **v0.7.6** on 2026-05-28. See [CHANGELOG.md](CHANGELOG.md#076---2026-05-28) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.7.6) for the full feature list.

Two additive features accumulated since v0.7.5 — a new **Amplitude destination** (#574, Identify API + HTTP V2 events API) and a new **`tojson_safe` Jinja2 filter** (#580 / PR #581) that unblocks `datetime` / `Decimal` / `UUID` columns flowing through REST API `body_template` rendering — plus a CLI `--log-format` typer-compatibility fix (#578), a follow-up retrofit of `ErrorFormatter` stage detection to an engine-emitted attribute (#571, supersedes the traceback-walk heuristic from #544), and Phase 2a of the `cli/main.py` split (#572, continues #565's Phase 1). No breaking changes — drop-in upgrade from v0.7.5. v0.8 work continues in parallel.

---

## v0.8 — Cloud Destinations & Growth

**Theme:** DWH/Lakehouse destinations + community growth push. Most of the original connector scope shipped early on the v0.7.x line — v0.8.0 releases the `drt docs` site plus a DX pull-in wave.

**Release gate:** the `drt docs` site epic (#499) — ADR (#500) · static pre-laid DAG (#701) · default-safe connection labels (#696) · byte-identical output (#697) · post-#677 design follow-ups (#702). The tag is cut when the docs experience is coherent end-to-end.

**Scope:**
- **Docs site (release gate)** — `drt docs` sync catalog & lineage UI (#499 / #500 / #701 / #696 / #697 / #702) — *`generate --format mermaid|json|html` shipped v0.7.5–v0.7.11*
- **DX pull-ins** *(from the 2026-07-10 dbt/dlt/competitor gap batch, #755–#786)* — `watermark.lag` (#759) · REST API source incremental (#767) · selection v2: glob / union / `--exclude` / `destination:`/`source:` (#771) · `drt run --failed` (#773) · `drt run --limit` (#774) · `--fail-fast` (#775) · `drt build` (#777) · `drt deploy github-actions` (#785)
- **Docs / skills debt** — skills freshness sweep (#717) · `sync.mask` documentation (#716)
- **Growth / README (non-blocking)** — hero section redesign (#281) · "Why OSS Reverse ETL" blog (#284) · production use case doc (#375) · Discord (#378, blocked on the server itself existing — #294) · X account link (#379) — these ride alongside the release and do **not** gate the tag; Reddit/HN launch (#289) stays opportunistic post-v0.8. Growth / GTM issues are **deliberately left without a milestone**: they are date-driven rather than release-gating, and milestoning them would keep a shipped version milestone permanently open. Track them via the `growth` / `gtm` title prefixes, or a dedicated non-version milestone if that ever becomes worth it
- **Shipped early on the v0.7.x line** — cloud destinations: BigQuery (#165) · Databricks Delta Lake (#167) · S3 (#168) · GCS (#169) · Azure Blob (#170) · Snowflake (#164) — sources: REST API (#422) · Delta Lake (#172) · Iceberg (#173) — reliability/correctness: DLQ (#278) · schema-aware serialization (#317) · `sync.mode: mirror` (#340) — ecosystem: GitHub Action (#292) · VS Code extension (#293) — dev tooling: FakeSource (#364) · `drt_run_test` (#368) · `/drt-troubleshoot` (#369) · `/drt-changelog` (#372) · validate connection test (#367)

**Out of scope:** Enterprise boundary (→ v0.9), Rust engine work (→ v1.x), diff polish (→ v0.8.3), warehouse hardening follow-ups (→ v0.8.4).

*Deferred, moved to v0.9:* dbt exposures export (#781) — the one DX pull-in that didn't ship with the v0.8.x line; re-milestoned 2026-08-06 so v0.8 can close.

**Target:** 2026-07 · **Progress:** [milestone/5](https://github.com/drt-hub/drt/milestone/5)

---

## v0.8.4 — Warehouse hardening & security ✅ Shipped 2026-08-03

Released as **v0.8.4** on 2026-08-03. See [CHANGELOG.md](CHANGELOG.md#084---2026-08-03) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.8.4) for the full feature list.

**Theme: the warehouse legs go fast, safe, and fully symmetrical.** Mirror symmetry closes out in full: `strategy: tracked` + `scope` composition, and the SQL-JOIN state diff that replaces a Python-side full read of `_drt_synced_keys` ([#692](https://github.com/drt-hub/drt/issues/692) / [#694](https://github.com/drt-hub/drt/issues/694), both closed) — every SQL destination implementing `sync.mode: mirror` now supports both, on every dialect. **Query tagging** ([#768](https://github.com/drt-hub/drt/issues/768)) puts a `sync`/`run_id` SQL comment — plus native BigQuery/Snowflake/Databricks tagging — on every query drt issues, read or write. Extract robustness (streaming via server-side cursors, [#765](https://github.com/drt-hub/drt/issues/765); source-side retry, [#766](https://github.com/drt-hub/drt/issues/766)) and rate limiting v2 ([#769](https://github.com/drt-hub/drt/issues/769)) — both from the 2026-07-10 gap batch — land here too, alongside a sanctioned way to reset drt's own state (`--full-refresh` + `drt state show`/`reset`, [#776](https://github.com/drt-hub/drt/issues/776)). Three items originally scoped here shipped early once their urgency became clear, ahead of this milestone: Snowflake key-pair auth ([#737](https://github.com/drt-hub/drt/issues/737)) and Databricks batched writes ([#734](https://github.com/drt-hub/drt/issues/734)) in v0.7.11, and the tracked-mirror destination-privileges doc ([#695](https://github.com/drt-hub/drt/issues/695)) in v0.8.1; the dead-branch/docs-hardening cleanups ([#699](https://github.com/drt-hub/drt/issues/699)/[#703](https://github.com/drt-hub/drt/issues/703)) were already closed by the time this milestone was scoped. No breaking changes — drop-in upgrade from v0.8.3.

---

## v0.8.5 — Databricks composite-key mirror fix ✅ Shipped 2026-08-05

Released as **v0.8.5** on 2026-08-05. See [CHANGELOG.md](CHANGELOG.md#085---2026-08-05) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.8.5) for the full feature list.

Strict patch release — cherry-pick of the fix for [#908](https://github.com/drt-hub/drt/issues/908) on top of the v0.8.4 line. `sync.mode: mirror` on Databricks failed at finalize whenever `destination.upsert_key` had more than one column (Delta rejects the tuple-`IN` anti-join `#707` had used) — present since v0.7.11 and shipped in every release since, and unconditionally hit by any `tracked` + `scope` configuration on Databricks (`scope` must be a subset of `upsert_key`). Composite keys now go through `MERGE` instead; single-column keys are unchanged. Caught in review, not by the unit suite — a mock cursor can't reject invalid SQL, and the live smoke harness had never exercised a composite key or `tracked`/`scope` on Databricks; both gaps are now closed. No breaking changes — drop-in upgrade from v0.8.4.

---

## v0.9.0 — Engine Foundation ✅ Shipped 2026-08-11

Released as **v0.9.0** on 2026-08-11. See [CHANGELOG.md](CHANGELOG.md#090---2026-08-11) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.9.0) for the full feature list.

**Theme: ADR 0005's state-location foundation, delivered end to end.** [#756](https://github.com/drt-hub/drt/issues/756) ships all four steps — the `state.backend` config surface + factory, a working GCS backend, a working S3 backend, and the operator/migration docs — so run state, history, and the DLQ survive an ephemeral CI runner and are shareable across a team, with generation/ETag-preconditioned writes closing the same concurrent-writer failure class as [#919](https://github.com/drt-hub/drt/issues/919) for drt's own state. Write-path semantics grew three ways: first-class `run_id`/`sync_run_id` correlation plus opt-in `metadata_columns` bookkeeping ([#762](https://github.com/drt-hub/drt/issues/762)), declarative `computed_fields` ([#763](https://github.com/drt-hub/drt/issues/763)), and REST API `body_mode: batch` ([#770](https://github.com/drt-hub/drt/issues/770)). CI/testing depth: `state:modified` selection against a prior manifest baseline ([#772](https://github.com/drt-hub/drt/issues/772), [ADR 0006](docs/adr/0006-manifest-schema-v3.md)) and zero-credential `sync.unit_tests` ([#780](https://github.com/drt-hub/drt/issues/780)). Security: secret provider URIs for AWS/GCP Secret Manager and Vault ([#782](https://github.com/drt-hub/drt/issues/782)). `drt serve` gained a real delivery contract — coalescing instead of dropping concurrent triggers, `202` + poll instead of holding the request open, pluggable auth ([#854](https://github.com/drt-hub/drt/issues/854)). Two data-loss bugs closed, both with the same reconcile-against-fresh-state pattern: concurrent GCS watermark writers silently clobbering each other ([#919](https://github.com/drt-hub/drt/issues/919)) and `drt retry` silently dropping dead letters appended by a concurrent `drt run` ([#955](https://github.com/drt-hub/drt/issues/955)) — local (non-object-store) cross-process safety for both stores is tracked separately as [#963](https://github.com/drt-hub/drt/issues/963). The CLI/MCP parity gap that let `--limit`/`--fail-fast`/`--vars` ship without their MCP-tool equivalents for three releases is now a CI gate ([#871](https://github.com/drt-hub/drt/issues/871)), and all 11 gaps it found are closed ([#870](https://github.com/drt-hub/drt/issues/870)). Also: scope-aware SQL diff closing the last #694-part-2 memory-win gap ([#890](https://github.com/drt-hub/drt/issues/890)). No breaking changes — drop-in upgrade from v0.8.5.

**Deferred to unscheduled backlog** *(no milestone — pull in when a release theme fits)*: diff-based incremental ([#755](https://github.com/drt-hub/drt/issues/755)), gated on the unbuilt source-side warehouse managed-table primitive ([#960](https://github.com/drt-hub/drt/issues/960), filed 2026-08-11 — also gates [#920](https://github.com/drt-hub/drt/issues/920) below, and two new candidates from ADR 0005's 2026-09-05 amendment, a warehouse idempotency ledger ([#1099](https://github.com/drt-hub/drt/issues/1099)) and a compliance audit trail ([#1100](https://github.com/drt-hub/drt/issues/1100))); the separate "Schema management" cluster — managed destination tables ([#760](https://github.com/drt-hub/drt/issues/760)), column contracts ([#761](https://github.com/drt-hub/drt/issues/761)), dbt-derived contracts ([#896](https://github.com/drt-hub/drt/issues/896)) — depends only on the already-shipped `introspect_schema()` (#317), **not** on #960 (corrected 2026-09-05 — [#1046](https://github.com/drt-hub/drt/issues/1046), which had claimed the #960 dependency, was closed as inaccurate against #760/#761/#896's own issue text); windowed backfill ([#758](https://github.com/drt-hub/drt/issues/758)), pre/post-sync SQL hooks ([#764](https://github.com/drt-hub/drt/issues/764), no longer blocked now that #762's `run_id` plumbing has landed), run artifacts ([#778](https://github.com/drt-hub/drt/issues/778)); the older-backlog cluster — multi-destination fan-out ([#425](https://github.com/drt-hub/drt/issues/425)), `depends_on` sync graph ([#426](https://github.com/drt-hub/drt/issues/426)), built-in scheduler ([#428](https://github.com/drt-hub/drt/issues/428), needs re-litigating against [ADR 0004](docs/adr/0004-streaming-and-event-triggered-syncs.md)'s Tier 1 "no daemon" posture), upstream API change detection ([#649](https://github.com/drt-hub/drt/issues/649), still research-phase), reconciliation doc ([#825](https://github.com/drt-hub/drt/issues/825)); `match_policy` remaining destinations ([#757](https://github.com/drt-hub/drt/issues/757), open-ended tracking issue by design, no milestone); warehouse-backed state for SQL-queryable observability ([#920](https://github.com/drt-hub/drt/issues/920), deliberately split out of #756 per ADR 0005 — needs a destination write-grant conversation #756 doesn't); idempotency keys for fire-and-forget destinations ([#897](https://github.com/drt-hub/drt/issues/897), parked until a duplicate-side-effect report justifies it); ClickHouse batch insert ([#961](https://github.com/drt-hub/drt/issues/961), filed 2026-08-11, perf-only); local (non-object-store) DLQ/state cross-process safety ([#963](https://github.com/drt-hub/drt/issues/963), filed 2026-08-11). `#469` (`fetch_existing()` Protocol refactor) and `#781` (dbt exposures export) moved to [v0.10.0](#v0100--enterprise-boundary--ecosystem--shipped-2026-08-28) instead.

---

## v0.10.0 — Enterprise Boundary & Ecosystem ✅ Shipped 2026-08-28

Released as **v0.10.0** on 2026-08-28. See [CHANGELOG.md](CHANGELOG.md#0100---2026-08-28) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v0.10.0) for the full feature list.

**Theme: the Enterprise Boundary & Ecosystem scope is shipped, with extension seams in OSS and enterprise enforcement deliberately outside it.** The Protocol-stability review audited the original 17 interfaces and established [ADR 0007](docs/adr/0007-protocol-stability-policy.md)'s breaking-change/deprecation policy ([#300](https://github.com/drt-hub/drt/issues/300), PRs [#992](https://github.com/drt-hub/drt/pull/992)/[#993](https://github.com/drt-hub/drt/pull/993)); the v1.0 freeze-preparation follow-through documents all 21 current Protocols, the two-minor deprecation floor, and next-MAJOR removal rule without activating the freeze early ([#304](https://github.com/drt-hub/drt/issues/304)). The hardcoded `_QUERYABLE_TYPES` tuple became a separate `QueryableDestination` Protocol for `drt test` ([#469](https://github.com/drt-hub/drt/issues/469)) rather than changing `Destination.load()` or adding the issue's now-mismatched `fetch_existing()` shape, while ADR 0011 fixed the product boundary in writing: drt-core will not build a web UI, hosted/metered runtime, audience builder, or proprietary connector catalog. That open ecosystem is now concrete: six `drt.*` entry-point registries discover sources, destinations, secret providers, permission checkers, audit loggers, and observers, with per-plugin failure isolation and `drt plugins list` ([#297](https://github.com/drt-hub/drt/issues/297)); [ADR 0009](docs/adr/0009-plugin-config-union-blocker.md) and [#997](https://github.com/drt-hub/drt/issues/997) then made registered third-party source/destination types nameable and schema-valid in sync YAML without weakening built-in typo/config validation. Enterprise RBAC/audit work stayed design-only as intended: [ADR 0008](docs/adr/0008-enterprise-boundary-rbac-and-audit-hooks.md), `PermissionChecker`, and `AuditLogger` add public registration seams with `AllowAllPermissionChecker`/`NoOpAuditLogger` defaults and no OSS enforcement or event shipping ([#298](https://github.com/drt-hub/drt/issues/298), [#299](https://github.com/drt-hub/drt/issues/299)). Secrets at rest gained optional age/X25519 encryption for `.drt/secrets.toml`, `drt encrypt`/`decrypt`, `DRT_SECRETS_KEY`, encrypted-sibling precedence, and entirely in-memory decryption ([#303](https://github.com/drt-hub/drt/issues/303)); dbt lineage gained deterministic, ref-only `drt docs generate --format dbt-exposures` YAML plus a CI drift-gate recipe ([#781](https://github.com/drt-hub/drt/issues/781)); and the earlier `drt cloud push` stub remains the v0.7-era [#302](https://github.com/drt-hub/drt/issues/302)/PR [#409](https://github.com/drt-hub/drt/pull/409) artifact, not new Cloud backend scope here. Performance work now has a reproducible 100/10,000/100,000-row SQLite → real engine → file benchmark with versioned wall-time/throughput/peak-memory/call-count JSON and an importable unmeasured seam ([#280](https://github.com/drt-hub/drt/issues/280)); corrected cProfile attribution measured 91.88%/86.41%/84.46% combined CPU against 8.12%/13.59%/15.54% local destination I/O, with the 100,000-row run dominated by `json.dumps` (38.95%) and in-memory extraction (28.07%) and only a 17.45% non-JSON residual that still includes non-engine work, so [ADR 0010](docs/adr/0010-rust-migration-decision.md) rejected that deliberately I/O-light profile as grounds for a broad `engine/sync.py` rewrite and deferred the final call ([#301](https://github.com/drt-hub/drt/issues/301)). Its follow-up added real-TCP Postgres and separate-process controlled-latency REST profiling plus a throwaway PyO3/`serde_json` prototype: source/network boundaries dominate representative remote work, while the native serialization win flattened from 1.2–1.6× on small batches to 0.95–1.09× noise at 100,000 records, leaving ADR 0010's recommendation unchanged ([#1008](https://github.com/drt-hub/drt/issues/1008)); no actual Cloud service backend or Rust migration shipped. ADR 0004's event-driven follow-through shipped in the separately versioned **dagster-drt v0.4.0**, not the drt-core version: `build_drt_change_sensor()` first used monotonic, side-effect-free Delta Lake/Iceberg signals ([#855](https://github.com/drt-hub/drt/issues/855), PR [#974](https://github.com/drt-hub/drt/pull/974)); Snowflake/SQL Server were re-scoped when `SYSTEM$STREAM_HAS_DATA()` proved consumption-reset and therefore capable of firing once then latching silent under read-only polling, then [#975](https://github.com/drt-hub/drt/issues/975) shipped both through `SYSTEM$LAST_CHANGE_COMMIT_TIME('<table>')` and database-wide `CHANGE_TRACKING_CURRENT_VERSION()`, verified against real accounts. Snowflake requires `watch_table=` and `minimum_interval_seconds=` because each metadata-only poll—verified not to resume warehouse compute in [#985](https://github.com/drt-hub/drt/issues/985)—still pays connection/auth cost; SQL Server requires `watch_table=` to validate that table with `CHANGE_TRACKING_MIN_VALID_VERSION` even though its signal is database-wide. The three-tier guide closed [#856](https://github.com/drt-hub/drt/issues/856); the investigation also fixed Airflow/Prefect `run_drt_sync()` silently omitting all state/watermark/DLQ/history persistence ([#976](https://github.com/drt-hub/drt/pull/976)), alongside dagster-drt's analogous [#973](https://github.com/drt-hub/drt/pull/973) state wiring and [#981](https://github.com/drt-hub/drt/pull/981)/[#982](https://github.com/drt-hub/drt/pull/982) history follow-up. dagster-drt v0.4.0 also delivered chainable `DrtEventIterator` source-side row-count verification ([#182](https://github.com/drt-hub/drt/issues/182)), scaffoldable `DrtSyncComponent` `defs.yaml` declarations with translation/override hooks ([#183](https://github.com/drt-hub/drt/issues/183)), and explicit `@op` sync selection yielding `AssetMaterialization` ([#184](https://github.com/drt-hub/drt/issues/184)). Cross-process throttling gained a public `RateLimiterBackend` plus the single-active `drt.rate_limiter_backends` entry-point extension seam, while the endpoint-keyed in-process default, vendor ceilings, and documented `state:modified` single-process workaround ([#772](https://github.com/drt-hub/drt/issues/772)) remain unchanged and core ships no Redis/reference backend ([#921](https://github.com/drt-hub/drt/issues/921), [ADR 0012](docs/adr/0012-cross-process-rate-limit-coordination.md)); the Tier 3 `drt serve` concurrency contract had already shipped ahead of schedule through [#854](https://github.com/drt-hub/drt/issues/854)/[#902](https://github.com/drt-hub/drt/pull/902). Finally, two production bugs closed: multi-batch FileDestination CSV/JSONL exports no longer truncate every earlier batch (single-array JSON deliberately buffers to preserve valid syntax, with per-sync write state cleared by `finalize_sync()`, [#1002](https://github.com/drt-hub/drt/issues/1002)), and Snowflake mirror writes now use chunked `MERGE ... USING VALUES` with per-row fallback and correct outer `PARSE_JSON`, eliminating the last schema-level `CREATE TABLE` requirement for pre-provisioned least-privilege deployments ([#988](https://github.com/drt-hub/drt/issues/988)).

**Deferred to unscheduled backlog** *(no milestone — pull in when a release theme fits)*: the state-layout revisit ([#948](https://github.com/drt-hub/drt/issues/948)) stays explicitly **open and deliberately unresolved**—[#756](https://github.com/drt-hub/drt/issues/756)'s v0.9.0 design uses one project-wide `state.json` object to preserve byte-for-byte local/remote parity and zero-migration tier reversibility, so a per-sync split waits for measured `--threads N` contention rather than speculation. Two of the three community `CHANGES_REQUESTED` contributions noted here have since shipped: local non-object-store DLQ/state cross-process safety ([#963](https://github.com/drt-hub/drt/issues/963)) closed via [#1031](https://github.com/drt-hub/drt/pull/1031) — OS-level advisory file locking (`fcntl.flock`/`msvcrt.locking`) now wraps the full read-modify-write span for `LocalStateManager`/`LocalHistoryManager`/`LocalDlqStore` (the earlier community PR [#1012](https://github.com/drt-hub/drt/pull/1012), a size/mtime conditional-write approach, was superseded — verified unable to actually close the race the way GCS/S3's generation/ETag preconditions do); Stripe timestamped-HMAC verification ([#969](https://github.com/drt-hub/drt/issues/969)) closed via community PR [#1014](https://github.com/drt-hub/drt/pull/1014) (not [#998](https://github.com/drt-hub/drt/pull/998), a separate, earlier, already-merged fix for GET-request replay under the *generic* HMAC scheme). OIDC JWT verification for `drt serve`'s Pub/Sub push leg ([#903](https://github.com/drt-hub/drt/issues/903)) remains genuinely open with no PR yet. Also unscheduled: warehouse-backed state for SQL-queryable observability ([#920](https://github.com/drt-hub/drt/issues/920)), idempotency keys for fire-and-forget destinations ([#897](https://github.com/drt-hub/drt/issues/897)), and ClickHouse batch insert ([#961](https://github.com/drt-hub/drt/issues/961)).

No breaking changes — drop-in upgrade from v0.9.1.

---

## v1.0.0 — Stable Release ✅ Shipped 2026-09-22

Released as **v1.0.0** on 2026-09-22. See [CHANGELOG.md](CHANGELOG.md#100---2026-09-22) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v1.0.0) for the full feature list.

**Theme: Protocol freeze, semver guarantee, public launch — plus a deliberately bounded hardening pass so "stable" isn't just a version number.** The Source/Destination/StateManager interfaces are now frozen (#304); a breaking signature change requires a MAJOR version going forward, with deprecated methods staying for at least two minor releases first. `docs/migration/v0.x-to-v1.0.md` (#305) explains what that actually changes for connector/plugin authors (nothing for everyone else — every release since v0.4.0 has been a drop-in upgrade, and v1.0 is no exception). `VERSIONING.md`'s deprecation policy (#431) backs the freeze with a real mechanism, not just a promise. `pyproject.toml`'s trove classifier moves to `Development Status :: 5 - Production/Stable` (#1019) — deliberately held until this exact release cut, since unlike the freeze's own two-stage rollout, a classifier is a live, binary claim with no "documented but not yet binding" middle state. `integrations/dagster-drt` stays at `3 - Alpha`: it is versioned separately and has not earned the same claim yet.

**Hardening pass (added 2026-09-17, see decision note below) — all six closed:** #1157 (`google_ads.cloud_project_id`, opt-in Cloud-project identity for correct rate-limit quota scoping under Google's new access model); #903 (`drt serve --auth oidc`, OIDC JWT verification for the Pub/Sub push leg via `drt-core[serve-oidc]`, five Codex review rounds — see CHANGELOG); #1075 (`klaviyo.backfill`, suppresses live flow triggers during historical event replay, also bumped the connector's default API revision to `2026-07-15`); #778 (`target/drt/run_results.json`, a durable per-invocation run artifact — seven Codex review rounds, the last of which replaced an increasingly-patched redaction regex with a structural fix once the regex proved to have no fixed point; see CHANGELOG for the full arc); #1134 (six destinations deriving write columns from `records[0]` alone — five of six fixed pre-dating this pass, `file.py` determined not a bug, BigQuery's leg stays genuinely blocked on #1137's MERGE-NULL-clobber wall, tracked there); #1147 (`drt retry --limit`'s silent-duplicate-drop hazard — the hazard itself fixed, a narrower `updates`-cross-contamination residual left open/unmilestoned pending a future `DlqBackend` Protocol change). **Two more real bugs surfaced and fixed during this pass's own verification work, neither part of the original six**: `dwh-smoke`'s Databricks leg had gone dark for 12 days (#1149, a Databricks workspace identity-verification gate, invisible because the workflow swallowed the API's actual error) and, once restored, immediately caught a genuinely pre-existing bug — Databricks' warehouse-backed DLQ (#1108) had been unable to write at all since it shipped, due to a `MERGE` grammar restriction on column-alias lists. Both fixed and verified live against a real warehouse before merging (see CHANGELOG).

**Shipped Postgres-first, other dialects continue in v1.1** (ADR 0005's warehouse-write track): the warehouse-managed table primitive (#960), the warehouse-backed state/history/DLQ backend (#920), diff-based incremental `sync.incremental_strategy: diff` (#755) and `sync.mirror.strategy: diff` (#1110) all landed in this release. The managed-table primitive and state backend reach Snowflake and Databricks as well; the diff-incremental source leg is Postgres-only for now. The remaining dialect legs are tracked under [v1.1](#v11--warehouse-parity) below.

**Explicitly deferred to v1.1+, not v1.0** (considered and rejected for this release on 2026-09-17 — see decision note): the schema-management cluster (#760/#761/#896), windowed backfill (#758), multi-destination fan-out (#425), sync dependency graph (#426), built-in scheduler (#428, also needs re-litigating against ADR 0004's "no daemon" Tier-1 posture), upstream API change detection (#649, still research-phase). BigQuery `replace`/`mirror` parity was deferred here at the time and subsequently shipped in v1.1 via #1055. The v1.0 launch campaign itself (#306, blog/HN/Reddit/X) is tracked separately from the code release.

**Decision note (2026-09-17):** v1.0's original scope was narrowly "Protocol freeze + semver + launch," which was already essentially complete. Repo owner wanted v1.0 to land "deliberately and substantially" rather than as a bare version bump, so a bounded hardening pass was added — real correctness/security bugs and one high-leverage ecosystem-polish item (#778), explicitly excluding any unbuilt large engine feature so the freeze isn't rushed. Large new capabilities stay queued for v1.1 right after the stable release.

No breaking changes — drop-in upgrade from v0.10.0.

---

## v1.1 — Warehouse parity ✅ Shipped 2026-10-06

**Theme: every capability that shipped Postgres-first in v1.0 reaches the other warehouses.** v1.0 landed ADR 0005's warehouse-write track (managed-table primitive, warehouse state, diff-based incremental) by proving each piece live against one dialect at a time, because a mock cursor cannot prove SQL validity (#908, #1175). v1.1 finishes the matrix, one live-verified dialect per landing, instead of adding new engine surface.

Released as **v1.1.0** on 2026-10-06. See [CHANGELOG.md](CHANGELOG.md#110---2026-10-06) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v1.1.0) for the full feature list.

| Capability | Postgres | Snowflake | Databricks | BigQuery |
|---|---|---|---|---|
| Managed-table primitive (#960) | ✅ | ✅ | ✅ | ✅ ([#1107](https://github.com/drt-hub/drt/issues/1107)) |
| Warehouse state / history / DLQ (#920) | ✅ | ✅ | ✅ | ✅ ([#1107](https://github.com/drt-hub/drt/issues/1107)) |
| Diff-based incremental (#755) | ✅ | ✅ ([#1112](https://github.com/drt-hub/drt/issues/1112)) | ✅ ([#1114](https://github.com/drt-hub/drt/issues/1114)) | ✅ ([#1113](https://github.com/drt-hub/drt/issues/1113)) |
| `sync.mode: replace` / `mirror` (destination) | ✅ | ✅ | ✅ | ✅ [#1055](https://github.com/drt-hub/drt/issues/1055) |
| `mirror.strategy: diff` | ✅ | ✅ | ✅ | ✅ |

**Also in scope — complete:** [#1134](https://github.com/drt-hub/drt/issues/1134) is closed across every leg: ClickHouse and the SQL base ([#1091](https://github.com/drt-hub/drt/issues/1091)); CSV, blob, and `staged_upload` ([#1193](https://github.com/drt-hub/drt/pull/1193)); BigQuery ([#1213](https://github.com/drt-hub/drt/pull/1213)); and Google Sheets ([#1144](https://github.com/drt-hub/drt/issues/1144)), with its positional column-set behavior documented in [#1214](https://github.com/drt-hub/drt/pull/1214). `sync.mirror.strategy: diff` now covers every mirror-capable SQL destination, including BigQuery's source/destination pair.

**Community-welcome (unscheduled, no milestone):** new destinations and recipes open for contribution, not v1.1 commitments — tested `rest_api` recipes for long-tail SaaS ([#1179](https://github.com/drt-hub/drt/issues/1179), recipes first per ADR 0011; a connector only where `rest_api` cannot express the semantics), Kafka ([#1180](https://github.com/drt-hub/drt/issues/1180)), Pub/Sub ([#1181](https://github.com/drt-hub/drt/issues/1181)), SQS ([#1182](https://github.com/drt-hub/drt/issues/1182)), Pipedrive ([#1183](https://github.com/drt-hub/drt/issues/1183)), MongoDB ([#1184](https://github.com/drt-hub/drt/issues/1184)), Redis ([#1185](https://github.com/drt-hub/drt/issues/1185)), TikTok Events API ([#1186](https://github.com/drt-hub/drt/issues/1186)) and LinkedIn Conversions API ([#1187](https://github.com/drt-hub/drt/issues/1187)).

**Patch lane (v1.0.x):** correctness fixes found after launch ship as patch releases without waiting for v1.1.

**Deliberately not in v1.1:** the schema-management cluster (#760/#761/#896) and fan-out / `depends_on` (#425/#426) move to the milestones below. The built-in scheduler (#428) was closed as not planned on 2026-10-06 under ADR 0004's no-daemon posture; the underlying need is covered by scheduler scaffolds in v1.3 ([#1225](https://github.com/drt-hub/drt/issues/1225)).

**Progress:** [milestone/14](https://github.com/drt-hub/drt/milestone/14)

---

## v1.2 — Reviewable syncs ✅ Shipped 2026-10-21

**Theme: see exactly what a sync will do, approve it, then let it run.** v1.1 made every capability work on every warehouse. v1.2 makes a sync reviewable *before* it writes. `drt run --dry-run --diff` previews changes today, but the preview is ephemeral, capped at `diff_limit` samples, and nothing connects "what I reviewed" to "what ran". Mirror deletes and bulk updates are one-way doors; the review step is the highest-leverage safety improvement left in reverse ETL, and it fits drt's positioning ([ADR 0011](docs/adr/0011-subtraction-positioning-vs-reverse-etl.md): no UI; [ADR 0004](docs/adr/0004-streaming-and-event-triggered-syncs.md): no daemon) — the review surfaces are CI, Git and MCP, not a console.

```
drt plan <sync> --out plan.json     # compute + persist a reviewable change set
drt apply plan.json                 # execute only if the world still matches
```

Released as **v1.2.0** on 2026-10-21. See [CHANGELOG.md](CHANGELOG.md#120---2026-10-21) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v1.2.0) for the full feature list.

**Epic: [#1227](https://github.com/drt-hub/drt/issues/1227) — `drt plan` / `drt apply`, built as a full feature, not a minimal one.** Design principles: the plan is a versioned, deterministic, redacted artifact (keys and hashes, `sync.mask` honoured); apply is guarded by verify-by-replan and aborts on drift; destinations that cannot answer "what exists today" report *plan unavailable, with a reason* rather than a silent partial plan; the capability Protocol is additive (ADR 0007).

| Order | Issue | Scope |
|---|---|---|
| 1 ✅ | [#1216](https://github.com/drt-hub/drt/issues/1216) | `drt plan` — full key-level change set, `plan.json` schema, `--detailed-exitcode` |
| 2 ✅ | [#1217](https://github.com/drt-hub/drt/issues/1217) | `drt apply` — verify-by-replan, single-use plans, drift report |
| 3 ✅ | [#1218](https://github.com/drt-hub/drt/issues/1218) | Change guards — `max_deletes` / percentage thresholds at plan, apply **and run**, on every mirror/replace destination (PostgreSQL, MySQL, Snowflake, Databricks, BigQuery, ClickHouse). Transactional destinations roll a refused DELETE back; the others count first and refuse before deleting |
| 4 ✅ | [#1219](https://github.com/drt-hub/drt/issues/1219) | PR review workflow — plan comment on the pull request, apply on merge |
| 5 ✅ | [#1220](https://github.com/drt-hub/drt/issues/1220) | MCP `drt_plan` / `drt_apply` with an approval record |
| ✅ | [#1238](https://github.com/drt-hub/drt/issues/1238) | `write_policy: fill_empty` — write a column only when the destination value is empty (PostgreSQL, MySQL, Snowflake, Databricks, BigQuery, HubSpot) |
| ✅ | [#1254](https://github.com/drt-hub/drt/issues/1254) | `drt init --from-ossie` — scaffold syncs from an Apache Ossie semantic model (stage A spike; B/C/D follow the spec) |

**Parked to v1.3 (2026-10-14):** #472 / #471 (API-based diff, `--diff-fields`), #761 / #896 (column contracts), #1224 (sync-level freshness) and #1237 (HubSpot: preserve human edits; needs a live HubSpot account to verify) are off the "reviewable syncs" theme or need live verification, so v1.2 ships the review loop first.

**Sequencing:** #1216 → #1217 → #1218 is the foundation and ships in that order; #1219/#1220 build on it. Scope is allowed to slip to v1.3 by design — a thinner, correct foundation beats a wide, unverified one (every leg lands only after a live smoke, as in v1.1).

**Out of scope:** any UI or hosted approval console; a plan format that stores row values by default (see the opt-in exact-replay issue in v1.3).

**Progress:** [milestone/15](https://github.com/drt-hub/drt/milestone/15)

---

## v1.3 — Depth and durability ✅ Shipped 2026-11-06

**Theme: make the review loop auditable and keep it honest.** v1.2 ships `plan` / `apply`; v1.3 deepens it and adds the continuous-improvement mechanism, then picks up the schema and orchestration items that were parked. Items that need a live vendor account, or are feedback-gated, moved to v1.4 (2026-11-06).

| Area | Issue | Scope |
|---|---|---|
| plan/apply ✅ | [#1221](https://github.com/drt-hub/drt/issues/1221) | Exact-replay apply — age-encrypted payloads, opt-in (`--include-values` / `--exact`) |
| plan/apply ✅ | [#1222](https://github.com/drt-hub/drt/issues/1222) | Lineage — `plan_id` / approver in history, `run_results.json` and the compliance audit trail |
| plan/apply ✅ | [#1223](https://github.com/drt-hub/drt/issues/1223) | **Continuous improvement**: plan-coverage matrix generated from the connector registry (new destinations must declare plan status) + nightly plan-vs-apply fidelity check in dwh-smoke; re-ranked every release |
| schema | [#760](https://github.com/drt-hub/drt/issues/760) | `manage_table` / `on_schema_change` — [ADR 0016](docs/adr/0016-managed-destination-tables.md); first release Postgres + MySQL (in review), warehouses follow |
| orchestration ✅ | [#1225](https://github.com/drt-hub/drt/issues/1225) | Scheduler scaffolds — `drt deploy cloud-run-job`, `drt deploy k8s-cronjob`, plus a scheduling decision guide (replaces #428) |
| ecosystem ✅ | [#1226](https://github.com/drt-hub/drt/issues/1226) | Exposures carry owner/freshness; docs site shows last-applied plan and staleness |
| schema | [#761](https://github.com/drt-hub/drt/issues/761) ✅, [#896](https://github.com/drt-hub/drt/issues/896) | Parked from v1.2: column contracts ([ADR 0017](docs/adr/0017-column-contracts.md)); #761 shipped, `contract.source: dbt` (#896) in review; `on_schema_change` itself stays with #760 |
| alerts ✅ | [#1224](https://github.com/drt-hub/drt/issues/1224) | Parked from v1.2: sync-level freshness — `alerts.on_stale` + `drt status --check` |

**Out of scope:** a drt-owned scheduler or watcher (ADR 0004).

Released as **v1.3.0** on 2026-11-06. See [CHANGELOG.md](CHANGELOG.md#130---2026-11-06) and the [GitHub Release](https://github.com/drt-hub/drt/releases/tag/v1.3.0) for the full feature list. The items that need a live vendor account or are feedback-gated moved to the v1.4 candidate section below.

**Progress:** [milestone/16](https://github.com/drt-hub/drt/milestone/16)

---

## v1.4 — Safe retries and backfill (in progress)

**Theme: make replays and long backfills safe before widening what drt can reach.** The original "Breadth" candidate list was re-scoped on 2026-12-03: what actually landed on `main` since v1.3.3 is the reliability work, so v1.4 is named for it and cut from what is on `main`. Items that need a live vendor account, are feedback-gated, or are not finished move to v1.5.

| Area | Issue | Status |
|---|---|---|
| engine | [#758](https://github.com/drt-hub/drt/issues/758) | **Windowed backfill — done on `main`** ([ADR 0021](docs/adr/0021-windowed-backfill.md), slices 1-4): sequential checkpointed windows, `--backfill-start/--backfill-end`, window spans, aggregate history, alert context, dry-run window plan. Live-warehouse backfill smoke still to run once before release. |
| reliability | [#1307](https://github.com/drt-hub/drt/issues/1307) | **Non-idempotent create retries — done on `main`** ([ADR 0023](docs/adr/0023-non-idempotent-create-retries.md)): messaging, Notion/Linear/Jira/GitHub Actions, Zendesk, Mixpanel/Amplitude, Airtable/Elasticsearch/Google Ads classified; `retry_creates` escape hatch; retry-safety index. |
| orchestration | [#425](https://github.com/drt-hub/drt/issues/425), [#426](https://github.com/drt-hub/drt/issues/426) | **Decided** ([ADR 0025](docs/adr/0025-fanout-and-sync-dependencies.md)): no `destinations:` list and no core dependency scheduling; fan-out guide shipped. |
| destinations | [#1180](https://github.com/drt-hub/drt/issues/1180) | Kafka destination — merged. |
| destinations | [#757](https://github.com/drt-hub/drt/issues/757) | Salesforce Bulk `match_policy` (`update_only` / `create_only`) — merged. |
| destinations | [#1373](https://github.com/drt-hub/drt/issues/1373) | Zendesk bulk-user job polling — in review (behaviour change). |
| destinations | [#1306](https://github.com/drt-hub/drt/issues/1306) | Pipedrive rate ceilings and PII-safe errors — done; organizations/deals (#1183) move to v1.5. |
| ecosystem | [#1372](https://github.com/drt-hub/drt/issues/1372) | dagster-drt resolves `secrets.toml` from the drt project at every boundary — done. |

**Moved to v1.5:** [#764](https://github.com/drt-hub/drt/issues/764) SQL hooks ([ADR 0022](docs/adr/0022-sync-hooks.md); the config-only first PR is held until after the v1.4 tag so a release never accepts hook config that does not run), [#472](https://github.com/drt-hub/drt/issues/472) and [#1237](https://github.com/drt-hub/drt/issues/1237) (need a live HubSpot developer account), [#471](https://github.com/drt-hub/drt/issues/471) (feedback-gated), [#1183](https://github.com/drt-hub/drt/issues/1183).

---

## v1.5 — Warehouse parity, second wave and the `ai:` step (in progress)

**Theme: bring the remaining warehouses to the BigQuery/Snowflake/Databricks tier, add the first AI enrichment step, and finish the first part of SQL hooks.** Tracking issue: [#1404](https://github.com/drt-hub/drt/issues/1404). Capability baselines: [ADR 0026](docs/adr/0026-duckdb-and-motherduck-destination.md), [ADR 0027](docs/adr/0027-sql-server-destination.md), [ADR 0028](docs/adr/0028-ai-enrichment-step.md).

**Release approach (decided 2026-12-08):** v1.5 ships the core below as soon as it is reviewed and verified. Everything under "Follow-ups" is released afterwards as small v1.5.x releases, each cut when its slice is done, instead of holding v1.5 for it.

| Area | v1.5 scope |
|---|---|
| ai | `ai:` realtime enrichment ([#1406](https://github.com/drt-hub/drt/issues/1406)): Anthropic, OpenAI, OpenAI-compatible, Gemini, structured outputs, cost guards, `skip_unchanged`, prompt files, static context, metadata-only spans, and experimental `claude_code` |
| ai | `mode: batch` configuration seam: validation is shipped, but batch execution still fails closed before extraction or provider calls |
| destinations | DuckDB destination, local file, insert/keyed merge, managed tables, and type-fidelity checks ([#1400](https://github.com/drt-hub/drt/issues/1400)); MotherDuck URIs stay rejected |
| destinations | ClickHouse `manage_table` / `on_schema_change` ([#760](https://github.com/drt-hub/drt/issues/760)) |
| destinations | SQL Server destination: insert, keyed merge, managed tables, and `replace_strategy: truncate` ([#1401](https://github.com/drt-hub/drt/issues/1401)) |
| engine | SQL hooks, [ADR 0022](docs/adr/0022-sync-hooks.md) PRs 2-4: source `pre_extract` including BigQuery's bounded query jobs, PostgreSQL `post_load`, shared invocation runner, and owner-controlled MCP/serve execution ([#764](https://github.com/drt-hub/drt/issues/764), [#1431](https://github.com/drt-hub/drt/issues/1431)) |
| CLI / MCP | Runtime-value redaction, MCP path containment, and display-only `--diff-fields` |

**v1.5.x release plan (owner-approved ordering, 2026-12-20).** Each line is one small release cut when its slice is done; order follows risk and evidence, and every new capability needs real-engine tests before merge (see the capability matrix, `docs/guides/destination-capability-matrix.md`). Scope is a plan, not a promise of dates.

| Release | Theme | Slices |
|---|---|---|
| **v1.5.0** | Core + gate | everything listed above; gate = the `ai` live smoke ([#1427](https://github.com/drt-hub/drt/issues/1427)) with an owner-provided key; `claude_code` ships as experimental opt-in ([ADR 0028](docs/adr/0028-ai-enrichment-step.md) amendment) |
| **v1.5.1** | AI authoring + DuckDB trust | most of this slot landed early in v1.5.0 (prompt files, static context, metadata-only spans, capability matrix, DuckDB type-fidelity contract, MCP path containment); remaining: live smokes for Gemini/OpenAI when keys exist |
| **v1.5.2** | `ai` batch | `mode: batch` PRs 2-6 (ADR 0028 third amendment): durable batch sidecar, Anthropic Message Batches adapter, engine integration, recovery/CLI, owner-approved smoke |
| **v1.5.3** | DuckDB to the warehouse tier ([#1460](https://github.com/drt-hub/drt/issues/1460)) | `replace` and `mirror` using the existing `finalize_sync` pattern of PostgreSQL/MySQL/ClickHouse, with real DuckDB tests and delete guards; `fill_empty` / `match_policy`; windowed backfill and snapshot diff after the exact-equality contract is proven; MotherDuck stays an owner decision |
| **v1.5.4** | SQL Server to the warehouse tier ([#1461](https://github.com/drt-hub/drt/issues/1461)) | destination-strategy mirror with parameter-budget staging and truncate replace; keyed `fill_empty` / `match_policy`; replace swap remains separate; real-container tests and collation/auth live verification only with owner approval |
| **v1.5.5** | Hooks everywhere + orchestrators | `post_load` for ClickHouse (after the replay-contract design), Snowflake, Databricks; BigQuery source hooks; run-level `on_run_start` / `on_run_end`; shared invocation runner so Airflow, Prefect and dagster-drt stop failing closed for hooks and the `ai` step; apply / exact replay, safe observability and smoke coverage. MySQL `post_load` is delivered in PR 3b via bounded second-session `KILL QUERY` cancellation and a transactional DML-only contract (ADR 0022 PRs 3b-7, [#1431](https://github.com/drt-hub/drt/issues/1431), [#1445](https://github.com/drt-hub/drt/issues/1445)) |
| **v1.5.6** | Engine safety | DLQ flushed before the watermark is persisted ([#1452](https://github.com/drt-hub/drt/issues/1452), design trade-off first); outcome-aware `commit_sync` / `abort_sync` redesign ([ADR 0030](docs/adr/0030-finalize-only-after-success.md), [#1429](https://github.com/drt-hub/drt/issues/1429)) with a real consumer; shared claim store for single-use plans ([#1245](https://github.com/drt-hub/drt/issues/1245)); multi-batch duplicate guard for non-idempotent inserts ([#1439](https://github.com/drt-hub/drt/issues/1439), documented caveat until then; a safe-prefix checkpoint needs a source-ordering guarantee and an ADR 0030 amendment) |

**Warehouse-tier completeness (scheduled after v1.5.4, no date):** destination `manage_table` for Snowflake / Databricks / BigQuery (today only source-side managed-table primitives exist); warehouse idempotency ledger and audit trail for Snowflake / Databricks / BigQuery ([#1106](https://github.com/drt-hub/drt/issues/1106), [#1107](https://github.com/drt-hub/drt/issues/1107), [#1108](https://github.com/drt-hub/drt/issues/1108)); BigQuery plan read-back for merge/mirror/replace; native query tags for DuckDB / SQL Server / PostgreSQL / MySQL / ClickHouse; wider `match_policy` / `fill_empty` coverage ([#757](https://github.com/drt-hub/drt/issues/757)).

**v1.6 track (ordered by what needs no account first; ordering may shift as evidence arrives, agreed 2026-12-20):**

| Item | Plan | Needs from the owner |
|---|---|---|
| Run-level AI narrative (a table-wide explanation) | ADR first (bounded chunk-and-reduce aggregation, token budget, delivery target), implementation in v1.6 | ADR accepted 2026-12-29 |
| Delta Lake / Iceberg writers ([#1403](https://github.com/drt-hub/drt/issues/1403)) | [ADR 0031](docs/adr/0031-delta-iceberg-athena-writers.md) accepted; direct writers first, verified locally (local files and a local catalog, no cloud) | ADR accepted 2026-12-29 |
| Athena | [ADR 0031](docs/adr/0031-delta-iceberg-athena-writers.md) proposes an optional Iceberg/Athena backend after direct writers | a small AWS account (per-query scan cost) |
| Redshift ([#1402](https://github.com/drt-hub/drt/issues/1402), ADR 0029) | code on the PostgreSQL base, mocks plus PostgreSQL-compatible tests first | an AWS account and a spend cap for a live smoke; otherwise ships as "not verified live" |
| MotherDuck | after DuckDB reaches the warehouse tier (v1.5.3); lifts the `md:` rejection | a free-tier account and token; approval for a short live check |
| HubSpot ([#472](https://github.com/drt-hub/drt/issues/472), [#1237](https://github.com/drt-hub/drt/issues/1237)) | continue the bounded API-read plan work (#1305) | a free developer test account |
| Upstream API change detection ([#649](https://github.com/drt-hub/drt/issues/649)) | research note: weekly comparison of vendor OpenAPI specs for the few APIs drt calls, opening an issue; may be closed instead | keep or close |

**Held back on purpose:** content tracing of prompts and model output (conflicts with ADR 0028 section 5; if ever approved, only behind two explicit opt-ins and a self-hosted collector); `claude_code` in CI (the operator confirms with their organisation or Anthropic that scripted use of subscription credentials is covered; docs carry a warning until then).

**Every other open issue, and where it sits (audited 2026-12-20).**

| Issue | Where |
|---|---|
| [#1420](https://github.com/drt-hub/drt/issues/1420) dwh-smoke Databricks leg skipped, workspace INACTIVE | owner action: reactivate the Databricks workspace; until then Databricks has no live evidence in CI. Tracked with the warehouse-tier completeness bucket |
| [#1307](https://github.com/drt-hub/drt/issues/1307) retry-safety audit (lost response on a committed create) | v1.4 shipped the policy (ADR 0023); the remaining per-destination behavioural checks join v1.5.6 (engine safety) |
| [#1245](https://github.com/drt-hub/drt/issues/1245) shared claim store | v1.5.6 |
| [#757](https://github.com/drt-hub/drt/issues/757) `match_policy` remaining destinations | warehouse-tier completeness bucket and per-destination slices (DuckDB v1.5.3, SQL Server v1.5.4) |
| [#1254](https://github.com/drt-hub/drt/issues/1254) `drt init --from-ossie` | stage A spike merged; later stages unscheduled |
| [#1183](https://github.com/drt-hub/drt/issues/1183) Pipedrive organizations and deals (persons shipped) | community backlog |
| [#1181](https://github.com/drt-hub/drt/issues/1181), [#1184](https://github.com/drt-hub/drt/issues/1184), [#1185](https://github.com/drt-hub/drt/issues/1185), [#1186](https://github.com/drt-hub/drt/issues/1186), [#1187](https://github.com/drt-hub/drt/issues/1187) Pub/Sub, MongoDB, Redis, TikTok, LinkedIn destinations | community backlog (help wanted): contribution slots, not scheduled by the maintainer; each needs the usual retry-safety and evidence tier before merge |
| [#1179](https://github.com/drt-hub/drt/issues/1179) rest_api recipes for long-tail SaaS | community / docs backlog |
| [#1282](https://github.com/drt-hub/drt/issues/1282) test-infra ideas (fork-gated live tests) | after the capability matrix lands; a CI-evidence follow-up |
| [#425](https://github.com/drt-hub/drt/issues/425) fan-out guide | docs backlog (ADR 0025) |
| [#948](https://github.com/drt-hub/drt/issues/948) state.json layout under remote-backend `--threads` contention | evidence-gated: only if contention is measured |
| [#808](https://github.com/drt-hub/drt/issues/808) docs-site follow-ups | docs backlog |
| [#1017](https://github.com/drt-hub/drt/issues/1017) Rust distribution (Nuitka) | parked (ADR 0024) |
| [#1259](https://github.com/drt-hub/drt/pull/1259), [#1255](https://github.com/drt-hub/drt/issues/1255) trust-layer explorations (canary apply, undo, blame) | exploration epic, draft spike only; not planned for v1.5.x |
| growth / GTM issues (#75, #115-#117, #121, #284, #289, #294, #306, #375, #378) | tracked outside the engine roadmap (marketing plan) |

**Cost rule:** a connector that is not a priority adds no new cloud spend. Each connector declares an evidence tier (local, cheap live, expensive live) up front; local tiers run on every PR, live tiers need explicit owner approval ([ADR 0026](docs/adr/0026-duckdb-and-motherduck-destination.md#test-tiers-and-cost-policy)).

---

## v1.x — Rust Engine

The Rust migration decision is pending repository-owner review of [ADR 0010](docs/adr/0010-rust-migration-decision.md)'s benchmark data ([#301](https://github.com/drt-hub/drt/issues/301), closed 2026-08-22, amended 2026-08-23 by [#1008](https://github.com/drt-hub/drt/issues/1008)'s real-network-I/O and PyO3-prototype follow-up — see ADR 0010's "Follow-up" section). ADR 0010 recommends against treating this local profile alone as justification for a broad `engine/sync.py` rewrite, and #1008's follow-up (real Postgres source, a real REST destination under controlled latency, and a real throwaway PyO3 JSON prototype benchmarked including its Python↔Rust boundary cost) found nothing that changes that recommendation. Module boundaries remain drawn for a possible PyO3 transition — `engine/sync.py` is kept pure (no I/O side effects beyond protocol calls) — but no rewrite is committed or scheduled.
