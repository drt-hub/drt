# Plan and apply: review a sync before it writes

`drt plan` computes what a sync **would** change and saves it as a reviewable
file. It is the same read-only comparison as `drt run --dry-run --diff`, but it
keeps the **complete** list of changed keys instead of a sample, in a
versioned, deterministic document you can attach to a pull request or hand to a
reviewer.

```bash
drt plan orders_to_pg --out plan.json
drt plan orders_to_pg --out plan.json --detailed-exitcode   # 0 = no changes, 2 = changes
drt plan orders_to_pg --out plan.json --output markdown     # markdown on stdout (PR comment / CI summary), full plan in the file
```

`drt plan` never writes to the destination, never advances a watermark and
never persists run state. Applying a plan is a separate step, `drt apply`
(see below).

**Try it locally:** the [review-before-you-write demo](../../examples/review-demo/)
uses DuckDB plus one Postgres 16 container to show a safe fill-only CRM change,
a 1,487-row mirror deletion caught by a guard, and an approved apply. It needs
no cloud account or cloud credential.

## What is in `plan.json`

| Field | Meaning |
|---|---|
| `schema_version` | `2` for ordinary plans; `3` when `api_reads` is present. Apply accepts both versions. |
| `digest` | Derived from content only: the sync name, the config and environment fingerprints, the entries, and `api_reads: {calls, rows}` when present. The same sync, environment, changes and vendor-read cost give the same digest. |
| `plan_id` | Unique per plan file (digest + cursor hash + `created_at`), so a plan made later over the same changes is a new plan. |
| `seal` | HMAC of the whole document under the plan key. Without the key nobody can edit the file (including `created_at`, `drt_version` or `plan_id`) and still produce a valid seal, so a plan cannot be refreshed to dodge `--max-age` or single use. |
| `created_at` | The one wall-clock field; part of `plan_id` and `seal`, not of `digest`. |
| `fingerprints.config_hash` | Hash of the sync file and the model SQL it references. |
| `fingerprints.environment_hash` | Keyed hash of what the sync resolves to here: resolved config, project vars and profile. Only the hash is stored, never the values. |
| `fingerprints.cursor_hash` | Hash of the incremental cursor (never the raw value). |
| `summary` | Counts of `create`, `insert`, `update`, `replace`, `delete`. |
| `entries[]` | `{key, action, value_hash, changed_columns, delete_reason}` per changed record. `value_hash` is a keyed hash of the row to be written, so a changed value is detected without the value being stored. |
| `payload` | Present only with `--include-values`: the adjacent encrypted sidecar's `sha256`, row count and ciphertext byte count. The HMAC `seal` covers this metadata; values remain outside `plan.json`. |
| `api_reads` | Present only for API-read plans: the vendor calls and destination rows read, plus conservative-fidelity metadata. Its presence selects schema version 3. |
| `ai.review` | For a generated-AI plan, sealed counts of outputs hidden beyond the 50-row review limit and values shortened/bounded in the review. It contains counts only, never output values. |

Entries are sorted, so the content of a plan is stable across runs. The JSON Schema is in
[`docs/schemas/plan.schema.json`](../schemas/plan.schema.json).

### Actions

- `create` / `update`: an upsert-style write that adds a new key or changes an existing one.
- `insert`: an append-only destination always adds a row, even if the key exists.
- `replace`: `mode: replace` rebuilds the row; omitted columns reset.
- `delete`: a `mirror` or `replace` run removes this key (`delete_reason` says why).

## Markdown output

`--output markdown` is meant for a PR comment or a CI job summary. It shows the
summary and the first 50 entries; the full list is in the JSON plan (use
`--out`). Keys, column names and reasons are rendered as inline code, long
values are shortened to 120 characters, and control characters appear as
`\\xNN`, so a record's data cannot add headings or links to the comment.

## What is hidden

Row **values** never appear in `plan.json`. `changed_columns` lists names only. Key values are
shown so a reviewer can tell which record changes; use `--redact-keys` to hash
them, and any column in `sync.mask` is always hashed.

Every hash in a plan (keys, row values, the cursor, the environment) is an
HMAC-SHA256 keyed with a secret that is **not** in the file, so someone who only
has `plan.json` cannot confirm a guess such as a particular email address. The
key is `DRT_PLAN_KEY` if set, otherwise a random key drt creates once in
`.drt/plan.key` (mode 0600; keep `.drt/` out of version control). `drt apply`
needs the same key: set the same `DRT_PLAN_KEY` secret in the CI jobs that plan
and apply, or apply from the workspace that made the plan. Without the key a
plan can still be reviewed, but it cannot be applied.

## When a plan is unavailable

A plan is never partial. `drt plan` exits **1**, writes no file, and prints the
reason when:

- the destination cannot report what it currently contains (most SaaS
  destinations), or the set of rows a mirror would delete could not be read;
- the extraction did not complete (failed rows, interruption);
- the destination cannot provide a row-identity key (`destination.upsert_key` for SQL
  destinations; HubSpot `id_property` for API reads);
- the sync uses something a plan cannot represent yet: `match_policy:
  update_only` / `create_only`, `incremental_strategy: diff` (snapshot
  extraction writes scratch tables, so it is not read-only), or an engine
  metadata column inside `upsert_key`.
- `--include-values` was requested but the post-mask snapshot exceeds
  `--max-payload-rows` (10,000 by default) or the fixed 10 MiB plaintext byte cap.

See [plan coverage by destination](plan-coverage.md) for which destinations can be
planned today.

## Planning a SaaS destination with API reads (HubSpot)

A SaaS destination cannot be read back like a table, so by default `drt plan` reports it
as unavailable. HubSpot can answer "what exists today" for a list of keys, so a sync can opt
in to a plan made from bounded vendor reads ([ADR 0018](../adr/0018-api-based-plan-reads.md),
[#472](https://github.com/drt-hub/drt/issues/472)):

```yaml
destination:
  type: hubspot
  id_property: email
plan:
  api_reads:
    max_calls: 200   # default; the plan is unavailable beyond it
```

- **What is read.** The properties the sync writes, for exactly the keys in the source, through
  HubSpot's batch read (100 keys per call). Only exact-key reads are used, never search: a
  search index lags, and would plan a *create* for a contact that exists. An ambiguous or
  incomplete answer makes the plan unavailable, with the reason.
- **Cost.** At least `ceil(rows / 100)` read calls per plan, and `drt apply` plans again before it
  writes. Every physical retry attempt is rate-limited and counts against `max_calls`; the plan
  becomes unavailable before an attempt beyond that budget. Actual attempts are recorded in
  `plan.json` as `api_reads: {calls, rows, fidelity: conservative}`.
- **Comparison is conservative.** Values are compared exactly after string normalisation:
  `None` and `""` are equal, booleans become `"true"` / `"false"`, and numbers become strings.
  Email and domain values are not case-folded, so a case-only difference is an update. Matching
  an existing contact by an email/domain key remains case-insensitive; that case-folding is used
  only to locate the current row. Anything else is an *update*, which can occasionally be a
  formatting difference. An update is never hidden.
- **Source keys must be unique.** A source with duplicate destination keys makes the plan
  unavailable because sorted plan entries cannot preserve sequential write order. Deduplicate
  the model query first, for example with `QUALIFY` / `ROW_NUMBER()`.
- **No `metadata_columns`.** A properties template can render the engine-written values (run id, `synced_at`), which differ between a plan and its apply by construction, so `plan.api_reads` is rejected together with `sync.metadata_columns`.
- **Creates and updates only.** `sync.mode: mirror` and `replace` are rejected with
  `plan.api_reads` (a vendor API has no safe way to list the rows a delete would remove), and
  `write_policy: fill_empty` is not planned yet.
- **Not over MCP.** `drt_plan` refuses a sync with `plan.api_reads` and `drt_apply` refuses a
  plan that carries `api_reads`: an agent should not spend vendor quota unprompted. Plan and
  apply it with the CLI.

The CLI requires an exact replay payload for an API-read plan. Without it, planning is refused
before source extraction or vendor reads. Pass an age X25519 recipient when creating the plan,
then apply the captured rows exactly:

```bash
drt plan contacts_to_hubspot --out plan.json \
  --include-values --recipient age1...
drt apply plan.json --exact
```

The same requirement applies to every sync in `--all`:

```bash
drt plan --all --out-dir plans --include-values --recipient age1...
drt apply plans --exact
```

As with every exact replay, `drt apply --exact` sends all captured rows, including rows the
plan counted as unchanged. HubSpot receives an upsert for those too, with the values that were
verified, so they can appear in property history or start workflows.

`plan.api_reads` is rejected at validation for destinations that do not implement it, so it
cannot be silently ignored.

## Review loop in CI (GitHub Actions)

```bash
drt deploy github-actions --with-plan
```

scaffolds two workflows that give you the Terraform loop in pull requests:

| Workflow | When | What it does |
|---|---|---|
| `drt-plan.yml` | a pull request touches `syncs/**`, `drt_project.yml` or `profiles.yml` | runs `drt plan --all`, posts **one comment** (updated in place) with every sync's change set, and uploads the plans as the `drt-plans` artifact |
| `drt-apply.yml` | the PR is merged to `main` (or run manually with a plan run id) | finds the plan run for the merged PR, downloads its plans and runs `drt apply plans --auto-approve --approved-by "merge of PR #N by @user"` |

The comment is keys and counts only, never row values (`--redact-keys` also
hashes the keys, in the comment and in the artifact). `drt apply` recomputes
each plan first, so if the world changed between the review and the merge it
**refuses and the job fails** instead of writing something nobody saw. Merging a
change to the sync itself (or to the SQL it references) also invalidates the
reviewed plan; re-run the plan workflow on the new commit and apply it with
`workflow_dispatch`.

**What the apply workflow refuses.** `drt plan --all` writes a sealed
`manifest.json` that lists every sync with a status (`planned`, `unavailable` or
`error`). `drt apply <directory>` only accepts a directory through that manifest:
it refuses a run in which any sync **failed** to plan (the plan job also fails,
and the comment says which), a directory holding a file the manifest does not
list or missing one it does, and a file that is not the plan the manifest
recorded. Every plan is vetted offline (seal, age, version, claim) **before the
first write**, so a plan that is already refusable cannot leave a deployment half
applied. The drift check still runs plan by plan, so a later plan that drifts
after an earlier one was written leaves the earlier one applied; applying across
syncs is not atomic. The apply job also **fails** (rather than passing quietly)
when a merged commit has no pull request or no successful plan run. A sync whose
destination cannot report its contents (`unavailable`) is listed in the comment
with its reason (an error class, never the exception text, so a connection string
cannot reach the comment) and is never applied through this loop. Sync names
must be unique: `plan --all` refuses a project where two files define the same name.

**Manual runs.** `drt-apply.yml` can be dispatched with a plan run id (for example
after re-planning a stale plan). The id is not trusted: it must be a successful
`pull_request` run of the `drt plan` workflow whose commit belongs to a pull
request **merged into `main`**, and the job only runs on `main` at all
(`if: github.ref == 'refs/heads/main'`), so an authentic plan for an unmerged
branch cannot be applied by dispatching the workflow there. Both workflows also
fail early, with a clear message, if the `DRT_PLAN_KEY` secret is unset or empty
(an empty secret would otherwise make each runner invent its own key and every
apply would refuse).

**Known limits of the CI loop.**

- The single-use claim is a file in the job's workspace, and GitHub runners are
  ephemeral. Re-running the apply workflow, or dispatching it again with the same
  plan run id, starts without the claim. For upserts the live recompute then shows
  nothing left to do; for **append-only** destinations it would write the same
  inserts again. Do not re-run a successful apply for append-only syncs. A shared
  claim store is tracked in [#1245](https://github.com/drt-hub/drt/issues/1245).
- The guard is not a transaction (see "What apply guarantees" above): after the
  recompute matches, the sync runs and writes what it extracts, so the source can
  still change in between. The workflows say "applies the reviewed plan if it still
  matches", not "exactly what was reviewed".
- `concurrency` uses `queue: max`; without it GitHub keeps one pending run and
  cancels older ones, so a PR merged in a burst would never be applied.
- The plan artifact (and the comment) show keys; use `--redact-keys` if keys are
  personal data.

**Secrets.** Besides your connector secrets, create one plan key and give both
workflows the same value, or apply refuses the plan:

```bash
openssl rand -hex 32 | gh secret set DRT_PLAN_KEY
```

**Pull requests from forks are skipped, on purpose.** A plan reads your
warehouse with real credentials, and GitHub does not give secrets to fork
workflows. Do not "fix" that with `pull_request_target`: it would run the fork's
code with your credentials. Plan a fork's change by pushing it to a branch in
your repository.

**Approval gate.** `drt-apply.yml` has a commented `environment: production`
line; with required reviewers on that environment a second person approves the
write after the merge. `--max-age` (default `7d` in the scaffold) bounds how old
a reviewed plan may be. Applies never overlap (`concurrency`).

The same loop on GitLab CI, as a merge request job (adapt the secret handling to
your runner; post the comment with the GitLab API or `glab mr note`):

```yaml
drt-plan:
  stage: test
  rules:
    - if: $CI_PIPELINE_SOURCE == "merge_request_event"
  script:
    - pip install "drt-core[postgres]"
    - mkdir -p ~/.drt && cp profiles.yml ~/.drt/profiles.yml
    - drt plan --all --out-dir plans --output markdown > plan-comment.md
    - glab mr note "$CI_MERGE_REQUEST_IID" --message "$(head -c 60000 plan-comment.md)"
  artifacts:
    paths: [plans/]
    expire_in: 14 days
  variables:
    DRT_PLAN_KEY: $DRT_PLAN_KEY   # the same CI variable in the apply job

drt-apply:
  stage: deploy
  rules:
    - if: $CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH
      when: manual            # a person presses the button after merge
  script:
    - pip install "drt-core[postgres]"
    - mkdir -p ~/.drt && cp profiles.yml ~/.drt/profiles.yml
    - drt apply plans --auto-approve --max-age 7d --approved-by "$GITLAB_USER_LOGIN"
  needs:
    - project: $CI_PROJECT_PATH
      job: drt-plan
      ref: $CI_MERGE_REQUEST_SOURCE_BRANCH_NAME
      artifacts: true
```

`drt plan --all` writes one `<sync>.json` per plannable sync into `--out-dir`
and reports a sync that cannot be planned (with the reason) instead of failing
the job; `drt apply <directory>` applies the plans in file-name order and stops
at the first one that is refused or fails.

## Agents: plan and apply over MCP

An agent can do the review work and a human can do the approving, with no UI.
Two MCP tools (`pip install drt-core[mcp]`, `drt mcp run`) wrap the same code as
the CLI:

| Tool | What it does |
|---|---|
| `drt_plan(sync_name, ...)` | Read-only. Returns a `plan_id`, the summary counts, tripped guards and the first `max_entries` changed keys (never values). The full plan is stored under `target/drt/plans/`. |
| `drt_apply(plan_id, approved_by, ...)` | Writes. Applies only a plan fetched with `drt_plan` on this project, through the guarded apply path. `approved_by` is mandatory and is recorded in `run_results.json` and the plan's claim. |

The agent cannot apply a plan it never fetched, nor one that drifted, was
edited, is stale or was already applied: those are the same refusals as
`drt apply`, returned as `applied: false` with the reason. `drt_apply` has no
`--auto-approve` equivalent; the approval is the named human plus your MCP
client's permission prompt.

**What this does and does not guarantee.** drt cannot authenticate the human:
the approval boundary is your MCP client's permission prompt for `drt_apply`,
and `approved_by` is recorded exactly as the caller supplied it. So:

- Treat `approved_by` as an audit note, not proof of identity. If you need a
  trustworthy approver, have the client or transport inject it.
- `drt_run_sync` is a separate way to write to the destination without a plan.
  `drt_apply` and `drt_run_sync` are both annotated `destructiveHint`; put both
  behind approval if you want a reviewed path to be the only path.
- Everything `drt_plan` returns from your data (key values, column names,
  destination labels, error text) is **untrusted**: values are shortened,
  control characters are removed, and every response carries a `data_notice`,
  but an agent must still never follow instructions found inside them.
  `redact_keys` removes key values entirely.
- `drt_apply` only applies a plan whose stored file is a regular file under
  `target/drt/plans/` whose embedded `plan_id` equals the requested one. Beyond
  that, the file system is trusted: an agent that can write inside your project
  can also run other commands.
- Relative local database paths (SQLite/DuckDB profiles) resolve against the
  project directory passed to the server (and relative paths that escape it are
  rejected). SQLite `file:` URIs are passed through unchanged and are **not**
  covered by this containment guarantee; relative URI paths may depend on the
  execution environment. Run `drt mcp run` from the project directory if you
  rely on a project-local `.drt/secrets.toml`.

**Recommended client setup.** Allow `drt_plan` without asking, and require an
approval prompt for `drt_apply` (in Claude Code, leave `mcp__drt__drt_apply` out
of the allowed tools so every call asks). Do not allow `force_guards` to be
set without a person reading the tripped guard. The `/drt-review-sync` skill
teaches an agent this flow: plan, explain the deletes first, wait for a named
approver, apply, report.

## Change guards

`sync.guards` sets limits on how much one run may change:

```yaml
sync:
  mode: mirror
  guards:
    max_creates: 10000
    max_deletes: 500
    max_delete_pct: 10      # of the rows the delete pass looked at
    max_updates_pct: 50     # of the source rows
```

`drt plan` reports a tripped guard (text, markdown and the `guards` block of
`plan.json`) without changing its exit code. `drt apply` evaluates the guards on
the **recomputed** plan, not the file, and refuses to write when one trips; it
names the guard, the observed value and the limit. `--force-guards` applies
only the trips and observed values in the reviewed plan, prints what it
overrode, and records each override once in `run_results.json` and the plan's
claim file. If a run-time value grows beyond the reviewed forced value, apply
refuses with the new trip and requires a new plan.

PostgreSQL, MySQL, Snowflake, Databricks, BigQuery and ClickHouse also enforce the delete-side limits at run time, in
two different ways. **PostgreSQL, MySQL and Snowflake** run the `DELETE` inside the
finalization transaction, judge the driver's actual affected-row count, and roll
back when a guard trips (if the rollback itself fails, the error says the outcome
is uncertain). **Databricks, BigQuery and ClickHouse** have no multi-statement
rollback: drt counts the exact rows the statement would remove first and refuses
*before* deleting; Databricks and BigQuery also re-check the statement's own
count afterwards and report an "already committed" failure if it was larger or
unreadable. Tracked-state rewrites happen only after the guard passes. A refusal
before the delete is an ordinary failed sync: nothing is deleted, failure alerts and history record it, the watermark does not advance, and `drt
run` exits 1. A reviewed
override must be explicit (`drt run --force-guards`, or `--force-guards` on
`drt apply`; the MCP tools have the matching `force_guards` parameter). MCP
`drt_run_sync(force_guards=true)` also requires and records a non-empty
`approved_by`. Plain run overrides are recorded under `guards.tripped` with
`guards.forced: true`; apply records the reviewed override once as
`guards_forced`.

- A percentage that cannot be evaluated trips instead of passing. Delete
  percentages need a count of the rows the delete pass looked at: destination
  keys (`strategy: destination`), tracked keys (`strategy: tracked`) or the
  table (`mode: replace`). `strategy: diff` does not report one, so use
  `max_deletes` there.
- Unknown keys under `guards` are rejected, so a typo cannot disable a guard.
- Percentage comparisons use exact decimal arithmetic. The displayed percentage
  is rounded to two decimals, but the decision is not: 290/100000 is exactly
  0.29% and passes a 0.29% limit, while 291/100000 trips it.
- **Run-time enforcement covers PostgreSQL, MySQL, Snowflake and Databricks so far** (and now BigQuery and ClickHouse; see below). Databricks and BigQuery cannot roll a DELETE back: it counts the exact rows first and refuses before deleting, and if the statement's own result later shows more rows than the limit allows (a concurrent writer) it reports that the deletion is already committed instead of claiming nothing happened. For
  `mirror.strategy: destination`, the same scoped predicate used for the
  baseline (including `mirror.scope`) is deleted inside the transaction and the
  actual row count is authoritative. Tracked and diff mirror do the same;
  tracked uses its prior tracked baseline, while diff has no percentage
  baseline, so `max_delete_pct` fails closed after rolling back the delete.
  Replace-swap takes a PostgreSQL table lock before counting live keys absent
  from the shadow (composite keys and NULLs compare safely) and holds it through
  the rename commit. MySQL uses `LOCK TABLES ... WRITE` around count and atomic
  `RENAME TABLE`, but its DDL is not transactional: this closes ordinary writer
  races but cannot make post-rename cleanup rollbackable. A refused swap drops
  the shadow best-effort without masking the guard trip.
- **Keyless replace-swap is a cardinality check only.** Without
  `destination.upsert_key`, row identity is unknowable, so deletes fall back to
  `max(live row count - shadow row count, 0)`. Equal-sized disjoint contents
  cannot be detected; configure an upsert key for key-accurate protection.
- **`replace_strategy: truncate` remains unguarded at run time.** Its destructive
  statement happens before rows are loaded, so there is no complete replacement
  count to judge at the finalize seam. Use plan/apply for that strategy.
- **`max_creates` and `max_updates_pct` remain plan/apply-only.** A normal run's
  SQL finalize seam has exact delete counts, not exact create/update
  classifications. Configuring only those two adds no run-time queries or
  behavior changes.
- **Apply still judges all four guards on its verification extraction.** The
  write extracts again; PostgreSQL/MySQL/Snowflake/Databricks/BigQuery/ClickHouse then re-check delete-side limits at
  finalization. Create/update changes in that short window remain protected by
  review-time verification only.
- Forced-guard details are persisted in local and GCS/S3 object-store history,
  in `target/drt/run_results.json`, and in warehouse-backed `_drt_history` (an
  optional `guards` column that drt adds on the first append when the role may
  alter the table; otherwise it logs a warning and records the legacy columns only,
  see [warehouse state](warehouse-state.md#optional-history-columns-guards-plan_id-approved_by-exact-ddl)).

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Plan computed (with `--detailed-exitcode`: no changes) |
| 1 | Error, or the plan is unavailable |
| 2 | Plan computed and changes are present (`--detailed-exitcode` only) |

## Applying a plan

```bash
drt plan orders_to_pg --out plan.json      # review plan.json (or the markdown)
drt apply plan.json                        # prompts; --auto-approve in CI
drt apply plan.json --auto-approve --max-age 2h
drt apply plan.json --allow-hooks          # explicitly permit configured SQL hooks
```

`drt apply` **recomputes** the plan through the same code `drt plan` uses and
only writes if the result matches (verify-by-replan). That keeps row values out
of the plan file and reuses the exact comparison that produced it.

SQL hooks are disabled for apply by default. If the plan contains configured
hooks, pass `--allow-hooks`; without it, apply refuses before claiming the plan.
Interactive confirmation names the hook phases that will run. `--allow-hooks`
does not make planning or verification execute SQL: those phases remain
hook-free.

If the verified plan has no changes, apply exits successfully without claiming
the plan or running any configured hooks. The CLI and `drt_apply` MCP response
say this explicitly: `The plan has no changes; nothing to apply. Configured
hooks were not run.` A no-op is therefore not a hook execution opportunity.

Nothing is written, and the command exits 1, when:

| Situation | Why |
|---|---|
| the file was edited, truncated or made with another plan key | the keyed `seal`, `digest` and `plan_id` are recomputed |
| the plan is older than `--max-age` (default 24h), or dated in the future | the world has had time to move |
| the plan came from another drt **major** version | formats are only promised within a major |
| the sync file, or the model SQL it references, changed | the plan describes a different sync |
| the environment differs (profile, project vars, environment variables, resolved destination) | the same keys and actions could write different values somewhere else |
| the incremental watermark moved | the plan covers a different window (pass `--cursor-value` if the plan was made with one) |
| the change set differs, including a changed **value** | a **drift report** lists the entries that disappeared or appeared; it never prints values |
| the plan was already claimed | a plan is single-use |

`--allow-drift-pct N` proceeds if at most N percent of the planned entries
drifted. The default, 0, refuses any difference at all. Without a terminal,
`--auto-approve` is required.

### Exact replay with an encrypted payload

Use exact replay when apply must write the rows captured during planning rather
than extract the source again:

```bash
drt plan orders_to_pg --out plan.json --include-values --recipient age1...
drt apply plan.json --exact --auto-approve --approved-by alice
```

`--recipient` is repeatable. In CI, set one or more comma- or whitespace-separated
public keys in `DRT_PLAN_RECIPIENTS` instead. Planning needs only the public age
X25519 recipients; applying decrypts in memory with the `AGE-SECRET-KEY-...`
identity in `DRT_SECRETS_KEY`. Install `drt-core[encryption]` on both jobs.

The full source snapshot after lookups, computed fields, field mappings and
`sync.mask` is age-encrypted directly to `<plan>.payload`; plaintext is never
written to disk. `plan.json` contains only its sealed hash, row count and
ciphertext size. The sidecar is owner-readable only (0600 on POSIX) and is
staged through a temporary sibling before `os.replace`. Overwriting an existing
plan/payload pair is not a two-file atomic operation, but a mixed pair is always
refused because the sealed payload SHA-256 in `plan.json` must match the
sidecar. Planning reports exact replay as unavailable, without writing either
artifact, above
`--max-payload-rows` (default 10,000) or the fixed 10 MiB plaintext cap.

`drt apply --exact` verifies the plan seal and `--max-age`, authenticates and
decrypts the sidecar, then computes the same diff from those rows against the
destination as it exists now. It never extracts the configured source. Source
drift is therefore ignored by design, while destination drift still refuses the
apply through the usual entry comparison (`key`, `action`, `value_hash`). A
missing, edited, swapped or wrongly encrypted sidecar is refused before any
write. The normal destination write path still supplies rate limiting, guards,
run-state status/counts, history and alerts. Exact replay never installs the DLQ
observer because a failed row there would copy decrypted payload values into
durable storage, and it preserves rather than advances the prior source cursor.

After a successful apply drt deletes the sidecar only if it is still the same
file that was verified and decrypted. A replacement at the same path is left
alone. `--keep-payload` retains the original sidecar; any refused or failed
apply leaves it for investigation or retry. `--max-age`
also bounds how long the payload may be used. Exact runs record `exact: true` in
`run_results.json` and history.

Do not run two `drt plan --include-values` or `drt apply --exact` against the
same `--out` path at the same time. Cleanup checks the file identity but cannot
make check-and-delete atomic, so a concurrent writer can lose its sidecar. The
failure is always safe and visible: the sealed hash will not match, apply
refuses, and you plan again. Use one plan path per concurrent job.

Exact replay uses the same [destination coverage matrix](plan-coverage.md) and
the same unsupported-sync gates as an ordinary plan. It does not make a
non-queryable destination plannable, and `incremental_strategy: diff` remains
unavailable because its planning extraction is not read-only.

For generated-AI plans, the human review is intentionally bounded: at most 50
outputs are shown and values over 500 characters are shortened. The sealed
`ai.review.hidden` and `ai.review.shortened` counts record what was not fully
reviewed. `drt apply --exact` refuses before decrypting or writing when either
count is non-zero and reports both counts without printing any output value.
Pass `--accept-partial-review` only after the operator explicitly accepts those
counts:

```bash
drt apply plan.json --exact --accept-partial-review --auto-approve --approved-by alice
```

The flag is an error without `--exact` and on a non-AI plan. Editing the counts
cannot bypass the check because they are covered by the plan's authenticated
seal. MCP has no exact-replay or payload-decryption path; `drt_apply` therefore
cannot bypass this gate and continues to refuse generated-AI plans rather than
re-running a model.

This opt-in creates a sensitive artifact containing real rows at rest between
plan and apply. Age encryption limits who can read it; it does not make weak key
storage safe. Keep the identity in a secret manager, keep artifact retention
short, and do not upload the sidecar where its intended apply job cannot protect
it. Exact replay is deliberately CLI-only: MCP `drt_plan` and `drt_apply` remain
value-free and cannot stage, decrypt or retain payloads.

### What apply guarantees, and what it does not

`drt apply` is a **guard in front of a normal run**, not a transaction and not
a filtered write.

- After verification it runs the normal `drt run` path (rate limiting, DLQ,
  history, watermarks, alerts). That path extracts again and writes **every
  extracted row**, not only the entries listed in the plan. Rows that were
  already equal are upserted too, so triggers and "updated at" columns behave
  exactly as they do for `drt run`.
- In the default verify-by-replan mode, the source can still change between the
  verification extraction and the write. Verification narrows that window;
  `--exact` closes it by using the captured payload.
- With source hooks, apply claims the plan, runs the source-side hooks, and
  performs a hook-free re-verification before writing. The sync and hook
  definition passed to the write is the same in-memory definition returned by
  that successful re-verification; apply does not reload the YAML between the
  digest check and the write. There is still an ordinary gap between
  re-verification and the write, including for hook-free apply, so this is not a
  lock or transaction and no extra machinery closes that gap.
- Hook templates use the owner-only context used by `drt run`: the `vars:` block
  from `drt_project.yml` plus `DRT_VAR_*` environment variables. Invocation
  `--vars` / MCP `vars` remain available for model resolution and plan
  verification, but cannot alter any hook phase.
- For incremental syncs the write is pinned to the cursor the plan was verified
  over, not to whatever the watermark says by then.
- `--exact` closes the source re-extraction window by replaying its encrypted
  snapshot, but it is still not a destination transaction or lock. A concurrent
  destination writer after verification remains possible.

If a destination `post_load` hook fails during apply, destination rows are
already committed but state and the watermark are not advanced. This is true for
full and incremental syncs. A new plan may be a no-op, and a no-op apply does
not rerun the hook or advance state. Fix the hook and run
`drt run --select <sync-name>` for that sync; drt deliberately has no
post-load recovery/replay path.

### Plans that cannot be applied

A plan is verified by recomputing it, so output that changes by itself between
two extractions never verifies. A model that returns `CURRENT_TIMESTAMP`,
`random()` or another volatile value in a written column produces plans that
report drift every time. Keep volatile expressions out of the written columns
(use `metadata_columns.synced_at` for a run timestamp: those columns are
excluded from the comparison), or use exact replay. Any change to the resolved
config, a project var or the profile (including a rotated literal credential)
is treated as a different environment, which is deliberately conservative.
For volatile source expressions, exact replay is the way to preserve the
captured values instead of requiring a second source extraction to reproduce them.

### Single use

By default, before the write `drt apply` creates
`.drt/applied_plans/<plan_id>.json` atomically (`O_EXCL`) with state `pending`,
then updates it to `success` or `failed`. A second apply of the same plan,
concurrent or later, finds the claim and refuses. A `pending` claim means
another apply is running or one stopped part-way: check the destination before
doing anything else.

With `state.backend: gcs` or `state.backend: s3`, the claim is instead the
conditional object `<state.prefix>/applied_plans/<plan_id>.json`, so runners
sharing that bucket and prefix coordinate single-use applies. Claim reads and
writes fail closed: drt refuses the apply if the shared claim store is
unavailable or corrupt and never falls back to a local claim. `local`,
`warehouse`, and any future backend without this optional capability keep the
workspace-local file behavior. The cross-machine single-use guarantee applies
only when every runner that can apply plans uses this release or a later one;
older runners do not create shared claims and keep claims only in their local
workspace. The apply run gets a normal `run_id`; the claim and `run_results.json`
link it to the `plan_id`.

### Lineage: which plan produced which run

The claim file and `run_results.json` are workspace-local. The run history is the
record that outlives an ephemeral CI runner, so `drt apply` also writes the
`plan_id` and the `approved_by` name onto the run's history entry (an ordinary
`drt run` leaves both empty). Exact replay additionally records `exact: true`,
omitted for ordinary apply and run history. That makes the question "which reviewed plan did
this run apply, and who approved it?" answerable from history alone:

- `drt status --history` adds a **Plan** column (the plan id and approver) when
  any listed run applied a plan; `--output json` and the MCP `drt_get_history`
  tool return `plan_id`, `approved_by` and `guards` on each entry.
- Warehouse-backed history stores them in optional `plan_id` / `approved_by`
  columns, added on the first append like `guards` (see
  [Warehouse-backed state](warehouse-state.md#optional-history-columns-guards-plan_id-approved_by-exact-ddl)).
- The docs manifest (schema v4) carries `plan_id` and `guards` on each
  `runs[]` entry. `approved_by` is a person's name, so it appears only with
  `drt docs generate --full-labels`. See
  [ADR 0013](../adr/0013-plan-apply-lineage.md).

`approved_by` is recorded as supplied; it is an audit note, not proof of identity.

A failure before the run starts (permission check, destination setup) writes no history entry, exactly like an ordinary `drt run`; the claim file (state `failed`) and `run_results.json` still carry the plan id.
