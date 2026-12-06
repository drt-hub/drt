# MotherDuck: what is verified, and what still needs a live check

- **Purpose:** inputs for [ADR 0026](../adr/0026-duckdb-and-motherduck-destination.md), PR 1 (fact-check) and PR 7 (live smoke). This is research, not a decision.
- **Fetched:** 2026-12-06, from MotherDuck's public documentation pages listed below.
- **Reliability note:** the pages were read through a summarising fetcher, so quotes are near-verbatim and must be re-read on the page before they are cited in user-facing docs. Nothing here was tested against a live MotherDuck account, and `duckdb.org` pages were not read directly.

## Confirmed by MotherDuck documentation

### Connection and token

| Fact | Source |
|---|---|
| Python connects with `md:` or `motherduck:`; `md:my_db` selects a database; `md:?motherduck_token=<token>` passes a token in the string. | [Installation and authentication](https://motherduck.com/docs/getting-started/interfaces/client-apis/connect-query-from-python/installation-authentication/) |
| "If an environment variable named `motherduck_token` is set, it will be used automatically." The config-dict form is `duckdb.connect("md:", config={"motherduck_token": ...})`. Environment variables are recommended over hard-coded tokens. | [Connecting to MotherDuck](https://motherduck.com/docs/key-tasks/authenticating-and-connecting-to-motherduck/connecting-to-motherduck/) |
| `motherduck:` appears only on the Python install page; the connecting page does not mention it. | both pages above |
| Clients older than DuckDB 1.5.2 still need `session_hint` for a session name. | connecting page |

### DuckDB client versions: sources disagree

- The Python page and the version-lifecycle page ([schedules](https://motherduck.com/docs/troubleshooting/version-lifecycle-schedules/)) say MotherDuck supports DuckDB clients **1.4.1 through 2.0.1** (minimum 1.4.0 in the global and us-east-1 regions, 1.4.1 elsewhere).
- A search summary of the release notes said 1.4.1 to 1.5.6. It could not be reconciled with the pages above.
- **Do not pin a version from this document.** Read the lifecycle page directly first.
- Older clients: "Connections using that DuckDB version are blocked" at end of life.

### Free tier ("Lite")

Source: [pricing](https://motherduck.com/product/pricing/) (dynamic page: verify prices there).

- Starts at $0; no credit card is required for the free trial or the Lite plan.
- Up to 3 internal active users and **2 service accounts**.
- 10 hours of Pulse compute per month included (Pulse is the only instance type on Lite); overage is $0.60 per CU hour.
- 10 GB of storage free, then $0.04 per GB per month.
- Snapshot retention up to 1 day; preset roles only; community support only.
- **Not stated:** a database-count limit, a concurrency limit, an open-source or start-up credit programme. Whether a Lite service token can write is an inference (two service accounts and read/write tokens are documented), not a stated fact.
- Terms: the [Fees Addendum](https://motherduck.com/fees-addendum/) says free accounts are for "internal business purposes" and MotherDuck "may suspend a Free Account at any time and for any reason". It has no explicit term on CI or automated use.

### Writes and concurrency

Source: [Reads and writes](https://motherduck.com/docs/concepts/compute/reads-and-writes/).

- "Each database has one writer and any number of readers." Only the read-write Duckling of the owning account writes.
- One writer means one Duckling, not one connection: several connections from the owner's account can write at once. Writes commit unless they change the same row; the second transaction on the same row fails immediately (no row locks) and must be retried.
- Writes do not block reads. A single transaction writes to one database.
- Throughput does not rise with more concurrent writers on one Duckling. "MotherDuck is built for bulk loads, not high-frequency single-row transactions"; buffer streams into micro-batches.
- Read scaling ([page](https://motherduck.com/docs/key-tasks/authenticating-and-connecting-to-motherduck/read-scaling/)): read-scaling tokens are `SELECT`-only, replicas are eventually consistent ("may lag a few minutes").
- Isolation levels are not described on the pages read.

### SQL surface

Source: [Architecture and capabilities](https://motherduck.com/docs/concepts/architecture-and-capabilities/).

- "MotherDuck doesn't support the full range of DuckDB SQL." Listed as unsupported: custom Python/native UDFs, server-side attach of PostgreSQL/SQLite and other databases, custom or community extensions.
- Queries are routed between local DuckDB and the cloud (dual execution).

### Service accounts and tokens

Source: [Manage service accounts and tokens](https://motherduck.com/docs/key-tasks/service-accounts-guide/manage-service-accounts-and-tokens/).

- A token identifies the service account; access comes from roles (role changes can take up to 10 minutes to propagate).
- Rotate by creating the replacement before revoking the old token; a revoked token cannot open new connections but existing ones may keep working for 10 minutes or more.
- Deleting a service account immediately revokes its tokens and **permanently deletes data it owns**.
- A token created without `ttl` stays valid until revoked ([create-token API](https://motherduck.com/docs/sql-reference/rest-api/users-create-token/)); the `ttl` format and maximum are not stated.

## Not found, so it needs a live check (ADR 0026 PR 7)

- Whether `INSERT ... ON CONFLICT DO UPDATE` and `MERGE` work on MotherDuck, and `CREATE TABLE`, `ALTER TABLE ... ADD COLUMN`, `COPY`, appender and Arrow ingestion over `md:`.
- Database-count or concurrency limits on Lite; API rate limits and connection limits.
- Token maximum `ttl`; how to request a read-write versus read-scaling token through the API.
- Isolation-level wording; any explicit rule on automated or CI use of a free account.

## What this means for the destination design

- The local-file destination (ADR 0026 PRs 1-3) rejects `md:` and `motherduck:` URIs. That stays true until the checks above have run against a real account.
- Keep drt's write path to **one connection per run** and treat a same-row conflict as retryable only if the live check shows the error is distinguishable; do not add automatic write retries on guesses.
- A live smoke needs one Lite account and one service token stored as a repository secret. That is an owner decision (spend: none expected on Lite, see the pricing facts above); no account has been created.
