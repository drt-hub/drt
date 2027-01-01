# ADR 0030 — Finalize only after a successful sync

- **Status:** Accepted 2026-12-14 (owner approved; outcome-aware finalize redesign remains unimplemented)
- **Issue:** none yet (follow-up of the closed DuckDB replace PR #1423 and the SQL Server replace rejection)
- **Relates to:** [ADR 0007](0007-protocol-stability-policy.md) (frozen
  Protocols and additive capabilities), [ADR 0016](0016-managed-destination-tables.md)
  (write-state cleanup), [ADR 0021](0021-windowed-backfill.md) (per-window
  finalization), [ADR 0023](0023-non-idempotent-create-retries.md) (commit-aware
  retries), and [ADR 0028](0028-ai-enrichment-step.md) (AI failures and stops).

## Context

### The failure mode

A multi-batch destructive operation cannot be made atomic by a destination when
the engine may call its finalization hook after only a prefix of the source has
been processed. sync.mode: replace may truncate, delete, or promote a shadow;
mirror deletes keys not observed; swap implementations change the live table
name. A destination can make each batch transactional, but it cannot infer from
load() calls that extraction reached the end of the source.

The current engine has two different hooks. Non-staged destinations may expose a
duck-typed finalize_sync(config, sync_options) after the batch body
(drt/engine/sync.py:2851-2866). The outer run_sync() finally always calls
reset_write_state(config, sync_options) on every real exit, including raised
exceptions and interruption (drt/engine/sync.py:1074-1105). The latter is
cleanup, not acknowledgement. drt retry follows the same reset-only rule and
deliberately does not call finalize_sync() (drt/cli/commands/retry.py:63-71,
:102-112).

The gap is that a cooperative stop sets SyncResult.interrupted and returns; the
body then reaches finalization unless a destination happens to inspect the
private _interrupted flag. Fail-fast and fatal row/lookup outcomes can also
break the batch loop with a partial result rather than raise. The engine's own
comments already identify the unsafe case: promoting a partial shadow or
running a destructive mirror delete must not happen after interruption
(drt/engine/sync.py:2753-2761). **Verified in this checkout.**

This was found while reviewing PR #1423. SQL Server and DuckDB therefore reject
replace today. Their rejection is safe, but it leaves a useful destination
capability unavailable. The same audit must cover staged finalize(): it is a
commit boundary for an accumulated upload/job, not ordinary cleanup.

### Compatibility boundary

Destination is frozen and contains only load(); ModeCapable is also a frozen
optional capability (drt/destinations/base.py:151-183, :342-364). ADR 0007
explicitly prohibits widening an existing Protocol or adding an “optional”
method to it. finalize_sync() is currently duck-typed rather than part of a
Protocol. ADR 0015 has no finalization contract; no change to its catalog
metadata is required.

## Decision

### 1. Define completion in the engine, not in a destination

Introduce an internal RunOutcome/completion calculation in drt/engine/sync.py.
The destructive commit outcome is complete only when all of these hold:

- the sync body returned normally;
- extraction consumed the source (no stop_event, fail-fast, fatal lookup,
  contract failure, or AI-step stop); and
- the aggregate result has no failed rows. Staged work is then committed by
  staged finalize(); its returned failure changes the run to abort.

An exception, interrupted=True, failed > 0, an unconsumed stream, or an
unforced guard failure is abort. A forced guard is an explicit operator
approval, so it does not by itself prevent commit. A dry run/plan is neither a
destination commit nor an abort cleanup. skipped is not by itself failure; the
configured destination still decides whether that result is valid for its
non-destructive modes.

Under this decision, the observer is downstream of the commit decision:
on_sync_completed is emitted only after successful finalization and
state/watermark persistence remains the observer's responsibility;
on_sync_ended is still the unconditional flush for DLQ and other buffered
observer state. An observer event must not be treated as destination commit
acknowledgement (drt/engine/sync.py:2926-2929, :1107-1115).

**Exception (2027-01-01, owner decision):** DuckDB `replace` with `on_error: skip`
keeps its shipped behaviour and replaces the table with the accepted rows when
some rows were rejected. It still never finalizes an interrupted run or an
unconsumed source. Changing this would break existing users.

### 2. Add an optional outcome-aware finalizer, without changing frozen Protocols

Add a new @runtime_checkable capability, tentatively OutcomeAwareFinalizer,
with distinct methods:

    def commit_sync(config, sync_options) -> SyncResult | None: ...
    def abort_sync(config, sync_options) -> None: ...

The distinct names avoid the runtime-checkable structural-typing trap where an
old two-argument finalize_sync() would accidentally satisfy a new three-argument
Protocol. commit_sync() is the only method allowed to perform the destructive
cutover/delete. abort_sync() may discard an incomplete shadow, staging table, or
transaction, but must not modify the live target. Both are best-effort only
within their documented transaction boundary: if commit_sync() reports an
ambiguous delivery/commit failure, the engine must not blindly call abort_sync()
and must surface the uncertainty.

For backward compatibility, an existing duck-typed finalize_sync() remains a
legacy commit hook. The engine calls it only for complete; on abort it calls
abort_sync() when the new capability is present, otherwise only the existing
cleanup path. Existing finalizers must be migrated or explicitly verified to
clean uncommitted state from reset_write_state() before their mode is claimed
under the new guarantee. reset_write_state() remains unconditional cleanup and
never means commit.

### 3. Call-path contract

| Path | Complete work | Incomplete work |
|---|---|---|
| ordinary run / MCP run | commit_sync() or legacy finalize_sync() | abort_sync() if available; never a destructive finalizer |
| raised source/destination/state error | none | abort cleanup, then unconditional reset |
| cooperative SIGINT/SIGTERM (stop_event) | none | abort cleanup, then reset; return partial |
| on_error: fail, unforced guard, AI refusal/stop, fatal lookup/contract | none | abort cleanup, then reset; preserve DLQ/state semantics |
| staged destination | call staged finalize() only after complete | do not commit staged work; reset/cancel it |
| drt plan / dry run | none | no destination abort needed; preview cleanup only |
| drt retry | neither commit nor abort finalizer | replay batches, reconcile/drop successful DLQ ids, reset only |

drt retry is not a full source snapshot. Non-dry-run retry must reject
replace/mirror until a separate retry-safe design exists; it must not let a DLQ
subset trigger truncate, swap, or mirror deletion. Existing DLQ
reconciliation remains fresh-read, identity-based reconciliation
(drt/state/dlq.py:339-355).

**Implementation note (2026-12-23):** `drt retry` now refuses `sync.mode: replace`.
It still accepts mirror: a replay calls only `load()`, which upserts the queued rows,
and never the finalizer that deletes. Refusing mirror as well remains open.

Windowed backfill applies the rule per window: commit/complete, then flush the
DLQ and checkpoint the window; an interrupted, failed, or finalizer-failed
window aborts and remains resumable. This matches ADR 0021's existing ordering
(docs/adr/0021-windowed-backfill.md:364-377, :687-697). Normal exact
plan/apply replay is a complete run when its captured rows finish; it preserves
the existing cursor rule. drt plan and AI dry-run never commit. AI provider
refusal, invalid output, delivery-unknown, or a future stop that leaves a
partial stream is abort; provider-specific details remain governed by ADR 0028
and ADR 0023. Current AI execution is still dry-run-only in this checkout.

Hooks run before extraction or are currently rejected by the hook capability
gate; a hook exception is abort. A future post-load/on-run-end hook must run
before the completion decision only if its contract says it is part of the
sync, and must not turn an incomplete run into a commit. **The exact future
hook ordering is unverified and requires a separate ADR 0022 implementation.**

### 4. Destination obligations

Destinations with only per-batch writes, including ordinary API/file-style
destinations, do nothing. reset_write_state() implementations that only close
clients or clear caches also do nothing beyond their current cleanup contract.

Existing destructive finalizers (Postgres, MySQL, Snowflake, Databricks,
ClickHouse and BigQuery) need a follow-up audit: their legacy commit hook must
be gated by the engine, and their abort path must remove incomplete staging
without touching the live target. BigQuery already rejects interrupted mirror
finalization and cleans scratch objects in reset; Postgres/MySQL explicitly
drop failed swap shadows. The generic SQL-base interruption behavior and the
exact cleanup guarantees of every dialect are **not fully verified** here.

SQL Server and DuckDB are the first new users: implement OutcomeAwareFinalizer,
keep ModeCapable closed until the abort/commit contract is tested, then expose
replace. No destination may infer completion from “the last load() returned”.
Driver-specific atomicity, crash recovery, and remote DuckDB/MotherDuck
semantics remain **unverified** until live/local tests prove them.

## Consequences

- Destructive finalization has one engine-owned success gate and an explicit
  abort vocabulary without changing Destination, ModeCapable, or third-party
  implementations.
- Incomplete replace/mirror runs leave the live target untouched where the
  destination can clean its staging; cleanup failures remain visible warnings
  or delivery-unknown outcomes, not silent success.
- Legacy finalizers remain temporarily supported, so migration is additive, but
  they cannot claim the new guarantee until their cleanup is audited.
- drt retry becomes deliberately conservative for destructive modes; operators
  may need a normal run or a new reviewed replay operation instead.

## Implementation plan

1. **Narrow first PR:** add RunOutcome, the optional capability, a single engine
   dispatch helper, and the completion gate for staged and non-staged
   finalization. Preserve legacy success-only dispatch and unconditional reset.
   Add no new destination mode and no config change.
2. Add a fake destination contract suite recording commit_sync, abort_sync,
   legacy finalizer, reset, and staged-finalize calls across success, raised
   exception, SIGINT/stop event, fail-fast, guard failure, and drt retry.
3. Audit existing destructive destinations and move safe staging cleanup into
   abort/reset as needed; add contract tests before changing their capability
   declarations.
4. Enable SQL Server and DuckDB replace as separate, narrow follow-up work,
   with real local-database tests for partial batches, interruption, cleanup,
   commit, and ambiguous commit handling.

**Implementation status (2026-12-23):** SQL Server `replace_strategy: truncate`
shipped in v1.5.0. DuckDB now ships a narrow staged
`replace_strategy: truncate` implementation using the current success-gated
legacy `finalize_sync()` plus unconditional reset cleanup. The outcome-aware
`commit_sync` / `abort_sync` redesign described by this ADR remains unshipped;
the original follow-up plan is otherwise historical.

## Test strategy

Unit tests must prove call ordering and that no destructive finalizer is called
when complete is false. Contract tests must assert that reset runs exactly as
the existing lifecycle promises, that abort never commits, and that a retry
never finalizes a DLQ subset. Add engine tests for plan/apply exact replay,
per-window backfill checkpoint ordering, AI failure/stop outcomes, and hook
exceptions. Destination tests must inspect the target after every abort path;
mock-only SQL cannot establish truncate/delete/swap atomicity. Live cloud,
MotherDuck, hard-kill recovery, and driver behavior not covered by these tests
are **not verified**.
