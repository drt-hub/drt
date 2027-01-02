# ADR 0036 — Progress after a non-row batch failure

- **Status:** Proposed
- **Issue:** #1439
- **Relates to:** [ADR 0023](0023-non-idempotent-create-retries.md) (ambiguous
  delivery and replay safety), [ADR 0030](0030-finalize-only-after-success.md)
  (incomplete runs must not commit destructive work), and [ADR 0007](0007-protocol-stability-policy.md)
  (frozen protocols and additive capabilities)

## Context

Today, the engine advances its in-memory cursor to the maximum cursor observed
in a source batch before calling `destination.load()`
(`drt/engine/sync.py:4644-4659`). A load exception is raised directly from the
batch call (`drt/engine/sync.py:5280-5295`); unlike a row-attributed result, it
does not produce a resumable `SyncResult`.

The completion event is emitted only on the normal return path
(`drt/engine/sync.py:6306-6313`). `StatePersistingObserver` persists state and
the watermark from that event (`drt/engine/observer.py:475-588`), while the
outer `finally` only performs destination reset and observer cleanup
(`drt/engine/sync.py:2958-2999`). Therefore, after an earlier batch has
committed and a later non-row batch error aborts the run, the previous cursor
remains durable and the CLI exits unsuccessfully (`drt/cli/commands/run.py:186-205`,
`1574-1616`). An insert-mode rerun re-extracts and resends the committed prefix.

The existing row-failure path intentionally rolls back to the run-start cursor
because extraction is not promised to be ordered by `cursor_field`
(`drt/engine/sync.py:5448-5478`). ADR 0023 also establishes that arbitrary
external destinations cannot be made exactly-once without a destination key or
transaction. Simply persisting the maximum cursor seen in the failed batch
could skip rows that were not committed.

## Options

| Option | Incremental cursor | Full syncs | State and exit status |
|---|---|---|---|
| **1. Always checkpoint the last successful batch** | Persist the preceding batch's cursor after a later batch error. This is the smallest code change, but is unsafe for unordered streams, duplicate cursor values, and ambiguous failure inside the current batch. | No cursor exists, so a rerun still replays the committed prefix unless a separate batch offset/manifest is added. | Save `partial` state and return nonzero. It can silently skip rows, so reject. |
| **2. Capability-gated prefix checkpoint** | An additive source capability promises an ordered, exclusive cursor boundary. After each successful load, retain that boundary. On a later non-row batch failure, persist only the last acknowledged boundary; the failed/unknown batch is re-extracted. | No safe cursor checkpoint is available. Preserve current full-sync replay behavior; a full-sync resume manifest is out of scope. | Save `partial` state with committed-row count, error, and boundary when the capability is present; keep nonzero exit status. Without the capability, retain current no-advance behavior. |
| **3. Run manifest or destination-level idempotency** | Record batch identities and resume or deduplicate them on rerun, regardless of source order. | A manifest or stable destination key could resume/deduplicate full syncs too. | Persist a partial run record and return nonzero; requires new durable state, recovery, and destination contracts. |

## Recommendation

Choose **Option 2**, as the smallest safe change. Add a new optional,
additive capability rather than widening the frozen `Source` or `SyncObserver`
protocols. The capability must explicitly guarantee that a persisted boundary
excludes every previously acknowledged row and that later extraction cannot
yield an older unacknowledged cursor. The engine must update the candidate only
after `load()` returns success, never from the batch that raised or returned an
unattributed failure. A matching optional observer capability should persist a
`partial` state checkpoint; `on_sync_completed` must remain a completion event,
not a failure checkpoint.

This removes committed-prefix replay for sources that can prove the invariant,
without turning the current conservative rollback into an unsafe global rule.
It does not claim exactly-once delivery for the failed batch: a destination may
have committed before raising, so ADR 0023's reconciliation/idempotency rules
still apply.

## Compatibility

Existing sources and custom observers do not opt in, so their behavior is
unchanged. Existing users that opt into the capability will observe a partial
cursor surviving a failed run: the next incremental run will not replay the
acknowledged prefix. Automation must continue to treat the run as failed because
the exit status remains nonzero. Users who currently rely on rerunning a failed
run to resend the prefix for repair must use an explicit replay or reset path.

Full syncs and unordered incremental sources retain their current duplicate-risk
behavior. Eliminating that risk for full insert syncs requires Option 3 and a
separate decision; advancing a cursor or inventing a batch offset cannot solve
it safely.

