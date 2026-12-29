# DLQ and incremental watermark ordering

## The problem

An incremental sync uses its watermark as a promise about source progress:
records at or below the saved value will normally not be fetched again. A row
that the destination rejects is instead placed in the dead-letter queue (DLQ)
for inspection or replay.

That creates an ordering choice. If drt saves the new watermark before the DLQ
write is durable, a DLQ outage can leave the rejected row behind the watermark
with no automatic way to find it again. The sync may look successful while its
failure record was lost.

## Options

### 1. Advance the watermark first

The sync saves its state and watermark, then tries to write the DLQ on a
best-effort basis.

This keeps the source moving and avoids failing a run because an operational
side system is unavailable. The cost is correctness: if the DLQ write fails,
the rejected rows are skipped on the next incremental run. Operators may see a
warning, but there is no durable record to replay.

### 2. Write the DLQ first, then advance the watermark

The sync waits for the buffered DLQ entries to be accepted before it persists
completion and the new watermark. If the DLQ write fails, the run fails and the
old watermark remains in place. The source rows are fetched again on a later
run, so they can be delivered again or recorded in the DLQ after the outage is
fixed.

This is the behavior implemented by #1452 for ordinary incremental runs whose
configuration sets `cursor_field`. The completion flush is acknowledged by the
composite observer, so the state observer does not run after a failed flush.
The entries remain buffered for another attempt in the same process; if the
process itself dies, the unchanged watermark still makes the source window
eligible for re-extraction. Successful rows in that window may also be sent
again, so destinations should use their normal idempotency or deduplication
protections.

Full and replace runs do not persist an incremental watermark, so they retain
the previous best-effort DLQ cleanup behavior. Their buffered entries are
flushed after completion, and a DLQ write failure is warned about rather than
turning the run into a completion failure.

The public `DlqBackend.append()` method remains the compatibility boundary.
Backends that implement the optional private `_append_strict()` capability get
the non-evicting, ID-aware merge used by incremental completion. A third-party
backend that only implements `append()` is still accepted: a successful
`append()` is treated as the acknowledgement, while an exception it raises is
propagated through the incremental completion boundary.

### 3. Add a durable spool or make both writes transactional

drt could first write failed rows to a durable local or remote spool, retry the
DLQ delivery asynchronously, and record enough state to release the watermark
only after that spool is safe. A true transaction spanning the destination,
DLQ, state store, and watermark store would provide an even stronger version of
the same guarantee.

These options can improve availability and reduce repeated source work, but
they require a new durable protocol, recovery and cleanup rules, and— for a
transaction—compatible transactional backends. They are much larger changes
than changing the ordering of the existing observer calls.

## What existing users notice

Users without DLQ enabled should notice no change. Users whose DLQ writes
succeed should also see the same destination and watermark behavior.

The visible change is during a DLQ storage failure: a run now reports failure
instead of succeeding with only a warning, and its incremental watermark does
not advance. Once the DLQ is available, rerunning the sync retries the source
window. That can resend rows that succeeded before the outage, so a destination
that is not idempotent may need operator review before replaying.

## Recommendation

Keep option 2. A DLQ is part of the failure-handling contract, not merely a
log. Advancing the watermark while its durable failure record is unavailable
creates the hardest failure to recover from: the source has moved past data
that drt can no longer identify. Failing closed and retrying the unchanged
window makes the outage visible and preserves a path to recovery.

If DLQ availability or repeated extraction becomes a demonstrated operational
problem, option 3 is the next design to investigate. It should come with an
explicit durable-spool protocol and replay semantics rather than weakening the
ordering guarantee implicitly.
