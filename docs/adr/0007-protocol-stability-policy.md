# ADR 0007 — Protocol stability policy

- **Status:** Accepted 2026-08-18.
- **Issues:** [#300](https://github.com/drt-hub/drt/issues/300) (this ADR's
  deliverable — review and freeze preparation), feeds
  [#304](https://github.com/drt-hub/drt/issues/304) (the v1.0 freeze itself).
- **Relates to:** [#992](https://github.com/drt-hub/drt/pull/992) (the
  mechanical half of #300 — `@runtime_checkable` consistency and `Raises:`
  documentation across all 17 Protocols present at the time). **This ADR assumes #992 is merged
  first** — until then, `SecretProvider`, `LimiterFactory`, and
  `WatermarkStorage` still lack `@runtime_checkable`, and this ADR's
  "15 public/frozen Protocols all `@runtime_checkable`" premise does not yet
  hold. Land #992 before (or in the same merge window as) this ADR.
- **Implementation:** none directly. This ADR sets the policy #304 enforces
  and the freeze-scope call each of the 24 Protocols below needs.

## Context

drt has 24 `typing.Protocol` interfaces spanning destinations (`Destination`,
`ConnectionTestable`, `MatchPolicyCapable`, `ModeCapable`, `StagedDestination`,
`OrphanCleanup`, `QueryableDestination`, `RowCountable`, `RateLimitKeyed`,
`RateLimiterBackend`, `LimiterFactory`), sources
(`Source`, `IncrementalSource`, `ManagedTableCapable`), state (`StateStore`, `HistoryStore`,
`DlqBackend`, `WatermarkStorage`, `ObjectClient`), secrets (`SecretProvider`),
the engine (`SyncObserver`), security (`PermissionChecker`), and observability
(`AuditLogger`). #304 commits drt to freezing three of these
("Source, Destination, StateManager") at v1.0 with a semver guarantee and a
"deprecated methods stay for at least 2 minor versions" removal policy — but
neither #304 nor anything else in this repo currently defines **what a
breaking change to a Protocol actually is**, and no deprecation mechanism
exists to enforce the 2-minor-version promise. #300 exists to close that gap
before v1.0 makes the freeze real.

## What makes a Protocol change breaking

`Protocol` is structural typing, not inheritance. This has one consequence
that most breaking-change checklists (written for classes/ABCs) miss:

**Adding a required method to a Protocol breaks every existing
implementer, immediately, with no deprecation window possible.** An ABC can
add a method with a default implementation and every subclass keeps working.
A `Protocol` has no such path — there is no shared base every implementer
inherits from that a default could live on. The moment `Destination` gains a
required method, every one of drt's own connectors and every third-party one
built against it fails `isinstance()` checks and (if constructed directly)
type-checks under mypy.

A signature change also has to be judged from **both** sides of the
Protocol, not just the caller's: a `Protocol` has callers (drt's engine,
mostly) who need the old contract to keep holding, *and* structural
implementers (every connector, drt's own and third-party) who wrote their
method bodies against the old contract. A change that's safe for one side is
routinely unsafe for the other — e.g. widening a parameter's accepted type
(`x: int` → `x: int | str`) is safe for existing *callers* (anyone already
passing an `int` still works) but breaks every existing *implementer*,
because the engine may now actually call their method with a `str` their
method body was never written to handle — that's a real `AttributeError` at
runtime, not just a type-checker complaint. Narrowing a return type has the
mirror problem on the implementer side (an implementation returning the
wider original type is no longer conformant). Given that, this ADR does not
attempt a change-by-change compatibility table — the earlier draft of this
document had one, and Codex review correctly flagged two of its rows as
unsafe once implementers are accounted for, not just callers.

**The rule instead: treat any change to an already-shipped Protocol
method's signature — parameters or return type, narrowing or widening — as
breaking.** For any of the 24 Protocols:

| Change | Breaking? |
|---|---|
| Add a required method to an existing Protocol | **Yes — no default-method escape hatch exists** |
| Add an optional method (with `...` body but callers use `getattr`/`hasattr`) | Yes in practice — nothing in Python enforces "optional" on a `Protocol` method the way a `@property` with a default would on a class |
| Remove or rename a method | Yes |
| Any change to an existing method's parameter types or return type (narrowing or widening, in either direction) | **Yes — default assumption; see reasoning above.** Don't try to reason out a case-by-case exception without checking both the caller side (`drt/engine/`) and every current implementer |
| Change documented `Raises:` behavior (e.g. a method that never raised starts raising, or vice versa) | Yes — treat it the same as a signature change |
| Add a new, `@runtime_checkable`, optional-capability Protocol (`FooCapable`) checked via `isinstance()`, never touching an existing Protocol's method set | **No** — this is the sanctioned extension path, see below |
| Docstring-only changes that don't alter documented behavior (clarifying wording, adding examples) | No |

## The sanctioned extension mechanism

9 of the 24 Protocols already exist specifically to route around the
no-default-method problem: `ConnectionTestable`, `MatchPolicyCapable`,
`ModeCapable`, `StagedDestination`, `OrphanCleanup`, `QueryableDestination`,
and `OutcomeAwareFinalizer` (destinations), and `IncrementalSource`,
`ManagedTableCapable` (sources). Each is checked structurally —
`isinstance(dest, MatchPolicyCapable)` — rather than being a required part of
`Destination`/`Source`. A destination that doesn't implement the capability
is simply not that shape; the engine branches on it rather than requiring it.

**This is the only way to add capability to a frozen Protocol without a major
version bump.** New capability needed post-v1.0 (RBAC hooks, audit hooks —
see below) must ship as a new optional-capability Protocol, not as an
addition to `Destination`/`Source`/`StateStore` directly. This is also why
[#992](https://github.com/drt-hub/drt/pull/992)'s `@runtime_checkable`
consistency fix matters as a prerequisite: an optional-capability Protocol
that isn't `@runtime_checkable` can't be `isinstance()`-checked, so it isn't
usable as an extension point at all. Once #992 merged, all 17 Protocols
present at review time had it; the four added later have it as well.

## Deprecation workflow

Two different mechanisms are needed here, and conflating them was an error
in an earlier draft of this ADR (caught in Codex review): a **concrete class
alias** and a **Protocol method deprecation** are not interchangeable.

**Concrete class/name aliases already have working precedent** —
`StateManager = LocalStateManager` (`drt/state/manager.py:165`),
`HistoryManager = LocalHistoryManager` (`drt/state/history.py:180`),
`DlqStore = LocalDlqStore` (`drt/state/dlq.py:311`). These are real
assignments to a concrete, instantiable class; the alias works because
`LocalStateManager` has actual method bodies that run. Keep using this
pattern for renaming concrete classes.

**This does not transfer to Protocol methods, and must not be imitated
there.** A `Protocol` method's body (even a non-`...` one) never executes
for a structural implementer — implementers provide their own bodies
entirely. Adding a wrapper method to a `Protocol` that calls another
`Protocol` method does nothing for existing implementers, who don't have
either method's logic inherited from anywhere. And adding the *new* method
name to the *same* `Protocol` immediately requires every existing
implementer to define it too (see the breaking-change table above) — there
is no gradual-adoption path within a single Protocol.

For a Protocol-level rename or signature change (post-v1.0, following
`VERSIONING.md`'s deprecation cycle, which #304 also points back to):

1. The old Protocol is left completely unchanged. The new shape ships as a
   **separate, new, `@runtime_checkable` Protocol** (`FooV2`, or better, a
   named optional-capability Protocol describing what's actually new) —
   the same extension mechanism as any other new capability, not a special
   case for deprecations.
2. Callers structurally check for the new Protocol first
   (`isinstance(x, FooV2)`), falling back to the old required one — this
   adapter logic lives on the caller side (`drt/engine/`), not on either
   Protocol.
3. The old Protocol's docstring gets a `Deprecated since vX.Y — use FooV2
   instead.` line. CHANGELOG entry under `## [Unreleased]` with a
   `[DEPRECATED]` tag, per `VERSIONING.md`'s existing Step 1.
4. **Removal requires both conditions VERSIONING.md already sets, not just
   one:** the deprecated Protocol must have been announced for at least 2
   minor releases (`VERSIONING.md`'s existing minimum floor), **and**
   removing it only actually happens at the next MAJOR version once v1.0's
   freeze is in effect — `VERSIONING.md`'s pre-1.0 notice explicitly stops
   applying its "can remove after 2 minor releases in a MINOR bump" language
   to Protocols the moment v1.0 ships. A method deprecated in v1.1 is not
   removal-eligible in v1.3; it's removal-eligible at v2.0, provided v1.3 or
   later has already passed. This corrects an earlier draft of this ADR,
   which stated only the 2-minor-version floor and left the MAJOR-bump
   requirement implicit.

## Freeze-scope table

Not every Protocol in the codebase is a public, frozen-at-v1.0 interface.
One is explicitly internal:

| Protocol | File | Freeze scope at v1.0 |
|---|---|---|
| `Source` | `drt/sources/base.py` | **Public, frozen** (#304 names it explicitly) |
| `IncrementalSource` | `drt/sources/base.py` | Public, frozen (optional-capability extension of `Source`) |
| `ManagedTableCapable` | `drt/sources/base.py` | Public, **not yet frozen** — new in #960 (ADR 0005 step 3), pending the same freeze-scope review the other 22 Protocols already went through |
| `Destination` | `drt/destinations/base.py` | **Public, frozen** (#304 names it explicitly) |
| `ConnectionTestable` | `drt/destinations/base.py` | Public, frozen (optional-capability) |
| `MatchPolicyCapable` | `drt/destinations/base.py` | Public, frozen (optional-capability) |
| `ModeCapable` | `drt/destinations/base.py` | Public, frozen (optional-capability) — the `sync.mode: replace`/`mirror` fail-fast extension point ([#1042](https://github.com/drt-hub/drt/issues/1042)) |
| `StagedDestination` | `drt/destinations/base.py` | Public, frozen (optional-capability) |
| `OutcomeAwareFinalizer` | `drt/destinations/base.py` | Public, **not yet frozen** — additive commit/abort capability from [ADR 0030](0030-finalize-only-after-success.md); its distinct method names keep legacy `finalize_sync()` implementations outside the structural check |
| `OrphanCleanup` | `drt/destinations/base.py` | Public, frozen (optional-capability) |
| `QueryableDestination` | `drt/destinations/base.py` | Public, frozen (optional-capability extension of `Destination`) |
| `NativeIdempotencyCapable` | `drt/destinations/base.py` | Public, **not yet frozen** — new in [#897](https://github.com/drt-hub/drt/issues/897), config surface only; no destination implements it yet, so its method set (`supports_native_idempotency_key(config)`) hasn't been exercised against a real caller. Freeze it the same way `ManagedTableCapable` was — once a first destination wires it, or once #304's freeze-scope review reaches it. |
| `RowCountable` | `drt/destinations/sql_utils.py` | Public, frozen (optional-capability) |
| `RateLimitKeyed` | `drt/destinations/rate_limiter.py` | Public, frozen — implemented by every `DestinationConfig` member |
| `RateLimiterBackend` | `drt/destinations/rate_limiter.py` | Public, frozen — the cross-process rate-limit coordination extension point ([ADR 0012](0012-cross-process-rate-limit-coordination.md)) |
| `LimiterFactory` | `drt/destinations/rate_limiter.py` | **Public, frozen** — originally an internal injection point for tests only, but since [ADR 0012](0012-cross-process-rate-limit-coordination.md) (#921) this is the exact callable shape a third-party `drt.rate_limiter_backends` plugin must implement and pass to `register_rate_limiter_backend()`; freezing `RateLimiterBackend` without also freezing the factory contract that constructs it would let a minor release silently break every registered distributed backend. Reclassified from Internal on 2026-08-28 (#304, caught in Codex review) |
| `StateStore` | `drt/state/manager.py` | **Public, frozen** (#304 names it "StateManager") |
| `HistoryStore` | `drt/state/history.py` | Public, frozen — same #756 backend-selection surface as `StateStore` |
| `DlqBackend` | `drt/state/dlq.py` | Public, frozen — same surface |
| `WatermarkStorage` | `drt/state/watermark.py` | Public, frozen — same surface, already has 3 backends |
| `ObjectClient` | `drt/state/_objectstore.py` | **Internal, not frozen.** Underscore-prefixed module; not a public extension point today — only GCS/S3 implement it, both inside drt-core. May be reconsidered as a public plugin surface later (see #297), but that is a new decision, not inherited from this freeze. |
| `SecretProvider` | `drt/config/secret_providers/base.py` | Public, frozen — third-party secret backends are an expected extension |
| `SyncObserver` | `drt/engine/observer.py` | Public, frozen — explicitly designed as the Rust-migration seam and the OTel/ErrorFormatter plug-in point |
| `PermissionChecker` | `drt/security/base.py` | Public, frozen — the Enterprise RBAC extension point ([ADR 0008](0008-enterprise-boundary-rbac-and-audit-hooks.md)) |
| `AuditLogger` | `drt/observability/audit.py` | Public, frozen — scoped to `config_changed`/`secret_accessed`; sync-lifecycle audit events use `SyncObserver` ([ADR 0008](0008-enterprise-boundary-rbac-and-audit-hooks.md)) |

The `QueryableDestination`, `RateLimiterBackend`, `PermissionChecker`, and
`AuditLogger` rows were added retroactively on 2026-08-28 to correct the
freeze-scope table drift identified by [#304](https://github.com/drt-hub/drt/issues/304).
The `ModeCapable` row was added retroactively on 2026-08-31 when
[#1042](https://github.com/drt-hub/drt/issues/1042) shipped it — caught by
Codex review on that PR as a repeat of the same drift.
The `ManagedTableCapable` row was added on 2026-09-05 when #960 shipped it —
same drift, caught by Codex review on that PR before merge this time. Unlike
the other optional-capability Protocols in this table it is deliberately
listed **not yet frozen**: it has one implementer (`PostgresSource`) and no
consumer yet (#755/#920/#1099/#1100 are its first intended callers), so its
method set has not been exercised against a second dialect or a real caller.
Freeze it the same way `QueryableDestination` was — once #304's freeze-scope
review reaches it, or once a second implementation lands, whichever is
first.

## Known asymmetry, frozen as-is

`Source.test_connection(config) -> bool` (caller checks the return; connection
failures are caught and reported as `False`, though a cleanup-step failure in
some implementations can still propagate — see the Protocol docstring) and
`ConnectionTestable.test_connection(config) -> None` (raises on failure) share
a method name but have differently-shaped error-handling contracts.
Verified (2026-08-18) that the two never meet at a shared call site — sources
are checked via `drt/cli/commands/profile.py:166` and
`drt/mcp/tools/test_profile.py:24`, destinations via
`drt/cli/commands/validate.py:302` — so no caller has ever had to
branch on which contract it's dealing with. Unifying them now would be a
breaking signature change to one of two already-shipped, already-frozen-at-v1.0
Protocols, for a cost (two similarly-named methods) that is purely cosmetic.
**Decision: frozen as two independent, differently-shaped contracts.** A
future major version could rename one to remove the collision if it ever
becomes a real source of confusion in practice; nothing found in this
review makes that case today.

## RBAC / audit hooks — explicitly deferred, since superseded by ADR 0008

#300's scope includes "identify any missing methods needed for Enterprise
features (RBAC hooks, audit hooks)." **This ADR did not attempt that** at
the time it was written. #298 (RBAC interface spec) and #299 (audit log
hooks) — the issues that would define what those hooks need to do — had no
committed design yet; inventing Protocol method shapes ahead of that design
would have been exactly the kind of speculative building this repo has
repeatedly avoided (see #921/#948 in ROADMAP.md's "don't build ahead of a
measured need" posture).

**Superseded, 2026-08-28 (#304):** [ADR 0008](0008-enterprise-boundary-rbac-and-audit-hooks.md)
has since landed a committed design — `PermissionChecker` and `AuditLogger`,
both already added to the freeze-scope table above as public, frozen
Protocols. The "amend this ADR" instruction below is preserved for
historical context; it has already been carried out.

<details>
<summary>Original deferral text (historical)</summary>

When #298 and #299 land a design, amend this ADR with the concrete hook
shapes and mark them in the freeze-scope table above — most likely as new
optional-capability Protocols (`RbacAware`, `Auditable`) per the extension
mechanism this ADR already establishes, not as additions to the 4
already-frozen core Protocols.

</details>

## Consequences

- **#469** (originally scoped as a `Destination.fetch_existing()` refactor,
  ROADMAP v0.10) landed as a new, separate `QueryableDestination` Protocol
  in `drt/destinations/base.py` instead — the issue's original design
  predates this ADR's extension mechanism, and `Destination.load()` itself
  was never touched. This is the mechanism working as intended: new
  capability (`get_table_name` / `execute_test_query`, replacing the old
  `_QUERYABLE_TYPES` config-class isinstance tuple in
  `drt/destinations/query.py`) shipped without changing any already-shipped
  Protocol's method set, so it carried no breaking-change risk and needed no
  freeze-timing urgency the way an actual `Destination` shape change would
  have.
- **#992**, the mechanical PR1 half of #300, is a prerequisite this ADR
  assumes is merged: it made `@runtime_checkable` consistent across all 17
  Protocols present at review time (required for the extension mechanism above
  to work uniformly)
  and adds the `Raises:` documentation this ADR's breaking-change table
  leans on being accurate.
- **#304's deliverables** ("Update all Protocol docstrings with stability
  annotations", "Add Stability: Stable badges", "Publish stability policy in
  docs") should link back to this ADR as the policy source rather than
  re-deriving it at freeze time.

## Follow-up issues

1. ~~Amend this ADR once #298/#299 land committed designs, adding concrete
   RBAC / audit optional-capability Protocol shapes to the freeze-scope
   table.~~ Done 2026-08-28 (#304) — see "RBAC / audit hooks" above;
   [ADR 0008](0008-enterprise-boundary-rbac-and-audit-hooks.md)'s
   `PermissionChecker`/`AuditLogger` are in the table.
2. #304 (the actual v1.0 freeze) should reference this ADR directly in its
   "Publish stability policy in docs" deliverable rather than restating it.
3. Consider whether `ObjectClient` (`drt/state/_objectstore.py`) becomes a
   public plugin surface as part of #297 (third-party connector
   auto-discovery) — if so, it moves from "internal, not frozen" to a scoped
   freeze decision of its own at that point, not retroactively here.
