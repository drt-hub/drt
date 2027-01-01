# ADR 0034 — Preserve human-edited HubSpot properties

- **Status:** Proposed
- **Issue:** #1237
- **Relates to:** [ADR 0007](0007-protocol-stability-policy.md) (additive
  capabilities), [ADR 0018](0018-api-based-plan-reads.md) (API-backed plan
  reads), and `sync.write_policy: fill_empty` (#1238).

## Context and shipped-state check

Issue #1237 is not shipped in this checkout. The roadmap still lists it as
planned, and the changelog has no #1237 release entry. HubSpot currently
supports `sync.write_policy: fill_empty`, which preserves a non-empty current
value by reading `properties`; that is a different guarantee. It does not
identify who last changed a property. The existing HubSpot batch-read request
already has a `propertiesWithHistory: []` field, but no human-edit decision is
made from it.

## Proposal

Add this HubSpot-only sync setting:

```yaml
sync:
  preserve_human_edits: false  # default; opt in explicitly
```

`false` preserves the current behavior exactly. `true` means: for every
existing record, do not include a property in the update if the newest history
entry for that property has `sourceType: CRM_UI`. The guard applies to every
rendered property except `destination.id_property`, which is already excluded
from PATCH bodies. There is no configurable source allowlist or per-property
escape hatch in the first version; a future exception must be explicit rather
than weakening the default safety rule.

The result should gain an additive `preserved_values` count. Run output and
artifacts should report, for example, `N human-edited properties preserved`.
An all-preserved row is an ordinary `skipped` row, not a `skipped_no_match`
row. The raw history, user IDs, and property values are not displayed or
persisted in generic run output.

### What counts as a human edit

The v1 allowlist is exactly:

| `sourceType` | Decision |
|---|---|
| `CRM_UI` | Human edit; preserve the property, including when the person cleared it. |
| `API`, `INTEGRATION`, `IMPORT`, `FORM`, `WORKFLOW`, `AUTOMATION_PLATFORM`, `ANALYTICS`, `INTERNAL_PROCESSING`, `CALCULATED`, `MERGE_OBJECTS` | Not a human edit for this policy; continue to the configured write policy. |
| Unknown or malformed source | Indeterminate; do not write the affected property; if the response cannot be partitioned safely, do not write the row. |

`CRM_UI` is the source signal, not the presence of `updatedByUserId` alone.
An older `CRM_UI` entry does not protect a property if a later non-UI entry is
the newest entry. History entries must be ordered by parsed timestamp rather
than trusting response order; a timestamp tie or an invalid timestamp is
indeterminate and fails closed.

## API calls, quota, and scopes

When enabled, each rendered HubSpot batch is preceded by a rate-limited:

```text
POST /crm/v3/objects/{object_type}/batch/read
{
  "idProperty": "{id_property}",
  "properties": [<rendered non-id properties>],
  "propertiesWithHistory": [<rendered non-id properties>],
  "inputs": [{"id": <id>}, ...]
}
```

The design uses at most 50 inputs per history read until a live check proves
that the account and endpoint accept 100 with `propertiesWithHistory`. Thus a
load of `R` rendered records costs at least `ceil(R / 50)` logical read
operations, plus the existing POST/PATCH operations. Retries consume the
existing operation's limiter slot, consistent with the current HubSpot
destination. A history read is required even when `write_policy` is
`overwrite`, because the policy must distinguish a human edit from an
automation edit.

The existing object read/write scopes remain the expected scopes:
`crm.objects.contacts.read` / `.write`, `crm.objects.companies.read` / `.write`,
or `crm.objects.deals.read` / `.write`, as applicable; custom objects need the
corresponding custom-object scopes. No separate history scope is assumed. A
403 or a missing scope is a read failure, not permission to continue without
the guard.

## Fail-closed behavior

For an existing record, no PATCH is sent until the batch response is a
correlatable, complete response with a valid `propertiesWithHistory` map. A
transport failure, exhausted retry, non-success response, incomplete batch,
uncorrelatable result, malformed history entry, invalid timestamp, or tied
latest timestamp records a row error and sends no write for that row. A
well-formed empty history list means that HubSpot reported no recorded history
for that property; the configured write policy may proceed. An unknown source
type is conservative: protect that property and report it as indeterminate;
if the response cannot be safely partitioned by property, fail the whole read
chunk and write none of its rows.

New records have no existing human edit to preserve and retain the current
full POST behavior. A read-confirmed missing record follows `match_policy`:
`update_only` skips it, while `upsert` and `create_only` may create it. A
record appearing between the read and write is a race; it must not cause an
unfiltered PATCH. The existing fail-closed create-race behavior remains the
fallback.

## Interaction with existing policies

- `preserve_human_edits` is evaluated first and is stronger than
  `write_policy_overrides`. An override of `overwrite` cannot overwrite a
  property whose latest source is `CRM_UI`.
- `write_policy: fill_empty` is still about the current value being NULL,
  empty, or spaces-only. Human preservation is about the last source, so it
  also protects a value a person deliberately cleared. After human-edited
  properties are removed, `fill_empty` applies to the remaining properties.
- `match_policy: update_only` and `create_only` retain their existing
  no-match semantics. Existing-record detection may be done by the same batch
  read; a no-match skip is never counted as a human-preservation skip.
- With the default `preserve_human_edits: false`, the current optimized
  no-history HubSpot path remains unchanged.

## Plan and dry-run display

HubSpot remains unavailable to `drt plan` and `drt run --dry-run --diff` in
this first implementation. They must say that human-edit preservation was
not evaluated, not show a guessed preserved/update count. This is consistent
with ADR 0018's separate API-backed plan-read work.

For a normal run, the summary should show `preserved_values` separately from
`kept_values` (the latter remains the `fill_empty` counter). A future
API-backed plan may show `human_edit_reads: {calls, rows}` and an estimated
`preserved_values` count, but `apply` must read history again and re-check the
records rather than trusting a stale plan.

## Verification boundary and open questions

The repository and public API documentation establish the batch-read endpoint,
the `propertiesWithHistory` request field, and the `CRM_UI` history shape.
They do not establish the following without a live HubSpot account and a
small controlled set of contacts, companies, deals, and (if supported) custom
objects:

| Question | Recommendation |
|---|---|
| Is the history-enabled batch limit 50 or 100, for every object type? | Implement conservatively at 50; verify each supported object type live before raising the bound. |
| Is `CRM_UI` emitted consistently for edits, clears, bulk UI actions, and merges? | Keep only `CRM_UI` in the allowlist; live-test each action and do not add `MERGE_OBJECTS` without evidence that it represents the person's property edit rather than merge processing. |
| Is a separate history permission required, and do custom objects use the same read scope? | Treat the ordinary object read scope as the minimum; verify 401/403 behavior live and document exact custom-object scope names before release. |
| Is history complete for the lifetime of a property, or can it be truncated/omitted? | Treat a valid empty list as “no recorded human edit,” document that preservation is bounded by HubSpot's returned history, and fail closed on malformed or incomplete responses. |
| Can a human edit land between the read and PATCH? | Document the read-then-write race as residual risk. Do not add a second read by default; investigate a conditional-update or timestamp guard only if the live API exposes one. |
| Should plan/dry-run spend the same history-read quota? | Keep them unavailable in this slice; revisit only with ADR 0018's explicit API-read budget and replan-on-apply contract. |

This ADR is a design proposal only. It adds no configuration, implementation,
tests, or live-service claim.
