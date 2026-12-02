# Salesforce Bulk Destination

> Load source rows into a Salesforce object via the **Bulk API 2.0** — each
> sync opens a bulk job, uploads the batch as CSV, and polls it to completion.

## YAML Example

```yaml
destination:
  type: salesforce_bulk
  instance_url_env: SF_INSTANCE_URL      # e.g. https://mycompany.my.salesforce.com
  object_name: Contact
  operation: upsert
  external_id_field: External_Id__c
  client_id_env: SF_CLIENT_ID
  client_secret_env: SF_CLIENT_SECRET
  username_env: SF_USERNAME
  password_env: SF_PASSWORD
```

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `type` | `"salesforce_bulk"` | — | Required |
| `instance_url` | string \| null | null | Salesforce instance URL (direct value) |
| `instance_url_env` | string \| null | null | Env var holding the instance URL |
| `object_name` | string | — | Target sObject, e.g. `Contact`, `Account` |
| `operation` | `insert` \| `update` \| `upsert` \| `delete` | `upsert` | Bulk operation |
| `external_id_field` | string | `Id` | Upsert key field (required for `upsert`) |
| `poll_timeout_seconds` | int | `3600` | Max time to wait for the job to finish |
| `poll_interval_seconds` | int | `30` | Delay between job-status polls |
| `client_id_env` | string | — | Env var → connected-app consumer key |
| `client_secret_env` | string | — | Env var → connected-app consumer secret |
| `username_env` | string | — | Env var → Salesforce username |
| `password_env` | string | — | Env var → password (+ security token if required) |

One of `instance_url` / `instance_url_env` is required (enforced at config load).

## Authentication

Uses the OAuth 2.0 **username-password flow** against a Salesforce
[connected app](https://help.salesforce.com/s/articleView?id=sf.connected_app_create.htm).
Create the connected app, enable OAuth, and store its consumer key/secret plus
the integration user's credentials in env vars:

```bash
export SF_INSTANCE_URL="https://mycompany.my.salesforce.com"
export SF_CLIENT_ID="3MVG9..."
export SF_CLIENT_SECRET="1A2B3C..."
export SF_USERNAME="integration@mycompany.com"
export SF_PASSWORD="password+securitytoken"
```

> If your org enforces IP restrictions, append the user's **security token** to
> the password (`passwordSECURITYTOKEN`).

## Common Patterns

**Upsert on an external ID** (idempotent re-runs keyed on your own column):
```yaml
operation: upsert
external_id_field: External_Id__c
```

**Insert-only** (fail on duplicates):
```yaml
operation: insert
```

**Delete by record Id**:
```yaml
operation: delete
external_id_field: Id
```

## Match Policies

`sync.match_policy` controls which side of an upsert is allowed. It is useful
when Salesforce is the system of record for whether a contact may be created,
but the warehouse provides fields to enrich it:

```yaml
sync:
  mode: upsert
  match_policy: update_only  # upsert (default) | update_only | create_only
destination:
  type: salesforce_bulk
  operation: upsert
  object_name: Contact
  external_id_field: External_Id__c
```

- **`update_only`** queries the configured external IDs and updates only rows
  that already exist. Rows with no match are skipped; no Salesforce record is
  created. `external_id_field: Id` is valid for this policy. drt normalizes
  native Salesforce IDs to their canonical 18-character form, so a valid
  15-character input matches the value Salesforce returns; two staged rows
  for the same normalized ID are rejected before any API call.
- **`create_only`** queries the configured external IDs and inserts only rows
  that do not already exist. Existing Salesforce records are left untouched.
  It requires a writable custom external ID: Salesforce's native `Id` is
  read-only and cannot be used to create a record.

Both policies require `operation: upsert`, even though the final narrowed
ingest job uses Salesforce's `update` or `insert` operation. drt first runs
Bulk Query jobs to resolve the input's unique external IDs, then performs one
Bulk ingest job for the permitted rows. This avoids one REST lookup per row;
`skipped_no_match` records the rows excluded by the policy.

Every external ID must occur only once in one match-policy run. Exact duplicate
custom external IDs (and 15/18-character native-ID aliases) are rejected before
authentication, so one Salesforce record can never receive order-dependent
duplicate updates or creates. drt also rejects custom external IDs that differ
only by case in one run, including fields Salesforce has been configured to
treat as case-sensitive, so lookup resolution remains unambiguous.

The match is a read-then-write operation, not a transaction. If another client
creates or deletes a record after the Bulk Query finishes, Salesforce may
reject the later ingest row normally. drt never converts that race into an
opposite-policy write. For `create_only`, mark the custom external-ID field as
**Unique** in Salesforce: that lets Salesforce reject a row created by another
client after the lookup, rather than allowing a duplicate. The integration user
therefore needs permission to read the target object as well as the usual Bulk
API write permission.

Match-policy lookups support Salesforce's native `Id` and text custom external
IDs. Values are sent as escaped SOQL string literals, so Number external-ID
fields are not supported. Very large runs may also take longer to begin writing:
drt executes one Bulk Query job at a time for each safely sized external-ID
chunk before submitting its one narrowed ingest job.

## Notes

- (core) — no extra install required (uses `httpx`).
- Source column names must match the target sObject's API field names
  (use `sync.field_mappings` to rename columns to Salesforce API names).
- The batch is uploaded as a single Bulk API 2.0 job; drt polls
  `poll_interval_seconds` apart up to `poll_timeout_seconds`. Raise the timeout
  for very large loads.
- Per-record failures reported by the job are surfaced in
  `result.row_errors`; `on_error: skip` continues, `on_error: fail` aborts.
- Use `--dry-run` to preview the row count and rendered payload before a real
  load.

## References

- [Salesforce Bulk API 2.0](https://developer.salesforce.com/docs/atlas.en-us.api_asynch.meta/api_asynch/bulk_api_2_0.htm)
- [OAuth username-password flow](https://help.salesforce.com/s/articleView?id=sf.remoteaccess_oauth_username_password_flow.htm)
