# Retry safety for creates and messages

An HTTP failure does not always mean the destination rejected a write. The
destination can commit an email, SMS, message, object, or event and then lose
the response. Retrying that request is safe only when the operation has a
stable identity or drt can reconcile the first attempt.

drt uses three write classifications:

- **Blind:** the destination exposes no proven replay key or exact lookup. After
  a response-read failure or retryable 5xx, drt assumes the write may have been
  delivered and returns a delivery-unknown `RowError`. It does not auto-resend.
- **Keyed:** every attempt carries the same non-empty vendor-supported identity.
  The destination contract deduplicates the retry, so normal retry policy applies.
- **Reconciled:** after an ambiguous create, drt searches with the same exact
  natural key. One match is accepted, multiple matches are refused, and a miss
  fails closed because a new write may not be visible in search yet.

HTTP 429 and connection-establishment failures proven to happen before request
bytes were sent remain retryable in every class. For the HTTP destinations and
operations classified in the matrix below, read, write, and response transport
failures plus retryable 5xx responses are delivery-unknown for blind and
reconciled creates. Other destinations retain their connector-specific retry
behavior. Accepted asynchronous jobs add a separate delivery-unknown boundary:
Zendesk user bulk, Salesforce Bulk, and `staged_upload` report it when polling
cannot establish completion; SQL Server reports it for ambiguous transaction
commit or connection failures, and DuckDB reports it when transaction
begin/commit/rollback state cannot be proven.

## Re-running a failed append

State and the watermark advance only when the whole run completes. If an
append-only sync (`insert`) commits some batches and a later batch then fails
with an error that is not tied to single rows, the next run extracts the same
range again and appends the committed rows a second time
([#1439](https://github.com/drt-hub/drt/issues/1439)). drt keeps this behaviour
on purpose: advancing the watermark to the last committed batch could lose rows,
because extraction is not guaranteed to be ordered by the cursor. Use a keyed
`upsert` / `merge` where a rerun must not duplicate rows.

This is a deliberate safety trade-off, not a successful run: the batch exception
still propagates and no watermark is advanced past rows whose write outcome is
unknown. A small local fix that saves the maximum cursor from the committed
prefix would remove the duplicate only for a source that guarantees strict
cursor order. Without that guarantee, a later unread row can have a lower cursor
than the saved maximum and would be skipped forever. That guarantee is not part
of the `Source` protocol today, so adding such a checkpoint needs an explicit
source-ordering capability and an ADR 0030 follow-up.

The safe options are therefore:

- keep the current fail-closed behavior and reconcile/remove duplicate rows after
  the rerun;
- use a keyed `upsert` / `merge`, or a destination-native idempotency key, so the
  committed prefix can be replayed without creating duplicates; or
- design a future source-ordering contract or durable per-row/batch delivery
  manifest, with crash and commit-ambiguity rules, before checkpointing a
  partial insert run.

For a full (non-incremental) sync there is no cursor watermark to narrow the
rerun: it intentionally reads the complete source again. No watermark-only fix
can protect a full insert run; only destination idempotency, a stable delivery
key/ledger, or an atomic destination-side operation can do so. Idempotent modes
retain their existing replay behavior and are not affected by this limitation.

## Destinations covered so far

| Destination / operation | Classification | Replay or reconciliation identity | Scope and duplicate risk |
|---|---|---|---|
| Generic REST record `POST`, no native key | Blind | None | A retry can repeat any target side effect. |
| Generic REST record `POST` with a non-empty `native_idempotency_key` | Keyed only when the operator confirms the target honors the configured header | Rendered row + sync template, reused across attempts and runs | The key protects only for the target API's documented retention/scope. drt cannot verify a generic endpoint's promise. |
| Generic REST batch `POST` | Blind | The generated `request_id` is stable only inside one immediate retry loop and proves no target behavior | A retry can repeat the whole chunk. |
| SendGrid Mail Send | Blind | None. [`batch_id` controls scheduled-send grouping/cancellation](https://www.twilio.com/docs/sendgrid/for-developers/sending-email/scheduling-parameters); [`custom_args` are carried as event metadata](https://www.twilio.com/docs/sendgrid/for-developers/sending-email/unique-arguments), not dedup keys. | The recipient can receive the email twice. |
| Twilio classic Messages create | Blind | The [Messages create contract](https://www.twilio.com/docs/messaging/api/message-resource) exposes no client replay key. `I-Twilio-Idempotency-Token` documents Twilio-to-application webhook retries, not this outbound Messages request. | The recipient can receive and the account can be charged for two SMS messages. |
| Slack Incoming Webhook | Blind | The [Incoming Webhook contract](https://docs.slack.dev/messaging/sending-messages-using-incoming-webhooks/) exposes no client key or returned message timestamp. | A channel receives duplicate messages. |
| Discord Execute Webhook | Blind | The [Execute Webhook parameters](https://docs.discord.com/developers/resources/webhook#execute-webhook) expose no idempotency field. `wait` requests confirmation; it does not deduplicate. | A channel receives duplicate messages or embeds. |
| Microsoft Teams Incoming Webhook / workflow URL | Blind | The [Teams incoming-webhook contract](https://learn.microsoft.com/en-us/microsoftteams/platform/webhooks-and-connectors/how-to/add-incoming-webhook) exposes no client dedup key. | A channel receives duplicate cards or messages; a workflow can trigger twice. |
| Notion page create | Blind | None. [Create a page](https://developers.notion.com/reference/post-page) documents no idempotency key. | A replay creates a second page. |
| Linear `issueCreate` | Blind | None verified. A client-supplied issue `id` is mentioned by third-party connector docs, but duplicate behaviour is unconfirmed. | A replay creates a second issue. |
| Jira issue create | Blind | None. [Create issue](https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-issues/) documents no idempotency key. | A replay creates a second issue. Updates address one id and stay retryable. |
| GitHub Actions `workflow_dispatch` | Blind | None. The [dispatch endpoint](https://docs.github.com/en/rest/actions/workflows#create-a-workflow-dispatch-event) takes no idempotency key. | A replay starts a second run. |
| Pipedrive person create | Reconciled | Exact configured `match_field` search | Protects the immediate attempt when one match is visible. A stale miss fails closed; later runs still need the warehouse ledger or source discipline. |
| Intercom contact create | Reconciled when non-empty `external_id` and/or email exists; otherwise blind | Exact contact search | Same immediate protection and search-lag boundary; duplicate contacts are the risk. |
| HubSpot CRM object create | Reconciled when configured `id_property` is non-empty; otherwise blind | Exact equality search on `id_property` | Same immediate protection and search-lag boundary; duplicate CRM objects are the risk. |
| Klaviyo profile upsert | Keyed | Native email-keyed profile-import operation | Normal retries address one logical profile. |
| Klaviyo `create_only` profile and list membership | Reconciled | Exact email/profile membership lookup | A miss fails closed; duplicate profiles or relationship writes are the risk. |
| Klaviyo event | Keyed | Required stable `unique_id_field` with the same profile and metric | Normal retries address one logical event within Klaviyo's documented dedup scope. |
| Zendesk user bulk create-or-update | Keyed only when every user has a non-blank string `email` or `external_id`; otherwise blind | Zendesk user identity for POST replay; returned job ID/status URL for idempotent polling | After a 2xx POST, drt never re-posts from the polling loop. It requires a completed job and one successful result per submitted user. Zendesk documents no result-to-input mapping, so any failed or unverifiable result fails the whole ≤100-row chunk. Poll timeout/transport exhaustion is delivery unknown. |
| Airtable append | Blind | None | A replay can append a duplicate for every row in the ten-row request. `primary_key` switches the request to Airtable's keyed `performUpsert` operation. |
| Elasticsearch / OpenSearch bulk request | Keyed only when every document has an explicit `_id`; otherwise the whole request is blind | Configured `id_field`, rendered into each action's `_id` | An auto-id replay creates another document for every committed item. An `op_type: create` keyed replay can still return the normal per-item 409 and is handled as a row error. |
| Google Ads conversion upload | Keyed only when every conversion has a non-empty rendered `orderId`; otherwise the whole request is blind | `native_idempotency_key`, rendered once per row and reused byte-for-byte | An unkeyed replay can import conversions twice. Google deduplicates reused order IDs; drt keeps treating `ORDER_ID_ALREADY_IN_USE` as successful delivery. |
| Redis `json` / `hash` upsert | Keyed | Rendered Redis key | Replaying a write converges on the same string or hash key. A key whose existing Redis type does not match the configured format is left untouched and reported as a safe row failure; hash upserts retain fields omitted by the new row and refresh the configured TTL. |

Vendor claims and endpoints above were rechecked on 2026-11-23. An absent field
or a similarly named feature on another endpoint is not enough to promote a
blind write to keyed.

## Every registered destination

This index lists **every** destination type drt registers (a test fails when a new
connector is missing here). "Status" says whether the write has been classified
under [ADR 0023](../adr/0023-non-idempotent-create-retries.md). Where it has not,
drt still retries an ambiguous write as it always did, so a lost response can
duplicate the object or message; the planned ADR step is noted.

| Type | Write kind | What drt retries | Status |
|---|---|---|---|
| `airtable` | Record create / upsert | Append is blind; `primary_key` / `performUpsert` is keyed only when every row in the request has a non-blank key value, otherwise blind (see above) | Classified |
| `amplitude` | Event ingestion / user identify | Events: keyed by `insert_id` (configured, existing, or a deterministic hash of the row excluding configured engine metadata targets), deduplicated for 7 days; docs scope the match to the same `device_id`, so send one; identify: one HTTP attempt loop, not classified | Events classified (keyed, `device_id` recommended); identify not yet (ADR 0023 item 3) |
| `azure_blob` | Object upload | Nothing: no drt retry; the SDK's own retries are not verified here | Documented only (ADR 0023 item 4) |
| `bigquery` | Warehouse write | Nothing: drt does not wrap warehouse writes in retries; replay safety follows `sync.mode` and `upsert_key` | Documented only; see the connector page |
| `clickhouse` | Warehouse insert | One retry with the same `insert_deduplication_token`; best effort, only effective when the table's deduplication window is enabled | Documented (ADR 0023 item 5) |
| `databricks` | Warehouse write | Nothing: as for `bigquery` | Documented only |
| `discord` | Webhook message | Blind (see above) | Classified |
| `duckdb` | Local DuckDB table insert / keyed merge | No HTTP retry; each synchronous batch uses an explicit transaction. Driver errors surface for operator inspection/replay, while fail-closed transaction begin/commit/rollback failures are delivery-unknown | Documented only; local-file support only in this slice |
| `elasticsearch` | Document index | A bulk request is keyed only when every item has an explicit `_id`; otherwise the whole request is blind (see above) | Classified |
| `email_smtp` | Email send | Nothing: drt does not retry SMTP sends | Documented only (ADR 0023 item 4) |
| `file` | Local file write | Nothing | Not applicable: no remote side effect |
| `gcs` | Object upload | Nothing: no drt retry; the SDK's own retries are not verified here | Documented only (ADR 0023 item 4) |
| `github_actions` | Workflow dispatch | Blind (see above) | Classified |
| `google_ads` | Conversion / offline upload | A request is keyed only when every conversion has a non-empty `orderId`; otherwise it is blind (see above) | Classified |
| `google_sheets` | Sheet append | Nothing: drt does not retry the append | Documented only (ADR 0023 item 4) |
| `hubspot` | CRM object create / update | Reconciled when `id_property` is set (see above) | Classified |
| `intercom` | Contact create / update | Reconciled when a key exists (see above) | Classified |
| `jira` | Issue create / update | Create is blind; update is idempotent (see above) | Classified |
| `kafka` | Append-only topic | Only local queue-full (`BufferError`) before enqueue; librdkafka owns broker retries | Documented only; producer-session idempotence does not deduplicate reruns or DLQ replays |
| `klaviyo` | Profile / list / event | Keyed or reconciled (see above) | Classified |
| `linear` | Issue create | Blind (see above) | Classified |
| `meta_conversions` | Conversion event | One HTTP attempt loop around each batch; batch counted only when Meta acknowledges every event | Not yet classified: Meta documents `event_id` dedup between browser Pixel and server, not between two server submissions (ADR 0023 item 3) |
| `mixpanel` | Event / profile | Events: keyed only when the final event name + `distinct_id` + non-future integer `time` + `$insert_id` tuple is usable (fallback ids exclude configured engine metadata targets; set `time_field` to deduplicate across runs); profiles: `$set` is idempotent | Profiles classified; event batches with a proven final tuple classified, otherwise unclassified with unchanged retries |
| `mysql` | Warehouse write | Nothing: as for `bigquery` | Documented only |
| `notion` | Page create | Blind (see above) | Classified |
| `parquet` | Local file write | Nothing | Not applicable: no remote side effect |
| `pipedrive` | Person create / update | Reconciled (see above) | Classified |
| `postgres` | Warehouse write | Nothing: as for `bigquery` | Documented only |
| `redis` | String or hash upsert | Replays the same rendered key; mismatched existing types fail safely without replacing the key (see above) | Classified |
| `redshift` | Existing-table INSERT / staged keyed MERGE | No automatic drt retry; a known pre-commit failure rolls back, while transport failure or ambiguous commit is delivery-unknown and requires destination verification before replay | Documented only (ADR 0029 PR slice 3; no live Redshift verification) |
| `rest_api` | Generic HTTP write | Blind, or keyed with a configured native key (see above) | Classified |
| `s3` | Object upload | Nothing: no drt retry; the SDK's own retries are not verified here | Documented only (ADR 0023 item 4) |
| `salesforce_bulk` | Bulk job create / upload | Only the job-status **poll** (a read) is retried; job creation and upload are not. If the accepted ingest job cannot be observed to completion, every submitted row is delivery unknown, goes to the DLQ, and the source watermark advances past it. A later replay requires explicit operator action via `drt retry`. | Classified (ADR 0023 item 4; #1451) |
| `sendgrid` | Email send | Blind (see above) | Classified |
| `slack` | Webhook message | Blind (see above) | Classified |
| `snowflake` | Warehouse write | Nothing: as for `bigquery` | Documented only |
| `sqlserver` | Warehouse write | No automatic drt retry; ambiguous transaction commit or connection failures are delivery-unknown and require destination verification before replay | Documented only |
| `sqs` | Queue message | Only transiently failed batch entries are resent; FIFO/standard identity is not yet verified here | Not yet classified (ADR 0023 item 3) |
| `staged_upload` | Stage + trigger + poll | Only the optional status **poll** (a read) is retried; staging and trigger are not. A poll timeout makes every staged row delivery unknown, sends those rows to the DLQ, and advances the source watermark past them. A later replay requires explicit operator action via `drt retry`. | Classified (ADR 0023 item 4; #1451) |
| `teams` | Webhook message | Blind (see above) | Classified |
| `twilio` | SMS / message | Blind (see above) | Classified |
| `zendesk` | User / organization create-or-update (not tickets) | Users are keyed only by a non-blank string `email` or `external_id` (not `id`); organizations by a positive numeric `id` or non-blank string `external_id` (not `name`). Invalid types and missing keys are blind; one blind user row makes its 100-row batch blind. An accepted user POST is polled by job ID with idempotent GETs and succeeds only when every result is proven successful; because Zendesk documents no row mapping, any failed/unverifiable result fails the whole chunk. Poll timeout/transport exhaustion is delivery unknown and never re-posts the accepted chunk. | Classified |

## Opting back into blind replay

These destinations default to:

```yaml
destination:
  retry_creates: false
```

Set `retry_creates: true` only when availability is worth the duplicate-message
or duplicate-side-effect risk. It restores the legacy second attempt after an
ambiguous write and logs a warning when that escape hatch is actually used. It
is passed through on both normal sync loads and `drt retry` destination loads
where that destination's load path uses it; it does not itself start a DLQ
replay. It does not change 429, proven pre-send connection, safe read, addressed
update, or keyed-write retries.

## Recovering a delivery-unknown row

Assume the first request may have succeeded. Inspect the destination using safe
business context, timestamps, recipients, or the configured natural key. Remove
or merge duplicates if necessary, then decide whether to replay the DLQ row. Do
not automatically call `drt retry` merely because drt did not receive success. For
Salesforce Bulk and staged-upload poll timeouts, the per-row delivery-unknown DLQ
entries are retained while a normal incremental run advances past them; replay is
an explicit operator action and may duplicate the accepted remote job.

The explicit clear escape hatch is destructive: `drt retry <sync> --clear` and
MCP `drt_retry(..., clear=True)` discard the entire queue without replaying it,
including delivery-unknown rows. Cleared records are unrecoverable.

The optional warehouse idempotency ledger is useful across later runs and DLQ
replays, but it cannot settle this immediate ambiguity: drt marks the ledger only
after a positively confirmed destination result. Claiming before send would
trade duplicates for silent message loss.
