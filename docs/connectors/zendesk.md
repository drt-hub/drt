# Zendesk Destination

> Upsert users or organizations into Zendesk Support.

## YAML Example

```yaml
destination:
  type: zendesk
  subdomain_env: ZENDESK_SUBDOMAIN
  email_env: ZENDESK_EMAIL
  api_token_env: ZENDESK_API_TOKEN
  object: user
  id_field: zendesk_user_id
  custom_fields_template: |
    {
      "health_score": "{{ row.health_score }}",
      "plan": "{{ row.plan }}"
    }
```

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `type` | `"zendesk"` | - | Required |
| `subdomain` | string \| null | null | Zendesk subdomain, such as `acme` for `acme.zendesk.com` |
| `subdomain_env` | string \| null | null | Env var containing the subdomain |
| `email` | string \| null | null | Zendesk user email |
| `email_env` | string \| null | null | Env var containing the Zendesk user email |
| `api_token` | string \| null | null | Zendesk API token |
| `api_token_env` | string \| null | null | Env var containing the API token |
| `object` | `user\|organization` | `user` | Zendesk object type to upsert |
| `id_field` | string \| null | null | Source row field containing a positive numeric Zendesk `id`; copied to `id` |
| `custom_fields_template` | string \| null | null | Jinja2 template that renders a JSON object of custom fields |
| `poll_timeout_seconds` | int | `120` | Maximum time to keep polling an accepted user bulk job; must be greater than zero. No new poll request starts after it elapses and each request's network timeout is bounded by what remains. It is a polling budget, not a hard wall-clock cut-off for a request already in flight: a degraded server that keeps trickling bytes can hold one request open past it (HTTPX timeouts are per network operation) |
| `retry_creates` | bool | `false` | `true` restores replay of a create-or-update that carries no identity; see [Retry safety](#retry-safety) |
| `retry` | RetryConfig \| null | null | Destination-level retry override |

## Authentication

Create an API token in Zendesk, then set:

```bash
export ZENDESK_SUBDOMAIN="acme"
export ZENDESK_EMAIL="admin@example.com"
export ZENDESK_API_TOKEN="..."
```

## Common Patterns

**Upsert users by email or external ID:**

```yaml
destination:
  type: zendesk
  subdomain_env: ZENDESK_SUBDOMAIN
  email_env: ZENDESK_EMAIL
  api_token_env: ZENDESK_API_TOKEN
  object: user
```

Rows are sent as Zendesk user objects. Include `email`, `external_id`, `name`, `tags`, `phone`, or any other Zendesk user fields in the source query.

**Map a warehouse ID column to Zendesk `id`:**

```yaml
destination:
  type: zendesk
  subdomain_env: ZENDESK_SUBDOMAIN
  email_env: ZENDESK_EMAIL
  api_token_env: ZENDESK_API_TOKEN
  object: organization
  id_field: zendesk_organization_id
```

The source-only `zendesk_organization_id` column is copied to Zendesk `id` and
removed from the outgoing payload. Zendesk documents `id` matching for the
organization endpoint, but not for the bulk user endpoint, so a user row needs
`email` or `external_id` for safe replay even when `id_field` is configured.

**Custom user fields:**

```yaml
destination:
  type: zendesk
  subdomain_env: ZENDESK_SUBDOMAIN
  email_env: ZENDESK_EMAIL
  api_token_env: ZENDESK_API_TOKEN
  object: user
  custom_fields_template: |
    {
      "plan_tier": "{{ row.plan }}",
      "health_score": "{{ row.health_score }}"
    }
```

For users, custom fields are attached as `user_fields`. For organizations, they are attached as `organization_fields`.

## Retry safety

Zendesk's [Create Or Update Many Users](https://developer.zendesk.com/api-reference/ticketing/users/users/#create-or-update-many-users)
endpoint documents only `email` and `external_id` as match keys. drt therefore
treats a user row as keyed only when at least one is a non-blank string; `id`,
including an `id_field` copied to `id`, is not enough. Zendesk's
[Create Or Update Organization](https://developer.zendesk.com/api-reference/ticketing/organizations/organizations/#create-or-update-organization)
endpoint documents `id` or `external_id` matching and explicitly excludes `name`.
For organizations, drt accepts a positive integer or decimal string `id`, or a
non-blank string `external_id`.

A row without a valid endpoint-specific identity is a **blind create**: after a
dropped response or a retryable 5xx, drt returns a delivery-unknown `RowError`
after one request. Values such as `0`, `false`, whitespace, null, objects and
arrays do not establish identity. For users, one unidentified row makes its whole
100-row batch blind. HTTP 429 and proven pre-send connection failures stay
retryable.

`retry_creates: true` restores the legacy replay and logs a duplicate-risk
warning. See [retry safety](../guides/retry-safety.md). Vendor contract rechecked
2026-11-27.

After Zendesk accepts a user batch, drt polls the returned bulk-job status URL
with gentle backoff until the job is `completed` or `failed`, bounded by
`poll_timeout_seconds`. Poll GETs are rate-limited and safely retried; the
accepted POST is never repeated by the polling loop. A job is successful only
when it is `completed`, has at least one result per submitted user, and every
result says `success: true`.

Because polling must stop at the absolute deadline, the resolved rate limiter
must implement the optional `DeadlineAwareRateLimiter.try_acquire` capability
(`try_acquire(*, max_wait: float) -> bool`). drt checks this before sending any
user POST. A custom backend that implements only the frozen
`RateLimiterBackend.acquire()` / `tighten_to()` methods is rejected up front,
with no POST or limiter slot consumed. Use drt's built-in limiter or add
`try_acquire` to the custom backend. This requirement applies to user polling;
organization upserts do not poll and keep their existing limiter contract.

Zendesk does not document an input index or input-order mapping for this
endpoint's result items. drt therefore cannot safely attribute a failed result
to one submitted user. A failed job, any `success: false` item, or missing/short
results fails the **whole batch of up to 100 users**, with the same content-free
`RowError` for every row. When every user in that batch has a documented match
identity (`email` or `external_id`), that whole-batch failure remains replayable:
the keyed create-or-update is idempotent. If any user is unidentified, a
partial or otherwise unverifiable terminal outcome is instead delivery unknown:
some rows may already exist and must be verified in Zendesk before manual replay.
Set `retry_creates: true` only to restore the legacy replayable failure for that
blind batch, with duplicate risk. A poll timeout or exhausted poll transport
error is always delivery unknown and does not re-POST; inspect Zendesk before
replaying that DLQ batch. Zendesk retains job results for one day.

## Rate limiting

**Vendor limit:** commonly 700 requests/minute per account (plan-dependent). **drt caps this destination at 11 req/s** and will not exceed it even if you configure a higher number.

The limiter is shared per **subdomain**, so several syncs targeting the same Zendesk instance concurrently (`drt run --threads 4`) pace through one bucket instead of one bucket each.

Override to go **lower** than the cap:

```yaml
destination:
  type: zendesk
  subdomain: mycompany
  rate_limit:
    requests_per_second: 5
    burst: 10                # optional: let idle time bank up to 10 requests
```

`destination.rate_limit` beats `sync.rate_limit`, which beats the default of 10/s. When two syncs share a subdomain but request different rates, the lowest wins for both.

## Notes

- User upserts use Zendesk's `users/create_or_update_many` endpoint in batches of 100.
- User bulk-job completion and conservative whole-batch failure handling are verified against HTTP mocks only; no live Zendesk account was available.
- A POST `403` still means bulk user import is not enabled for the account and is reported through the normal HTTP error path.
- Organization upserts use Zendesk's `organizations/create_or_update` endpoint per row.
- drt caps the default request rate at 11 requests per second, below Zendesk's common 700 requests/minute account limit.
- `custom_fields_template` must render a JSON object.
