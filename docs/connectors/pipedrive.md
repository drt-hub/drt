# Pipedrive Destination

> Create or update Pipedrive persons, organizations, or deals from warehouse rows. Pipedrive has no native upsert, so drt searches for an existing entity first and then updates it or creates a new one.

## Installation

No extra package is needed:

```
pip install drt-core
```

## YAML Example

```yaml
destination:
  type: pipedrive
  api_token_env: PIPEDRIVE_API_TOKEN
  object: person
  match_field: email
sync:
  mode: full
  match_policy: upsert
  field_mappings:
    customer_tier: 9d5bd2d0f3a3c5ee1b2c3d4e5f60718293a4b5c6   # Pipedrive custom-field key
```

Set `PIPEDRIVE_API_TOKEN` to your Pipedrive API token. In this example the model query returns the columns `name`, `email` and `customer_tier`.

Organizations and deals use their documented exact-search keys:

```yaml
destination:
  type: pipedrive
  object: organization
  match_field: name
```

```yaml
destination:
  type: pipedrive
  object: deal
  match_field: title
```

## Configuration

| Field          | Type           | Default                            | Description                                                                                  |
|----------------|----------------|------------------------------------|----------------------------------------------------------------------------------------------|
| `type`         | `"pipedrive"`  | —                                  | Required                                                                                     |
| `api_token`    | string \| null | null                               | API token. Prefer `api_token_env` so no secret sits in YAML                                  |
| `api_token_env`| string \| null | `PIPEDRIVE_API_TOKEN`              | Name of the environment variable that holds the API token                                    |
| `base_url` | string \| null | `https://api.pipedrive.com/api/v2` | Override the API base URL. Must use `https` (plain `http` is accepted only for `localhost`) |
| `object`       | `"person"`, `"organization"` or `"deal"` | `person` | Pipedrive entity to write |
| `match_field` | string | `email` | Exact-search key: persons use `email`, `name` or `phone`; organizations use `name`; deals use `title`. Unsupported object/key combinations are rejected during config validation. |
| `retry_creates` | boolean | `false` | After an ambiguous create and an exact reconciliation miss, allow another blind `POST`. This can create duplicates; reconciliation itself does not require this option |
| `retry`        | object \| null | null                               | Retry settings; overrides `sync.retry` as a whole when set                                   |
| `rate_limit`   | object \| null | null                               | Request pacing; overrides `sync.rate_limit` as a whole when set                              |

At least one of `api_token` and `api_token_env` is required.

## Authentication

The token is sent in the `x-api-token` request header and never in the URL, so it cannot end up in request logs. A Pipedrive API token belongs to one user in one company, and requests can do whatever that user is allowed to do. OAuth is not supported. `base_url` must use `https`; plain `http` is accepted only for `localhost` (for tests), so the token is never sent unencrypted to another host.

## How matching works

For every row, drt reads the value of the `match_field` column and searches the matching v2 endpoint with `exact_match=true`; Pipedrive's exact match is not case sensitive. Persons use `/persons/search`, organizations use `/organizations/search`, and deals use `/deals/search`.

| Search result    | `match_policy: upsert` (default) | `update_only`                   | `create_only`                   |
|------------------|----------------------------------|---------------------------------|---------------------------------|
| No entity found  | Create it (`POST`)               | Skip the row                    | Create it (`POST`)              |
| One entity found | Update it (`PATCH`)              | Update it (`PATCH`)             | Skip the row                    |
| Several found    | Row error, nothing is written    | Row error, nothing is written   | Row error, nothing is written   |

drt never guesses which of several matching entities to update. Skipped rows are counted as `skipped`, and the ones skipped because of the policy are also counted in `skipped_no_match`. A row with an empty `match_field` value is a row error, and so is a search response that drt cannot read: it does not write in that case, because it could create a duplicate.

The search-then-create sequence is not atomic. Concurrent runs can both search before either create is visible and then create duplicate entities; this applies to persons as well as organizations and deals. The per-sync memory described below only coordinates rows handled by the same destination instance.

Use a token that can see every record it may match. Pipedrive search omits records outside the user's visibility, so drt would treat a hidden organization or deal as missing and create another one.

If the `match_field` column holds structured data (for example a list of emails, or `{"value": ..., "primary": true}` objects), drt reduces it to one trimmed value, the primary entry or else the first, and uses that same value for the search, the memory described below and the create. An empty result is a row error.

Match values are remembered for the whole sync (case-insensitively). A later row with the same key, even in a later batch, updates the entity that was found or created earlier instead of searching again or creating a duplicate; this also covers Pipedrive's search index not yet showing an entity created moments ago. If Pipedrive ever answers a create without returning the new entity's id, a later row with the same key becomes a row error rather than risking a duplicate. The memory is scoped by endpoint, match field, and the resolved token (held in memory only), holds one small entry per distinct match value in the run, and is cleared when the run ends.

## Mapping columns to Pipedrive fields

`sync.field_mappings` renames columns, and the rename runs before the destination sees the rows. After that, drt maps each column like this:

| Column                | Becomes                                                                              |
|-----------------------|--------------------------------------------------------------------------------------|
| `name`                | `name` (required when a person or organization is created)                            |
| `title`               | `title` (required when a deal is created)                                             |
| `owner_id`, `org_id`, `visible_to`, `label_ids` | The Pipedrive field of the same name                       |
| Organization fields `address`, `website`, `linkedin`, `industry`, `annual_revenue`, `employee_count` | The documented organization field of the same name |
| Deal fields `person_id`, `pipeline_id`, `stage_id`, `value`, `currency`, `status`, `probability`, `lost_reason`, `close_time`, `won_time`, `lost_time`, `expected_close_date`, `channel`, `channel_id`, `origin_id`, `is_archived`, `archive_time` | The documented deal field of the same name |
| `email` / `emails` | `emails: [{value, primary}]`, **only when a person is created**. Accepts one value, a list of values, or Pipedrive objects. The first entry is marked primary if none is |
| `phone` / `phones` | `phones: [{value, primary}]`, **only when a person is created**, same rules |
| **any other column**  | `custom_fields[<column name>]`                                                       |

**Custom fields:** Pipedrive stores custom fields under randomly generated 40-character keys. drt does not look these up for you, so `field_mappings` must rename every custom-field column to the relevant Person, Organization, or Deal field key. An unknown key is **not dropped**: it is sent as is, Pipedrive rejects it, and the API's message becomes a row error for that record.

A `NULL` in a custom-field column is sent as `null`, which Pipedrive treats as "clear this field". Filter or `COALESCE` such values in your model if you do not want existing values cleared.

When a person is updated, `email`, `emails`, `phone` and `phones` columns are never sent. See the unverified compatibility premise under [Known limitations](#known-limitations). These columns set the contact lists only when a person is created. The `match_field` column is also left out of an update, because it already matches. An update with nothing else to change is counted as `skipped`.

## Sync modes

`full`, `incremental` and `upsert` all run the search-then-write path above for each row. `replace` and `mirror` are rejected by the engine before anything is extracted, because Pipedrive cannot do those operations. `sync.write_policy: fill_empty` is not supported either and is rejected the same way. Pipedrive cannot be read back by drt, so `drt plan` reports "plan unavailable" for this destination.

## Errors and retries

- Each failed row becomes a row error with the HTTP status and, when Pipedrive returns JSON, only its documented `error`, `error_info` and `code` fields (bounded to 500 characters). The raw response body is never stored in the DLQ because it can echo rejected PII. With `sync.on_error: fail` (the default), drt stops at the first failed row and the remaining rows are not attempted; with `on_error: skip`, drt records the row error and continues with the next row.
- Searches and id-addressed updates retry transient errors with exponential backoff. A create retries HTTP 429 and connection-establishment failures, where no entity was accepted. If a create response is lost or a proxy returns 5xx, delivery is unknown: drt re-searches once by the exact `match_field`. Exactly one match is accepted as the created entity; several matches are a RowError listing their IDs; no match fails closed because Pipedrive's search index may lag the write. A 429 caused by an exhausted daily budget keeps failing until the budget resets. New organization/deal error text does not echo the match value.
- A missing token raises an error for the whole batch. An empty batch returns immediately without contacting Pipedrive.

### Retry safety and operator recovery

| Operation | Classification | Protection and remaining risk |
|-----------|----------------|-------------------------------|
| Person search; `PATCH /persons/{id}` | Idempotent/addressed | Ordinary configured retries are safe for the same person ID |
| `POST /persons` | Reconciliable create | The exact non-empty `match_field` value is the reconciliation key. It protects the immediate ambiguous attempt; the per-sync cache protects later rows only after a create or search response returns. Pipedrive native idempotency-key support is unverified. A blind replay can create two people with the same email, name or phone |
| Organization search / `PATCH /organizations/{id}`; deal search / `PATCH /deals/{id}` | Idempotent/addressed | Ordinary configured retries are safe for the same entity ID |
| `POST /organizations`; `POST /deals` | Reconciliable create | Exact `name` or `title` reconciliation, plus the per-sync cache, protects the immediate ambiguous attempt. A blind replay can create duplicate organizations or deals when `retry_creates: true` is enabled |

When a RowError says create delivery is unknown, assume the first `POST` may have worked. Search Pipedrive for the row's exact configured `match_field`, allow time for search indexing, and merge/remove duplicates if necessary before using `drt retry` or manually replaying the row. The warehouse delivery ledger cannot resolve this window because it is marked only after a confirmed response. Set `destination.retry_creates: true` only if availability is worth the duplicate-person risk; drt warns whenever that opt-in causes a blind replay.

## Rate limits and per-row cost

Pipedrive's official rate-limit and Persons API documentation was read on **2026-11-22**. The daily company budget is `30,000 × plan multiplier × seats`, plus purchased top-ups, and resets at midnight in Pipedrive's server timezone. A person search costs **20** tokens and a create or update costs **5**, so each row costs about **25** tokens (1,000 rows are roughly 25,000 tokens). Rows skipped by `match_policy` still cost the 20-token search, and a repeated key within a batch costs only one search.

Pipedrive applies burst limits per token over a rolling two-second window. Person search has a separate **10 requests per 2 seconds** limit for every plan. API-token traffic starts at **20 requests per 2 seconds** on Lite. drt therefore uses separate process-wide buckets per token: searches are conservatively paced at 4 requests/second, while writes are capped at 10 requests/second. Every HTTP retry attempt acquires its bucket again, including the reconciliation search after an ambiguous create. A configured lower positive rate still wins.

Use `rate_limit.requests_per_second` (on the destination or in `sync`) to stay below your plan's burst limit:

```yaml
destination:
  type: pipedrive
  api_token_env: PIPEDRIVE_API_TOKEN
  rate_limit:
    requests_per_second: 5
```

## Known limitations

- The connector has no live Pipedrive account test; the organization and deal paths are covered by fake HTTP clients only. Their endpoint paths, exact-search parameters, documented standard fields, and create/update shapes were checked against the current official API references. It does not guess at other match fields, native idempotency keys, or entity-specific behaviors not documented there. Person contact-list update behavior remains the existing conservative implementation.

## References

- [Pipedrive Persons API](https://developers.pipedrive.com/docs/api/v1/Persons)
- [Pipedrive Organizations API](https://developers.pipedrive.com/docs/api/v1/Organizations)
- [Pipedrive Deals API](https://developers.pipedrive.com/docs/api/v1/Deals)
- [Pipedrive Search API rate-limit announcement](https://developers.pipedrive.com/changelog/post/announcing-search-api-rate-limit)
- [Pipedrive authentication](https://pipedrive.readme.io/docs/core-api-concepts-authentication)
- [Pipedrive rate limiting](https://pipedrive.readme.io/docs/core-api-concepts-rate-limiting)
- [Pipedrive: guide for optimizing API usage](https://pipedrive.readme.io/docs/guide-for-optimizing-api-usage)
