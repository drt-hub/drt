"""SaaS / API / messaging destination configs (#721 split from models.py).

Webhook, CRM, marketing, issue-tracker, email and staged-upload destinations.
All ``*DestinationConfig`` here are members of the
:data:`~drt.config.sync_options.DestinationConfig` union.
"""

from __future__ import annotations

from typing import Any, Literal
from urllib.parse import urlparse

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator, model_validator

from drt.config.base import (
    LITERAL_CREDENTIAL_KEY,
    ApiKeyAuth,
    AuthConfig,
    BasicAuth,
    BearerAuth,
    DescribableConfig,
    OAuth2ClientCredentialsAuth,
    PaginationConfig,
    RateLimitConfig,
    RetryConfig,
)


def _webhook_identity(url: str | None, url_env: str | None) -> str:
    """Identify a webhook endpoint for rate-limit keying (#769).

    Shared by Slack / Discord / Teams, whose configs are the same shape and
    whose ``describe()`` is the literal ``"webhook"`` for every instance. The
    env-var name wins when present; a literal URL is itself the credential
    (anyone holding it can post) and is **not** derived from at all — it
    collapses to :data:`LITERAL_CREDENTIAL_KEY`, so every inline webhook of
    this shape shares one bucket. See that constant for why a digest was
    rejected.
    """
    if url_env:
        return url_env
    if url:
        return LITERAL_CREDENTIAL_KEY
    return "unset"


def _auth_identity(auth: AuthConfig | None) -> str:
    """Identify the account behind an auth block for rate-limit keying (#769).

    Env-var *names* are preferred over the secrets they hold: ``token_env``
    pins the same account just as reliably, and keeps the credential out of a
    dict key entirely. A literal collapses to :data:`LITERAL_CREDENTIAL_KEY`
    instead of being derived from — so inline-literal configs of one auth shape
    share a bucket rather than getting one each. Configs sharing one credential
    share one vendor quota, which is exactly the bucketing the registry wants.
    """
    if auth is None:
        return "noauth"
    if isinstance(auth, BearerAuth):
        return auth.token_env or (LITERAL_CREDENTIAL_KEY if auth.token else "noauth")
    if isinstance(auth, ApiKeyAuth):
        return auth.value_env or (LITERAL_CREDENTIAL_KEY if auth.value else "noauth")
    if isinstance(auth, BasicAuth):
        return auth.username_env
    if isinstance(auth, OAuth2ClientCredentialsAuth):
        # The token URL is the tenant; client_id_env disambiguates apps on it.
        return f"{auth.token_url}|{auth.client_id_env}"
    return "noauth"  # pragma: no cover - AuthConfig union is exhaustive above


class RestApiDestinationConfig(DescribableConfig):
    type: Literal["rest_api"]
    url: str
    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE"] = "POST"
    headers: dict[str, str] = Field(default_factory=dict)
    body_template: str | None = None
    body_mode: Literal["record", "batch"] = "record"
    batch_template: str | None = None
    max_records_per_request: int | None = None
    error_path: str | None = None
    auth: AuthConfig | None = None
    pagination: PaginationConfig | None = None
    # Blind POST replay is an explicit duplicate-risk opt-in (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # Retry-safety for fire-and-forget destinations (#897): a Jinja template
    # sent as `native_idempotency_header`'s value on every request. See
    # rest_api.py's load() for the exact context each mode renders with:
    # `body_mode: record` has `row` + `sync_name` in scope (a stable,
    # content-derived key is the point -- retrying the same row across
    # separate runs should dedupe against a prior successful delivery);
    # `body_mode: batch` has `sync_name` + a fresh `request_id` (a random
    # token, generated once per HTTP chunk before drt's own retry loop, so
    # retries of that one chunk reuse it but every chunk/run gets a fresh
    # one) -- `row` is out of scope there, so referencing it is a runtime
    # template error, not a silently empty key.
    native_idempotency_key: str | None = None
    native_idempotency_header: str = "Idempotency-Key"  # Stripe's de-facto convention

    @field_validator("max_records_per_request", mode="after")
    @classmethod
    def _check_max_records_per_request(cls, value: int | None) -> int | None:
        if value is not None and value < 1:
            raise ValueError("max_records_per_request must be at least 1.")
        return value

    @model_validator(mode="after")
    def _check_body_mode_templates(self) -> RestApiDestinationConfig:
        if self.body_mode == "batch":
            if self.batch_template is None:
                raise ValueError("batch_template is required when body_mode is 'batch'.")
            if self.body_template is not None:
                raise ValueError(
                    "body_template cannot be set when body_mode is 'batch'; use batch_template."
                )
        elif self.batch_template is not None:
            raise ValueError("batch_template cannot be set when body_mode is 'record'.")
        return self

    def _describe_detail(self) -> str:
        return f"{self.url}"

    def rate_limit_key(self) -> str:
        """Per host (#769). Paths vary sync to sync — ``/v1/users`` and
        ``/v2/orders`` on one API — but the published quota is per host, so
        ``netloc`` (host plus any port) is the endpoint that shares it. This is
        also what makes ``rest_api.py``'s two limiters resolve to one bucket.
        """
        return f"{self.type}:{urlparse(self.url).netloc}"


class SQSDestinationConfig(DescribableConfig):
    """Amazon SQS destination using the standard boto3 credential chain."""

    type: Literal["sqs"]
    queue_url_env: str
    region: str | None = None
    # FIFO-only fields; validation requires the resolved queue URL.
    message_group_id_field: str | None = None
    deduplication_id_field: str | None = None
    retry: RetryConfig | None = None
    rate_limit: RateLimitConfig | None = None

    def _describe_detail(self) -> str:
        return self.queue_url_env


class RedisDestinationConfig(DescribableConfig):
    """Redis online cache destination.

    One source row maps to one Redis key.  ``value_format: hash`` writes the
    row fields with ``HSET``; ``value_format: json`` writes the complete row as
    one JSON string with ``SET``.  Connection material is deliberately named by
    environment variables rather than stored in project YAML.
    """

    model_config = ConfigDict(extra="forbid")

    type: Literal["redis"]
    url_env: str
    key_template: str
    value_format: Literal["hash", "json"] = Field(
        default="json",
        validation_alias=AliasChoices("value_format", "value_mode", "format"),
    )
    ttl_seconds: int | None = Field(
        default=None,
        validation_alias=AliasChoices("ttl_seconds", "ttl"),
        gt=0,
    )
    username_env: str | None = None
    password_env: str | None = None
    # Kept as an explicit field so ``cluster: true`` is rejected rather than
    # silently ignored by Pydantic's default extra-field behaviour.
    cluster: bool = False

    @model_validator(mode="after")
    def _check_redis_shape(self) -> RedisDestinationConfig:
        if not self.url_env.strip():
            raise ValueError("Redis destination url_env must be a non-empty environment variable.")
        if not self.key_template.strip():
            raise ValueError("Redis destination key_template must be non-empty.")
        if self.cluster:
            raise ValueError(
                "Redis destination cluster mode is not supported; configure a standalone URL."
            )
        return self

    def _describe_detail(self) -> str:
        return "cache"

    def rate_limit_key(self) -> str:
        # The environment-variable name scopes the process-local limiter
        # without resolving or deriving anything from the URL or credentials.
        return f"redis:{self.url_env}"


class SlackDestinationConfig(DescribableConfig):
    _detail_is_public = True  # object identity only (#696) — safe for hosted docs
    type: Literal["slack"]
    webhook_url: str | None = None
    webhook_url_env: str | None = None
    # Jinja2 template for Slack message. Supports plain text or Block Kit JSON.
    # Plain text example: "New user: {{ row.name }} ({{ row.email }})"
    # Block Kit: full JSON payload as template string
    message_template: str = "{{ row }}"
    # If True, treat message_template as a Block Kit JSON payload
    block_kit: bool = False
    # Incoming-webhook messages have no documented replay key (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # (#897) Accepted but a no-op: Slack Incoming Webhooks have no native
    # client-supplied idempotency mechanism to wire this to -- `drt validate`
    # warns rather than silently ignoring it.
    native_idempotency_key: str | None = None

    def _describe_detail(self) -> str:
        return "webhook"

    def rate_limit_key(self) -> str:
        """Per webhook (#769). ``describe()`` returns the literal ``"webhook"``
        for every Slack config, so keying on it would throttle unrelated
        workspaces against each other. The env-var name is preferred; a literal
        URL is a credential and collapses to :data:`LITERAL_CREDENTIAL_KEY`
        rather than being embedded or digested.
        """
        return f"{self.type}:{_webhook_identity(self.webhook_url, self.webhook_url_env)}"


class TwilioDestinationConfig(DescribableConfig):
    type: Literal["twilio"]

    account_sid: str | None = None
    account_sid_env: str | None = None

    auth_token: str | None = None
    auth_token_env: str | None = None

    from_number: str  # Twilio phone number (E.164 format)

    # Jinja2 template → destination phone number
    to_template: str  # e.g. "{{ row.phone }}"

    # Jinja2 template → SMS body
    message_template: str
    # Classic Messages API creates have no documented replay key (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # (#897) Accepted but a no-op: Twilio's `I-Twilio-Idempotency-Token` is
    # documented only for newer resources (Conversations Orchestrator,
    # Broadcast API, Monitor Alarms), not the classic Messages endpoint this
    # destination calls -- `drt validate` warns rather than silently ignoring it.
    native_idempotency_key: str | None = None

    def _describe_detail(self) -> str:
        return f"{self.from_number}"

    def describe_safe(self) -> str:
        # Country-code prefix only — enough to tell regions apart, not a number.
        prefix = self.from_number[:3] if self.from_number.startswith("+") else ""
        return f"{self.type} ({prefix}\u2026)" if prefix else str(self.type)

    def rate_limit_key(self) -> str:
        """Per Twilio account (#769) \u2014 the quota follows the account SID, not
        the sending number. Note ``describe_safe()`` deliberately keeps only a
        country-code prefix (#696); that lossiness is why it cannot be the key.
        """
        account = self.account_sid_env or (LITERAL_CREDENTIAL_KEY if self.account_sid else "unset")
        return f"{self.type}:{account}"

    @model_validator(mode="after")
    def _check_auth(self) -> TwilioDestinationConfig:
        if not (self.account_sid or self.account_sid_env):
            raise ValueError("account_sid or account_sid_env is required.")
        if not (self.auth_token or self.auth_token_env):
            raise ValueError("auth_token or auth_token_env is required.")
        return self


class DiscordDestinationConfig(DescribableConfig):
    _detail_is_public = True  # object identity only (#696) — safe for hosted docs
    type: Literal["discord"]
    webhook_url: str | None = None
    webhook_url_env: str | None = None
    # Jinja2 template for Discord message. Supports plain text or embeds JSON.
    # Plain text example: "New user: {{ row.name }} ({{ row.email }})"
    # Embeds: full JSON payload with "embeds" array
    message_template: str = "{{ row }}"
    # If True, treat message_template as a JSON payload with embeds
    embeds: bool = False
    # Webhook message creates have no documented replay key (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # (#897) Accepted but a no-op: no documented native idempotency mechanism
    # on Discord's webhook execute endpoint -- `drt validate` warns rather
    # than silently ignoring it.
    native_idempotency_key: str | None = None

    def _describe_detail(self) -> str:
        return "webhook"

    def rate_limit_key(self) -> str:
        """Per webhook (#769) — Discord rate-limits each webhook route
        separately, and ``describe()`` collides them all as ``"webhook"``.
        """
        return f"{self.type}:{_webhook_identity(self.webhook_url, self.webhook_url_env)}"


class GitHubActionsDestinationConfig(DescribableConfig):
    type: Literal["github_actions"]
    owner: str
    repo: str
    workflow_id: str  # filename (e.g. "deploy.yml") or workflow ID
    ref: str = "main"  # branch/tag to run on
    # Jinja2 template → JSON object for workflow inputs
    # Example: '{"environment": "{{ row.env }}", "version": "{{ row.version }}"}'
    inputs_template: str | None = None
    auth: BearerAuth = Field(default_factory=lambda: BearerAuth(type="bearer"))
    # workflow_dispatch has no documented replay key; a replay can start a second run (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # (#897) Accepted but a no-op: `workflow_dispatch` has no idempotency
    # guarantee and its response body carries no run id to dedup against --
    # `drt validate` warns rather than silently ignoring it.
    native_idempotency_key: str | None = None

    def _describe_detail(self) -> str:
        return f"{self.owner}/{self.repo}"

    def rate_limit_key(self) -> str:
        """Per GitHub token (#769). GitHub's REST quota is per authenticated
        user / app across all repositories, so two syncs dispatching workflows
        in different repos under one token still share one budget — keying on
        ``owner/repo`` would split a quota that is not actually split.
        """
        return f"{self.type}:{_auth_identity(self.auth)}"


class GoogleSheetsDestinationConfig(DescribableConfig):
    _detail_is_public = True  # object identity only (#696) — safe for hosted docs
    type: Literal["google_sheets"]
    spreadsheet_id: str
    sheet: str = "Sheet1"
    mode: Literal["overwrite", "append"] = "overwrite"
    credentials_path: str | None = None
    credentials_env: str | None = None

    def _describe_detail(self) -> str:
        return f"{self.sheet}"


class HubSpotAssociationEnd(BaseModel):
    """One side of a HubSpot association: object type plus record ID template."""

    model_config = ConfigDict(extra="forbid")

    object_type: str = Field(min_length=1)
    # Jinja2 template that renders to a HubSpot record ID.
    id: str = Field(min_length=1)


class HubSpotDestinationConfig(DescribableConfig):
    _detail_is_public = True  # object identity only (#696) — safe for hosted docs
    type: Literal["hubspot"]
    # Standard names or a custom object's fully qualified name / object type ID.
    object_type: str = "contacts"
    # Property used as upsert key (contacts → email, deals → dealname, etc.)
    id_property: str = "email"
    # Jinja2 template → JSON object of HubSpot properties
    # Example: '{"email": "{{ row.email }}", "firstname": "{{ row.name }}"}'
    properties_template: str | None = None
    # The next four apply only to object_type: associations.
    # "from" is a Python keyword, hence the alias.
    from_: HubSpotAssociationEnd | None = Field(default=None, alias="from")
    to: HubSpotAssociationEnd | None = None
    # Omitted means HubSpot's default association.
    association_type: int | None = None
    # Who defined association_type; HubSpot needs both to identify a type.
    association_category: Literal["HUBSPOT_DEFINED", "USER_DEFINED", "INTEGRATOR_DEFINED"] = (
        "HUBSPOT_DEFINED"
    )
    # Skip a record that already has a link to the target object type (best effort).
    only_if_none: bool = True
    auth: BearerAuth = Field(default_factory=lambda: BearerAuth(type="bearer"))
    # Blind replay after create reconciliation misses is an explicit duplicate-risk opt-in.
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit

    @model_validator(mode="after")
    def _check_associations(self) -> HubSpotDestinationConfig:
        if self.object_type == "associations":
            if self.from_ is None or self.to is None:
                raise ValueError("object_type: associations requires both 'from' and 'to'.")
            if self.properties_template is not None:
                raise ValueError("properties_template is not used with object_type: associations.")
            if "association_category" in self.model_fields_set and self.association_type is None:
                raise ValueError("association_category requires association_type.")
            if self.association_type is not None and not self.only_if_none:
                # HubSpot replaces a pair's existing label when only a new one is sent.
                raise ValueError(
                    "association_type cannot be used with only_if_none: false, "
                    "because it can remove a pair's existing labels."
                )
        else:
            association_only = {
                "from_",
                "to",
                "association_type",
                "association_category",
                "only_if_none",
            }
            if association_only & self.model_fields_set:
                raise ValueError(
                    "from, to, association_type and only_if_none require object_type: associations."
                )
        return self

    def _describe_detail(self) -> str:
        return f"{self.object_type}"

    def rate_limit_key(self) -> str:
        """Per portal, i.e. per token (#769).

        ``object_type`` must NOT appear here. HubSpot's quota is per portal and
        shared across contacts / deals / companies, so keying on
        ``describe()`` — which *does* include ``object_type`` — would hand
        ``hubspot (contacts)`` and ``hubspot (deals)`` a limiter each and let
        one portal be hit at twice the configured rate. That under-sharing is
        the exact bug this key exists to prevent.
        """
        return f"{self.type}:{_auth_identity(self.auth)}"


class PipedriveDestinationConfig(DescribableConfig):
    """Pipedrive CRM destination: search by match_field, then create or update."""

    _detail_is_public = True  # object identity only (#696) - safe for hosted docs
    type: Literal["pipedrive"]
    api_token: str | None = None
    api_token_env: str | None = "PIPEDRIVE_API_TOKEN"
    # Default is https://api.pipedrive.com/api/v2; override for a different host.
    base_url: str | None = None
    object: Literal["person", "organization", "deal"] = "person"
    match_field: Literal["email", "name", "phone", "title"] = "email"
    # Blind replay after create reconciliation misses is an explicit duplicate-risk opt-in.
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit

    def _describe_detail(self) -> str:
        return f"{self.object}"

    def rate_limit_key(self) -> str:
        """Per Pipedrive API token (#769)."""
        account = self.api_token_env or (LITERAL_CREDENTIAL_KEY if self.api_token else "unset")
        return f"{self.type}:{account}"

    @field_validator("base_url", mode="after")
    @classmethod
    def _check_base_url(cls, value: str | None) -> str | None:
        if value is None:
            return value
        parsed = urlparse(value)
        host = parsed.hostname or ""
        if parsed.scheme == "https" and host:
            return value
        if parsed.scheme == "http" and host in {"localhost", "127.0.0.1", "::1"}:
            return value  # plain http only for local test servers
        raise ValueError("base_url must use https (plain http is only allowed for localhost).")

    @model_validator(mode="after")
    def _check_api_token(self) -> PipedriveDestinationConfig:
        if not self.api_token and not self.api_token_env:
            raise ValueError("api_token or api_token_env is required.")
        allowed_match_fields = {
            "person": {"email", "name", "phone"},
            # Pipedrive's exact organization search supports name (among other broad
            # search fields), but only name is a stable entity key exposed by this
            # connector. Deals have the analogous title search key.
            "organization": {"name"},
            "deal": {"title"},
        }
        if self.match_field not in allowed_match_fields[self.object]:
            supported = ", ".join(sorted(allowed_match_fields[self.object]))
            raise ValueError(
                f"match_field {self.match_field!r} is not supported for Pipedrive "
                f"object {self.object!r}; use one of: {supported}."
            )
        return self


class ZendeskDestinationConfig(DescribableConfig):
    _detail_is_public = True  # object identity only (#696) — safe for hosted docs
    type: Literal["zendesk"]
    subdomain: str | None = None
    subdomain_env: str | None = None
    email: str | None = None
    email_env: str | None = None
    api_token: str | None = None
    api_token_env: str | None = None
    object: Literal["user", "organization"] = "user"
    id_field: str | None = None
    custom_fields_template: str | None = None
    # Polling budget: no new poll starts after it elapses and request timeouts are bounded by
    # what remains; a request already in flight is bounded per network operation, not in total.
    poll_timeout_seconds: int = Field(default=120, gt=0)
    # Rows without an identity (id / external_id / user email) are blind creates (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit

    def _describe_detail(self) -> str:
        return f"{self.object}"

    def rate_limit_key(self) -> str:
        """Per subdomain (#769) — one Zendesk instance, one quota, whichever
        object a sync writes. ``describe()`` details the object instead, so
        users and organizations on one subdomain would wrongly get a bucket each.
        """
        subdomain = self.subdomain_env or self.subdomain or "unset"
        return f"{self.type}:{subdomain}"


class AmplitudeDestinationConfig(DescribableConfig):
    type: Literal["amplitude"]
    api_key: str | None = None
    api_key_env: str | None = "AMPLITUDE_API_KEY"
    region: Literal["default", "eu"] = "default"
    endpoint: Literal["identify", "event"] = "identify"
    user_id_field: str = "user_id"
    device_id_field: str | None = None
    event_type_field: str | None = None
    event_type: str | None = None
    time_field: str | None = None
    insert_id_field: str | None = None
    properties_template: str | None = None
    batch_size: int = 1000
    min_id_length: int | None = None
    retry: RetryConfig | None = None
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit

    def _describe_detail(self) -> str:
        return f"{self.endpoint}, {self.region}"

    def rate_limit_key(self) -> str:
        """Per project (API key) and region (#769). The two endpoints
        (``identify`` / ``event``) bill against one project quota, so the
        endpoint is excluded — but ``region`` is a genuinely different host
        (``api.eu`` vs the default) with its own budget, so it stays.
        """
        account = self.api_key_env or (LITERAL_CREDENTIAL_KEY if self.api_key else "unset")
        return f"{self.type}:{self.region}:{account}"

    @model_validator(mode="after")
    def _check_api_key(self) -> AmplitudeDestinationConfig:
        if not self.api_key and not self.api_key_env:
            raise ValueError("api_key or api_key_env is required.")
        return self

    @model_validator(mode="after")
    def _check_event_endpoint(self) -> AmplitudeDestinationConfig:
        if self.endpoint == "event" and not self.event_type and not self.event_type_field:
            raise ValueError("event_type or event_type_field is required when endpoint is 'event'.")
        return self

    @field_validator("batch_size", mode="after")
    @classmethod
    def _clamp_batch_size(cls, value: int) -> int:
        return max(1, min(value, 1000))


class AirtableDestinationConfig(BaseModel):
    type: Literal["airtable"]
    access_token: str | None = None
    access_token_env: str | None = "AIRTABLE_TOKEN"
    base_id: str
    table_name: str
    # When set, records are upserted by matching this field (Airtable
    # performUpsert / fieldsToMergeOn). Omit for append-only.
    primary_key: str | None = None
    # Append POSTs have no replay key; allow ambiguous retries only by explicit opt-in.
    retry_creates: bool = False
    retry: RetryConfig | None = None
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit

    def describe(self) -> str:
        return f"airtable ({self.base_id}/{self.table_name})"

    def describe_safe(self) -> str:
        return f"airtable ({self.table_name})"

    def rate_limit_key(self) -> str:
        """Per base (#769) — Airtable's 5 req/s cap is per base, shared by every
        table in it, so ``table_name`` is deliberately excluded.

        Defined here rather than inherited: this config subclasses ``BaseModel``
        directly (it hand-rolls ``describe()``), one of ten SaaS configs that do.
        Normalizing them onto ``DescribableConfig`` is a separate refactor.
        """
        return f"{self.type}:{self.base_id}"

    @model_validator(mode="after")
    def _check_token(self) -> AirtableDestinationConfig:
        if not self.access_token and not self.access_token_env:
            raise ValueError("access_token or access_token_env is required.")
        return self


_KLAVIYO_BACKFILL_MIN_REVISION = "2026-07-15"  # see revision field docstring below


class KlaviyoDestinationConfig(BaseModel):
    type: Literal["klaviyo"]
    api_key: str | None = None
    api_key_env: str | None = "KLAVIYO_API_KEY"
    endpoint: Literal["profile", "event"] = "profile"
    # Row field used as the profile identifier (email).
    email_field: str = "email"
    # Event name configuration. metric_name_field takes precedence when set.
    metric_name_field: str | None = None
    metric_name: str | None = None
    time_field: str | None = None
    value_field: str | None = None
    unique_id_field: str | None = None
    # Jinja2 JSON template → custom profile/event properties. When omitted,
    # all row fields except email_field are sent as custom properties.
    properties_template: str | None = None
    # Optional: add each upserted profile to this Klaviyo list.
    list_id: str | None = None
    list_id_env: str | None = None
    # Klaviyo API revision (sent as the `revision` header). 2026-07-15 is the
    # minimum that recognizes `backfill` below (added at that exact revision
    # -- Klaviyo's changelog) -- confirmed via Klaviyo's own changelog that
    # nothing between 2026-01-15 and 2026-07-15 changes the Profiles,
    # Lists-relationships, or Accounts behavior this destination already
    # relies on (the one breaking change in that range, plural
    # `conversations` on profiles, touches a relationship this destination
    # never reads).
    revision: str = _KLAVIYO_BACKFILL_MIN_REVISION
    # (#1075) Event-endpoint only: suppresses live flow/automation triggers
    # for this event, so a first full sync or a cursor-override replay of
    # historical rows doesn't re-send customer-facing messages (emails/SMS)
    # for events that already happened. The event still counts toward
    # metrics/segmentation -- only flow triggering is suppressed.
    backfill: bool = False
    # Blind replay after a profile-create or list-membership reconciliation miss is an
    # explicit duplicate-risk opt-in. Native profile-import upserts do not need this.
    retry_creates: bool = False
    retry: RetryConfig | None = None
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit

    def describe(self) -> str:
        resource = "profiles" if self.endpoint == "profile" else "events"
        return f"klaviyo ({resource})"

    def describe_safe(self) -> str:
        return self.describe()  # detail is object identity only (#696)

    def rate_limit_key(self) -> str:
        """Per Klaviyo account (API key) (#769). ``list_id`` is excluded — the
        quota is account-wide, and ``describe()`` includes the selected endpoint,
        so it cannot serve as the shared account key. (``BaseModel``-direct
        config — see ``AirtableDestinationConfig``.)
        """
        account = self.api_key_env or (LITERAL_CREDENTIAL_KEY if self.api_key else "unset")
        return f"{self.type}:{account}"

    @model_validator(mode="after")
    def _check_api_key(self) -> KlaviyoDestinationConfig:
        if not self.api_key and not self.api_key_env:
            raise ValueError("api_key or api_key_env is required.")
        return self

    @model_validator(mode="after")
    def _check_event_endpoint(self) -> KlaviyoDestinationConfig:
        if self.endpoint == "event" and not self.metric_name and not self.metric_name_field:
            raise ValueError(
                "metric_name or metric_name_field is required when endpoint is 'event'."
            )
        # Klaviyo defaults an omitted unique_id to the event timestamp truncated
        # to one second, which can drop distinct events and makes retries unsafe.
        if self.endpoint == "event" and (
            self.unique_id_field is None or not self.unique_id_field.strip()
        ):
            raise ValueError("unique_id_field is required when endpoint is 'event'.")
        if self.backfill and self.endpoint != "event":
            raise ValueError("backfill is only meaningful when endpoint is 'event'.")
        # Codex review on #1075: a config written before this field existed
        # (or one that deliberately pins an older revision) could set
        # backfill: true alongside an explicit revision older than the one
        # Klaviyo introduced it at -- silently failing to suppress flow
        # triggering, defeating the entire point of the field. Klaviyo
        # revisions are YYYY-MM-DD strings, so lexical comparison is a valid
        # date comparison here.
        if self.backfill and self.revision < _KLAVIYO_BACKFILL_MIN_REVISION:
            raise ValueError(
                f"backfill requires revision >= {_KLAVIYO_BACKFILL_MIN_REVISION!r} "
                f"(Klaviyo's own minimum for this field); got {self.revision!r}."
            )
        return self


class MixpanelDestinationConfig(DescribableConfig):
    type: Literal["mixpanel"]
    # endpoint selects which Mixpanel API to target:
    #   people_set    -> /engage#profile-set (auth: project token, per-record)
    #   import_events -> /import             (auth: service account + project_id)
    endpoint: Literal["people_set", "import_events"] = "people_set"
    region: Literal["default", "eu"] = "default"

    # people_set auth — project token
    project_token: str | None = None
    project_token_env: str | None = "MIXPANEL_TOKEN"

    # import_events auth — service account + numeric project id
    project_id: str | None = None
    service_account_username: str | None = None
    service_account_username_env: str | None = "MIXPANEL_SA_USERNAME"
    service_account_secret: str | None = None
    service_account_secret_env: str | None = "MIXPANEL_SA_SECRET"

    # field mapping
    distinct_id_field: str = "distinct_id"
    event_name_field: str | None = None  # import_events: per-row event name
    event_name: str | None = None  # import_events: constant event name
    time_field: str | None = None  # import_events: row field for event time
    insert_id_field: str | None = None  # import_events: dedup id (else derived)
    properties_template: str | None = None

    batch_size: int = 2000
    retry: RetryConfig | None = None
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit

    def _describe_detail(self) -> str:
        return f"{self.endpoint}, {self.region}"

    def rate_limit_key(self) -> str:
        """Per Mixpanel project and region (#769).

        The two endpoints authenticate differently — ``people_set`` with a
        project token, ``import_events`` with a service account plus numeric
        project id — so the identity is taken from whichever applies. Both bill
        against one project, so the endpoint itself is not part of the key.
        """
        if self.endpoint == "people_set":
            account = self.project_token_env or (
                LITERAL_CREDENTIAL_KEY if self.project_token else "unset"
            )
        else:
            account = self.project_id or "unset"
        return f"{self.type}:{self.region}:{account}"

    @model_validator(mode="after")
    def _check_auth(self) -> MixpanelDestinationConfig:
        if self.endpoint == "people_set":
            if not self.project_token and not self.project_token_env:
                raise ValueError(
                    "project_token or project_token_env is required for endpoint 'people_set'."
                )
        else:  # import_events
            if not self.project_id:
                raise ValueError("project_id is required for endpoint 'import_events'.")
            has_user = self.service_account_username or self.service_account_username_env
            has_secret = self.service_account_secret or self.service_account_secret_env
            if not has_user or not has_secret:
                raise ValueError(
                    "service account credentials (username + secret, or their *_env "
                    "vars) are required for endpoint 'import_events'."
                )
        return self

    @model_validator(mode="after")
    def _check_event_name(self) -> MixpanelDestinationConfig:
        if self.endpoint == "import_events" and not self.event_name and not self.event_name_field:
            raise ValueError(
                "event_name or event_name_field is required when endpoint is 'import_events'."
            )
        return self

    @field_validator("batch_size", mode="after")
    @classmethod
    def _clamp_batch_size(cls, value: int) -> int:
        # Mixpanel caps both /engage and /import at 2000 records per request.
        return max(1, min(value, 2000))


class IntercomDestinationConfig(DescribableConfig):
    _detail_is_public = True  # object identity only (#696) — safe for hosted docs
    type: Literal["intercom"]

    auth: AuthConfig

    # Jinja2 JSON template for contact payload
    properties_template: str

    # Blind replay after create reconciliation misses is an explicit duplicate-risk opt-in.
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit

    def _describe_detail(self) -> str:
        return "contacts"

    def rate_limit_key(self) -> str:
        """Per Intercom workspace, identified by its access token (#769).
        ``describe()`` is the constant ``"contacts"`` for every config, so it
        would collide unrelated workspaces into one bucket.
        """
        return f"{self.type}:{_auth_identity(self.auth)}"


class SendGridDestinationConfig(BaseModel):
    type: Literal["sendgrid"]
    from_email: str
    from_name: str | None = None
    subject_template: str
    body_template: str
    to_email_field: str = "email"
    list_ids: list[str] | None = None
    auth: BearerAuth = Field(default_factory=lambda: BearerAuth(type="bearer"))
    # Mail Send has no documented replay key; batch_id is not dedup (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # (#897) Accepted but a no-op: SendGrid v3 `mail/send` has no
    # idempotency-key support -- `drt validate` warns rather than silently
    # ignoring it.
    native_idempotency_key: str | None = None

    def describe(self) -> str:
        return f"sendgrid ({self.from_email})"

    def describe_safe(self) -> str:
        domain = self.from_email.rsplit("@", 1)[-1] if "@" in self.from_email else ""
        return f"sendgrid (\u2026@{domain})" if domain else "sendgrid"

    def rate_limit_key(self) -> str:
        """Per SendGrid API key (#769). The sending quota belongs to the key,
        not the From address, so two syncs sending as different senders on one
        key still share the budget. (``BaseModel``-direct config.)
        """
        return f"{self.type}:{_auth_identity(self.auth)}"


class LinearDestinationConfig(BaseModel):
    type: Literal["linear"]
    team_id: str | None = None
    team_id_env: str | None = None
    title_template: str
    description_template: str
    label_ids: list[str] = []
    assignee_id: str | None = None
    auth: BearerAuth = Field(default_factory=lambda: BearerAuth(type="bearer"))
    # issueCreate has no verified replay key; a replay can create a second issue (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # (#897) Accepted but a no-op: Linear's GraphQL API documents no
    # idempotency key or dedup-capable mutation id for `issueCreate` --
    # `drt validate` warns rather than silently ignoring it.
    native_idempotency_key: str | None = None

    def describe(self) -> str:
        return "linear (issue)"

    def describe_safe(self) -> str:
        return self.describe()  # detail is object identity only (#696)

    def rate_limit_key(self) -> str:
        """Per Linear API key (#769) — the GraphQL quota is per authenticated
        actor across teams, so ``team_id`` is excluded. ``describe()`` is the
        constant ``"linear (issue)"``. (``BaseModel``-direct config.)
        """
        return f"{self.type}:{_auth_identity(self.auth)}"


class TeamsDestinationConfig(DescribableConfig):
    _detail_is_public = True  # object identity only (#696) — safe for hosted docs
    type: Literal["teams"]
    webhook_url: str | None = None
    webhook_url_env: str | None = None
    # Jinja2 template for the message card. Supports plain text or Adaptive Card JSON.
    message_template: str = "{{ row }}"
    # If True, treat message_template as an Adaptive Card JSON payload
    adaptive_card: bool = False
    # Incoming-webhook messages have no documented replay key (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # (#897) Accepted but a no-op: Microsoft's own community threads describe
    # duplicate Incoming Webhook delivery as an open, unresolved issue with no
    # client-side lever to pull -- `drt validate` warns rather than silently
    # ignoring it.
    native_idempotency_key: str | None = None

    def _describe_detail(self) -> str:
        return "webhook"

    def rate_limit_key(self) -> str:
        """Per webhook (#769) — same shape and same ``describe()`` collision as
        Slack and Discord.
        """
        return f"{self.type}:{_webhook_identity(self.webhook_url, self.webhook_url_env)}"


class JiraDestinationConfig(BaseModel):
    type: Literal["jira"]
    base_url_env: str  # e.g. JIRA_BASE_URL -> https://myorg.atlassian.net
    email_env: str  # Jira account email env var
    token_env: str  # Jira API token env var
    project_key: str  # can include Jinja2 template syntax
    issue_type: str = "Task"  # can include Jinja2 template syntax
    summary_template: str
    description_template: str
    issue_id_field: str = "issue_id"  # row key that indicates update mode
    # POST /rest/api/3/issue has no documented replay key (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # (#897) Accepted but a no-op: Jira Cloud's create-issue endpoint has no
    # idempotency key (Atlassian's own developer community confirms this is a
    # known gap with no first-party fix) -- `drt validate` warns rather than
    # silently ignoring it.
    native_idempotency_key: str | None = None

    def describe(self) -> str:
        return f"jira ({self.project_key})"

    def describe_safe(self) -> str:
        return self.describe()  # detail is object identity only (#696)

    def rate_limit_key(self) -> str:
        """Per Jira site (#769) — one Atlassian site shares a quota across all
        its projects, so ``project_key`` is excluded (it may even be a Jinja2
        template, and a key must be resolvable without rendering). Both env-var
        names are already names rather than secrets. (``BaseModel``-direct config.)
        """
        return f"{self.type}:{self.base_url_env}:{self.token_env}"


class EmailSmtpDestinationConfig(DescribableConfig):
    type: Literal["email_smtp"] = "email_smtp"
    host: str
    port: int = 587
    sender: str
    recipients: list[str]
    subject_template: str
    body_template: str
    use_tls: bool = True
    username: str | None = None
    username_env: str | None = None
    password: str | None = None
    password_env: str | None = None
    # (#897) Accepted but a no-op: SMTP has no concept of a client-supplied
    # dedup key at the protocol level -- `drt validate` warns rather than
    # silently ignoring it.
    native_idempotency_key: str | None = None

    def _describe_detail(self) -> str:
        return f"{self.host}"

    def rate_limit_key(self) -> str:
        """Per SMTP server (#769). Relays throttle per host (and per port, since
        submission and SMTPS are separate services), not per sender.
        """
        return f"{self.type}:{self.host}:{self.port}"


class NotionDestinationConfig(DescribableConfig):
    type: Literal["notion"]
    database_id: str
    # Jinja2 template → JSON object of Notion page properties
    # Example: see https://developers.notion.com/reference/post-page for template format
    properties_template: str | None = None
    auth: BearerAuth = Field(default_factory=lambda: BearerAuth(type="bearer"))
    # Page creation has no documented replay key (ADR 0023).
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # (#897) Accepted but a no-op: Notion always creates a new page (no
    # upsert path in this destination or in Notion's API) -- `drt validate`
    # warns rather than silently ignoring it.
    native_idempotency_key: str | None = None

    def _describe_detail(self) -> str:
        return f"database {self.database_id}"

    def describe_safe(self) -> str:
        return f"{self.type} (database)"

    def rate_limit_key(self) -> str:
        """Per integration token (#769). Notion's documented ~3 req/s average is
        enforced per integration across every database it can reach, so
        ``database_id`` is excluded — two syncs writing two databases through one
        integration must share the bucket or they will together exceed the cap.
        """
        return f"{self.type}:{_auth_identity(self.auth)}"


class GoogleAdsDestinationConfig(BaseModel):
    type: Literal["google_ads"]
    customer_id: str  # Google Ads customer ID (without hyphens)
    conversion_action: str  # e.g. "customers/123/conversionActions/456"
    gclid_field: str = "gclid"  # row field containing the click ID
    conversion_time_field: str = "conversion_time"  # row field for timestamp
    conversion_value_field: str | None = None  # optional: row field for value
    currency_code: str = "USD"
    developer_token_env: str = "GOOGLE_ADS_DEVELOPER_TOKEN"
    auth: AuthConfig | None = None  # typically oauth2_client_credentials
    # Uploads without an orderId are blind creates; ambiguous replay is opt-in.
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # (#897) Rendered per record and sent as ClickConversion's `orderId`
    # field. A retry that reuses a previously-delivered order_id gets back
    # `ORDER_ID_ALREADY_IN_USE` (google_ads.py's `load()`), which is treated
    # as a successful, deduplicated delivery rather than a failure.
    native_idempotency_key: str | None = None
    # (#1157) Optional: the Google Cloud project that owns this config's
    # OAuth client credentials -- the real quota boundary under Google's
    # Cloud-project-based access model (#1154). No field on
    # OAuth2ClientCredentialsAuth can derive this automatically (a project
    # can own several OAuth clients), so it's an explicit opt-in the
    # operator provides; see rate_limit_key() for how it's used.
    cloud_project_id: str | None = None

    def describe(self) -> str:
        return f"google_ads ({self.customer_id})"

    def describe_safe(self) -> str:
        return "google_ads"

    def rate_limit_key(self) -> str:
        """``cloud_project_id`` when set (#1157); otherwise per developer
        token (#769). (``BaseModel``-direct config.)

        Google's Cloud-project-based access model (#1154) scopes API quota
        to the Cloud project that owns the caller's OAuth client
        credentials, not to the developer token or the individual OAuth
        client -- so when the operator has explicitly named that project via
        ``cloud_project_id``, it's used directly as the key, taking
        precedence over the token-based fallback below regardless of
        whether a developer token is also configured.

        No field on ``OAuth2ClientCredentialsAuth`` can derive the Cloud
        project automatically (a project can own several OAuth clients), so
        ``cloud_project_id`` is an explicit opt-in rather than something
        this method infers -- when it's unset, this falls back to:

        Per developer token. Google Ads meters API operations against the
        developer token, so accounts sharing one token share the budget;
        ``customer_id`` is the narrower scope and would over-split it.
        ``describe_safe()`` drops the id entirely (#696), another reason it
        cannot be the key.

        Deliberately **not** refined by OAuth client identity, even though
        ``developer_token_env`` alone over-shares one bucket across
        genuinely distinct tokenless Cloud projects that all leave this
        field at its shared default name. Two narrower keys were tried and
        rejected across three Codex review rounds on #1155:

        - Appending ``_auth_identity(self.auth)`` unconditionally splits two
          OAuth clients that share one real token's quota -- when a token
          *is* configured, Google enforces it per token regardless of which
          client authenticates, so those clients must share one bucket.
        - Overriding the key by OAuth-client identity only for the
          tokenless case (via ``GoogleAdsDestination.load()``'s
          ``resolve_rate_limiter(..., key_override=...)``) still under-shares:
          one Cloud project can own several OAuth clients, so per-client
          keys can still split one real, shared quota across independent
          limiters.

        Per this codebase's own over-sharing-is-safe / under-sharing-can-429
        policy (see ``DescribableConfig.rate_limit_key`` in
        ``drt/config/base.py``), a ``google_ads`` config without an explicit
        ``cloud_project_id`` falls back to sharing a bucket with every other
        config naming the same ``developer_token_env`` (tokenless or not)
        rather than guessing at a finer split -- **not** with every
        ``google_ads`` config unconditionally: two configs naming
        *different* env vars still get separate buckets even if they belong
        to the same real Cloud project, which is exactly the gap
        ``cloud_project_id`` exists to close (#1157, caught by Codex review
        pointing out this docstring's own earlier, overclaiming phrasing).
        """
        if self.cloud_project_id:
            return f"{self.type}:{self.cloud_project_id}"
        return f"{self.type}:{self.developer_token_env}"


class MetaConversionsDestinationConfig(BaseModel):
    type: Literal["meta_conversions"]
    pixel_id: str
    access_token: str | None = None
    access_token_env: str | None = "META_CONVERSIONS_ACCESS_TOKEN"
    api_version: str = "v25.0"
    action_source: str = "website"

    # Event fields. Exactly one name source, an event-time mapping, an event-id
    # mapping, and at least one customer-information mapping are required; the
    # remaining mappings are optional.
    event_name_field: str | None = None
    event_name: str | None = None
    event_time_field: str
    event_id_field: str | None = None
    event_source_url_field: str | None = None
    email_field: str | None = None
    phone_field: str | None = None
    client_ip_address_field: str | None = None
    client_user_agent_field: str | None = None
    fbc_field: str | None = None
    fbp_field: str | None = None
    value_field: str | None = None
    currency: str = "USD"
    retry: RetryConfig | None = None
    rate_limit: RateLimitConfig | None = None

    @model_validator(mode="after")
    def _check_event_name(self) -> MetaConversionsDestinationConfig:
        configured = int(bool(self.event_name and self.event_name.strip())) + int(
            bool(self.event_name_field and self.event_name_field.strip())
        )
        if configured != 1:
            raise ValueError("exactly one of event_name or event_name_field is required.")
        return self

    @model_validator(mode="after")
    def _check_event_id_field(self) -> MetaConversionsDestinationConfig:
        if self.event_id_field is None:
            raise ValueError(
                "event_id_field is required: Meta deduplicates events by event_name + event_id "
                "(documented between the browser Pixel and the server API)."
            )
        return self

    @field_validator("event_time_field", mode="before")
    @classmethod
    def _require_event_time_field(cls, value: Any) -> Any:
        # mode="before" so this also rejects an explicit null/empty/whitespace
        # value, not just an omitted key — a plausible YAML authoring mistake,
        # not just a missing one. Runs ahead of the plain `str` type check.
        if isinstance(value, str):
            value = value.strip()
        if not value:
            raise ValueError(
                "event_time_field is required — without it, every row is sent with the "
                "current sync time rather than its real transaction time, silently "
                "corrupting Meta's attribution/optimization data on any backfill, "
                "delayed batch, or replay."
            )
        return value

    @model_validator(mode="after")
    def _check_website_fields(self) -> MetaConversionsDestinationConfig:
        if self.action_source == "website" and not all(
            field is not None and field.strip()
            for field in (
                self.event_source_url_field,
                self.client_user_agent_field,
            )
        ):
            raise ValueError(
                "event_source_url_field and client_user_agent_field are required "
                "for action_source: 'website' because Meta requires both parameters "
                "for website events."
            )
        return self

    @model_validator(mode="after")
    def _check_user_data_field(self) -> MetaConversionsDestinationConfig:
        if not any(
            (
                self.email_field,
                self.phone_field,
                self.client_ip_address_field,
                self.client_user_agent_field,
                self.fbc_field,
                self.fbp_field,
            )
        ):
            raise ValueError(
                "at least one of email_field, phone_field, client_ip_address_field, "
                "client_user_agent_field, fbc_field, or fbp_field is required."
            )
        return self

    def describe(self) -> str:
        return f"meta_conversions ({self.pixel_id})"

    def describe_safe(self) -> str:
        return "meta_conversions"

    def rate_limit_key(self) -> str:
        """Per Meta Pixel.

        The events edge is scoped to ``pixel_id`` and all syncs publishing to
        one Pixel share its request budget. The access token is deliberately
        excluded so neither a literal secret nor a secret-provider URI reaches
        the process-wide limiter registry.
        """
        return f"{self.type}:{self.pixel_id}"


class StagedUploadPhaseConfig(BaseModel):
    url: str
    method: str = "POST"
    headers: dict[str, str] | None = None
    auth: AuthConfig | None = None
    body_template: str | None = None
    response_extract: dict[str, str] | None = None


class StagedUploadPollConfig(BaseModel):
    url: str
    method: str = "GET"
    headers: dict[str, str] | None = None
    auth: AuthConfig | None = None
    status_field: str = "status"
    success_values: list[str] = ["SUCCEEDED", "COMPLETED"]
    failure_values: list[str] = ["FAILED", "ERROR"]
    interval_seconds: int = 30
    timeout_seconds: int = 3600


class StagedUploadDestinationConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    type: Literal["staged_upload"]
    stage: StagedUploadPhaseConfig
    trigger: StagedUploadPhaseConfig
    poll: StagedUploadPollConfig | None = None
    format: Literal["csv", "json", "jsonl"] = "csv"
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit
    # Public YAML name is ``rate_limit_key``. The internal name avoids
    # colliding with the RateLimitKeyed Protocol method below.
    rate_limit_key_override: str | None = Field(
        default=None,
        alias="rate_limit_key",
        min_length=1,
    )

    @field_validator("rate_limit_key_override")
    @classmethod
    def strip_rate_limit_key_override(cls, value: str | None) -> str | None:
        """Normalize the operator-provided quota identity."""
        if value is None:
            return None
        stripped = value.strip()
        if not stripped:
            raise ValueError("rate_limit_key must not be blank")
        return stripped

    def describe(self) -> str:
        return "staged_upload"

    def describe_safe(self) -> str:
        return self.describe()  # detail is object identity only (#696)

    def rate_limit_key(self) -> str:
        """Explicit quota identity when set, otherwise per polling host
        when configured or per trigger host (#769, #1068, #1089).

        ``rate_limit_key`` is an opt-in YAML override for vendors whose real
        quota boundary cannot be inferred from a URL. It takes precedence
        over every host-derived fallback, including a runtime-rendered poll
        URL handled by :meth:`StagedUploadDestination.finalize`.

        A staged upload talks to several URLs, but the stage step is usually a
        one-shot presigned URL on a storage host, so it's excluded either way.
        When a ``poll`` phase is configured, it's the one that's actually hit
        repeatedly (a wait loop), so its host — not the trigger's — is the one
        whose real-world rate limit matters; ``poll.url`` is independently
        configurable and can differ from the trigger's host. In the common
        case where they share a host, this resolves to the exact same key as
        before, so no behavior change there.

        ``rate_limit_key()`` is a config-only, no-argument method (the shared
        contract every destination in the union implements, consulted by
        :func:`resolve_rate_limiter` before any HTTP phase runs) — it cannot
        see the ``response_extract`` context a templated URL renders against.
        ``poll.url`` is usually static, or templates only a path segment onto
        a static host (e.g. a job id), which parses correctly even
        unrendered. If it's instead templated as a *whole* URL supplied by
        the trigger response (e.g. ``poll.url: "{{ status_url }}"``), the
        unrendered string has no parseable host at all — falling back to the
        trigger host here avoids collapsing every such destination onto one
        shared, empty-host limiter bucket, at the cost of not knowing the
        real poll host ahead of time in that specific case.
        ``describe()`` is the bare constant ``"staged_upload"``.
        (``BaseModel``-direct config.)
        """
        if self.rate_limit_key_override is not None:
            return f"{self.type}:{self.rate_limit_key_override}"
        poll_host = urlparse(self.poll.url).netloc if self.poll is not None else ""
        host = poll_host or urlparse(self.trigger.url).netloc
        return f"{self.type}:{host}"


class SalesforceBulkDestinationConfig(BaseModel):
    type: Literal["salesforce_bulk"]
    instance_url: str | None = None
    instance_url_env: str | None = None
    object_name: str  # e.g. "Contact", "Account"
    operation: Literal["insert", "update", "upsert", "delete"] = "upsert"
    external_id_field: str = "Id"
    poll_timeout_seconds: int = 3600
    poll_interval_seconds: int = 30
    client_id_env: str
    client_secret_env: str
    username_env: str
    password_env: str
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit

    def describe(self) -> str:
        return f"salesforce_bulk ({self.object_name})"

    def describe_safe(self) -> str:
        return self.describe()  # detail is object identity only (#696)

    def rate_limit_key(self) -> str:
        """Per Salesforce org (#769). The daily API allocation is org-wide, so
        ``object_name`` — which ``describe()`` details — is excluded: loading
        Contacts and Accounts into one org draws on one budget. The instance is
        identified by its env-var name where given. (``BaseModel``-direct config.)
        """
        org = self.instance_url_env or (LITERAL_CREDENTIAL_KEY if self.instance_url else "unset")
        return f"{self.type}:{org}"

    @model_validator(mode="after")
    def _check_instance_url(self) -> SalesforceBulkDestinationConfig:
        if not self.instance_url and not self.instance_url_env:
            raise ValueError("Either instance_url or instance_url_env is required.")
        return self


class KafkaAuthConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["none", "sasl_plain", "sasl_scram", "ssl"]
    username_env: str | None = None
    password_env: str | None = None
    scram_mechanism: Literal["SCRAM-SHA-256", "SCRAM-SHA-512"] = "SCRAM-SHA-512"
    ca_env: str | None = None
    cert_env: str | None = None
    key_env: str | None = None

    @field_validator("username_env", "password_env", "ca_env", "cert_env", "key_env")
    @classmethod
    def _check_reference(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("Credential and certificate references must not be blank.")
        return value

    @model_validator(mode="after")
    def _check_auth_fields(self) -> KafkaAuthConfig:
        for name in ("username_env", "password_env"):
            value = getattr(self, name)
            if self.type in {"sasl_plain", "sasl_scram"}:
                if value is None:
                    raise ValueError(f"{name} is required for {self.type} authentication.")
            elif value is not None:
                raise ValueError(f"{name} is not supported with auth.type: {self.type}.")

        if (self.cert_env is None) != (self.key_env is None):
            raise ValueError("cert_env and key_env must be supplied together.")
        if self.type == "none":
            for name in ("ca_env", "cert_env", "key_env"):
                if getattr(self, name) is not None:
                    raise ValueError(f"{name} is not supported with auth.type: none.")
        return self


class KafkaDestinationConfig(DescribableConfig):
    type: Literal["kafka"]
    bootstrap_servers_env: str = Field(min_length=1)
    topic: str = Field(min_length=1)
    key_field: str | None = Field(default=None, min_length=1)
    value_format: Literal["json"] = "json"
    headers: dict[str, str] = Field(default_factory=dict)
    auth: KafkaAuthConfig
    # librdkafka uses signed 32-bit milliseconds; zero means no timeout.
    delivery_timeout_s: float = Field(default=30.0, ge=0.001, le=2_147_483.647, allow_inf_nan=False)
    enable_idempotence: bool = True
    retry: RetryConfig | None = None
    rate_limit: RateLimitConfig | None = None

    @field_validator("bootstrap_servers_env", "topic", "key_field")
    @classmethod
    def _check_name(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("Kafka field names and references must not be blank.")
        return value

    def describe(self) -> str:
        return self.describe_safe()
