"""Shared config primitives for drt (auth, pagination, retry, lookups, project).

Phase 1 of #721 lifted these out of the former monolithic ``models.py`` so the
destination and sync-option modules can share them without a circular import
(destinations need :class:`RetryConfig`; ``sync_options`` needs the destination
union). ``models.py`` re-exports everything here — import sites are unchanged.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Annotated, Any, ClassVar, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    GetJsonSchemaHandler,
    field_validator,
    model_validator,
)
from pydantic.json_schema import JsonSchemaValue

from drt.config.hooks import HookStatement

LITERAL_CREDENTIAL_KEY = "literal"
"""Rate-limit identity for a config that inlines its credential (#769).

Configs that name an env var (``token_env``) key on that name — it pins the
account without the secret ever reaching a dict key. When a config inlines the
literal instead, we deliberately do **not** derive a key from it, not even a
digest: a rate-limit key is not worth putting credential-derived material into
process memory for, and any fast digest of a credential-shaped value is
correctly flagged as weak password hashing (there is no "but it's only an
identifier" exception a scanner can see).

The cost is that two destinations of the same type both using inline literals
collapse into one bucket. That errs *toward* throttling — a shared bucket is
stricter than two, so the failure mode is a slower sync, never a 429. Naming
the env var is the documented way to get per-account buckets.
"""


def destination_type_of(value: Any) -> str | None:
    """The ``type`` a destination payload declares, or ``None``.

    Shared by :data:`~drt.config.sync_options.DestinationConfig`'s discriminator
    and :class:`GenericDestinationConfig`'s wrap validator, which must agree on
    what "the type" is or the union routes one way and validates another.

    ``Mapping``, not ``dict``: pydantic accepts any mapping as model input, and
    the string discriminator this replaced extracted the tag itself — narrowing
    to ``dict`` silently regressed MappingProxyType/UserDict callers (#997).
    """
    type_name = value.get("type") if isinstance(value, Mapping) else getattr(value, "type", None)
    return type_name if isinstance(type_name, str) else None


class DescribableConfig(BaseModel):
    """Mixin base for destination configs whose ``describe()`` is the canonical
    ``f"{type} (detail)"`` shape (#721). Trivial subclasses supply
    ``_describe_detail``; connectors with a non-standard label (a hardcoded name
    or no parens) override ``describe()`` and inherit :class:`BaseModel` directly.
    """

    # Docs-safe labelling (#696): ``describe()`` output ships verbatim in the
    # generated docs site (manifest.json + every page), so details that carry
    # network locations or personal identifiers (URLs, hosts, phone numbers,
    # email addresses) must not flow through by default. Subclasses whose
    # detail is pure *object identity* (a table, channel, sheet, bucket…) opt
    # in with ``_detail_is_public = True``; everything else — including any
    # future connector added without thinking about this — renders type-only.
    _detail_is_public: ClassVar[bool] = False

    def describe(self) -> str:
        return f"{self.type} ({self._describe_detail()})"  # type: ignore[attr-defined]

    def describe_safe(self) -> str:
        """Label safe for a hosted docs site (#696) — never a network location
        or personal identifier. Connectors with a partially-safe detail
        (e.g. twilio keeps the country code) override this instead."""
        if self._detail_is_public:
            return self.describe()
        return str(self.type)  # type: ignore[attr-defined]

    def _describe_detail(self) -> str:  # pragma: no cover - always overridden
        raise NotImplementedError

    def rate_limit_key(self) -> str:
        """Identity of the endpoint whose vendor quota this config consumes (#769).

        The rate-limiter registry buckets by this key, so two configs share one
        limiter exactly when they share one quota. Deliberately *not*
        ``describe()``: that label is tuned for humans reading a docs site and
        gets this wrong in both directions — ``SlackDestinationConfig`` describes
        every webhook as the literal ``"webhook"`` (unrelated workspaces would
        throttle each other), while ``HubSpotDestinationConfig`` includes
        ``object_type`` (one portal's contacts and deals would get a bucket each
        despite sharing a quota). ``describe_safe()`` is lossy on purpose (#696),
        which is the opposite of what a key needs.

        The default is the connector type: correct whenever a quota is
        effectively global to the connector, and safe as a fallback because it
        over-shares (one bucket) rather than under-shares — the failure mode is
        pacing, not a 429. Connectors whose quota is per account, per host or per
        workspace override this and prefix the type so two connectors can never
        collide. Prefer env-var *names* over resolved secrets; a config that
        inlines its credential keys on :data:`LITERAL_CREDENTIAL_KEY` rather
        than deriving anything from the secret.

        Never log or serialize the return value.
        """
        return str(self.type)  # type: ignore[attr-defined]


class BearerAuth(BaseModel):
    type: Literal["bearer"]
    token: str | None = None
    token_env: str | None = None


class ApiKeyAuth(BaseModel):
    type: Literal["api_key"]
    header: str = "X-API-Key"
    value: str | None = None
    value_env: str | None = None


class BasicAuth(BaseModel):
    type: Literal["basic"]
    username_env: str
    password_env: str


class OAuth2ClientCredentialsAuth(BaseModel):
    type: Literal["oauth2_client_credentials"]
    token_url: str
    client_id_env: str
    client_secret_env: str
    scope: str | None = None


AuthConfig = Annotated[
    BearerAuth | ApiKeyAuth | BasicAuth | OAuth2ClientCredentialsAuth,
    Field(discriminator="type"),
]


class OffsetPaginationConfig(BaseModel):
    type: Literal["offset"]
    limit: int = 100
    offset_param: str = "offset"
    limit_param: str = "limit"
    max_pages: int = 100

    @field_validator("offset_param", "limit_param")
    @classmethod
    def _valid_param_name(cls, value: str) -> str:
        return _validate_rest_param_name(value)

    @model_validator(mode="after")
    def _distinct_param_names(self) -> OffsetPaginationConfig:
        if self.offset_param == self.limit_param:
            raise ValueError("pagination.offset_param must differ from pagination.limit_param.")
        return self


class CursorPaginationConfig(BaseModel):
    type: Literal["cursor"]
    limit: int = 100
    cursor_param: str = "cursor"
    limit_param: str = "limit"
    cursor_field: str
    max_pages: int = 100

    @field_validator("cursor_param", "limit_param")
    @classmethod
    def _valid_param_name(cls, value: str) -> str:
        return _validate_rest_param_name(value)

    @model_validator(mode="after")
    def _distinct_param_names(self) -> CursorPaginationConfig:
        if self.cursor_param == self.limit_param:
            raise ValueError("pagination.cursor_param must differ from pagination.limit_param.")
        return self


class LinkHeaderPaginationConfig(BaseModel):
    type: Literal["link_header"]
    max_pages: int = 100


PaginationConfig = Annotated[
    OffsetPaginationConfig | CursorPaginationConfig | LinkHeaderPaginationConfig,
    Field(discriminator="type"),
]


class RestIncrementalConfig(BaseModel):
    """Incremental extraction for the REST API source (#767).

    ``start_param`` names the request query parameter that receives the last
    watermark value (e.g. ``updated_since``). Optional ``end_param`` receives
    the exclusive upper bound for ``sync.backfill`` window extraction. Cursor
    *tracking* stays engine-side: ``sync.cursor_field`` names the record field
    whose progress is persisted — this config only tells the source where to
    put range values on the request.
    """

    start_param: str
    end_param: str | None = None

    @field_validator("start_param", "end_param")
    @classmethod
    def _valid_param_name(cls, value: str | None) -> str | None:
        return _validate_rest_param_name(value) if value is not None else None

    @model_validator(mode="after")
    def _distinct_window_params(self) -> RestIncrementalConfig:
        if self.end_param is not None and self.end_param == self.start_param:
            raise ValueError("incremental.end_param must differ from incremental.start_param.")
        return self


def _validate_rest_param_name(value: str) -> str:
    if not value or not value.strip() or value != value.strip():
        raise ValueError(
            "REST request parameter names must be non-empty and contain no surrounding whitespace."
        )
    return value


def validate_rest_window_params(
    incremental: RestIncrementalConfig,
    pagination: OffsetPaginationConfig | CursorPaginationConfig | LinkHeaderPaginationConfig | None,
) -> None:
    """Reject window and pagination query-parameter collisions."""
    if incremental.end_param is not None and isinstance(pagination, LinkHeaderPaginationConfig):
        raise ValueError(
            "sync.backfill does not support REST link_header pagination because followed "
            "links may omit the required start_param/end_param bounds; use offset or cursor "
            "pagination."
        )
    pagination_names: set[str] = set()
    if isinstance(pagination, OffsetPaginationConfig):
        pagination_names = {pagination.offset_param, pagination.limit_param}
    elif isinstance(pagination, CursorPaginationConfig):
        pagination_names = {pagination.cursor_param, pagination.limit_param}
    window_names = {incremental.start_param}
    if incremental.end_param is not None:
        window_names.add(incremental.end_param)
    collisions = sorted(window_names & pagination_names)
    if collisions:
        joined = ", ".join(repr(name) for name in collisions)
        raise ValueError(
            "REST incremental start_param/end_param must not collide with pagination "
            f"parameter names; collision: {joined}."
        )


class SourceConfig(BaseModel):
    type: Literal["bigquery", "snowflake", "postgres", "duckdb", "clickhouse"]
    project: str | None = None
    dataset: str | None = None
    credentials: str | None = None


class HistoryConfig(BaseModel):
    """Sync execution history retention (#276).

    Local history keeps every entry inside ``retention_days``. Remote object
    stores additionally retain only the newest ``max_entries`` per sync, which
    bounds the object downloaded and rewritten by each conditional update.
    """

    enabled: bool = True
    retention_days: int = 30
    max_entries: int = Field(default=500, ge=1)


class AuditTrailConfig(BaseModel):
    """Compliance delivery log — "which record went where, and when" (#1100).

    Project-wide, not per-sync: a compliance policy shouldn't be something
    an individual sync author can quietly opt out of once the project has
    turned it on — the opposite scoping from #1099's `sync.idempotency_key`,
    which is a per-sync technical knob. Every sync in the project that
    successfully delivers a record gets an audit row for it while enabled.

    ``fields`` names columns to log **after** ``sync.mask`` (#427) has
    already run, on whichever destination-facing (post-rename) names that
    sync produces — the same pipeline position ``sync.mask``'s own keys
    reference. This is deliberate, not incidental: logging the pre-mask
    value would recreate the exact PII liability ``sync.mask`` exists to
    prevent, in a second table nobody thought to protect the same way, and
    would contradict this feature's own purpose (the destination never
    received that value, so it isn't part of "what went where"). Note the
    inverse is equally true and equally deliberate: a sync with no
    ``sync.mask`` configured at all logs whatever raw values ``fields``
    names, for the full ``retain_days`` window — enabling this on a field
    the operator hasn't separately decided to mask is a real PII-retention
    choice, not a free compliance win.

    Different syncs have different schemas, so a configured field absent
    from a given sync's records is simply omitted from that record's logged
    JSON rather than raising — this table is necessarily one shared shape
    across every sync in the project.

    ``retain_days`` is required (not optional-defaulting-to-forever) the
    moment ``enabled`` is true — the gap this issue exists to close in
    Hightouch's `Changelog` precedent, which leaves retention entirely to
    the customer. Purge runs once per non-dry-run sync, the same call site
    #1099's ``IdempotencyLedger.prune`` already uses (mirrors
    ``HistoryStore.prune``) — no separate CLI surface.
    """

    enabled: bool = False
    retain_days: int | None = Field(default=None, gt=0)
    fields: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_enabled_requirements(self) -> AuditTrailConfig:
        if self.enabled:
            if self.retain_days is None:
                raise ValueError(
                    "state.audit_trail.retain_days is required when "
                    "state.audit_trail.enabled is true — no unbounded-retention default."
                )
            if not self.fields:
                raise ValueError(
                    "state.audit_trail.fields must be non-empty when "
                    "state.audit_trail.enabled is true."
                )
        return self


class StateConfig(BaseModel):
    """State-backend selection and backend-specific settings (#756, #920).

    This mirrors :class:`~drt.config.sync_options.WatermarkConfig`'s shape:
    one discriminating backend field plus optional fields validated against
    that choice. GCS and S3 use ``bucket`` plus an optional object-key
    ``prefix``. S3's authentication and endpoint fields deliberately match
    :class:`~drt.config.destinations_storage.S3DestinationConfig`, so state
    storage follows the same boto3 credential chain and override vocabulary.

    ``warehouse`` (#920, ADR 0005 step 4, Postgres-first — see
    ``drt/state/warehouse.py``) is a different shape from the two
    object-storage backends: it has no bucket of its own, it reuses an
    existing connection profile from ``profiles.yml`` instead, named by
    ``connection_profile``. Not called ``profile`` — :class:`ProjectConfig`
    already has a top-level ``profile`` field meaning "the project's default
    connection profile", a different concept this deliberately avoids
    colliding with. The managed-schema name for that connection stays on
    the profile itself (``PostgresProfile.managed_schema``, #960) rather
    than a second, independent ``state.schema`` knob that could disagree
    with it.

    ``backend`` and ``connection_profile`` widen/land together in the same
    PR that carries the warehouse backend implementation — not before it —
    matching how ``"gcs"`` was added to this ``Literal`` in the same PR as
    the GCS backend itself (``d58a9c4``), not in the config-only PR that
    preceded it. A schema-valid config that names an unimplemented backend
    would otherwise crash ``run``/``status``/``retry``/``serve``/MCP state
    operations at runtime — caught in Codex review on an earlier draft of
    this change that split config and implementation across two PRs.

    Local state continues to reject every remote-only field, and each
    backend rejects every other backend's fields.
    """

    backend: Literal["local", "gcs", "s3", "warehouse"] = "local"
    bucket: str | None = None
    prefix: str | None = None
    region: str | None = None
    aws_profile: str | None = None
    aws_access_key_id_env: str | None = None
    aws_secret_access_key_env: str | None = None
    aws_session_token_env: str | None = None
    endpoint_url: str | None = None
    #: Name of a profile in profiles.yml to reuse as the warehouse
    #: connection (#920). Required, and only meaningful, when backend is
    #: "warehouse".
    connection_profile: str | None = None
    #: Opt-in warehouse-backed idempotency ledger (#1099, ADR 0005 step 5).
    #: Only meaningful when backend is "warehouse" — a per-record dedup
    #: ledger needs the same atomic-upsert guarantee the warehouse backend
    #: itself relies on (see ``drt/state/warehouse.py``'s module docstring);
    #: local/gcs/s3 have no equivalent primitive at per-row scale. A sync
    #: only actually gets ledger protection once it also resolves a key via
    #: ``sync.idempotency_key`` (or its ``upsert_key`` default) — this flag
    #: alone just makes the ledger available, matching how ``backend:
    #: warehouse`` alone doesn't require every sync to use it.
    idempotency: bool = False
    #: Compliance delivery log (#1100), opt-in on top of the warehouse
    #: backend like ``idempotency`` above — see :class:`AuditTrailConfig`.
    audit_trail: AuditTrailConfig = Field(default_factory=AuditTrailConfig)

    @model_validator(mode="after")
    def _check_backend_fields(self) -> StateConfig:
        s3_only_fields = (
            "region",
            "aws_profile",
            "aws_access_key_id_env",
            "aws_secret_access_key_env",
            "aws_session_token_env",
            "endpoint_url",
        )
        configured_s3_fields = [
            field for field in s3_only_fields if getattr(self, field) is not None
        ]
        object_store_fields_configured = (
            self.bucket is not None or self.prefix is not None or configured_s3_fields
        )
        if self.backend == "local" and object_store_fields_configured:
            raise ValueError("Remote state fields are not valid when backend is 'local'.")
        if self.backend == "gcs" and not self.bucket:
            raise ValueError("state.bucket is required when backend is 'gcs'.")
        if self.backend == "gcs" and configured_s3_fields:
            names = ", ".join(f"state.{field}" for field in configured_s3_fields)
            raise ValueError(f"{names} are only valid when backend is 's3'.")
        if self.backend == "s3" and not self.bucket:
            raise ValueError("state.bucket is required when backend is 's3'.")
        if self.backend == "warehouse":
            if not self.connection_profile:
                raise ValueError(
                    "state.connection_profile is required when backend is 'warehouse'."
                )
            if object_store_fields_configured:
                raise ValueError(
                    "Object-storage state fields (bucket, prefix, region, "
                    "aws_*, endpoint_url) are not valid when backend is "
                    "'warehouse' — it reuses state.connection_profile's "
                    "connection instead."
                )
        elif self.connection_profile is not None:
            raise ValueError("state.connection_profile is only valid when backend is 'warehouse'.")
        if self.idempotency and self.backend != "warehouse":
            raise ValueError("state.idempotency is only valid when backend is 'warehouse'.")
        if self.audit_trail.enabled and self.backend != "warehouse":
            raise ValueError("state.audit_trail is only valid when backend is 'warehouse'.")
        return self


class QueryTaggingConfig(BaseModel):
    """Cost-attribution tagging on extract/destination queries (#768).

    On by default (dbt's ``query_comment`` precedent): a query with no tag at
    all is the thing that made per-sync warehouse cost attribution impossible
    in the first place (see #710/#738's smoke-account digest, which had to
    fall back to account-level spend). ``extra`` is merged into every tag
    payload alongside drt's own ``app``/``sync``/``run_id`` — e.g.
    ``{"team": "growth"}`` to carry a cost-center through to
    ``INFORMATION_SCHEMA.JOBS`` / ``QUERY_HISTORY`` queries.
    """

    enabled: bool = True
    extra: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _valid_extra_keys(self) -> QueryTaggingConfig:
        """Keep emitted tag keys inside the SQL comment's name grammar.

        Disabled tagging emits nothing, so existing configurations stay valid.
        """
        if self.enabled and any(
            re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", key) is None for key in self.extra
        ):
            raise ValueError("query_tagging.extra keys must match [A-Za-z0-9_.-]{1,64}.")
        return self


class ProjectConfig(BaseModel):
    name: str
    version: str = "0.1"
    profile: str = "default"
    source: SourceConfig | None = None  # optional; profile is authoritative
    history: HistoryConfig = Field(default_factory=HistoryConfig)
    state: StateConfig = Field(default_factory=StateConfig)
    # Project vars (#783): reviewed, in-repo defaults for anything
    # project-shaped, referenced as {{ var('name') }} in model SQL and YAML
    # string fields. Overridden by DRT_VAR_* env and `--vars` at run time —
    # see drt.config.vars for the precedence chain.
    vars: dict[str, Any] = Field(default_factory=dict)
    query_tagging: QueryTaggingConfig = Field(default_factory=QueryTaggingConfig)
    on_run_start: list[HookStatement] | None = Field(default=None, min_length=1)
    on_run_end: list[HookStatement] | None = Field(default=None, min_length=1)

    @model_validator(mode="before")
    @classmethod
    def _reject_unknown_hook_keys(cls, value: Any) -> Any:
        """Catch likely project-hook typos without making the whole model strict."""
        if isinstance(value, Mapping):
            allowed = {"on_run_start", "on_run_end"}
            hook_like = {
                key
                for key in value
                if isinstance(key, str)
                and (
                    (key.startswith("on_run_") and key not in allowed)
                    or key in {"on_runs_start", "on_runs_end", "on_start", "on_end"}
                )
            }
            if hook_like:
                key = sorted(hook_like)[0]
                raise ValueError(
                    f"Unknown project hook key {key!r}; expected 'on_run_start' or 'on_run_end'."
                )
        return value


class LookupConfig(BaseModel):
    """Resolve a column value by querying the destination DB.

    Used to resolve foreign key values when syncing related tables.
    The destination DB is queried once per lookup to build an in-memory
    mapping, then each source row is enriched with the resolved value.

    Example YAML::

        lookups:
          interviewer_profile_id:
            table: interviewer_profiles
            match: { user_id: user_id }
            select: id
            on_miss: skip
    """

    table: str  # destination DB table to query
    match: dict[str, str]  # { destination_column: source_column }
    select: str | None = None  # column to fetch; omitted when check_only=True
    on_miss: Literal["skip", "fail", "null"] = "skip"
    drop_match_columns: bool = True  # remove match source columns from INSERT
    check_only: bool = False  # filter-only mode: existence check, no value resolution

    @model_validator(mode="after")
    def _check_match_not_empty(self) -> LookupConfig:
        if not self.match:
            raise ValueError("lookups.match must contain at least one mapping.")
        return self

    @model_validator(mode="after")
    def _check_select_consistency(self) -> LookupConfig:
        if self.check_only and self.select is not None:
            raise ValueError(
                "lookups.select must be omitted when check_only=True "
                "(check_only is filter-only — no value is resolved)."
            )
        if not self.check_only and self.select is None:
            raise ValueError(
                "lookups.select is required (or set check_only=true for existence-only filtering)."
            )
        return self

    @model_validator(mode="after")
    def _check_on_miss_consistency(self) -> LookupConfig:
        if self.check_only and self.on_miss == "null":
            raise ValueError(
                "lookups.on_miss='null' is invalid with check_only=True "
                "(no target column to set NULL on; use 'skip' or 'fail')."
            )
        return self


class SslConfig(BaseModel):
    """SSL/TLS connection options for DB destinations."""

    enabled: bool = False
    ca_env: str | None = None  # env var for CA cert path
    cert_env: str | None = None  # env var for client cert path
    key_env: str | None = None


class RetryConfig(BaseModel):
    max_attempts: int = 3
    initial_backoff: float = 1.0
    backoff_multiplier: float = 2.0
    max_backoff: float = 60.0
    retryable_status_codes: tuple[int, ...] = (429, 500, 502, 503, 504)


class RateLimitConfig(BaseModel):
    """Request pacing for a destination or a whole sync (#769).

    Lives here beside :class:`RetryConfig` rather than in ``sync_options``
    because the destination configs now carry a ``rate_limit`` override and
    ``sync_options`` imports *them* — defining it there would close an import
    cycle. ``sync_options`` re-exports it, so ``drt.config.models`` and every
    existing import path are unchanged.
    """

    # float rather than int (#769): RateLimiter.requests_per_second was already
    # annotated float and sub-1/s rates (2.5 → one request per 0.4 s) were
    # already exercised, so this widening is a compatibility fix, not a feature.
    requests_per_second: float = 10
    # Opt-in burst capacity (#769). None keeps the historical minimum-interval
    # behaviour exactly; a value lets an idle period accumulate up to N
    # requests' worth of credit that can be spent back-to-back.
    burst: int | None = Field(default=None, ge=1)


# A note on the docstring below: pydantic publishes a model's docstring as the
# `description` of its JSON Schema definition, and those schemas are bundled
# into the VS Code extension, where it becomes hover text over a user's YAML.
# None of the 34 built-in destination configs carries one. So the rationale for
# this class lives out here in comments, and the docstring stays a short line
# aimed at whoever is hovering over `type:` in an editor.
#
# ADR 0009 recorded why a plugin could register a connector and still never be
# nameable in a sync YAML: `DestinationConfig` was a closed union, so an
# unrecognized `type` failed validation *before*
# `drt.connectors.registry.get_destination` was ever consulted. This is the
# catch-all member that ends that — reached only for a `type` the connector
# registry already knows, never for one of the built-ins, which keeps their
# strict per-field validation and their error messages untouched.
#
# The registry stores each connector's `config_class`, and the wrap validator
# below hands validation to it, so a plugin that ships a pydantic config gets its
# own model: its field types are enforced, its defaults apply, and its `describe`
# / `rate_limit_key` overrides run. This model is the fallback for a plugin that
# registered something else (a dataclass, or nothing usable), where drt-core has
# no schema to check against and `extra="allow"` carries the fields verbatim.
#
# Names drt-core itself reads off a destination config are refused on that
# fallback path rather than absorbed — see `_reject_reserved_extras`.
def _registered_plugin_destination_type_schema() -> JsonSchemaValue:
    """Schema for destination types supplied by live connector plugins.

    Shared by :class:`GenericDestinationConfig`'s pydantic hook and drt's
    top-level schema generator. The latter reapplies it after generation
    because pydantic 2.5--2.10 can silently discard the hook when it is
    composed with this model's wrap validator (#1081).
    """
    from drt.config.sync_options import _BUILTIN_DESTINATION_TAGS
    from drt.connectors.registry import registered_destination_types

    plugin_types = sorted(set(registered_destination_types()) - _BUILTIN_DESTINATION_TAGS)
    return {
        "description": (
            "Connector type registered by a third-party package. Built-in "
            "types are validated against their own schema instead."
        ),
        "enum": plugin_types,
        "type": "string",
    }


class GenericDestinationConfig(DescribableConfig):
    """A destination type provided by a third-party connector package."""

    model_config = ConfigDict(extra="allow")

    # `str`, not a Literal — that is the entire point. Every other member of the
    # union pins `type` to one value; this one accepts whatever the registry
    # recognizes, which is what lets a plugin type survive parsing.
    type: str

    # Mirrored from the built-in configs so the shared machinery keeps working
    # for a plugin destination: `resolve_retry(config.retry, sync_options)` is
    # called by connectors generically, and the rate-limiter registry reads
    # `rate_limit`. Without these two a plugin would silently lose both.
    retry: RetryConfig | None = None
    rate_limit: RateLimitConfig | None = None

    # Read off `sync.destination` by name, without isinstance, in code that
    # assumes the built-ins' validated shapes: `lookups` in engine/sync.py and
    # docs/builder.py, `table` in cli/commands/clean.py, `upsert_key` in
    # engine/diff.py. Under `extra="allow"` a plugin field with one of these
    # names arrives as raw YAML and reaches that code unvalidated — an
    # AttributeError mid-run, after extraction has started. Refuse at parse
    # time instead, naming the collision.
    _RESERVED_EXTRAS: ClassVar[frozenset[str]] = frozenset(
        {"lookups", "table", "upsert_key", "model", "mode"}
    )

    @model_validator(mode="wrap")
    @classmethod
    def _use_registered_config_class(cls, value: Any, handler: Any) -> Any:
        """Validate against the plugin's own config class when it has one.

        Without this the plugin's registered ``config_class`` is never
        instantiated: every plugin destination became a
        ``GenericDestinationConfig``, so the ``assert isinstance(config,
        MyConfig)`` that ``docs/guides/building-a-destination.md`` tells authors
        to write failed, and every default declared on their model was lost.

        Falls through to this model whenever the registry has no usable pydantic
        class for the type, which is also what keeps parsing possible before
        registration has happened at all.
        """
        type_name = destination_type_of(value)
        if type_name is not None:
            # Lazy: drt.connectors.registry imports the destination
            # implementations, which import this module back.
            from drt.connectors.registry import destination_config_class

            config_class = destination_config_class(type_name)
            # Must be a *subclass of this model*, not merely a BaseModel.
            # `SyncConfig.destination` is a closed discriminated union, so an
            # arbitrary model parsed here would leave the field holding a value
            # outside its own declared type: `SyncConfig.model_dump()` then falls
            # back to a warning-driven best-effort path (`drt validate --output
            # json`, `drt docs generate`, the MCP tools all hit it), and any
            # `retry` / `rate_limit` the operator set is dropped on the floor
            # rather than reaching `resolve_retry()`. Subclassing keeps the
            # instance inside the union, inherits both fields, and — with
            # `SerializeAsAny` on the union member — serializes the plugin's own
            # fields too. A plugin registering anything else falls through to
            # this model, which carries its fields as extras.
            if (
                isinstance(config_class, type)
                and issubclass(config_class, cls)
                and config_class is not cls
            ):
                return config_class.model_validate(value)

        # Fallback path only. The reserved-name check lives here rather than in
        # an `after` validator because the branch above returns a *different*
        # model, which an `after` validator declared on this class would still
        # run against.
        instance = handler(value)
        clashes = sorted(cls._RESERVED_EXTRAS & set(instance.model_extra or {}))
        if clashes:
            raise ValueError(
                f"destination type '{instance.type}' sets {', '.join(clashes)}, which drt-core "
                "reads off a destination config itself. Register a pydantic config_class "
                "declaring these fields so they are validated, or rename them."
            )
        return instance

    def describe(self) -> str:
        # Type-only, overriding DescribableConfig's `f"{type} (detail)"`: there
        # is no `_describe_detail` to call, and inventing one out of arbitrary
        # extra fields is exactly the #696 leak (hosts, URLs, phone numbers)
        # that `describe_safe` exists to prevent. `describe()` output ships
        # verbatim into the generated docs site.
        return self.type

    def describe_safe(self) -> str:
        return self.type

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: Any, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        """Pin ``type`` to the plugin types actually registered (#997).

        Two problems, one fix. ``SyncConfig``'s generated schema renders the
        destination union as ``oneOf``, which requires a payload to match
        *exactly* one member — and this model accepts ``type: str`` plus
        arbitrary extras, so left open a plain ``type: slack`` matches both
        ``SlackDestinationConfig`` and this one, and every valid built-in sync
        fails ``drt validate``. Widening it the other way (any string that is
        not a built-in) fixes that but makes the schema accept ``type:
        invalid_type``, losing the typo detection the closed union gave us.

        Enumerating the registry avoids both: the enum holds exactly the types
        registered but not built in, so a built-in never matches this member and
        an unregistered typo matches nothing at all. With no plugins installed
        the enum is empty and matches nothing, which is the pre-#997 behaviour
        exactly. This mirrors ``_destination_tag``'s three-way decision, so the
        schema and the parser cannot disagree.

        The schema therefore reflects the plugins installed when it is
        generated. That is a property of ``drt schema`` output, not a bug: a
        static file cannot describe types that arrive by ``pip install``.
        Imported lazily — the tag set is derived from the union, which imports
        this module.
        """
        schema = handler(core_schema)
        schema.setdefault("properties", {})["type"] = _registered_plugin_destination_type_schema()
        return schema
