"""Sync options, tests, alerts, and the sync config root (#721 split from models.py).

Also home to the :data:`DestinationConfig` discriminated union, assembled from
the three ``destinations_*`` modules and consumed by :class:`SyncConfig`.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from difflib import get_close_matches
from typing import Annotated, Any, Literal, get_args

from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    GetJsonSchemaHandler,
    PrivateAttr,
    SerializeAsAny,
    Tag,
    field_validator,
    model_validator,
)
from pydantic.json_schema import JsonSchemaValue

from drt.config.ai import AiConfig

# RateLimitConfig is defined in base.py (beside RetryConfig) because the
# destination configs imported below now carry a rate_limit override; it is
# re-exported here so drt.config.models and existing imports are unchanged.
# GenericDestinationConfig joins them for the same reason — it subclasses
# DescribableConfig and carries retry/rate_limit, so it belongs beside them
# rather than here, and is re-exported through drt.config.models (#997).
from drt.config.base import (
    GenericDestinationConfig,
    RateLimitConfig,
    RetryConfig,
    destination_type_of,
)
from drt.config.destinations_saas import (
    AirtableDestinationConfig,
    AmplitudeDestinationConfig,
    DiscordDestinationConfig,
    EmailSmtpDestinationConfig,
    GitHubActionsDestinationConfig,
    GoogleAdsDestinationConfig,
    GoogleSheetsDestinationConfig,
    HubSpotDestinationConfig,
    IntercomDestinationConfig,
    JiraDestinationConfig,
    KafkaDestinationConfig,
    KlaviyoDestinationConfig,
    LinearDestinationConfig,
    MetaConversionsDestinationConfig,
    MixpanelDestinationConfig,
    NotionDestinationConfig,
    PipedriveDestinationConfig,
    RedisDestinationConfig,
    RestApiDestinationConfig,
    SalesforceBulkDestinationConfig,
    SendGridDestinationConfig,
    SlackDestinationConfig,
    SQSDestinationConfig,
    StagedUploadDestinationConfig,
    TeamsDestinationConfig,
    TwilioDestinationConfig,
    ZendeskDestinationConfig,
)
from drt.config.destinations_sql import (
    BigQueryDestinationConfig,
    ClickHouseDestinationConfig,
    DatabricksDestinationConfig,
    DuckDBDestinationConfig,
    ElasticsearchDestinationConfig,
    MySQLDestinationConfig,
    PostgresDestinationConfig,
    RedshiftDestinationConfig,
    SnowflakeDestinationConfig,
    SQLServerDestinationConfig,
)
from drt.config.destinations_storage import (
    AzureBlobDestinationConfig,
    FileDestinationConfig,
    GCSDestinationConfig,
    ParquetDestinationConfig,
    S3DestinationConfig,
)
from drt.config.duration import DURATION_JSON_PATTERN, parse_duration
from drt.config.hooks import SyncHooksConfig

_DURATION_JSON_PATTERN = DURATION_JSON_PATTERN

# Anthropic batch results can be replayed after a process crash or an expired
# delivery lease. Keep this an explicit allowlist: only destinations whose
# normal write statement converges on the configured key may receive replayed
# rows. PostgreSQL and DuckDB use keyed ON CONFLICT (DuckDB also requires the
# exact target constraint); Snowflake, BigQuery and Databricks use keyed MERGE;
# SQL Server uses key-matching UPDATE/INSERT and requires the exact constraint.
# MySQL is intentionally excluded: ON DUPLICATE KEY UPDATE uses whichever
# unique key happens to fire, not the configured upsert_key.
_AI_BATCH_REPLAY_SAFE_DESTINATIONS = frozenset(
    {"postgres", "duckdb", "snowflake", "bigquery", "databricks", "sqlserver"}
)
_AI_BATCH_REPLAY_SAFE_MERGE_DESTINATIONS = frozenset(
    {"duckdb", "snowflake", "bigquery", "databricks", "sqlserver"}
)


def _find_backfill_like_unknown_key(value: Any, known_fields: Iterable[str]) -> str | None:
    """Return a likely misspelling of backfill without making models strict."""
    if not isinstance(value, dict):
        return None
    known = set(known_fields)
    for key in value:
        if not isinstance(key, str) or key in known:
            continue
        normalized = key.casefold().rstrip("s_")
        if get_close_matches(normalized, ("backfill",), n=1, cutoff=0.75):
            return key
    return None


class BackfillConfig(BaseModel):
    """Fixed-width cursor windows for an incremental backfill (ADR 0021).

    Mode, incremental strategy, and watermark.default_value eligibility are
    enforced at validation time by ``drt validate``.
    """

    model_config = ConfigDict(extra="forbid")

    window: str | Annotated[int, Field(strict=True, gt=0)]
    start: str | Annotated[int, Field(strict=True)]
    end: str | Annotated[int, Field(strict=True)] | None = None

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: Any, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        """Describe the two valid arithmetic families instead of loose unions."""
        from drt.engine.backfill import MAX_INT64, MIN_INT64

        schema = handler(core_schema)
        for key in ("additionalProperties", "properties", "required", "type"):
            schema.pop(key, None)
        schema["oneOf"] = [
            {
                "title": "Timestamp backfill",
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "window": {
                        "type": "string",
                        "pattern": _DURATION_JSON_PATTERN,
                        "description": "Positive compact or long duration.",
                    },
                    "start": {"type": "string", "format": "date-time"},
                    "end": {
                        "anyOf": [
                            {"type": "string", "format": "date-time"},
                            {"type": "null"},
                        ],
                        "default": None,
                    },
                },
                "required": ["window", "start"],
            },
            {
                "title": "Integer backfill",
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "window": {"type": "integer", "exclusiveMinimum": 0},
                    "start": {
                        "type": "integer",
                        "minimum": MIN_INT64,
                        "maximum": MAX_INT64,
                    },
                    "end": {
                        "anyOf": [
                            {
                                "type": "integer",
                                "minimum": MIN_INT64,
                                "maximum": MAX_INT64,
                            },
                            {"type": "null"},
                        ],
                        "default": None,
                    },
                },
                "required": ["window", "start"],
            },
        ]
        return schema

    @model_validator(mode="before")
    @classmethod
    def _reject_non_integral_scalars(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        for field_name in ("window", "start", "end"):
            field_value = value.get(field_name)
            if field_value is None and field_name == "end":
                continue
            if isinstance(field_value, bool) or isinstance(field_value, float):
                raise ValueError(
                    f"sync.backfill.{field_name} must not be a boolean or float; "
                    "use an ISO-8601 timestamp string or exact integer as appropriate."
                )
            if field_name == "window" and isinstance(field_value, int) and field_value <= 0:
                raise ValueError(
                    "sync.backfill.window must be a positive duration or positive integer."
                )
        return value

    @model_validator(mode="after")
    def _check_range_types_and_values(self) -> BackfillConfig:
        from drt.engine.backfill import canonicalize_bound

        if isinstance(self.window, bool):
            raise ValueError(
                "sync.backfill.window must be a positive duration or positive integer, not bool."
            )

        if isinstance(self.window, int):
            if self.window <= 0:
                raise ValueError("sync.backfill.window must be a positive integer.")
            if isinstance(self.start, bool) or not isinstance(self.start, int):
                raise ValueError(
                    "sync.backfill.start must be an integer when sync.backfill.window is integer."
                )
            if self.end is not None and (
                isinstance(self.end, bool) or not isinstance(self.end, int)
            ):
                raise ValueError(
                    "sync.backfill.end must be an integer when sync.backfill.window is integer."
                )
            canonicalize_bound(self.start, field_name="sync.backfill.start")
            if self.end is not None:
                canonicalize_bound(self.end, field_name="sync.backfill.end")
            if self.end is not None and self.start >= self.end:
                raise ValueError(
                    "sync.backfill.start must be less than sync.backfill.end (exclusive)."
                )
        else:
            parse_duration(self.window, field_name="sync.backfill.window")
            if not isinstance(self.start, str):
                raise ValueError(
                    "sync.backfill.start must be an ISO-8601 timestamp when "
                    "sync.backfill.window is a duration."
                )
            if self.end is not None and not isinstance(self.end, str):
                raise ValueError(
                    "sync.backfill.end must be an ISO-8601 timestamp when "
                    "sync.backfill.window is a duration."
                )
            canonical_start = canonicalize_bound(self.start, field_name="sync.backfill.start")
            canonical_end = (
                canonicalize_bound(self.end, field_name="sync.backfill.end")
                if self.end is not None
                else None
            )
            if canonical_end is not None and canonical_start >= canonical_end:
                raise ValueError(
                    "sync.backfill.start must be less than sync.backfill.end (exclusive)."
                )
        return self


class WatermarkConfig(BaseModel):
    """Configuration for remote watermark storage."""

    storage: Literal["local", "gcs", "bigquery"] = "local"
    # GCS
    bucket: str | None = None
    key: str | None = None
    # BigQuery
    project: str | None = None
    dataset: str | None = None
    # Fallback value used when no watermark exists yet (first run)
    default_value: str | None = None
    # Overlap window (#759): widen the incremental *read* window by this much
    # behind the stored watermark so late-arriving rows are re-synced.
    # Timestamp cursors take a duration string ("1 hour" — grammar shared with
    # freshness.max_age); numeric cursors take a positive int (cursor units).
    # Applies only to storage-sourced watermarks — never to --cursor-value
    # overrides or default_value first runs — and the persisted watermark is
    # never lagged, so the window cannot regress. Rows inside the lag window
    # are re-sent every run: the destination must tolerate duplicates
    # (e.g. via upsert_key).
    lag: str | int | None = None

    @model_validator(mode="after")
    def _check_lag(self) -> WatermarkConfig:
        if isinstance(self.lag, bool):
            raise ValueError("watermark.lag must be a duration string or a positive integer.")
        if self.lag is None:
            return self
        if isinstance(self.lag, int):
            if self.lag <= 0:
                raise ValueError(
                    "watermark.lag must be a positive integer (units of the numeric cursor)."
                )
        else:
            parse_duration(self.lag, field_name="watermark.lag")
        return self

    @model_validator(mode="after")
    def _check_backend_fields(self) -> WatermarkConfig:
        if self.storage == "gcs" and not self.bucket:
            raise ValueError("watermark.bucket is required when storage is 'gcs'.")
        if self.storage == "gcs" and not self.key:
            raise ValueError("watermark.key is required when storage is 'gcs'.")
        if self.storage == "bigquery" and not self.project:
            raise ValueError("watermark.project is required when storage is 'bigquery'.")
        if self.storage == "bigquery" and not self.dataset:
            raise ValueError("watermark.dataset is required when storage is 'bigquery'.")
        return self


class DLQConfig(BaseModel):
    """Dead Letter Queue — persist per-record load failures for replay (#278).

    Opt-in: when ``enabled``, each record that fails during ``destination.load()``
    is written verbatim to ``.drt/dlq/<sync_name>.jsonl`` so ``drt retry <sync>``
    can re-send just the failures. Off by default because it writes full record
    payloads to disk (a PII decision the operator makes explicitly).
    """

    enabled: bool = False
    # Cap queue growth — oldest entries are dropped past this (0 = unbounded).
    max_records: int = 10_000

    @model_validator(mode="after")
    def _check_max_records(self) -> DLQConfig:
        if self.max_records < 0:
            raise ValueError("dlq.max_records must be >= 0 (0 disables the cap).")
        return self


class MaskRule(BaseModel):
    """Object form of a mask rule, for strategies that take a parameter (#660).

    The flat form (``field: "hash" | "redact"``) covers parameter-less strategies.
    This object form is used when a strategy needs options, for example
    ``{strategy: "truncate", length: 2}``.
    """

    strategy: Literal["hash", "redact", "truncate"]
    length: int | None = None

    @model_validator(mode="after")
    def _validate_length(self) -> MaskRule:
        if self.strategy == "truncate":
            if self.length is None or self.length < 0:
                raise ValueError("the 'truncate' strategy requires a non-negative 'length'")
        elif self.length is not None:
            raise ValueError(f"'length' is not valid for the '{self.strategy}' strategy")
        return self


MaskSpec = Literal["hash", "redact"] | MaskRule


class ColumnConfig(BaseModel):
    """One portable source column declared by a sync (#761)."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, json_schema_extra={"pattern": r"\S"})
    type: Literal["string", "number", "integer", "boolean", "timestamp", "date", "json"]
    description: str | None = None
    _diagnostic_name: str | None = PrivateAttr(default=None)

    @field_validator("name")
    @classmethod
    def _non_empty_name(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("columns[].name must be a non-empty column name.")
        return value


class ContractConfig(BaseModel):
    """Run-time enforcement policy for a sync's declared columns (#761)."""

    model_config = ConfigDict(extra="forbid")

    enforced: bool
    on_extra_columns: Literal["fail", "ignore", "drop"] = "fail"
    # Omit for the existing hand-written ``columns:`` behavior. ``dbt`` is
    # resolved by the config loader into that same columns structure before
    # the engine sees the sync (#896).
    source: Literal["dbt"] | None = None


class GuardsConfig(BaseModel):
    """``sync.guards`` — limits on how much one run may change (#1218).

    Evaluated against the change set a plan computes: ``drt plan`` reports a
    trip and ``drt apply`` refuses to write (``--force-guards`` overrides,
    loudly). Run-time finalization (PostgreSQL, MySQL, Snowflake, Databricks,
    BigQuery, ClickHouse) also enforces the two delete-side guards immediately
    before a mirror DELETE or replace swap.

    - ``max_creates`` — rows to be created (including append-only inserts).
    - ``max_deletes`` — rows to be deleted (mirror / replace).
    - ``max_delete_pct`` — deletes as a percentage of the rows the delete pass
      looked at (destination keys, tracked keys, or the table for ``replace``).
      A strategy that cannot report that total trips the guard rather than
      silently passing.
    - ``max_updates_pct`` — updates as a percentage of the source rows.
    """

    # A safety setting must not ignore a typo such as ``max_delete: 5``.
    model_config = ConfigDict(extra="forbid")

    max_creates: int | None = Field(default=None, ge=0)
    max_deletes: int | None = Field(default=None, ge=0)
    max_delete_pct: float | None = Field(default=None, ge=0, le=100)
    max_updates_pct: float | None = Field(default=None, ge=0, le=100)


class MirrorConfig(BaseModel):
    """``sync.mirror`` — mirror-mode delete behaviour (#686).

    - ``strategy: destination`` (default) — the original #340 behaviour:
      DELETE destination rows whose ``upsert_key`` was not observed this
      run. Correct only when drt exclusively owns the table.
    - ``strategy: tracked`` — DELETE only rows drt itself previously
      synced, tracked per sync in a drt-managed ``_drt_synced_keys`` side
      table in the destination. Safe on tables the application also
      writes to (Census-style semantics: first run baselines without
      deleting; lost state re-baselines with a warning).
    - ``strategy: diff`` (#1110) — DELETE exactly the keys
      ``sync.incremental_strategy: diff`` (#755) classified as removed this
      run, instead of scanning the whole destination (``destination``) or
      maintaining separate tracked-key state (``tracked``). Requires
      ``incremental_strategy: diff`` — meaningless (and rejected) otherwise.
      ``scope`` is also rejected with this strategy: the removed-key list is
      already exact, row-level output of the source-side diff, so a scope
      restriction on top of it has nothing left to narrow.
    - ``scope`` (#687) — restrict deletes to rows whose scope-column values
      appeared in this run's source. The fit for 1:N regeneration (parent +
      child link rows): stale children under observed parents are deleted,
      rows under unobserved parents are untouched. With ``strategy:
      destination`` this narrows the whole-table diff; with ``strategy:
      tracked`` (#694) it additionally prunes the state read/rewrite to
      the observed scope, so a run touching one parent's children never
      re-baselines (or loses) tracked state for every other parent.

    ``scope`` + ``strategy: tracked`` requires ``scope`` to be a subset of
    ``destination.upsert_key`` (checked in
    ``BaseSqlDestination._validate_mirror_scope``, which also needs
    ``upsert_key`` — not visible from this model alone). Scope values are
    then derived positionally from the already-tracked key tuple rather
    than persisted separately, so no state-table schema change (and no
    migration story for tables created before #694) is needed.
    """

    strategy: Literal["destination", "tracked", "diff"] = "destination"
    scope: list[str] | None = Field(default=None, min_length=1)


class DiffConfig(BaseModel):
    """``sync.diff`` — options for ``incremental_strategy: diff`` (#755).

    Warehouse-side snapshot diff: each run's full model result is snapshotted
    into a drt-managed table in the *source* warehouse and compared against
    the previous run's snapshot via a server-side SQL JOIN, classifying every
    row as added / changed / removed. The fit for curated marts with no
    ``updated_at`` column (no cursor to filter on) and no way for
    cursor-based incremental to ever detect a delete.

    Deliberately no ``schema`` field here — the managed schema name is the
    source profile's own ``managed_schema`` (#960, currently
    ``PostgresProfile`` and ``SnowflakeProfile``), not a second,
    independently-settable knob that could disagree with it.
    Likewise no ``state`` field: the snapshot always lives in the source
    warehouse (the only warehouse #960's ``ManagedTableCapable`` primitive
    can reach) — there is nowhere else for it to live until a destination-side
    managed-table primitive exists, which is out of scope (see #960's own
    docstring on why that's a deliberately separate feature).
    """

    # "all" hashes every non-key column returned by the model query; an
    # explicit list hashes only those columns (cheaper, and the fit when only
    # a subset of columns should trigger "changed" — e.g. ignore a
    # last_login_at column that changes every run without being a
    # business-meaningful update). Validated against the model's actual
    # output columns at run time (config time can't see them) — see
    # SnapshotDiffSource implementations validate this at extraction time.
    hash_columns: Literal["all"] | list[str] = "all"

    @model_validator(mode="after")
    def _check_hash_columns(self) -> DiffConfig:
        if isinstance(self.hash_columns, list) and not self.hash_columns:
            raise ValueError(
                "sync.diff.hash_columns must be 'all' or a non-empty list of column names."
            )
        return self


class MetadataColumnsConfig(BaseModel):
    """``sync.metadata_columns`` — opt-in engine-injected bookkeeping columns (#762).

    Each field is ``None`` (not added) or the destination column name to add
    it as. Unlike ``computed_fields``, values here are never user templates —
    they're engine-owned facts about the run itself (dlt's ``_dlt_load_id``
    is the ecosystem-familiar precedent):

    - ``synced_at`` — the run's UTC start timestamp (one value per
      ``run_sync()`` call, not per-record or per-batch, so every row a run
      writes shares it — matching a load-id's "one per load" semantics).
    - ``run_id`` — the CLI-invocation-level id, ``None`` for library callers
      that don't pass one to ``run_sync()`` (same nullability as
      ``SyncResult.run_id``).
    - ``sync_name`` — the sync's own name, off by default; useful once
      multiple syncs write into a shared table and rows need to name their
      owner.
    - ``ai_provider`` / ``ai_model`` / ``ai_template_hash`` /
      ``ai_generated_at`` — per-row provenance for ``sync.ai`` output. These
      are null for legacy cache entries whose sidecar predates provenance.

    Requires the target column to already exist on the destination — this
    is dict enrichment, not DDL. A destination without that column fails the
    write normally (governed by ``on_error``, like any other column mismatch).
    """

    synced_at: str | None = None
    run_id: str | None = None
    sync_name: str | None = None
    ai_provider: str | None = None
    ai_model: str | None = None
    ai_template_hash: str | None = None
    ai_generated_at: str | None = None

    @model_validator(mode="after")
    def _check_no_blank_or_duplicate_targets(self) -> MetadataColumnsConfig:
        configured = [
            (name, v)
            for name, v in (
                ("synced_at", self.synced_at),
                ("run_id", self.run_id),
                ("sync_name", self.sync_name),
                ("ai_provider", self.ai_provider),
                ("ai_model", self.ai_model),
                ("ai_template_hash", self.ai_template_hash),
                ("ai_generated_at", self.ai_generated_at),
            )
            if v is not None
        ]
        for name, v in configured:
            if not v.strip():
                raise ValueError(
                    f"metadata_columns.{name} must be a non-empty column name "
                    "(e.g. after ${VAR} substitution resolves empty), not "
                    f"{v!r}."
                )
        targets = [v for _, v in configured]
        if len(targets) != len(set(targets)):
            raise ValueError(
                f"metadata_columns entries must map to distinct column names (got {targets})."
            )
        return self


class SyncOptions(BaseModel):
    mode: Literal["full", "incremental", "upsert", "replace", "mirror"] = "full"
    replace_strategy: Literal["truncate", "swap"] = "truncate"
    # Upsert match policy (#757). Applies to the per-row upsert write path
    # (modes full / upsert / incremental):
    #   - "upsert" (default): insert new rows, update existing — today's behaviour.
    #   - "update_only": only touch rows that already exist in the destination;
    #     rows with no match are skipped (counted in SyncResult.skipped, not
    #     errors). The reverse-ETL enrichment case — push warehouse-computed
    #     fields into CRM records reps already created, never create junk rows.
    #   - "create_only": only insert rows that do not yet exist; existing rows
    #     are left untouched (seed an audience once, never overwrite hand edits).
    # Rejected for mode: replace / mirror (see _check_match_policy_mode) and
    # fails fast on destinations that don't implement it (see the engine's
    # MatchPolicyCapable guard). Prior art: Census / Hightouch sync behaviours.
    match_policy: Literal["upsert", "update_only", "create_only"] = "upsert"
    # Column write policy (#1238), the per-column sibling of match_policy:
    #   - "overwrite" (default): an upsert replaces every non-key column.
    #   - "fill_empty": write a column only when the destination's current value is
    #     NULL or an empty string; a value that is already there is never replaced
    #     (enrichment: the warehouse value is a best guess, an existing value may have
    #     been entered or verified by someone). New rows are still inserted in full.
    # ``write_policy_overrides`` sets a column's policy against the default, either
    # way round. Rejected for mode: replace and on destinations that cannot honour it
    # (see the engine's WritePolicyCapable guard).
    write_policy: Literal["overwrite", "fill_empty"] = "overwrite"
    write_policy_overrides: dict[str, Literal["overwrite", "fill_empty"]] = Field(
        default_factory=dict
    )
    cursor_field: str | None = None  # required when mode=incremental
    # Incremental strategy (#755): "cursor" (default) filters server-side via
    # cursor_field/watermark, same as always. "diff" instead snapshots the
    # full model result each run and classifies rows via a warehouse-side
    # SQL diff against the previous snapshot — no cursor column required,
    # and the only strategy that can detect deletes. See DiffConfig.
    incremental_strategy: Literal["cursor", "diff"] = "cursor"
    diff: DiffConfig | None = None
    watermark: WatermarkConfig | None = None
    backfill: BackfillConfig | None = None
    hooks: SyncHooksConfig | None = None
    batch_size: int = Field(default=100, gt=0)
    rate_limit: RateLimitConfig = Field(default_factory=RateLimitConfig)
    retry: RetryConfig = Field(default_factory=RetryConfig)
    on_error: Literal["skip", "fail"] = "fail"
    # Declarative derived columns (#763): {field_name: jinja_template}.
    # Runs in the engine *before* field_mappings and mask, so templates
    # reference source-side column names (and lookup-resolved values) while
    # field_mappings/mask still see the computed result. Every template is
    # evaluated against the record as it arrived, so one computed field can
    # never read another — order-independent, the same guarantee
    # field_mappings makes. Writing an existing column name is allowed and
    # replaces it (in-place normalisation, e.g. phone -> E.164).
    computed_fields: dict[str, str] | None = None
    # Declarative column rename (#415): {source_column: destination_field}.
    # Applied in the engine after extraction + cursor tracking + lookups,
    # immediately before the record reaches the destination — so
    # cursor_field and lookups still reference source-side column names,
    # while upsert_key / destination columns reference the mapped names.
    field_mappings: dict[str, str] | None = None
    # PII masking (#427, #660): {field_name: spec}, where spec is a flat strategy
    # name ("hash" | "redact") or the object form {strategy, length} for
    # param-bearing strategies (truncate). Applied in the engine at the same seam
    # as field_mappings (just before the destination), so keys reference the
    # post-rename field name. "hash" = SHA-256 hex digest; "redact" = "[REDACTED]";
    # "truncate" = the first `length` characters. Null passes through; non-strings
    # are stringified first.
    mask: dict[str, MaskSpec] | None = None
    # Declarative AI enrichment. Realtime execution is opt-in through the
    # normal ``drt run`` path; skip_unchanged uses the additive state sidecar.
    ai: AiConfig | None = None
    # Opt-in engine metadata columns (#762): see MetadataColumnsConfig.
    # Applied in the engine *last* of the payload transforms — after
    # computed_fields, field_mappings, and mask — since the column names
    # here are already destination-facing (chosen directly in this config)
    # and the values are engine bookkeeping, not source data that field
    # renames or masking rules should ever touch.
    metadata_columns: MetadataColumnsConfig | None = None
    # Dead Letter Queue (#278): opt-in persistence of failed records for
    # `drt retry`. None means disabled (same as DLQConfig(enabled=False)).
    dlq: DLQConfig | None = None
    # Mirror-mode delete behaviour (#686). None = destination strategy (#340).
    mirror: MirrorConfig | None = None
    guards: GuardsConfig | None = None
    # Per-record dedup key for the warehouse-backed idempotency ledger
    # (#1099), Jinja template read against the record as it reaches the
    # destination (after field_mappings/mask, same seam as metadata_columns
    # — so a template referencing a renamed column sees the renamed name).
    # Only has an effect when the project sets `state.idempotency: true`
    # (state.backend: warehouse); with no ledger configured this field is
    # inert, matching #897's "no native mechanism -> no-op" contract rather
    # than erroring. This is the same reusable "compute a stable per-row
    # key" surface #897 proposes for its destination-native-mechanism
    # pass-through — deliberately not placed on `destination:` like #897's
    # field, since this ledger check runs entirely in the engine and never
    # touches the destination. When unset, the engine falls back to
    # `{{ row[upsert_key[0]] }}` (joined on ":" for a composite key) if the
    # destination config has one — this field's explicit value always wins.
    # There is no default for a destination that overwrites by that key
    # (postgres, mysql, `mode: merge`): it would skip every later change.
    # Deliberately excludes `run_id` from any default: the whole point of a
    # warehouse-persisted ledger is to recognize a duplicate *across*
    # separate `drt run` invocations (a retry tomorrow of a row sent today),
    # and folding run_id into the key would make every run's rows look new.
    # Ignored with mode: replace and mode: mirror, which delete the rows a run
    # does not send.
    idempotency_key: str | None = None

    # The owning sync's name, injected by SyncConfig after validation (not a
    # YAML field). Tracked mirror (#686) uses it to scope the per-sync key
    # state in the destination-side ``_drt_synced_keys`` table.
    _sync_name: str | None = PrivateAttr(default=None)

    # Query-tagging payload (#768), injected by the engine at run time (not a
    # YAML field, and not set by ``_inject_sync_name`` below — unlike the sync
    # name, this needs a fresh run_id per execution, not just per parse).
    # ``None`` when query_tagging.enabled is false. Destinations render it
    # into a SQL comment / native tag; see ``drt.config.query_tags``.
    _query_tags: dict[str, str] | None = PrivateAttr(default=None)

    # sync.incremental_strategy: diff's removed-key list (#755), injected by
    # the engine at run time (not a YAML field) — same smuggling pattern as
    # ``_sync_name``/``_query_tags`` above. ``mirror.strategy: diff`` (#1110)
    # reads this in ``BaseSqlDestination._finalize_mirror_diff`` instead of
    # the engine widening ``finalize_sync()``'s signature, which every
    # dialect's duck-typed hook would otherwise have to accept unchanged.
    _diff_removed_keys: list[dict[str, Any]] | None = PrivateAttr(default=None)

    # Cooperative-shutdown signal, injected by the engine for the duration of
    # one run. Destinations whose finalize hook can perform destructive work
    # use it to distinguish a complete source snapshot from the processed
    # prefix without changing the frozen hook signatures.
    _interrupted: bool = PrivateAttr(default=False)

    # End-of-sync destructive finalization is opt-in only after the engine has
    # seen a complete, failure-free load. This remains private so the frozen
    # destination hook signature does not grow another argument.
    _mirror_finalize_allowed: bool = PrivateAttr(default=True)

    # Run-time guard controls/results, injected by the engine for one run.
    # Kept private so neither is accepted from YAML and the frozen destination
    # hook signature does not grow another parameter.
    _force_guards: bool = PrivateAttr(default=False)
    _forced_guard_trips: list[Any] = PrivateAttr(default_factory=list)
    # Set only by ``drt apply --force-guards``. The run-time transaction may
    # waive the reviewed trips up to these reviewed delete numbers; a plain
    # ``drt run --force-guards`` leaves the set as None and forces any trip.
    _reviewed_forced_guards: set[str] | None = PrivateAttr(default=None)
    _reviewed_guard_deletes: int | None = PrivateAttr(default=None)
    _reviewed_guard_baseline: int | None = PrivateAttr(default=None)
    # CLI planner-only signal: retain the fully destination-facing row
    # snapshot (including metadata_columns) in memory so it can be encrypted
    # directly into an exact-replay sidecar (#1221).
    _capture_plan_payload: bool = PrivateAttr(default=False)
    # Planner-only exact-payload preflight controls. The CLI supplies these
    # through private attributes so the frozen engine call surface stays put.
    _plan_payload_max_rows: int | None = PrivateAttr(default=None)
    _plan_payload_max_bytes: int | None = PrivateAttr(default=None)
    _plan_payload_serializer: Callable[[list[dict[str, Any]]], bytes] | None = PrivateAttr(
        default=None
    )
    # Managed destination table preview/execution state (#760). These are
    # per-run signals shared with the diff/plan path without widening the
    # frozen Destination Protocol.
    _planning: bool = PrivateAttr(default=False)
    _managed_table_missing: bool = PrivateAttr(default=False)
    _managed_new_columns: set[str] = PrivateAttr(default_factory=set)
    _managed_table_unavailable_reason: str | None = PrivateAttr(default=None)
    _executed_ddl: list[str] = PrivateAttr(default_factory=list)
    _source_column_types: dict[str, str] = PrivateAttr(default_factory=dict)
    _source_column_metadata_loaded: bool = PrivateAttr(default=False)
    # Outcome-aware destinations use these per-run signals to distinguish an
    # incomplete run from a commit whose delivery outcome may be ambiguous.
    _outcome_aware_commit_attempted: bool = PrivateAttr(default=False)
    _outcome_aware_commit_succeeded: bool = PrivateAttr(default=False)

    @model_validator(mode="before")
    @classmethod
    def _reject_backfill_like_unknown_keys(cls, value: Any) -> Any:
        key = _find_backfill_like_unknown_key(value, cls.model_fields)
        if key is not None:
            raise ValueError(f"Unknown sync key {key!r}; did you mean sync.backfill?")
        return value

    @model_validator(mode="after")
    def _check_incremental_cursor(self) -> SyncOptions:
        if self.mode == "incremental" and not self.cursor_field:
            raise ValueError("cursor_field is required when mode is 'incremental'.")
        return self

    @model_validator(mode="after")
    def _check_backfill_eligibility(self) -> SyncOptions:
        if self.backfill is None:
            return self
        if self.hooks is not None:
            raise ValueError(
                "sync.backfill cannot be combined with sync.hooks in hook v1; "
                "both features require incompatible checkpoint ordering."
            )
        if self.mode != "incremental":
            raise ValueError("sync.backfill is valid only with mode: incremental.")
        if self.incremental_strategy != "cursor":
            raise ValueError(
                "sync.backfill is not compatible with sync.incremental_strategy: diff; "
                "use the default cursor strategy."
            )
        if self.watermark is not None and self.watermark.default_value is not None:
            raise ValueError(
                "sync.backfill cannot be combined with watermark.default_value; "
                "sync.backfill.start is the first-run bound."
            )
        if self.cursor_field is not None and "." in self.cursor_field:
            raise ValueError(
                "nested cursor paths are not supported for windowed backfill; "
                "expose the field as a top-level column in the model."
            )
        # CLI/MCP reject --limit with sync.backfill. The config model cannot
        # see invocation flags, so the entry-point and engine checks own that
        # range/option validation.
        return self

    @model_validator(mode="after")
    def _check_incremental_strategy(self) -> SyncOptions:
        if self.incremental_strategy == "diff":
            if self.mode not in ("upsert", "mirror"):
                raise ValueError(
                    "sync.incremental_strategy: diff requires mode: upsert or "
                    "mode: mirror — it classifies every extracted row into "
                    "added/changed/removed and feeds added+changed through "
                    "the upsert write path (mode: mirror additionally acts "
                    "on removed)."
                )
            if self.cursor_field is not None:
                raise ValueError(
                    "sync.incremental_strategy: diff computes its own "
                    "row-level delta from a warehouse-side snapshot "
                    "comparison — cursor_field is for the 'cursor' strategy "
                    "and does not apply here."
                )
            if self.diff is None:
                self.diff = DiffConfig()
        elif self.diff is not None:
            raise ValueError("sync.diff is only valid when incremental_strategy is 'diff'.")
        return self

    @model_validator(mode="after")
    def _check_computed_field_templates(self) -> SyncOptions:
        """Reject unparseable templates at config time rather than mid-run (#763).

        Only syntax is decidable here — whether ``row.foo`` exists depends on
        the query, so a missing column stays a run-time error under
        ``on_error``. An empty field name is rejected too: it would produce a
        record key of ``""`` that no destination can address.
        """
        if self.computed_fields:
            from drt.templates.renderer import validate_template_syntax

        for name, template in (self.computed_fields or {}).items():
            if not name.strip():
                raise ValueError("computed_fields keys must be non-empty field names.")
            try:
                validate_template_syntax(template)
            except ValueError as e:
                raise ValueError(f"computed_fields['{name}']: {e}") from e
        return self

    @model_validator(mode="after")
    def _check_ai_lookup_mask_conflicts(self) -> SyncOptions:
        """Reject masked fields used to construct an AI lookup key.

        AI lookup joins happen after ``sync.mask`` has transformed the source
        row, while lookup result keys are indexed before result values are
        masked. Transforming either side of a match would therefore make the
        join semantics depend on an implicit key transformation. Require an
        unmasked row field and result column instead.
        """
        if not self.mask or self.ai is None or not self.ai.lookups:
            return self

        masked_fields = set(self.mask)
        conflicts: list[str] = []
        for lookup in self.ai.lookups:
            row_fields = sorted(set(lookup.match) & masked_fields)
            result_columns = sorted(set(lookup.match.values()) & masked_fields)
            if row_fields:
                conflicts.append(f"{lookup.name} row field(s) {row_fields!r}")
            if result_columns:
                conflicts.append(f"{lookup.name} result column(s) {result_columns!r}")
        if conflicts:
            raise ValueError(
                "sync.ai.lookups cannot use sync.mask fields in match mappings: "
                + "; ".join(conflicts)
                + ". Remove the mask or change the lookup match; key transformation is not "
                "supported."
            )
        return self

    @model_validator(mode="after")
    def _check_watermark_lag_mode(self) -> SyncOptions:
        if (
            self.watermark is not None
            and self.watermark.lag is not None
            and self.mode != "incremental"
        ):
            raise ValueError("watermark.lag requires mode='incremental'.")
        return self

    @model_validator(mode="after")
    def _check_mirror_config(self) -> SyncOptions:
        if self.mirror is not None and self.mode != "mirror":
            raise ValueError("sync.mirror requires mode='mirror'.")
        if self.mirror is not None and self.mirror.strategy == "diff":
            if self.incremental_strategy != "diff":
                raise ValueError(
                    "sync.mirror.strategy: diff requires "
                    "sync.incremental_strategy: diff — it deletes exactly "
                    "the keys that strategy classified as removed."
                )
            if self.mirror.scope is not None:
                raise ValueError(
                    "sync.mirror.strategy: diff does not accept sync.mirror.scope "
                    "— the removed-key list is already exact, row-level output "
                    "of the source-side diff, with nothing left to narrow."
                )
        return self

    @model_validator(mode="after")
    def _check_replace_strategy(self) -> SyncOptions:
        if self.replace_strategy == "swap" and self.mode != "replace":
            raise ValueError("replace_strategy='swap' requires mode='replace'.")
        return self

    @model_validator(mode="after")
    def _check_write_policy_mode(self) -> SyncOptions:
        if self.uses_fill_empty and self.mode == "replace":
            raise ValueError(
                "sync.write_policy: fill_empty is not compatible with mode: replace — replace "
                "rebuilds the table, so there is no existing value to keep."
            )
        return self

    @property
    def uses_fill_empty(self) -> bool:
        """True when any column is written fill-only (the default or an override)."""
        return (
            self.write_policy == "fill_empty"
            or "fill_empty" in self.write_policy_overrides.values()
        )

    def fill_empty_columns(
        self, columns: Iterable[str], *, case_insensitive: bool = False
    ) -> set[str]:
        """The subset of ``columns`` written only when the destination value is empty.

        ``case_insensitive`` follows the destination's identifier semantics so
        live writes and diff/plan resolve override names the same way.
        """
        overrides = (
            {name.lower(): policy for name, policy in self.write_policy_overrides.items()}
            if case_insensitive
            else self.write_policy_overrides
        )
        return {
            column
            for column in columns
            if overrides.get(column.lower() if case_insensitive else column, self.write_policy)
            == "fill_empty"
        }

    def unseen_write_policy_overrides(
        self, seen_columns: Iterable[str], *, case_insensitive: bool = False
    ) -> list[str]:
        """Override columns that no written record carried: almost certainly a typo, and
        a typo on a ``fill_empty`` override would silently overwrite."""
        seen = {column.lower() if case_insensitive else column for column in seen_columns}
        return sorted(
            column
            for column in self.write_policy_overrides
            if (column.lower() if case_insensitive else column) not in seen
        )

    @model_validator(mode="after")
    def _check_match_policy_mode(self) -> SyncOptions:
        # match_policy governs the per-row upsert write path, which only runs
        # for the upsert-family modes. replace TRUNCATEs first (update_only /
        # create_only would be meaningless against an empty table) and mirror
        # layers a delete pass on top of the upsert (combining it with
        # create/update-only is a separate design) — reject both rather than
        # silently ignore the policy.
        if self.match_policy != "upsert" and self.mode in ("replace", "mirror"):
            raise ValueError(
                f"sync.match_policy: {self.match_policy} is not compatible with "
                f"mode: {self.mode} — match_policy applies to the upsert write "
                "path (mode: full / upsert / incremental)."
            )
        return self


def ensure_ai_review_write_policy(sync_options: Any) -> None:
    """Refuse reviewed AI output when the destination may keep its old value."""
    ai_config = getattr(sync_options, "ai", None)
    output_columns = set(getattr(ai_config, "output_columns", {}).values())
    if ai_config is None or getattr(ai_config, "include_ai", True):
        output_columns.add("ai")
    non_overwriting = sync_options.fill_empty_columns(output_columns, case_insensitive=True)
    if not non_overwriting:
        return
    if non_overwriting == {"ai"}:
        columns = "the ai column"
    else:
        columns = "these AI output columns: " + ", ".join(sorted(non_overwriting))
    raise ValueError(
        "sync.ai reviewed output requires plain overwrite for "
        f"{columns}; "
        "sync.write_policy or sync.write_policy_overrides would allow the destination "
        "to keep an existing value. Remove fill_empty before using --generate-ai or "
        "apply --exact."
    )


def ensure_ai_exact_replay_policy(sync_options: Any) -> None:
    """Reject AI settings that exact replay cannot reproduce faithfully.

    Exact replay disables the AI step and reuses the sealed destination-facing
    rows. Row-degraded delivery and engine-generated AI provenance would either
    require making a new policy decision or overwrite a reviewed value during
    replay, so both are refused before planning or delivery work begins.
    """
    ai_config = getattr(sync_options, "ai", None)
    if ai_config is None:
        return
    if getattr(ai_config, "on_failure", "error") == "deliver_without_ai":
        raise ValueError(
            "sync.ai.on_failure: deliver_without_ai cannot be used with reviewed AI "
            "output and apply --exact; exact replay cannot reproduce degraded-row policy."
        )
    metadata_columns = getattr(sync_options, "metadata_columns", None)
    provenance_fields = [
        name
        for name in (
            "ai_provider",
            "ai_model",
            "ai_template_hash",
            "ai_generated_at",
        )
        if getattr(metadata_columns, name, None) is not None
    ]
    if provenance_fields:
        raise ValueError(
            "sync.metadata_columns cannot use AI provenance fields with reviewed AI "
            "output and apply --exact ("
            + ", ".join(provenance_fields)
            + "); exact replay cannot reproduce engine-generated provenance values."
        )


class RowCountTest(BaseModel):
    min: int | None = None
    max: int | None = None


class NotNullTest(BaseModel):
    columns: list[str]


class FreshnessTest(BaseModel):
    column: str
    max_age: str


class UniqueTest(BaseModel):
    columns: list[str] = Field(min_length=1)


class AcceptedValuesTest(BaseModel):
    column: str
    values: list[str] = Field(min_length=1)


class SyncTest(BaseModel):
    # Optional identifier (#779) — recommended for `query` tests (which have no
    # other natural label); also used to name the --store-failures sample file.
    # Falls back to a slugified test_display_name() when omitted.
    name: str | None = None
    row_count: RowCountTest | None = None
    not_null: NotNullTest | None = None
    freshness: FreshnessTest | None = None
    unique: UniqueTest | None = None
    accepted_values: AcceptedValuesTest | None = None
    # Custom SQL test (#779): arbitrary SQL that returns the FAILING rows —
    # 0 rows = pass. `{{ table }}` renders to the qualified destination table.
    # Same trust model as `model:` SQL: this is project config the operator
    # writes and reviews, not runtime user input.
    query: str | None = Field(default=None, min_length=1)
    # warn: runs, failures are reported + counted, exit code unaffected.
    # error (default): a failure exits non-zero, same as today.
    severity: Literal["warn", "error"] = "error"

    @model_validator(mode="after")
    def _check_exactly_one_test(self) -> SyncTest:
        configured_tests = [
            self.row_count,
            self.not_null,
            self.freshness,
            self.unique,
            self.accepted_values,
            self.query,
        ]
        configured_count = sum(test is not None for test in configured_tests)
        if configured_count != 1:
            raise ValueError("Exactly one sync test must be configured in each tests entry.")
        return self


class UnitTest(BaseModel):
    """Offline transform-pipeline test — fixture rows in, expected rows out (#780).

    Unlike ``SyncTest`` (which queries the *destination* after a real sync),
    a ``UnitTest`` never touches a destination or the network: ``given`` rows
    are run through the same ``computed_fields`` -> ``field_mappings`` ->
    ``mask`` -> ``metadata_columns`` chain ``run_sync()`` applies in
    production (via ``drt.engine.unit_test_runner``), and the result is
    compared against ``expect``. dbt unit-tests analog; Census/Hightouch
    mapper previews.
    """

    name: str
    # At least one row — an empty `given` would make every unit test
    # vacuously pass, silently, the moment a fixture typo drops its only row.
    given: list[dict[str, Any]] = Field(min_length=1)
    # Row count must match `given` exactly (a transform that's supposed to
    # drop/split rows is exactly the kind of change a unit test exists to
    # catch) — but each expected row is matched by the *keys it declares*,
    # not the full record. A sync's source columns grow over time; requiring
    # every unit test to enumerate every column it doesn't care about would
    # make each one a maintenance burden against unrelated schema growth.
    expect: list[dict[str, Any]] = Field(min_length=1)


class SlackAlertConfig(BaseModel):
    type: Literal["slack"]
    webhook_url: str | None = None
    webhook_url_env: str | None = None
    message: str = "drt sync `{sync_name}` failed: {error}"

    @model_validator(mode="after")
    def _check_url(self) -> SlackAlertConfig:
        if not self.webhook_url and not self.webhook_url_env:
            raise ValueError("Either webhook_url or webhook_url_env is required.")
        return self


class WebhookAlertConfig(BaseModel):
    type: Literal["webhook"]
    url: str | None = None
    url_env: str | None = None
    method: Literal["POST", "PUT"] = "POST"
    headers: dict[str, str] = Field(default_factory=dict)
    body_template: str | None = None  # JSON template; None → default JSON payload

    @model_validator(mode="after")
    def _check_url(self) -> WebhookAlertConfig:
        if not self.url and not self.url_env:
            raise ValueError("Either url or url_env is required.")
        return self


AlertItem = Annotated[
    SlackAlertConfig | WebhookAlertConfig,
    Field(discriminator="type"),
]


class ConditionThreshold(BaseModel):
    """One comparison for a degraded-sync condition (#784).

    Exactly one operator is set — ``{gt: 1}``, ``{eq: 0}``, etc. The metric it
    applies to is the key it sits under in ``on_degraded.conditions``.
    """

    gt: float | None = None
    lt: float | None = None
    gte: float | None = None
    lte: float | None = None
    eq: float | None = None

    @model_validator(mode="after")
    def _exactly_one_operator(self) -> ConditionThreshold:
        set_ops = [op for op in (self.gt, self.lt, self.gte, self.lte, self.eq) if op is not None]
        if len(set_ops) != 1:
            raise ValueError(
                "each alert condition must set exactly one of gt/lt/gte/lte/eq "
                f"(got {len(set_ops)})."
            )
        return self

    @property
    def operator(self) -> str:
        for name in ("gt", "lt", "gte", "lte", "eq"):
            if getattr(self, name) is not None:
                return name
        raise AssertionError("unreachable: validated to have exactly one operator")

    @property
    def value(self) -> float:
        return float(getattr(self, self.operator))

    def compares(self, actual: float) -> bool:
        """True when *actual* satisfies this threshold (i.e. the condition trips)."""
        if self.gt is not None:
            return actual > self.gt
        if self.lt is not None:
            return actual < self.lt
        if self.gte is not None:
            return actual >= self.gte
        if self.lte is not None:
            return actual <= self.lte
        return actual == self.eq


class DegradedConditions(BaseModel):
    """Post-sync degradation thresholds (#784) — a mapping metric -> threshold.

    A mapping (not a list) forbids duplicate metrics for free. Every field is
    optional; an unset metric is simply not evaluated. Evaluated at the CLI seam
    from data already in ``SyncResult`` + the DLQ store — no new collection.
    """

    # failed / rows_extracted, as a percentage (0 when rows_extracted == 0, so an
    # empty source is the rows_extracted condition's job, never a false 100%).
    row_errors_pct: ConditionThreshold | None = None
    # whole-sync wall time; skipped when SyncResult.duration_seconds is unset.
    duration_seconds: ConditionThreshold | None = None
    # extracted source row count — ``{eq: 0}`` is the empty-source guard.
    rows_extracted: ConditionThreshold | None = None
    # cumulative DLQ backlog for this sync (accumulates across runs until retry).
    dlq_depth: ConditionThreshold | None = None


class OnDegradedConfig(BaseModel):
    """``alerts.on_degraded`` (#784) — thresholds + the channels they notify.

    Separate from ``on_failure`` (hard failure): degradation is partial — a
    creeping error rate, a duration SLA breach, an empty source, an accumulating
    DLQ. ``channels`` defaults to empty, so conditions can be JSON-only (surfaced
    in ``--output json`` for CI) without wiring a Slack/webhook target.
    """

    channels: list[AlertItem] = Field(default_factory=list)
    conditions: DegradedConditions = Field(default_factory=DegradedConditions)


class OnStaleConfig(BaseModel):
    """``alerts.on_stale`` (#1224) — sync-level freshness, judged from run history.

    Unlike ``on_failure`` / ``on_degraded`` this is not evaluated while a run is
    happening: a sync that silently stopped running never fires those. It is
    evaluated by whoever calls ``drt status --check`` (cron, CI, ``drt serve``);
    drt stays daemon-free (ADR 0004). It measures the *sync's* last successful
    run, so it works for every destination, including SaaS and file ones.
    """

    # A typo in this safety policy (``never_runs: error``) must not silently fall back
    # to the lenient default, so unknown keys are rejected.
    model_config = ConfigDict(extra="forbid")

    max_age: str  # "6h", "30m", "2d", "1w" or "6 hours"
    never_run: Literal["warn", "error"] = "warn"  # a sync with no run on record at all
    channels: list[AlertItem] = Field(default_factory=list)

    # A field validator (not an after-model one) so a validation error carries only
    # the offending value, never the whole block with its channel webhook URLs.
    @field_validator("max_age")
    @classmethod
    def _validate_max_age(cls, value: str) -> str:
        from drt.config.duration import parse_max_age

        parse_max_age(value, field_name="alerts.on_stale.max_age")
        return value


class AlertsConfig(BaseModel):
    on_failure: list[AlertItem] = Field(default_factory=list)
    # Sync-level freshness (#1224) — see OnStaleConfig.
    on_stale: OnStaleConfig | None = None
    # Partial-degradation thresholds (#784) — see OnDegradedConfig. on_failure
    # (hard failure) is untouched.
    on_degraded: OnDegradedConfig | None = None


# The tag the discriminator returns for a third-party type (#997). Leading and
# trailing underscores keep it out of the built-in namespace — a connector may
# not register a `type` shaped like this — while still reading as "not one of
# yours" if it surfaces in pydantic's "expected one of [...]" list.
GENERIC_DESTINATION_TAG = "__plugin__"


def _destination_tag(value: Any) -> str | None:
    """Pick the union member that should parse ``value`` (#997).

    A *callable* discriminator rather than ``Field(discriminator="type")``
    because the built-in set is closed and the plugin set is not: pydantic
    matches a string discriminator against a fixed member list and rejects
    anything else outright, which is precisely the wall ADR 0009 documented.

    Three-way, and the middle case is the whole point:

    * a built-in ``type`` returns itself, so the payload lands on that exact
      concrete model and gets its existing per-field validation;
    * a ``type`` the connector registry recognizes returns the generic tag, so a
      plugin's config parses instead of being rejected before
      ``get_destination()`` is ever reached;
    * anything else returns the raw string, which pydantic reports as
      ``union_tag_invalid`` — the same error type, at the same location, that a
      typo produces today. Routing *every* unknown type to the generic model
      would have been simpler and is what makes a typo'd built-in silently
      parse and fail later; the registry check is what keeps `drt validate`
      honest about ``type: postgress``.

    Returning ``None`` for a missing/non-string ``type`` reproduces today's
    ``union_tag_not_found``.
    """
    type_name = destination_type_of(value)
    if type_name is None:
        return None
    if type_name in _BUILTIN_DESTINATION_TAGS:
        return type_name
    if type_name == GENERIC_DESTINATION_TAG:
        # The sentinel is a real tag in the union, so returning it verbatim here
        # would let `type: __plugin__` match the catch-all and parse — the exact
        # deferred failure the registry check below exists to prevent. `None`
        # yields `union_tag_not_found`, which is what an unusable type deserves.
        return None
    # Imported here, not at module scope: drt.connectors.registry imports the
    # destination implementations, which import this module back.
    from drt.connectors.registry import is_registered_destination

    return GENERIC_DESTINATION_TAG if is_registered_destination(type_name) else type_name


# Discriminated union — add new destination types here.
# PARITY: the members below are hand-maintained and must match the connector
# registry. tests/unit/test_cli_list_connectors.py::test_DESTINATIONS_matches_registry
# guards that DESTINATIONS (and thus this surface) stays in sync with
# drt/connectors/registry.py — update both when adding a destination.
#
# Every member carries an explicit `Tag` (#997): pydantic requires one per
# choice under a callable discriminator and raises `PydanticUserError` at import
# without it, so this cannot silently rot. The tags are written out rather than
# derived from each model's `Literal` so mypy still sees a union of concrete
# classes and keeps narrowing `sync.destination` at the call sites in
# drt/destinations/query.py and throughout drt/destinations/.
DestinationConfig = Annotated[
    Annotated[RestApiDestinationConfig, Tag("rest_api")]
    | Annotated[SlackDestinationConfig, Tag("slack")]
    | Annotated[SQSDestinationConfig, Tag("sqs")]
    | Annotated[KafkaDestinationConfig, Tag("kafka")]
    | Annotated[DiscordDestinationConfig, Tag("discord")]
    | Annotated[GitHubActionsDestinationConfig, Tag("github_actions")]
    | Annotated[HubSpotDestinationConfig, Tag("hubspot")]
    | Annotated[PipedriveDestinationConfig, Tag("pipedrive")]
    | Annotated[ZendeskDestinationConfig, Tag("zendesk")]
    | Annotated[AmplitudeDestinationConfig, Tag("amplitude")]
    | Annotated[MixpanelDestinationConfig, Tag("mixpanel")]
    | Annotated[SendGridDestinationConfig, Tag("sendgrid")]
    | Annotated[LinearDestinationConfig, Tag("linear")]
    | Annotated[GoogleSheetsDestinationConfig, Tag("google_sheets")]
    | Annotated[PostgresDestinationConfig, Tag("postgres")]
    | Annotated[RedshiftDestinationConfig, Tag("redshift")]
    | Annotated[MySQLDestinationConfig, Tag("mysql")]
    | Annotated[SQLServerDestinationConfig, Tag("sqlserver")]
    | Annotated[TeamsDestinationConfig, Tag("teams")]
    | Annotated[JiraDestinationConfig, Tag("jira")]
    | Annotated[ClickHouseDestinationConfig, Tag("clickhouse")]
    | Annotated[ParquetDestinationConfig, Tag("parquet")]
    | Annotated[GoogleAdsDestinationConfig, Tag("google_ads")]
    | Annotated[MetaConversionsDestinationConfig, Tag("meta_conversions")]
    | Annotated[FileDestinationConfig, Tag("file")]
    | Annotated[S3DestinationConfig, Tag("s3")]
    | Annotated[GCSDestinationConfig, Tag("gcs")]
    | Annotated[AzureBlobDestinationConfig, Tag("azure_blob")]
    | Annotated[EmailSmtpDestinationConfig, Tag("email_smtp")]
    | Annotated[NotionDestinationConfig, Tag("notion")]
    | Annotated[IntercomDestinationConfig, Tag("intercom")]
    | Annotated[StagedUploadDestinationConfig, Tag("staged_upload")]
    | Annotated[SalesforceBulkDestinationConfig, Tag("salesforce_bulk")]
    | Annotated[TwilioDestinationConfig, Tag("twilio")]
    | Annotated[SnowflakeDestinationConfig, Tag("snowflake")]
    | Annotated[DatabricksDestinationConfig, Tag("databricks")]
    | Annotated[DuckDBDestinationConfig, Tag("duckdb")]
    | Annotated[ElasticsearchDestinationConfig, Tag("elasticsearch")]
    | Annotated[RedisDestinationConfig, Tag("redis")]
    | Annotated[BigQueryDestinationConfig, Tag("bigquery")]
    | Annotated[AirtableDestinationConfig, Tag("airtable")]
    | Annotated[KlaviyoDestinationConfig, Tag("klaviyo")]
    # SerializeAsAny: a registered config_class is a *subclass* of this member,
    # and pydantic otherwise serializes through the declared type's schema,
    # silently dropping every field the subclass declares.
    | Annotated[SerializeAsAny[GenericDestinationConfig], Tag(GENERIC_DESTINATION_TAG)],
    Discriminator(_destination_tag),
]

# Derived from the union itself rather than hand-listed a second time: a member
# added above without a matching entry here would otherwise route to the generic
# model and lose its own validation, silently. Excludes the generic member,
# whose tag is not a connector type.
_BUILTIN_DESTINATION_TAGS: frozenset[str] = frozenset(
    tag
    for member in get_args(get_args(DestinationConfig)[0])
    for meta in getattr(member, "__metadata__", ())
    if isinstance(meta, Tag) and (tag := meta.tag) != GENERIC_DESTINATION_TAG
)

# Built-in SQL destinations that implement ``sync.write_policy: fill_empty``.
# Keep the destination-mode compatibility rule here, where both halves of the
# config are visible, so validation, plan, dry-run, and a real run all agree.
_WRITE_POLICY_SQL_DESTINATION_TYPES = frozenset(
    {"postgres", "mysql", "snowflake", "databricks", "bigquery", "sqlserver", "duckdb"}
)

# ``load()`` for these destinations builds the outgoing payload entirely from
# user-authored templates. SendGrid is intentionally excluded: it copies the
# configured recipient field directly from each raw record.
_AI_DEGRADED_TEMPLATE_DESTINATIONS = frozenset(
    {"slack", "discord", "teams", "email_smtp", "twilio"}
)
_AI_DEGRADED_TEMPLATE_REQUIRED_DESTINATIONS = frozenset({"slack", "discord", "teams"})


def validate_ai_compatibility(
    ai: AiConfig | None, sync_mode: str, destination: DestinationConfig
) -> None:
    """Validate the destination/write shape required by AI enrichment."""
    if ai is None:
        return
    if sync_mode in ("replace", "mirror"):
        raise ValueError(
            f"sync.ai cannot be combined with sync.mode: {sync_mode}; "
            "replace/mirror can change the destination before an AI row failure "
            "can be detected."
        )
    if sync_mode == "incremental" and getattr(destination, "mode", None) == "insert":
        raise ValueError(
            "sync.ai cannot be combined with mode: incremental and destination.mode: "
            "insert; append-only AI replay is not idempotent. Use destination.mode: "
            "merge with destination.upsert_key."
        )


def validate_ai_degraded_destination(ai: AiConfig | None, destination: DestinationConfig) -> None:
    """Require template-only destinations for ``deliver_without_ai``."""
    if ai is None or ai.on_failure != "deliver_without_ai":
        return
    destination_type = destination.type
    if destination_type not in _AI_DEGRADED_TEMPLATE_DESTINATIONS:
        raise ValueError(
            "sync.ai.on_failure: deliver_without_ai is supported only for destination "
            "types whose outgoing payload is entirely produced by user templates; "
            f"destination type {destination_type!r} is not supported."
        )
    if (
        destination_type in _AI_DEGRADED_TEMPLATE_REQUIRED_DESTINATIONS
        and "message_template" not in destination.model_fields_set
    ):
        raise ValueError(
            "sync.ai.on_failure: deliver_without_ai requires an explicit "
            f"destination.message_template for destination type {destination_type!r}."
        )


class SyncMetaConfig(BaseModel):
    """``meta`` on a sync (#1226): who owns it and how much to trust it.

    Catalog metadata for ``drt docs`` and ``drt docs generate --format dbt-exposures``;
    it never changes how a sync runs. ``owner`` and ``maturity`` are authored for
    display, so they appear in the default manifest; ``owner_email`` is personal data
    and is emitted only with ``--full-labels`` (#696).
    """

    model_config = ConfigDict(extra="forbid")

    owner: str | None = None
    owner_email: str | None = None
    maturity: Literal["high", "medium", "low"] = "high"


class SyncConfig(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "if": {
                "properties": {
                    "contract": {
                        "not": {
                            "properties": {"source": {"const": "dbt"}},
                            "required": ["source"],
                        }
                    }
                },
                "required": ["contract"],
            },
            "then": {
                "properties": {"columns": {"type": "array", "minItems": 1}},
                "required": ["columns"],
            },
        }
    )

    name: str
    description: str = ""
    tags: list[str] = Field(default_factory=list)
    model: str
    destination: DestinationConfig
    sync: SyncOptions = Field(default_factory=SyncOptions)
    tests: list[SyncTest] = Field(default_factory=list)
    # Offline transform-pipeline tests (#780) — distinct from `tests:`, which
    # queries the real destination after a sync has run.
    unit_tests: list[UnitTest] = Field(default_factory=list)
    alerts: AlertsConfig | None = None
    meta: SyncMetaConfig | None = None  # catalog metadata (#1226); no runtime effect
    # Portable model-output declaration (#761). Keeping this at the sync root
    # matches dbt's schema shape and separates it from destination-facing
    # transforms under ``sync:``. A declaration may be documentation-only;
    # run-time checking is explicit through ``contract.enforced``.
    columns: list[ColumnConfig] | None = Field(
        default=None,
        min_length=1,
        description=(
            "Portable source columns. Names must be unique; JSON Schema cannot express "
            "property-level uniqueness, so drt validate enforces it."
        ),
    )
    contract: ContractConfig | None = None

    # Snapshot of the dbt resolution performed by config loading. It prevents
    # ``run``/``plan`` from re-reading a manifest that changes after the sync
    # was loaded, while keeping derived data out of the public YAML model.
    _dbt_relation_name: str | None = PrivateAttr(default=None)
    _dbt_contract_resolved: bool = PrivateAttr(default=False)
    # Documentation provenance for the resolved ``columns`` list. A dbt-source
    # contract can still have an authored ``columns:`` block, which wins; the
    # public catalog must describe the columns that actually won resolution.
    _columns_source: Literal["dbt", "declared"] | None = PrivateAttr(default=None)

    @model_validator(mode="before")
    @classmethod
    def _reject_misplaced_backfill_keys(cls, value: Any) -> Any:
        key = _find_backfill_like_unknown_key(value, cls.model_fields)
        if key is not None:
            raise ValueError(
                f"Top-level key {key!r} belongs under sync:; did you mean sync.backfill?"
            )
        return value

    @model_validator(mode="after")
    def _check_column_contract(self) -> SyncConfig:
        if self.contract is not None and self.contract.source != "dbt" and self.columns is None:
            raise ValueError("contract requires a non-empty columns declaration.")
        if self.columns is not None:
            names = [column.name for column in self.columns]
            duplicates = sorted({name for name in names if names.count(name) > 1})
            if duplicates:
                raise ValueError(
                    "columns contains duplicate name(s): " + ", ".join(repr(n) for n in duplicates)
                )
        return self

    @model_validator(mode="after")
    def _check_databricks_post_load_cardinality(self) -> SyncConfig:
        """Keep Databricks hooks to the one statement its contract can prove."""
        hooks = self.sync.hooks
        if self.destination.type == "databricks" and hooks is not None and hooks.post_load:
            if len(hooks.post_load) != 1:
                raise ValueError("Databricks post_load requires exactly one hook item.")
        return self

    @model_validator(mode="after")
    def _check_duckdb_post_load_cardinality(self) -> SyncConfig:
        """Keep DuckDB's interruptible post_load phase to one statement."""
        hooks = self.sync.hooks
        if self.destination.type == "duckdb" and hooks is not None and hooks.post_load:
            if len(hooks.post_load) != 1:
                raise ValueError("DuckDB post_load requires exactly one hook item.")
        return self

    @model_validator(mode="after")
    def _check_ai_namespace_and_identity(self) -> SyncConfig:
        """Reserve the nested ``row.ai`` output namespace before extraction."""
        ai = self.sync.ai
        if ai is None:
            metadata_columns = self.sync.metadata_columns
            if metadata_columns is not None and any(
                getattr(metadata_columns, name) is not None
                for name in (
                    "ai_provider",
                    "ai_model",
                    "ai_template_hash",
                    "ai_generated_at",
                )
            ):
                raise ValueError(
                    "sync.metadata_columns ai_* fields require sync.ai; "
                    "configure sync.ai or remove the AI provenance columns."
                )
            return self
        if ai.mode == "batch" and self.sync.hooks is not None:
            raise ValueError(
                "sync.ai mode: batch cannot be combined with sync.hooks; refuse hooks "
                "before extraction or provider calls."
            )
        if ai.on_failure == "deliver_without_ai" and ai.mode != "realtime":
            raise ValueError(
                "sync.ai.on_failure: deliver_without_ai is supported only with "
                "sync.ai.mode: realtime."
            )
        if ai.on_failure == "deliver_without_ai" and ai.narrative is not None:
            raise ValueError(
                "sync.ai.on_failure: deliver_without_ai cannot be combined with sync.ai.narrative."
            )
        if ai.on_failure == "deliver_without_ai" and ai.provider == "claude_code":
            raise ValueError(
                "sync.ai.on_failure: deliver_without_ai is not supported for provider "
                "'claude_code'; Claude Code process, login, and workspace failures cannot "
                "be distinguished safely from row-level delivery failures."
            )
        validate_ai_degraded_destination(ai, self.destination)
        validate_ai_compatibility(ai, self.sync.mode, self.destination)
        if ai.mode == "batch" and getattr(self.destination, "mode", None) == "insert":
            raise ValueError(
                "sync.ai mode: batch cannot be combined with append-only "
                "destination.mode: insert; batch recovery requires a keyed/replay-safe "
                "destination."
            )
        if ai.mode == "batch" and self.sync.match_policy != "upsert":
            raise ValueError(
                "sync.ai mode: batch cannot be combined with sync.match_policy: "
                f"{self.sync.match_policy}; a skipped row would discard its paid result."
            )
        if ai.mode == "batch":
            destination_type = self.destination.type
            if destination_type not in _AI_BATCH_REPLAY_SAFE_DESTINATIONS:
                raise ValueError(
                    "sync.ai mode: batch requires an explicitly allowlisted SQL destination "
                    "with keyed upsert/merge replay safety; "
                    f"destination type {destination_type!r} is not supported."
                )
            if not getattr(self.destination, "upsert_key", None):
                raise ValueError(
                    "sync.ai mode: batch requires destination.upsert_key so replayed rows "
                    "converge instead of duplicating."
                )
            if (
                destination_type in _AI_BATCH_REPLAY_SAFE_MERGE_DESTINATIONS
                and getattr(self.destination, "mode", None) != "merge"
            ):
                raise ValueError(
                    "sync.ai mode: batch requires destination.mode: merge with "
                    "destination.upsert_key."
                )
        if self.sync.backfill is not None:
            raise ValueError(
                "sync.ai cannot be combined with sync.backfill; windowed backfill "
                "does not support AI prompt preflight."
            )
        if ai.skip_unchanged and not ai.key and not getattr(self.destination, "upsert_key", None):
            raise ValueError(
                "sync.ai.skip_unchanged requires a stable row identity: set "
                "sync.ai.key or destination.upsert_key; drt will not hash the whole row."
            )

        declared_names = {
            *(column.name for column in self.columns or []),
            *(self.sync.computed_fields or {}),
            *(self.sync.field_mappings or {}),
            *(self.sync.field_mappings or {}).values(),
            *(getattr(self.destination, "upsert_key", None) or []),
        }
        if ai.key is not None:
            declared_names.add(ai.key)
        metadata_columns = self.sync.metadata_columns
        if metadata_columns is not None:
            declared_names.update(
                value
                for value in (
                    metadata_columns.synced_at,
                    metadata_columns.run_id,
                    metadata_columns.sync_name,
                    metadata_columns.ai_provider,
                    metadata_columns.ai_model,
                    metadata_columns.ai_template_hash,
                    metadata_columns.ai_generated_at,
                )
                if value is not None
            )
        reserved_names = {
            name
            for name in declared_names
            if name == "ai"
            or name.startswith("ai.")
            or (ai.on_failure == "deliver_without_ai" and name == "ai_failed")
        }
        if (
            reserved_names
            or ai.key == "ai"
            or (ai.on_failure == "deliver_without_ai" and ai.key == "ai_failed")
        ):
            raise ValueError(
                "sync.ai cannot be used when the row already declares the reserved 'ai' key "
                "or namespace."
            )
        declared_names_casefolded = {name.casefold() for name in declared_names}
        collisions = sorted(
            column
            for column in ai.output_columns.values()
            if (
                column.casefold() == "ai"
                or column.casefold().startswith("ai.")
                or column.casefold() in declared_names_casefolded
            )
        )
        if collisions:
            raise ValueError(
                "sync.ai.output_columns destination columns collide with source, mapped, key, "
                f"or reserved columns: {collisions}."
            )
        return self

    @model_validator(mode="before")
    @classmethod
    def _reject_unsupported_managed_table_keys(cls, value: Any) -> Any:
        """Reserve #760's DDL keys for the two dialects that implement them.

        Most destination models intentionally predate strict-extra validation.
        A root validator is therefore the one place that can prevent a SaaS or
        not-yet-supported warehouse destination from silently discarding a
        schema policy. Third-party destinations are rejected too: support must
        be explicit rather than inferred from a similarly named plugin field.
        """
        if not isinstance(value, dict):
            return value
        destination = value.get("destination")
        if not isinstance(destination, dict):
            return value
        reserved = sorted(
            {"manage_table", "on_schema_change", "version_column"} & destination.keys()
        )
        destination_type = destination.get("type")
        if reserved and destination_type not in {
            "postgres",
            "mysql",
            "clickhouse",
            "sqlserver",
            "duckdb",
        }:
            keys = ", ".join(reserved)
            raise ValueError(
                f"destination key(s) {keys} are supported only for postgres, mysql, clickhouse, "
                "for built-in managed-table destinations; remove them for destination "
                f"type {destination_type!r}."
            )
        if "version_column" in destination and destination_type != "clickhouse":
            raise ValueError(
                "destination key version_column is supported only for clickhouse "
                "managed destination tables."
            )
        return value

    @model_validator(mode="after")
    def _check_write_policy_destination_mode(self) -> SyncConfig:
        if not self.sync.uses_fill_empty:
            return self

        destination_type = destination_type_of(self.destination)
        if destination_type not in _WRITE_POLICY_SQL_DESTINATION_TYPES:
            return self

        # PostgreSQL and MySQL always use their upsert statements. The three
        # warehouse destinations expose an append-only insert mode, except
        # that sync.mode: mirror deliberately forces their merge path.
        destination_mode = getattr(self.destination, "mode", "merge")
        if self.sync.mode != "mirror" and destination_mode == "insert":
            raise ValueError(
                "sync.write_policy: fill_empty needs destination.mode: merge "
                "(or sync.mode: mirror); destination.mode: insert appends rows "
                "and would ignore the policy."
            )
        return self

    @model_validator(mode="after")
    def _check_hubspot_association_policies(self) -> SyncConfig:
        dest = self.destination
        if not isinstance(dest, HubSpotDestinationConfig) or dest.object_type != "associations":
            return self
        policies = {"match_policy", "write_policy", "write_policy_overrides"}
        rejected = sorted(policies & self.sync.model_fields_set)
        if rejected:
            raise ValueError(
                f"sync.{', sync.'.join(rejected)} cannot be used with HubSpot "
                "object_type: associations."
            )
        return self

    @model_validator(mode="after")
    def _check_redis_shape(self) -> SyncConfig:
        if not isinstance(self.destination, RedisDestinationConfig):
            return self
        if self.sync.mode in {"replace", "mirror"} or self.sync.mirror is not None:
            raise ValueError(
                "Redis destination supports upsert writes only; sync.mode replace/mirror "
                "and sync.mirror are not supported."
            )
        return self

    @model_validator(mode="after")
    def _check_duckdb_match_policy(self) -> SyncConfig:
        return self._validate_duckdb_shape()

    def _validate_duckdb_shape(self) -> SyncConfig:
        """Keep DuckDB's supported write and mirror shapes explicit."""
        if not isinstance(self.destination, DuckDBDestinationConfig):
            return self

        if self.sync.mode not in {"mirror", "replace"}:
            if self.sync.backfill is not None:
                if self.destination.mode != "merge":
                    raise ValueError(
                        "DuckDB sync.backfill requires destination.mode: merge; "
                        "destination.mode: insert is append-only."
                    )
                if self.destination.manage_table:
                    raise ValueError(
                        "DuckDB sync.backfill requires a pre-existing keyed target; "
                        "destination.manage_table is not supported with windowed backfill."
                    )
        if self.sync.mode == "replace":
            if self.sync.match_policy != "upsert":
                raise ValueError(
                    f"sync.match_policy: {self.sync.match_policy} is not compatible with "
                    "DuckDB sync.mode: replace."
                )
            if self.sync.uses_fill_empty:
                raise ValueError(
                    "sync.write_policy: fill_empty is not compatible with DuckDB "
                    "sync.mode: replace."
                )
            return self

        if self.sync.mode == "mirror":
            if not self.destination.upsert_key:
                raise ValueError(
                    "DuckDB sync.mode: mirror requires destination.upsert_key (needed to "
                    "identify which rows to DELETE)."
                )
            mirror = self.sync.mirror
            if mirror is not None and mirror.strategy != "destination":
                raise ValueError(
                    "DuckDB sync.mode: mirror supports only mirror.strategy: destination; "
                    "tracked and diff strategies are not supported yet."
                )
            if mirror is not None and mirror.scope:
                raise ValueError("DuckDB sync.mode: mirror does not support mirror.scope yet.")
            if self.sync.incremental_strategy == "diff":
                raise ValueError(
                    "DuckDB sync.mode: mirror cannot be combined with "
                    "sync.incremental_strategy: diff yet."
                )
            if self.sync.backfill is not None:
                raise ValueError(
                    "DuckDB sync.mode: mirror cannot be combined with sync.backfill yet."
                )
            if self.sync.match_policy != "upsert":
                raise ValueError(
                    f"sync.match_policy: {self.sync.match_policy} is not compatible with "
                    "DuckDB sync.mode: mirror."
                )
            if self.sync.uses_fill_empty:
                raise ValueError(
                    "sync.write_policy: fill_empty is not compatible with DuckDB sync.mode: mirror."
                )
            return self

        if (
            self.sync.match_policy != "upsert"
            and getattr(self.destination, "mode", None) != "merge"
        ):
            raise ValueError(
                f"sync.match_policy: {self.sync.match_policy} needs destination.mode: merge; "
                "destination.mode: insert appends rows and cannot classify existing keys."
            )
        if self.sync.match_policy != "upsert" and not getattr(self.destination, "upsert_key", None):
            raise ValueError(
                f"sync.match_policy: {self.sync.match_policy} requires destination.upsert_key."
            )
        return self

    def _check_duckdb_supported_shape(self) -> SyncConfig:
        """Compatibility entry point for direct validation tests and callers."""
        return self._validate_duckdb_shape()

    @model_validator(mode="after")
    def _check_redshift_supported_shape(self) -> SyncConfig:
        """Admit only the verified Redshift write shapes before extraction."""
        if not isinstance(self.destination, RedshiftDestinationConfig):
            return self
        if self.sync.mode not in {"full", "incremental", "upsert"}:
            raise ValueError(
                f"Redshift sync.mode: {self.sync.mode} is not supported yet; "
                "Redshift supports only full, incremental, and upsert writes; replace and "
                "mirror remain refused."
            )
        if self.sync.mirror is not None:
            raise ValueError("Redshift sync.mirror is not supported; mirror writes remain refused.")
        if self.sync.incremental_strategy == "diff":
            raise ValueError(
                "Redshift sync.incremental_strategy: diff is not supported; target read-back "
                "and snapshot state remain unavailable."
            )
        if self.sync.match_policy != "upsert":
            raise ValueError(
                "Redshift sync.match_policy supports only 'upsert'; create_only and "
                "update_only require target read-back."
            )
        if self.sync.uses_fill_empty:
            raise ValueError(
                "Redshift sync.write_policy: fill_empty is not supported; it requires "
                "target read-back or a Redshift-specific merge expression."
            )
        if self.sync.backfill is not None:
            raise ValueError(
                "Redshift sync.backfill is not supported yet; windowed backfill requires "
                "a Redshift-specific replay design."
            )
        if self.sync.hooks is not None:
            raise ValueError(
                "Redshift sync.hooks are not supported yet; destination hooks are deferred "
                "to a later Redshift slice."
            )
        return self

    @model_validator(mode="after")
    def _check_clickhouse_managed_table_mode(self) -> SyncConfig:
        """Keep ClickHouse managed-table DDL on the append/upsert path."""
        if destination_type_of(self.destination) != "clickhouse":
            return self
        managed_requested = bool(
            getattr(self.destination, "manage_table", False)
            or getattr(self.destination, "version_column", None)
            or "on_schema_change" in getattr(self.destination, "model_fields_set", set())
            or getattr(self.destination, "on_schema_change", "fail") != "fail"
        )
        if managed_requested and self.sync.mode in {"mirror", "replace"}:
            raise ValueError(
                "ClickHouse managed destination tables (manage_table, on_schema_change, or "
                "version_column) are not supported with sync.mode: "
                f"{self.sync.mode}; use an append/upsert mode or manage the table separately."
            )
        return self

    @model_validator(mode="after")
    def _check_clickhouse_match_policy(self) -> SyncConfig:
        """Reject ClickHouse policies whose insert semantics cannot be safe."""
        if not isinstance(self.destination, ClickHouseDestinationConfig):
            return self
        policy = self.sync.match_policy
        if policy == "upsert":
            return self
        if not self.destination.upsert_key:
            raise ValueError(
                f"ClickHouse sync.match_policy: {policy} requires destination.upsert_key."
            )
        if policy == "create_only":
            raise ValueError(
                "ClickHouse sync.match_policy: create_only is not supported: ClickHouse has "
                "no atomic keyed insert/uniqueness primitive, and ReplacingMergeTree resolves "
                "duplicate keys only during eventual merges; an existing logical row could "
                "therefore be replaced."
            )
        return self

    @model_validator(mode="after")
    def _check_sqlserver_supported_shape(self) -> SyncConfig:
        if not isinstance(self.destination, SQLServerDestinationConfig):
            return self
        if self.sync.mode == "replace" and (
            self.destination.manage_table or "on_schema_change" in self.destination.model_fields_set
        ):
            # Managed DDL commits before the replace safety check could refuse.
            raise ValueError(
                "SQL Server managed tables (manage_table or on_schema_change) are not "
                "supported with sync.mode: replace yet; create or alter the table separately."
            )
        if self.sync.mode == "mirror":
            if not self.destination.upsert_key:
                raise ValueError("SQL Server sync.mode: mirror requires destination.upsert_key.")
            if self.sync.mirror is not None and self.sync.mirror.strategy != "destination":
                raise ValueError(
                    "SQL Server sync.mode: mirror supports only sync.mirror.strategy: destination."
                )
            if self.sync.mirror is not None and self.sync.mirror.scope:
                raise ValueError(
                    "SQL Server sync.mode: mirror does not support sync.mirror.scope yet."
                )
            if self.sync.incremental_strategy == "diff":
                raise ValueError(
                    "SQL Server sync.mode: mirror does not support sync.incremental_strategy: diff."
                )
            if self.sync.uses_fill_empty:
                raise ValueError(
                    "SQL Server sync.write_policy: fill_empty is not supported with "
                    "sync.mode: mirror yet."
                )
        if self.sync.match_policy != "upsert" and self.destination.mode != "merge":
            raise ValueError(
                f"SQL Server sync.match_policy: {self.sync.match_policy} requires "
                "destination.mode: merge; mode: insert cannot narrow keyed writes."
            )
        return self

    @model_validator(mode="after")
    def _check_duckdb_replace_strategy(self) -> SyncConfig:
        if (
            isinstance(self.destination, DuckDBDestinationConfig)
            and self.sync.mode == "replace"
            and self.sync.replace_strategy != "truncate"
        ):
            raise ValueError(
                "DuckDB sync.mode: replace supports replace_strategy: truncate only. It already "
                "keeps the old rows until the whole run has succeeded."
            )
        return self

    @model_validator(mode="after")
    def _check_salesforce_bulk_match_policy(self) -> SyncConfig:
        """Validate Salesforce's match-policy/write-operation pairing eagerly."""
        if not isinstance(self.destination, SalesforceBulkDestinationConfig):
            return self

        policy = self.sync.match_policy
        if policy == "upsert":
            return self
        if self.destination.operation != "upsert":
            raise ValueError(
                "Salesforce Bulk destination: sync.match_policy requires "
                "destination.operation: upsert. Remove match_policy when using "
                f"operation: {self.destination.operation}."
            )
        if policy == "create_only" and self.destination.external_id_field == "Id":
            raise ValueError(
                "Salesforce Bulk destination: sync.match_policy: create_only requires "
                "a writable custom external_id_field, not the read-only Salesforce Id."
            )
        return self

    @model_validator(mode="after")
    def _inject_sync_name(self) -> SyncConfig:
        # Destinations need the sync name to scope tracked-mirror state
        # (#686), but the Destination protocol only receives SyncOptions —
        # so carry it on a private attr rather than widening the protocol
        # or exposing a user-settable YAML field.
        self.sync._sync_name = self.name
        return self
