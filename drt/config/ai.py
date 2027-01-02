"""Configuration for the phase-one declarative AI enrichment step."""

from __future__ import annotations

import ipaddress
import json
import re
from typing import Any, Literal
from urllib.parse import urlsplit

from jsonschema import Draft202012Validator
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    StrictBool,
    StrictInt,
    StrictStr,
    field_validator,
    model_validator,
)

from drt.config.ai_prompt import (
    MAX_CONTEXT_BLOCKS,
    ContextBlockInfo,
    PromptFileInfo,
    _normalise_relative_path,
    context_text_info,
)
from drt.config.ai_schema import infer_ai_output_column_type
from drt.config.duration import DURATION_JSON_PATTERN, parse_duration
from drt.templates.renderer import validate_sandboxed_template_syntax

MAX_CLAUDE_CODE_SCHEMA_BYTES = 64 * 1024
MAX_NARRATIVE_ROWS = 100_000
MAX_GROUP_SUMMARY_GROUPS = 10_000
MAX_GROUP_SUMMARY_ROWS_PER_GROUP = 10_000
MAX_GROUP_SUMMARY_INPUT_BYTES = 256 * 1024
_ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SECRET_ENV_NAME_RE = re.compile(
    r"(?:KEY|TOKEN|SECRET|PASSWORD|CREDENTIAL|AUTH)|^(?:AWS|ANTHROPIC|OPENAI|GOOGLE|DRT)_",
    re.IGNORECASE,
)
_ALLOWED_ENV_PASSTHROUGH = frozenset(
    {
        "CLAUDE_CODE_OAUTH_TOKEN",
        "MY_CLAUDE_ENDPOINT",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
    }
)
_PROVIDER_DEFAULT_API_KEY_ENVS = {
    "anthropic": "ANTHROPIC_API_KEY",
    "gemini": "GEMINI_API_KEY",
    "openai": "OPENAI_API_KEY",
}
_OPENAI_BASE_URL = "https://api.openai.com/v1"
_NARRATIVE_PATH_PLACEHOLDER_RE = re.compile(r"\{([^{}]+)\}")
_NARRATIVE_CREDENTIAL_PATH_RE = re.compile(
    r"(?:api[_-]?key|credential|password|secret|token)", re.IGNORECASE
)
_AI_LOOKUP_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_AI_LOOKUP_MUTATING_SQL_RE = re.compile(
    r"\b(?:INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE|GRANT|REVOKE|CALL|EXEC|"
    r"EXECUTE|SET|COPY|EXPORT|LOAD)\b",
    re.IGNORECASE,
)


def _strip_leading_sql_comments(query: str) -> str:
    """Drop leading ``--`` and ``/* */`` comments in linear time."""
    rest = query.lstrip()
    while rest.startswith(("--", "/*")):
        end_marker = "\n" if rest.startswith("--") else "*/"
        end = rest.find(end_marker, 2)
        if end < 0:
            return ""
        rest = rest[end + len(end_marker) :].lstrip()
    return rest


def _validate_ai_lookup_query(value: str) -> str:
    """Allow one static, read-only SELECT statement for A1."""
    query = value.strip()
    if not query:
        raise ValueError("sync.ai.lookups query must not be blank.")
    if any(marker in query for marker in ("{{", "}}", "{%", "%}", "${")):
        raise ValueError(
            "sync.ai.lookups query must be static SQL; row values and templating are not allowed."
        )
    # A trailing semicolon is harmless, but multiple statements are not an
    # acceptable read-only boundary for a query passed to Source.extract().
    without_trailing_semicolon = query[:-1].rstrip() if query.endswith(";") else query
    if ";" in without_trailing_semicolon:
        raise ValueError("sync.ai.lookups query must contain exactly one SQL statement.")
    first_keyword = re.match(r"(SELECT|WITH)\b", _strip_leading_sql_comments(query), re.I)
    if first_keyword is None:
        raise ValueError("sync.ai.lookups query must be a read-only SELECT or WITH query.")
    if _AI_LOOKUP_MUTATING_SQL_RE.search(query):
        raise ValueError("sync.ai.lookups query must be read-only; mutating SQL is not allowed.")
    return query


class AiLookupConfig(BaseModel):
    """One static, read-only warehouse query used by the row AI step."""

    model_config = ConfigDict(extra="forbid")

    name: StrictStr = Field(min_length=1, max_length=128)
    query: StrictStr = Field(min_length=1, max_length=256_000)
    match: dict[StrictStr, StrictStr] = Field(min_length=1, max_length=8)
    columns: list[StrictStr] = Field(min_length=1, max_length=64)
    use: Literal["context", "output"]
    max_result_rows: StrictInt = Field(default=1000, gt=0, le=1_000_000)
    on_missing: Literal["null", "error"] = "null"

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        if not _AI_LOOKUP_NAME_RE.fullmatch(value):
            raise ValueError(
                "sync.ai.lookups name must be an identifier containing only letters, numbers, "
                "and underscores, and must not start with a number."
            )
        return value

    @field_validator("query")
    @classmethod
    def _validate_query(cls, value: str) -> str:
        return _validate_ai_lookup_query(value)

    @field_validator("match")
    @classmethod
    def _validate_match(cls, value: dict[str, str]) -> dict[str, str]:
        for row_field, result_column in value.items():
            if not row_field.strip() or not result_column.strip():
                raise ValueError(
                    "sync.ai.lookups match field and result column names must not be blank."
                )
        return value

    @field_validator("columns")
    @classmethod
    def _validate_columns(cls, value: list[str]) -> list[str]:
        if any(not column.strip() for column in value):
            raise ValueError("sync.ai.lookups columns must not contain blank names.")
        if len(value) != len(set(value)):
            raise ValueError("sync.ai.lookups columns must not contain duplicates.")
        return value


def _format_keyword_path(schema: Any, path: str = "$") -> str | None:
    if not isinstance(schema, dict):
        return None
    if "format" in schema:
        return f"{path}.format"

    map_keys = {"$defs", "definitions", "properties", "patternProperties", "dependentSchemas"}
    list_keys = {"allOf", "anyOf", "oneOf", "prefixItems"}
    single_keys = {
        "additionalProperties",
        "contains",
        "else",
        "if",
        "items",
        "not",
        "propertyNames",
        "then",
        "unevaluatedItems",
        "unevaluatedProperties",
    }
    for key, child in schema.items():
        child_path = f"{path}.{key}"
        if key in map_keys and isinstance(child, dict):
            for name, subschema in child.items():
                found = _format_keyword_path(subschema, f"{child_path}.{name}")
                if found is not None:
                    return found
        elif key in list_keys and isinstance(child, list):
            for index, subschema in enumerate(child):
                found = _format_keyword_path(subschema, f"{child_path}[{index}]")
                if found is not None:
                    return found
        elif key in single_keys:
            found = _format_keyword_path(child, child_path)
            if found is not None:
                return found
    return None


class AiAuthConfig(BaseModel):
    """Secret reference for an AI provider."""

    model_config = ConfigDict(extra="forbid")

    api_key_env: str = Field(
        default="ANTHROPIC_API_KEY",
        min_length=1,
        pattern=r"^[A-Za-z_][A-Za-z0-9_]*$",
    )


class AiCompatibleProfileConfig(BaseModel):
    """Verified capabilities for one OpenAI-compatible endpoint."""

    model_config = ConfigDict(extra="forbid")

    strict_json_schema: bool = False


class AiBatchConfig(BaseModel):
    """Bounded operator controls for Anthropic Message Batches."""

    model_config = ConfigDict(extra="forbid")

    # Anthropic's hard limit is 100,000 requests. This is only drt's
    # per-batch operator bound; a later engine slice also enforces the
    # provider's serialized-byte limit.
    max_requests: int = Field(default=1000, gt=0, le=100_000)
    poll_interval: str = "60s"

    @field_validator("poll_interval")
    @classmethod
    def _validate_poll_interval(cls, value: str) -> str:
        parse_duration(value, field_name="sync.ai.batch.poll_interval")
        return value


class AiDeliverIfConfig(BaseModel):
    """Exact match against one required top-level per-row AI output property."""

    model_config = ConfigDict(extra="forbid")

    path: StrictStr = Field(min_length=1)
    equals: Any

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("sync.ai.deliver_if.path must not be blank.")
        return value

    @field_validator("equals")
    @classmethod
    def _validate_json_value(cls, value: Any) -> Any:
        try:
            json.dumps(value, allow_nan=False)
        except (TypeError, ValueError):
            raise ValueError("sync.ai.deliver_if.equals must be an exact JSON value.") from None
        return value


class AiContextBlock(BaseModel):
    """One literal, repository-owned static context block."""

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "oneOf": [
                {"required": ["text"], "not": {"required": ["file"]}},
                {"required": ["file"], "not": {"required": ["text"]}},
            ]
        },
    )

    name: StrictStr = Field(min_length=1, max_length=256)
    text: StrictStr | None = Field(default=None, min_length=1)
    file: StrictStr | None = Field(default=None, min_length=1)

    @model_validator(mode="before")
    @classmethod
    def _require_one_content_source(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        has_text = value.get("text") is not None
        has_file = value.get("file") is not None
        if has_text == has_file:
            raise ValueError("sync.ai.context blocks require exactly one of text or file.")
        return value

    @field_validator("text")
    @classmethod
    def _validate_literal_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if any(marker in value for marker in ("${", "{{", "{%", "{#")):
            raise ValueError(
                "sync.ai.context text must be literal static content, not an environment "
                "expression or Jinja template."
            )
        if value.lstrip().lower().startswith(("http://", "https://", "file://")):
            raise ValueError("sync.ai.context text must not be a remote resource reference.")
        try:
            context_text_info("context", value)
        except ValueError as exc:
            raise ValueError(str(exc).replace("name", "text", 1)) from None
        return value

    @field_validator("file")
    @classmethod
    def _validate_file_shape(cls, value: str | None) -> str | None:
        if value is None:
            return None
        _, normalized = _normalise_relative_path(value, field_name="context")
        return normalized


class NarrativeDeliveryConfig(BaseModel):
    """Explicit delivery target for a run-level narrative artifact."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["run_artifact"]
    path: StrictStr = Field(min_length=1, max_length=1024)

    @model_validator(mode="before")
    @classmethod
    def _reject_unsupported_delivery(cls, value: Any) -> Any:
        if isinstance(value, dict) and value.get("type") not in (None, "run_artifact"):
            raise ValueError(
                "sync.ai.narrative.delivery type is not supported yet; "
                "only run_artifact delivery is available."
            )
        return value

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str) -> str:
        _, normalized = _normalise_relative_path(
            value,
            field_name="narrative.delivery.path",
        )
        placeholders = _NARRATIVE_PATH_PLACEHOLDER_RE.findall(normalized)
        if any(name not in {"sync_name", "sync_run_id"} for name in placeholders):
            raise ValueError(
                "sync.ai.narrative.delivery.path may use only {sync_name} and {sync_run_id}."
            )
        if "sync_name" not in placeholders or "sync_run_id" not in placeholders:
            raise ValueError(
                "sync.ai.narrative.delivery.path must include both {sync_name} and "
                "{sync_run_id} for a run-scoped artifact."
            )
        if not normalized.lower().endswith(".json"):
            raise ValueError("sync.ai.narrative.delivery.path must name a .json artifact.")
        path_without_placeholders = _NARRATIVE_PATH_PLACEHOLDER_RE.sub("", normalized)
        if _NARRATIVE_CREDENTIAL_PATH_RE.search(path_without_placeholders):
            raise ValueError(
                "sync.ai.narrative.delivery.path must not contain credential-like path names."
            )
        return normalized


class AiNarrativeConfig(BaseModel):
    """Strict, configuration-only boundary for a run-level AI narrative."""

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "oneOf": [
                {
                    "required": ["prompt"],
                    "properties": {"prompt": {"type": "string"}},
                    "not": {"required": ["prompt_file"]},
                },
                {
                    "required": ["prompt_file"],
                    "properties": {"prompt_file": {"type": "string"}},
                    "not": {"required": ["prompt"]},
                },
            ]
        },
    )

    input: Literal["prepared_rows"] = "prepared_rows"
    prompt: str | None = Field(default=None, min_length=1)
    prompt_file: StrictStr | None = Field(default=None, min_length=1)
    output_schema: dict[str, Any]
    order_by: list[StrictStr] | None = Field(default=None, min_length=1, max_length=128)
    snapshot_key: StrictStr | None = Field(default=None, min_length=1)
    max_rows: StrictInt = Field(default=5000, gt=0, le=MAX_NARRATIVE_ROWS)
    max_chunks: StrictInt = Field(default=50, gt=0)
    max_calls: StrictInt = Field(default=51, gt=0)
    max_input_tokens: StrictInt = Field(default=100_000, gt=0)
    max_output_tokens: StrictInt = Field(default=512, gt=0)
    max_total_output_tokens: StrictInt = Field(default=25_600, gt=0)
    skip_unchanged: bool = False
    key: StrictStr = Field(min_length=1)
    on_error: Literal["skip"] = "skip"
    delivery: NarrativeDeliveryConfig | None = None
    _prompt_file_info: PromptFileInfo | None = PrivateAttr(default=None)

    @model_validator(mode="before")
    @classmethod
    def _require_one_prompt_source(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        if value.get("on_error") == "fail":
            raise ValueError(
                "sync.ai.narrative.on_error: fail is not supported yet; only skip is supported."
            )
        if value.get("input") not in (None, "prepared_rows"):
            raise ValueError(
                "sync.ai.narrative.input is not supported yet; only prepared_rows is available."
            )
        has_prompt = value.get("prompt") is not None
        has_prompt_file = value.get("prompt_file") is not None
        if has_prompt == has_prompt_file:
            raise ValueError("sync.ai.narrative requires exactly one of prompt or prompt_file.")
        return value

    @field_validator("prompt")
    @classmethod
    def _validate_prompt(cls, value: str | None) -> str | None:
        if value is None:
            return None
        try:
            validate_sandboxed_template_syntax(value)
        except ValueError as exc:
            raise ValueError(f"sync.ai.narrative.prompt: {exc}") from None
        return value

    @field_validator("prompt_file")
    @classmethod
    def _validate_prompt_file_shape(cls, value: str | None) -> str | None:
        if value is None:
            return None
        _, normalized = _normalise_relative_path(
            value,
            field_name="narrative.prompt_file",
        )
        return normalized

    @field_validator("output_schema")
    @classmethod
    def _validate_output_schema(cls, value: dict[str, Any]) -> dict[str, Any]:
        try:
            Draft202012Validator.check_schema(value)
        except Exception:
            raise ValueError(
                "sync.ai.narrative.output_schema must be a valid JSON Schema."
            ) from None
        if value.get("type") != "object":
            raise ValueError("sync.ai.narrative.output_schema must describe a JSON object.")
        format_path = _format_keyword_path(value)
        if format_path is not None:
            raise ValueError(
                "sync.ai.narrative.output_schema does not support 'format' constraints; "
                f"found {format_path}."
            )
        return value

    @field_validator("order_by")
    @classmethod
    def _validate_order_by(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        if any(not field.strip() for field in value):
            raise ValueError("sync.ai.narrative.order_by fields must not be blank.")
        if len(value) != len(set(value)):
            raise ValueError("sync.ai.narrative.order_by fields must be unique.")
        return value

    @field_validator("snapshot_key", "key")
    @classmethod
    def _validate_identity_field(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value.strip():
            raise ValueError("sync.ai.narrative identity fields must not be blank.")
        return value

    @model_validator(mode="after")
    def _validate_order_contract(self) -> AiNarrativeConfig:
        if self.order_by is None and self.snapshot_key is None:
            raise ValueError(
                "sync.ai.narrative requires order_by or snapshot_key for deterministic input."
            )
        if self.max_total_output_tokens < self.max_output_tokens:
            raise ValueError(
                "sync.ai.narrative.max_total_output_tokens must be at least max_output_tokens."
            )
        return self


class AiGroupSummaryDeliveryConfig(BaseModel):
    """The only delivery target supported by the first group-summary slice."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["run_artifact"]
    path: StrictStr = Field(min_length=1, max_length=1024)

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str) -> str:
        _, normalized = _normalise_relative_path(
            value,
            field_name="group_summary.delivery.path",
        )
        placeholders = _NARRATIVE_PATH_PLACEHOLDER_RE.findall(normalized)
        if any(name not in {"sync_name", "sync_run_id"} for name in placeholders):
            raise ValueError(
                "sync.ai.group_summary.delivery.path may use only {sync_name} and {sync_run_id}."
            )
        if "sync_name" not in placeholders or "sync_run_id" not in placeholders:
            raise ValueError(
                "sync.ai.group_summary.delivery.path must include both {sync_name} and "
                "{sync_run_id}."
            )
        if not normalized.lower().endswith(".json"):
            raise ValueError("sync.ai.group_summary.delivery.path must name a .json artifact.")
        path_without_placeholders = _NARRATIVE_PATH_PLACEHOLDER_RE.sub("", normalized)
        if _NARRATIVE_CREDENTIAL_PATH_RE.search(path_without_placeholders):
            raise ValueError(
                "sync.ai.group_summary.delivery.path must not contain credential-like path names."
            )
        return normalized


class AiConfig(BaseModel):
    """The provider-neutral, phase-one ``sync.ai`` configuration boundary."""

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "oneOf": [
                {
                    "required": ["prompt"],
                    "properties": {"prompt": {"type": "string"}},
                    "not": {"required": ["prompt_file"]},
                },
                {
                    "required": ["prompt_file"],
                    "properties": {"prompt_file": {"type": "string"}},
                    "not": {"required": ["prompt"]},
                },
            ]
        },
    )

    provider: Literal["anthropic", "gemini", "openai", "openai_compatible", "claude_code"] = (
        "anthropic"
    )
    mode: Literal["realtime", "batch"] = "realtime"
    # A failed row normally fails the sync / reaches the DLQ. The opt-in
    # degradation is deliberately realtime-only: async batch recovery has a
    # separate durable lifecycle and narrative execution is artifact-only.
    on_failure: Literal["error", "deliver_without_ai"] = Field(
        default="error",
        description=(
            "Row failure policy. deliver_without_ai is limited to slack, discord, teams, "
            "email_smtp, and twilio destinations with template-produced payloads."
        ),
    )
    model: str | None = Field(default=None, min_length=1)
    base_url: str | None = None
    allow_private_hosts: bool = False
    compatible_profile: AiCompatibleProfileConfig | None = None
    prompt: str | None = Field(default=None, min_length=1)
    prompt_file: StrictStr | None = Field(default=None, min_length=1)
    context: list[AiContextBlock] = Field(default_factory=list, max_length=MAX_CONTEXT_BLOCKS)
    lookups: list[AiLookupConfig] = Field(default_factory=list, max_length=32)
    output_schema: dict[str, Any]
    deliver_if: AiDeliverIfConfig | None = None
    output_columns: dict[str, StrictStr] = Field(default_factory=dict)
    include_ai: StrictBool = True
    narrative: AiNarrativeConfig | None = None
    # B1 group summaries are an alternative to the per-row AI call.  The
    # ordinary prompt/schema remain the single provider-neutral request
    # contract; these fields only change the input cardinality and delivery.
    group_by: list[StrictStr] | None = Field(default=None, min_length=1, max_length=32)
    max_groups: int = Field(default=100, gt=0, le=MAX_GROUP_SUMMARY_GROUPS)
    max_rows_per_group: int = Field(default=1000, gt=0, le=MAX_GROUP_SUMMARY_ROWS_PER_GROUP)
    max_group_input_bytes: int = Field(default=MAX_GROUP_SUMMARY_INPUT_BYTES, gt=0)
    max_total_output_tokens: int = Field(default=25_600, gt=0)
    group_summary_delivery: AiGroupSummaryDeliveryConfig | None = None
    # Group summaries are informational and always best effort.  This is
    # intentionally separate from sync.on_error, which still governs row and
    # destination failures.
    on_error: Literal["skip"] = "skip"
    max_rows: int = Field(default=1000, gt=0)
    max_input_tokens: int = Field(default=200_000, gt=0)
    skip_unchanged: bool = False
    key: str | None = Field(default=None, min_length=1)
    cache_ttl: str | None = None
    prompt_cache: bool = False
    concurrency: int = Field(default=4, gt=0, le=32)
    max_output_tokens: int = Field(default=1024, gt=0)
    # Claude Code does not use an API-key auth field. Anthropic and Gemini
    # receive their provider-specific default in the provider validator below.
    auth: AiAuthConfig | None = None
    enabled: bool | None = None
    acknowledge_experimental: bool | None = None
    binary: str | None = Field(default=None, min_length=1)
    effort: Literal["low", "medium", "high", "max"] | None = None
    max_budget_usd: float | None = Field(default=None, gt=0)
    timeout: str | None = Field(default=None, pattern=DURATION_JSON_PATTERN)
    env_passthrough: list[str] = Field(default_factory=list)
    batch: AiBatchConfig | None = None
    _prompt_file_info: PromptFileInfo | None = PrivateAttr(default=None)
    _context_info: tuple[ContextBlockInfo, ...] = PrivateAttr(default=())

    @field_validator("context")
    @classmethod
    def _validate_context_names(cls, value: list[AiContextBlock]) -> list[AiContextBlock]:
        names = [block.name for block in value]
        if len(names) != len(set(names)):
            raise ValueError("sync.ai.context block names must be unique.")
        return value

    @field_validator("lookups")
    @classmethod
    def _validate_lookup_names(cls, value: list[AiLookupConfig]) -> list[AiLookupConfig]:
        names = [lookup.name for lookup in value]
        if len(names) != len(set(names)):
            raise ValueError("sync.ai.lookups names must be unique.")
        return value

    @model_validator(mode="before")
    @classmethod
    def _require_one_prompt_source(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        has_prompt = value.get("prompt") is not None
        has_prompt_file = value.get("prompt_file") is not None
        if has_prompt == has_prompt_file:
            raise ValueError("sync.ai requires exactly one of prompt or prompt_file.")
        if value.get("group_by") is not None and value.get("on_error") == "fail":
            raise ValueError(
                "sync.ai.group_summary.on_error: fail is not supported yet; only skip is supported."
            )
        return value

    @model_validator(mode="before")
    @classmethod
    def _provider_auth_default(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        provider = value.get("provider", "anthropic")
        auth = value.get("auth")
        if provider == "openai_compatible" and auth is None:
            raise ValueError("sync.ai.auth.api_key_env is required for provider openai_compatible.")
        default_api_key_env = _PROVIDER_DEFAULT_API_KEY_ENVS.get(provider)
        if auth is None:
            if default_api_key_env is None:
                return value
            value = dict(value)
            value["auth"] = {"api_key_env": default_api_key_env}
        elif isinstance(auth, dict) and "api_key_env" not in auth:
            if provider == "openai_compatible":
                raise ValueError(
                    "sync.ai.auth.api_key_env is required for provider openai_compatible."
                )
            if default_api_key_env is not None:
                value = dict(value)
                value["auth"] = dict(auth)
                value["auth"]["api_key_env"] = default_api_key_env
        return value

    @field_validator("prompt")
    @classmethod
    def _validate_prompt(cls, value: str) -> str:
        try:
            validate_sandboxed_template_syntax(value)
        except ValueError as exc:
            raise ValueError(f"sync.ai.prompt: {exc}") from None
        return value

    @field_validator("prompt_file")
    @classmethod
    def _validate_prompt_file_shape(cls, value: str | None) -> str | None:
        if value is None:
            return None
        _, normalized = _normalise_relative_path(value)
        return normalized

    @field_validator("output_schema")
    @classmethod
    def _validate_output_schema(cls, value: dict[str, Any]) -> dict[str, Any]:
        try:
            Draft202012Validator.check_schema(value)
        except Exception:
            # jsonschema's exception can retain the entire authored schema in
            # its message/context. Config errors must stay bounded and secret-safe.
            raise ValueError("sync.ai.output_schema must be a valid JSON Schema.") from None
        if value.get("type") != "object":
            raise ValueError("sync.ai.output_schema must describe a JSON object.")
        format_path = _format_keyword_path(value)
        if format_path is not None:
            raise ValueError(
                f"sync.ai.output_schema does not support 'format' constraints; found {format_path}."
            )
        return value

    @field_validator("output_columns")
    @classmethod
    def _validate_output_columns(cls, value: dict[str, str]) -> dict[str, str]:
        for property_name, column_name in value.items():
            if not property_name.strip():
                raise ValueError("sync.ai.output_columns property names must not be blank.")
            if not column_name.strip():
                raise ValueError("sync.ai.output_columns destination columns must not be blank.")
        columns = list(value.values())
        if len(columns) != len({column.casefold() for column in columns}):
            raise ValueError("sync.ai.output_columns destination columns must be unique.")
        return value

    @field_validator("cache_ttl")
    @classmethod
    def _validate_cache_ttl(cls, value: str | None) -> str | None:
        if value is not None:
            parse_duration(value, field_name="sync.ai.cache_ttl")
        return value

    @field_validator("timeout")
    @classmethod
    def _validate_timeout(cls, value: str | None) -> str | None:
        if value is not None:
            parse_duration(value, field_name="sync.ai.timeout")
        return value

    @field_validator("env_passthrough")
    @classmethod
    def _validate_env_passthrough(cls, value: list[str]) -> list[str]:
        if any(not _ENV_NAME_RE.fullmatch(name) for name in value):
            raise ValueError(
                "sync.ai.env_passthrough must contain valid environment variable names."
            )
        if len(value) != len(set(value)):
            raise ValueError("sync.ai.env_passthrough must not contain duplicate names.")
        for name in value:
            if _SECRET_ENV_NAME_RE.search(name) and name not in _ALLOWED_ENV_PASSTHROUGH:
                raise ValueError(
                    "sync.ai.env_passthrough must not contain credential-like environment "
                    "variable names."
                )
            if name not in _ALLOWED_ENV_PASSTHROUGH:
                raise ValueError(
                    "sync.ai.env_passthrough contains a name outside the documented safe allowlist."
                )
        return value

    @model_validator(mode="after")
    def _validate_provider_config(self) -> AiConfig:
        validate_ai_on_failure_config(self)
        if self.group_by is not None:
            if any(not field.strip() for field in self.group_by):
                raise ValueError("sync.ai.group_by fields must not be blank.")
            if len(self.group_by) != len(set(self.group_by)):
                raise ValueError("sync.ai.group_by fields must be unique.")
            if self.mode == "batch":
                raise ValueError("sync.ai.group_by is not supported yet with sync.ai.mode: batch.")
            if self.narrative is not None:
                raise ValueError(
                    "sync.ai.group_by is not supported yet with sync.ai.narrative; "
                    "group summaries and run-level narratives are separate products."
                )
            if self.lookups:
                raise ValueError("sync.ai.group_by is not supported yet with sync.ai.lookups.")
            if self.deliver_if is not None or self.on_failure != "error":
                raise ValueError(
                    "sync.ai.group_by is not supported yet with deliver_if or degraded row "
                    "delivery policies."
                )
            if self.skip_unchanged:
                raise ValueError(
                    "sync.ai.group_by skip_unchanged is not supported yet; group cache and "
                    "replay delivery require a separate reviewed contract."
                )
            if self.output_columns:
                raise ValueError(
                    "sync.ai.group_by output_columns are not supported yet; use the "
                    "run-artifact delivery contract."
                )
            if self.group_summary_delivery is None:
                raise ValueError(
                    "sync.ai.group_by requires group_summary_delivery; summaries must have "
                    "an explicit replay-safe run-artifact target."
                )
            if self.provider in {"claude_code", "openai_compatible"}:
                raise ValueError(
                    f"sync.ai.group_by is not supported yet for provider {self.provider}: "
                    "bounded token/schema contracts are required."
                )
            if self.max_total_output_tokens < self.max_output_tokens:
                raise ValueError(
                    "sync.ai.max_total_output_tokens must be at least max_output_tokens."
                )
        elif self.group_summary_delivery is not None:
            raise ValueError("sync.ai.group_summary_delivery is valid only with sync.ai.group_by.")
        if self.narrative is not None:
            if self.provider == "claude_code":
                raise ValueError(
                    "sync.ai.narrative with provider 'claude_code' is not supported yet; "
                    "use an API-key provider (anthropic, openai, openai_compatible, or gemini)."
                )
            if self.skip_unchanged:
                raise ValueError(
                    "sync.ai.narrative.skip_unchanged is not supported yet; "
                    "narrative cache sidecars are a later ADR 0032 slice."
                )
            if self.on_failure != "error":
                raise ValueError(
                    "sync.ai.narrative cannot use on_failure: deliver_without_ai; "
                    "narrative failure policy is controlled by narrative.on_error."
                )
            if self.output_columns:
                raise ValueError(
                    "sync.ai.narrative cannot use sync.ai.output_columns; "
                    "destination-row narrative delivery is not supported yet."
                )
        if self.deliver_if is not None:
            properties = self.output_schema.get("properties")
            required = self.output_schema.get("required")
            if (
                not isinstance(properties, dict)
                or self.deliver_if.path not in properties
                or not isinstance(required, list)
                or self.deliver_if.path not in required
            ):
                raise ValueError(
                    "sync.ai.deliver_if.path must name a top-level property declared and "
                    "required in sync.ai.output_schema."
                )
            if self.narrative is not None:
                raise ValueError("sync.ai.deliver_if cannot be combined with sync.ai.narrative.")
            if not self.include_ai and self.deliver_if.path not in self.output_columns:
                raise ValueError(
                    "sync.ai.deliver_if requires include_ai: true or an output_columns mapping "
                    f"for {self.deliver_if.path!r}."
                )

        schema_properties = self.output_schema.get("properties", {})
        unknown_properties = sorted(set(self.output_columns) - set(schema_properties))
        if unknown_properties:
            raise ValueError(
                "sync.ai.output_columns may reference only output_schema.properties; "
                f"unknown property(s): {unknown_properties}."
            )
        for property_name in self.output_columns:
            if infer_ai_output_column_type(schema_properties[property_name]) is None:
                raise ValueError(
                    "sync.ai.output_columns property "
                    f"{property_name!r} must have one determinable JSON type: "
                    "a single scalar type, object, or array; mixed unions, $ref, "
                    "and mixed-type enum/const schemas are not supported."
                )
        if self.narrative is not None and self.mode != "realtime":
            raise ValueError(
                "sync.ai.narrative cannot be combined with sync.ai.mode: batch; "
                "narrative execution is realtime-only in the first slice."
            )
        if self.narrative is not None and self.provider == "openai_compatible":
            raise ValueError(
                "sync.ai.narrative with provider 'openai_compatible' is not supported yet; "
                "the endpoint cannot provide the verified token estimate narrative preflight "
                "requires."
            )
        if self.narrative is not None and self.provider == "gemini":
            raise ValueError(
                "sync.ai.narrative with provider 'gemini' is not supported yet; "
                "Gemini does not accept the bounded chunk schema keywords narrative uses."
            )
        if self.narrative is not None and self.provider in {"openai", "openai_compatible"}:
            _validate_openai_schema(self.narrative.output_schema)
        if self.lookups and self.mode == "batch":
            raise ValueError(
                "sync.ai.lookups are supported only with sync.ai.mode: realtime; "
                "batch mode is not implemented for A1."
            )
        if self.lookups and self.narrative is not None:
            raise ValueError(
                "sync.ai.lookups cannot be combined with sync.ai.narrative; "
                "A1 supports per-row AI only."
            )
        if self.lookups:
            properties = self.output_schema.get("properties", {})
            if isinstance(properties, dict) and "tools" in properties:
                raise ValueError(
                    "sync.ai.output_schema property 'tools' is reserved by AI lookups."
                )
            if any(lookup.use == "output" for lookup in self.lookups) and not self.include_ai:
                raise ValueError(
                    "sync.ai lookups with use: output require include_ai: true so values "
                    "can be delivered under row.ai.tools."
                )
        if self.mode == "batch":
            if self.provider != "anthropic":
                raise ValueError("sync.ai.mode: batch is supported only with provider: anthropic.")
            if self.batch is None:
                self.batch = AiBatchConfig()
        elif self.batch is not None:
            raise ValueError("sync.ai.batch is valid only when sync.ai.mode is 'batch'.")

        claude_fields = {
            "enabled",
            "acknowledge_experimental",
            "binary",
            "effort",
            "max_budget_usd",
            "timeout",
            "env_passthrough",
        }
        if self.provider == "claude_code":
            if (
                self.base_url is not None
                or self.allow_private_hosts
                or self.compatible_profile is not None
            ):
                raise ValueError(
                    "sync.ai.base_url, sync.ai.allow_private_hosts, and "
                    "sync.ai.compatible_profile are not valid for provider claude_code."
                )
            if self.enabled is not True:
                raise ValueError("sync.ai.enabled must be true for provider 'claude_code'.")
            if self.acknowledge_experimental is not True:
                raise ValueError(
                    "sync.ai.acknowledge_experimental must be true for provider 'claude_code'."
                )
            if self.binary is None:
                raise ValueError("sync.ai.binary is required for provider 'claude_code'.")
            if "concurrency" not in self.model_fields_set:
                self.concurrency = 1
            elif self.concurrency > 4:
                raise ValueError(
                    "sync.ai.concurrency must be at most 4 for provider 'claude_code'."
                )
            schema_bytes = len(
                json.dumps(
                    self.output_schema,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ).encode("utf-8")
            )
            if schema_bytes > MAX_CLAUDE_CODE_SCHEMA_BYTES:
                raise ValueError(
                    "sync.ai.output_schema is too large for Claude Code's inline --json-schema "
                    f"argument (maximum {MAX_CLAUDE_CODE_SCHEMA_BYTES // 1024} KiB)."
                )
            if "auth" in self.model_fields_set:
                raise ValueError("sync.ai.auth is only valid when provider is 'anthropic'.")
            if "prompt_cache" in self.model_fields_set:
                raise ValueError("sync.ai.prompt_cache is only valid when provider is 'anthropic'.")
            if "max_output_tokens" in self.model_fields_set:
                raise ValueError(
                    "sync.ai.max_output_tokens is only valid when provider is 'anthropic'."
                )
            self.auth = None
            return self

        used = claude_fields & self.model_fields_set
        if used:
            names = ", ".join(sorted(used))
            raise ValueError(f"sync.ai.{names} is only valid when provider is 'claude_code'.")
        if self.model is None:
            raise ValueError(f"sync.ai.model is required for provider '{self.provider}'.")
        if self.auth is None:
            raise ValueError(f"sync.ai.auth is required for provider '{self.provider}'.")

        if self.provider in {"anthropic", "gemini"}:
            if (
                self.base_url is not None
                or self.allow_private_hosts
                or self.compatible_profile is not None
            ):
                raise ValueError(
                    "sync.ai.base_url, sync.ai.allow_private_hosts, and "
                    "sync.ai.compatible_profile are only valid for OpenAI providers."
                )
            return self

        if self.provider == "openai" and self.compatible_profile is not None:
            raise ValueError(
                "sync.ai.compatible_profile is only valid for provider openai_compatible."
            )
        if self.provider == "openai" and self.allow_private_hosts:
            raise ValueError(
                "sync.ai.allow_private_hosts is only valid for provider openai_compatible."
            )
        if self.provider == "openai" and self.base_url not in {None, _OPENAI_BASE_URL}:
            raise ValueError(
                "sync.ai.base_url for provider openai must be exactly "
                f"{_OPENAI_BASE_URL}; use provider openai_compatible for a custom endpoint."
            )
        if self.provider == "openai_compatible" and self.auth.api_key_env == "OPENAI_API_KEY":
            raise ValueError(
                "sync.ai.auth.api_key_env for provider openai_compatible must be an explicit "
                "compatible-provider environment variable, not OPENAI_API_KEY."
            )
        if self.provider == "openai_compatible":
            if self.base_url is None:
                raise ValueError("sync.ai.base_url is required for provider openai_compatible.")
            if self.compatible_profile is None or not self.compatible_profile.strict_json_schema:
                raise ValueError(
                    "sync.ai.compatible_profile.strict_json_schema must be true for "
                    "provider openai_compatible; the endpoint's strict structured-output "
                    "capability is not assumed."
                )
        if self.base_url is not None:
            _validate_ai_base_url(
                self.base_url,
                allow_private_hosts=self.allow_private_hosts,
            )
        _validate_openai_schema(self.output_schema)
        return self

    @model_validator(mode="after")
    def _provider_default_auth(self) -> AiConfig:
        """Apply provider defaults and keep compatible credentials explicit."""
        if self.auth is None:
            return self
        if self.provider == "openai_compatible" and not self.auth.model_fields_set:
            raise ValueError("sync.ai.auth.api_key_env is required for provider openai_compatible.")
        default_api_key_env = {
            "anthropic": "ANTHROPIC_API_KEY",
            "gemini": "GEMINI_API_KEY",
            "openai": "OPENAI_API_KEY",
        }.get(self.provider)
        if default_api_key_env is not None and not self.auth.model_fields_set:
            self.auth = self.auth.model_copy(update={"api_key_env": default_api_key_env})
        return self


def validate_ai_on_failure_config(ai: AiConfig) -> None:
    """Reject AI output features that cannot be evaluated for degraded rows."""
    if ai.on_failure == "deliver_without_ai" and ai.deliver_if is not None:
        raise ValueError(
            "sync.ai.deliver_if cannot be combined with "
            "sync.ai.on_failure: deliver_without_ai; a failed AI call has no "
            "condition value to evaluate."
        )
    if ai.on_failure == "deliver_without_ai" and ai.output_columns:
        raise ValueError(
            "sync.ai.output_columns cannot be combined with "
            "sync.ai.on_failure: deliver_without_ai; degraded rows do not have "
            "safely renderable mapped output columns."
        )


def _validate_ai_base_url(value: str, *, allow_private_hosts: bool = False) -> None:
    """Validate an AI endpoint URL before any network operation."""
    try:
        parsed = urlsplit(value)
    except ValueError:
        raise ValueError("sync.ai.base_url must be a valid URL.") from None
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("sync.ai.base_url must use http(s) and include a hostname.")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("sync.ai.base_url must not contain URL userinfo.")
    if parsed.query or parsed.fragment:
        raise ValueError("sync.ai.base_url must not contain a query or fragment.")
    try:
        parsed.port
    except ValueError:
        raise ValueError("sync.ai.base_url must contain a valid port.") from None
    host = parsed.hostname.rstrip(".").lower()
    local_hosts = {"localhost", "127.0.0.1", "::1"}
    if host in local_hosts:
        if not allow_private_hosts:
            raise ValueError(
                "sync.ai.base_url points to a local host; set allow_private_hosts: true to opt in."
            )
        return
    if parsed.scheme != "https":
        raise ValueError("sync.ai.base_url must use https except for opted-in local hosts.")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        address = None
    if address is not None and (
        address.is_private
        or address.is_link_local
        or address.is_loopback
        or address.is_reserved
        or address.is_unspecified
        or address.is_multicast
    ):
        if not allow_private_hosts:
            raise ValueError(
                "sync.ai.base_url points to a private, local, or link-local address; "
                "set allow_private_hosts: true to opt in."
            )
    if host in {
        "metadata.google.internal",
        "metadata.google.com",
        "metadata",
        "instance-data.ec2.internal",
    }:
        raise ValueError("sync.ai.base_url points to a cloud-metadata address.")


_OPENAI_ALLOWED_SCHEMA_KEYS = {
    "$defs",
    "$ref",
    "additionalProperties",
    "anyOf",
    "description",
    "enum",
    "items",
    "properties",
    "required",
    "title",
    "type",
}
_OPENAI_FORBIDDEN_SCHEMA_KEYS = {
    "allOf",
    "not",
    "dependentRequired",
    "dependentSchemas",
    "if",
    "then",
    "else",
    "minLength",
    "maxLength",
    "pattern",
    "format",
    "minimum",
    "maximum",
    "multipleOf",
    "patternProperties",
    "minItems",
    "maxItems",
}


def _validate_openai_schema(schema: dict[str, Any]) -> None:
    """Reject schemas OpenAI strict structured outputs cannot honor."""
    enum_count = 0
    string_limit = 0
    property_count = 0
    type_names = {"array", "boolean", "integer", "null", "number", "object", "string"}

    def visit(node: Any, path: str, *, root: bool = False, depth: int = 1) -> None:
        nonlocal enum_count, property_count, string_limit
        if not isinstance(node, dict):
            raise ValueError(f"sync.ai.output_schema has an invalid schema node at {path}.")
        keys = set(node)
        forbidden = sorted(keys & _OPENAI_FORBIDDEN_SCHEMA_KEYS)
        unknown = sorted(keys - _OPENAI_ALLOWED_SCHEMA_KEYS)
        if forbidden or unknown:
            key = forbidden[0] if forbidden else unknown[0]
            raise ValueError(
                f"sync.ai.output_schema uses unsupported OpenAI strict-schema keyword {key!r}."
            )
        if root and node.get("type") != "object":
            raise ValueError("sync.ai.output_schema must have an object root for OpenAI.")
        if root and "anyOf" in node:
            raise ValueError("sync.ai.output_schema cannot use anyOf at the root for OpenAI.")
        if "enum" in node:
            enum = node["enum"]
            if not isinstance(enum, list) or not enum:
                raise ValueError("sync.ai.output_schema enum values must be a non-empty list.")
            enum_count += len(enum)
            string_limit += sum(len(item) for item in enum if isinstance(item, str))
            if enum_count > 1000:
                raise ValueError("sync.ai.output_schema has too many enum values for OpenAI.")
            if len(enum) > 250 and all(isinstance(item, str) for item in enum):
                if sum(len(item) for item in enum) > 15_000:
                    raise ValueError("sync.ai.output_schema string enum is too large for OpenAI.")
        types = node.get("type")
        if types is not None and not (
            isinstance(types, str)
            or (isinstance(types, list) and all(isinstance(item, str) for item in types) and types)
        ):
            raise ValueError(f"sync.ai.output_schema has an invalid type at {path}.")
        if isinstance(types, str) and types not in type_names:
            raise ValueError(f"sync.ai.output_schema has an invalid type at {path}.")
        if isinstance(types, list) and any(item not in type_names for item in types):
            raise ValueError(f"sync.ai.output_schema has an invalid type at {path}.")
        if types == "object" or (isinstance(types, list) and "object" in types):
            if depth > 10:
                raise ValueError("sync.ai.output_schema exceeds OpenAI's nesting limit.")
            properties = node.get("properties", {})
            required = node.get("required")
            if not isinstance(properties, dict):
                raise ValueError(f"sync.ai.output_schema properties must be an object at {path}.")
            if node.get("additionalProperties") is not False:
                raise ValueError(
                    "sync.ai.output_schema must set additionalProperties: false on every object."
                )
            if not isinstance(required, list) or set(required) != set(properties):
                raise ValueError(
                    "sync.ai.output_schema must mark every object property as required."
                )
            for name, child in properties.items():
                if not isinstance(name, str):
                    raise ValueError(
                        f"sync.ai.output_schema property names must be strings at {path}."
                    )
                property_count += 1
                string_limit += len(name)
                if property_count > 5_000:
                    raise ValueError(
                        "sync.ai.output_schema has too many object properties for OpenAI."
                    )
                visit(child, f"{path}.properties.{name}", depth=depth + 1)
        elif "properties" in node or "required" in node or "additionalProperties" in node:
            raise ValueError(
                f"sync.ai.output_schema has object keywords on a non-object at {path}."
            )
        if "items" in node:
            visit(node["items"], f"{path}.items")
        if "anyOf" in node:
            branches = node["anyOf"]
            if not isinstance(branches, list) or not branches:
                raise ValueError(f"sync.ai.output_schema anyOf must be a non-empty list at {path}.")
            for index, child in enumerate(branches):
                visit(child, f"{path}.anyOf[{index}]", depth=depth)
        definitions = node.get("$defs", {})
        if not isinstance(definitions, dict):
            raise ValueError(f"sync.ai.output_schema $defs must be an object at {path}.")
        for name, child in definitions.items():
            if not isinstance(name, str):
                raise ValueError(
                    f"sync.ai.output_schema definition names must be strings at {path}."
                )
            string_limit += len(name)
            visit(child, f"{path}.$defs.{name}", depth=depth)

    visit(schema, "$", root=True)
    if string_limit > 120_000:
        raise ValueError("sync.ai.output_schema string content is too large for OpenAI.")
