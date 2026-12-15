"""Configuration for the phase-one declarative AI enrichment step."""

from __future__ import annotations

import json
import re
from typing import Any, Literal

from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from drt.config.duration import DURATION_JSON_PATTERN, parse_duration
from drt.templates.renderer import validate_sandboxed_template_syntax

MAX_CLAUDE_CODE_SCHEMA_BYTES = 64 * 1024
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

    api_key_env: str = Field(default="ANTHROPIC_API_KEY", min_length=1)


class AiConfig(BaseModel):
    """The provider-neutral, phase-one ``sync.ai`` configuration boundary."""

    model_config = ConfigDict(extra="forbid")

    provider: Literal["anthropic", "gemini", "claude_code"] = "anthropic"
    mode: Literal["realtime"] = "realtime"
    model: str | None = Field(default=None, min_length=1)
    prompt: str = Field(min_length=1)
    output_schema: dict[str, Any]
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

    @field_validator("prompt")
    @classmethod
    def _validate_prompt(cls, value: str) -> str:
        try:
            validate_sandboxed_template_syntax(value)
        except ValueError as exc:
            raise ValueError(f"sync.ai.prompt: {exc}") from None
        return value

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
    def _validate_provider_boundary(self) -> AiConfig:
        claude_fields = {
            "enabled",
            "acknowledge_experimental",
            "binary",
            "effort",
            "max_budget_usd",
            "timeout",
            "env_passthrough",
        }
        if self.provider in {"anthropic", "gemini"}:
            if self.model is None:
                raise ValueError(f"sync.ai.model is required for provider '{self.provider}'.")
            used = claude_fields & self.model_fields_set
            if used:
                names = ", ".join(sorted(used))
                raise ValueError(f"sync.ai.{names} is only valid when provider is 'claude_code'.")
            if self.auth is None:
                default_env = "GEMINI_API_KEY" if self.provider == "gemini" else "ANTHROPIC_API_KEY"
                self.auth = AiAuthConfig(api_key_env=default_env)
            return self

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
            raise ValueError("sync.ai.concurrency must be at most 4 for provider 'claude_code'.")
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
        # Keep the experimental provider free of API-key defaults. Its
        # credentials, if any, are intentionally handled only by Claude Code.
        self.auth = None
        return self
