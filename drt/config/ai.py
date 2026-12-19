"""Configuration for the phase-one declarative AI enrichment step."""

from __future__ import annotations

from typing import Any, Literal

from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from drt.config.duration import parse_duration
from drt.templates.renderer import validate_sandboxed_template_syntax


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


class AiConfig(BaseModel):
    """The provider-neutral, phase-one ``sync.ai`` configuration boundary."""

    model_config = ConfigDict(extra="forbid")

    provider: Literal["anthropic", "gemini"] = "anthropic"
    mode: Literal["realtime", "batch"] = "realtime"
    model: str = Field(min_length=1)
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
    auth: AiAuthConfig = Field(default_factory=AiAuthConfig)
    batch: AiBatchConfig | None = None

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

    @model_validator(mode="after")
    def _provider_default_auth(self) -> AiConfig:
        """Give Gemini its provider-specific key default without changing auth shape."""
        if self.provider == "gemini" and not self.auth.model_fields_set:
            self.auth = self.auth.model_copy(update={"api_key_env": "GEMINI_API_KEY"})
        if self.mode == "batch":
            if self.provider != "anthropic":
                raise ValueError("sync.ai.mode: batch is supported only with provider: anthropic.")
            if self.batch is None:
                self.batch = AiBatchConfig()
        elif self.batch is not None:
            raise ValueError("sync.ai.batch is valid only when sync.ai.mode is 'batch'.")
        return self
