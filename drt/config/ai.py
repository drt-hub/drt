"""Configuration for the phase-one declarative AI enrichment step."""

from __future__ import annotations

from typing import Any, Literal

from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict, Field, field_validator

from drt.config.duration import parse_duration
from drt.templates.renderer import validate_sandboxed_template_syntax


class AiAuthConfig(BaseModel):
    """Secret reference for an AI provider."""

    model_config = ConfigDict(extra="forbid")

    api_key_env: str = Field(default="ANTHROPIC_API_KEY", min_length=1)


class AiConfig(BaseModel):
    """The provider-neutral, phase-one ``sync.ai`` configuration boundary."""

    model_config = ConfigDict(extra="forbid")

    provider: Literal["anthropic"] = "anthropic"
    mode: Literal["realtime"] = "realtime"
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
        return value

    @field_validator("cache_ttl")
    @classmethod
    def _validate_cache_ttl(cls, value: str | None) -> str | None:
        if value is not None:
            parse_duration(value, field_name="sync.ai.cache_ttl")
        return value
