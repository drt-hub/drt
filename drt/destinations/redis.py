"""Redis destination for online feature and cache serving.

Each source row is written to exactly one key.  The destination deliberately
has no delete, replace, mirror, or cluster behavior in this first version.
The Redis client is imported lazily because it is an optional connector extra.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any
from urllib.parse import urlparse

from jinja2 import Template

from drt.config.credentials import resolve_env
from drt.config.models import DestinationConfig, RedisDestinationConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.destinations.row_errors import record_row_error


class RedisDestination:
    """Upsert one Redis key per source row."""

    def __init__(self, client_factory: Callable[..., Any] | None = None) -> None:
        # A test seam that also avoids importing the optional client in unit
        # tests. The registry constructs the production path without a factory.
        self._client_factory = client_factory
        self._client: Any = None

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, RedisDestinationConfig)
        if not records:
            return SyncResult()

        client = self._get_client(config)
        template = Template(config.key_template)
        result = SyncResult()

        for index, record in enumerate(records):
            try:
                key = self._render_key(template, record)
                if not key:
                    raise ValueError("empty key")
                if config.value_format == "hash":
                    self._write_hash(client, key, record, config.ttl_seconds)
                else:
                    self._write_json(client, key, record, config.ttl_seconds)
            except Exception:
                # Driver exceptions can contain URLs, credentials, or server
                # details, and record previews would expose source values.
                # Keep the public failure deliberately content-free.
                record_row_error(
                    result,
                    index,
                    f"row {index}",
                    RuntimeError("Redis row write failed"),
                    error_message="Redis row write failed",
                )
                if sync_options.on_error == "fail":
                    for unattempted in range(index + 1, len(records)):
                        result.skipped += 1
                        result.unattempted.append(unattempted)
                    break
                continue
            result.success += 1

        return result

    def reset_write_state(
        self,
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> None:
        """Close the client when a caller reuses this destination instance."""
        del config, sync_options
        client = self._client
        self._client = None
        close = getattr(client, "close", None)
        if callable(close):
            try:
                close()
            except Exception:
                # Closing is best effort; never surface driver text that could
                # contain connection details after a sync has already ended.
                pass

    def _get_client(self, config: RedisDestinationConfig) -> Any:
        if self._client is not None:
            return self._client

        try:
            url = resolve_env(None, config.url_env)
            username = resolve_env(None, config.username_env)
            password = resolve_env(None, config.password_env)
        except Exception:
            raise ValueError("Redis destination could not resolve connection settings.") from None
        if not url:
            raise ValueError(
                f"Redis destination url_env must resolve to a non-empty URL "
                f"(set {config.url_env!r})."
            )
        try:
            scheme = urlparse(url).scheme.lower()
        except Exception:
            raise ValueError("Redis destination URL is invalid.") from None
        if scheme not in {"redis", "rediss"}:
            raise ValueError("Redis destination URL must use redis:// or rediss://.")

        kwargs: dict[str, Any] = {"decode_responses": True}
        if username is not None:
            kwargs["username"] = username
        if password is not None:
            kwargs["password"] = password

        try:
            if self._client_factory is not None:
                client = self._client_factory(url, **kwargs)
            else:
                try:
                    import redis
                except ImportError as exc:
                    raise ImportError(
                        "Redis destination requires the optional redis dependency; "
                        "install drt-core[redis]."
                    ) from exc
                client = redis.Redis.from_url(url, **kwargs)
        except ImportError:
            raise
        except Exception:
            # Do not let a client/parser exception echo the resolved URL or
            # credentials into a CLI error.
            raise ValueError("Redis destination could not initialize its client.") from None

        self._client = client
        return client

    @staticmethod
    def _render_key(template: Template, record: dict[str, Any]) -> str:
        context = dict(record)
        context["row"] = record
        return template.render(context).strip()

    @staticmethod
    def _write_json(client: Any, key: str, record: dict[str, Any], ttl_seconds: int | None) -> None:
        _ensure_key_type(client, key, "string")
        value = json.dumps(record, default=str, separators=(",", ":"))
        if ttl_seconds is None:
            client.set(key, value)
        else:
            client.set(key, value, ex=ttl_seconds)

    @staticmethod
    def _write_hash(
        client: Any,
        key: str,
        record: dict[str, Any],
        ttl_seconds: int | None,
    ) -> None:
        _ensure_key_type(client, key, "hash")
        mapping = {str(field): _hash_value(value) for field, value in record.items()}
        if ttl_seconds is None:
            client.hset(key, mapping=mapping)
            return

        pipeline = client.pipeline(transaction=True)
        pipeline.hset(key, mapping=mapping)
        pipeline.expire(key, ttl_seconds)
        pipeline.execute()


def _ensure_key_type(client: Any, key: str, expected: str) -> None:
    """Refuse to replace a key whose Redis type does not match the format."""
    actual = client.type(key)
    if isinstance(actual, bytes):
        actual = actual.decode("ascii", errors="replace")
    if actual not in (None, "none", expected):
        raise TypeError("Redis key has an incompatible type")


def _hash_value(value: Any) -> str:
    """Convert a row value into a stable Redis hash string without logging it."""
    if isinstance(value, str):
        return value
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    return json.dumps(value, default=str, separators=(",", ":"))
