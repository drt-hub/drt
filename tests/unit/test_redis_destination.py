"""Unit coverage for the standalone Redis cache destination."""

from __future__ import annotations

import builtins
import json
import sys
import types
from typing import Any

import pytest

from drt.config.models import RedisDestinationConfig, SyncConfig, SyncOptions
from drt.destinations import redis as redis_destination
from drt.destinations.redis import RedisDestination


class FakePipeline:
    def __init__(self, client: FakeRedis) -> None:
        self.client = client
        self.commands: list[tuple[str, Any]] = []

    def hset(self, key: str, *, mapping: dict[str, str]) -> None:
        self.commands.append(("hset", (key, mapping)))

    def expire(self, key: str, seconds: int) -> None:
        self.commands.append(("expire", (key, seconds)))

    def persist(self, key: str) -> None:
        self.commands.append(("persist", key))

    def execute(self) -> list[int]:
        results: list[int] = []
        for command, args in self.commands:
            if command == "hset":
                self.client.hset(args[0], mapping=args[1])
                results.append(0)
            elif command == "expire":
                self.client.expire(*args)
                results.append(1)
            else:
                self.client.persist(args)
                results.append(0)
        return results


class FakeRedis:
    def __init__(self) -> None:
        self.json_writes: list[tuple[str, str, int | None]] = []
        self.hash_writes: list[tuple[str, dict[str, str]]] = []
        self.expirations: list[tuple[str, int]] = []
        self.persists: list[str] = []
        self.values: dict[str, str | dict[str, str]] = {}
        self.closed = False

    def set(self, key: str, value: str, *, ex: int | None = None) -> None:
        self.json_writes.append((key, value, ex))
        self.values[key] = value

    def hset(self, key: str, *, mapping: dict[str, str]) -> None:
        value = self.values.get(key)
        if value is not None and not isinstance(value, dict):
            raise RuntimeError("WRONGTYPE Operation against a key holding the wrong kind of value")
        fields = {} if value is None else value
        fields.update(mapping)
        self.values[key] = fields
        self.hash_writes.append((key, mapping))

    def expire(self, key: str, seconds: int) -> None:
        self.expirations.append((key, seconds))

    def persist(self, key: str) -> None:
        self.persists.append(key)

    def type(self, key: str) -> str:
        value = self.values.get(key)
        if value is None:
            return "none"
        return "hash" if isinstance(value, dict) else "string"

    def pipeline(self, *, transaction: bool) -> FakePipeline:
        assert transaction is True
        return FakePipeline(self)

    def close(self) -> None:
        self.closed = True


def _config(**overrides: Any) -> RedisDestinationConfig:
    values: dict[str, Any] = {
        "type": "redis",
        "url_env": "REDIS_URL",
        "key_template": "feature:{{ user_id }}",
    }
    values.update(overrides)
    return RedisDestinationConfig(**values)


def _factory(client: FakeRedis, captured: dict[str, Any]):
    def build(url: str, **kwargs: Any) -> FakeRedis:
        captured.update(url=url, kwargs=kwargs)
        return client

    return build


def test_json_upsert_renders_key_and_ttl(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    client = FakeRedis()
    captured: dict[str, Any] = {}
    destination = RedisDestination(_factory(client, captured))

    result = destination.load(
        [{"user_id": "u1", "score": 0.8}],
        _config(value_format="json", ttl_seconds=60),
        SyncOptions(),
    )

    assert result.success == 1
    assert result.failed == 0
    assert captured["url"] == "redis://localhost:6379/0"
    assert captured["kwargs"] == {"decode_responses": True}
    assert client.json_writes == [("feature:u1", '{"user_id":"u1","score":0.8}', 60)]


def test_hash_upsert_serializes_values_and_applies_ttl_atomically(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", "rediss://localhost:6379/0")
    client = FakeRedis()
    captured: dict[str, Any] = {}
    destination = RedisDestination(_factory(client, captured))

    result = destination.load(
        [{"user_id": "u1", "active": True, "profile": {"tier": "gold"}}],
        _config(value_format="hash", ttl_seconds=120),
        SyncOptions(),
    )

    assert result.success == 1
    assert captured["url"].startswith("rediss://")
    assert client.hash_writes == [
        (
            "feature:u1",
            {"user_id": "u1", "active": "true", "profile": '{"tier":"gold"}'},
        )
    ]
    assert client.expirations == [("feature:u1", 120)]


def test_hash_upsert_preserves_stale_fields_and_refreshes_ttl(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    client = FakeRedis()
    client.values["feature:u1"] = {"stale": "keep", "score": "old"}

    result = RedisDestination(_factory(client, {})).load(
        [{"user_id": "u1", "score": 4}],
        _config(value_format="hash", ttl_seconds=120),
        SyncOptions(),
    )

    assert result.success == 1
    assert client.values["feature:u1"] == {"stale": "keep", "score": "4", "user_id": "u1"}
    assert client.expirations == [("feature:u1", 120)]


def test_hash_upsert_without_ttl_and_value_serialization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    client = FakeRedis()

    result = RedisDestination(_factory(client, {})).load(
        [
            {
                "user_id": "u1",
                "text": "value",
                "bytes": b"\xff",
                "missing": None,
                "active": False,
                "count": 3,
                "profile": {"tier": "gold"},
            }
        ],
        _config(value_format="hash"),
        SyncOptions(),
    )

    assert result.success == 1
    assert client.hash_writes == [
        (
            "feature:u1",
            {
                "user_id": "u1",
                "text": "value",
                "bytes": "\ufffd",
                "missing": "null",
                "active": "false",
                "count": "3",
                "profile": '{"tier":"gold"}',
            },
        )
    ]
    assert client.expirations == []
    assert client.persists == ["feature:u1"]


def test_hash_upsert_does_not_treat_a_false_persist_reply_as_row_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PERSIST returns 0 when the key is already persistent, which is success."""
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")

    class AlreadyPersistentPipeline(FakePipeline):
        def execute(self) -> list[int]:
            super().execute()
            return [1, 0]

    class AlreadyPersistentRedis(FakeRedis):
        def pipeline(self, *, transaction: bool) -> AlreadyPersistentPipeline:
            assert transaction is True
            return AlreadyPersistentPipeline(self)

    result = RedisDestination(_factory(AlreadyPersistentRedis(), {})).load(
        [{"user_id": "u1", "score": 1}],
        _config(value_format="hash"),
        SyncOptions(),
    )

    assert result.success == 1
    assert result.failed == 0


def test_type_mismatch_is_a_safe_row_failure_and_preserves_existing_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    client = FakeRedis()
    client.values["feature:u1"] = "existing-string"

    result = RedisDestination(_factory(client, {})).load(
        [{"user_id": "u1", "score": 4}],
        _config(value_format="hash", ttl_seconds=120),
        SyncOptions(on_error="skip"),
    )

    assert result.success == 0
    assert result.failed == 1
    assert result.row_errors[0].error_message == "Redis row write failed"
    assert client.values["feature:u1"] == "existing-string"
    assert client.hash_writes == []
    assert client.expirations == []


def test_json_does_not_replace_an_existing_hash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    client = FakeRedis()
    client.values["feature:u1"] = {"existing": "field"}

    result = RedisDestination(_factory(client, {})).load(
        [{"user_id": "u1"}],
        _config(value_format="json"),
        SyncOptions(),
    )

    assert result.failed == 1
    assert client.values["feature:u1"] == {"existing": "field"}


def test_key_type_bytes_response_is_supported(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")

    class BytesTypeRedis(FakeRedis):
        def type(self, key: str) -> bytes:
            return super().type(key).encode("ascii")

    client = BytesTypeRedis()
    result = RedisDestination(_factory(client, {})).load(
        [{"user_id": "u1"}],
        _config(value_format="json"),
        SyncOptions(),
    )

    assert result.success == 1


def test_row_failure_does_not_expose_record_or_driver_text(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://user:password@example.invalid/0")

    class FailingRedis(FakeRedis):
        def set(self, key: str, value: str, *, ex: int | None = None) -> None:
            raise RuntimeError("secret-value redis://user:password@example.invalid")

    client = FailingRedis()
    destination = RedisDestination(_factory(client, {}))
    result = destination.load(
        [{"user_id": "private-user", "secret": "private-value"}],
        _config(),
        SyncOptions(on_error="skip"),
    )

    assert result.success == 0
    assert result.failed == 1
    assert result.row_errors[0].record_preview == "row 0"
    assert result.row_errors[0].error_message == "Redis row write failed"
    assert "private-user" not in repr(result)
    assert "private-value" not in repr(result)
    assert "password" not in repr(result)


def test_fail_mode_marks_later_rows_unattempted(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")

    class FailingRedis(FakeRedis):
        def set(self, key: str, value: str, *, ex: int | None = None) -> None:
            raise RuntimeError("driver detail")

    destination = RedisDestination(_factory(FailingRedis(), {}))
    result = destination.load(
        [{"user_id": "u1"}, {"user_id": "u2"}],
        _config(),
        SyncOptions(on_error="fail"),
    )

    assert result.failed == 1
    assert result.skipped == 1
    assert result.unattempted == [1]


def test_hash_pipeline_failure_is_recorded_without_driver_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")

    class FailingPipeline(FakePipeline):
        def execute(self) -> list[int]:
            raise RuntimeError("redis://user:password@example.invalid secret")

    class FailingRedis(FakeRedis):
        def pipeline(self, *, transaction: bool) -> FailingPipeline:
            assert transaction is True
            return FailingPipeline(self)

    result = RedisDestination(_factory(FailingRedis(), {})).load(
        [{"user_id": "private-user", "secret": "private-value"}],
        _config(value_format="hash", ttl_seconds=60),
        SyncOptions(),
    )

    assert result.failed == 1
    assert result.row_errors[0].error_message == "Redis row write failed"
    assert "private-value" not in repr(result)
    assert "password" not in repr(result)


def test_empty_batch_does_not_initialize_client(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")

    def fail_if_called(*args: Any, **kwargs: Any) -> FakeRedis:
        raise AssertionError("empty batches must not initialize Redis")

    result = RedisDestination(fail_if_called).load([], _config(), SyncOptions())

    assert result.success == 0
    assert result.failed == 0


@pytest.mark.parametrize(
    ("record", "key_template"),
    [
        ({}, "{{ user_id }}"),
        ({"user_id": None}, "{{ user_id }}"),
        ({"user_id": None}, "{{ row.user_id }}"),
        ({"user_id": "   "}, "{{ user_id }}"),
    ],
)
def test_invalid_rendered_key_is_a_safe_row_failure(
    monkeypatch: pytest.MonkeyPatch, record: dict[str, Any], key_template: str
) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")

    result = RedisDestination(_factory(FakeRedis(), {})).load(
        [record],
        _config(key_template=key_template),
        SyncOptions(),
    )

    assert result.success == 0
    assert result.failed == 1
    assert result.row_errors[0].error_message == "Redis row write failed"


def test_cached_client_is_reused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    client = FakeRedis()
    calls = 0

    def factory(url: str, **kwargs: Any) -> FakeRedis:
        nonlocal calls
        calls += 1
        return client

    destination = RedisDestination(factory)
    destination.load([{"user_id": "u1"}], _config(), SyncOptions())
    destination.load([{"user_id": "u2"}], _config(), SyncOptions())

    assert calls == 1


def test_connection_setting_resolution_failure_is_safe(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail_resolve(value: str | None, env_var: str | None) -> str | None:
        raise RuntimeError("secret provider details")

    monkeypatch.setattr(redis_destination, "resolve_env", fail_resolve)

    with pytest.raises(ValueError, match="could not resolve"):
        RedisDestination(_factory(FakeRedis(), {})).load(
            [{"user_id": "u1"}], _config(), SyncOptions()
        )


def test_missing_url_is_rejected_safely(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(redis_destination, "resolve_env", lambda value, env_var: None)

    with pytest.raises(ValueError, match="non-empty URL"):
        RedisDestination(_factory(FakeRedis(), {})).load(
            [{"user_id": "u1"}], _config(), SyncOptions()
        )


def test_url_parser_failure_is_redacted(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")

    def fail_parse(url: str) -> Any:
        raise ValueError("redis://secret-host")

    monkeypatch.setattr(redis_destination, "urlparse", fail_parse)

    with pytest.raises(ValueError, match="URL is invalid") as exc_info:
        RedisDestination(_factory(FakeRedis(), {})).load(
            [{"user_id": "u1"}], _config(), SyncOptions()
        )

    assert "secret-host" not in str(exc_info.value)


def test_production_client_import_path_uses_redis_factory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    client = FakeRedis()
    captured: dict[str, Any] = {}

    class Redis:
        @staticmethod
        def from_url(url: str, **kwargs: Any) -> FakeRedis:
            captured.update(url=url, kwargs=kwargs)
            return client

    monkeypatch.setitem(sys.modules, "redis", types.SimpleNamespace(Redis=Redis))
    result = RedisDestination().load([{"user_id": "u1"}], _config(), SyncOptions())

    assert result.success == 1
    assert captured == {"url": "redis://localhost:6379/0", "kwargs": {"decode_responses": True}}


def test_missing_redis_extra_is_reported_as_import_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    real_import = builtins.__import__

    def missing_redis(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "redis":
            raise ImportError("redis is not installed")
        return real_import(name, *args, **kwargs)

    monkeypatch.delitem(sys.modules, "redis", raising=False)
    monkeypatch.setattr(builtins, "__import__", missing_redis)

    with pytest.raises(ImportError, match="optional redis dependency"):
        RedisDestination().load([{"user_id": "u1"}], _config(), SyncOptions())


def test_client_factory_failure_is_redacted(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://user:password@example.invalid/0")

    def fail_factory(url: str, **kwargs: Any) -> FakeRedis:
        raise RuntimeError(f"could not connect to {url} with {kwargs}")

    with pytest.raises(ValueError, match="could not initialize") as exc_info:
        RedisDestination(fail_factory).load([{"user_id": "u1"}], _config(), SyncOptions())

    assert "password" not in str(exc_info.value)
    assert "example.invalid" not in str(exc_info.value)


def test_invalid_url_scheme_is_rejected_without_initializing_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", "https://example.invalid/0")

    with pytest.raises(ValueError, match="redis://"):
        RedisDestination(_factory(FakeRedis(), {})).load(
            [{"user_id": "u1"}], _config(), SyncOptions()
        )


def test_reset_write_state_swallows_close_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")

    class FailingCloseRedis(FakeRedis):
        def close(self) -> None:
            raise RuntimeError("driver detail")

    destination = RedisDestination(_factory(FailingCloseRedis(), {}))
    destination.load([{"user_id": "u1"}], _config(), SyncOptions())

    destination.reset_write_state(_config(), SyncOptions())
    assert destination._client is None


def test_reset_write_state_without_a_client_is_a_noop() -> None:
    RedisDestination().reset_write_state(_config(), SyncOptions())


def test_credentials_are_resolved_without_being_put_in_the_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("REDIS_USERNAME", "cache-user")
    monkeypatch.setenv("REDIS_PASSWORD", "cache-password")
    client = FakeRedis()
    captured: dict[str, Any] = {}

    RedisDestination(_factory(client, captured)).load(
        [{"user_id": "u1"}],
        _config(username_env="REDIS_USERNAME", password_env="REDIS_PASSWORD"),
        SyncOptions(),
    )

    assert captured["url"] == "redis://localhost:6379/0"
    assert captured["kwargs"] == {
        "decode_responses": True,
        "username": "cache-user",
        "password": "cache-password",
    }


@pytest.mark.parametrize("value_field", ["value_format", "value_mode", "format"])
def test_value_format_aliases_are_supported(value_field: str) -> None:
    config = RedisDestinationConfig(
        type="redis",
        url_env="REDIS_URL",
        key_template="key:{{ id }}",
        **{value_field: "hash"},
    )
    assert config.value_format == "hash"


@pytest.mark.parametrize("mode", ["replace", "mirror"])
def test_advanced_sync_modes_are_rejected_during_config_validation(mode: str) -> None:
    with pytest.raises(ValueError, match="upsert writes only"):
        SyncConfig.model_validate(
            {
                "name": "cache_sync",
                "model": "select 1",
                "destination": {
                    "type": "redis",
                    "url_env": "REDIS_URL",
                    "key_template": "key:{{ id }}",
                },
                "sync": {"mode": mode},
            }
        )


def test_cluster_mode_is_rejected_during_destination_validation() -> None:
    with pytest.raises(ValueError, match="cluster mode is not supported"):
        RedisDestinationConfig(
            type="redis",
            url_env="REDIS_URL",
            key_template="key:{{ id }}",
            cluster=True,
        )


def test_json_is_valid_for_the_written_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    client = FakeRedis()
    RedisDestination(_factory(client, {})).load(
        [{"user_id": "u1", "score": 1}], _config(), SyncOptions()
    )
    assert json.loads(client.json_writes[0][1]) == {"user_id": "u1", "score": 1}
