"""Unit coverage for the standalone Redis cache destination."""

from __future__ import annotations

import json
from typing import Any

import pytest

from drt.config.models import RedisDestinationConfig, SyncConfig, SyncOptions
from drt.destinations.redis import RedisDestination


class FakePipeline:
    def __init__(self, client: FakeRedis) -> None:
        self.client = client
        self.commands: list[tuple[str, Any]] = []

    def hset(self, key: str, *, mapping: dict[str, str]) -> None:
        self.commands.append(("hset", (key, mapping)))

    def expire(self, key: str, seconds: int) -> None:
        self.commands.append(("expire", (key, seconds)))

    def execute(self) -> list[bool]:
        for command, args in self.commands:
            if command == "hset":
                self.client.hset(args[0], mapping=args[1])
            else:
                self.client.expire(*args)
        return [True] * len(self.commands)


class FakeRedis:
    def __init__(self) -> None:
        self.json_writes: list[tuple[str, str, int | None]] = []
        self.hash_writes: list[tuple[str, dict[str, str]]] = []
        self.expirations: list[tuple[str, int]] = []
        self.closed = False

    def set(self, key: str, value: str, *, ex: int | None = None) -> None:
        self.json_writes.append((key, value, ex))

    def hset(self, key: str, *, mapping: dict[str, str]) -> None:
        self.hash_writes.append((key, mapping))

    def expire(self, key: str, seconds: int) -> None:
        self.expirations.append((key, seconds))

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
