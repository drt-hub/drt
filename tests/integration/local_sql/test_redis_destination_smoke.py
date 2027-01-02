"""Live Redis destination semantics against the Redis 7 container."""

from __future__ import annotations

import json
import time
from collections.abc import Iterator
from typing import Any

import pytest

from drt.config.models import RedisDestinationConfig, SyncConfig, SyncOptions
from drt.destinations.redis import RedisDestination
from drt.engine.sync import run_sync

from .conftest import require_docker

pytestmark = [pytest.mark.local_sql_smoke, pytest.mark.redis_smoke]

redis = pytest.importorskip("redis")
containers = pytest.importorskip("testcontainers.core.container")


@pytest.fixture
def redis_server() -> Iterator[tuple[Any, str]]:
    """Start an isolated Redis 7 server and return a decoded client and URL."""
    require_docker()
    with containers.DockerContainer("redis:7-alpine").with_exposed_ports(6379) as container:
        host = container.get_container_host_ip()
        port = int(container.get_exposed_port(6379))
        url = f"redis://{host}:{port}/0"
        client = redis.Redis.from_url(url, decode_responses=True)
        try:
            # The mapped port accepts connections before Redis is ready.
            deadline = time.monotonic() + 30
            while True:
                try:
                    client.ping()
                    break
                except redis.exceptions.ConnectionError:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.2)
            yield client, url
        finally:
            client.close()


def _destination() -> RedisDestination:
    return RedisDestination(lambda url, **kwargs: redis.Redis.from_url(url, **kwargs))


def _config(**overrides: Any) -> RedisDestinationConfig:
    values: dict[str, Any] = {
        "type": "redis",
        "url_env": "DRT_REDIS_LOCAL_SQL_URL",
        "key_template": "smoke:{{ id }}",
    }
    values.update(overrides)
    return RedisDestinationConfig(**values)


def test_redis_json_and_hash_formats_have_real_ttl_and_upsert_semantics(
    redis_server: tuple[Any, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    client, url = redis_server
    monkeypatch.setenv("DRT_REDIS_LOCAL_SQL_URL", url)
    destination = _destination()

    json_config = _config(key_template="smoke:json:{{ id }}", ttl_seconds=60)
    json_result = destination.load(
        [{"id": "u1", "score": 3, "active": True}], json_config, SyncOptions()
    )
    assert json_result.success == 1
    assert json.loads(client.get("smoke:json:u1")) == {
        "id": "u1",
        "score": 3,
        "active": True,
    }
    assert 0 < client.ttl("smoke:json:u1") <= 60

    cleared_json_result = destination.load(
        [{"id": "u1", "score": 4, "active": True}],
        _config(key_template="smoke:json:{{ id }}"),
        SyncOptions(),
    )
    assert cleared_json_result.success == 1
    assert json.loads(client.get("smoke:json:u1"))["score"] == 4
    assert client.ttl("smoke:json:u1") == -1

    client.hset("smoke:hash:u1", mapping={"stale": "keep"})
    hash_config = _config(key_template="smoke:hash:{{ id }}", value_format="hash", ttl_seconds=60)
    first_hash_result = destination.load([{"id": "u1", "score": 4}], hash_config, SyncOptions())
    assert first_hash_result.success == 1
    assert client.hgetall("smoke:hash:u1") == {
        "stale": "keep",
        "id": "u1",
        "score": "4",
    }
    assert 0 < client.ttl("smoke:hash:u1") <= 60

    rerun_hash_result = destination.load([{"id": "u1", "score": 5}], hash_config, SyncOptions())
    assert rerun_hash_result.success == 1
    assert client.hgetall("smoke:hash:u1") == {
        "stale": "keep",
        "id": "u1",
        "score": "5",
    }
    assert 0 < client.ttl("smoke:hash:u1") <= 60

    cleared_hash_result = destination.load(
        [{"id": "u1", "score": 6}],
        _config(key_template="smoke:hash:{{ id }}", value_format="hash"),
        SyncOptions(),
    )
    assert cleared_hash_result.success == 1
    assert client.hget("smoke:hash:u1", "score") == "6"
    assert client.ttl("smoke:hash:u1") == -1


def test_redis_conflicts_and_null_key_fields_are_row_errors(
    redis_server: tuple[Any, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    client, url = redis_server
    monkeypatch.setenv("DRT_REDIS_LOCAL_SQL_URL", url)
    destination = _destination()

    client.set("smoke:conflict:u1", "leave-me")
    conflict = destination.load(
        [{"id": "u1", "score": 6}],
        _config(key_template="smoke:conflict:{{ id }}", value_format="hash"),
        SyncOptions(on_error="skip"),
    )
    assert conflict.success == 0
    assert conflict.failed == 1
    assert conflict.row_errors[0].error_message == "Redis row write failed"
    assert client.type("smoke:conflict:u1") == "string"
    assert client.get("smoke:conflict:u1") == "leave-me"

    null_key = destination.load(
        [{"id": None, "score": 7}],
        _config(key_template="smoke:null:{{ id }}"),
        SyncOptions(on_error="skip"),
    )
    assert null_key.success == 0
    assert null_key.failed == 1
    assert null_key.row_errors[0].error_message == "Redis row write failed"
    assert list(client.scan_iter(match="smoke:null:*")) == []


def test_duckdb_to_redis_run_sync_is_idempotent(
    redis_server: tuple[Any, str],
    duckdb_with_users: tuple[Any, Any],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
) -> None:
    client, url = redis_server
    source, profile = duckdb_with_users
    monkeypatch.setenv("DRT_REDIS_LOCAL_SQL_URL", url)
    sync = SyncConfig(
        name="duckdb_to_redis",
        model="ref('users')",
        destination=_config(key_template="smoke:run:{{ id }}", value_format="hash"),
        sync=SyncOptions(batch_size=2),
    )

    first = run_sync(sync, source, RedisDestination(), profile, tmp_path)
    assert first.success == 3
    assert first.failed == 0
    first_keys = set(client.scan_iter(match="smoke:run:*"))
    assert first_keys == {"smoke:run:1", "smoke:run:2", "smoke:run:3"}
    assert client.hgetall("smoke:run:1") == {
        "id": "1",
        "name": "Alice",
        "email": "alice@example.com",
    }

    second = run_sync(sync, source, RedisDestination(), profile, tmp_path)
    assert second.success == 3
    assert second.failed == 0
    assert set(client.scan_iter(match="smoke:run:*")) == first_keys
    assert client.hgetall("smoke:run:1") == {
        "id": "1",
        "name": "Alice",
        "email": "alice@example.com",
    }
