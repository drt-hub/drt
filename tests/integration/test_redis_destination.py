"""Real Redis container smoke coverage, skipped when Docker is unavailable."""

from __future__ import annotations

import json
import os

import pytest

redis = pytest.importorskip("redis")
docker = pytest.importorskip("docker")
testcontainers = pytest.importorskip("testcontainers.core.container")

from drt.config.models import RedisDestinationConfig, SyncOptions  # noqa: E402
from drt.destinations.redis import RedisDestination  # noqa: E402


@pytest.mark.redis_smoke
def test_redis_json_and_hash_upserts_round_trip() -> None:
    try:
        docker.from_env().ping()
    except docker.errors.DockerException as exc:
        pytest.skip(f"Docker unavailable: {type(exc).__name__}")

    with testcontainers.DockerContainer("redis:7-alpine").with_exposed_ports(6379) as container:
        host = container.get_container_host_ip()
        port = int(container.get_exposed_port(6379))
        url = f"redis://{host}:{port}/0"
        client = redis.Redis.from_url(url, decode_responses=True)
        destination = RedisDestination(
            lambda resolved_url, **kwargs: redis.Redis.from_url(resolved_url, **kwargs)
        )

        os.environ["DRT_REDIS_SMOKE_URL"] = url
        try:
            destination.load(
                [{"id": "u1", "score": 3}],
                RedisDestinationConfig(
                    type="redis",
                    url_env="DRT_REDIS_SMOKE_URL",
                    key_template="smoke:{{ id }}",
                    value_format="json",
                ),
                SyncOptions(),
            )
            assert json.loads(client.get("smoke:u1")) == {"id": "u1", "score": 3}

            destination.load(
                [{"id": "u1", "score": 4}],
                RedisDestinationConfig(
                    type="redis",
                    url_env="DRT_REDIS_SMOKE_URL",
                    key_template="smoke:{{ id }}",
                    value_format="hash",
                    ttl_seconds=60,
                ),
                SyncOptions(),
            )
            assert client.hget("smoke:u1", "score") == "4"
            assert 0 < client.ttl("smoke:u1") <= 60
        finally:
            destination.reset_write_state(
                RedisDestinationConfig(
                    type="redis", url_env="DRT_REDIS_SMOKE_URL", key_template="smoke:{{ id }}"
                ),
                SyncOptions(),
            )
            os.environ.pop("DRT_REDIS_SMOKE_URL", None)
            client.close()
