"""Docker availability gating for local SQL dialect smoke tests (#939)."""

from __future__ import annotations

import pytest


def require_docker() -> None:
    """Skip when Docker's Python client is absent or its daemon is unreachable."""
    docker = pytest.importorskip("docker")
    try:
        client = docker.from_env()
        try:
            client.ping()
        finally:
            client.close()
    except docker.errors.DockerException as exc:
        pytest.skip(f"Docker is not reachable: {exc}")


def should_skip_sqlserver_startup_failure(*, ci: str | None, system: str, machine: str) -> bool:
    """Return whether a SQL Server image startup failure is locally skippable.

    The image is expected to run natively on Linux/amd64.  Keep the local
    escape hatch for hosts that need Docker emulation, but never hide a
    startup failure in CI.
    """
    is_linux_amd64 = system.lower() == "linux" and machine.lower() in {
        "x86_64",
        "amd64",
    }
    return ci != "true" and not is_linux_amd64
