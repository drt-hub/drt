"""SQL Server container startup policy tests."""

from __future__ import annotations

import pytest

from tests.integration.local_sql.conftest import should_skip_sqlserver_startup_failure


@pytest.mark.parametrize(
    ("ci", "system", "machine", "expected"),
    [
        ("true", "Darwin", "arm64", False),
        ("true", "Linux", "x86_64", False),
        (None, "Linux", "x86_64", False),
        ("false", "Linux", "amd64", False),
        (None, "Darwin", "arm64", True),
        ("false", "Linux", "aarch64", True),
    ],
)
def test_sqlserver_startup_failure_skip_policy(
    ci: str | None, system: str, machine: str, expected: bool
) -> None:
    assert should_skip_sqlserver_startup_failure(ci=ci, system=system, machine=machine) is expected
