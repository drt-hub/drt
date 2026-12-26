"""Live BigQuery source-hook smoke coverage (#1431).

The test uses a harmless ``SELECT 1`` query job and is credential-gated by the
shared DWH smoke harness. It never touches BigQuery when the standard
``DRT_SMOKE_BIGQUERY_*`` credentials are absent.
"""

from __future__ import annotations

import pytest

from drt.config.credentials import BigQueryProfile
from drt.sources.base import HookExecutionStatement
from drt.sources.bigquery import BigQuerySource

from .conftest import require_env

pytestmark = pytest.mark.dwh_smoke

pytest.importorskip("google.cloud.bigquery")


def test_bigquery_source_hook_job_completes_with_bounded_config() -> None:
    creds = require_env(
        "DRT_SMOKE_BIGQUERY_PROJECT",
        "DRT_SMOKE_BIGQUERY_DATASET",
        "DRT_SMOKE_BIGQUERY_KEYFILE",
    )
    profile = BigQueryProfile(
        type="bigquery",
        project=creds["DRT_SMOKE_BIGQUERY_PROJECT"],
        dataset=creds["DRT_SMOKE_BIGQUERY_DATASET"],
        method="keyfile",
        keyfile=creds["DRT_SMOKE_BIGQUERY_KEYFILE"],
    )

    outcomes = BigQuerySource().execute_hook(
        [HookExecutionStatement("SELECT 1", 30.0)],
        profile,
        {"phase": "pre_extract"},
        {"app": "drt", "sync": "bigquery_source_hooks_smoke"},
    )

    assert len(outcomes) == 1
    assert outcomes[0].status == "success"
