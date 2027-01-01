"""Real-DuckDB integration tests for the local destination slice."""

from __future__ import annotations

import datetime as dt
import json
import math
import os
import struct
import subprocess
import sys
import threading
import uuid
from collections.abc import Callable, Iterator
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import pytest

duckdb = pytest.importorskip("duckdb")

from drt.cli.output import diff_to_dict  # noqa: E402
from drt.config.credentials import BigQueryProfile  # noqa: E402
from drt.config.models import (  # noqa: E402
    BackfillConfig,
    DuckDBDestinationConfig,
    RestApiDestinationConfig,
    SyncConfig,
    SyncOptions,
)
from drt.config.profiles import ProfileConfigLike  # noqa: E402
from drt.config.sync_options import GuardsConfig  # noqa: E402
from drt.destinations.base import SyncResult  # noqa: E402
from drt.destinations.duckdb import (  # noqa: E402
    DuckDBDestination,
    DuckDBDestinationError,
    DuckDBFileLockedError,
)
from drt.destinations.duckdb_types import (  # noqa: E402
    decimal_is_exact,
    decimal_parts,
    decimal_plain,
    decimal_quantize,
    duckdb_diff_kind,
    duckdb_key_type_supported,
    infer_managed_duckdb_type,
    is_nested_container_type,
    is_supported_duckdb_type,
    json_bind,
    nested_type_contains_unsupported_scalar,
    value_fits,
)
from drt.destinations.query import (  # noqa: E402
    execute_test_query,
    fetch_all_keys,
    fetch_rows,
    fetch_rows_by_keys,
    get_table_name,
    is_queryable,
    validate_read_back_keys,
)
from drt.engine.diff import compute_diff  # noqa: E402
from drt.engine.guards import GuardTripped  # noqa: E402
from drt.engine.observer import StatePersistingObserver  # noqa: E402
from drt.engine.plan import build_plan  # noqa: E402
from drt.engine.sync import run_sync  # noqa: E402
from drt.state.manager import LocalStateManager  # noqa: E402


def _config(
    path: Path,
    *,
    table: str = "users",
    mode: str = "insert",
    key=None,
    manage_table: bool | None = None,
    on_schema_change: str | None = None,
):
    fields: dict[str, Any] = {
        "type": "duckdb",
        "database": str(path),
        "table": table,
        "mode": mode,
        "upsert_key": key,
    }
    if manage_table is not None:
        fields["manage_table"] = manage_table
    if on_schema_change is not None:
        fields["on_schema_change"] = on_schema_change
    return DuckDBDestinationConfig(**fields)


def _options(
    on_error: str = "fail",
    *,
    batch_size: int = 100,
    mode: str = "full",
    guards: dict[str, int | float] | None = None,
) -> SyncOptions:
    return SyncOptions(mode=mode, on_error=on_error, batch_size=batch_size, guards=guards)


def _seed(path: Path, ddl: str) -> None:
    conn = duckdb.connect(str(path))
    try:
        conn.execute(ddl)
    finally:
        conn.close()


def _rows(path: Path, query: str):
    conn = duckdb.connect(str(path))
    try:
        return conn.execute(query).fetchall()
    finally:
        conn.close()


def test_duckdb_merge_policies_and_fill_empty_use_real_file_semantics(tmp_path: Path) -> None:
    path = tmp_path / "policies.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR, score INTEGER)"
        "; INSERT INTO users VALUES (1, 'existing', NULL), (3, ' ', 0)",
    )
    config = _config(path, mode="merge", key=["id"])
    destination = DuckDBDestination()

    create_result = destination.load(
        [{"id": 1, "name": "ignored", "score": 10}, {"id": 2, "name": "new", "score": 20}],
        config,
        SyncOptions(match_policy="create_only"),
    )
    destination.reset_write_state(config, SyncOptions())
    assert (create_result.success, create_result.skipped, create_result.skipped_no_match) == (
        1,
        1,
        1,
    )

    update_result = destination.load(
        [{"id": 1, "name": "updated", "score": 11}, {"id": 4, "name": "absent", "score": 40}],
        config,
        SyncOptions(match_policy="update_only"),
    )
    destination.reset_write_state(config, SyncOptions())
    assert (update_result.success, update_result.skipped, update_result.skipped_no_match) == (
        1,
        1,
        1,
    )

    fill_options = SyncOptions(write_policy="fill_empty")
    fill_options = SyncOptions(match_policy="update_only", write_policy="fill_empty")
    fill_result = destination.load(
        [
            {"id": 1, "name": "kept", "score": 12},
            {"id": 3, "name": "filled", "score": 13},
            {"id": 4, "name": "absent", "score": 14},
        ],
        config,
        fill_options,
    )
    destination.reset_write_state(config, fill_options)
    assert (fill_result.success, fill_result.skipped, fill_result.skipped_no_match) == (2, 1, 1)
    assert _rows(path, "SELECT id, name, score FROM users ORDER BY id") == [
        (1, "updated", 11),
        (2, "new", 20),
        (3, "filled", 0),
    ]


def test_duckdb_diff_and_plan_match_policy_and_fill_empty_run(tmp_path: Path) -> None:
    path = tmp_path / "preview-policies.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR, score INTEGER)"
        "; INSERT INTO users VALUES (1, 'existing', NULL), (2, 'present', 7)",
    )
    config = _config(path, mode="merge", key=["id"])

    create_options = SyncOptions(match_policy="create_only")
    create_records = [
        {"id": 1, "name": "ignored", "score": 10},
        {"id": 3, "name": "new", "score": 30},
    ]
    create_diff = compute_diff(create_records, config, create_options, limit=100)
    assert [row["id"] for row in create_diff.added] == [3]
    assert create_diff.updated == []

    update_options = SyncOptions(match_policy="update_only")
    update_records = [
        {"id": 1, "name": "updated", "score": 10},
        {"id": 4, "name": "absent", "score": 40},
    ]
    update_diff = compute_diff(update_records, config, update_options, limit=100)
    assert [new["id"] for _old, new in update_diff.updated] == [1]
    assert update_diff.added == []

    fill_options = SyncOptions(write_policy="fill_empty")
    fill_records = [{"id": 1, "name": "kept", "score": 10}, {"id": 2, "name": "kept", "score": 8}]
    fill_diff = compute_diff(fill_records, config, fill_options, limit=100)
    assert [new["id"] for _old, new in fill_diff.updated] == [1]
    assert fill_diff.kept_values == 3

    plan = build_plan(
        update_diff,
        sync_name="users",
        sync_mode="full",
        match_policy="update_only",
        destination="duckdb",
        config_fingerprint="sha256:config",
        environment_fingerprint="sha256:environment",
        plan_key=b"plan-key",
        drt_version="1.5.3",
        key_columns=["id"],
        created_at="2026-12-26T00:00:00+00:00",
    )
    assert plan.available
    assert plan.summary["update"] == 1
    assert plan.summary["create"] == 0


def test_duckdb_diff_does_not_synthesize_update_only_rows_across_batches(
    tmp_path: Path,
) -> None:
    """Repeated absent keys remain skipped when source batches are accumulated."""
    path = tmp_path / "update-only-batch-diff.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])

    class RepeatedKeySource:
        def extract(
            self, query: str, profile: Any, *, query_tags: dict[str, str] | None = None
        ) -> Any:
            del query, profile, query_tags
            yield {"id": 7, "name": None}
            yield {"id": 7, "name": "second"}

    sync = SyncConfig(
        name="repeated_absent_update_only",
        model="SELECT 1",
        destination=config,
        sync=SyncOptions(
            batch_size=1,
            match_policy="update_only",
            write_policy="fill_empty",
        ),
    )
    result = run_sync(
        sync,
        RepeatedKeySource(),
        DuckDBDestination(),
        BigQueryProfile(type="bigquery", project="project", dataset="dataset"),
        tmp_path,
        dry_run=True,
        compute_diff=True,
    )

    assert result.diff is not None
    assert result.diff.added == []
    assert result.diff.updated == []
    assert result.diff.total_source_rows == 2
    assert result.diff.total_destination_rows == 0


def test_duckdb_upsert_fill_empty_uses_relation_qualified_target(tmp_path: Path) -> None:
    path = tmp_path / "upsert-fill-empty.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR); "
        "INSERT INTO users VALUES (1, NULL)",
    )
    config = _config(path, mode="merge", key=["id"])
    destination = DuckDBDestination()
    options = SyncOptions(write_policy="fill_empty")
    try:
        result = destination.load([{"id": 1, "name": "filled"}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert result.success == 1
    assert _rows(path, "SELECT id, name FROM users") == [(1, "filled")]


def test_duckdb_match_policy_rejects_unknown_policy_and_key_only_update(
    tmp_path: Path,
) -> None:
    path = tmp_path / "match-policy-defensive-errors.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path, mode="merge", key=["id"])
    destination = DuckDBDestination()

    unknown = SyncOptions()
    object.__setattr__(unknown, "match_policy", "not_a_policy")
    try:
        with pytest.raises(ValueError, match="Unsupported DuckDB match_policy: not_a_policy"):
            destination.load([{"id": 1}], config, unknown)
    finally:
        destination.reset_write_state(config, unknown)

    update_only = SyncOptions(match_policy="update_only")
    try:
        with pytest.raises(ValueError, match="update_only needs at least one non-key"):
            destination.load([{"id": 1}], config, update_only)
    finally:
        destination.reset_write_state(config, update_only)


def test_duckdb_rejects_unknown_write_policy_override_against_real_table(
    tmp_path: Path,
) -> None:
    path = tmp_path / "unknown-write-policy-override.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])
    destination = DuckDBDestination()
    options = SyncOptions(write_policy_overrides={"missing": "fill_empty"})
    try:
        with pytest.raises(ValueError, match=r"names column\(s\) \['missing'\]"):
            destination.load([{"id": 1, "name": "Ada"}], config, options)
    finally:
        destination.reset_write_state(config, options)


@pytest.mark.parametrize("schema_change", ["create", "append_new_columns"])
def test_duckdb_write_policy_typo_leaves_managed_schema_unchanged(
    tmp_path: Path, schema_change: str
) -> None:
    path = tmp_path / f"unknown-write-policy-{schema_change}.duckdb"
    if schema_change == "append_new_columns":
        _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    else:
        _seed(path, "SELECT 1")

    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        mode="merge",
        upsert_key=["id"],
        manage_table=True,
        on_schema_change="append_new_columns" if schema_change == "append_new_columns" else "fail",
    )
    destination = DuckDBDestination()
    options = SyncOptions(write_policy_overrides={"missng": "fill_empty"})
    try:
        with pytest.raises(ValueError, match=r"names column\(s\) \['missng'\]"):
            destination.load(
                [{"id": 1, "name": "Ada", "email": "ada@example.com"}],
                config,
                options,
            )
    finally:
        destination.reset_write_state(config, options)

    assert _rows(
        path,
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_name = 'users' ORDER BY ordinal_position",
    ) == ([] if schema_change == "create" else [("users", "id"), ("users", "name")])


def test_duckdb_diff_rejects_key_only_record_in_heterogeneous_update_only_batch(
    tmp_path: Path,
) -> None:
    path = tmp_path / "update-only-key-only-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR); "
        "INSERT INTO users VALUES (1, 'old'), (2, 'old')",
    )
    config = _config(path, mode="merge", key=["id"])
    options = SyncOptions(match_policy="update_only")
    records = [{"id": 1, "name": "new"}, {"id": 2}]

    with pytest.raises(ValueError, match="update_only needs at least one non-key"):
        compute_diff(records, config, options, limit=100)


def test_duckdb_update_only_fail_transaction_reports_rollback_outcomes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "update-only-fail-transaction.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR); "
        "INSERT INTO users VALUES (1, 'old'), (2, 'old')",
    )
    real_connection = duckdb.connect(str(path))
    update_count = 0

    def fail_third_update(query: str) -> None:
        nonlocal update_count
        if "UPDATE" in query.upper():
            update_count += 1
            if update_count == 3:
                raise RuntimeError("forced update failure")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute=fail_third_update,
    )
    config = _config(path, mode="merge", key=["id"])
    options = SyncOptions(match_policy="update_only", on_error="fail")
    try:
        result = destination.load(
            [
                {"id": 99, "name": "absent"},
                {"id": 1, "name": "updated"},
                {"id": 2, "name": "failed"},
                {"id": 3, "name": "unattempted"},
            ],
            config,
            options,
        )
    finally:
        destination.reset_write_state(config, options)

    assert (result.success, result.failed, result.skipped, result.skipped_no_match) == (
        0,
        2,
        2,
        1,
    )
    assert result.unattempted == [3]
    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == [(1, "old"), (2, "old")]


def test_duckdb_update_only_skip_handles_success_no_match_and_row_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "update-only-skip-transaction.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR); "
        "INSERT INTO users VALUES (1, 'old'), (2, 'old')",
    )
    real_connection = duckdb.connect(str(path))
    update_count = 0

    def fail_third_update(query: str) -> None:
        nonlocal update_count
        if "UPDATE" in query.upper():
            update_count += 1
            if update_count == 3:
                raise RuntimeError("forced row failure")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute=fail_third_update,
    )
    config = _config(path, mode="merge", key=["id"])
    options = SyncOptions(match_policy="update_only", on_error="skip")
    try:
        result = destination.load(
            [
                {"id": 1, "name": "updated"},
                {"id": 99, "name": "absent"},
                {"id": 2, "name": "failed"},
            ],
            config,
            options,
        )
    finally:
        destination.reset_write_state(config, options)

    assert (result.success, result.failed, result.skipped, result.skipped_no_match) == (
        1,
        1,
        1,
        1,
    )
    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == [(1, "updated"), (2, "old")]


def test_duckdb_update_only_fail_commit_is_delivery_unknown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "update-only-fail-commit.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    real_connection = duckdb.connect(str(path))

    def fail_commit(query: str) -> None:
        if query.upper() == "COMMIT":
            raise RuntimeError("forced commit failure")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute_after=fail_commit,
    )
    config = _config(path, mode="merge", key=["id"])
    options = SyncOptions(match_policy="update_only", on_error="fail")
    try:
        with pytest.raises(DuckDBDestinationError, match="delivery is unknown"):
            destination.load([{"id": 1, "name": "written"}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert destination._connection is None
    assert _rows(path, "SELECT id, name FROM users") == []


def test_duckdb_update_only_fail_rollback_failure_is_delivery_unknown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "update-only-fail-rollback.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    real_connection = duckdb.connect(str(path))

    def fail_update_and_rollback(query: str) -> None:
        if "UPDATE" in query.upper() or query.upper() == "ROLLBACK":
            raise RuntimeError("forced update or rollback failure")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute=fail_update_and_rollback,
    )
    config = _config(path, mode="merge", key=["id"])
    options = SyncOptions(match_policy="update_only", on_error="fail")
    try:
        with pytest.raises(DuckDBDestinationError, match="delivery is unknown"):
            destination.load([{"id": 1, "name": "not written"}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert destination._connection is None
    assert _rows(path, "SELECT * FROM users") == []


def test_duckdb_update_only_skip_rollback_failure_is_delivery_unknown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "update-only-skip-rollback.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    real_connection = duckdb.connect(str(path))

    def fail_update_and_rollback(query: str) -> None:
        if "UPDATE" in query.upper() or query.upper() == "ROLLBACK":
            raise RuntimeError("forced update or rollback failure")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute=fail_update_and_rollback,
    )
    config = _config(path, mode="merge", key=["id"])
    options = SyncOptions(match_policy="update_only", on_error="skip")
    try:
        with pytest.raises(DuckDBDestinationError, match="delivery is unknown"):
            destination.load([{"id": 1, "name": "not written"}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert destination._connection is None
    assert _rows(path, "SELECT * FROM users") == []


def test_duckdb_update_only_skip_commit_failure_is_delivery_unknown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "update-only-skip-commit.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    real_connection = duckdb.connect(str(path))

    def fail_commit(query: str) -> None:
        if query.upper() == "COMMIT":
            raise RuntimeError("forced commit failure")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute_after=fail_commit,
    )
    config = _config(path, mode="merge", key=["id"])
    options = SyncOptions(match_policy="update_only", on_error="skip")
    try:
        with pytest.raises(DuckDBDestinationError, match="delivery is unknown"):
            destination.load([{"id": 1, "name": "written"}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert destination._connection is None
    assert _rows(path, "SELECT id, name FROM users") == []


@pytest.mark.parametrize(
    ("options", "message"),
    [
        (
            SyncOptions(match_policy="update_only"),
            "sync.match_policy: update_only needs destination.mode: merge",
        ),
        (
            SyncOptions(write_policy="fill_empty"),
            "sync.write_policy: fill_empty needs destination.mode: merge",
        ),
    ],
)
def test_duckdb_insert_mode_rejects_policies_before_writing(
    tmp_path: Path,
    options: SyncOptions,
    message: str,
) -> None:
    path = tmp_path / "insert-policy-guard.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path, mode="insert", key=["id"])
    with pytest.raises(ValueError, match=message):
        DuckDBDestination().load([{"id": 1, "name": "Ada"}], config, options)
    assert _rows(path, "SELECT * FROM users") == []


def test_duckdb_sync_config_requires_key_for_non_upsert_match_policy(tmp_path: Path) -> None:
    path = tmp_path / "config-match-policy-key.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    with pytest.raises(
        ValueError, match="match_policy: update_only requires destination.upsert_key"
    ):
        SyncConfig.model_construct(
            name="missing_match_key",
            model="SELECT 1",
            destination=DuckDBDestinationConfig.model_construct(
                type="duckdb",
                database=str(path),
                table="users",
                mode="merge",
                upsert_key=None,
            ),
            sync=SyncOptions(match_policy="update_only"),
        )._check_duckdb_supported_shape()


class _RowsSource:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def extract(
        self, query: str, config: Any, *, query_tags: dict[str, str] | None = None
    ) -> Iterator[dict[str, Any]]:
        del query, config, query_tags
        yield from self.rows

    def test_connection(self, config: ProfileConfigLike) -> bool:
        del config
        return True


def _duckdb_type_names() -> list[str]:
    conn = duckdb.connect()
    try:
        # The catalog can list one type in two spellings, and not in every process.
        # xdist workers must collect identical ids, so fold the case.
        return sorted(
            {
                str(type_name).lower()
                for (type_name,) in conn.execute(
                    "SELECT DISTINCT type_name FROM duckdb_types()"
                ).fetchall()
            }
        )
    finally:
        conn.close()


def _duckdb_type_object(conn: Any, type_name: str) -> Any:
    type_sql = {
        "array": "INTEGER[2]",
        "enum": "ENUM('value')",
        "list": "INTEGER[]",
        "map": "MAP(VARCHAR, INTEGER)",
        "row": "STRUCT(value INTEGER)",
        "struct": "STRUCT(value INTEGER)",
        "union": "UNION(value INTEGER, label VARCHAR)",
    }.get(type_name.lower(), f'"{type_name.replace(chr(34), chr(34) * 2)}"')
    return conn.execute(f"SELECT NULL::{type_sql}").description[0][1]


def test_windowed_backfill_preflight_and_replay_use_real_duckdb(tmp_path: Path) -> None:
    path = tmp_path / "backfill-contract.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL);"
        "INSERT INTO users VALUES (1, 'old'), (2, 'unchanged')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])
    options = SyncOptions(
        mode="incremental",
        cursor_field="updated_at",
        backfill=BackfillConfig(window=10, start=0),
    )
    destination = DuckDBDestination()
    try:
        destination.validate_backfill_target(config)
        first = destination.load(
            [{"id": 1, "name": "fresh"}, {"id": 3, "name": "new"}], config, options
        )
        second = destination.load(
            [{"id": 1, "name": "replayed"}, {"id": 3, "name": "replayed-new"}],
            config,
            options,
        )
        assert (first.success, second.success) == (2, 2)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == [
        (1, "replayed"),
        (2, "unchanged"),
        (3, "replayed-new"),
    ]


@pytest.mark.parametrize(
    ("record", "message"),
    [
        ({"tenant_id": "tenant"}, "NULL or missing"),
        ({"tenant_id": "tenant", "id": None}, "NULL or missing"),
        ({"tenant_id": "tenant", "id": -0.0}, "does not match target type"),
        ({"tenant_id": "tenant", "id": Decimal("1.00")}, "does not match target type"),
        ({"tenant_id": "tenant", "id": float("nan")}, "cannot be NaN"),
        ({"tenant_id": "tenant", "id": float("inf")}, "does not match target type"),
        ({"tenant_id": "tenant", "id": True}, "does not match target type"),
        ({"tenant_id": "tenant", "id": 1.0}, "does not match target type"),
        ({"tenant_id": "tenant", "id": dt.date(2026, 1, 1)}, "does not match target type"),
        (
            {"tenant_id": "tenant", "id": dt.datetime(2026, 1, 1)},
            "does not match target type",
        ),
        ({"tenant_id": "tenant", "id": uuid.UUID(int=1)}, "does not match target type"),
        ({"tenant_id": "tenant", "id": b"one"}, "does not match target type"),
    ],
    ids=[
        "missing",
        "null",
        "negative-zero",
        "decimal-scale",
        "nan",
        "infinity",
        "bool",
        "float",
        "date",
        "datetime",
        "uuid",
        "bytes",
    ],
)
def test_windowed_backfill_rejects_unsafe_keys_before_real_duckdb_write(
    tmp_path: Path, record: dict[str, Any], message: str
) -> None:
    path = tmp_path / "backfill-key-contract.duckdb"
    _seed(
        path,
        "CREATE TABLE users (tenant_id VARCHAR NOT NULL, id BIGINT NOT NULL, "
        "name VARCHAR, PRIMARY KEY (tenant_id, id));",
    )
    config = _config(path, table="users", mode="merge", key=["tenant_id", "id"])
    options = SyncOptions(
        mode="incremental",
        cursor_field="updated_at",
        backfill=BackfillConfig(window=10, start=0),
    )
    destination = DuckDBDestination()
    try:
        destination.validate_backfill_target(config)
        result = destination.load([record], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert (result.success, result.failed) == (0, 1)
    assert len(result.row_errors) == 1
    assert message in result.row_errors[0].error_message
    assert _rows(path, "SELECT COUNT(*) FROM users")[0][0] == 0


@pytest.mark.parametrize("collation", ["NOCASE", "NOACCENT"])
def test_windowed_backfill_rejects_collated_varchar_keys_before_real_duckdb_write(
    tmp_path: Path, collation: str
) -> None:
    path = tmp_path / f"backfill-collated-key-{collation.lower()}.duckdb"
    _seed(
        path,
        f"CREATE TABLE users (id VARCHAR COLLATE {collation} PRIMARY KEY, name VARCHAR);",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    with pytest.raises(ValueError, match="VARCHAR.*binary collation"):
        DuckDBDestination().validate_backfill_target(config)

    assert _rows(path, "SELECT COUNT(*) FROM users")[0][0] == 0


def test_duckdb_varchar_collation_guard_rejects_non_empty_default_collation() -> None:
    from drt.destinations.query import _duckdb_varchar_key_has_binary_collation

    conn = duckdb.connect()
    try:
        conn.execute("CREATE TABLE users (id VARCHAR)")
        assert _duckdb_varchar_key_has_binary_collation(conn, "main", "users")
        conn.execute("SET default_collation = 'nocase'")
        assert not _duckdb_varchar_key_has_binary_collation(conn, "main", "users")
    finally:
        conn.close()


def test_windowed_backfill_rejects_duplicate_keys_before_real_duckdb_write(
    tmp_path: Path,
) -> None:
    path = tmp_path / "backfill-duplicate-key-contract.duckdb"
    _seed(
        path,
        "CREATE TABLE users (tenant_id VARCHAR NOT NULL, id BIGINT NOT NULL, "
        "name VARCHAR, PRIMARY KEY (tenant_id, id));",
    )
    config = _config(path, table="users", mode="merge", key=["tenant_id", "id"])
    options = SyncOptions(
        mode="incremental",
        cursor_field="updated_at",
        backfill=BackfillConfig(window=10, start=0),
    )
    destination = DuckDBDestination()
    try:
        destination.validate_backfill_target(config)
        result = destination.load(
            [
                {"tenant_id": "tenant", "id": 7, "name": "first"},
                {"tenant_id": "tenant", "id": 7, "name": "second"},
            ],
            config,
            options,
        )
    finally:
        destination.reset_write_state(config, options)

    assert (result.success, result.failed) == (0, 2)
    assert any("duplicate merge key" in error.error_message for error in result.row_errors)
    assert _rows(path, "SELECT COUNT(*) FROM users")[0][0] == 0


def test_windowed_backfill_rejects_mixed_key_types_before_real_duckdb_write(
    tmp_path: Path,
) -> None:
    path = tmp_path / "backfill-mixed-key-contract.duckdb"
    _seed(
        path,
        "CREATE TABLE users (tenant_id VARCHAR NOT NULL, id BIGINT NOT NULL, "
        "name VARCHAR, PRIMARY KEY (tenant_id, id));",
    )
    config = _config(path, table="users", mode="merge", key=["tenant_id", "id"])
    options = SyncOptions(
        mode="incremental",
        cursor_field="updated_at",
        backfill=BackfillConfig(window=10, start=0),
    )
    destination = DuckDBDestination()
    try:
        destination.validate_backfill_target(config)
        result = destination.load(
            [
                {"tenant_id": "tenant", "id": 7, "name": "integer"},
                {"tenant_id": "tenant", "id": 7.0, "name": "float"},
            ],
            config,
            options,
        )
    finally:
        destination.reset_write_state(config, options)

    assert (result.success, result.failed) == (0, 2)
    assert any("does not match target type" in error.error_message for error in result.row_errors)
    assert _rows(path, "SELECT COUNT(*) FROM users")[0][0] == 0


@pytest.mark.parametrize(
    ("ddl", "message"),
    [
        (
            "CREATE TABLE users (id BIGINT NOT NULL, name VARCHAR);",
            "PRIMARY KEY or UNIQUE constraint",
        ),
        (
            "CREATE TABLE users (id BIGINT UNIQUE, name VARCHAR);",
            "must be NOT NULL",
        ),
        (
            "CREATE TABLE users (id DECIMAL(18, 0) PRIMARY KEY, name VARCHAR);",
            "not integer or VARCHAR",
        ),
    ],
)
def test_windowed_backfill_rejects_unproven_duckdb_targets(
    tmp_path: Path, ddl: str, message: str
) -> None:
    path = tmp_path / "invalid-backfill-target.duckdb"
    _seed(path, ddl)
    config = _config(path, table="users", mode="merge", key=["id"])

    with pytest.raises(ValueError, match=message):
        DuckDBDestination().validate_backfill_target(config)


def test_windowed_backfill_rejects_missing_and_duplicate_key_definitions(
    tmp_path: Path,
) -> None:
    path = tmp_path / "invalid-key-definition.duckdb"
    _seed(path, "CREATE TABLE users (id BIGINT NOT NULL, PRIMARY KEY (id));")

    duplicate_key_config = _config(path, table="users", mode="merge", key=["id", "ID"])
    with pytest.raises(ValueError, match="contains duplicate columns"):
        DuckDBDestination().validate_backfill_target(duplicate_key_config)

    missing_table_path = tmp_path / "missing-table.duckdb"
    _seed(missing_table_path, "CREATE TABLE other (id BIGINT PRIMARY KEY);")
    missing_table_config = _config(missing_table_path, table="users", mode="merge", key=["id"])
    with pytest.raises(ValueError, match="must already exist"):
        DuckDBDestination().validate_backfill_target(missing_table_config)


def test_windowed_backfill_capability_rejects_unsupported_duckdb_shapes(tmp_path: Path) -> None:
    insert_config = _config(tmp_path / "unused.duckdb", mode="insert")
    assert DuckDBDestination.backfill_unsupported_reason(insert_config) == (
        "destination.mode must be 'merge'; 'insert' is append-only"
    )
    with pytest.raises(ValueError, match="destination.mode must be 'merge'"):
        DuckDBDestination().validate_backfill_target(insert_config)

    no_key_config = DuckDBDestinationConfig.model_construct(
        type="duckdb",
        database=str(tmp_path / "unused.duckdb"),
        table="users",
        mode="merge",
        upsert_key=[],
    )
    assert DuckDBDestination.backfill_unsupported_reason(no_key_config) == (
        "destination.upsert_key must contain at least one column"
    )
    assert (
        DuckDBDestination.backfill_unsupported_reason(
            RestApiDestinationConfig(type="rest_api", url="https://example.test")
        )
        == "the destination config is not a DuckDB config"
    )


def test_mirror_deletes_only_rows_missing_from_all_loaded_batches(tmp_path: Path) -> None:
    path = tmp_path / "mirror.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL);"
        "INSERT INTO users VALUES (1, 'old'), (2, 'stale'), (3, 'old-three')",
    )
    config = _config(path, key=["id"])
    options = SyncOptions(mode="mirror", batch_size=1)
    destination = DuckDBDestination()
    try:
        first = destination.load([{"id": 1, "name": "fresh"}], config, options)
        second = destination.load([{"id": 3, "name": "fresh-three"}], config, options)
        assert (first.success, second.success) == (1, 1)
        destination.finalize_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == [
        (1, "fresh"),
        (3, "fresh-three"),
    ]


def test_mirror_rejects_fill_empty_before_writing(tmp_path: Path) -> None:
    path = tmp_path / "mirror-fill-empty.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR);"
        "INSERT INTO users VALUES (1, 'kept'), (2, NULL), (3, 'stale')",
    )
    config = _config(path, key=["id"])
    options = SyncOptions(mode="mirror", write_policy="fill_empty")
    with pytest.raises(ValueError, match="fill_empty.*replace/mirror"):
        DuckDBDestination().load(
            [{"id": 1, "name": "ignored"}, {"id": 2, "name": "filled"}],
            config,
            options,
        )
    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == [
        (1, "kept"),
        (2, None),
        (3, "stale"),
    ]


def test_duckdb_mirror_rejects_non_default_match_policy_at_config_validation() -> None:
    with pytest.raises(ValueError, match="not compatible with mode: mirror"):
        SyncOptions(mode="mirror", match_policy="update_only")


def test_mirror_rejects_empty_observed_key_list() -> None:
    with pytest.raises(
        ValueError, match="DuckDB mirror finalization requires at least one observed key"
    ):
        DuckDBDestination._mirror_predicate("users", ["id"], [])


def test_mirror_supports_composite_keys_and_counts_missing_rows(tmp_path: Path) -> None:
    path = tmp_path / "mirror-composite.duckdb"
    _seed(
        path,
        "CREATE TABLE users (tenant INTEGER, user_id INTEGER, name VARCHAR, "
        "PRIMARY KEY (tenant, user_id));"
        "INSERT INTO users VALUES "
        "(1, 10, 'old'), (1, 20, 'stale'), (2, 10, 'old-two')",
    )
    config = _config(path, key=["tenant", "user_id"])
    options = SyncOptions(mode="mirror")
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [
                {"tenant": 1, "user_id": 10, "name": "fresh"},
                {"tenant": 2, "user_id": 10, "name": "fresh-two"},
            ],
            config,
            options,
        )
        assert result.success == 2

        count_sql, count_params = destination._build_mirror_count(
            config.table,
            config.upsert_key or [],
            [(1, 10), (2, 10)],
        )
        assert destination._connection is not None
        assert destination._connection.execute(count_sql, count_params).fetchone()[0] == 1
        destination.finalize_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT tenant, user_id, name FROM users ORDER BY tenant, user_id") == [
        (1, 10, "fresh"),
        (2, 10, "fresh-two"),
    ]


@pytest.mark.parametrize("builder", ["_build_mirror_delete", "_build_mirror_count"])
def test_mirror_builders_reject_scope(builder: str) -> None:
    destination = DuckDBDestination()
    with pytest.raises(ValueError, match="DuckDB mirror scope is not supported yet"):
        getattr(destination, builder)(
            "users",
            ["id"],
            [(1,)],
            scope_cols=["tenant_id"],
        )


def test_mirror_load_rejects_missing_upsert_key_before_writing(tmp_path: Path) -> None:
    path = tmp_path / "mirror-missing-key-load.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER, name VARCHAR)")
    config = _config(path)
    with pytest.raises(ValueError, match="mirror requires destination.upsert_key"):
        DuckDBDestination().load(
            [{"id": 1, "name": "must not be written"}],
            config,
            SyncOptions(mode="mirror"),
        )
    assert _rows(path, "SELECT * FROM users") == []


def test_mirror_finalize_rejects_missing_upsert_key_with_observed_keys(tmp_path: Path) -> None:
    path = tmp_path / "mirror-missing-key-finalize.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    destination = DuckDBDestination()
    config = _config(path)
    options = SyncOptions(mode="mirror")
    destination._mirror_keys = [(1,)]
    with pytest.raises(ValueError, match="mirror requires destination.upsert_key"):
        destination._finalize_mirror(config, options)


def test_mirror_finalize_requires_the_prior_load_connection(tmp_path: Path) -> None:
    path = tmp_path / "mirror-no-connection.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    destination = DuckDBDestination()
    config = _config(path, key=["id"])
    options = SyncOptions(mode="mirror")
    destination._mirror_keys = [(1,)]

    with pytest.raises(RuntimeError, match="requires a prior load connection"):
        destination._finalize_mirror(config, options)


def test_duckdb_mirror_nullable_unique_null_key_survives_preview_and_delete(
    tmp_path: Path,
) -> None:
    path = tmp_path / "mirror-nullable-unique-key.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER UNIQUE, name VARCHAR); "
        "INSERT INTO users VALUES (NULL, 'unkeyed'), (1, 'old')",
    )
    config = _config(path, key=["id"])
    options = SyncOptions(mode="mirror")
    records = [{"id": 1, "name": "fresh"}]

    preview = compute_diff(records, config, options)
    assert preview.deleted == []

    destination = DuckDBDestination()
    try:
        result = destination.load(records, config, options)
        assert result.success == 1
        destination.finalize_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT id, name FROM users ORDER BY id NULLS FIRST") == [
        (None, "unkeyed"),
        (1, "fresh"),
    ]


def test_mirror_finalize_preserves_rows_when_delete_and_rollback_fail(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "mirror-finalize-rollback.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL);"
        "INSERT INTO users VALUES (1, 'fresh'), (2, 'stale')",
    )
    real_connection = duckdb.connect(str(path))
    fail_finalize = False

    def fail_rollback(query: str) -> None:
        if fail_finalize and "ROLLBACK" in query.upper():
            raise RuntimeError("rollback cleanup failed")

    def fail_after_delete(query: str) -> None:
        if fail_finalize and "DELETE FROM" in query.upper():
            raise RuntimeError("delete failed after execution")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute=fail_rollback,
        on_execute_after=fail_after_delete,
    )
    config = _config(path, key=["id"])
    options = SyncOptions(mode="mirror")
    try:
        assert destination.load([{"id": 1, "name": "fresh"}], config, options).success == 1
        fail_finalize = True
        with pytest.raises(RuntimeError, match="delete failed after execution"):
            destination.finalize_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == [
        (1, "fresh"),
        (2, "stale"),
    ]


def test_duckdb_mirror_rejects_diff_incremental_strategy(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="mirror cannot be combined.*incremental_strategy: diff"):
        SyncConfig.model_validate(
            {
                "name": "mirror_users",
                "model": "SELECT 1 AS id",
                "destination": {
                    "type": "duckdb",
                    "database": str(tmp_path / "config.duckdb"),
                    "table": "users",
                    "upsert_key": ["id"],
                },
                "sync": {"mode": "mirror", "incremental_strategy": "diff"},
            }
        )


def test_duckdb_mirror_rejects_backfill_shape_defensively(tmp_path: Path) -> None:
    sync = SyncOptions.model_construct(
        mode="mirror",
        backfill=BackfillConfig(window=1, start=0),
    )
    config = SyncConfig.model_construct(
        name="mirror_users",
        model="SELECT 1 AS id",
        destination=_config(tmp_path / "config-backfill.duckdb", key=["id"]),
        sync=sync,
    )

    with pytest.raises(ValueError, match="mirror cannot be combined with sync.backfill"):
        getattr(config, "_check_duckdb_supported_shape")()


def test_mirror_keeps_destination_on_empty_interrupted_or_partial_load(tmp_path: Path) -> None:
    path = tmp_path / "mirror-safety.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL);"
        "INSERT INTO users VALUES (1, 'old'), (2, 'stale')",
    )
    config = _config(path, key=["id"])

    empty_destination = DuckDBDestination()
    empty_options = SyncOptions(mode="mirror")
    try:
        assert empty_destination.finalize_sync(config, empty_options) is None
    finally:
        empty_destination.reset_write_state(config, empty_options)
    assert _rows(path, "SELECT id FROM users ORDER BY id") == [(1,), (2,)]

    interrupted_destination = DuckDBDestination()
    interrupted_options = SyncOptions(mode="mirror")
    try:
        interrupted_destination.load([{"id": 1, "name": "fresh"}], config, interrupted_options)
        interrupted_options._interrupted = True
        assert interrupted_destination.finalize_sync(config, interrupted_options) is None
    finally:
        interrupted_destination.reset_write_state(config, interrupted_options)
    assert _rows(path, "SELECT id FROM users ORDER BY id") == [(1,), (2,)]

    partial_destination = DuckDBDestination()
    partial_options = SyncOptions(mode="mirror", on_error="skip")
    try:
        result = partial_destination.load(
            [{"id": 1, "name": "fresh-again"}, {"id": 3, "name": None}],
            config,
            partial_options,
        )
        assert result.failed == 1
        assert partial_destination.finalize_sync(config, partial_options) is None
    finally:
        partial_destination.reset_write_state(config, partial_options)
    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == [
        (1, "fresh-again"),
        (2, "stale"),
    ]


def test_mirror_skips_delete_for_extract_limit(tmp_path: Path) -> None:
    path = tmp_path / "mirror-limit.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL);"
        "INSERT INTO users VALUES (1, 'old'), (2, 'stale')",
    )
    sync = SyncConfig.model_validate(
        {
            "name": "mirror_users",
            "model": "SELECT id, name FROM source_users",
            "destination": {
                "type": "duckdb",
                "database": str(path),
                "table": "users",
                "upsert_key": ["id"],
            },
            "sync": {"mode": "mirror"},
        }
    )
    result = run_sync(
        sync,
        _RowsSource([{"id": 1, "name": "fresh"}, {"id": 3, "name": "new"}]),
        DuckDBDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        extract_limit=1,
    )

    assert result.success == 1
    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == [
        (1, "fresh"),
        (2, "stale"),
    ]


def test_mirror_guard_refuses_delete_transactionally(tmp_path: Path) -> None:
    path = tmp_path / "mirror-guards.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL);"
        "INSERT INTO users VALUES (1, 'old'), (2, 'stale')",
    )
    config = _config(path, key=["id"])
    options = SyncOptions(mode="mirror", guards=GuardsConfig(max_deletes=0))
    destination = DuckDBDestination()
    try:
        destination.load([{"id": 1, "name": "fresh"}], config, options)
        with pytest.raises(GuardTripped, match="Change guards tripped"):
            destination.finalize_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == [
        (1, "fresh"),
        (2, "stale"),
    ]


@pytest.mark.parametrize("type_name", _duckdb_type_names())
def test_every_duckdb_catalog_type_id_is_fail_closed(type_name: str) -> None:
    """Every type DuckDB advertises is classified by its object id, never its text."""
    conn = duckdb.connect()
    try:
        type_object = _duckdb_type_object(conn, type_name)
    finally:
        conn.close()

    type_id = str(type_object.id).lower()
    supported_scalars = {
        "tinyint",
        "smallint",
        "integer",
        "bigint",
        "hugeint",
        "utinyint",
        "usmallint",
        "uinteger",
        "ubigint",
        "uhugeint",
        "boolean",
        "varchar",
        "blob",
        "uuid",
        "float",
        "double",
        "enum",
        "decimal",
        "date",
        "time",
        "timestamp",
        "timestamp with time zone",
    }
    # _duckdb_type_object builds these with supported children. Any other container
    # in the catalog, such as PARQUET_VARIANT (a STRUCT of BLOBs), stays rejected.
    expected = type_id in supported_scalars or type_name in {
        "row",
        "struct",
        "list",
        "map",
        "array",
    }
    assert is_supported_duckdb_type(type_object) is expected


def test_duckdb_support_table_matches_catalog_write_and_diff_contract() -> None:
    """Catalog types use the shared table, with one exact value per supported scalar."""
    representatives = {
        "tinyint": 1,
        "smallint": 1,
        "integer": 1,
        "bigint": 1,
        "hugeint": 1,
        "utinyint": 1,
        "usmallint": 1,
        "uinteger": 1,
        "ubigint": 1,
        "uhugeint": 1,
        "boolean": True,
        "varchar": "value",
        "blob": b"value",
        "uuid": uuid.UUID("12345678-1234-5678-1234-567812345678"),
        "float": 0.5,
        "double": 0.5,
        "enum": "value",
        "decimal": Decimal("1.23"),
        "date": dt.date(2026, 1, 1),
        "time": dt.time(1, 2, 3),
        "timestamp": dt.datetime(2026, 1, 1),
        "timestamp with time zone": dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
    }
    conn = duckdb.connect()
    try:
        for type_name in _duckdb_type_names():
            type_object = _duckdb_type_object(conn, type_name)
            write_supported = is_supported_duckdb_type(type_object)
            diff_supported = duckdb_diff_kind(type_object) is not None
            if type_name in {"bignum", "union", "varint"}:
                assert not write_supported
                assert not diff_supported
            elif str(type_object.id).lower() in representatives:
                value = representatives[str(type_object.id).lower()]
                if str(type_object).upper() == "JSON":
                    assert write_supported and not diff_supported
                    continue
                assert write_supported == diff_supported
                assert value_fits(type_object, value) is None
                round_tripped = conn.execute(f"SELECT ?::{type_object}", [value]).fetchone()[0]
                assert round_tripped == value
            elif str(type_object.id).lower() in {"list", "array", "map", "struct"}:
                # PARQUET_VARIANT is a STRUCT of BLOBs, which are not supported leaves.
                assert write_supported is (type_name != "parquet_variant")
                assert not diff_supported
            else:
                assert write_supported == diff_supported
    finally:
        conn.close()

    assert duckdb_key_type_supported("UHUGEINT")
    assert duckdb_key_type_supported("ENUM('sad', 'happy')")


class _CursorProxy:
    """Delegate SQL to a real DuckDB cursor while faulting selected boundaries."""

    def __init__(
        self,
        cursor: Any,
        *,
        on_execute: Callable[[str], None] | None = None,
        on_execute_after: Callable[[str], None] | None = None,
        on_executemany: Callable[[str, Any], None] | None = None,
    ) -> None:
        self._cursor = cursor
        self._on_execute = on_execute
        self._on_execute_after = on_execute_after
        self._on_executemany = on_executemany

    def execute(self, query: str, *params: Any) -> Any:
        if self._on_execute is not None:
            self._on_execute(query)
        result = self._cursor.execute(query, *params)
        if self._on_execute_after is not None:
            self._on_execute_after(query)
        return result

    def executemany(self, query: str, params: Any) -> Any:
        if self._on_executemany is not None:
            self._on_executemany(query, params)
        return self._cursor.executemany(query, params)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cursor, name)


class _ConnectionProxy:
    """Keep the database real while making cleanup/failure edges deterministic."""

    def __init__(
        self,
        connection: Any,
        *,
        on_execute: Callable[[str], None] | None = None,
        on_execute_after: Callable[[str], None] | None = None,
        on_executemany: Callable[[str, Any], None] | None = None,
        fail_rollback: bool = False,
        fail_close: bool = False,
    ) -> None:
        self._connection = connection
        self._on_execute = on_execute
        self._on_execute_after = on_execute_after
        self._on_executemany = on_executemany
        self._fail_rollback = fail_rollback
        self._fail_close = fail_close

    def cursor(self) -> _CursorProxy:
        return _CursorProxy(
            self._connection.cursor(),
            on_execute=self._on_execute,
            on_execute_after=self._on_execute_after,
            on_executemany=self._on_executemany,
        )

    def rollback(self) -> None:
        if self._fail_rollback:
            raise RuntimeError("rollback cleanup failed")
        self._connection.rollback()

    def close(self) -> None:
        if self._fail_close:
            raise RuntimeError("close cleanup failed")
        self._connection.close()


class _FetchallFailureResult:
    """Keep real DuckDB metadata while making read-back fail at fetch time."""

    def __init__(self, result: Any, message: str) -> None:
        self._result = result
        self._message = message
        self.description = result.description

    def fetchall(self) -> Any:
        raise RuntimeError(self._message)


class _ReadBackFailureConnection:
    """Run the query on DuckDB, then fail only at the result conversion edge."""

    def __init__(self, connection: Any, message: str) -> None:
        self._connection = connection
        self._message = message

    def execute(self, query: str, *params: Any) -> Any:
        result = self._connection.execute(query, *params)
        return _FetchallFailureResult(result, self._message)

    def close(self) -> None:
        self._connection.close()


def _destination_with_proxy(
    destination: DuckDBDestination,
    path: Path,
    connection: Any,
    monkeypatch: pytest.MonkeyPatch,
    **proxy_kwargs: Any,
) -> _ConnectionProxy:
    proxy = _ConnectionProxy(connection, **proxy_kwargs)
    driver = SimpleNamespace(connect=lambda _database: proxy)
    monkeypatch.setattr(destination, "_driver", lambda: driver)
    return proxy


def test_insert_binds_types_sparse_rows_and_quotes_identifiers(tmp_path: Path) -> None:
    path = tmp_path / "types.duckdb"
    _seed(
        path,
        'CREATE TABLE "odd table" ("select" INTEGER PRIMARY KEY, "text value" '
        "VARCHAR DEFAULT 'default', "
        "flag BOOLEAN, event_date DATE, event_ts TIMESTAMP, amount DECIMAL(10, 2), payload JSON)",
    )
    config = _config(path, table="odd table")
    destination = DuckDBDestination()
    records = [
        {
            "select": 1,
            "flag": True,
            "event_date": dt.date(2026, 1, 2),
            "payload": {"items": [1, None, "x"]},
        },
        {
            "select": 2,
            "text value": "hello",
            "flag": False,
            "event_ts": dt.datetime(2026, 1, 2, 3, 4, 5),
            "amount": Decimal("12.34"),
            "payload": [1, None, "x"],
        },
    ]
    try:
        result = destination.load(records, config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (2, 0)
    assert _rows(
        path,
        'SELECT "select", "text value", flag, event_date, event_ts, amount, payload::VARCHAR '
        'FROM "odd table" ORDER BY "select"',
    ) == [
        (
            1,
            "default",
            True,
            dt.date(2026, 1, 2),
            None,
            None,
            '{"items": [1, null, "x"]}',
        ),
        (
            2,
            "hello",
            False,
            None,
            dt.datetime(2026, 1, 2, 3, 4, 5),
            Decimal("12.34"),
            '[1, null, "x"]',
        ),
    ]


def test_scalar_binding_uses_destination_type_and_decimal_json_is_stable(
    tmp_path: Path,
) -> None:
    path = tmp_path / "scalar-binding.duckdb"
    _seed(
        path,
        "CREATE TABLE users ("
        "id INTEGER PRIMARY KEY, text_value VARCHAR, int_value INTEGER, bool_value BOOLEAN, "
        "int_as_text VARCHAR, bool_as_text VARCHAR, bool_json JSON, int_json JSON, "
        "decimal_json JSON"
        ")",
    )
    config = _config(path, mode="merge", key=["id"])
    record = {
        "id": 1,
        "text_value": "hello",
        "int_value": 7,
        "bool_value": True,
        "int_as_text": "8",
        "bool_as_text": "false",
        "bool_json": True,
        "int_json": 3,
        "decimal_json": Decimal("12.340"),
    }
    destination = DuckDBDestination()
    try:
        result = destination.load([record], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (1, 0)
    assert _rows(
        path,
        "SELECT text_value, int_value, bool_value, int_as_text, bool_as_text, "
        "bool_json::VARCHAR, int_json::VARCHAR, decimal_json::VARCHAR FROM users",
    ) == [("hello", 7, True, "8", "false", "true", "3", "12.340")]

    diff_record = {
        column: record[column]
        for column in (
            "id",
            "text_value",
            "int_value",
            "bool_value",
            "bool_json",
            "int_json",
            "decimal_json",
        )
    }
    diff = compute_diff([diff_record], config, _options())
    assert diff.updated == []


@pytest.mark.parametrize("on_error", ["skip", "fail"])
def test_decimal_scale_overflow_is_a_row_error_before_writing(
    tmp_path: Path, on_error: str
) -> None:
    path = tmp_path / f"decimal-scale-{on_error}.duckdb"
    _seed(path, "CREATE TABLE values_table (id INTEGER, amount DECIMAL(5, 2))")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [
                {"id": 1, "amount": Decimal("12.34")},
                {"id": 2, "amount": Decimal("12.345")},
                {"id": 3, "amount": Decimal("56.78")},
                {"id": 4, "amount": Decimal("0.000")},
                {"id": 5, "amount": Decimal("0.0000")},
            ],
            config,
            _options(on_error),
        )
    finally:
        destination.reset_write_state(config, _options(on_error))

    assert result.failed >= 1
    assert any("DECIMAL rounding" in error.error_message for error in result.row_errors)
    assert _rows(path, "SELECT id, amount FROM values_table ORDER BY id") == (
        [
            (1, Decimal("12.34")),
            (3, Decimal("56.78")),
            (4, Decimal("0.00")),
            (5, Decimal("0.00")),
        ]
        if on_error == "skip"
        else []
    )


def test_decimal_accepts_int_and_exact_decimal_but_rejects_float(
    tmp_path: Path,
) -> None:
    path = tmp_path / "decimal-float.duckdb"
    _seed(path, "CREATE TABLE values_table (id INTEGER, amount DECIMAL(10, 2))")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [
                {"id": 1, "amount": 1},
                {"id": 2, "amount": Decimal("2.30")},
                {"id": 3, "amount": 0.1},
            ],
            config,
            _options("skip"),
        )
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (2, 1)
    assert "does not accept float values" in result.row_errors[0].error_message
    assert _rows(path, "SELECT id, amount FROM values_table ORDER BY id") == [
        (1, Decimal("1.00")),
        (2, Decimal("2.30")),
    ]


@pytest.mark.parametrize(
    ("column_type", "value"),
    [
        ("DECIMAL(10, 2)", "1.23"),
        ("DATE", "2026-03-29"),
        ("TIME", "01:30:00"),
        ("TIMESTAMP", "2026-03-29 01:30:00"),
        ("TIMESTAMPTZ", "2026-03-29 01:30:00+00"),
    ],
)
def test_real_duckdb_rejects_string_coercion_for_exact_scalar_types(
    tmp_path: Path, column_type: str, value: str
) -> None:
    path = tmp_path / f"string-coercion-{column_type.lower()}.duckdb"
    _seed(path, f"CREATE TABLE values_table (id INTEGER, value {column_type})")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "value": value}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (0, 1)
    assert "cast the value in the model SQL" in result.row_errors[0].error_message
    assert _rows(path, "SELECT COUNT(*) FROM values_table") == [(0,)]


def test_real_duckdb_struct_field_names_do_not_trigger_nested_scalar_detection(
    tmp_path: Path,
) -> None:
    path = tmp_path / "nested-field-names.duckdb"
    _seed(
        path,
        'CREATE TABLE values_table (id INTEGER, value STRUCT("date" VARCHAR, '
        '"timestamp" INTEGER, "decimal" BOOLEAN))',
    )
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": 1, "value": {"date": "today", "timestamp": 1, "decimal": True}}],
            config,
            _options(),
        )
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (1, 0)
    assert _rows(path, "SELECT value FROM values_table") == [
        ({"date": "today", "timestamp": 1, "decimal": True},)
    ]


def test_duckdb_nested_type_helpers_use_relation_type_structure(tmp_path: Path) -> None:
    path = tmp_path / "nested-type-metadata.duckdb"
    _seed(
        path,
        'CREATE TABLE values_table (value STRUCT("date" VARCHAR, "decimal" INTEGER))',
    )
    conn = duckdb.connect(str(path))
    try:
        type_object = conn.execute("SELECT value FROM values_table").description[0][1]
    finally:
        conn.close()

    assert is_nested_container_type(type_object)
    assert not nested_type_contains_unsupported_scalar(type_object)


def test_merge_decimal_float_is_a_row_error_before_key_normalization(tmp_path: Path) -> None:
    path = tmp_path / "merge-decimal-float.duckdb"
    _seed(path, "CREATE TABLE values_table (amount DECIMAL(10, 2) UNIQUE, label VARCHAR)")
    config = _config(path, table="values_table", mode="merge", key=["amount"])
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"amount": 0.1, "label": "not written"}], config, _options("skip")
        )
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (0, 1)
    assert "does not accept float values" in result.row_errors[0].error_message
    assert _rows(path, "SELECT COUNT(*) FROM values_table") == [(0,)]


@pytest.mark.parametrize(
    ("column_type", "value"),
    [
        ("STRUCT(amount DECIMAL(10, 2))", {"amount": 0.1}),
        ("STRUCT(amount DECIMAL(10, 2), ratio DOUBLE)", {"amount": 1, "ratio": 0.1}),
        ("DECIMAL(10, 2)[]", [0.1]),
        ("MAP(DECIMAL(10, 2), INTEGER)", {0.1: 1}),
    ],
)
def test_nested_decimal_float_and_mixed_types_are_row_errors(
    tmp_path: Path, column_type: str, value: Any
) -> None:
    path = tmp_path / "nested-decimal-float.duckdb"
    _seed(path, f"CREATE TABLE values_table (id INTEGER, value {column_type})")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "value": value}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (0, 1)
    assert "nested DECIMAL/temporal values are not supported yet" in (
        result.row_errors[0].error_message
    )
    assert _rows(path, "SELECT COUNT(*) FROM values_table") == [(0,)]


@pytest.mark.parametrize(
    ("column_type", "value"),
    [
        ("STRUCT(amount DECIMAL(5, 2))", {"amount": Decimal("1.23")}),
        ("DECIMAL(5, 2)[]", [Decimal("1.23")]),
        ("MAP(DECIMAL(5, 2), INTEGER)", {Decimal("1.235"): 1}),
        (
            "STRUCT(payload MAP(DECIMAL(5, 2), INTEGER))",
            {"payload": {Decimal("1.235"): 1}},
        ),
    ],
)
def test_nested_decimals_are_rejected_before_list_or_struct_binding(
    tmp_path: Path, column_type: str, value: Any
) -> None:
    path = tmp_path / "nested-decimal.duckdb"
    _seed(path, f"CREATE TABLE values_table (id INTEGER, value {column_type})")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "value": value}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (0, 1)
    assert "nested DECIMAL/temporal values are not supported yet" in (
        result.row_errors[0].error_message
    )
    assert _rows(path, "SELECT COUNT(*) FROM values_table") == [(0,)]


@pytest.mark.parametrize(
    ("column_type", "value"),
    [
        ("STRUCT(label VARCHAR, ratio DOUBLE)", {"label": "x", "ratio": 0.1}),
        ("DOUBLE[]", [0.1, 0.2]),
        ("MAP(VARCHAR, DOUBLE)", {"x": 0.1}),
        ("INTEGER[2]", [1, 2]),
    ],
)
def test_nested_non_decimal_temporal_types_still_write(
    tmp_path: Path, column_type: str, value: Any
) -> None:
    path = tmp_path / "nested-safe-types.duckdb"
    _seed(path, f"CREATE TABLE values_table (id INTEGER, value {column_type})")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "value": value}], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (1, 0)
    assert _rows(path, "SELECT COUNT(*) FROM values_table") == [(1,)]


@pytest.mark.parametrize(
    ("column_type", "value"),
    [
        ("STRUCT(event_ts TIMESTAMP)", {"event_ts": dt.datetime(2026, 1, 1)}),
        ("DATE[]", [dt.date(2026, 1, 1)]),
        ("MAP(VARCHAR, TIMESTAMPTZ)", {"x": dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)}),
    ],
)
def test_nested_temporal_types_are_row_errors(tmp_path: Path, column_type: str, value: Any) -> None:
    path = tmp_path / "nested-temporal.duckdb"
    _seed(path, f"CREATE TABLE values_table (id INTEGER, value {column_type})")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "value": value}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (0, 1)
    assert "nested DECIMAL/temporal values are not supported yet" in (
        result.row_errors[0].error_message
    )
    assert _rows(path, "SELECT COUNT(*) FROM values_table") == [(0,)]


@pytest.mark.parametrize(
    ("column_type", "value"),
    [
        ("TIMESTAMP_S", dt.datetime(2026, 1, 1)),
        ("TIMESTAMP_MS", dt.datetime(2026, 1, 1)),
        ("TIMESTAMP_NS", dt.datetime(2026, 1, 1)),
        ("TIMETZ", dt.time(12, tzinfo=dt.timezone.utc)),
        ("TIME_NS", dt.time(12)),
        ("INTERVAL", dt.timedelta(days=1)),
        ("BIGNUM", 1),
        ("UNION(number INTEGER, label VARCHAR)", 1),
    ],
)
def test_unlisted_duckdb_type_ids_are_row_errors(
    tmp_path: Path, column_type: str, value: Any
) -> None:
    path = tmp_path / "unsupported-type-id.duckdb"
    _seed(path, f"CREATE TABLE values_table (id INTEGER, value {column_type})")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "value": value}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (0, 1)
    assert "not supported yet" in result.row_errors[0].error_message
    assert _rows(path, "SELECT COUNT(*) FROM values_table") == [(0,)]


def test_decimal_positive_exponent_is_normalized_before_binding(tmp_path: Path) -> None:
    path = tmp_path / "decimal-positive-exponent.duckdb"
    _seed(path, "CREATE TABLE values_table (amount DECIMAL(5, 0))")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"amount": Decimal("1E+2")}], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (1, 0)
    assert _rows(path, "SELECT amount FROM values_table") == [(Decimal("100"),)]


def test_decimal_very_large_precision_is_a_row_error(tmp_path: Path) -> None:
    path = tmp_path / "decimal-large-precision.duckdb"
    _seed(path, "CREATE TABLE values_table (amount DECIMAL(38, 2))")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"amount": Decimal("1" + "0" * 100)}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (0, 1)
    assert "DECIMAL rounding" in result.row_errors[0].error_message
    assert _rows(path, "SELECT COUNT(*) FROM values_table") == [(0,)]


def test_nested_json_decimals_are_exact_numbers_and_remain_unavailable_to_diff(
    tmp_path: Path,
) -> None:
    path = tmp_path / "decimal-json-nested.duckdb"
    _seed(path, "CREATE TABLE values_table (id INTEGER PRIMARY KEY, payload JSON)")
    config = _config(path, table="values_table", mode="merge", key=["id"])
    record = {
        "id": 1,
        "payload": {
            "amount": Decimal("12.3400"),
            "nested": [Decimal("1E+2"), {"small": Decimal("0.00120")}],
        },
    }
    destination = DuckDBDestination()
    try:
        result = destination.load([record], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (1, 0)
    assert _rows(path, "SELECT payload::VARCHAR FROM values_table") == [
        ('{"amount": 12.3400, "nested": [100, {"small": 0.00120}]}',)
    ]

    diff = compute_diff([record], config, _options())
    assert not diff.supported
    assert "JSON" in (diff.fallback_reason or "")


def test_duckdb_decimal_and_json_helpers_cover_edge_contracts() -> None:
    assert decimal_parts("INTEGER") is None
    assert decimal_parts("DECIMAL(not-a-number, 2)") is None
    assert decimal_is_exact(1, "DECIMAL(5, 2)")
    assert not decimal_is_exact(Decimal("NaN"), "DECIMAL(5, 2)")
    assert not decimal_is_exact(Decimal("1"), "DECIMAL(5)")
    assert decimal_quantize(Decimal("1"), "INTEGER") == Decimal("1")
    assert decimal_plain(Decimal("1E+2")) == Decimal("100")
    assert decimal_plain(Decimal("0E-5")) == Decimal("0.00000")
    with pytest.raises(ValueError, match="must be finite"):
        decimal_quantize(Decimal("NaN"), "DECIMAL(5, 2)")

    encoded = json_bind({None: Decimal("1.20"), True: 2, 3: 4.5, "text": "x"})
    assert encoded == '{"null": 1.20, "true": 2, "3": 4.5, "text": "x"}'
    with pytest.raises(TypeError, match="object keys"):
        json_bind({Decimal("1.2"): "not a supported key"})
    with pytest.raises(ValueError, match="must be finite"):
        json_bind(Decimal("Infinity"))
    assert json_bind({"value": object()}).startswith('{"value": "<object object at ')
    marker = object()
    assert json_bind(marker) is marker


def test_real_duckdb_round_trips_destination_type_families(tmp_path: Path) -> None:
    """The destination's write contract is pinned against a real DuckDB file."""
    path = tmp_path / "type-fidelity.duckdb"
    _seed(
        path,
        "CREATE TABLE fidelity_values ("
        "decimal_value DECIMAL(12, 2), decimal_scale DECIMAL(12, 3), "
        "double_value DOUBLE, real_value REAL, double_nan DOUBLE, real_inf REAL, "
        "timestamp_value TIMESTAMP, "
        "date_value DATE, time_value TIME, uuid_value UUID, json_value JSON, "
        "list_value INTEGER[], struct_value STRUCT(label VARCHAR, count INTEGER), "
        "map_value MAP(VARCHAR, INTEGER), blob_value BLOB, bool_value BOOLEAN, "
        "huge_value HUGEINT, text_value VARCHAR)",
    )
    record = {
        "decimal_value": Decimal("12.340"),
        "decimal_scale": Decimal("12.340"),
        "double_value": float("inf"),
        "real_value": float("nan"),
        "double_nan": float("nan"),
        "real_inf": float("inf"),
        "timestamp_value": dt.datetime(2026, 3, 29, 1, 30, 0, 123456),
        "date_value": dt.date(2026, 3, 29),
        "time_value": dt.time(1, 30, 0, 123456),
        "uuid_value": uuid.UUID("12345678-1234-5678-1234-567812345678"),
        "json_value": {"name": "東京", "items": [1, None, True]},
        "list_value": [1, 2, 3],
        "struct_value": {"label": "nested", "count": 3},
        "map_value": {"a": 1, "b": 2},
        "blob_value": b"\x00\xffbinary",
        "bool_value": True,
        "huge_value": 10**30,
        "text_value": "東京\x00" + "x" * 20_000,
    }
    config = _config(path, table="fidelity_values")
    destination = DuckDBDestination()
    try:
        result = destination.load([record], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert result.success == 1
    row = _rows(path, "SELECT * FROM fidelity_values")[0]
    assert row[0:2] == (Decimal("12.34"), Decimal("12.340"))
    assert math.isinf(row[2]) and row[2] > 0
    assert math.isnan(row[3])
    assert math.isnan(row[4])
    assert math.isinf(row[5]) and row[5] > 0
    assert row[6:10] == (
        record["timestamp_value"],
        record["date_value"],
        record["time_value"],
        record["uuid_value"],
    )
    assert json.loads(row[10]) == record["json_value"]
    assert row[11:15] == (
        record["list_value"],
        record["struct_value"],
        record["map_value"],
        record["blob_value"],
    )
    assert row[15:] == (True, 10**30, record["text_value"])


def test_real_duckdb_float32_requires_an_exact_python_float(tmp_path: Path) -> None:
    path = tmp_path / "real-float32.duckdb"
    _seed(path, "CREATE TABLE fidelity_values (id INTEGER PRIMARY KEY, value REAL)")
    config = _config(path, table="fidelity_values", mode="merge", key=["id"])
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [
                {"id": 1, "value": 0.5},
                {"id": 2, "value": 0.1},
                {"id": 3, "value": float("nan")},
                {"id": 4, "value": float("inf")},
            ],
            config,
            _options("skip"),
        )
    finally:
        destination.reset_write_state(config, _options())
    assert result.success == 3
    assert _rows(path, "SELECT value FROM fidelity_values WHERE id = 2") == []

    exact = compute_diff([{"id": 1, "value": 0.5}], config, _options())
    assert exact.supported and exact.updated == []
    special = compute_diff(
        [{"id": 3, "value": float("nan")}, {"id": 4, "value": float("inf")}],
        config,
        _options(),
    )
    assert special.supported and special.updated == []
    rounded = compute_diff([{"id": 2, "value": 0.1}], config, _options())
    assert not rounded.supported
    assert "exact REAL" in (rounded.fallback_reason or "")

    overflowing = compute_diff([{"id": 5, "value": 1e40}], config, _options())
    assert not overflowing.supported
    assert "exact REAL" in (overflowing.fallback_reason or "")


@pytest.mark.parametrize(
    ("column_type", "value", "accepted"),
    [
        ("INTEGER", 1, True),
        ("INTEGER", 1.9, False),
        ("INTEGER", 2**31, False),
        ("DOUBLE", 9007199254740992, True),
        ("DOUBLE", 9007199254740993, False),
        ("BOOLEAN", True, True),
        ("BOOLEAN", 1, False),
        ("VARCHAR", "1", True),
        ("VARCHAR", 1, False),
        ("DECIMAL(10, 2)", 1, True),
        ("DECIMAL(10, 2)", 1.0, False),
        ("FLOAT", 0.5, True),
        ("FLOAT[]", [0.5], False),
        ("INTERVAL", None, True),
        ("DECIMAL(10, 2)[]", None, True),
    ],
)
def test_duckdb_value_fits_matrix_matches_real_write_and_diff(
    tmp_path: Path, column_type: str, value: Any, accepted: bool
) -> None:
    """The shared compatibility decision agrees with real writes and plans."""
    path = tmp_path / "value-fits-matrix.duckdb"
    _seed(path, f"CREATE TABLE users (id INTEGER PRIMARY KEY, value {column_type})")
    config = _config(path, table="users", mode="merge", key=["id"])
    destination = DuckDBDestination()
    record = {"id": 1, "value": value}
    try:
        result = destination.load([record], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.failed == 0) is accepted
    conn = duckdb.connect(str(path))
    try:
        type_object = conn.execute("SELECT value FROM users LIMIT 0").description[0][1]
    finally:
        conn.close()
    assert (value_fits(type_object, value) is None) is accepted
    if accepted:
        stored = _rows(path, "SELECT value FROM users")[0][0]
        assert stored == value

    diff = compute_diff([record], config, _options())
    assert diff.supported is accepted


def test_real_and_double_writes_preserve_documented_precision(tmp_path: Path) -> None:
    path = tmp_path / "real-double-precision.duckdb"
    _seed(
        path,
        "CREATE TABLE fidelity_values (id INTEGER, real_value REAL, double_value DOUBLE)",
    )
    config = _config(path, table="fidelity_values")
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": 1, "real_value": 0.5, "double_value": 0.1}], config, _options()
        )
    finally:
        destination.reset_write_state(config, _options())

    assert result.success == 1
    stored_real, stored_double = _rows(
        path, "SELECT real_value, double_value FROM fidelity_values"
    )[0]
    expected_real = struct.unpack("!f", struct.pack("!f", 0.5))[0]
    assert stored_real == expected_real
    assert stored_double == 0.1


@pytest.mark.parametrize(
    ("column_type", "value", "succeeds", "message_fragment"),
    [
        (
            "TIMESTAMP",
            dt.datetime(2026, 3, 29, 1, 30),
            True,
            None,
        ),
        (
            "TIMESTAMP",
            dt.datetime(2026, 3, 29, 1, 30, tzinfo=dt.timezone.utc),
            False,
            "timezone-aware datetimes are rejected",
        ),
        (
            "DATE",
            dt.datetime(2026, 3, 29, 1, 30),
            False,
            "naive datetimes are accepted only by TIMESTAMP",
        ),
        (
            "DATE",
            dt.datetime(2026, 3, 29, 1, 30, tzinfo=dt.timezone.utc),
            False,
            "timezone-aware datetimes are rejected",
        ),
        (
            "TIMESTAMPTZ",
            dt.datetime(2026, 3, 29, 1, 30),
            False,
            "naive datetimes are rejected",
        ),
        (
            "DATE",
            dt.date(2026, 3, 29),
            True,
            None,
        ),
        (
            "TIMESTAMP",
            dt.date(2026, 3, 29),
            False,
            "date values are accepted only by DATE",
        ),
        (
            "TIME",
            dt.datetime(2026, 3, 29, 1, 30),
            False,
            "naive datetimes are accepted only by TIMESTAMP",
        ),
        (
            "TIME",
            dt.time(1, 30),
            True,
            None,
        ),
        (
            "DATE",
            dt.time(1, 30),
            False,
            "time values are accepted only by timezone-naive TIME",
        ),
        (
            "TIMESTAMPTZ",
            dt.datetime(2026, 3, 29, 1, 30, tzinfo=dt.timezone.utc),
            True,
            None,
        ),
    ],
)
def test_real_duckdb_temporal_timezone_contract(
    tmp_path: Path,
    column_type: str,
    value: Any,
    succeeds: bool,
    message_fragment: str | None,
) -> None:
    path = tmp_path / f"temporal-{column_type.lower()}.duckdb"
    _seed(path, f"CREATE TABLE values_table (id INTEGER, value {column_type})")
    config = _config(path, table="values_table")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "value": value}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == ((1, 0) if succeeds else (0, 1))
    if message_fragment is not None:
        assert message_fragment in result.row_errors[0].error_message
    assert _rows(path, "SELECT COUNT(*) FROM values_table") == [(1 if succeeds else 0,)]


@pytest.mark.parametrize(
    ("message", "fallback_reason"),
    [
        (
            "pytz is required to convert TIMESTAMPTZ values",
            "DuckDB TIMESTAMPTZ read-back is unavailable without optional pytz; "
            "install drt-core[duckdb].",
        ),
        (
            "ordinary DuckDB read failure",
            "could not read the DuckDB destination for the diff: RuntimeError",
        ),
    ],
)
def test_real_duckdb_read_back_failures_are_reported_without_empty_diff(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    message: str,
    fallback_reason: str,
) -> None:
    path = tmp_path / "read-back-failure.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, value INTEGER)")
    config = _config(path, table="users", mode="merge", key=["id"])

    def connect_with_failure(_config: DuckDBDestinationConfig) -> _ReadBackFailureConnection:
        return _ReadBackFailureConnection(duckdb.connect(str(path), read_only=True), message)

    monkeypatch.setattr(
        DuckDBDestination,
        "_connect_read_only",
        staticmethod(connect_with_failure),
    )

    result = compute_diff([{"id": 1, "value": 7}], config, _options())

    assert not result.supported
    assert result.total_destination_rows is None
    assert result.added == []
    assert result.updated == []
    assert result.deleted == []
    assert result.fallback_reason == fallback_reason


def test_real_duckdb_timestamptz_compares_instants_across_session_timezones(
    tmp_path: Path,
) -> None:
    pytz = pytest.importorskip("pytz")
    path = tmp_path / "timestamptz-fidelity.duckdb"
    _seed(path, "CREATE TABLE fidelity_values (id INTEGER PRIMARY KEY, event_ts TIMESTAMPTZ)")
    berlin = pytz.timezone("Europe/Berlin")
    records = [
        {"id": 1, "event_ts": berlin.localize(dt.datetime(2026, 3, 29, 1, 30))},
        {"id": 2, "event_ts": berlin.localize(dt.datetime(2026, 10, 25, 2, 30), is_dst=True)},
        {"id": 3, "event_ts": berlin.localize(dt.datetime(2026, 10, 25, 2, 30), is_dst=False)},
    ]
    config = _config(path, table="fidelity_values", mode="merge", key=["id"])
    destination = DuckDBDestination()
    try:
        result = destination.load(records, config, _options())
    finally:
        destination.reset_write_state(config, _options())
    assert result.success == len(records)

    for timezone in ("UTC", "Europe/Berlin", "America/New_York"):
        conn = duckdb.connect(str(path))
        try:
            conn.execute(f"SET TimeZone = '{timezone}'")
            rows = conn.execute("SELECT id, event_ts FROM fidelity_values ORDER BY id").fetchall()
        finally:
            conn.close()
        for (_id, fetched), expected in zip(rows, records):
            assert fetched.astimezone(dt.timezone.utc) == expected["event_ts"].astimezone(
                dt.timezone.utc
            )

    diff = compute_diff(records, config, _options())
    assert diff.supported and diff.updated == []


def test_real_duckdb_timestamptz_diff_normalizes_instants_and_preserves_null(
    tmp_path: Path,
) -> None:
    path = tmp_path / "timestamptz-null-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, event_ts TIMESTAMPTZ); "
        "INSERT INTO events VALUES (1, TIMESTAMPTZ '2026-01-01 00:00:00+00'), (2, NULL)",
    )
    config = _config(path, table="events", mode="merge", key=["id"])
    equivalent_zone = dt.timezone(dt.timedelta(hours=2))

    unchanged = compute_diff(
        [
            {"id": 1, "event_ts": dt.datetime(2026, 1, 1, 2, tzinfo=equivalent_zone)},
            {"id": 2, "event_ts": None},
        ],
        config,
        _options(),
    )
    assert unchanged.supported and unchanged.updated == []

    changed = compute_diff(
        [{"id": 1, "event_ts": dt.datetime(2026, 1, 1, 0, 0, 0, 1, tzinfo=dt.timezone.utc)}],
        config,
        _options(),
    )
    assert changed.supported
    assert len(changed.updated) == 1


def test_real_duckdb_timestamptz_diff_is_unavailable_without_pytz(
    tmp_path: Path,
) -> None:
    """With pytz blocked, the diff is unavailable exactly when this DuckDB needs pytz.

    Older DuckDB Python packages need the optional ``pytz`` to fetch TIMESTAMPTZ; newer
    ones (2.x) do not, so the expectation is derived from the installed DuckDB itself.
    """
    path = tmp_path / "timestamptz-no-pytz.duckdb"
    _seed(
        path,
        "CREATE TABLE fidelity_values (id INTEGER PRIMARY KEY, event_ts TIMESTAMPTZ); "
        "INSERT INTO fidelity_values VALUES (1, TIMESTAMPTZ '2026-03-29 01:30:00+00')",
    )
    script = """
import sys
sys.modules['pytz'] = None
import duckdb
probe = duckdb.connect(sys.argv[1], read_only=True)
try:
    probe.execute('SELECT event_ts FROM fidelity_values').fetchall()
    needs_pytz = False
except Exception as exc:
    needs_pytz = 'pytz' in str(exc).casefold()
finally:
    probe.close()
print(needs_pytz)
from drt.config.models import DuckDBDestinationConfig, SyncOptions
from drt.engine.diff import compute_diff
config = DuckDBDestinationConfig(
    type='duckdb', database=sys.argv[1], table='fidelity_values',
    mode='merge', upsert_key=['id'])
result = compute_diff(
    [{'id': 1, 'event_ts': __import__('datetime').datetime(
        2026, 3, 29, 1, 30, tzinfo=__import__('datetime').timezone.utc)}],
    config, SyncOptions(mode='full', on_error='fail', batch_size=100))
print(result.supported)
print(result.fallback_reason or '')
"""
    completed = subprocess.run(
        [sys.executable, "-c", script, str(path)],
        check=True,
        capture_output=True,
        text=True,
    )
    lines = completed.stdout.splitlines()
    needs_pytz = lines[0] == "True"
    if needs_pytz:
        assert lines[1:] == [
            "False",
            (
                "DuckDB TIMESTAMPTZ read-back is unavailable without optional pytz; "
                "install drt-core[duckdb]."
            ),
        ]
    else:
        assert lines[1] == "True"


def test_merge_updates_and_inserts_composite_keys_and_nulls(tmp_path: Path) -> None:
    path = tmp_path / "merge.duckdb"
    _seed(
        path,
        "CREATE TABLE users (tenant INTEGER, user_id INTEGER, name VARCHAR, note VARCHAR, "
        "PRIMARY KEY (tenant, user_id))",
    )
    conn = duckdb.connect(str(path))
    try:
        conn.execute("INSERT INTO users VALUES (1, 10, 'old', 'keep')")
    finally:
        conn.close()

    config = _config(path, mode="merge", key=["tenant", "user_id"])
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [
                {"tenant": 1, "user_id": 10, "name": "new", "note": None},
                {"tenant": 2, "user_id": 20, "name": "inserted", "note": "x"},
            ],
            config,
            _options(),
        )
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (2, 0)
    assert _rows(path, "SELECT * FROM users ORDER BY tenant, user_id") == [
        (1, 10, "new", None),
        (2, 20, "inserted", "x"),
    ]


def test_merge_accepts_reversed_composite_key_order(tmp_path: Path) -> None:
    path = tmp_path / "merge-reversed-key.duckdb"
    _seed(
        path,
        "CREATE TABLE users (a INTEGER, b INTEGER, name VARCHAR, UNIQUE (a, b))",
    )
    config = _config(path, mode="merge", key=["b", "a"])
    destination = DuckDBDestination()
    try:
        result = destination.load([{"a": 1, "b": 2, "name": "inserted"}], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (1, 0)
    assert _rows(path, "SELECT a, b, name FROM users") == [(1, 2, "inserted")]


def test_duckdb_diff_output_counts_unselected_changed_fields(tmp_path: Path) -> None:
    """A real DuckDB diff keeps hidden changes visible as a count."""
    path = tmp_path / "diff-fields-output.duckdb"
    _seed(
        path,
        "CREATE TABLE users ("
        "id INTEGER PRIMARY KEY, score INTEGER, region VARCHAR, secret VARCHAR, "
        "private_note VARCHAR"
        "); INSERT INTO users VALUES (1, 5, 'old', 'before', 'before')",
    )
    config = _config(path, mode="merge", key=["id"])

    diff = compute_diff(
        [
            {
                "id": 1,
                "score": 7,
                "region": "new",
                "secret": "after",
                "private_note": "after",
            }
        ],
        config,
        _options(),
        diff_fields=["score"],
    )

    payload = diff_to_dict(diff)
    updated = payload["updated"][0]
    assert updated["changed_fields"] == ["score"]
    assert updated["unselected_changed_count"] == 3
    assert updated["old"] == {"id": 1, "score": 5}
    assert updated["new"] == {"id": 1, "score": 7}
    assert "region" not in str(updated)
    assert "secret" not in str(updated)
    assert "private_note" not in str(updated)


def test_replace_diff_and_plan_report_physical_rebuild_deletes(tmp_path: Path) -> None:
    path = tmp_path / "replace-plan.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR); "
        "INSERT INTO users VALUES (1, 'kept'), (2, 'stale')",
    )
    config = _config(path, mode="insert", key=["id"])
    options = _options(mode="replace")

    diff = compute_diff([{"id": 1, "name": "kept"}], config, options)
    assert diff.supported
    assert diff.delete_baseline == 2
    assert diff.deleted == [{"id": 2, "name": "stale"}]
    assert diff.delete_reason == "replace"

    plan = build_plan(
        diff,
        sync_name="users",
        sync_mode="replace",
        match_policy="upsert",
        destination="duckdb",
        config_fingerprint="sha256:config",
        environment_fingerprint="sha256:environment",
        plan_key=b"test-key",
        drt_version="test",
        key_columns=["id"],
    )
    assert plan.available
    assert plan.summary["delete"] == 1


def test_merge_rejects_case_colliding_input_names_without_record_values(
    tmp_path: Path,
) -> None:
    path = tmp_path / "merge-case-collision.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": 1, "ID": 2, "name": "must not be written"}],
            config,
            _options("skip"),
        )
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (0, 1)
    error = result.row_errors[0]
    assert "id" in error.error_message and "ID" in error.error_message
    assert error.record_preview == '["id", "ID"]'
    assert "must not be written" not in error.record_preview
    assert _rows(path, "SELECT * FROM users") == []


def test_merge_resolves_exact_and_unique_case_insensitive_column_names() -> None:
    destination = DuckDBDestination()
    destination._table_columns = ["id", "ID"]

    assert destination._canonical_record({"id": 1}) == {"id": 1}
    with pytest.raises(ValueError, match="ambiguous.*catalog columns"):
        destination._canonical_record({"Id": 1})


def test_merge_does_not_use_python_casefold_for_catalog_column_mapping(
    tmp_path: Path,
) -> None:
    path = tmp_path / "merge-casefold.duckdb"
    _seed(path, 'CREATE TABLE users ("ß" INTEGER UNIQUE, "ss" INTEGER)')
    config = _config(path, mode="merge", key=["ẞ"])
    destination = DuckDBDestination()
    try:
        result = destination.load([{"ẞ": 1, "ss": 2}], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert (result.success, result.failed) == (1, 0)
    assert _rows(path, 'SELECT "ß", ss FROM users') == [(1, 2)]


def test_merge_preflights_duplicate_keys_across_batches_and_keeps_first_row(
    tmp_path: Path,
) -> None:
    path = tmp_path / "merge-duplicate-batches.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [
                {"id": 1, "name": "first"},
                {"id": 2, "name": "second"},
                {"id": 1, "name": "later must not win"},
                {"id": 3, "name": "third"},
            ],
            config,
            _options("skip", batch_size=2),
        )
    finally:
        destination.reset_write_state(config, _options("skip", batch_size=2))

    assert (result.success, result.failed) == (3, 1)
    assert result.row_errors[0].batch_index == 2
    assert result.row_errors[0].error_message == (
        "DuckDB destination load contains duplicate merge key columns ['id']."
    )
    assert result.row_errors[0].record_preview == '["id"]'
    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == [
        (1, "first"),
        (2, "second"),
        (3, "third"),
    ]


def test_merge_rejects_null_single_key_before_writing_and_skips_it(tmp_path: Path) -> None:
    path = tmp_path / "merge-null-single.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER UNIQUE, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": None, "name": "not written"}, {"id": 1, "name": "valid"}],
            config,
            _options("skip"),
        )
        replay = destination.load(
            [{"id": None, "name": "still not written"}], config, _options("skip")
        )
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (1, 1)
    assert result.row_errors[0].error_message == "DuckDB upsert key column 'id' is NULL or missing."
    assert (replay.success, replay.failed) == (0, 1)
    assert _rows(path, "SELECT id, name FROM users ORDER BY id NULLS LAST") == [(1, "valid")]


def test_merge_rejects_null_composite_key_before_writing_and_fails_batch(tmp_path: Path) -> None:
    path = tmp_path / "merge-null-composite.duckdb"
    _seed(
        path,
        "CREATE TABLE users (tenant INTEGER, user_id INTEGER, name VARCHAR, "
        "UNIQUE (tenant, user_id))",
    )
    config = _config(path, mode="merge", key=["tenant", "user_id"])
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [
                {"tenant": 1, "user_id": 10, "name": "valid but rolled back"},
                {"tenant": 1, "user_id": None, "name": "not written"},
                {"tenant": 2, "user_id": 20, "name": "unattempted"},
            ],
            config,
            _options("fail"),
        )
    finally:
        destination.reset_write_state(config, _options("fail"))

    assert result.success == 0
    assert result.failed == 2
    assert result.unattempted == [2]
    assert result.row_errors[1].error_message == (
        "DuckDB upsert key column 'user_id' is NULL or missing."
    )
    assert _rows(path, "SELECT * FROM users") == []


def test_merge_rejects_nan_key_before_writing_and_skips_it(tmp_path: Path) -> None:
    path = tmp_path / "merge-nan-key.duckdb"
    _seed(path, "CREATE TABLE users (id DOUBLE UNIQUE, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": float("nan"), "name": "not written"}, {"id": 1.0, "name": "valid"}],
            config,
            _options("skip"),
        )
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (1, 1)
    assert result.row_errors[0].error_message == "DuckDB upsert key column 'id' cannot be NaN."
    assert result.row_errors[0].record_preview == '["id"]'
    assert _rows(path, "SELECT id, name FROM users") == [(1.0, "valid")]


def test_merge_rejects_mixed_python_key_types_before_duckdb_coercion(
    tmp_path: Path,
) -> None:
    path = tmp_path / "merge-mixed-key-types.duckdb"
    _seed(path, "CREATE TABLE users (id VARCHAR UNIQUE, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [
                {"id": 1, "name": "integer"},
                {"id": "1", "name": "string"},
                {"id": 2, "name": "another integer"},
            ],
            config,
            _options("skip"),
        )
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed) == (0, 3)
    assert _rows(path, "SELECT id, name FROM users ORDER BY id") == []


def test_merge_requires_a_matching_unique_or_primary_constraint(tmp_path: Path) -> None:
    path = tmp_path / "no-key.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])

    with pytest.raises(ValueError, match="PRIMARY KEY or UNIQUE"):
        DuckDBDestination().load([{"id": 1, "name": "x"}], config, _options())


def test_merge_rejects_duplicate_upsert_key_columns(tmp_path: Path) -> None:
    path = tmp_path / "duplicate-key-columns.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path, mode="merge", key=["id", "ID"])

    with pytest.raises(ValueError, match="contains duplicate columns"):
        DuckDBDestination().load([{"id": 1, "name": "x"}], config, _options())


def test_duplicate_key_skip_reports_row_and_keeps_valid_rows(tmp_path: Path) -> None:
    path = tmp_path / "skip.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path)
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": 1, "name": "a"}, {"id": 1, "name": "duplicate"}, {"id": 2, "name": "b"}],
            config,
            _options("skip"),
        )
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed, result.skipped) == (2, 1, 0)
    assert result.row_errors[0].batch_index == 1
    assert _rows(path, "SELECT * FROM users ORDER BY id") == [(1, "a"), (2, "b")]


def test_failed_batch_rolls_back_without_removing_earlier_batches(tmp_path: Path) -> None:
    path = tmp_path / "rollback.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path)
    destination = DuckDBDestination()
    try:
        first = destination.load([{"id": 1, "name": "committed"}], config, _options())
        second = destination.load(
            [{"id": 2, "name": "rolled back"}, {"id": 2}],
            config,
            _options("fail"),
        )
    finally:
        destination.reset_write_state(config, _options())

    assert first.success == 1
    assert second.success == 0
    assert second.failed == 2  # the first row was undone with the failed batch
    assert second.unattempted == []
    assert _rows(path, "SELECT * FROM users") == [(1, "committed")]


def test_replace_stages_all_batches_and_cuts_over_once(tmp_path: Path) -> None:
    path = tmp_path / "replace.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR DEFAULT 'default')")
    conn = duckdb.connect(str(path))
    conn.execute("INSERT INTO users VALUES (99, 'old')")
    conn.close()
    config = _config(path)
    options = _options(mode="replace", batch_size=1)
    destination = DuckDBDestination()
    try:
        assert destination.load([{"id": 1, "name": "one"}], config, options).success == 1
        assert destination.load([{"id": 2}], config, options).success == 1
        assert destination._connection is not None
        assert destination._connection.execute("SELECT * FROM users").fetchall() == [(99, "old")]
        finalized = destination.finalize_sync(config, options)
        assert finalized is not None and finalized.failed == 0
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT * FROM users ORDER BY id") == [(1, "one"), (2, "default")]


def test_replace_failure_in_later_batch_keeps_previous_rows(tmp_path: Path) -> None:
    path = tmp_path / "replace-later-failure.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, amount INTEGER)")
    _seed(path, "INSERT INTO users VALUES (99, 99)")
    config = _config(path)
    options = _options(mode="replace", batch_size=1)
    destination = DuckDBDestination()
    try:
        assert destination.load([{"id": 1, "amount": 10}], config, options).success == 1
        failed = destination.load([{"id": 2, "amount": 1.5}], config, options)
        assert failed.failed == 1
        assert destination.finalize_sync(config, options) is None
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT * FROM users") == [(99, 99)]


def test_replace_baseexception_between_batches_keeps_previous_rows(tmp_path: Path) -> None:
    class InjectedKill(BaseException):
        pass

    class KillAfterSecondBatch(DuckDBDestination):
        calls = 0

        def _write_batch(self, *args: Any, **kwargs: Any) -> None:
            super()._write_batch(*args, **kwargs)
            self.calls += 1
            if self.calls == 2:
                raise InjectedKill()

    path = tmp_path / "replace-kill.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    _seed(path, "INSERT INTO users VALUES (99)")
    config = _config(path)
    options = _options(mode="replace", batch_size=1)
    destination = KillAfterSecondBatch()
    try:
        destination.load([{"id": 1}], config, options)
        with pytest.raises(InjectedKill):
            destination.load([{"id": 2}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT * FROM users") == [(99,)]


@pytest.mark.parametrize(
    ("stop_during_batch", "expected"),
    [(1, [(99,)]), (2, [(99,)]), (3, [(1,), (2,), (3,)])],
)
def test_replace_shutdown_keeps_the_old_rows_or_installs_the_whole_snapshot(
    tmp_path: Path, stop_during_batch: int, expected: list[tuple[int]]
) -> None:
    """A stop request during the last batch arrives when every row is already staged, so
    the complete replacement goes in. Never a part of it."""
    path = tmp_path / "replace-shutdown.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    _seed(path, "INSERT INTO users VALUES (99)")

    class Source:
        def extract(self, query: str, profile: Any, **kwargs: Any):
            yield from ({"id": 1}, {"id": 2}, {"id": 3})

        def test_connection(self, profile: Any) -> bool:
            return True

    sync = SyncConfig.model_validate(
        {
            "name": "replace_shutdown",
            "model": "ref('users')",
            "destination": {
                "type": "duckdb",
                "database": str(path),
                "table": "users",
            },
            "sync": {"mode": "replace", "replace_strategy": "truncate", "batch_size": 1},
        }
    )
    stop_event = threading.Event()

    class StopDuringBatch(DuckDBDestination):
        calls = 0

        def load(self, records: list[dict[str, Any]], config: Any, options: SyncOptions):
            result = super().load(records, config, options)
            self.calls += 1
            if self.calls == stop_during_batch:
                stop_event.set()
            return result

    destination = StopDuringBatch()
    result = run_sync(
        sync,
        Source(),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        stop_event=stop_event,
    )

    assert result.interrupted is True
    assert _rows(path, "SELECT * FROM users ORDER BY id") == expected


def test_replace_reads_the_whole_source_again_after_a_rejected_row(tmp_path: Path) -> None:
    """replace has no watermark, even with a cursor_field, so a row that was rejected
    under on_error: skip comes back in the next run."""
    path = tmp_path / "replace-rejected.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, amount INTEGER)")
    queries: list[str] = []

    class Source:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self.rows = rows

        def extract(self, query: str, profile: Any, **kwargs: Any):
            queries.append(query)
            yield from self.rows

        def test_connection(self, profile: Any) -> bool:
            return True

    sync = SyncConfig.model_validate(
        {
            "name": "replace_rejected",
            "model": "SELECT id, amount FROM users",
            "destination": {"type": "duckdb", "database": str(path), "table": "users"},
            "sync": {"mode": "replace", "cursor_field": "id", "on_error": "skip"},
        }
    )
    state = LocalStateManager(tmp_path)
    for amount, expected in ((1.5, [(2, 20)]), (15, [(1, 15), (2, 20)])):
        run_sync(
            sync,
            Source([{"id": 1, "amount": amount}, {"id": 2, "amount": 20}]),
            DuckDBDestination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            state_manager=state,
            observer=StatePersistingObserver(state, None),
        )
        assert _rows(path, "SELECT * FROM users ORDER BY id") == expected
        saved = state.get_last_sync("replace_rejected")
        assert saved is not None and saved.last_cursor_value is None
    assert [query.split("*/")[-1].strip() for query in queries] == [sync.model, sync.model]


def test_replace_empty_source_is_a_noop(tmp_path: Path) -> None:
    path = tmp_path / "replace-empty.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    _seed(path, "INSERT INTO users VALUES (99)")
    config = _config(path)
    options = _options(mode="replace")
    destination = DuckDBDestination()

    assert destination.load([], config, options).total == 0
    assert destination.finalize_sync(config, options) is None


def test_replace_on_error_skip_replaces_with_only_successful_rows(tmp_path: Path) -> None:
    path = tmp_path / "replace-skip.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, amount INTEGER)")
    _seed(path, "INSERT INTO users VALUES (99, 99)")
    config = _config(path)
    options = _options("skip", mode="replace")
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": 1, "amount": 10}, {"id": 2, "amount": 1.5}], config, options
        )
        finalized = destination.finalize_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert result.success == 1 and result.failed == 1
    assert finalized is not None and finalized.failed == 0
    assert _rows(path, "SELECT * FROM users") == [(1, 10)]


def test_replace_preserves_target_constraints_indexes_and_views(tmp_path: Path) -> None:
    path = tmp_path / "replace-objects.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR DEFAULT 'default'); "
        "CREATE INDEX users_name_idx ON users(name); "
        "CREATE VIEW user_names AS SELECT id, name FROM users",
    )
    _seed(path, "INSERT INTO users VALUES (99, 'old')")
    config = _config(path)
    options = _options(mode="replace")
    destination = DuckDBDestination()
    try:
        destination.load([{"id": 1, "name": "new"}], config, options)
        destination.finalize_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT * FROM users") == [(1, "new")]
    assert _rows(path, "SELECT * FROM user_names") == [(1, "new")]
    assert _rows(
        path, "SELECT index_name FROM duckdb_indexes() WHERE index_name = 'users_name_idx'"
    )
    assert _rows(
        path, "SELECT constraint_type FROM duckdb_constraints() WHERE table_name = 'users'"
    )


def test_replace_managed_table_creation(tmp_path: Path) -> None:
    path = tmp_path / "replace-managed.duckdb"
    _seed(path, "SELECT 1")
    config = _config(path, manage_table=True)
    options = _options(mode="replace")
    destination = DuckDBDestination()
    try:
        destination.load([{"id": 1, "name": "new"}], config, options)
        destination.finalize_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT * FROM users") == [(1, "new")]


def test_replace_staging_cleanup_does_not_touch_user_tables(tmp_path: Path) -> None:
    path = tmp_path / "replace-staging-cleanup.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY); "
        "CREATE TABLE __drt_replace_stage_user (note VARCHAR)",
    )
    config = _config(path)
    options = _options(mode="replace")
    destination = DuckDBDestination()
    destination.load([{"id": 1}], config, options)
    destination.reset_write_state(config, options)

    assert _rows(
        path,
        "SELECT table_name FROM duckdb_tables() WHERE table_name LIKE '__drt_replace_stage_%'",
    ) == [("__drt_replace_stage_user",)]


def test_replace_concurrent_run_is_rejected_without_mixing_stages(tmp_path: Path) -> None:
    path = tmp_path / "replace-concurrent.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path)
    options = _options(mode="replace")
    first = DuckDBDestination()
    second = DuckDBDestination()
    try:
        first.load([{"id": 1}], config, options)
        with pytest.raises(DuckDBFileLockedError, match="serialize writers"):
            second.load([{"id": 2}], config, options)
        first.finalize_sync(config, options)
    finally:
        first.reset_write_state(config, options)
        second.reset_write_state(config, options)

    assert _rows(path, "SELECT * FROM users") == [(1,)]


def test_replace_guard_trip_after_loading_keeps_old_rows(tmp_path: Path) -> None:
    path = tmp_path / "replace-guard.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    _seed(path, "INSERT INTO users VALUES (99), (100)")
    config = _config(path)
    options = _options(mode="replace", guards={"max_deletes": 1})
    destination = DuckDBDestination()
    try:
        destination.load([{"id": 1}], config, options)
        with pytest.raises(GuardTripped, match="max_deletes"):
            destination.finalize_sync(config, options)
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT * FROM users ORDER BY id") == [(99,), (100,)]


def _replace(path: Path, rows: list[dict[str, Any]], on_error: str = "fail") -> SyncResult | None:
    config = _config(path)
    options = _options(on_error, mode="replace")
    destination = DuckDBDestination()
    try:
        destination.load(rows, config, options)
        return destination.finalize_sync(config, options)
    finally:
        destination.reset_write_state(config, options)


@pytest.mark.parametrize("key", ["PRIMARY KEY", "UNIQUE"])
def test_replace_keeps_working_when_every_key_comes_back(tmp_path: Path, key: str) -> None:
    """The normal case: DuckDB must delete and insert the same keys in one transaction."""
    path = tmp_path / "replace-same-keys.duckdb"
    _seed(
        path,
        f"CREATE TABLE users (id INTEGER {key}, name VARCHAR); "
        "INSERT INTO users SELECT i, 'old' FROM range(500) r(i)",
    )
    _replace(path, [{"id": index, "name": "new"} for index in range(500)])
    assert _rows(path, "SELECT COUNT(*), COUNT(DISTINCT id), MIN(name) FROM users") == [
        (500, 500, "new")
    ]


def test_replace_refuses_a_unique_index_before_reading_the_source(tmp_path: Path) -> None:
    path = tmp_path / "replace-unique-index.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER, name VARCHAR); "
        "CREATE UNIQUE INDEX users_id ON users(id); INSERT INTO users VALUES (1, 'old')",
    )
    with pytest.raises(ValueError, match="unique index 'users_id'"):
        _replace(path, [{"id": 1, "name": "new"}])
    assert _rows(path, "SELECT * FROM users") == [(1, "old")]


@pytest.mark.parametrize(("key", "refused"), [(" PRIMARY KEY", True), ("", False)])
def test_replace_on_an_old_duckdb_needs_a_table_without_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, key: str, refused: bool
) -> None:
    path = tmp_path / "replace-old-driver.duckdb"
    _seed(path, f"CREATE TABLE users (id INTEGER{key}); INSERT INTO users VALUES (9)")
    monkeypatch.setattr(duckdb, "__version__", "1.2.2")
    if refused:
        with pytest.raises(ValueError, match="duckdb 1.3 or later"):
            _replace(path, [{"id": 1}])
    else:
        _replace(path, [{"id": 1}])
    assert _rows(path, "SELECT id FROM users") == [(9 if refused else 1,)]


@pytest.mark.parametrize("on_error", ["fail", "skip"])
def test_replace_with_duplicate_keys_keeps_the_old_rows(tmp_path: Path, on_error: str) -> None:
    path = tmp_path / "replace-duplicates.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY); INSERT INTO users VALUES (9)")
    with pytest.raises(DuckDBDestinationError, match="old rows are unchanged"):
        _replace(path, [{"id": 1}, {"id": 1}], on_error)
    assert _rows(path, "SELECT * FROM users") == [(9,)]


def test_replace_never_empties_the_table_when_every_row_was_rejected(tmp_path: Path) -> None:
    path = tmp_path / "replace-all-rejected.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER, amount INTEGER); INSERT INTO users VALUES (9, 9)")
    assert _replace(path, [{"id": 1, "amount": 1.5}], "skip") is None
    assert _rows(path, "SELECT * FROM users") == [(9, 9)]


@pytest.mark.parametrize("on_error", ["fail", "skip"])
def test_managed_replace_keeps_rows_whose_column_appears_in_a_later_batch(
    tmp_path: Path, on_error: str
) -> None:
    path = tmp_path / "replace-new-column.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY); INSERT INTO users VALUES (9)")

    class Source:
        def extract(self, query: str, profile: Any, **kwargs: Any):
            yield from ({"id": 1}, {"id": 2, "score": 5}, {"id": 3, "score": 6, "note": "x"})

        def test_connection(self, profile: Any) -> bool:
            return True

    sync = SyncConfig.model_validate(
        {
            "name": "replace_new_column",
            "model": "ref('users')",
            "destination": {
                "type": "duckdb",
                "database": str(path),
                "table": "users",
                "manage_table": True,
                "on_schema_change": "append_new_columns",
            },
            "sync": {"mode": "replace", "batch_size": 1, "on_error": on_error},
        }
    )
    result = run_sync(
        sync,
        Source(),
        DuckDBDestination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
    )
    assert (result.success, result.failed) == (3, 0)
    assert _rows(path, "SELECT id, score, note FROM users ORDER BY id") == [
        (1, None, None),
        (2, 5, None),
        (3, 6, "x"),
    ]


def test_replace_needs_an_existing_table_and_non_empty_rows(tmp_path: Path) -> None:
    path = tmp_path / "replace-missing.duckdb"
    _seed(path, "SELECT 1")
    with pytest.raises(ValueError, match="does not exist"):
        _replace(path, [{"id": 1}])

    _seed(path, "CREATE TABLE users (id INTEGER); INSERT INTO users VALUES (9)")
    with pytest.raises(ValueError, match="no fields to write"):
        _replace(path, [{}])
    assert _rows(path, "SELECT * FROM users") == [(9,)]


def test_an_unclear_commit_is_reported_as_delivery_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "replace-commit.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER); INSERT INTO users VALUES (9)")
    config = _config(path)
    options = _options(mode="replace")
    destination = DuckDBDestination()
    original = destination._execute

    def fail_commit(cur: Any, sql: str, *args: Any) -> Any:
        if sql == "COMMIT":
            raise OSError("disk full")
        return original(cur, sql, *args)

    try:
        destination.load([{"id": 1}], config, options)
        monkeypatch.setattr(destination, "_execute", fail_commit)
        with pytest.raises(DuckDBDestinationError):
            destination.finalize_sync(config, options)
    finally:
        monkeypatch.undo()
        destination.reset_write_state(config, options)
    assert _rows(path, "SELECT * FROM users") == [(9,)]


def test_fail_fast_marks_later_rows_unattempted(tmp_path: Path) -> None:
    path = tmp_path / "unattempted.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path)
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": 1, "name": "a"}, {"id": 1, "name": "bad"}, {"id": 2, "name": "never"}],
            config,
            _options("fail"),
        )
    finally:
        destination.reset_write_state(config, _options("fail"))

    assert result.row_errors[-1].batch_index == 1
    assert result.unattempted == [2]
    assert result.skipped == 1
    assert _rows(path, "SELECT * FROM users") == []


def test_same_path_mutex_is_released_by_reset(tmp_path: Path) -> None:
    path = tmp_path / "mutex.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path)
    first = DuckDBDestination()
    second = DuckDBDestination()
    try:
        first.load([{"id": 1}], config, _options())
        with pytest.raises(DuckDBFileLockedError, match="serialize writers"):
            second.load([{"id": 2}], config, _options())
    finally:
        first.reset_write_state(config, _options())
        second.reset_write_state(config, _options())
    assert second.load([{"id": 2}], config, _options()).success == 1
    second.reset_write_state(config, _options())


def test_empty_batch_is_a_noop_without_claiming_the_file(tmp_path: Path) -> None:
    path = tmp_path / "empty.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path)
    first = DuckDBDestination()
    second = DuckDBDestination()

    assert first.load([], config, _options()).total == 0
    try:
        assert second.load([{"id": 1}], config, _options()).success == 1
    finally:
        first.reset_write_state(config, _options())
        second.reset_write_state(config, _options())


def test_cross_process_file_lock_fails_fast(tmp_path: Path) -> None:
    path = tmp_path / "cross-process.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    script = (
        "import duckdb, sys, time; "
        "c=duckdb.connect(sys.argv[1]); c.execute('BEGIN'); "
        "c.execute(\"INSERT INTO users VALUES (1)\"); print('ready', flush=True); time.sleep(10)"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", script, str(path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    try:
        assert process.stdout is not None
        assert process.stdout.readline().strip() == "ready"
        with pytest.raises(DuckDBFileLockedError, match="Automatic write retry is disabled"):
            DuckDBDestination().load([{"id": 2}], _config(path), _options())
    finally:
        process.terminate()
        process.wait(timeout=5)


def test_qualified_merge_table_uses_real_duckdb(tmp_path: Path) -> None:
    destination = DuckDBDestination()

    path = tmp_path / "qualified-merge.duckdb"
    _seed(
        path,
        "CREATE SCHEMA analytics; "
        "CREATE TABLE analytics.users (id INTEGER PRIMARY KEY, name VARCHAR)",
    )
    config = _config(path, table="ANALYTICS.USERS", mode="merge", key=["id"])
    try:
        result = destination.load([{"id": 1, "name": "first"}], config, _options())
        cached = destination.load([{"id": 1, "name": "updated"}], config, _options())
    finally:
        destination.reset_write_state(config, _options())
    assert (result.success, cached.success) == (1, 1)
    assert _rows(path, "SELECT * FROM analytics.users") == [(1, "updated")]


def test_read_back_helpers_are_real_and_read_only(tmp_path: Path) -> None:
    path = tmp_path / "read-back.duckdb"
    _seed(
        path,
        "CREATE SCHEMA analytics; "
        "CREATE TABLE analytics.users "
        "(id INTEGER PRIMARY KEY, region VARCHAR, name VARCHAR); "
        "INSERT INTO analytics.users VALUES (1, 'apac', 'Ada'), (2, 'emea', 'Bea')",
    )
    config = _config(path, table="analytics.users", mode="merge", key=["id"])

    from drt.destinations.base import QueryableDestination

    assert isinstance(DuckDBDestination(), QueryableDestination)
    assert is_queryable(config)
    assert get_table_name(config) == '"analytics"."users"'
    assert execute_test_query(config, 'SELECT COUNT(*) FROM "analytics"."users"') == 2
    assert fetch_rows(config, 'SELECT * FROM "analytics"."users"', columns=[]) == [
        {"id": 1, "region": "apac", "name": "Ada"},
        {"id": 2, "region": "emea", "name": "Bea"},
    ]
    assert fetch_rows_by_keys(
        config,
        ["id"],
        [(2,), (1,)],
        columns=["id", "name"],
        batch_size=1,
    ) == [{"id": 2, "name": "Bea"}, {"id": 1, "name": "Ada"}]
    assert fetch_all_keys(config, ["id"], ["region"], [("apac",)]) == [(1,)]

    diff = compute_diff(
        [{"id": 1, "name": "Ada Lovelace"}, {"id": 3, "name": "Cy"}],
        config,
        _options(),
        limit=20,
    )
    assert diff.supported is True
    assert diff.added == [{"id": 3, "name": "Cy"}]
    assert diff.updated == [({"id": 1, "name": "Ada"}, {"id": 1, "name": "Ada Lovelace"})]


def test_duckdb_composite_read_back_and_scoped_key_queries(tmp_path: Path) -> None:
    path = tmp_path / "composite-read-back.duckdb"
    _seed(
        path,
        "CREATE TABLE users ("
        "tenant_id INTEGER, user_id INTEGER, region VARCHAR, tier VARCHAR, name VARCHAR, "
        "PRIMARY KEY (tenant_id, user_id)); "
        "INSERT INTO users VALUES "
        "(1, 10, 'apac', 'gold', 'Ada'), "
        "(1, 11, 'emea', 'silver', 'Bea'), "
        "(2, 10, 'apac', 'gold', 'Cy')",
    )
    config = _config(path, mode="merge", key=["tenant_id", "user_id"])

    assert fetch_rows_by_keys(
        config,
        ["tenant_id", "user_id"],
        [(1, 11), (2, 10)],
        columns=["tenant_id", "user_id", "name"],
        batch_size=1,
    ) == [
        {"tenant_id": 1, "user_id": 11, "name": "Bea"},
        {"tenant_id": 2, "user_id": 10, "name": "Cy"},
    ]
    assert fetch_all_keys(
        config,
        ["tenant_id", "user_id"],
        scope_cols=["region", "tier"],
        scopes=[("apac", "gold"), ("emea", "silver")],
    ) == [(1, 10), (1, 11), (2, 10)]


def test_duckdb_read_back_reports_missing_key_and_duplicate_aliases(tmp_path: Path) -> None:
    path = tmp_path / "read-back-errors.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])

    with pytest.raises(ValueError, match="read-back key column 'missing' is not present"):
        validate_read_back_keys(config, ["missing"])

    with pytest.raises(ValueError, match="ambiguous after case-insensitive matching"):
        fetch_rows(config, "SELECT 1 AS id, 2 AS ID", columns=[], field_hint=["id"])


def test_duckdb_case_insensitive_json_binding_uses_catalog_type(tmp_path: Path) -> None:
    path = tmp_path / "case-insensitive-json.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, Payload JSON)")
    config = _config(path)
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "payload": {"a": 1}}], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert result.success == 1
    assert _rows(path, "SELECT Payload::VARCHAR FROM users") == [('{"a": 1}',)]


def test_compute_diff_duckdb_json_is_unavailable(tmp_path: Path) -> None:
    """JSON is intentionally outside the exact diff contract."""
    path = tmp_path / "json-text-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, payload JSON); "
        "INSERT INTO users VALUES (1, '{\"a\":1}'), (2, '\"x\"')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    exact_text = compute_diff([{"id": 1, "payload": '{"a":1}'}], config, _options())
    assert not exact_text.supported
    assert "JSON" in (exact_text.fallback_reason or "")


def test_compute_diff_duckdb_json_scalars_are_unavailable(
    tmp_path: Path,
) -> None:
    """JSON scalars are not made diffable by serializing them in the engine."""
    path = tmp_path / "json-scalar-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users ("
        "id INTEGER PRIMARY KEY, bool_value JSON, int_value JSON, "
        "float_value JSON, string_value JSON"
        "); INSERT INTO users VALUES (1, 'true', '1', '1.5', '\"x\"')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    equal = compute_diff(
        [
            {
                "id": 1,
                "bool_value": True,
                "int_value": 1,
                "float_value": 1.5,
                "string_value": '"x"',
            }
        ],
        config,
        _options(),
    )
    assert not equal.supported
    assert "JSON" in (equal.fallback_reason or "")


def test_compute_diff_duckdb_decimal_value_is_exact_across_source_scale(
    tmp_path: Path,
) -> None:
    """Trailing source zeroes do not change an exactly representable DECIMAL value."""
    path = tmp_path / "decimal-rounding-diff.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, value DECIMAL(10, 2))")
    config = _config(path, table="users", mode="merge", key=["id"])
    destination = DuckDBDestination()
    try:
        write_result = destination.load([{"id": 1, "value": Decimal("12.34")}], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert write_result.failed == 0
    result = compute_diff([{"id": 1, "value": Decimal("12.340")}], config, _options())
    assert result.supported
    assert result.added == []
    assert result.updated == []
    assert result.fallback_reason is None

    plan = build_plan(
        result,
        sync_name="users",
        sync_mode="full",
        match_policy="upsert",
        destination="duckdb",
        config_fingerprint="sha256:config",
        environment_fingerprint="sha256:environment",
        plan_key=b"test-key",
        drt_version="test",
        key_columns=["id"],
    )
    assert plan.available
    assert plan.unavailable_reason is None

    rounded = compute_diff([{"id": 1, "value": Decimal("12.345")}], config, _options())
    assert not rounded.supported
    assert "round-trip" in (rounded.fallback_reason or "")

    non_finite = compute_diff([{"id": 1, "value": Decimal("NaN")}], config, _options())
    assert not non_finite.supported
    assert "not an exact DECIMAL(10,2) round-trip" in (non_finite.fallback_reason or "")


@pytest.mark.parametrize(
    ("column_type", "value"),
    [
        ("BOOLEAN", True),
        ("TINYINT", 8),
        ("SMALLINT", 800),
        ("INTEGER", 80000),
        ("BIGINT", 8000000000),
        ("HUGEINT", 80000000000000000000),
        ("UTINYINT", 8),
        ("USMALLINT", 800),
        ("UINTEGER", 80000),
        ("UBIGINT", 8000000000),
        ("VARCHAR", "round-trip"),
        ("DOUBLE", 1.5),
        ("FLOAT", 0.5),
        ("TIME", dt.time(3, 4, 5, 123456)),
        ("UUID", uuid.UUID("12345678-1234-5678-1234-567812345678")),
        ("BLOB", b"\x00\xff"),
        ("DATE", dt.date(2026, 1, 2)),
        ("TIMESTAMP", dt.datetime(2026, 1, 2, 3, 4, 5, 123456)),
    ],
)
def test_compute_diff_duckdb_supported_type_round_trip(
    tmp_path: Path, column_type: str, value: Any
) -> None:
    """A value read back from DuckDB compares equal to the value the writer bound."""
    path = tmp_path / f"round-trip-{column_type.replace(' ', '-').lower()}.duckdb"
    _seed(path, f"CREATE TABLE users (id INTEGER PRIMARY KEY, value {column_type})")
    config = _config(path, table="users", mode="merge", key=["id"])
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "value": value}], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert result.failed == 0
    diff = compute_diff([{"id": 1, "value": value}], config, _options())
    assert diff.updated == []


def test_compute_diff_duckdb_decimal_key_compares_exact_decimal_value(
    tmp_path: Path,
) -> None:
    path = tmp_path / "decimal-key-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id DECIMAL(10, 2) UNIQUE, name VARCHAR); "
        "INSERT INTO users VALUES (12.34, 'Ada')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    result = compute_diff([{"id": Decimal("12.340"), "name": "Ada"}], config, _options())
    assert result.supported
    assert result.updated == []


def test_compute_diff_duckdb_decimal_scale_rounding_and_null_contract(
    tmp_path: Path,
) -> None:
    path = tmp_path / "decimal-diff-contract.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, amount DECIMAL(10, 2)); "
        "INSERT INTO users VALUES (1, 12.34), (2, NULL)",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    unchanged = compute_diff(
        [{"id": 1, "amount": Decimal("12.340")}, {"id": 2, "amount": None}],
        config,
        _options(),
    )
    assert unchanged.supported and unchanged.updated == []

    changed = compute_diff([{"id": 1, "amount": Decimal("12.35")}], config, _options())
    assert changed.supported
    assert changed.updated == [
        ({"id": 1, "amount": Decimal("12.34")}, {"id": 1, "amount": Decimal("12.35")})
    ]

    rounded = compute_diff([{"id": 1, "amount": Decimal("12.345")}], config, _options())
    assert not rounded.supported
    assert rounded.updated == []
    assert "round-trip" in (rounded.fallback_reason or "")


@pytest.mark.parametrize(
    ("column_type", "stored_value", "source_value"),
    [
        ("DECIMAL(38, 0)", "100", Decimal("1E+2")),
        ("DECIMAL(38, 5)", "0", Decimal("0E-5")),
        ("DECIMAL(38, 5)", "0.01230", Decimal("1.230E-2")),
        (
            "DECIMAL(38, 0)",
            "10000000000000000000000000000000000000",
            Decimal("1E+37"),
        ),
    ],
)
def test_compute_diff_duckdb_decimal_key_binds_plain_decimal_exponents(
    tmp_path: Path, column_type: str, stored_value: str, source_value: Decimal
) -> None:
    path = tmp_path / "decimal-key-exponents.duckdb"
    _seed(
        path,
        f"CREATE TABLE users (id {column_type} UNIQUE, name VARCHAR); "
        f"INSERT INTO users VALUES ({stored_value}, 'Ada')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    result = compute_diff([{"id": source_value, "name": "Ada"}], config, _options())

    assert result.supported
    assert result.added == []
    assert result.updated == []


def test_compute_diff_duckdb_default_binary_varchar_key_is_exact(
    tmp_path: Path,
) -> None:
    path = tmp_path / "binary-key-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id VARCHAR UNIQUE, name VARCHAR); "
        "INSERT INTO users VALUES ('Ada\\x00é ', 'Ada')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    assert validate_read_back_keys(config, ["id"]) == ["id"]
    same = compute_diff([{"id": "Ada\x00é ", "name": "Ada"}], config, _options())
    assert same.supported and same.updated == []

    different = compute_diff([{"id": "ada\x00é ", "name": "Ada"}], config, _options())
    assert different.supported
    assert different.added == [{"id": "ada\x00é ", "name": "Ada"}]


@pytest.mark.parametrize("collation", ["NOCASE", "NOACCENT"])
def test_compute_diff_duckdb_collated_varchar_key_is_unavailable(
    tmp_path: Path,
    collation: str,
) -> None:
    path = tmp_path / "collated-key-diff.duckdb"
    _seed(
        path,
        f"CREATE TABLE users (id VARCHAR COLLATE {collation} UNIQUE, name VARCHAR); "
        "INSERT INTO users VALUES ('Ada', 'Ada')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    result = compute_diff([{"id": "ada", "name": "Ada"}], config, _options())

    assert not result.supported
    assert result.added == []
    assert "key column 'id'" in (result.fallback_reason or "")
    assert "VARCHAR" in (result.fallback_reason or "")
    assert "collation" in (result.fallback_reason or "")

    plan = build_plan(
        result,
        sync_name="users",
        sync_mode="full",
        match_policy="upsert",
        destination="duckdb",
        config_fingerprint="sha256:config",
        environment_fingerprint="sha256:environment",
        plan_key=b"test-key",
        drt_version="test",
        key_columns=["id"],
    )
    assert not plan.available
    assert plan.unavailable_reason == result.fallback_reason


@pytest.mark.parametrize(
    "record",
    [{"name": "missing"}, {"id": None, "name": "null"}],
)
def test_compute_diff_duckdb_rejects_null_or_missing_merge_key(
    tmp_path: Path, record: dict[str, Any]
) -> None:
    path = tmp_path / "null-merge-key-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER UNIQUE, name VARCHAR); INSERT INTO users VALUES (1, 'Ada')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    with pytest.raises(ValueError, match="DuckDB upsert key column 'id' is NULL or missing"):
        compute_diff([record], config, _options())


def test_compute_diff_duckdb_rejects_null_destination_merge_key(tmp_path: Path) -> None:
    path = tmp_path / "null-destination-key-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER UNIQUE, name VARCHAR); "
        "INSERT INTO users VALUES (NULL, 'unkeyed')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    with pytest.raises(ValueError, match="DuckDB upsert key column 'id' is NULL or missing"):
        compute_diff([{"id": 1, "name": "Ada"}], config, SyncOptions(mode="replace"))


def test_compute_diff_duckdb_uuid_key_compares_uuid_values(tmp_path: Path) -> None:
    path = tmp_path / "uuid-key-diff.duckdb"
    _seed(path, "CREATE TABLE users (id UUID UNIQUE, name VARCHAR)")
    config = _config(path, table="users", mode="merge", key=["id"])

    value = uuid.UUID("12345678-1234-5678-1234-567812345678")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": value, "name": "Ada"}], config, _options())
    finally:
        destination.reset_write_state(config, _options())
    assert result.failed == 0
    diff = compute_diff([{"id": value, "name": "Ada"}], config, _options())
    assert diff.supported
    assert diff.updated == []


def test_duckdb_uhugeint_writes_and_is_allowed_as_a_key(tmp_path: Path) -> None:
    path = tmp_path / "uhugeint-key.duckdb"
    _seed(path, "CREATE TABLE users (id UHUGEINT UNIQUE, name VARCHAR)")
    config = _config(path, table="users", mode="merge", key=["id"])
    value = 2**127 + 1
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": value, "name": "Ada"}], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert result.failed == 0
    assert validate_read_back_keys(config, ["id"]) == ["id"]
    diff = compute_diff([{"id": value, "name": "Ada"}], config, _options())
    assert diff.supported and diff.updated == []


@pytest.mark.parametrize(
    ("column_type", "sql_value", "source_value"),
    [
        ("INTERVAL", "INTERVAL '1 day'", dt.timedelta(days=1)),
        ("INTEGER[]", "[1, 2]", [1, 2]),
        ("STRUCT(a INTEGER)", "{'a': 1}", {"a": 1}),
        ("JSON", "'1'", 1),
    ],
)
def test_compute_diff_duckdb_unsupported_types_are_unavailable(
    tmp_path: Path, column_type: str, sql_value: str, source_value: Any
) -> None:
    path = tmp_path / f"unsupported-{column_type.replace(' ', '-').lower()}.duckdb"
    _seed(
        path,
        f"CREATE TABLE users (id INTEGER PRIMARY KEY, value {column_type}); "
        f"INSERT INTO users VALUES (1, {sql_value})",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    result = compute_diff([{"id": 1, "value": source_value}], config, _options())

    assert not result.supported
    assert result.added == []
    assert result.updated == []
    expected_type = (
        "TIMESTAMP WITH TIME ZONE" if column_type == "TIMESTAMPTZ" else column_type.upper()
    )
    assert expected_type in (result.fallback_reason or "")
    assert "type coercion is not attempted" in (result.fallback_reason or "")


def test_compute_diff_duckdb_key_cast_is_unavailable_not_added(tmp_path: Path) -> None:
    path = tmp_path / "key-cast-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR); "
        "INSERT INTO users VALUES (1, 'Ada')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    result = compute_diff([{"id": "1", "name": "Ada"}], config, _options())

    assert not result.supported
    assert result.added == []
    assert "source column 'id'" in (result.fallback_reason or "")
    assert "INTEGER" in (result.fallback_reason or "")

    plan = build_plan(
        result,
        sync_name="users",
        sync_mode="full",
        match_policy="upsert",
        destination="duckdb",
        config_fingerprint="sha256:config",
        environment_fingerprint="sha256:environment",
        plan_key=b"test-key",
        drt_version="test",
        key_columns=["id"],
    )
    assert not plan.available
    assert plan.unavailable_reason == result.fallback_reason


def test_compute_diff_duckdb_dst_aware_value_is_unavailable(tmp_path: Path) -> None:
    path = tmp_path / "dst-timestamp-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, event_ts TIMESTAMP); "
        "INSERT INTO users VALUES (1, TIMESTAMP '2026-03-29 01:30:00')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    result = compute_diff(
        [
            {
                "id": 1,
                "event_ts": dt.datetime(2026, 3, 29, 3, 30, tzinfo=ZoneInfo("Europe/Berlin")),
            }
        ],
        config,
        _options(),
    )

    assert not result.supported
    assert "event_ts" in (result.fallback_reason or "")
    assert "TIMESTAMP" in (result.fallback_reason or "")
    assert "type coercion is not attempted" in (result.fallback_reason or "")


def test_compute_diff_duckdb_boolean_binding_matches_writer(tmp_path: Path) -> None:
    path = tmp_path / "boolean-binding-diff.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, value BOOLEAN)")
    config = _config(path, table="users", mode="merge", key=["id"])
    records = [
        {"id": 1, "value": "yes"},
        {"id": 2, "value": "1"},
        {"id": 3, "value": "true"},
        {"id": 4, "value": "t"},
        {"id": 5, "value": "no"},
        {"id": 6, "value": "0"},
        {"id": 7, "value": "false"},
        {"id": 8, "value": "f"},
    ]
    destination = DuckDBDestination()
    try:
        result = destination.load(records, config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options())

    assert result.failed == len(records)
    assert _rows(path, "SELECT id, value FROM users ORDER BY id") == []
    unsupported = compute_diff(records, config, _options())
    assert not unsupported.supported
    assert "BOOLEAN" in (unsupported.fallback_reason or "")


def test_compute_diff_duckdb_float_nan_and_infinity_are_exact(tmp_path: Path) -> None:
    path = tmp_path / "nan-diff.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, value DOUBLE)")
    config = _config(path, table="users", mode="merge", key=["id"])
    records = [
        {"id": 1, "value": float("nan")},
        {"id": 2, "value": float("inf")},
        {"id": 3, "value": float("-inf")},
    ]
    destination = DuckDBDestination()
    try:
        result = destination.load(records, config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert result.failed == 0
    result = compute_diff(records, config, _options())
    assert result.supported
    assert result.updated == []


def test_compute_diff_duckdb_read_failure_is_unavailable_not_empty(tmp_path: Path) -> None:
    path = tmp_path / "not-a-database.duckdb"
    path.write_bytes(b"this is not a DuckDB database")
    config = _config(path, mode="merge", key=["id"])

    result = compute_diff([{"id": 1, "name": "Ada"}], config, _options())

    assert result.supported is False
    assert result.total_destination_rows is None
    assert result.added == []
    assert result.updated == []
    assert result.deleted == []
    assert result.fallback_reason == (
        "could not read the DuckDB destination for the diff: IOException"
    )


def test_compute_diff_duckdb_replace_reports_physical_deletes(tmp_path: Path) -> None:
    path = tmp_path / "replace-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR); "
        "INSERT INTO users VALUES (1, 'Ada'), (2, 'Bea')",
    )
    config = _config(path, mode="merge", key=["id"])

    result = compute_diff(
        [{"id": 1, "name": "Ada"}],
        config,
        SyncOptions(mode="replace"),
    )

    assert result.deleted == [{"id": 2, "name": "Bea"}]
    assert result.delete_reason == "replace"


def test_compute_diff_duckdb_enum_is_exact_string_type(tmp_path: Path) -> None:
    path = tmp_path / "enum-diff.duckdb"
    _seed(
        path,
        "CREATE TYPE mood AS ENUM ('sad', 'happy'); "
        "CREATE TABLE users (id INTEGER PRIMARY KEY, mood mood); "
        "INSERT INTO users VALUES (1, 'happy')",
    )
    config = _config(path, mode="merge", key=["id"])

    result = compute_diff([{"id": 1, "mood": "happy"}], config, _options())

    assert result.supported
    assert result.updated == []


def test_compute_diff_and_plan_duckdb_enum_key_are_exact(tmp_path: Path) -> None:
    path = tmp_path / "enum-key-plan.duckdb"
    _seed(
        path,
        "CREATE TYPE mood AS ENUM ('sad', 'happy'); "
        "CREATE TABLE users (mood mood UNIQUE, name VARCHAR); "
        "INSERT INTO users VALUES ('happy', 'Ada')",
    )
    config = _config(path, mode="merge", key=["mood"])

    assert validate_read_back_keys(config, ["mood"]) == ["mood"]
    diff = compute_diff(
        [{"mood": "happy", "name": "Ada Lovelace"}, {"mood": "sad", "name": "Bea"}],
        config,
        _options(),
    )

    assert diff.supported
    assert diff.added == [{"mood": "sad", "name": "Bea"}]
    assert diff.updated == [
        ({"mood": "happy", "name": "Ada"}, {"mood": "happy", "name": "Ada Lovelace"})
    ]

    plan = build_plan(
        diff,
        sync_name="users",
        sync_mode="full",
        match_policy="upsert",
        destination="duckdb",
        config_fingerprint="sha256:config",
        environment_fingerprint="sha256:environment",
        plan_key=b"test-key",
        drt_version="test",
        key_columns=["mood"],
    )
    assert plan.available
    assert plan.summary["create"] == 1
    assert plan.summary["update"] == 1


def test_duckdb_enum_key_allows_unrelated_collated_varchar_column(tmp_path: Path) -> None:
    path = tmp_path / "enum-key-collated-column.duckdb"
    _seed(
        path,
        "CREATE TYPE mood AS ENUM ('sad', 'happy'); "
        "CREATE TABLE users (mood mood UNIQUE, name VARCHAR COLLATE NOCASE); "
        "INSERT INTO users VALUES ('happy', 'Ada')",
    )
    config = _config(path, mode="merge", key=["mood"])

    assert validate_read_back_keys(config, ["mood"]) == ["mood"]
    result = compute_diff([{"mood": "happy", "name": "Ada Lovelace"}], config, _options())

    assert result.supported
    assert result.added == []
    assert result.updated == [
        ({"mood": "happy", "name": "Ada"}, {"mood": "happy", "name": "Ada Lovelace"})
    ]


def test_duckdb_enum_rejects_values_outside_declared_labels(tmp_path: Path) -> None:
    path = tmp_path / "enum-write.duckdb"
    _seed(path, "CREATE TYPE mood AS ENUM ('sad', 'happy'); CREATE TABLE users (mood mood)")
    config = _config(path, table="users")
    destination = DuckDBDestination()
    try:
        result = destination.load([{"mood": "angry"}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert result.failed == 1
    assert "ENUM value is not one of its declared labels" in result.row_errors[0].error_message


@pytest.mark.parametrize(
    ("column_type", "value"),
    [("INTEGER[]", [1]), ("STRUCT(a INTEGER)", {"a": 1})],
)
def test_compute_diff_duckdb_nested_type_is_unavailable(
    tmp_path: Path, column_type: str, value: Any
) -> None:
    path = tmp_path / "unsupported-diff.duckdb"
    _seed(path, f"CREATE TABLE users (id INTEGER PRIMARY KEY, value {column_type})")
    config = _config(path, table="users", mode="merge", key=["id"])

    result = compute_diff([{"id": 1, "value": value}], config, _options())

    assert not result.supported
    assert "type coercion is not attempted" in (result.fallback_reason or "")


@pytest.mark.parametrize(
    ("column_type", "value"),
    [
        ("DECIMAL(10, 2)[]", [Decimal("1.23")]),
        ("STRUCT(event_ts TIMESTAMP)", {"event_ts": dt.datetime(2026, 1, 1)}),
        ("STRUCT(ratio FLOAT)", {"ratio": 0.5}),
    ],
)
def test_compute_diff_nested_scalar_contract_is_unavailable_consistently(
    tmp_path: Path, column_type: str, value: Any
) -> None:
    path = tmp_path / "nested-scalar-contract-diff.duckdb"
    _seed(path, f"CREATE TABLE users (id INTEGER PRIMARY KEY, value {column_type})")
    config = _config(path, table="users", mode="merge", key=["id"])

    result = compute_diff([{"id": 1, "value": value}], config, _options())

    assert not result.supported
    assert "nested DECIMAL/temporal values are not supported yet" in (result.fallback_reason or "")
    plan = build_plan(
        result,
        sync_name="users",
        sync_mode="full",
        match_policy="upsert",
        destination="duckdb",
        config_fingerprint="sha256:config",
        environment_fingerprint="sha256:environment",
        plan_key=b"test-key",
        drt_version="test",
        key_columns=["id"],
    )
    assert not plan.available
    assert plan.unavailable_reason == result.fallback_reason


def test_duckdb_nested_container_key_is_unavailable_to_diff_and_plan(tmp_path: Path) -> None:
    path = tmp_path / "nested-key-diff.duckdb"
    _seed(path, "CREATE TABLE users (id DECIMAL(10, 2)[], name VARCHAR)")
    config = _config(path, table="users", mode="merge", key=["id"])

    with pytest.raises(ValueError, match="nested container columns are not supported"):
        validate_read_back_keys(config, ["id"])


def test_compute_diff_refuses_keyed_read_back_from_duckdb_view(tmp_path: Path) -> None:
    path = tmp_path / "view-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users_base (id INTEGER, name VARCHAR); "
        "INSERT INTO users_base VALUES (1, 'Ada'); "
        "CREATE VIEW users AS SELECT * FROM users_base",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    with pytest.raises(ValueError, match=r"target 'users' is a view.*merge cannot target a view"):
        validate_read_back_keys(config, ["id"])


def test_compute_diff_requires_matching_merge_constraint(tmp_path: Path) -> None:
    path = tmp_path / "no-key-diff.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER, name VARCHAR)")
    config = _config(path, table="users", mode="merge", key=["id"])

    with pytest.raises(
        ValueError,
        match=(
            r"DuckDB destination upsert_key \['id'\] must match a PRIMARY KEY "
            r"or UNIQUE constraint on table 'users'\."
        ),
    ):
        compute_diff([{"id": 1, "name": "Ada"}], config, _options())


def test_compute_diff_resolves_duckdb_upsert_key_case_insensitively(tmp_path: Path) -> None:
    path = tmp_path / "case-insensitive-key-diff.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR); "
        "INSERT INTO users VALUES (1, 'Ada')",
    )
    config = _config(path, table="users", mode="merge", key=["id"])

    diff = compute_diff(
        [{"ID": 2, "name": "Bea"}],
        config,
        _options(),
    )

    assert diff.added == [{"id": 2, "name": "Bea"}]
    plan = build_plan(
        diff,
        sync_name="users",
        sync_mode="full",
        match_policy="upsert",
        destination="duckdb",
        config_fingerprint="sha256:config",
        environment_fingerprint="sha256:environment",
        plan_key=b"test-key",
        drt_version="test",
        key_columns=["id"],
    )
    assert plan.entries[0].key == {"id": 2}


def test_compute_diff_rejects_ambiguous_case_insensitive_key(tmp_path: Path) -> None:
    path = tmp_path / "ambiguous-key-diff.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path, table="users", mode="merge", key=["id"])

    with pytest.raises(ValueError, match="ambiguous.*case-insensitive"):
        compute_diff([{"id": 1, "ID": 1, "name": "Ada"}], config, _options())


def test_compute_diff_rejects_duplicate_logical_read_back_keys(tmp_path: Path) -> None:
    path = tmp_path / "duplicate-logical-key-diff.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path, table="users", mode="merge", key=["id", "ID"])

    with pytest.raises(ValueError, match="duplicate logical column 'id'"):
        compute_diff([{"id": 1, "name": "Ada"}], config, _options())


def test_compute_diff_rejects_json_object_upsert_key(tmp_path: Path) -> None:
    path = tmp_path / "json-key.duckdb"
    _seed(path, "CREATE TABLE users (id JSON UNIQUE, name VARCHAR)")
    config = _config(path, table="users", mode="merge", key=["id"])

    with pytest.raises(ValueError, match="JSON-typed columns.*upsert_key"):
        compute_diff([{"id": "1", "name": "Alice"}], config, _options())


def test_compute_diff_allows_unused_json_upsert_key_for_append_only(tmp_path: Path) -> None:
    path = tmp_path / "json-key-insert.duckdb"
    _seed(path, "CREATE TABLE users (id JSON UNIQUE, name VARCHAR)")
    config = _config(path, table="users", mode="insert", key=["id"])

    diff = compute_diff([{"id": "1", "name": "Alice"}], config, _options())

    assert diff.inserted == [{"id": "1", "name": "Alice"}]
    assert diff.total_destination_rows is None


def test_merge_rejects_json_typed_upsert_key_at_validation(tmp_path: Path) -> None:
    path = tmp_path / "json-key-load.duckdb"
    _seed(path, "CREATE TABLE users (id JSON UNIQUE, name VARCHAR)")
    config = _config(path, table="users", mode="merge", key=["id"])
    destination = DuckDBDestination()

    try:
        with pytest.raises(ValueError, match="JSON-typed columns.*upsert_key"):
            destination.load([{"id": "1", "name": "Alice"}], config, _options())
    finally:
        destination.reset_write_state(config, _options())


def test_read_back_does_not_create_a_missing_database(tmp_path: Path) -> None:
    path = tmp_path / "not-created.duckdb"
    config = _config(path, table="users", mode="merge", key=["id"])

    with pytest.raises(FileNotFoundError, match="does not exist"):
        execute_test_query(config, "SELECT 1")
    assert not path.exists()


def test_merge_key_only_row_uses_do_nothing_and_missing_inputs_are_actionable(
    tmp_path: Path,
) -> None:
    path = tmp_path / "merge-inputs.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = _config(path, mode="merge", key=["id"])
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1}], config, _options())
        duplicate = destination.load([{"id": 1}], config, _options())
    finally:
        destination.reset_write_state(config, _options())
    assert (result.success, duplicate.success) == (1, 1)
    assert _rows(path, "SELECT * FROM users") == [(1, None)]

    missing_table = DuckDBDestination()
    missing_config = _config(path, table="does_not_exist", mode="merge", key=["id"])
    try:
        with pytest.raises(ValueError, match="does_not_exist"):
            missing_table.load([{"id": 1}], missing_config, _options())
    finally:
        missing_table.reset_write_state(missing_config, _options())

    missing_key = DuckDBDestination()
    missing_key_config = _config(path, mode="merge", key=["not_a_column"])
    try:
        with pytest.raises(ValueError, match="not_a_column.*not present"):
            missing_key.load([{"not_a_column": 1}], missing_key_config, _options())
    finally:
        missing_key.reset_write_state(missing_key_config, _options())

    connection = duckdb.connect(str(path))
    cursor = connection.cursor()

    class EmptyMetadataCursor:
        def execute(self, query: str, *params: Any) -> Any:
            cursor.execute(query, *params)
            return self

        def fetchall(self) -> list[Any]:
            return []

    defensive_destination = DuckDBDestination()
    try:
        with pytest.raises(ValueError, match="users.*create the table first"):
            defensive_destination._validate_merge_target(EmptyMetadataCursor(), config, _options())
    finally:
        cursor.close()
        connection.close()


def test_switching_database_requires_reset(tmp_path: Path) -> None:
    first_path = tmp_path / "first.duckdb"
    second_path = tmp_path / "second.duckdb"
    _seed(first_path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    _seed(second_path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    destination = DuckDBDestination()
    first_config = _config(first_path)
    second_config = _config(second_path)
    try:
        assert destination.load([{"id": 1}], first_config, _options()).success == 1
        with pytest.raises(DuckDBDestinationError, match="cannot switch database paths"):
            destination.load([{"id": 2}], second_config, _options())
    finally:
        destination.reset_write_state(first_config, _options())


def test_non_lock_connection_failure_is_not_reclassified(tmp_path: Path) -> None:
    directory = tmp_path / "not-a-database"
    directory.mkdir()
    config = _config(directory)
    destination = DuckDBDestination()
    with pytest.raises(duckdb.IOException, match="Is a directory"):
        destination.load([{"id": 1}], config, _options())

    path = tmp_path / "after-failure.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path)
    try:
        assert destination.load([{"id": 1}], config, _options()).success == 1
    finally:
        destination.reset_write_state(config, _options())


def test_empty_record_is_rejected_without_writing_or_leaking_target_details(
    tmp_path: Path,
) -> None:
    path = tmp_path / "empty-record.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path)
    destination = DuckDBDestination()
    try:
        with pytest.raises(ValueError, match="index 0.*no fields to write") as caught:
            destination.load([{}], config, _options())
    finally:
        destination.reset_write_state(config, _options())
    assert str(path) not in str(caught.value)
    assert _rows(path, "SELECT * FROM users") == []


def test_empty_record_is_a_row_error_under_skip_and_valid_rows_are_written(
    tmp_path: Path,
) -> None:
    path = tmp_path / "empty-record-skip.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path)
    destination = DuckDBDestination()
    try:
        result = destination.load(
            [{"id": 1}, {}, {"id": 2}],
            config,
            _options("skip"),
        )
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert (result.success, result.failed, result.skipped) == (2, 1, 0)
    assert result.row_errors[0].batch_index == 1
    assert "no fields to write" in result.row_errors[0].error_message
    assert _rows(path, "SELECT * FROM users ORDER BY id") == [(1,), (2,)]


def test_normal_batch_commit_failure_resets_connection_for_next_batch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "batch-commit-reset.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    first_connection = duckdb.connect(str(path))

    def fail_after_commit(query: str) -> None:
        if "COMMIT" in query.upper():
            raise RuntimeError("commit transport failed after persistence")

    first_proxy = _ConnectionProxy(first_connection, on_execute_after=fail_after_commit)
    first_connect = True

    def connect(_database: str) -> Any:
        nonlocal first_connect
        if first_connect:
            first_connect = False
            return first_proxy
        return duckdb.connect(str(path))

    driver = SimpleNamespace(connect=connect)
    destination = DuckDBDestination()
    monkeypatch.setattr(destination, "_driver", lambda: driver)
    config = _config(path)
    try:
        with pytest.raises(DuckDBDestinationError, match="delivery is unknown"):
            destination.load([{"id": 1}], config, _options())
        assert destination._connection is None
    finally:
        destination.reset_write_state(config, _options())

    assert _rows(path, "SELECT * FROM users") == [(1,)]

    assert destination.load([{"id": 2}], config, _options()).success == 1
    destination.reset_write_state(config, _options())
    assert _rows(path, "SELECT * FROM users ORDER BY id") == [(1,), (2,)]


def test_fail_fast_row_error_is_stable_and_does_not_leak_batch_values(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "commit-error.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    real_connection = duckdb.connect(str(path))
    rollback_count = 0

    def fail_commit_then_rollback(query: str) -> None:
        nonlocal rollback_count
        if "COMMIT" in query.upper():
            raise RuntimeError("commit transport failed")
        if "ROLLBACK" in query.upper():
            rollback_count += 1
            if rollback_count == 1:
                raise RuntimeError("rollback transport failed")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute=fail_commit_then_rollback,
    )
    config = _config(path)
    try:
        with pytest.raises(DuckDBDestinationError) as caught:
            destination.load([{"id": 1, "name": "secret-value"}], config, _options())
    finally:
        destination.reset_write_state(config, _options())
    assert str(caught.value) == (
        "DuckDB batch commit failed; delivery is unknown and no automatic write retry was "
        "attempted. Inspect the target before replaying."
    )
    assert str(path) not in str(caught.value)
    assert "secret-value" not in str(caught.value)
    assert _rows(path, "SELECT * FROM users") == []


def test_initial_rollback_failure_is_delivery_unknown_and_resets_connection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "initial-rollback.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    real_connection = duckdb.connect(str(path))
    calls: list[tuple[str, str]] = []

    def record_execute(query: str) -> None:
        calls.append(("execute", query))
        if query.upper() == "ROLLBACK":
            raise RuntimeError("initial rollback failed")

    def record_executemany(query: str, _params: Any) -> None:
        calls.append(("executemany", query))

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute=record_execute,
        on_executemany=record_executemany,
    )
    config = _config(path)
    try:
        assert destination.load([{"id": 1}], config, _options()).success == 1
        with pytest.raises(DuckDBDestinationError) as caught:
            destination.load([{"id": 2}, {"id": 2}], config, _options("fail"))
    finally:
        destination.reset_write_state(config, _options("fail"))

    assert str(caught.value) == (
        "DuckDB batch commit failed; delivery is unknown and no automatic write retry was "
        "attempted. Inspect the target before replaying."
    )
    assert destination._connection is None
    assert calls == [
        (
            "execute",
            "SELECT schema_name, table_name\n"
            "            FROM duckdb_tables()\n"
            "            WHERE database_name = current_database()\n"
            "              AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)",
        ),
        (
            "execute",
            "SELECT column_name, data_type\n"
            "            FROM duckdb_columns()\n"
            "            WHERE database_name = current_database()\n"
            "              AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)\n"
            "            ORDER BY column_index",
        ),
        ("execute", 'SELECT * FROM "main"."users" LIMIT 0'),
        ("execute", "BEGIN"),
        ("executemany", 'INSERT INTO "users" ("id") VALUES (?)'),
        ("execute", "COMMIT"),
        ("execute", "BEGIN"),
        ("executemany", 'INSERT INTO "users" ("id") VALUES (?)'),
        ("execute", "ROLLBACK"),
    ]
    assert _rows(path, "SELECT * FROM users ORDER BY id") == [(1,)]


def test_diagnostic_rollback_failure_is_delivery_unknown_and_resets_connection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "diagnostic-rollback.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    real_connection = duckdb.connect(str(path))
    rollback_count = 0
    calls: list[tuple[str, str]] = []

    def fail_diagnostic_rollback(query: str) -> None:
        calls.append(("execute", query))
        nonlocal rollback_count
        if "ROLLBACK" in query.upper():
            rollback_count += 1
            if rollback_count >= 2:
                raise RuntimeError("diagnostic rollback failed")

    def record_executemany(query: str, _params: Any) -> None:
        calls.append(("executemany", query))

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute=fail_diagnostic_rollback,
        on_executemany=record_executemany,
    )
    config = _config(path)
    try:
        with pytest.raises(DuckDBDestinationError) as caught:
            destination.load([{"id": 1}, {"id": 1}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))
    assert str(caught.value) == (
        "DuckDB batch commit failed; delivery is unknown and no automatic write retry was "
        "attempted. Inspect the target before replaying."
    )
    assert destination._connection is None
    assert calls == [
        (
            "execute",
            "SELECT schema_name, table_name\n"
            "            FROM duckdb_tables()\n"
            "            WHERE database_name = current_database()\n"
            "              AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)",
        ),
        (
            "execute",
            "SELECT column_name, data_type\n"
            "            FROM duckdb_columns()\n"
            "            WHERE database_name = current_database()\n"
            "              AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)\n"
            "            ORDER BY column_index",
        ),
        ("execute", 'SELECT * FROM "main"."users" LIMIT 0'),
        ("execute", "BEGIN"),
        ("executemany", 'INSERT INTO "users" ("id") VALUES (?)'),
        ("execute", "ROLLBACK"),
        ("execute", "BEGIN"),
        ("executemany", 'INSERT INTO "users" ("id") VALUES (?)'),
        ("executemany", 'INSERT INTO "users" ("id") VALUES (?)'),
        ("execute", "ROLLBACK"),
    ]
    assert _rows(path, "SELECT * FROM users") == []


def test_diagnostic_failure_is_reported_when_no_row_reproduces_batch_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "unidentified-failure.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    real_connection = duckdb.connect(str(path))

    def fail_only_multirow_insert(_query: str, params: Any) -> None:
        if len(params) > 1:
            raise RuntimeError("batch-only failure")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_executemany=fail_only_multirow_insert,
    )
    config = _config(path)
    try:
        with pytest.raises(DuckDBDestinationError, match="no failing row was identified"):
            destination.load([{"id": 1}, {"id": 2}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))
    assert _rows(path, "SELECT * FROM users") == []


def test_skip_row_rollback_failure_is_delivery_unknown_and_resets_connection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "row-rollback.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    real_connection = duckdb.connect(str(path))
    rollback_count = 0

    def fail_row_rollback(query: str) -> None:
        nonlocal rollback_count
        if "ROLLBACK" in query.upper():
            rollback_count += 1
            if rollback_count == 3:
                raise RuntimeError("row rollback cleanup failed")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute=fail_row_rollback,
    )
    config = _config(path)
    try:
        with pytest.raises(DuckDBDestinationError) as caught:
            destination.load([{"id": 1}, {"id": 1}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))
    assert str(caught.value) == (
        "DuckDB batch commit failed; delivery is unknown and no automatic write retry was "
        "attempted. Inspect the target before replaying."
    )
    assert destination._connection is None
    assert _rows(path, "SELECT * FROM users") == [(1,)]


def test_skip_row_commit_failure_after_persist_is_delivery_unknown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "row-commit.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    real_connection = duckdb.connect(str(path))

    def fail_after_commit(query: str) -> None:
        if "COMMIT" in query.upper():
            raise RuntimeError("commit transport failed after persistence")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute_after=fail_after_commit,
    )
    config = _config(path)
    try:
        with pytest.raises(DuckDBDestinationError) as caught:
            destination.load([{"id": 1}, {"id": 1}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))
    assert str(caught.value) == (
        "DuckDB batch commit failed; delivery is unknown and no automatic write retry was "
        "attempted. Inspect the target before replaying."
    )
    assert destination._connection is None
    assert _rows(path, "SELECT * FROM users") == [(1,)]


def test_reset_releases_lock_even_when_connection_cleanup_fails(
    tmp_path: Path,
) -> None:
    path = tmp_path / "cleanup.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    destination = DuckDBDestination()
    config = _config(path)
    destination.load([{"id": 1}], config, _options())
    real_connection = destination._connection
    assert real_connection is not None
    destination._connection = _ConnectionProxy(
        real_connection,
        fail_rollback=True,
        fail_close=True,
    )
    try:
        destination.reset_write_state(config, _options())
        replacement = DuckDBDestination()
        assert replacement.load([{"id": 2}], config, _options()).success == 1
    finally:
        real_connection.close()
    assert _rows(path, "SELECT * FROM users ORDER BY id") == [(1,), (2,)]


def test_keyboard_interrupt_can_be_reset_and_does_not_hold_file_lock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "interrupt.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    real_connection = duckdb.connect(str(path))
    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_executemany=lambda _query, _params: (_ for _ in ()).throw(KeyboardInterrupt),
    )
    config = _config(path)
    try:
        with pytest.raises(KeyboardInterrupt):
            destination.load([{"id": 1}], config, _options())
    finally:
        destination.reset_write_state(config, _options())
    replacement = DuckDBDestination()
    try:
        assert replacement.load([{"id": 2}], config, _options()).success == 1
    finally:
        replacement.reset_write_state(config, _options())
    assert _rows(path, "SELECT * FROM users") == [(2,)]


def test_test_connection_succeeds_and_cross_process_lock_is_classified(tmp_path: Path) -> None:
    path = tmp_path / "test-connection.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path)
    DuckDBDestination().test_connection(config)

    script = (
        "import duckdb, sys, time; "
        "c=duckdb.connect(sys.argv[1]); c.execute('BEGIN'); "
        "c.execute(\"INSERT INTO users VALUES (1)\"); print('ready', flush=True); time.sleep(10)"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", script, str(path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    try:
        assert process.stdout is not None
        assert process.stdout.readline().strip() == "ready"
        with pytest.raises(DuckDBFileLockedError, match="another process"):
            DuckDBDestination().test_connection(config)
    finally:
        process.terminate()
        process.wait(timeout=5)


def test_test_connection_rejects_local_lock_and_non_lock_connection_failure(
    tmp_path: Path,
) -> None:
    path = tmp_path / "test-connection-errors.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY)")
    config = _config(path)
    first = DuckDBDestination()
    second = DuckDBDestination()
    try:
        first.load([{"id": 1}], config, _options())
        with pytest.raises(DuckDBFileLockedError, match="another drt operation"):
            second.test_connection(config)
    finally:
        first.reset_write_state(config, _options())
        second.reset_write_state(config, _options())

    directory = tmp_path / "connection-directory"
    directory.mkdir()
    with pytest.raises(duckdb.IOException, match="Is a directory"):
        DuckDBDestination().test_connection(_config(directory))


def test_test_connection_rejects_missing_database_without_creating_it(tmp_path: Path) -> None:
    path = tmp_path / "missing-test-connection.duckdb"

    with pytest.raises(FileNotFoundError, match="database file.*does not exist"):
        DuckDBDestination().test_connection(_config(path))

    assert not path.exists()


def test_load_rejects_missing_database_without_creating_it(tmp_path: Path) -> None:
    path = tmp_path / "missing-load.duckdb"
    destination = DuckDBDestination()
    config = _config(path)

    with pytest.raises(FileNotFoundError, match="database file.*does not exist"):
        destination.load([{"id": 1}], config, _options())

    assert not path.exists()


def test_managed_duckdb_dry_run_rejects_missing_database_without_creating_file(
    tmp_path: Path,
) -> None:
    path = tmp_path / "not-created.duckdb"
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table='analytics.weird"name',
        mode="merge",
        upsert_key=["ID"],
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    options = _options()
    options._planning = True
    destination = DuckDBDestination()

    with pytest.raises(FileNotFoundError, match="database file.*does not exist"):
        destination.prepare_table(
            [{"id": 1, "value": "東京"}, {"id": 2, "value": "x"}],
            config,
            options,
            dry_run=True,
        )
    assert not path.exists()


def test_managed_duckdb_declared_types_win_for_create_and_alter(tmp_path: Path) -> None:
    path = tmp_path / "declared-types.duckdb"
    duckdb.connect(str(path)).close()
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    options = _options()
    options._source_column_types = {
        "id": "integer",
        "numeric_text": "string",
        "empty": "string",
    }
    destination = DuckDBDestination()
    try:
        first = destination.prepare_table(
            [{"id": 1, "numeric_text": "00123", "empty": None}],
            config,
            options,
            dry_run=False,
        )
        options._source_column_types = {"later": "string"}
        later = destination.prepare_table(
            [{"id": 1, "numeric_text": "00123", "empty": None, "later": "0007"}],
            config,
            options,
            dry_run=False,
        )
    finally:
        destination.reset_write_state(config, options)

    assert first.ddl == [
        'CREATE TABLE IF NOT EXISTS "users" ("id" BIGINT, "numeric_text" VARCHAR, "empty" VARCHAR)'
    ]
    assert later.ddl == ['ALTER TABLE "users" ADD COLUMN "later" VARCHAR']
    assert _rows(
        path,
        "SELECT column_name, data_type FROM duckdb_columns() "
        "WHERE table_name = 'users' ORDER BY column_index",
    ) == [
        ("id", "BIGINT"),
        ("numeric_text", "VARCHAR"),
        ("empty", "VARCHAR"),
        ("later", "VARCHAR"),
    ]


def test_managed_duckdb_declared_type_still_checks_values_before_ddl(tmp_path: Path) -> None:
    path = tmp_path / "declared-type-value-error.duckdb"
    duckdb.connect(str(path)).close()
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    options = _options()
    options._source_column_types = {"value": "integer"}

    with pytest.raises(ValueError, match="BIGINT.*Python int"):
        DuckDBDestination().prepare_table(
            [{"value": "not an integer"}], config, options, dry_run=False
        )

    assert _rows(path, "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'users'") == [(0,)]


def test_managed_duckdb_infers_all_rows_and_creates_unique_merge_key(tmp_path: Path) -> None:
    path = tmp_path / "managed.duckdb"
    _seed(path, "CREATE SCHEMA analytics")
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="analytics.users",
        mode="merge",
        upsert_key=["id"],
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    options = _options()
    destination = DuckDBDestination()
    records = [
        {"id": 1, "amount": Decimal("1.20")},
        {"id": 2, "amount": Decimal("12.345")},
    ]
    try:
        preparation = destination.prepare_table(records, config, options, dry_run=False)
        result = destination.load(records, config, options)
    finally:
        destination.reset_write_state(config, options)

    assert preparation.ddl == [
        'CREATE TABLE IF NOT EXISTS "analytics"."users" '
        '("id" BIGINT NOT NULL, "amount" DECIMAL(5, 3), PRIMARY KEY ("id"))'
    ]
    assert result.success == 2
    assert _rows(path, 'SELECT id, amount FROM "analytics"."users" ORDER BY id') == [
        (1, Decimal("1.200")),
        (2, Decimal("12.345")),
    ]


def test_managed_duckdb_mirror_uses_key_when_destination_defaults_to_insert(
    tmp_path: Path,
) -> None:
    """Mirror must create the key it needs even when destination.mode is omitted."""
    path = tmp_path / "managed-mirror.duckdb"
    duckdb.connect(str(path)).close()
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        upsert_key=["id"],
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    options = _options()
    options.mode = "mirror"
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "name": "Ada"}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert result.success == 1
    assert _rows(path, "SELECT id, name FROM users") == [(1, "Ada")]
    assert _rows(
        path,
        "SELECT constraint_type, constraint_column_names FROM duckdb_constraints() "
        "WHERE table_name = 'users' AND constraint_type = 'PRIMARY KEY'",
    ) == [("PRIMARY KEY", ["id"])]


def test_managed_duckdb_all_null_column_fails_before_ddl(tmp_path: Path) -> None:
    path = tmp_path / "all-null.duckdb"
    _seed(path, "CREATE SCHEMA analytics")
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="analytics.users",
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    with pytest.raises(ValueError, match="NULL in every row.*infer its type"):
        DuckDBDestination().prepare_table(
            [{"id": 1, "unknown": None}, {"id": 2, "unknown": None}],
            config,
            _options(),
            dry_run=False,
        )
    assert _rows(
        path,
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema = 'analytics' AND table_name = 'users'",
    ) == [(0,)]


@pytest.mark.parametrize("policy", ["fail", "ignore", "append_new_columns"])
def test_managed_duckdb_schema_change_policies_use_real_file(tmp_path: Path, policy: str) -> None:
    path = tmp_path / f"schema-{policy}.duckdb"
    _seed(path, "CREATE TABLE users (id BIGINT PRIMARY KEY, name VARCHAR)")
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        mode="merge",
        upsert_key=["id"],
        manage_table=True,
        on_schema_change=policy,  # type: ignore[arg-type]
    )
    destination = DuckDBDestination()
    options = _options()
    try:
        if policy == "fail":
            with pytest.raises(ValueError, match="new column.*score"):
                destination.prepare_table(
                    [{"id": 1, "name": "a", "score": 10}],
                    config,
                    options,
                    dry_run=False,
                )
            return

        preparation = destination.prepare_table(
            [{"id": 1, "name": "a", "score": 10}],
            config,
            options,
            dry_run=False,
        )
        result = destination.load([{"id": 1, "name": "a", "score": 10}], config, options)
    finally:
        destination.reset_write_state(config, options)

    if policy == "ignore":
        assert preparation.ddl == []
        assert preparation.warnings and "Ignoring new source column" in preparation.warnings[0]
        assert _rows(path, "SELECT id, name FROM users") == [(1, "a")]
        assert _rows(
            path,
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_name = 'users' AND column_name = 'score'",
        ) == [(0,)]
    else:
        assert preparation.ddl == ['ALTER TABLE "users" ADD COLUMN "score" BIGINT']
        assert result.success == 1
        assert _rows(path, "SELECT id, name, score FROM users") == [(1, "a", 10)]


def test_managed_duckdb_load_failure_does_not_report_created_table_as_success(
    tmp_path: Path,
) -> None:
    path = tmp_path / "load-failure.duckdb"
    duckdb.connect(str(path)).close()
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        mode="merge",
        upsert_key=["id"],
        manage_table=True,
        on_schema_change="fail",
    )
    destination = DuckDBDestination()
    options = _options()
    try:
        destination.prepare_table([{"id": 1, "name": 100}], config, options, dry_run=False)
        result = destination.load([{"id": 2, "name": "not-an-integer"}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert result.success == 0
    assert result.failed == 1
    assert _rows(path, "SELECT count(*) FROM users") == [(0,)]


@pytest.mark.parametrize(
    ("ddl", "message"),
    [
        (
            "CREATE TABLE users (id INTEGER, value INTEGER)",
            "must match a PRIMARY KEY or UNIQUE constraint",
        ),
        (
            "CREATE TABLE users (id INTEGER PRIMARY KEY, required VARCHAR NOT NULL, value INTEGER)",
            "required column",
        ),
    ],
)
def test_managed_merge_preflights_target_before_alter(
    tmp_path: Path, ddl: str, message: str
) -> None:
    path = tmp_path / "managed-merge-preflight.duckdb"
    _seed(path, ddl)
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        mode="merge",
        upsert_key=["id"],
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    destination = DuckDBDestination()
    options = _options()
    try:
        with pytest.raises(ValueError, match=message):
            destination.prepare_table(
                [{"id": 1, "value": 2, "new_column": 3}],
                config,
                options,
                dry_run=False,
            )
    finally:
        destination.reset_write_state(config, options)

    assert _rows(
        path,
        "SELECT count(*) FROM duckdb_columns() "
        "WHERE database_name = current_database() AND table_name = 'users' "
        "AND column_name = 'new_column'",
    ) == [(0,)]


def test_managed_ddl_commit_failure_is_delivery_unknown_and_records_attempted_ddl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "managed-ddl-commit.duckdb"
    duckdb.connect(str(path)).close()
    real_connection = duckdb.connect(str(path))

    def fail_after_commit(query: str) -> None:
        if "COMMIT" in query.upper():
            raise RuntimeError("DDL commit transport failed after persistence")

    destination = DuckDBDestination()
    _destination_with_proxy(
        destination,
        path,
        real_connection,
        monkeypatch,
        on_execute_after=fail_after_commit,
    )
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    options = _options()
    try:
        with pytest.raises(DuckDBDestinationError, match="delivery is unknown"):
            destination.prepare_table([{"id": 1}], config, options, dry_run=False)
        assert destination._connection is None
        assert len(options._executed_ddl) == 1
        assert options._executed_ddl[0].startswith('CREATE TABLE IF NOT EXISTS "users"')
    finally:
        destination.reset_write_state(config, options)

    assert _rows(path, "SELECT count(*) FROM users") == [(0,)]


def test_managed_ddl_failure_before_commit_rolls_back_and_records_nothing(
    tmp_path: Path,
) -> None:
    path = tmp_path / "managed-ddl-rollback.duckdb"
    duckdb.connect(str(path)).close()
    config = _config(path)
    destination = DuckDBDestination()
    options = _options()
    try:
        with pytest.raises(duckdb.CatalogException):
            destination._managed_apply_ddl(
                [
                    'CREATE TABLE "users" (id INTEGER)',
                    'CREATE TABLE "users" (id INTEGER)',
                ],
                config,
                options,
            )
    finally:
        destination.reset_write_state(config, options)

    assert options._executed_ddl == []
    assert _rows(
        path,
        "SELECT count(*) FROM duckdb_tables() "
        "WHERE database_name = current_database() AND table_name = 'users'",
    ) == [(0,)]


def test_managed_known_value_errors_remain_per_row_when_new_column_is_added(
    tmp_path: Path,
) -> None:
    path = tmp_path / "managed-row-values.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    destination = DuckDBDestination()
    options = _options("skip")
    try:
        result = destination.load(
            [{"id": 1, "name": "ok", "score": 10}, {"id": "bad", "name": "skip", "score": 20}],
            config,
            options,
        )
    finally:
        destination.reset_write_state(config, options)

    assert (result.success, result.failed) == (1, 1)
    assert _rows(path, "SELECT id, name, score FROM users") == [(1, "ok", 10)]


@pytest.mark.parametrize("on_error", ["skip", "fail"])
def test_managed_dry_run_known_value_check_follows_on_error(tmp_path: Path, on_error: str) -> None:
    path = tmp_path / f"managed-dry-value-{on_error}.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER, name VARCHAR)")
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        manage_table=True,
        on_schema_change="fail",
    )
    destination = DuckDBDestination()
    options = _options(on_error)
    try:
        if on_error == "fail":
            with pytest.raises(ValueError, match="column 'id'.*INTEGER"):
                destination.prepare_table(
                    [{"id": 1, "name": "ok"}, {"id": "bad", "name": "skip"}],
                    config,
                    options,
                    dry_run=True,
                )
        else:
            preparation = destination.prepare_table(
                [{"id": 1, "name": "ok"}, {"id": "bad", "name": "skip"}],
                config,
                options,
                dry_run=True,
            )
            assert preparation.records == [{"id": 1, "name": "ok"}]
    finally:
        destination.reset_write_state(config, options)


def test_managed_catalog_lookups_ignore_attached_database_with_same_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "catalog-main.duckdb"
    attached = tmp_path / "catalog-attached.duckdb"
    _seed(path, "CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR)")
    _seed(attached, "CREATE TABLE users (id INTEGER, name VARCHAR)")
    connection = duckdb.connect(str(path))
    connection.execute(f"ATTACH '{attached}' AS attached_db")
    destination = DuckDBDestination()
    monkeypatch.setattr(
        destination,
        "_driver",
        lambda: SimpleNamespace(connect=lambda _database: connection),
    )
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        mode="merge",
        upsert_key=["id"],
        manage_table=True,
        on_schema_change="fail",
    )
    options = _options()
    try:
        result = destination.load([{"id": 1, "name": "main"}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert result.success == 1
    assert _rows(path, "SELECT id, name FROM users") == [(1, "main")]
    assert _rows(attached, "SELECT id, name FROM users") == []


@pytest.mark.parametrize("mode", ["insert", "merge"])
def test_managed_duckdb_resolves_quoted_schema_table_for_info_and_write(
    tmp_path: Path, mode: str
) -> None:
    path = tmp_path / f"quoted-{mode}.duckdb"
    _seed(
        path,
        'CREATE SCHEMA "Analytics"; '
        'CREATE TABLE "Analytics"."Weird""Name" '
        '("ID" INTEGER PRIMARY KEY, "Value" INTEGER)',
    )
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table='Analytics.Weird"Name',
        mode=mode,
        upsert_key=["id"] if mode == "merge" else None,
        manage_table=True,
        on_schema_change="fail",
    )
    destination = DuckDBDestination()
    try:
        result = destination.load([{"id": 1, "value": 7}], config, _options())
    finally:
        destination.reset_write_state(config, _options())

    assert result.success == 1
    assert _rows(path, 'SELECT "ID", "Value" FROM "Analytics"."Weird""Name"') == [(1, 7)]


def test_managed_duckdb_later_batch_uses_real_type_fidelity(tmp_path: Path) -> None:
    path = tmp_path / "managed-type-fidelity.duckdb"
    duckdb.connect(str(path)).close()
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    destination = DuckDBDestination()
    try:
        first = destination.load([{"id": 1, "value": 1}], config, _options())
        later = destination.load([{"id": 2, "value": 1.5}], config, _options("skip"))
    finally:
        destination.reset_write_state(config, _options("skip"))

    assert first.success == 1
    assert later.success == 0
    assert later.failed == 1
    assert "BIGINT" in later.row_errors[0].error_message
    assert _rows(path, "SELECT id, value FROM users") == [(1, 1)]


def test_managed_duckdb_dry_run_tracks_simulated_schema_across_batches(
    tmp_path: Path,
) -> None:
    path = tmp_path / "managed-plan.duckdb"
    duckdb.connect(str(path)).close()
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    batches = [
        [{"id": 1}],
        [{"id": 2, "name": "two"}],
        [{"id": 3, "name": "three", "score": 3}],
    ]
    dry_destination = DuckDBDestination()
    dry_options = _options()
    planned: list[str] = []
    for batch in batches:
        planned.extend(dry_destination.prepare_table(batch, config, dry_options, dry_run=True).ddl)

    assert path.exists()
    assert planned == [
        'CREATE TABLE IF NOT EXISTS "users" ("id" BIGINT)',
        'ALTER TABLE "users" ADD COLUMN "name" VARCHAR',
        'ALTER TABLE "users" ADD COLUMN "score" BIGINT',
    ]
    with pytest.raises(ValueError, match="BIGINT"):
        dry_destination.prepare_table(
            [{"id": 1.5, "name": "four"}], config, dry_options, dry_run=True
        )

    duckdb.connect(str(path)).close()
    real_destination = DuckDBDestination()
    real_options = _options()
    try:
        for batch in batches:
            real_destination.load(batch, config, real_options)
    finally:
        real_destination.reset_write_state(config, real_options)
    assert real_options._executed_ddl == planned


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        ([True, False], "BOOLEAN"),
        ([2**64], "HUGEINT"),
        ([1.5], "DOUBLE"),
        ([1, Decimal("2.50")], "DECIMAL(3, 2)"),
        (["x"], "VARCHAR"),
        ([b"x"], "BLOB"),
        ([uuid.UUID(int=1)], "UUID"),
        ([dt.date(2026, 1, 1)], "DATE"),
        ([dt.datetime(2026, 1, 1)], "TIMESTAMP"),
        ([dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)], "TIMESTAMPTZ"),
        ([dt.time(1, 2, 3)], "TIME"),
        ([[1], {"a": 1}], "JSON"),
    ],
)
def test_managed_inference_uses_supported_type_contract(values: list[Any], expected: str) -> None:
    assert infer_managed_duckdb_type(values, "value") == expected


@pytest.mark.parametrize(
    ("values", "message"),
    [
        ([Decimal("NaN")], "non-finite DECIMAL"),
        ([Decimal("1e39")], "precision is limited to 38"),
        ([2**128], "outside the Python adapter"),
        ([2**127], "inferred unsupported type BIGNUM"),
        (
            [dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)],
            "mixes timezone",
        ),
        ([dt.time(1, 2, 3, tzinfo=dt.timezone.utc)], "timezone-aware TIME"),
        ([1, "one"], "mixed or unsupported"),
    ],
)
def test_managed_inference_rejects_lossy_or_ambiguous_values(
    values: list[Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        infer_managed_duckdb_type(values, "value")


@pytest.mark.parametrize(
    ("type_name", "value"),
    [
        ("DOUBLE", 2**127),
        ("DOUBLE", 2**128),
        ("DOUBLE", 2**129),
        ("DOUBLE", -(2**127)),
    ],
)
def test_value_fits_agrees_with_the_real_binder_for_wide_integers(
    type_name: str, value: int
) -> None:
    conn = duckdb.connect()
    try:
        try:
            conn.execute(f"CREATE TABLE t (x {type_name})")
        except duckdb.Error:
            pytest.skip(f"{type_name} is not available in this DuckDB version")
        declared = conn.execute("SELECT x FROM t").description[0][1]
        try:
            conn.execute("INSERT INTO t VALUES (?)", [value])
            bound = True
        except duckdb.InvalidInputException:
            bound = False
        assert (value_fits(declared, value) is None) is bound
        if bound:
            assert int(conn.execute("SELECT x FROM t").fetchone()[0]) == value
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("type_sql", "value", "reason"),
    [
        ("INTEGER[]", (1, 2), "accept only list"),
        ("INTEGER[2]", [1], "wrong length"),
        ("INTEGER[]", [1, 1.5], "only Python int"),
        ("BLOB[]", [b"x"], "not supported"),
        ("UUID[]", [uuid.UUID(int=1)], "not supported"),
        ("DECIMAL(4,2)[]", [Decimal("1.25")], "not supported"),
        ("STRUCT(a INTEGER)", [1], "accept only dict"),
        ("STRUCT(a INTEGER)", {"b": 1}, "match declared fields"),
        ("STRUCT(a INTEGER)", {"a": "x"}, "only Python int"),
        ("MAP(VARCHAR, INTEGER)", [1], "accept only dict"),
        ("MAP(VARCHAR, INTEGER)", {"a": "x"}, "only Python int"),
        ("UNION(a INTEGER, b VARCHAR)", 1, "not supported"),
        ("ENUM('sad', 'happy')", "angry", None),
        ("JSON", {"a": object()}, "does not accept object"),
        ("JSON", [Decimal("NaN")], "must be finite"),
        ("FLOAT", 0.1, "exactly representable"),
        ("DOUBLE", 2**63 + 1, "exactly representable"),
        ("DECIMAL(4,2)", Decimal("1.255"), "refusing DuckDB DECIMAL rounding"),
        ("DECIMAL(4,2)", Decimal("Infinity"), "refusing DuckDB DECIMAL rounding"),
    ],
)
def test_values_duckdb_would_change_or_misread_are_rejected(
    type_sql: str, value: Any, reason: str | None
) -> None:
    conn = duckdb.connect()
    try:
        declared = conn.execute(f"SELECT NULL::{type_sql}").description[0][1]
    finally:
        conn.close()
    actual = value_fits(declared, value)
    assert actual is not None
    if reason is not None:
        assert reason in actual


@pytest.mark.parametrize(
    ("type_sql", "value"),
    [
        ("INTEGER[2]", [1, None]),
        ("STRUCT(a INTEGER, b VARCHAR[])", {"a": 1, "b": ["x"]}),
        ("MAP(VARCHAR, INTEGER)", {"a": 1}),
        ("ENUM('sad', 'it''s')", "it's"),
        ("ENUM('sad', 'happy')[]", ["happy"]),
        ("FLOAT", float("inf")),
    ],
)
def test_accepted_nested_and_enum_values_round_trip(type_sql: str, value: Any) -> None:
    conn = duckdb.connect()
    try:
        conn.execute(f"CREATE TABLE t (x {type_sql})")
        declared = conn.execute("SELECT x FROM t").description[0][1]
        assert value_fits(declared, value) is None
        conn.execute("INSERT INTO t VALUES (?)", [value])
        stored = conn.execute("SELECT x FROM t").fetchone()[0]
    finally:
        conn.close()
    assert (list(stored) if isinstance(stored, tuple) else stored) == value


def test_managed_types_fall_back_to_inference_for_foreign_metadata() -> None:
    types = DuckDBDestination._managed_type_map(
        [{"name": "Ada", "amount": 1}],
        ["name", "amount"],
        {"name": "character varying(20)", "amount": "money"},
    )
    assert types == {"name": "VARCHAR", "amount": "BIGINT"}


def test_managed_nested_metadata_uses_the_inferred_type() -> None:
    records = [{"payload": {"userId": 1}}]
    inferred = DuckDBDestination._managed_type_map(records, ["payload"])
    assert (
        DuckDBDestination._managed_type_map(
            records, ["payload"], {"payload": "STRUCT(userId BIGINT)"}
        )
        == inferred
    )


@pytest.mark.parametrize("mode", ["insert", "merge"])
@pytest.mark.parametrize("table_exists", [False, True])
def test_managed_dry_run_checks_values_in_later_batches_that_add_columns(
    tmp_path: Path, mode: str, table_exists: bool
) -> None:
    """A preview must drop the same rows as the load, whichever batch adds a column."""
    path = tmp_path / "later-batches.duckdb"
    _seed(
        path,
        "CREATE TABLE users (id BIGINT PRIMARY KEY, amount BIGINT)" if table_exists else "SELECT 1",
    )
    config = DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        mode=mode,
        upsert_key=["id"] if mode == "merge" else None,
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    batches = [
        [{"id": 1, "amount": 10, "a": "x"}],
        [{"id": 2, "amount": "not a number", "b": "y"}, {"id": 3, "amount": 30, "b": "y"}],
        [{"id": 4, "amount": 1.5, "c": "z"}, {"id": 5, "amount": 50, "c": "z"}],
    ]

    options = _options("skip")
    destination = DuckDBDestination()
    previewed: list[int] = []
    preview_ddl: list[str] = []
    try:
        for batch in batches:
            preparation = destination.prepare_table(batch, config, options, dry_run=True)
            previewed += [record["id"] for record in preparation.records]
            preview_ddl += preparation.ddl
    finally:
        destination.reset_write_state(config, options)

    options = _options("skip")
    destination = DuckDBDestination()
    try:
        for batch in batches:
            destination.load(batch, config, options)
    finally:
        destination.reset_write_state(config, options)

    conn = duckdb.connect(str(path), read_only=True)
    try:
        delivered = [row[0] for row in conn.execute("SELECT id FROM users ORDER BY id").fetchall()]
    finally:
        conn.close()
    assert previewed == delivered == [1, 3, 5]
    assert preview_ddl == options._executed_ddl


def _managed_users_config(path: Path) -> DuckDBDestinationConfig:
    return DuckDBDestinationConfig(
        type="duckdb",
        database=str(path),
        table="users",
        manage_table=True,
        on_schema_change="append_new_columns",
    )


def test_managed_new_column_type_ignores_rows_that_cannot_load(tmp_path: Path) -> None:
    """The rejected row's value must not choose, or block, the new column's type."""
    path = tmp_path / "loadable-types.duckdb"
    _seed(path, "CREATE TABLE users (amount BIGINT)")
    config = _managed_users_config(path)
    batch = [{"amount": "bad", "extra": 1}, {"amount": 2, "extra": "ok"}]

    options = _options("skip")
    destination = DuckDBDestination()
    preview = destination.prepare_table(batch, config, options, dry_run=True)
    destination.reset_write_state(config, options)

    destination = DuckDBDestination()
    try:
        result = destination.load(batch, config, options)
    finally:
        destination.reset_write_state(config, options)

    assert preview.ddl == result.ddl == ['ALTER TABLE "users" ADD COLUMN "extra" VARCHAR']
    assert preview.records == [batch[1]]
    assert (result.success, result.failed) == (1, 1)
    assert [error.batch_index for error in result.row_errors] == [0]


@pytest.mark.parametrize("dry_run", [True, False])
def test_managed_insert_requires_not_null_columns_before_ddl(tmp_path: Path, dry_run: bool) -> None:
    path = tmp_path / "required.duckdb"
    _seed(path, "CREATE TABLE users (id BIGINT, name VARCHAR NOT NULL, n INT NOT NULL DEFAULT 1)")
    config = _managed_users_config(path)
    options = _options()
    destination = DuckDBDestination()
    try:
        with pytest.raises(ValueError, match=r"required column\(s\) \['name'\] missing"):
            destination.prepare_table([{"id": 1, "extra": "x"}], config, options, dry_run=dry_run)
    finally:
        destination.reset_write_state(config, options)
    assert options._executed_ddl == []


def test_managed_declared_number_keeps_decimal_values_exact(tmp_path: Path) -> None:
    path = tmp_path / "declared-number.duckdb"
    duckdb.connect(str(path)).close()
    config = _managed_users_config(path)
    options = _options()
    options._source_column_types = {"price": "number", "ratio": "number"}
    destination = DuckDBDestination()
    try:
        result = destination.load([{"price": Decimal("10.10"), "ratio": 0.5}], config, options)
    finally:
        destination.reset_write_state(config, options)

    assert result.success == 1
    assert result.ddl == [
        'CREATE TABLE IF NOT EXISTS "users" ("price" DECIMAL(4, 2), "ratio" DOUBLE)'
    ]
    conn = duckdb.connect(str(path), read_only=True)
    try:
        assert conn.execute("SELECT price FROM users").fetchone() == (Decimal("10.10"),)
    finally:
        conn.close()


def test_duckdb_varchar_key_is_not_binary_under_a_default_collation() -> None:
    from drt.destinations.query import _duckdb_varchar_key_has_binary_collation

    conn = duckdb.connect()
    try:
        conn.execute("CREATE TABLE users (id VARCHAR)")
        assert _duckdb_varchar_key_has_binary_collation(conn, "main", "users")
        conn.execute("CREATE TABLE explicit_users (id VARCHAR COLLATE NOCASE)")
        assert not _duckdb_varchar_key_has_binary_collation(conn, "main", "explicit_users")
        conn.execute("SET default_collation = 'nocase'")
        assert not _duckdb_varchar_key_has_binary_collation(conn, "main", "users")
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("ddl", "table"),
    [
        (
            "CREATE TABLE collate_users (collate_id VARCHAR, note VARCHAR DEFAULT 'collate')",
            "collate_users",
        ),
        ('CREATE TABLE quoted_collate ("collate" VARCHAR)', "quoted_collate"),
    ],
)
def test_duckdb_collation_substrings_do_not_disable_varchar_keys(ddl: str, table: str) -> None:
    from drt.destinations.query import _duckdb_varchar_key_has_binary_collation

    conn = duckdb.connect()
    try:
        conn.execute(ddl)
        assert _duckdb_varchar_key_has_binary_collation(conn, "main", table)
    finally:
        conn.close()
