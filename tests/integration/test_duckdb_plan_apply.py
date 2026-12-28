"""CLI plan/apply coverage for local DuckDB managed destination tables."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

import pytest
import yaml
from typer.testing import CliRunner

duckdb = pytest.importorskip("duckdb")

from drt.cli.main import app  # noqa: E402
from drt.config import credentials as creds  # noqa: E402
from drt.config.credentials import DuckDBProfile  # noqa: E402

runner = CliRunner()


def _project(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    destination: Path,
    destination_mode: Literal["insert", "merge"] = "merge",
    sync_mode: str = "full",
) -> Path:
    source_path = tmp_path / "source.duckdb"
    conn = duckdb.connect(str(source_path))
    try:
        conn.execute("CREATE TABLE source_rows (id INTEGER, name VARCHAR)")
        conn.execute("INSERT INTO source_rows VALUES (1, 'one'), (2, 'two')")
    finally:
        conn.close()

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DRT_PLAN_KEY", "duckdb-plan-apply-key")
    (tmp_path / "drt_project.yml").write_text(
        yaml.safe_dump({"name": "duckdb-plan", "version": "0.1", "profile": "default"})
    )
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "users.yml").write_text(
        yaml.safe_dump(
            {
                "name": "users",
                "model": "SELECT id, name FROM source_rows",
                "destination": {
                    "type": "duckdb",
                    "database": str(destination),
                    "table": "users",
                    "mode": destination_mode,
                    "upsert_key": ["id"],
                    "manage_table": True,
                    "on_schema_change": "append_new_columns",
                },
                "sync": {"mode": sync_mode, "batch_size": 10},
            }
        )
    )
    monkeypatch.setattr(
        creds,
        "load_profile",
        lambda *_args, **_kwargs: DuckDBProfile(type="duckdb", database=str(source_path)),
        raising=False,
    )
    return source_path


def test_duckdb_plan_then_apply_creates_managed_table_and_writes_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "destination.duckdb"
    duckdb.connect(str(destination)).close()
    _project(tmp_path, monkeypatch, destination=destination)

    planned = runner.invoke(app, ["plan", "users", "--out", "plan.json"])
    assert planned.exit_code == 0, planned.output
    plan = json.loads((tmp_path / "plan.json").read_text())
    assert plan["ddl"] == [
        'CREATE TABLE IF NOT EXISTS "users" '
        '("id" BIGINT NOT NULL, "name" VARCHAR, PRIMARY KEY ("id"))'
    ]
    assert _rows(
        destination, "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'users'"
    ) == [(0,)]

    applied = runner.invoke(
        app, ["apply", "plan.json", "--auto-approve", "--approved-by", "duckdb-test"]
    )
    assert applied.exit_code == 0, applied.output
    assert _rows(destination, "SELECT id, name FROM users ORDER BY id") == [(1, "one"), (2, "two")]


def test_duckdb_mirror_plan_and_apply_use_the_same_managed_key_ddl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "mirror-destination.duckdb"
    duckdb.connect(str(destination)).close()
    _project(
        tmp_path,
        monkeypatch,
        destination=destination,
        destination_mode="insert",
        sync_mode="mirror",
    )

    planned = runner.invoke(app, ["plan", "users", "--out", "plan.json"])
    assert planned.exit_code == 0, planned.output
    plan = json.loads((tmp_path / "plan.json").read_text())
    assert plan["ddl"] == [
        'CREATE TABLE IF NOT EXISTS "users" '
        '("id" BIGINT NOT NULL, "name" VARCHAR, PRIMARY KEY ("id"))'
    ]

    applied = runner.invoke(
        app, ["apply", "plan.json", "--auto-approve", "--approved-by", "duckdb-mirror-test"]
    )
    assert applied.exit_code == 0, applied.output
    assert _rows(destination, "SELECT id, name FROM users ORDER BY id") == [(1, "one"), (2, "two")]


def test_duckdb_missing_file_is_unavailable_to_plan_and_is_not_created(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "missing-destination.duckdb"
    _project(tmp_path, monkeypatch, destination=destination)

    planned = runner.invoke(app, ["plan", "users", "--out", "plan.json"])

    assert planned.exit_code == 1
    assert "unavailable" in planned.output.lower()
    assert "database file" in planned.output and "does not exist" in planned.output
    assert not destination.exists()
    assert not (tmp_path / "plan.json").exists()


def _rows(path: Path, query: str) -> list[tuple[object, ...]]:
    conn = duckdb.connect(str(path), read_only=True)
    try:
        return conn.execute(query).fetchall()
    finally:
        conn.close()
