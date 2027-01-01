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


def _add_source_hook(source: Path, sql: str) -> None:
    """Attach a pre-extract hook to the only sync in the local project."""
    sync_path = source.parent / "syncs" / "users.yml"
    config = yaml.safe_load(sync_path.read_text())
    config["sync"]["hooks"] = {"pre_extract": [{"sql": sql}]}
    sync_path.write_text(yaml.safe_dump(config))


def test_duckdb_apply_runs_source_hook_once_and_reuses_its_outcome(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "hook-destination.duckdb"
    duckdb.connect(str(destination)).close()
    source = _project(tmp_path, monkeypatch, destination=destination)
    with duckdb.connect(str(source)) as connection:
        connection.execute("CREATE TABLE hook_audit (event VARCHAR)")
    (tmp_path / "drt_project.yml").write_text(
        yaml.safe_dump(
            {
                "name": "duckdb-plan",
                "version": "0.1",
                "profile": "default",
                "on_run_start": [{"sql": "INSERT INTO hook_audit VALUES ('run_start')"}],
                "on_run_end": [{"sql": "INSERT INTO hook_audit VALUES ('run_end')"}],
            }
        )
    )
    _add_source_hook(source, "INSERT INTO hook_audit VALUES ('pre_extract')")

    planned = runner.invoke(app, ["plan", "users", "--out", "plan.json"])
    assert planned.exit_code == 0, planned.output
    assert _rows(source, "SELECT count(*) FROM hook_audit") == [(0,)]

    applied = runner.invoke(app, ["apply", "plan.json", "--auto-approve", "--allow-hooks"])

    assert applied.exit_code == 0, applied.output
    assert _rows(source, "SELECT event FROM hook_audit") == [
        ("run_start",),
        ("pre_extract",),
        ("run_end",),
    ]
    assert _rows(destination, "SELECT id, name FROM users ORDER BY id") == [(1, "one"), (2, "two")]

    artifact = json.loads((tmp_path / "target" / "drt" / "run_results.json").read_text())
    assert [
        {k: v for k, v in outcome.items() if k != "duration_seconds"}
        for outcome in artifact["results"][0]["hook_outcomes"]
    ] == [{"phase": "pre_extract", "index": 1, "status": "success"}]


def test_duckdb_apply_refuses_failed_source_hook_and_marks_claim_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "failed-hook-destination.duckdb"
    duckdb.connect(str(destination)).close()
    source = _project(tmp_path, monkeypatch, destination=destination)
    with duckdb.connect(str(source)) as connection:
        connection.execute("CREATE TABLE hook_audit (event VARCHAR)")
    _add_source_hook(source, "INSERT INTO missing_hook_table VALUES (1)")

    planned = runner.invoke(app, ["plan", "users", "--out", "plan.json"])
    assert planned.exit_code == 0, planned.output

    applied = runner.invoke(app, ["apply", "plan.json", "--auto-approve", "--allow-hooks"])

    assert applied.exit_code == 1
    assert "Apply source hook failed" in applied.output
    plan = json.loads((tmp_path / "plan.json").read_text())
    claim = json.loads(
        (tmp_path / ".drt" / "applied_plans" / f"{plan['plan_id']}.json").read_text()
    )
    assert claim["state"] == "failed"
    assert _rows(
        destination, "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'users'"
    ) == [(0,)]


def test_duckdb_apply_refuses_failed_project_start_hook(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "failed-project-start.duckdb"
    duckdb.connect(str(destination)).close()
    _project(tmp_path, monkeypatch, destination=destination)
    (tmp_path / "drt_project.yml").write_text(
        yaml.safe_dump(
            {
                "name": "duckdb-plan",
                "version": "0.1",
                "profile": "default",
                "on_run_start": [{"sql": "INSERT INTO missing_hook_table VALUES (1)"}],
            }
        )
    )

    planned = runner.invoke(app, ["plan", "users", "--out", "plan.json"])
    assert planned.exit_code == 0, planned.output
    applied = runner.invoke(app, ["apply", "plan.json", "--auto-approve", "--allow-hooks"])

    assert applied.exit_code == 1
    assert "Apply source hook failed" in applied.output
    plan = json.loads((tmp_path / "plan.json").read_text())
    claim = json.loads(
        (tmp_path / ".drt" / "applied_plans" / f"{plan['plan_id']}.json").read_text()
    )
    assert claim["state"] == "failed"
    assert _rows(
        destination, "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'users'"
    ) == [(0,)]


def test_duckdb_apply_marks_successful_write_failed_when_project_end_hook_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "failed-project-end.duckdb"
    duckdb.connect(str(destination)).close()
    _project(tmp_path, monkeypatch, destination=destination)
    (tmp_path / "drt_project.yml").write_text(
        yaml.safe_dump(
            {
                "name": "duckdb-plan",
                "version": "0.1",
                "profile": "default",
                "on_run_end": [{"sql": "INSERT INTO missing_hook_table VALUES (1)"}],
            }
        )
    )

    planned = runner.invoke(app, ["plan", "users", "--out", "plan.json"])
    assert planned.exit_code == 0, planned.output
    applied = runner.invoke(app, ["apply", "plan.json", "--auto-approve", "--allow-hooks"])

    assert applied.exit_code == 1
    assert _rows(destination, "SELECT id, name FROM users ORDER BY id") == [(1, "one"), (2, "two")]
    plan = json.loads((tmp_path / "plan.json").read_text())
    claim = json.loads(
        (tmp_path / ".drt" / "applied_plans" / f"{plan['plan_id']}.json").read_text()
    )
    assert claim["state"] == "failed"


def test_duckdb_apply_reverifies_after_hook_and_refuses_changed_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "reverify-destination.duckdb"
    duckdb.connect(str(destination)).close()
    source = _project(tmp_path, monkeypatch, destination=destination)
    _add_source_hook(source, "INSERT INTO source_rows VALUES (3, 'three')")

    planned = runner.invoke(app, ["plan", "users", "--out", "plan.json"])
    assert planned.exit_code == 0, planned.output

    applied = runner.invoke(app, ["apply", "plan.json", "--auto-approve", "--allow-hooks"])

    assert applied.exit_code == 1
    assert "plan changed after source hooks" in applied.output
    assert _rows(source, "SELECT id, name FROM source_rows ORDER BY id") == [
        (1, "one"),
        (2, "two"),
        (3, "three"),
    ]
    assert _rows(
        destination, "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'users'"
    ) == [(0,)]


def test_duckdb_exact_apply_replays_payload_without_running_source_hook(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pyrage import x25519

    destination = tmp_path / "exact-destination.duckdb"
    duckdb.connect(str(destination)).close()
    source = _project(tmp_path, monkeypatch, destination=destination)
    with duckdb.connect(str(source)) as connection:
        connection.execute("CREATE TABLE hook_audit (event VARCHAR)")
    _add_source_hook(source, "INSERT INTO hook_audit VALUES ('must-not-run')")

    identity = x25519.Identity.generate()
    monkeypatch.setenv("DRT_SECRETS_KEY", str(identity))
    planned = runner.invoke(
        app,
        [
            "plan",
            "users",
            "--out",
            "plan.json",
            "--include-values",
            "--recipient",
            str(identity.to_public()),
        ],
    )
    assert planned.exit_code == 0, planned.output

    with duckdb.connect(str(source)) as connection:
        connection.execute("DELETE FROM source_rows")

    applied = runner.invoke(
        app, ["apply", "plan.json", "--exact", "--auto-approve", "--allow-hooks"]
    )

    assert applied.exit_code == 0, applied.output
    assert _rows(source, "SELECT count(*) FROM hook_audit") == [(0,)]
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
