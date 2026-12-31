"""Tests for `drt docs generate --format json` and its versioned manifest schema."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from drt.cli.main import app
from drt.config.fingerprint import sync_fingerprints
from drt.docs import (
    SCHEMA_VERSION,
    Destination,
    DestinationPlan,
    Edge,
    Manifest,
    Project,
    Source,
    Sync,
    SyncColumn,
    SyncField,
    SyncRun,
    SyncStateSnapshot,
    build_manifest,
)

runner = CliRunner()


def test_schema_version_is_8() -> None:
    assert SCHEMA_VERSION == 8


def test_manifest_reports_hook_configuration_without_hook_sql(tmp_path: Path) -> None:
    _write_project(tmp_path)
    _write_sync(
        tmp_path,
        "hooks.yml",
        {
            "name": "hooks",
            "model": "SELECT 1 AS id",
            "destination": {
                "type": "postgres",
                "host": "localhost",
                "dbname": "warehouse",
                "table": "users",
                "upsert_key": ["id"],
            },
            "sync": {
                "mode": "upsert",
                "hooks": {"pre_extract": [{"sql": "SELECT 'MANIFEST_TEMPLATE_SECRET'"}]},
            },
        },
    )

    payload = build_manifest(tmp_path, full_labels=True).to_dict()
    hook_sync = next(sync for sync in payload["syncs"] if sync["name"] == "hooks")
    assert hook_sync["pre_extract_configured"] is True
    assert "MANIFEST_TEMPLATE_SECRET" not in json.dumps(payload)
    assert "sql" not in hook_sync


def _write_project(project_dir: Path, profile: str = "bq_prod", name: str = "demo") -> None:
    (project_dir / "drt_project.yml").write_text(
        yaml.safe_dump(
            {
                "name": name,
                "version": "0.1",
                "profile": profile,
                "source": {"type": "bigquery"},
            }
        )
    )


def _write_sync(project_dir: Path, filename: str, sync: dict[str, object]) -> None:
    syncs_dir = project_dir / "syncs"
    syncs_dir.mkdir(exist_ok=True)
    (syncs_dir / filename).write_text(yaml.safe_dump(sync))


def _pg_sync(name: str, table: str) -> dict[str, object]:
    return {
        "name": name,
        "model": f"SELECT * FROM {name}",
        "destination": {
            "type": "postgres",
            "host": "localhost",
            "dbname": "warehouse",
            "table": table,
            "upsert_key": ["id"],
        },
        "sync": {"mode": "upsert"},
    }


def _write_state(project_dir: Path, payload: dict[str, dict[str, object]]) -> None:
    state_dir = project_dir / ".drt"
    state_dir.mkdir(exist_ok=True)
    (state_dir / "state.json").write_text(json.dumps(payload))


def _history_entry(sync_name: str, started_at: str, **overrides: object) -> dict[str, object]:
    """One on-disk HistoryEntry line (the .drt/history JSONL shape)."""
    entry: dict[str, object] = {
        "sync_name": sync_name,
        "started_at": started_at,
        "completed_at": "2026-05-14T00:00:05+00:00",
        "duration_seconds": 5.0,
        "status": "success",
        "records_synced": 10,
        "records_failed": 0,
        "errors": [],
        "cursor_value_used": None,
        "dry_run": False,
    }
    entry.update(overrides)
    return entry


def _write_history(project_dir: Path, sync_name: str, entries: list[dict[str, object]]) -> None:
    hist_dir = project_dir / ".drt" / "history"
    hist_dir.mkdir(parents=True, exist_ok=True)
    (hist_dir / f"{sync_name}.jsonl").write_text("".join(json.dumps(e) + "\n" for e in entries))


def _write_dlq(project_dir: Path, sync_name: str, n: int) -> None:
    dlq_dir = project_dir / ".drt" / "dlq"
    dlq_dir.mkdir(parents=True, exist_ok=True)
    (dlq_dir / f"{sync_name}.jsonl").write_text(
        "".join(json.dumps({"record": {"id": i}, "error": "boom"}) + "\n" for i in range(n))
    )


class TestManifestRoundTrip:
    def test_round_trip_preserves_all_fields(self) -> None:
        original = Manifest(
            schema_version=SCHEMA_VERSION,
            drt_version="0.8.0",
            generated_at="2026-05-14T01:00:00Z",
            project=Project(name="demo", profile="bq_prod"),
            syncs=[
                Sync(
                    name="users_to_hubspot",
                    source="bq_prod",
                    destination="dest_hubspot_x",
                    mode="upsert",
                    description="Sync users",
                    tags=("production", "crm"),
                    state=SyncStateSnapshot(
                        last_sync_at="2026-05-14T00:00:00Z",
                        last_cursor_value="2026-05-13T23:55:00Z",
                        rows_synced=1248,
                        last_status="success",
                        last_error=None,
                    ),
                    runs=(
                        SyncRun(
                            started_at="2026-05-14T00:00:00Z",
                            completed_at="2026-05-14T00:00:07Z",
                            duration_seconds=7.2,
                            status="partial",
                            records_synced=1200,
                            records_failed=48,
                            errors=("row 12: boom",),
                            cursor_value_used="2026-05-13T23:55:00Z",
                            exact=True,
                        ),
                    ),
                    fields=(
                        SyncField(name="email_address", source_name="email", mask="hash"),
                        SyncField(name="phone", source_name="phone", mask="truncate"),
                    ),
                    columns=(
                        SyncColumn(name="email", type="string", description="Primary ID"),
                        SyncColumn(name="score", type="number"),
                    ),
                    columns_source="declared",
                    dlq_depth=3,
                    config_hash="0123456789abcdef",
                ),
            ],
            sources=[Source(name="bq_prod", type="bigquery")],
            destinations=[
                Destination(
                    name="dest_hubspot_x",
                    type="hubspot",
                    label="hubspot (x)",
                    plan=DestinationPlan(status="needs-api-diff", reason="API read needed."),
                )
            ],
            edges=[
                Edge(kind="source_to_sync", from_="bq_prod", to="users_to_hubspot"),
                Edge(kind="sync_to_destination", from_="users_to_hubspot", to="dest_hubspot_x"),
            ],
        )

        roundtrip = Manifest.from_dict(original.to_dict())

        assert roundtrip == original
        assert roundtrip.syncs[0].config_hash == "0123456789abcdef"

    def test_round_trip_preserves_none_config_hash(self) -> None:
        original = Manifest(
            schema_version=SCHEMA_VERSION,
            drt_version="0.9.0",
            syncs=[Sync(name="s", source="src", destination="dst", mode="full")],
        )

        roundtrip = Manifest.from_dict(original.to_dict())

        assert roundtrip.syncs[0].config_hash is None
        # Matches every other optional v2+ field (state/runs/fields/dlq_depth):
        # omitted when absent rather than emitted as a null placeholder.
        assert "config_hash" not in roundtrip.to_dict()["syncs"][0]

    @pytest.mark.parametrize("schema_version", [1, 2, 3, 4, 5, 6, 7])
    def test_old_shape_without_config_hash_loads_as_none(self, schema_version: int) -> None:
        old_shape = {
            "schema_version": schema_version,
            "drt_version": "0.8.5",
            "generated_at": "2026-08-05T00:00:00Z",
            "project": {"name": "demo", "profile": "bq_prod"},
            "syncs": [
                {
                    "name": "users",
                    "source": "bq_prod",
                    "destination": "dest_postgres",
                    "mode": "upsert",
                    "description": "",
                    "tags": [],
                }
            ],
            "sources": [],
            "destinations": [],
            "edges": [],
        }

        manifest = Manifest.from_dict(old_shape)

        assert manifest.schema_version == schema_version
        assert manifest.syncs[0].config_hash is None
        assert manifest.syncs[0].columns == ()
        assert manifest.syncs[0].columns_source is None

    def test_edge_from_is_serialized_as_from_keyword(self) -> None:
        m = Manifest(
            schema_version=SCHEMA_VERSION,
            drt_version="0.8.0",
            edges=[Edge(kind="lookup", from_="a", to="b")],
        )
        data = m.to_dict()
        assert data["edges"][0] == {"kind": "lookup", "from": "a", "to": "b"}

    def test_state_omitted_when_none(self) -> None:
        m = Manifest(
            schema_version=SCHEMA_VERSION,
            drt_version="0.8.0",
            syncs=[Sync(name="s", source="src", destination="dst", mode="full")],
        )
        sync_dict = m.to_dict()["syncs"][0]
        assert "state" not in sync_dict

    def test_v2_blocks_omitted_when_absent(self) -> None:
        """A sync with no machine-local data and no declared columns serializes
        exactly like a v1 sync — v2 is a pure superset (#698)."""
        m = Manifest(
            schema_version=SCHEMA_VERSION,
            drt_version="0.9.0",
            syncs=[Sync(name="s", source="src", destination="dst", mode="full")],
        )
        sync_dict = m.to_dict()["syncs"][0]
        assert "runs" not in sync_dict
        assert "fields" not in sync_dict
        assert "dlq_depth" not in sync_dict
        assert "columns" not in sync_dict

    def test_v6_columns_omit_description_when_absent(self) -> None:
        manifest = Manifest(
            schema_version=SCHEMA_VERSION,
            drt_version="1.3.0",
            syncs=[
                Sync(
                    name="s",
                    source="src",
                    destination="dst",
                    mode="full",
                    columns=(
                        SyncColumn(name="email", type="string", description="Primary ID"),
                        SyncColumn(name="score", type="number"),
                    ),
                )
            ],
        )
        assert manifest.to_dict()["syncs"][0]["columns"] == [
            {"name": "email", "type": "string", "description": "Primary ID"},
            {"name": "score", "type": "number"},
        ]

    def test_builder_includes_authored_columns_without_state(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        sync = _pg_sync("users", "public.users")
        sync["columns"] = [
            {"name": "id", "type": "integer", "description": "Warehouse key"},
            {"name": "email", "type": "string"},
        ]
        sync["contract"] = {"enforced": True}
        _write_sync(tmp_path, "users.yml", sync)

        manifest = build_manifest(tmp_path, include_state=False)

        assert manifest.syncs[0].columns == (
            SyncColumn(name="id", type="integer", description="Warehouse key"),
            SyncColumn(name="email", type="string"),
        )


class TestBuildManifestWithState:
    def test_sync_config_hash_matches_fingerprint_module(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))

        manifest = build_manifest(tmp_path)

        assert manifest.syncs[0].config_hash == sync_fingerprints(tmp_path)["users"]

    def test_no_state_still_includes_config_hash(self, tmp_path: Path) -> None:
        """ADR 0006: config_hash is a repo fact, not run state — --no-state
        removes the latest-state snapshot, history, and DLQ depth, but a
        state:modified baseline generated with --no-state must still be
        usable, so the fingerprint must survive."""
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))

        manifest = build_manifest(tmp_path, include_state=False)

        expected = sync_fingerprints(tmp_path)["users"]
        assert manifest.syncs[0].config_hash == expected
        assert manifest.to_dict()["syncs"][0]["config_hash"] == expected

    def test_include_state_attaches_renamed_fields(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        _write_state(
            tmp_path,
            {
                "users": {
                    "sync_name": "users",
                    "last_run_at": "2026-05-14T00:00:00Z",
                    "records_synced": 1248,
                    "status": "success",
                    "error": None,
                    "last_cursor_value": "2026-05-13T23:55:00Z",
                }
            },
        )

        manifest = build_manifest(tmp_path, include_state=True)
        sync = next(s for s in manifest.syncs if s.name == "users")

        assert sync.state is not None
        # Public schema names — renamed from internal SyncState
        assert sync.state.last_sync_at == "2026-05-14T00:00:00Z"
        assert sync.state.rows_synced == 1248
        assert sync.state.last_status == "success"
        assert sync.state.last_error is None
        assert sync.state.last_cursor_value == "2026-05-13T23:55:00Z"

    def test_include_state_false_skips_state(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        _write_state(
            tmp_path,
            {
                "users": {
                    "sync_name": "users",
                    "last_run_at": "2026-05-14T00:00:00Z",
                    "records_synced": 1248,
                    "status": "success",
                    "error": None,
                    "last_cursor_value": None,
                }
            },
        )

        manifest = build_manifest(tmp_path, include_state=False)
        sync = next(s for s in manifest.syncs if s.name == "users")
        assert sync.state is None

    def test_sync_without_state_row(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        # No state.json on disk
        manifest = build_manifest(tmp_path, include_state=True)
        sync = next(s for s in manifest.syncs if s.name == "users")
        assert sync.state is None

    def test_generated_at_is_iso8601_z(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        manifest = build_manifest(tmp_path, include_state=False)
        # ISO-8601 with Z suffix (UTC)
        assert manifest.generated_at.endswith("Z")
        assert "T" in manifest.generated_at

    def test_project_block_populated(self, tmp_path: Path) -> None:
        _write_project(tmp_path, profile="my_profile", name="my_project")
        manifest = build_manifest(tmp_path)
        assert manifest.project is not None
        assert manifest.project.name == "my_project"
        assert manifest.project.profile == "my_profile"


class TestBuildManifestRuns:
    """Schema v2 (#698): recent run history from .drt/history embedded per sync."""

    def _project_with_history(self, tmp_path: Path, entries: list[dict[str, object]]) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        _write_history(tmp_path, "users", entries)

    def test_runs_embedded_newest_first(self, tmp_path: Path) -> None:
        self._project_with_history(
            tmp_path,
            [
                _history_entry("users", "2026-05-14T00:00:00+00:00", records_synced=100),
                _history_entry(
                    "users",
                    "2026-05-14T01:00:00+00:00",
                    status="failed",
                    records_synced=0,
                    records_failed=100,
                    duration_seconds=1.5,
                    cursor_value_used="2026-05-13T23:00:00Z",
                ),
            ],
        )

        manifest = build_manifest(tmp_path, include_state=True)
        runs = manifest.syncs[0].runs

        assert [r.started_at for r in runs] == [
            "2026-05-14T01:00:00+00:00",
            "2026-05-14T00:00:00+00:00",
        ]
        newest = runs[0]
        assert newest.status == "failed"
        assert newest.duration_seconds == 1.5
        assert newest.records_failed == 100
        assert newest.cursor_value_used == "2026-05-13T23:00:00Z"

    def test_history_depth_limits_runs(self, tmp_path: Path) -> None:
        self._project_with_history(
            tmp_path,
            [_history_entry("users", f"2026-05-14T0{i}:00:00+00:00") for i in range(3)],
        )
        manifest = build_manifest(tmp_path, include_state=True, history_depth=2)
        assert len(manifest.syncs[0].runs) == 2

    def test_history_depth_zero_disables_runs(self, tmp_path: Path) -> None:
        self._project_with_history(tmp_path, [_history_entry("users", "2026-05-14T00:00:00+00:00")])
        manifest = build_manifest(tmp_path, include_state=True, history_depth=0)
        assert manifest.syncs[0].runs == ()

    def test_no_state_omits_runs(self, tmp_path: Path) -> None:
        self._project_with_history(tmp_path, [_history_entry("users", "2026-05-14T00:00:00+00:00")])
        manifest = build_manifest(tmp_path, include_state=False)
        assert manifest.syncs[0].runs == ()
        assert "runs" not in manifest.to_dict()["syncs"][0]

    def test_run_errors_redacted_by_default(self, tmp_path: Path) -> None:
        """The #698 interlock: error strings carry connection details, so the
        #696 safe-by-default policy covers them too."""
        self._project_with_history(
            tmp_path,
            [
                _history_entry(
                    "users",
                    "2026-05-14T00:00:00+00:00",
                    status="failed",
                    errors=[
                        "connection to postgres://drt:hunter2@db.internal:5432/wh failed",
                        "notify admin@corp.example about host=db.internal",
                    ],
                )
            ],
        )
        manifest = build_manifest(tmp_path, include_state=True)
        blob = json.dumps(manifest.to_dict())
        assert "hunter2" not in blob
        assert "db.internal" not in blob
        assert "admin@corp.example" not in blob
        errors = manifest.syncs[0].runs[0].errors
        assert all("« redacted »" in e for e in errors)

    def test_full_labels_keeps_error_text(self, tmp_path: Path) -> None:
        self._project_with_history(
            tmp_path,
            [
                _history_entry(
                    "users",
                    "2026-05-14T00:00:00+00:00",
                    status="failed",
                    errors=["connection to postgres://db.internal:5432/wh failed"],
                )
            ],
        )
        manifest = build_manifest(tmp_path, include_state=True, full_labels=True)
        assert manifest.syncs[0].runs[0].errors == (
            "connection to postgres://db.internal:5432/wh failed",
        )


class TestManifestV4Lineage:
    """Schema v4 (#1222, ADR 0013): plan_id / guards on runs; approver only with --full-labels."""

    _LINEAGE = {
        "plan_id": "sha256:abc",
        "approved_by": "alice",
        "guards": {"tripped": [{"guard": "max_deletes"}], "forced": True},
    }

    def _project(self, tmp_path: Path, **entry: object) -> None:
        TestBuildManifestRuns()._project_with_history(
            tmp_path, [_history_entry("users", "2026-05-14T00:00:00+00:00", **entry)]
        )

    def test_default_manifest_carries_plan_and_guards_but_not_the_approver(
        self, tmp_path: Path
    ) -> None:
        self._project(tmp_path, **self._LINEAGE)

        run = build_manifest(tmp_path, include_state=True).to_dict()["syncs"][0]["runs"][0]

        assert run["plan_id"] == "sha256:abc"
        assert run["guards"]["forced"] is True
        assert "approved_by" not in run

    def test_full_labels_adds_the_approver(self, tmp_path: Path) -> None:
        self._project(tmp_path, **self._LINEAGE)

        run = build_manifest(tmp_path, include_state=True, full_labels=True).to_dict()["syncs"][0][
            "runs"
        ][0]

        assert run["approved_by"] == "alice"

    def test_ordinary_runs_omit_every_v4_key_and_a_round_trip_keeps_it_that_way(
        self, tmp_path: Path
    ) -> None:
        self._project(tmp_path)

        data = build_manifest(tmp_path, include_state=True).to_dict()
        run = data["syncs"][0]["runs"][0]

        assert not {"plan_id", "guards", "approved_by"} & set(run)
        assert Manifest.from_dict(data).to_dict() == data

    def test_a_v3_manifest_without_the_keys_still_loads(self) -> None:
        v3 = {
            "schema_version": 3,
            "drt_version": "1.1.0",
            "syncs": [
                {
                    "name": "users",
                    "source": "s",
                    "destination": "d",
                    "mode": "upsert",
                    "runs": [
                        {
                            "started_at": "t0",
                            "completed_at": "t1",
                            "duration_seconds": 1.0,
                            "status": "success",
                            "records_synced": 1,
                            "records_failed": 0,
                            "errors": [],
                            "cursor_value_used": None,
                        }
                    ],
                }
            ],
        }

        run = Manifest.from_dict(v3).syncs[0].runs[0]

        assert (run.plan_id, run.guards, run.approved_by) == (None, None, None)


class TestManifestV7Catalog:
    """ADR 0019 additions from real sync config and history artifacts."""

    def test_exact_plan_coverage_and_managed_table_declaration(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        sync = _pg_sync("users", "public.users")
        destination = sync["destination"]
        assert isinstance(destination, dict)
        destination.update({"manage_table": True, "on_schema_change": "append_new_columns"})
        sync["columns"] = [{"name": "id", "type": "integer"}]
        sync["contract"] = {"enforced": True}
        _write_sync(tmp_path, "users.yml", sync)
        _write_history(
            tmp_path,
            "users",
            [
                _history_entry(
                    "users",
                    "2026-11-07T01:00:00+00:00",
                    plan_id="sha256:reviewed",
                    approved_by="alice",
                    guards={"tripped": [{"guard": "max_deletes"}], "forced": True},
                    exact=True,
                )
            ],
        )

        default = build_manifest(tmp_path, include_state=True).to_dict()
        full = build_manifest(tmp_path, include_state=True, full_labels=True).to_dict()

        assert default["destinations"][0]["plan"]["status"] == "available"
        assert "manage_table" not in default["destinations"][0]
        assert "on_schema_change" not in default["destinations"][0]
        assert default["syncs"][0]["plan"]["status"] == "available"
        assert default["syncs"][0]["manage_table"] is True
        assert default["syncs"][0]["on_schema_change"] == "append_new_columns"
        assert default["syncs"][0]["columns_source"] == "declared"
        run = default["syncs"][0]["runs"][0]
        assert run["exact"] is True and "approved_by" not in run
        assert full["syncs"][0]["runs"][0]["approved_by"] == "alice"
        assert Manifest.from_dict(default).to_dict() == default

    def test_defaults_and_absent_exact_are_omitted(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        _write_history(
            tmp_path,
            "users",
            [_history_entry("users", "2026-11-07T01:00:00+00:00")],
        )

        data = build_manifest(tmp_path, include_state=True).to_dict()

        assert "manage_table" not in data["syncs"][0]
        assert "on_schema_change" not in data["syncs"][0]
        assert "columns_source" not in data["syncs"][0]
        assert "exact" not in data["syncs"][0]["runs"][0]

    def test_schema_v6_manifest_still_loads_without_v7_fields(self) -> None:
        v6 = {
            "schema_version": 6,
            "drt_version": "1.3.0",
            "syncs": [
                {
                    "name": "users",
                    "source": "warehouse",
                    "destination": "dest",
                    "mode": "upsert",
                    "columns": [{"name": "id", "type": "integer"}],
                }
            ],
            "destinations": [{"name": "dest", "type": "postgres", "label": "users"}],
        }

        manifest = Manifest.from_dict(v6)

        assert manifest.schema_version == 6
        assert manifest.syncs[0].columns_source is None
        assert manifest.syncs[0].plan is None
        assert manifest.syncs[0].manage_table is None
        assert manifest.syncs[0].on_schema_change is None
        assert manifest.destinations[0].plan is None
        serialized = manifest.to_dict()
        assert "columns_source" not in serialized["syncs"][0]
        assert "plan" not in serialized["syncs"][0]
        assert "manage_table" not in serialized["syncs"][0]
        assert "on_schema_change" not in serialized["syncs"][0]
        assert "plan" not in serialized["destinations"][0]

    @pytest.mark.parametrize(
        ("option", "value", "reason_fragment"),
        [
            ("match_policy", "update_only", "match_policy"),
            ("incremental_strategy", "diff", "incremental_strategy: diff"),
        ],
    )
    def test_sync_plan_applies_postgres_planner_blockers(
        self,
        tmp_path: Path,
        option: str,
        value: str,
        reason_fragment: str,
    ) -> None:
        _write_project(tmp_path)
        sync = _pg_sync("users", "public.users")
        options = sync["sync"]
        assert isinstance(options, dict)
        options[option] = value
        _write_sync(tmp_path, "users.yml", sync)

        data = build_manifest(tmp_path).to_dict()

        assert data["destinations"][0]["plan"]["status"] == "available"
        assert data["syncs"][0]["plan"]["status"] == "unavailable"
        assert reason_fragment in data["syncs"][0]["plan"]["reason"]

    def test_managed_table_declarations_are_per_sync_for_shared_table(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        first = _pg_sync("first", "public.users")
        second = _pg_sync("second", "public.users")
        first_destination = first["destination"]
        second_destination = second["destination"]
        assert isinstance(first_destination, dict)
        assert isinstance(second_destination, dict)
        first_destination.update({"manage_table": True, "on_schema_change": "append_new_columns"})
        second_destination.update({"manage_table": False, "on_schema_change": "ignore"})
        _write_sync(tmp_path, "first.yml", first)
        _write_sync(tmp_path, "second.yml", second)

        data = build_manifest(tmp_path).to_dict()

        assert len(data["destinations"]) == 1
        assert "manage_table" not in data["destinations"][0]
        syncs = {sync["name"]: sync for sync in data["syncs"]}
        assert syncs["first"]["manage_table"] is True
        assert syncs["first"]["on_schema_change"] == "append_new_columns"
        assert syncs["second"]["manage_table"] is False
        assert syncs["second"]["on_schema_change"] == "ignore"


@pytest.mark.parametrize(
    "bad",
    [
        {"destination": {"extra": True}},
        {"destination": {"plan": {"status": "available"}}},
        {"sync": {"plan": {"status": "available"}}},
        {"sync": {"manage_table": "true"}},
        {"sync": {"on_schema_change": "drop_columns"}},
        {"sync": {"columns_source": "generated"}},
        {
            "sync": {
                "runs": [
                    {
                        "started_at": "t0",
                        "completed_at": "t1",
                        "duration_seconds": 1.0,
                        "status": "success",
                        "records_synced": 1,
                        "records_failed": 0,
                        "exact": "yes",
                    }
                ]
            }
        },
    ],
)
def test_malformed_v7_fields_are_rejected(bad: dict[str, dict[str, object]]) -> None:
    destination = {"name": "dest", "type": "postgres", "label": "users"}
    destination.update(bad.get("destination", {}))
    sync: dict[str, object] = {
        "name": "users",
        "source": "warehouse",
        "destination": "dest",
        "mode": "upsert",
    }
    sync.update(bad.get("sync", {}))
    document = {
        "schema_version": 7,
        "drt_version": "1.3.1",
        "syncs": [sync],
        "destinations": [destination],
    }

    with pytest.raises(ValueError):
        Manifest.from_dict(document)


class TestBuildManifestFields:
    """Schema v2 (#808): declared write-side column facts from field_mappings + mask."""

    def _sync_with_options(self, **options: object) -> dict[str, object]:
        sync = _pg_sync("users", "public.users")
        sync["sync"] = {"mode": "upsert", **options}
        return sync

    def test_mappings_and_mask_merge_on_post_rename_name(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        _write_sync(
            tmp_path,
            "users.yml",
            self._sync_with_options(
                field_mappings={"email": "email_address", "created": "created_at"},
                mask={
                    "email_address": "hash",
                    "ssn": {"strategy": "truncate", "length": 4},
                },
            ),
        )

        manifest = build_manifest(tmp_path)
        fields = manifest.syncs[0].fields

        # Sorted by destination-side name; mask keys reference post-rename names.
        assert [(f.name, f.source_name, f.mask) for f in fields] == [
            ("created_at", "created", None),
            ("email_address", "email", "hash"),
            ("ssn", "ssn", "truncate"),
        ]

    def test_fields_emitted_without_state(self, tmp_path: Path) -> None:
        """Declared columns are a function of the repo, not the machine —
        they survive --no-state like the rest of the catalog."""
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", self._sync_with_options(mask={"email": "redact"}))
        manifest = build_manifest(tmp_path, include_state=False)
        assert manifest.syncs[0].fields == (
            SyncField(name="email", source_name="email", mask="redact"),
        )

    def test_no_declarations_omit_fields_key(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        manifest = build_manifest(tmp_path)
        assert manifest.syncs[0].fields == ()
        assert "fields" not in manifest.to_dict()["syncs"][0]


class TestBuildManifestDlq:
    """Schema v2 (#698/#808): current DLQ depth per sync, for the DLQ badge."""

    def test_dlq_depth_counts_entries(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        _write_dlq(tmp_path, "users", 3)
        manifest = build_manifest(tmp_path, include_state=True)
        assert manifest.syncs[0].dlq_depth == 3

    def test_dlq_depth_zero_when_no_queue(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        manifest = build_manifest(tmp_path, include_state=True)
        assert manifest.syncs[0].dlq_depth == 0

    def test_dlq_depth_absent_without_state(self, tmp_path: Path) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        _write_dlq(tmp_path, "users", 3)
        manifest = build_manifest(tmp_path, include_state=False)
        assert manifest.syncs[0].dlq_depth is None
        assert "dlq_depth" not in manifest.to_dict()["syncs"][0]


class TestStateErrorRedaction:
    """The pre-existing state.last_error leak, closed by the #698 interlock."""

    def _project_with_error(self, tmp_path: Path, error: str) -> None:
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        _write_state(
            tmp_path,
            {
                "users": {
                    "sync_name": "users",
                    "last_run_at": "2026-05-14T00:00:00Z",
                    "records_synced": 0,
                    "status": "failed",
                    "error": error,
                    "last_cursor_value": None,
                }
            },
        )

    def test_last_error_redacted_by_default(self, tmp_path: Path) -> None:
        self._project_with_error(
            tmp_path, "could not reach https://api.corp.example/hook (token=abc123)"
        )
        manifest = build_manifest(tmp_path, include_state=True)
        state = manifest.syncs[0].state
        assert state is not None and state.last_error is not None
        assert "api.corp.example" not in state.last_error
        assert "abc123" not in state.last_error
        assert "« redacted »" in state.last_error

    def test_last_error_verbatim_with_full_labels(self, tmp_path: Path) -> None:
        self._project_with_error(tmp_path, "could not reach https://api.corp.example/hook")
        manifest = build_manifest(tmp_path, include_state=True, full_labels=True)
        state = manifest.syncs[0].state
        assert state is not None
        assert state.last_error == "could not reach https://api.corp.example/hook"


class TestDocsGenerateJsonCLI:
    def test_writes_manifest_json_to_output_dir(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.chdir(tmp_path)
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))

        result = runner.invoke(app, ["docs", "generate", "--format", "json", "--output", "out"])

        assert result.exit_code == 0
        manifest_path = tmp_path / "out" / "manifest.json"
        assert manifest_path.exists()

        data = json.loads(manifest_path.read_text())
        assert data["schema_version"] == SCHEMA_VERSION
        assert "drt_version" in data
        assert data["project"]["name"] == "demo"
        assert len(data["syncs"]) == 1
        assert data["syncs"][0]["name"] == "users"

    def test_default_output_is_target_docs(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.chdir(tmp_path)
        _write_project(tmp_path)
        result = runner.invoke(app, ["docs", "generate", "--format", "json"])
        assert result.exit_code == 0
        assert (tmp_path / "target" / "docs" / "manifest.json").exists()

    def test_no_state_flag_omits_state_block(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.chdir(tmp_path)
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        _write_state(
            tmp_path,
            {
                "users": {
                    "sync_name": "users",
                    "last_run_at": "2026-05-14T00:00:00Z",
                    "records_synced": 1,
                    "status": "success",
                    "error": None,
                    "last_cursor_value": None,
                }
            },
        )

        result = runner.invoke(
            app,
            ["docs", "generate", "--format", "json", "--output", "out", "--no-state"],
        )
        assert result.exit_code == 0
        data = json.loads((tmp_path / "out" / "manifest.json").read_text())
        assert "state" not in data["syncs"][0]
        assert "runs" not in data["syncs"][0]
        assert "dlq_depth" not in data["syncs"][0]

    def test_history_depth_flag_limits_runs(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.chdir(tmp_path)
        _write_project(tmp_path)
        _write_sync(tmp_path, "users.yml", _pg_sync("users", "public.users"))
        _write_history(
            tmp_path,
            "users",
            [_history_entry("users", f"2026-05-14T0{i}:00:00+00:00") for i in range(3)],
        )

        result = runner.invoke(
            app,
            [
                "docs",
                "generate",
                "--format",
                "json",
                "--output",
                "out",
                "--history-depth",
                "1",
            ],
        )
        assert result.exit_code == 0
        data = json.loads((tmp_path / "out" / "manifest.json").read_text())
        runs = data["syncs"][0]["runs"]
        assert len(runs) == 1
        assert runs[0]["started_at"] == "2026-05-14T02:00:00+00:00"

    def test_html_writes_static_site(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.chdir(tmp_path)
        _write_project(tmp_path)
        result = runner.invoke(app, ["docs", "generate", "--format", "html"])
        assert result.exit_code == 0, result.output
        assert (tmp_path / "target" / "docs" / "index.html").exists()


class TestManifestV5MetaAndFreshness:
    """Schema v5 (#1226): sync.meta and the declared freshness contract."""

    def _project(self, tmp_path: Path, extra: dict[str, object]) -> None:
        import yaml

        _write_project(tmp_path)
        sync = _pg_sync("users", "public.users")
        sync.update(extra)
        (tmp_path / "syncs").mkdir(exist_ok=True)
        (tmp_path / "syncs" / "users.yml").write_text(yaml.safe_dump(sync))

    def test_meta_and_declared_freshness_are_emitted_without_an_email_by_default(
        self, tmp_path: Path
    ) -> None:
        self._project(
            tmp_path,
            {
                "meta": {"owner": "Growth", "owner_email": "growth@example.com", "maturity": "low"},
                "alerts": {"on_stale": {"max_age": "6h", "never_run": "error"}},
            },
        )

        sync = build_manifest(tmp_path).to_dict()["syncs"][0]

        assert sync["meta"] == {"owner": "Growth", "maturity": "low"}
        assert sync["freshness"] == {"max_age_seconds": 21600, "never_run": "error"}
        assert "growth@example.com" not in json.dumps(sync)

    def test_full_labels_adds_the_owner_email(self, tmp_path: Path) -> None:
        self._project(tmp_path, {"meta": {"owner": "Growth", "owner_email": "growth@example.com"}})

        sync = build_manifest(tmp_path, full_labels=True).to_dict()["syncs"][0]

        assert sync["meta"]["owner_email"] == "growth@example.com"

    def test_a_sync_without_them_omits_both_keys_and_round_trips(self, tmp_path: Path) -> None:
        self._project(tmp_path, {})

        data = build_manifest(tmp_path).to_dict()

        assert "meta" not in data["syncs"][0] and "freshness" not in data["syncs"][0]
        assert Manifest.from_dict(data).to_dict() == data

    def test_a_v4_manifest_still_loads(self) -> None:
        v4 = {
            "schema_version": 4,
            "drt_version": "1.2.1",
            "syncs": [{"name": "u", "source": "s", "destination": "d", "mode": "upsert"}],
        }

        sync = Manifest.from_dict(v4).syncs[0]

        assert sync.meta is None and sync.freshness is None


@pytest.mark.parametrize(
    "bad",
    [
        {"meta": []},
        {"meta": "owner"},
        {"meta": {"owner": 123}},
        {"meta": {"owner": "a", "extra": 1}},
        {"meta": {"maturity": "ultra"}},
        {"freshness": {"max_age_seconds": "6h"}},
        {"freshness": {"max_age_seconds": 60, "never_run": "maybe"}},
        {"freshness": {"max_age_seconds": 60, "bogus": 1}},
        {"freshness": []},
    ],
)
def test_malformed_v5_meta_or_freshness_is_rejected_consistently(bad: dict[str, object]) -> None:
    doc = {
        "schema_version": 5,
        "drt_version": "1.3.0",
        "syncs": [{"name": "u", "source": "s", "destination": "d", "mode": "upsert", **bad}],
    }

    with pytest.raises(ValueError):
        Manifest.from_dict(doc)
