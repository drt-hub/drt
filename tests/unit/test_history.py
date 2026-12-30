"""Unit tests for sync execution history (#276)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from drt.state.history import HistoryEntry, HistoryManager
from tests.conftest import public_methods


def _entry(
    sync_name: str = "demo",
    started_at: str | None = None,
    status: str = "success",
    records_synced: int = 10,
    records_failed: int = 0,
    errors: list[str] | None = None,
) -> HistoryEntry:
    if started_at is None:
        started_at = datetime.now(timezone.utc).isoformat()
    return HistoryEntry(
        sync_name=sync_name,
        started_at=started_at,
        completed_at=started_at,  # close enough for unit tests
        duration_seconds=1.5,
        status=status,
        records_synced=records_synced,
        records_failed=records_failed,
        errors=errors or [],
    )


# ---------------------------------------------------------------------------
# append + read
# ---------------------------------------------------------------------------


class TestHistoryAppendAndRead:
    def test_hook_outcomes_are_persisted_without_sql_or_driver_text(self, tmp_path: Path) -> None:
        entry = _entry(sync_name="hooks")
        entry.hook_outcomes = [
            {
                "phase": "pre_extract",
                "index": 1,
                "status": "failed",
                "duration_seconds": 0.25,
                "error_code": "RuntimeError",
            }
        ]
        HistoryManager(tmp_path).append(entry)

        raw = (tmp_path / ".drt" / "history" / "hooks.jsonl").read_text()
        assert "SELECT TEMPLATE_SECRET" not in raw
        assert "driver echoed" not in raw
        assert json.loads(raw)["hook_outcomes"][0]["error_code"] == "RuntimeError"

    def test_append_creates_file_with_one_jsonl_line(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        mgr.append(_entry(sync_name="alpha"))

        out = (tmp_path / ".drt" / "history" / "alpha.jsonl").read_text().splitlines()
        assert len(out) == 1
        data = json.loads(out[0])
        assert data["sync_name"] == "alpha"
        assert data["status"] == "success"

    def test_read_returns_newest_first(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        # Insert in chronological order; read should reverse them.
        mgr.append(_entry(sync_name="s", started_at="2026-05-01T10:00:00+00:00"))
        mgr.append(_entry(sync_name="s", started_at="2026-05-02T10:00:00+00:00"))
        mgr.append(_entry(sync_name="s", started_at="2026-05-03T10:00:00+00:00"))

        entries = mgr.read(sync_name="s")
        assert [e.started_at[:10] for e in entries] == [
            "2026-05-03",
            "2026-05-02",
            "2026-05-01",
        ]

    def test_read_limit_caps_results(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        for i in range(10):
            mgr.append(
                _entry(
                    sync_name="s",
                    started_at=f"2026-05-{i + 1:02d}T00:00:00+00:00",
                )
            )
        assert len(mgr.read(sync_name="s", limit=3)) == 3

    @pytest.mark.parametrize("append_newer_first", [True, False])
    def test_read_breaks_started_at_ties_by_run_id(
        self, tmp_path: Path, append_newer_first: bool
    ) -> None:
        # Both insertion orders: the tie-break, not append order, decides the survivor.
        mgr = HistoryManager(tmp_path)
        started_at = "2026-05-01T10:00:00+00:00"
        older_tie = _entry(sync_name="s", started_at=started_at)
        older_tie.run_id = "run-a"
        newer_tie = _entry(sync_name="s", started_at=started_at)
        newer_tie.run_id = "run-b"
        for entry in (newer_tie, older_tie) if append_newer_first else (older_tie, newer_tie):
            mgr.append(entry)

        assert [entry.run_id for entry in mgr.read("s", limit=1)] == ["run-b"]

    def test_a_missing_run_id_sorts_below_an_empty_one_like_nulls_last(
        self, tmp_path: Path
    ) -> None:
        mgr = HistoryManager(tmp_path)
        started_at = "2026-05-01T10:00:00+00:00"
        missing = _entry(sync_name="s", started_at=started_at)
        missing.run_id = None
        empty = _entry(sync_name="s", started_at=started_at)
        empty.run_id = ""
        mgr.append(missing)
        mgr.append(empty)

        assert [entry.run_id for entry in mgr.read("s", limit=1)] == [""]

    def test_sync_run_id_breaks_ties_when_run_ids_are_missing(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        started_at = "2026-05-01T10:00:00+00:00"
        first = _entry(sync_name="s", started_at=started_at)
        first.sync_run_id = "sync-a"
        second = _entry(sync_name="s", started_at=started_at)
        second.sync_run_id = "sync-b"
        mgr.append(second)
        mgr.append(first)

        assert [entry.sync_run_id for entry in mgr.read("s", limit=1)] == ["sync-b"]

    def test_read_all_syncs_merges_and_sorts(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        mgr.append(_entry(sync_name="alpha", started_at="2026-05-01T00:00:00+00:00"))
        mgr.append(_entry(sync_name="beta", started_at="2026-05-02T00:00:00+00:00"))
        mgr.append(_entry(sync_name="alpha", started_at="2026-05-03T00:00:00+00:00"))

        entries = mgr.read(sync_name=None)
        # All three returned, newest first regardless of which sync.
        assert len(entries) == 3
        assert entries[0].sync_name == "alpha"
        assert entries[0].started_at.startswith("2026-05-03")
        assert entries[1].sync_name == "beta"
        assert entries[2].started_at.startswith("2026-05-01")

    def test_read_returns_empty_when_no_history_dir(self, tmp_path: Path) -> None:
        assert HistoryManager(tmp_path).read() == []

    def test_read_skips_malformed_lines(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        mgr.append(_entry(sync_name="s"))
        # Inject a corrupted line directly.
        path = tmp_path / ".drt" / "history" / "s.jsonl"
        path.write_text(path.read_text() + "this is not json\n")
        # Append another good entry on top.
        mgr.append(_entry(sync_name="s"))

        entries = mgr.read(sync_name="s")
        # Two valid entries, malformed line skipped (warning logged).
        assert len(entries) == 2

    def test_errors_are_truncated_to_max(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        many_errors = [f"err {i}" for i in range(20)]
        mgr.append(_entry(sync_name="s", errors=many_errors))
        entries = mgr.read(sync_name="s")
        assert len(entries[0].errors) == HistoryManager._MAX_ERRORS_PER_ENTRY


# ---------------------------------------------------------------------------
# prune
# ---------------------------------------------------------------------------


class TestHistoryPrune:
    def test_prune_removes_old_entries(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        now = datetime.now(timezone.utc)
        old = (now - timedelta(days=45)).isoformat()
        recent = (now - timedelta(days=2)).isoformat()
        mgr.append(_entry(sync_name="s", started_at=old))
        mgr.append(_entry(sync_name="s", started_at=recent))

        removed = mgr.prune("s", retention_days=30)
        assert removed == 1
        remaining = mgr.read(sync_name="s")
        assert len(remaining) == 1
        assert remaining[0].started_at == recent

    def test_prune_noop_when_all_recent(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        for i in range(3):
            mgr.append(
                _entry(
                    sync_name="s",
                    started_at=(datetime.now(timezone.utc) - timedelta(hours=i)).isoformat(),
                )
            )
        assert mgr.prune("s", retention_days=30) == 0

    def test_prune_noop_when_file_missing(self, tmp_path: Path) -> None:
        assert HistoryManager(tmp_path).prune("nonexistent", retention_days=30) == 0

    def test_prune_keeps_malformed_timestamp(self, tmp_path: Path) -> None:
        """Better to keep a row a human can inspect than silently drop it."""
        mgr = HistoryManager(tmp_path)
        path = tmp_path / ".drt" / "history" / "s.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        # Hand-write an entry with an unparseable started_at.
        bad = {
            "sync_name": "s",
            "started_at": "not-a-date",
            "completed_at": "not-a-date",
            "duration_seconds": 0.0,
            "status": "success",
            "records_synced": 1,
            "records_failed": 0,
            "errors": [],
            "cursor_value_used": None,
            "dry_run": False,
        }
        path.write_text(json.dumps(bad) + "\n")
        # Prune should not crash and should keep the entry.
        removed = mgr.prune("s", retention_days=1)
        assert removed == 0
        assert len(mgr.read(sync_name="s")) == 1


# ---------------------------------------------------------------------------
# Engine integration
# ---------------------------------------------------------------------------


class TestEngineHistoryIntegration:
    """run_sync writes a HistoryEntry on completion (and skips on dry-run)."""

    def _setup_sync(self):
        from collections.abc import Iterator

        from drt.config.credentials import BigQueryProfile
        from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
        from drt.destinations.base import SyncResult

        class FakeSource:
            def extract(
                self, query: str, config: object, *, query_tags: dict[str, str] | None = None
            ) -> Iterator[dict]:
                yield from [{"id": 1}, {"id": 2}, {"id": 3}]

            def test_connection(self, config: object) -> bool:
                return True

        class FakeDestination:
            def load(
                self,
                records: list[dict],
                config: DestinationConfig,
                sync_options: SyncOptions,
            ) -> SyncResult:
                r = SyncResult()
                r.success = len(records)
                return r

        sync = SyncConfig.model_validate(
            {
                "name": "history_demo",
                "model": "ref('users')",
                "destination": {"type": "rest_api", "url": "https://example.com"},
                "sync": {"batch_size": 10, "on_error": "skip"},
            }
        )
        return (
            FakeSource(),
            FakeDestination(),
            sync,
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
        )

    def test_history_entry_appended_after_successful_run(self, tmp_path: Path) -> None:
        from drt.engine.sync import run_sync

        source, dest, sync, profile = self._setup_sync()
        mgr = HistoryManager(tmp_path)
        run_sync(sync, source, dest, profile, tmp_path, history_manager=mgr)

        entries = mgr.read(sync_name="history_demo")
        assert len(entries) == 1
        e = entries[0]
        assert e.status == "success"
        assert e.records_synced == 3
        assert e.records_failed == 0
        assert e.duration_seconds >= 0

    def test_applied_plan_and_approver_land_on_the_history_entry(self, tmp_path: Path) -> None:
        from drt.engine.sync import run_sync

        source, dest, sync, profile = self._setup_sync()
        mgr = HistoryManager(tmp_path)
        run_sync(
            sync,
            source,
            dest,
            profile,
            tmp_path,
            history_manager=mgr,
            plan_id="sha256:abc",
            approved_by="alice",
        )
        run_sync(sync, source, dest, profile, tmp_path, history_manager=mgr)

        newest, ordinary = mgr.read(sync_name="history_demo")
        applied, plain = sorted([newest, ordinary], key=lambda e: e.plan_id is None)
        assert (applied.plan_id, applied.approved_by) == ("sha256:abc", "alice")
        assert (plain.plan_id, plain.approved_by) == (None, None)

    def test_executed_ddl_lands_on_history_and_is_omitted_otherwise(self, tmp_path: Path) -> None:
        from drt.config.models import DestinationConfig, SyncOptions
        from drt.destinations.base import SyncResult, TablePreparation
        from drt.engine.sync import run_sync

        source, _dest, sync, profile = self._setup_sync()

        class ManagedFakeDestination:
            def prepare_table(
                self,
                records: list[dict],
                config: DestinationConfig,
                sync_options: SyncOptions,
                *,
                dry_run: bool,
            ) -> TablePreparation:
                assert sync_options._source_column_types == {}
                statement = "ALTER TABLE users ADD COLUMN score TEXT NULL"
                if not dry_run and not sync_options._executed_ddl:
                    sync_options._executed_ddl.append(statement)
                    return TablePreparation(
                        records,
                        ddl=[statement],
                        warnings=["managed table warning"],
                    )
                return TablePreparation(records)

            def reset_write_state(
                self, config: DestinationConfig, sync_options: SyncOptions
            ) -> None:
                pass

            def load(
                self,
                records: list[dict],
                config: DestinationConfig,
                sync_options: SyncOptions,
            ) -> SyncResult:
                return SyncResult(success=len(records))

        mgr = HistoryManager(tmp_path)
        run_sync(
            sync,
            source,
            ManagedFakeDestination(),
            profile,
            tmp_path,
            history_manager=mgr,
        )

        entry = mgr.read(sync_name="history_demo")[0]
        assert entry.ddl == ["ALTER TABLE users ADD COLUMN score TEXT NULL"]
        raw = json.loads((tmp_path / ".drt" / "history" / "history_demo.jsonl").read_text())
        assert raw["ddl"] == entry.ddl

    def test_history_skipped_on_dry_run(self, tmp_path: Path) -> None:
        from drt.engine.sync import run_sync

        source, dest, sync, profile = self._setup_sync()
        mgr = HistoryManager(tmp_path)
        run_sync(sync, source, dest, profile, tmp_path, dry_run=True, history_manager=mgr)

        assert mgr.read(sync_name="history_demo") == []

    def test_history_records_failure_status_when_destination_raises(self, tmp_path: Path) -> None:
        import pytest

        from drt.config.credentials import BigQueryProfile
        from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
        from drt.destinations.base import SyncResult
        from drt.engine.sync import run_sync

        class FakeSource:
            def extract(
                self, query: str, config: object, *, query_tags: dict[str, str] | None = None
            ):
                yield {"id": 1}

            def test_connection(self, config: object) -> bool:
                return True

        class ExplodingDestination:
            def load(
                self,
                records: list[dict],
                config: DestinationConfig,
                sync_options: SyncOptions,
            ) -> SyncResult:
                raise RuntimeError("upstream down")

        sync = SyncConfig.model_validate(
            {
                "name": "explode_sync",
                "model": "ref('x')",
                "destination": {"type": "rest_api", "url": "https://example.com"},
                "sync": {"batch_size": 10, "on_error": "fail"},
            }
        )
        profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
        mgr = HistoryManager(tmp_path)

        with pytest.raises(RuntimeError, match="upstream down"):
            run_sync(
                sync, FakeSource(), ExplodingDestination(), profile, tmp_path, history_manager=mgr
            )

        entries = mgr.read(sync_name="explode_sync")
        assert len(entries) == 1
        e = entries[0]
        assert e.status == "failed"
        assert any("upstream down" in err for err in e.errors)


# --- HistoryStore Protocol (#756) --------------------------------------------

_HISTORY_STORE_METHODS = {"append", "read", "prune"}


def test_local_history_manager_satisfies_history_store(tmp_path: Path) -> None:
    from drt.state.history import HistoryStore, LocalHistoryManager

    assert isinstance(LocalHistoryManager(tmp_path), HistoryStore)


def test_history_manager_alias_preserved() -> None:
    from drt.state.history import HistoryManager, LocalHistoryManager

    assert HistoryManager is LocalHistoryManager


def test_history_store_protocol_covers_local_public_api() -> None:
    from drt.state.history import LocalHistoryManager

    assert public_methods(LocalHistoryManager) == _HISTORY_STORE_METHODS


# --- Correlation IDs (#762) ---------------------------------------------------


class TestHistoryEntryCorrelationIds:
    def test_default_to_none(self) -> None:
        entry = _entry()
        assert entry.run_id is None
        assert entry.sync_run_id is None

    def test_round_trip_through_append_and_read(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        entry = HistoryEntry(
            sync_name="s",
            started_at="2026-05-01T00:00:00+00:00",
            completed_at="2026-05-01T00:00:01+00:00",
            duration_seconds=1.0,
            status="success",
            records_synced=1,
            records_failed=0,
            run_id="cli-1",
            sync_run_id="sync-1",
        )
        mgr.append(entry)

        [loaded] = mgr.read(sync_name="s")
        assert loaded.run_id == "cli-1"
        assert loaded.sync_run_id == "sync-1"

    def test_plan_lineage_round_trips_and_defaults_to_none(self, tmp_path: Path) -> None:
        assert _entry().plan_id is None and _entry().approved_by is None
        assert _entry().exact is None
        mgr = HistoryManager(tmp_path)
        entry = HistoryEntry(
            sync_name="s",
            started_at="2026-05-01T00:00:00+00:00",
            completed_at="2026-05-01T00:00:01+00:00",
            duration_seconds=1.0,
            status="success",
            records_synced=1,
            records_failed=0,
            plan_id="sha256:abc",
            approved_by="alice",
            exact=True,
        )
        mgr.append(entry)

        [loaded] = mgr.read(sync_name="s")
        assert (loaded.plan_id, loaded.approved_by) == ("sha256:abc", "alice")
        assert loaded.exact is True

    def test_absent_optional_fields_are_left_out_of_the_serialized_line(
        self, tmp_path: Path
    ) -> None:
        mgr = HistoryManager(tmp_path)
        entry = _entry()
        mgr.append(entry)

        [line] = (
            (tmp_path / ".drt" / "history" / f"{entry.sync_name}.jsonl").read_text().splitlines()
        )

        assert not {"guards", "plan_id", "approved_by", "exact", "ddl", "backfill"} & set(
            json.loads(line)
        )

    def test_backfill_summary_round_trips_without_window_rows(self, tmp_path: Path) -> None:
        mgr = HistoryManager(tmp_path)
        entry = _entry()
        entry.backfill = {
            "effective_start": 0,
            "ceiling": 6,
            "windows_planned": 2,
            "windows_completed": 1,
            "failed_window": 1,
            "failed_window_bounds": {"low": 3, "high": 6},
            "final_checkpoint": "3",
        }
        mgr.append(entry)

        [loaded] = mgr.read(sync_name=entry.sync_name)
        assert loaded.backfill == entry.backfill
        assert "windows" not in loaded.to_json_dict()

    def test_a_pre_762_jsonl_line_still_loads(self, tmp_path: Path) -> None:
        """The reader unpacks each line via HistoryEntry(**data); a line
        written before these fields existed has neither key at all, and must
        still load — via the dataclass defaults, not a migration."""
        mgr = HistoryManager(tmp_path)
        path = tmp_path / ".drt" / "history" / "s.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        old_format = {
            "sync_name": "s",
            "started_at": "2026-01-01T00:00:00+00:00",
            "completed_at": "2026-01-01T00:00:01+00:00",
            "duration_seconds": 1.0,
            "status": "success",
            "records_synced": 1,
            "records_failed": 0,
            "errors": [],
            "cursor_value_used": None,
            "dry_run": False,
            # no run_id / sync_run_id key at all
        }
        path.write_text(json.dumps(old_format) + "\n")

        [loaded] = mgr.read(sync_name="s")
        assert loaded.run_id is None
        assert loaded.sync_run_id is None
        assert loaded.backfill is None
