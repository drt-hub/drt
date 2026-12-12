"""Unit tests for the Databricks-backed warehouse state/history/DLQ stores (#1108).

Mock-based, like tests/unit/test_state_warehouse_snowflake.py's Snowflake
counterpart: proves dispatch, parameter shape, the probe-then-UPDATE-or-INSERT
translation for single-row upserts, and `replace()`'s scratch-table-free
stale-id-delete + chunked VALUES-MERGE design (see warehouse_databricks.py's
module docstring for the full history — an earlier scratch-table draft was
caught by Codex review breaking the documented escape hatch and getting
Databricks' MERGE clause order wrong before this shape was settled on). Real
round-trip behavior is proven live in
tests/integration/dwh/test_databricks_warehouse_state_smoke.py — a mock
cursor can't validate the SQL itself (#908's lesson).
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from drt.config.credentials import DatabricksProfile
from drt.state.dlq import DeadLetter
from drt.state.history import HistoryEntry
from drt.state.manager import SyncState
from drt.state.warehouse_databricks import (
    DatabricksWarehouseDlqBackend,
    DatabricksWarehouseHistoryStore,
    DatabricksWarehouseStateStore,
)


def _profile(**overrides: object) -> DatabricksProfile:
    defaults: dict = {
        "type": "databricks",
        "server_hostname": "dbc-xxx.cloud.databricks.com",
        "http_path": "/sql/1.0/warehouses/abc",
        "catalog": "main",
    }
    defaults.update(overrides)
    return DatabricksProfile(**defaults)


def _mock_conn(*, fetchone=None, fetchall=None) -> MagicMock:
    conn = MagicMock()
    cur = MagicMock()
    cur.fetchone.return_value = fetchone
    cur.fetchall.return_value = fetchall or []
    conn.cursor.return_value = cur
    return conn


class TestEnsureTableExists:
    """The concurrent-first-use race guard shared by all three stores'
    _ensure_table() -- same shape as DatabricksSource.ensure_managed_schema()
    (#1108), tested directly rather than through one store's _ensure_table
    wrapper since the logic is common to all three."""

    def test_swallows_the_concurrent_create_race(self) -> None:
        from drt.state.warehouse_databricks import _ensure_table_exists

        conn = MagicMock()
        conn.cursor.return_value.execute.side_effect = Exception("concurrent create race")
        with (
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists",
                side_effect=[False, True],
            ),
        ):
            _ensure_table_exists(conn, _profile(), "_drt_runs", "id STRING")  # must not raise

    def test_reraises_when_still_absent_after_create_fails(self) -> None:
        from drt.state.warehouse_databricks import _ensure_table_exists

        conn = MagicMock()
        conn.cursor.return_value.execute.side_effect = Exception("insufficient privileges")
        with (
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists",
                side_effect=[False, False],
            ),
        ):
            try:
                _ensure_table_exists(conn, _profile(), "_drt_runs", "id STRING")
                raise AssertionError("expected the exception to propagate")
            except Exception as e:
                assert "insufficient privileges" in str(e)


class TestDatabricksWarehouseStateStore:
    def test_transient_marker_read_error_does_not_fall_back(self) -> None:
        class TransientError(Exception):
            sqlstate = "08006"
            error_code = "TEMPORARY_UNAVAILABLE"

        conn = _mock_conn()
        conn.cursor.return_value.execute.side_effect = TransientError("connection lost")
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            pytest.raises(TransientError, match="connection lost"),
        ):
            DatabricksWarehouseStateStore(_profile()).get_last_sync("s")
        assert conn.cursor.return_value.execute.call_count == 1

    def test_undefined_marker_error_is_the_only_legacy_fallback(self) -> None:
        from drt.state.warehouse_databricks import _is_undefined_cursor_boundary

        server_error = type("ServerOperationError", (Exception,), {})
        assert _is_undefined_cursor_boundary(
            server_error("[UNRESOLVED_COLUMN.WITH_SUGGESTION] cursor_boundary; SQLSTATE: 42703")
        )
        assert not _is_undefined_cursor_boundary(
            server_error("[UNRESOLVED_COLUMN.WITH_SUGGESTION] some_other_column; SQLSTATE: 42703")
        )

    def test_get_last_sync_returns_none_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_databricks._table_exists", return_value=False):
            assert DatabricksWarehouseStateStore(_profile()).get_last_sync("s") is None

    def test_get_all_returns_empty_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_databricks._table_exists", return_value=False):
            assert DatabricksWarehouseStateStore(_profile()).get_all() == {}

    def test_get_all_reconstructs_every_sync(self) -> None:
        rows = [
            ("a", "t0", 1, "success", None, None),
            ("b", "t1", 2, "failed", "boom", "cur-2"),
        ]
        conn = _mock_conn(fetchall=rows)
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            result = DatabricksWarehouseStateStore(_profile()).get_all()

        assert set(result) == {"a", "b"}
        assert result["b"].status == "failed"
        assert result["b"].error == "boom"

    def test_reset_returns_false_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_databricks._table_exists", return_value=False):
            assert DatabricksWarehouseStateStore(_profile()).reset("s") is False

    def test_reset_deletes_and_returns_true_when_a_row_existed(self) -> None:
        """Existence is probed before DELETE rather than trusting
        cursor.rowcount afterward -- see module docstring for why."""
        conn = _mock_conn(fetchone=(1,))
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            assert DatabricksWarehouseStateStore(_profile()).reset("s") is True
        executed = [str(c.args[0]) for c in conn.cursor.return_value.execute.call_args_list]
        assert any(sql.startswith("SELECT 1 FROM") for sql in executed)
        assert any(sql.startswith("DELETE FROM") for sql in executed)

    def test_reset_returns_false_when_row_absent_even_though_table_exists(self) -> None:
        conn = _mock_conn(fetchone=None)
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            assert DatabricksWarehouseStateStore(_profile()).reset("s") is False
        # DELETE still runs unconditionally -- idempotent no-op when absent.
        executed = [str(c.args[0]) for c in conn.cursor.return_value.execute.call_args_list]
        assert any(sql.startswith("DELETE FROM") for sql in executed)

    def test_now_returns_an_iso_timestamp(self) -> None:
        from datetime import datetime

        datetime.fromisoformat(DatabricksWarehouseStateStore(_profile()).now())

    def test_get_last_sync_reconstructs_sync_state(self) -> None:
        conn = _mock_conn(fetchone=("2026-09-06T00:00:00+00:00", 5, "success", None, "cursor-1"))
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            state = DatabricksWarehouseStateStore(_profile()).get_last_sync("my_sync")

        assert state == SyncState(
            sync_name="my_sync",
            last_run_at="2026-09-06T00:00:00+00:00",
            records_synced=5,
            status="success",
            error=None,
            last_cursor_value="cursor-1",
        )

    def test_get_last_sync_returns_none_when_table_exists_but_sync_never_ran(self) -> None:
        conn = _mock_conn(fetchone=None)
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            assert DatabricksWarehouseStateStore(_profile()).get_last_sync("never_run") is None

    def test_save_sync_ensures_schema_and_inserts_when_absent(self) -> None:
        conn = _mock_conn(fetchone=None)  # row probe: absent
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema") as ensure_schema,
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=False
            ) as table_exists,
        ):
            DatabricksWarehouseStateStore(_profile()).save_sync(
                SyncState(sync_name="s", last_run_at="t", records_synced=1, status="success")
            )

        ensure_schema.assert_called_once()
        table_exists.assert_called_once()
        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        assert any(sql.startswith("SELECT 1 FROM") for sql in executed)
        assert any(
            sql.startswith("INSERT INTO") and "VALUES (?, ?, ?, ?, ?, ?)" in sql for sql in executed
        )
        assert not any(sql.startswith("UPDATE") for sql in executed)
        assert not any("MERGE" in sql or "CREATE OR REPLACE" in sql for sql in executed)

    def test_save_sync_updates_when_present(self) -> None:
        conn = _mock_conn(fetchone=(1,))  # row probe: exists
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseStateStore(_profile()).save_sync(
                SyncState(sync_name="s", last_run_at="t", records_synced=1, status="success")
            )

        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        assert any(sql.startswith("UPDATE") for sql in executed)
        assert not any(sql.startswith("INSERT INTO") for sql in executed)

    def test_save_sync_skips_create_table_when_preprovisioned(self) -> None:
        """The escape hatch: a pre-provisioned table must never see the
        CREATE statement, even the IF NOT EXISTS form -- and (unlike an
        earlier draft) no scratch table CREATE either, since save_sync now
        issues only SELECT/UPDATE/INSERT against the real table."""
        conn = _mock_conn()
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseStateStore(_profile()).save_sync(
                SyncState(sync_name="s", last_run_at="t", records_synced=1, status="success")
            )

        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        assert not any("CREATE" in sql for sql in executed)


class TestDatabricksWarehouseHistoryStore:
    def test_read_returns_empty_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_databricks._table_exists", return_value=False):
            assert DatabricksWarehouseHistoryStore(_profile()).read() == []

    def test_read_with_no_sync_name_reads_across_every_sync(self) -> None:
        row = ("s", "t0", "t1", 1.5, "success", 3, 0, [], None, False, "run-1", "sync-run-1")
        conn = _mock_conn(fetchall=[row])
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            entries = DatabricksWarehouseHistoryStore(_profile()).read(sync_name=None)

        assert len(entries) == 1
        sql = str(conn.cursor.return_value.execute.call_args.args[0])
        assert "WHERE sync_name" not in sql
        assert (
            "ORDER BY started_at DESC, run_id DESC NULLS LAST, "
            "sync_run_id DESC NULLS LAST LIMIT" in sql
        )

    def test_read_breaks_started_at_ties_by_run_id_before_limit(self) -> None:
        row_b = ("s", "t0", "t1", 1.5, "success", 2, 0, [], None, False, "run-b", "sr-b")
        row_a = ("s", "t0", "t1", 1.5, "success", 1, 0, [], None, False, "run-a", "sr-a")
        conn = _mock_conn(fetchall=[row_b, row_a])
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            entries = DatabricksWarehouseHistoryStore(_profile()).read("s", limit=2)

        assert [entry.run_id for entry in entries] == ["run-b", "run-a"]
        sql = str(conn.cursor.return_value.execute.call_args.args[0])
        assert (
            "ORDER BY started_at DESC, run_id DESC NULLS LAST, "
            "sync_run_id DESC NULLS LAST LIMIT" in sql
        )

    def test_prune_returns_zero_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_databricks._table_exists", return_value=False):
            assert DatabricksWarehouseHistoryStore(_profile()).prune("s", 30) == 0

    def test_prune_counts_then_deletes_and_returns_the_count(self) -> None:
        """Counted before DELETE rather than trusting cursor.rowcount
        afterward -- see module docstring for why."""
        conn = _mock_conn(fetchone=(3,))
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            assert DatabricksWarehouseHistoryStore(_profile()).prune("s", 30) == 3
        executed = [str(c.args[0]) for c in conn.cursor.return_value.execute.call_args_list]
        assert any(sql.startswith("SELECT COUNT(*)") for sql in executed)
        assert any(sql.startswith("DELETE FROM") for sql in executed)

    def test_prune_skips_delete_when_nothing_matches(self) -> None:
        conn = _mock_conn(fetchone=(0,))
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            assert DatabricksWarehouseHistoryStore(_profile()).prune("s", 30) == 0
        executed = [str(c.args[0]) for c in conn.cursor.return_value.execute.call_args_list]
        assert not any(sql.startswith("DELETE FROM") for sql in executed)

    def test_append_is_best_effort_and_never_raises(self) -> None:
        with patch(
            "drt.state.warehouse_databricks._connect",
            side_effect=RuntimeError("connection failed"),
        ):
            # Must not raise -- see the HistoryStore Protocol's append() contract.
            DatabricksWarehouseHistoryStore(_profile()).append(
                HistoryEntry(
                    sync_name="s",
                    started_at="t0",
                    completed_at="t1",
                    duration_seconds=1.0,
                    status="success",
                    records_synced=1,
                    records_failed=0,
                )
            )

    def test_append_uses_select_form_for_the_parse_json_column(self) -> None:
        """Databricks disallows a function call (parse_json) inside a VALUES
        literal list, so the errors column write must use INSERT ... SELECT,
        not INSERT ... VALUES."""
        conn = _mock_conn()
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseHistoryStore(_profile()).append(
                HistoryEntry(
                    sync_name="s",
                    started_at="t0",
                    completed_at="t1",
                    duration_seconds=1.0,
                    status="success",
                    records_synced=1,
                    records_failed=0,
                    guards={"forced": True, "tripped": [{"guard": "max_deletes"}]},
                )
            )

        sql = str(conn.cursor.return_value.execute.call_args.args[0])
        assert "INSERT INTO" in sql
        assert "SELECT" in sql
        assert "parse_json(?)" in sql
        assert "VALUES" not in sql
        # The mock probe reports no ``guards`` column and ALTER "succeeds", so the
        # optional column is written (the dedicated suite covers every branch).
        assert ", guards)" in sql
        assert len(conn.cursor.return_value.execute.call_args.args[1]) == 13

    def test_read_reconstructs_history_entry_from_a_json_string_variant(self) -> None:
        row = ("s", "t0", "t1", 1.5, "success", 3, 0, "[]", None, False, "run-1", "sync-run-1")
        conn = _mock_conn(fetchall=[row])
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            entries = DatabricksWarehouseHistoryStore(_profile()).read("s")

        assert entries == [
            HistoryEntry(
                sync_name="s",
                started_at="t0",
                completed_at="t1",
                duration_seconds=1.5,
                status="success",
                records_synced=3,
                records_failed=0,
                errors=[],
                cursor_value_used=None,
                dry_run=False,
                run_id="run-1",
                sync_run_id="sync-run-1",
            )
        ]

    def test_read_reconstructs_history_entry_from_an_already_parsed_variant(self) -> None:
        row = ("s", "t0", "t1", 1.5, "success", 3, 0, [], None, False, "run-1", "sync-run-1")
        conn = _mock_conn(fetchall=[row])
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            entries = DatabricksWarehouseHistoryStore(_profile()).read("s")

        assert entries[0].errors == []


def _dead_letter(**overrides: object) -> DeadLetter:
    defaults: dict = {
        "record": {"a": 1},
        "error_message": "boom",
        "http_status": 500,
        "timestamp": "t0",
        "attempts": 1,
        "sync_run_id": "run-1",
        "id": "id-1",
    }
    defaults.update(overrides)
    return DeadLetter(**defaults)


class TestDatabricksWarehouseDlqBackend:
    def test_read_returns_empty_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_databricks._table_exists", return_value=False):
            assert DatabricksWarehouseDlqBackend(_profile()).read("s") == []

    def test_depth_returns_zero_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_databricks._table_exists", return_value=False):
            assert DatabricksWarehouseDlqBackend(_profile()).depth("s") == 0

    def test_count_delivery_unknown_returns_count_and_generated_sql(self) -> None:
        profile = _profile()
        conn = _mock_conn(fetchone=(5,))
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            assert DatabricksWarehouseDlqBackend(profile).count_delivery_unknown("customers") == 5

        sql, params = conn.cursor.return_value.execute.call_args.args
        assert str(sql) == (
            "SELECT COUNT(*) FROM main._drt._drt_dlq WHERE sync_name = ? AND ("
            "LOWER(error_message) LIKE '%delivery is unknown%' OR "
            "LOWER(error_message) LIKE '%delivery-unknown%' OR "
            "LOWER(error_message) LIKE '%delivery unknown%')"
        )
        assert params == ["customers"]
        conn.close.assert_called_once()

    def test_count_delivery_unknown_returns_zero_for_empty_or_missing_table(self) -> None:
        with patch("drt.state.warehouse_databricks._table_exists", return_value=False):
            assert DatabricksWarehouseDlqBackend(_profile()).count_delivery_unknown("s") == 0

        conn = _mock_conn(fetchone=None)
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            assert DatabricksWarehouseDlqBackend(_profile()).count_delivery_unknown("s") == 0

    def test_count_delivery_unknown_closes_connection_on_query_error(self) -> None:
        conn = _mock_conn()
        conn.cursor.return_value.execute.side_effect = RuntimeError("query failed")
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            pytest.raises(RuntimeError, match="query failed"),
        ):
            DatabricksWarehouseDlqBackend(_profile()).count_delivery_unknown("s")
        conn.close.assert_called_once()

    def test_all_depths_returns_empty_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_databricks._table_exists", return_value=False):
            assert DatabricksWarehouseDlqBackend(_profile()).all_depths() == {}

    def test_all_depths_skips_zero_depth_entries(self) -> None:
        conn = _mock_conn(fetchall=[("a", 3), ("b", 0)])
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            assert DatabricksWarehouseDlqBackend(_profile()).all_depths() == {"a": 3}

    def test_append_with_empty_list_is_a_pure_depth_read(self) -> None:
        conn = _mock_conn(fetchone=(0,))
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            assert DatabricksWarehouseDlqBackend(_profile()).append("s", []) == 0

    def test_append_upserts_via_values_merge(self) -> None:
        """#1121: append() moved from a per-entry probe-then-UPDATE-or-INSERT
        loop onto replace()'s own chunked MERGE (_upsert_dlq_entries) -- see
        module docstring for why the two now share one helper."""
        conn = _mock_conn(fetchone=(1,))  # depth() at the end
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            depth = DatabricksWarehouseDlqBackend(_profile()).append("s", [_dead_letter()])

        assert depth == 1
        executed = [str(c.args[0]) for c in conn.cursor.return_value.execute.call_args_list]
        assert not any(sql.startswith("SELECT 1 FROM") for sql in executed)
        assert not any(sql.startswith("UPDATE") for sql in executed)
        merge_sql = next(sql for sql in executed if sql.startswith("MERGE INTO"))
        assert "USING (SELECT * FROM (VALUES" in merge_sql
        assert "parse_json(s.record)" in merge_sql
        assert merge_sql.index("WHEN MATCHED") < merge_sql.index("WHEN NOT MATCHED THEN")

    def test_append_merge_does_not_touch_sync_name_on_match(self) -> None:
        """Matching globally on id and reassigning sync_name on a match
        would let one sync's append() silently move another sync's row
        into its own queue on an id collision -- same precedent as every
        other dialect's DLQ upsert (see _upsert_dlq_entries's docstring)."""
        conn = _mock_conn(fetchone=(1,))
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).append("s", [_dead_letter()])

        merge_call = next(
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("MERGE INTO")
        )
        sql = str(merge_call.args[0])
        update_clause = sql[sql.index("WHEN MATCHED") : sql.index("WHEN NOT MATCHED")]
        assert "sync_name" not in update_clause

    def test_append_dedupes_entries_sharing_the_same_id(self) -> None:
        """Two VALUES rows with the same id would make Delta's MERGE raise
        ("matched a single row from the target table with multiple rows of
        the source table") -- dedup keeps the last, matching the old
        per-entry loop's last-wins outcome."""
        conn = _mock_conn(fetchone=(1,))
        entries = [
            _dead_letter(id="id-1", error_message="first"),
            _dead_letter(id="id-1", error_message="second"),
        ]
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).append("s", entries)

        merge_calls = [
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("MERGE INTO")
        ]
        assert len(merge_calls) == 1
        _, params = merge_calls[0].args
        assert len(params) == 8  # one row, not two
        assert params[3] == "second"  # error_message column, last entry wins

    def test_append_chunks_many_entries_across_multiple_merge_statements(self) -> None:
        conn = _mock_conn(fetchone=(40,))
        entries = [_dead_letter(id=f"id-{i}", record={"n": i}) for i in range(40)]
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).append("s", entries)

        merge_calls = [
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("MERGE INTO")
        ]
        assert len(merge_calls) == 2
        assert sum(len(c.args[1]) // 8 for c in merge_calls) == 40

    def test_replace_upserts_via_values_merge_in_databricks_clause_order(self) -> None:
        """The #955 failure class this guards against, closed without a
        scratch table or an explicit transaction (Delta has neither
        available under the documented escape hatch / at all, respectively)
        -- see module docstring for the full design history."""
        conn = _mock_conn(fetchall=[])  # no existing ids -> nothing stale
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).replace("s", [_dead_letter()])

        executed = [str(c.args[0]) for c in conn.cursor.return_value.execute.call_args_list]
        assert any(sql.startswith("SELECT id FROM") for sql in executed)
        assert not any(sql.startswith("DELETE FROM") for sql in executed)
        assert not any("CREATE" in sql for sql in executed)
        merge_sql = next(sql for sql in executed if sql.startswith("MERGE INTO"))
        assert "USING (SELECT * FROM (VALUES" in merge_sql
        assert "parse_json(s.record)" in merge_sql
        # Databricks MERGE grammar: WHEN MATCHED before WHEN NOT MATCHED,
        # and no WHEN NOT MATCHED BY SOURCE at all in this design.
        assert merge_sql.index("WHEN MATCHED") < merge_sql.index("WHEN NOT MATCHED THEN")
        assert "WHEN NOT MATCHED BY SOURCE" not in merge_sql

    def test_replace_deletes_stale_ids_absent_from_new_entries(self) -> None:
        conn = _mock_conn(fetchall=[("keep-1",), ("stale-1",)])
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).replace("s", [_dead_letter(id="keep-1")])

        delete_call = next(
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("DELETE FROM")
        )
        sql, params = delete_call.args
        assert "IN (?)" in sql
        assert params == ["s", "stale-1"]

    def test_replace_upserts_before_deleting_stale_ids(self) -> None:
        """Ordering matters for crash-safety, not just final correctness
        (see module docstring): deleting stale ids before the upsert would
        mean a crash or a failed merge partway through leaves the queue with
        the old rows already gone and the new ones not yet landed."""
        conn = _mock_conn(fetchall=[("stale-1",)])
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).replace("s", [_dead_letter(id="new-1")])

        calls = conn.cursor.return_value.execute.call_args_list
        merge_index = next(i for i, c in enumerate(calls) if str(c.args[0]).startswith("MERGE"))
        delete_index = next(
            i for i, c in enumerate(calls) if str(c.args[0]).startswith("DELETE FROM")
        )
        assert merge_index < delete_index

    def test_replace_chunks_many_entries_across_multiple_merge_statements(self) -> None:
        """31 rows fit per MERGE at 8 columns under the native 255-marker
        limit (#734's _rows_per_chunk, reused rather than re-derived) -- 40
        entries need two chunks, and the whole operation is only atomic
        within a chunk, not across them (see module docstring)."""
        conn = _mock_conn(fetchall=[])
        entries = [_dead_letter(id=f"id-{i}", record={"n": i}) for i in range(40)]
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).replace("s", entries)

        merge_calls = [
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("MERGE INTO")
        ]
        assert len(merge_calls) == 2
        assert sum(len(c.args[1]) // 8 for c in merge_calls) == 40

    def test_replace_with_empty_list_deletes_directly_not_via_merge(self) -> None:
        """clear() must go through a plain DELETE rather than trusting a
        zero-row MERGE source's semantics on this platform."""
        conn = _mock_conn()
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).replace("s", [])

        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        assert any(sql.startswith("DELETE FROM") for sql in executed)
        assert not any("MERGE INTO" in sql for sql in executed)
        assert not any("CREATE" in sql for sql in executed)

    def test_clear_deletes_with_an_empty_list(self) -> None:
        conn = _mock_conn()
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).clear("s")

        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        assert any(sql.startswith("DELETE FROM") for sql in executed)
        assert not any("INSERT INTO" in sql for sql in executed)

    def test_reconcile_removes_with_explicit_placeholders(self) -> None:
        conn = _mock_conn(fetchall=[])
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).reconcile("s", remove_ids=["id-1", "id-2"])

        delete_call = next(
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("DELETE FROM")
        )
        sql, params = delete_call.args
        assert "IN (?, ?)" in sql
        assert params == ["s", "id-1", "id-2"]

    def test_reconcile_chunks_large_remove_id_lists(self) -> None:
        """Stays under the native 255-marker limit (#734) -- one slot
        reserved for sync_name in each chunk's statement."""
        conn = _mock_conn(fetchall=[])
        ids = [f"id-{i}" for i in range(300)]
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).reconcile("s", remove_ids=ids)

        delete_calls = [
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("DELETE FROM")
        ]
        assert len(delete_calls) == 2
        assert sum(len(c.args[1]) - 1 for c in delete_calls) == 300

    def test_reconcile_updates_via_values_merge(self) -> None:
        """#1121: reconcile()'s updates moved from a per-entry UPDATE loop
        onto a chunked, update-only MERGE (_update_dlq_entries) -- no WHEN
        NOT MATCHED branch, since these touch existing rows only."""
        conn = _mock_conn(fetchall=[])
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).reconcile(
                "s",
                updates={
                    "id-1": _dead_letter(
                        record={"a": 2},
                        error_message="still failing",
                        timestamp="t1",
                        attempts=3,
                        sync_run_id="run-2",
                    )
                },
            )

        merge_call = next(
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("MERGE INTO")
        )
        sql, params = merge_call.args
        assert "USING (SELECT * FROM (VALUES" in sql
        assert "parse_json(s.record)" in sql
        assert "WHEN NOT MATCHED" not in sql
        assert params[0] == "id-1"
        assert params[1] == '{"a": 2}'
        assert params[-1] == "s"  # sync_name, bound last

    def test_reconcile_chunks_many_updates_across_multiple_merge_statements(self) -> None:
        """36 rows fit per MERGE at 7 columns under the native 255-marker
        limit (one slot reserved for the shared sync_name param) -- 300
        updates need nine chunks."""
        conn = _mock_conn(fetchall=[])
        updates = {f"id-{i}": _dead_letter(id=f"id-{i}", record={"n": i}) for i in range(300)}
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseDlqBackend(_profile()).reconcile("s", updates=updates)

        merge_calls = [
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("MERGE INTO")
        ]
        assert len(merge_calls) == 9
        # Each chunk's params are 7 columns per row plus one trailing
        # sync_name -- subtract that shared param before dividing by 7.
        assert sum((len(c.args[1]) - 1) // 7 for c in merge_calls) == 300

    def test_read_reconstructs_dead_letter_from_a_json_string_variant(self) -> None:
        row = ("id-1", '{"a": 1}', "boom", 500, "t0", 2, "run-1")
        conn = _mock_conn(fetchall=[row])
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            entries = DatabricksWarehouseDlqBackend(_profile()).read("s")

        assert entries == [
            DeadLetter(
                record={"a": 1},
                error_message="boom",
                http_status=500,
                timestamp="t0",
                attempts=2,
                sync_run_id="run-1",
                id="id-1",
            )
        ]

    def test_read_reconstructs_dead_letter_from_an_already_parsed_variant(self) -> None:
        row = ("id-1", {"a": 1}, "boom", 500, "t0", 2, "run-1")
        conn = _mock_conn(fetchall=[row])
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            entries = DatabricksWarehouseDlqBackend(_profile()).read("s")

        assert entries[0].record == {"a": 1}


class TestDatabricksHistoryOptionalColumns:
    """Optional additive history columns (#1264): present / legacy / ALTER refused."""

    _BASE = (
        "sync_name started_at completed_at duration_seconds status records_synced "
        "records_failed errors cursor_value_used dry_run run_id sync_run_id"
    ).split()

    @staticmethod
    def _conn(
        columns: list[str], *, rows: list[tuple] | None = None, alter_error: bool = False
    ) -> MagicMock:
        conn = MagicMock()
        cur = conn.cursor.return_value
        cur.statements = []
        state = {"sql": ""}

        def execute(sql: Any, params: Any = None) -> None:
            state["sql"] = str(sql)
            cur.statements.append((str(sql), params))
            if alter_error and "ALTER TABLE" in str(sql):
                raise PermissionError("insufficient privileges")

        def fetchall() -> list[tuple]:
            if "information_schema.columns" in state["sql"]:
                return [(name,) for name in columns]
            return rows or []

        cur.execute.side_effect = execute
        cur.fetchall.side_effect = fetchall
        return conn

    @staticmethod
    def _entry(**kw: Any) -> HistoryEntry:
        return HistoryEntry(
            sync_name="s",
            started_at="t0",
            completed_at="t1",
            duration_seconds=1.0,
            status="success",
            records_synced=1,
            records_failed=0,
            **kw,
        )

    @staticmethod
    def _append(conn: MagicMock, entry: HistoryEntry) -> None:
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.sources.databricks.DatabricksSource.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            DatabricksWarehouseHistoryStore(_profile()).append(entry)

    @staticmethod
    def _insert(conn: MagicMock) -> tuple[str, Any]:
        return next((s, p) for s, p in conn.cursor.return_value.statements if "INSERT" in s)

    def test_writes_guards_json_when_the_column_exists(self) -> None:
        conn = self._conn([*self._BASE, "guards", "plan_id", "approved_by", "exact", "ddl"])
        guards = {"forced": True, "tripped": [{"guard": "max_deletes"}]}

        self._append(conn, self._entry(guards=guards))

        sql, params = self._insert(conn)
        assert ", guards, plan_id, approved_by, exact, ddl)" in sql and len(params) == 17
        assert json.loads(params[-5]) == guards
        assert not any("ALTER TABLE" in s for s, _ in conn.cursor.return_value.statements)

    def test_adds_the_missing_column_to_a_legacy_table_before_the_insert(self) -> None:
        conn = self._conn(self._BASE)

        self._append(conn, self._entry(guards={"forced": False, "tripped": []}))

        statements = [s for s, _ in conn.cursor.return_value.statements]
        alters = [s for s in statements if "ALTER TABLE" in s]
        assert len(alters) == 1 and "ADD COLUMNS (guards STRING)" in alters[0]
        assert statements.index(alters[0]) < next(
            i for i, s in enumerate(statements) if "INSERT" in s
        )
        assert len(self._insert(conn)[1]) == 13

    def test_stores_null_without_guards(self) -> None:
        conn = self._conn([*self._BASE, "guards", "plan_id", "approved_by", "exact", "ddl"])

        self._append(conn, self._entry())

        assert self._insert(conn)[1][-1] is None

    def test_falls_back_to_the_legacy_insert_when_alter_is_refused(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        conn = self._conn(self._BASE, alter_error=True)

        with caplog.at_level("WARNING"):
            self._append(conn, self._entry(guards={"forced": True, "tripped": []}))

        sql, params = self._insert(conn)
        assert "guards" not in sql and len(params) == 12
        assert "could not be added" in caplog.text

    def test_read_returns_guards_and_never_alters(self) -> None:
        guards = {"forced": True, "tripped": [{"guard": "max_delete_pct"}]}
        row = ("s", "t0", "t1", 1.5, "success", 3, 0, [], None, False, "r", "sr")
        conn = self._conn(
            [*self._BASE, "guards", "plan_id", "approved_by", "exact"],
            rows=[(*row, json.dumps(guards), None, None, None)],
        )
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
        ):
            entries = DatabricksWarehouseHistoryStore(_profile()).read("s")
        assert entries[0].guards == guards
        selects = [s for s, _ in conn.cursor.return_value.statements if "ORDER BY" in s]
        assert selects and "sync_run_id, guards" in selects[0]

        legacy = self._conn(self._BASE, rows=[row])
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=legacy),
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
        ):
            assert DatabricksWarehouseHistoryStore(_profile()).read()[0].guards is None
        statements = [s for s, _ in legacy.cursor.return_value.statements]
        assert not any("ALTER TABLE" in s for s in statements)
        assert not any("guards" in s for s in statements if "ORDER BY" in s)

    def test_resolution_is_cached_per_store_instance(self) -> None:
        conn = self._conn([*self._BASE, "guards", "plan_id", "approved_by", "exact", "ddl"])
        src = "drt.sources.databricks.DatabricksSource"
        store = DatabricksWarehouseHistoryStore(_profile())
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch(f"{src}.ensure_managed_schema"),
            patch(
                "drt.sources.databricks.DatabricksSource.managed_table_exists", return_value=True
            ),
        ):
            store.append(self._entry())
            store.append(self._entry())

        probes = [s for s, _ in conn.cursor.return_value.statements if "information_schema" in s]
        assert len(probes) == 1


class _MissingBoundaryError(Exception):
    """Databricks SQL unresolved-column error (SQLSTATE 42703) for cursor_boundary."""

    sqlstate = "42703"

    def __init__(self) -> None:
        super().__init__("[UNRESOLVED_COLUMN] cannot resolve cursor_boundary")


def _executed_sql(conn: MagicMock) -> list[str]:
    return [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]


def _letter(letter_id: str) -> DeadLetter:
    return DeadLetter(
        id=letter_id,
        record={"id": letter_id},
        error_message="boom",
        http_status=500,
        timestamp="2026-11-24T00:00:00+00:00",
        attempts=1,
        sync_run_id="run-1",
    )


class TestDatabricksBackfillMarkerAndStrictDlq:
    """Exclusive-boundary marker and strict non-evicting DLQ append (ADR 0021)."""

    def test_is_undefined_cursor_boundary_is_specific(self) -> None:
        from drt.state.warehouse_databricks import _is_undefined_cursor_boundary

        assert _is_undefined_cursor_boundary(_MissingBoundaryError())
        assert not _is_undefined_cursor_boundary(ValueError("unresolved cursor_boundary"))

        class _OtherColumn(_MissingBoundaryError):
            def __init__(self) -> None:
                Exception.__init__(self, "[UNRESOLVED_COLUMN] cannot resolve other")

        assert not _is_undefined_cursor_boundary(_OtherColumn())

    def test_get_last_sync_falls_back_to_the_legacy_select(self) -> None:
        conn = _mock_conn(fetchone=("2026-11-24T00:00:00+00:00", 3, "success", None, "7"))
        conn.cursor.return_value.execute.side_effect = [_MissingBoundaryError(), None]
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            state = DatabricksWarehouseStateStore(_profile()).get_last_sync("s")

        first, second = _executed_sql(conn)
        assert "cursor_boundary" in first and "cursor_boundary" not in second
        assert state is not None and state.last_cursor_value == "7"
        assert state.cursor_boundary is None

    def test_get_last_sync_reraises_unrelated_errors(self) -> None:
        conn = _mock_conn()
        conn.cursor.return_value.execute.side_effect = RuntimeError("boom")
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            pytest.raises(RuntimeError, match="boom"),
        ):
            DatabricksWarehouseStateStore(_profile()).get_last_sync("s")

    def test_get_all_falls_back_to_the_legacy_select(self) -> None:
        conn = _mock_conn(fetchall=[("s", "2026-11-24T00:00:00+00:00", 3, "success", None, "7")])
        conn.cursor.return_value.execute.side_effect = [_MissingBoundaryError(), None]
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
        ):
            states = DatabricksWarehouseStateStore(_profile()).get_all()

        assert "cursor_boundary" not in _executed_sql(conn)[1]
        assert states["s"].last_cursor_value == "7"

    def test_get_all_reraises_unrelated_errors(self) -> None:
        conn = _mock_conn()
        conn.cursor.return_value.execute.side_effect = RuntimeError("boom")
        with (
            patch("drt.state.warehouse_databricks._table_exists", return_value=True),
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            pytest.raises(RuntimeError, match="boom"),
        ):
            DatabricksWarehouseStateStore(_profile()).get_all()

    def test_save_sync_adds_the_column_then_inserts_the_boundary(self) -> None:
        conn = _mock_conn(fetchone=None)
        store = DatabricksWarehouseStateStore(_profile())
        state = SyncState("s", "t", 1, "success", last_cursor_value="10", cursor_boundary="excl")
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch.object(store, "_ensure_table"),
        ):
            store.save_sync(state)

        sqls = _executed_sql(conn)
        assert "ADD COLUMNS (cursor_boundary STRING)" in sqls[0]
        insert = next(
            call
            for call in conn.cursor.return_value.execute.call_args_list
            if str(call.args[0]).startswith("INSERT INTO")
        )
        assert "cursor_boundary" in insert.args[0]
        assert insert.args[1][-2:] == ["10", "excl"]

    def test_save_sync_updates_the_boundary_when_the_row_exists(self) -> None:
        conn = _mock_conn(fetchone=(1,))
        store = DatabricksWarehouseStateStore(_profile())
        state = SyncState("s", "t", 1, "success", last_cursor_value="10", cursor_boundary="excl")
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch.object(store, "_ensure_table"),
        ):
            store.save_sync(state)

        update = next(
            call
            for call in conn.cursor.return_value.execute.call_args_list
            if str(call.args[0]).startswith("UPDATE")
        )
        assert "cursor_boundary = ?" in update.args[0]
        assert update.args[1][-2:] == ["excl", "s"]

    def test_save_sync_tolerates_an_already_added_column_only(self) -> None:
        conn = _mock_conn(fetchone=None)
        cur = conn.cursor.return_value
        real = cur.execute

        def execute(sql: str, *args: object) -> None:
            if "ADD COLUMNS" in sql:
                raise RuntimeError("FIELD_ALREADY_EXISTS: column cursor_boundary")
            return real(sql, *args)

        cur.execute = execute
        store = DatabricksWarehouseStateStore(_profile())
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch.object(store, "_ensure_table"),
        ):
            store.save_sync(SyncState("s", "t", 1, "success", cursor_boundary="excl"))

        def refuse(sql: str, *args: object) -> None:
            if "ADD COLUMNS" in sql:
                raise RuntimeError("permission denied")

        cur.execute = refuse
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch.object(store, "_ensure_table"),
            pytest.raises(RuntimeError, match="permission denied"),
        ):
            store.save_sync(SyncState("s", "t", 1, "success", cursor_boundary="excl"))

    def test_strict_append_merges_without_deleting(self) -> None:
        conn = _mock_conn(fetchall=[("old",)])
        backend = DatabricksWarehouseDlqBackend(_profile())
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch.object(backend, "_ensure_table"),
        ):
            depth = backend._append_strict("s", [_letter("a"), _letter("a")], max_records=3)

        sqls = _executed_sql(conn)
        assert "SELECT id FROM" in sqls[0]
        assert sqls[1].startswith("MERGE INTO")
        assert not any("DELETE" in sql for sql in sqls)
        assert depth == 2

    def test_strict_append_over_capacity_fails_before_any_write(self) -> None:
        from drt.state.dlq import DlqCapacityExceeded

        conn = _mock_conn(fetchall=[("old",)])
        backend = DatabricksWarehouseDlqBackend(_profile())
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch.object(backend, "_ensure_table"),
            pytest.raises(DlqCapacityExceeded),
        ):
            backend._append_strict("s", [_letter("new")], max_records=1)

        assert len(_executed_sql(conn)) == 1
        conn.close.assert_called_once()

    def test_strict_append_replacing_an_existing_id_consumes_no_capacity(self) -> None:
        conn = _mock_conn(fetchall=[("same",)])
        backend = DatabricksWarehouseDlqBackend(_profile())
        with (
            patch("drt.state.warehouse_databricks._connect", return_value=conn),
            patch.object(backend, "_ensure_table"),
        ):
            depth = backend._append_strict("s", [_letter("same")], max_records=1)

        assert depth == 1
        assert _executed_sql(conn)[1].startswith("MERGE INTO")
