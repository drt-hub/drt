"""Unit tests for the Snowflake-backed warehouse state/history/DLQ stores (#1106).

Mock-based, like tests/unit/test_state_warehouse.py's Postgres counterpart:
proves dispatch, parameter shape, the MERGE-vs-ON-CONFLICT translation, and
the explicit-transaction wrapping DlqBackend.append/.replace()/.reconcile()
need (Snowflake autocommits per-statement by default, unlike psycopg2). Real
round-trip behavior is proven live in
tests/integration/dwh/test_snowflake_warehouse_state_smoke.py — a mock
cursor can't validate the SQL itself (#908's lesson).
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from drt.config.credentials import SnowflakeProfile
from drt.state.dlq import DeadLetter
from drt.state.history import HistoryEntry
from drt.state.manager import SyncState
from drt.state.warehouse_snowflake import (
    SnowflakeWarehouseDlqBackend,
    SnowflakeWarehouseHistoryStore,
    SnowflakeWarehouseStateStore,
)


def _profile(**overrides: object) -> SnowflakeProfile:
    defaults: dict = {
        "type": "snowflake",
        "account": "xy12345",
        "user": "u",
        "database": "ANALYTICS",
    }
    defaults.update(overrides)
    return SnowflakeProfile(**defaults)


def _mock_conn(*, fetchone=None, fetchall=None, rowcount: int = 0) -> MagicMock:
    conn = MagicMock()
    cur = MagicMock()
    cur.fetchone.return_value = fetchone
    cur.fetchall.return_value = fetchall or []
    cur.rowcount = rowcount
    conn.cursor.return_value = cur
    return conn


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


class TestEnsureTableExists:
    """The concurrent-first-use race guard shared by all three stores'
    _ensure_table() -- same shape as SnowflakeSource.ensure_managed_schema()
    (#1106), tested directly rather than through one store's _ensure_table
    wrapper since the logic is common to all three."""

    def test_swallows_the_concurrent_create_race(self) -> None:
        from drt.state.warehouse_snowflake import _ensure_table_exists

        conn = MagicMock()
        conn.cursor.return_value.execute.side_effect = Exception("concurrent create race")
        with (
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch(
                "drt.sources.snowflake.SnowflakeSource.managed_table_exists",
                side_effect=[False, True],
            ),
        ):
            _ensure_table_exists(conn, _profile(), "_drt_runs", "id TEXT")  # must not raise

    def test_reraises_when_still_absent_after_create_fails(self) -> None:
        from drt.state.warehouse_snowflake import _ensure_table_exists

        conn = MagicMock()
        conn.cursor.return_value.execute.side_effect = Exception("insufficient privileges")
        with (
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch(
                "drt.sources.snowflake.SnowflakeSource.managed_table_exists",
                side_effect=[False, False],
            ),
        ):
            try:
                _ensure_table_exists(conn, _profile(), "_drt_runs", "id TEXT")
                raise AssertionError("expected the exception to propagate")
            except Exception as e:
                assert "insufficient privileges" in str(e)


class TestSnowflakeWarehouseStateStore:
    def test_transient_marker_read_error_does_not_fall_back(self) -> None:
        class TransientError(Exception):
            errno = 390100
            sqlstate = "08001"

        conn = _mock_conn()
        conn.cursor.return_value.execute.side_effect = TransientError("connection lost")
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            pytest.raises(TransientError, match="connection lost"),
        ):
            SnowflakeWarehouseStateStore(_profile()).get_last_sync("s")
        assert conn.cursor.return_value.execute.call_count == 1

    def test_undefined_marker_error_is_the_only_legacy_fallback(self) -> None:
        from drt.state.warehouse_snowflake import _is_undefined_cursor_boundary

        class MissingColumn(Exception):
            errno = 904
            sqlstate = "42000"

        assert _is_undefined_cursor_boundary(
            MissingColumn("SQL compilation error: invalid identifier 'CURSOR_BOUNDARY'")
        )
        assert not _is_undefined_cursor_boundary(
            MissingColumn("SQL compilation error: invalid identifier 'SOME_OTHER_COLUMN'")
        )

    def test_get_last_sync_returns_none_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_snowflake._table_exists", return_value=False):
            assert SnowflakeWarehouseStateStore(_profile()).get_last_sync("s") is None

    def test_get_all_returns_empty_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_snowflake._table_exists", return_value=False):
            assert SnowflakeWarehouseStateStore(_profile()).get_all() == {}

    def test_get_all_reconstructs_every_sync(self) -> None:
        rows = [
            ("a", "t0", 1, "success", None, None),
            ("b", "t1", 2, "failed", "boom", "cur-2"),
        ]
        conn = _mock_conn(fetchall=rows)
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            result = SnowflakeWarehouseStateStore(_profile()).get_all()

        assert set(result) == {"a", "b"}
        assert result["b"].status == "failed"
        assert result["b"].error == "boom"

    def test_reset_returns_false_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_snowflake._table_exists", return_value=False):
            assert SnowflakeWarehouseStateStore(_profile()).reset("s") is False

    def test_reset_deletes_and_returns_true_when_a_row_existed(self) -> None:
        conn = _mock_conn(rowcount=1)
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            assert SnowflakeWarehouseStateStore(_profile()).reset("s") is True
        sql = str(conn.cursor.return_value.execute.call_args.args[0])
        assert sql.startswith("DELETE FROM")

    def test_now_returns_an_iso_timestamp(self) -> None:
        from datetime import datetime

        # Just needs to round-trip through fromisoformat -- no live clock
        # dependency to mock, this is a pure formatting contract.
        datetime.fromisoformat(SnowflakeWarehouseStateStore(_profile()).now())

    def test_get_last_sync_reconstructs_sync_state(self) -> None:
        conn = _mock_conn(fetchone=("2026-09-06T00:00:00+00:00", 5, "success", None, "cursor-1"))
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            state = SnowflakeWarehouseStateStore(_profile()).get_last_sync("my_sync")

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
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            assert SnowflakeWarehouseStateStore(_profile()).get_last_sync("never_run") is None

    def test_save_sync_ensures_schema_and_merges(self) -> None:
        conn = _mock_conn()
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema") as ensure_schema,
            patch(
                "drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=False
            ) as table_exists,
        ):
            SnowflakeWarehouseStateStore(_profile()).save_sync(
                SyncState(
                    sync_name="s",
                    last_run_at="t",
                    records_synced=1,
                    status="success",
                )
            )

        ensure_schema.assert_called_once()
        table_exists.assert_called_once()
        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        assert any("MERGE INTO" in sql and "WHEN MATCHED" in sql for sql in executed)
        # Single-statement write relies on the connection's default
        # per-statement autocommit -- no explicit commit() call.
        conn.commit.assert_not_called()

    def test_save_sync_skips_create_table_when_preprovisioned(self) -> None:
        """The escape hatch: a pre-provisioned table must never see the
        CREATE statement, even the IF NOT EXISTS form."""
        conn = _mock_conn()
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseStateStore(_profile()).save_sync(
                SyncState(sync_name="s", last_run_at="t", records_synced=1, status="success")
            )

        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        assert not any("CREATE TABLE" in sql for sql in executed)


class TestSnowflakeWarehouseHistoryStore:
    def test_read_returns_empty_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_snowflake._table_exists", return_value=False):
            assert SnowflakeWarehouseHistoryStore(_profile()).read() == []

    def test_read_with_no_sync_name_reads_across_every_sync(self) -> None:
        row = ("s", "t0", "t1", 1.5, "success", 3, 0, [], None, False, "run-1", "sync-run-1")
        conn = _mock_conn(fetchall=[row])
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            entries = SnowflakeWarehouseHistoryStore(_profile()).read(sync_name=None)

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
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            entries = SnowflakeWarehouseHistoryStore(_profile()).read("s", limit=2)

        assert [entry.run_id for entry in entries] == ["run-b", "run-a"]
        sql = str(conn.cursor.return_value.execute.call_args.args[0])
        assert (
            "ORDER BY started_at DESC, run_id DESC NULLS LAST, "
            "sync_run_id DESC NULLS LAST LIMIT" in sql
        )

    def test_prune_returns_zero_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_snowflake._table_exists", return_value=False):
            assert SnowflakeWarehouseHistoryStore(_profile()).prune("s", 30) == 0

    def test_prune_deletes_and_returns_the_removed_count(self) -> None:
        conn = _mock_conn(rowcount=3)
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            assert SnowflakeWarehouseHistoryStore(_profile()).prune("s", 30) == 3
        sql = str(conn.cursor.return_value.execute.call_args.args[0])
        assert sql.startswith("DELETE FROM")

    def test_append_is_best_effort_and_never_raises(self) -> None:
        with patch(
            "drt.state.warehouse_snowflake._connect", side_effect=RuntimeError("connection failed")
        ):
            # Must not raise -- see the HistoryStore Protocol's append() contract.
            SnowflakeWarehouseHistoryStore(_profile()).append(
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
        """Snowflake disallows a function call (PARSE_JSON) inside a VALUES
        literal list, so the errors column write must use INSERT ... SELECT,
        not INSERT ... VALUES."""
        conn = _mock_conn()
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseHistoryStore(_profile()).append(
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
        assert "PARSE_JSON(%s)" in sql
        assert "VALUES" not in sql
        # The mock probe reports no ``guards`` column and ALTER "succeeds", so the
        # optional column is written (the dedicated suite covers every branch).
        assert ", guards)" in sql
        assert len(conn.cursor.return_value.execute.call_args.args[1]) == 13

    def test_read_reconstructs_history_entry_from_a_json_string_variant(self) -> None:
        """Covers the branch where the connector hands VARIANT back as a
        JSON-encoded string rather than an already-parsed object."""
        row = ("s", "t0", "t1", 1.5, "success", 3, 0, "[]", None, False, "run-1", "sync-run-1")
        conn = _mock_conn(fetchall=[row])
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            entries = SnowflakeWarehouseHistoryStore(_profile()).read("s")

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
        """Covers the other branch: the connector hands VARIANT back
        already deserialized into a Python list."""
        row = ("s", "t0", "t1", 1.5, "success", 3, 0, [], None, False, "run-1", "sync-run-1")
        conn = _mock_conn(fetchall=[row])
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            entries = SnowflakeWarehouseHistoryStore(_profile()).read("s")

        assert entries[0].errors == []


class TestSnowflakeWarehouseDlqBackend:
    def test_read_returns_empty_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_snowflake._table_exists", return_value=False):
            assert SnowflakeWarehouseDlqBackend(_profile()).read("s") == []

    def test_depth_returns_zero_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_snowflake._table_exists", return_value=False):
            assert SnowflakeWarehouseDlqBackend(_profile()).depth("s") == 0

    def test_count_delivery_unknown_returns_count_and_generated_sql(self) -> None:
        profile = _profile()
        conn = _mock_conn(fetchone=(4,))
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            assert SnowflakeWarehouseDlqBackend(profile).count_delivery_unknown("customers") == 4

        sql, params = conn.cursor.return_value.execute.call_args.args
        assert str(sql) == (
            "SELECT COUNT(*) FROM ANALYTICS._drt._drt_dlq "
            "WHERE sync_name = %s AND ("
            "LOWER(error_message) LIKE '%delivery is unknown%' OR "
            "LOWER(error_message) LIKE '%delivery-unknown%' OR "
            "LOWER(error_message) LIKE '%delivery unknown%')"
        )
        assert params == ("customers",)
        conn.close.assert_called_once()

    def test_count_delivery_unknown_returns_zero_for_empty_or_missing_table(self) -> None:
        with patch("drt.state.warehouse_snowflake._table_exists", return_value=False):
            assert SnowflakeWarehouseDlqBackend(_profile()).count_delivery_unknown("s") == 0

        conn = _mock_conn(fetchone=None)
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            assert SnowflakeWarehouseDlqBackend(_profile()).count_delivery_unknown("s") == 0

    def test_count_delivery_unknown_closes_connection_on_query_error(self) -> None:
        conn = _mock_conn()
        conn.cursor.return_value.execute.side_effect = RuntimeError("query failed")
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            pytest.raises(RuntimeError, match="query failed"),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).count_delivery_unknown("s")
        conn.close.assert_called_once()

    def test_all_depths_returns_empty_before_any_table_exists(self) -> None:
        with patch("drt.state.warehouse_snowflake._table_exists", return_value=False):
            assert SnowflakeWarehouseDlqBackend(_profile()).all_depths() == {}

    def test_all_depths_skips_zero_depth_entries(self) -> None:
        conn = _mock_conn(fetchall=[("a", 3), ("b", 0)])
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            assert SnowflakeWarehouseDlqBackend(_profile()).all_depths() == {"a": 3}

    def test_append_with_empty_list_is_a_pure_depth_read(self) -> None:
        conn = _mock_conn(fetchone=(0,))
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            assert SnowflakeWarehouseDlqBackend(_profile()).append("s", []) == 0
        conn.autocommit.assert_not_called()

    def test_append_merges_within_an_explicit_transaction(self) -> None:
        """#1121: append() batches into one chunked MERGE via
        _upsert_dlq_entries -- PARSE_JSON is applied to the VALUES-derived
        column alias (v2), not directly to a %s placeholder, since
        PARSE_JSON can't appear inside a VALUES literal list on this
        connector."""
        conn = _mock_conn(fetchone=(1,))
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).append(
                "s",
                [
                    DeadLetter(
                        record={"a": 1},
                        error_message="boom",
                        http_status=500,
                        timestamp="t0",
                        attempts=1,
                        sync_run_id="run-1",
                        id="id-1",
                    )
                ],
            )

        conn.autocommit.assert_any_call(False)
        conn.commit.assert_called_once()
        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        assert any("MERGE INTO" in sql for sql in executed)
        assert any("PARSE_JSON(v2)" in sql and "VALUES" in sql for sql in executed)

    def test_append_merge_does_not_touch_sync_name_on_match(self) -> None:
        conn = _mock_conn(fetchone=(1,))
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).append("s", [_dead_letter()])

        merge_call = next(
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("MERGE INTO")
        )
        sql = str(merge_call.args[0])
        update_clause = sql[sql.index("WHEN MATCHED") : sql.index("WHEN NOT MATCHED")]
        assert "sync_name" not in update_clause

    def test_append_dedupes_entries_sharing_the_same_id(self) -> None:
        """Two VALUES rows with the same id would make Snowflake's MERGE
        raise (it does not support updating the same target row twice in
        one statement) -- dedup keeps the last, matching the old per-entry
        loop's last-wins outcome."""
        conn = _mock_conn(fetchone=(1,))
        entries = [
            _dead_letter(id="id-1", error_message="first"),
            _dead_letter(id="id-1", error_message="second"),
        ]
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).append("s", entries)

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
        """250 rows fit per MERGE at 8 columns under the 2000-param budget
        (_rows_per_chunk) -- 600 entries need three chunks."""
        conn = _mock_conn(fetchone=(600,))
        entries = [_dead_letter(id=f"id-{i}", record={"n": i}) for i in range(600)]
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).append("s", entries)

        merge_calls = [
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("MERGE INTO")
        ]
        assert len(merge_calls) == 3
        assert sum(len(c.args[1]) // 8 for c in merge_calls) == 600

    def test_replace_wraps_delete_and_inserts_in_one_transaction(self) -> None:
        """The #955 failure class this guards against: an unwrapped
        DELETE-then-INSERT under Snowflake's default per-statement
        autocommit would erase the queue permanently on a crash between the
        two. Confirms the explicit transaction actually wraps both."""
        conn = _mock_conn()
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).replace(
                "s",
                [
                    DeadLetter(
                        record={"a": 1},
                        error_message="boom",
                        http_status=500,
                        timestamp="t0",
                        attempts=1,
                        sync_run_id="run-1",
                        id="id-1",
                    )
                ],
            )

        conn.autocommit.assert_any_call(False)
        conn.commit.assert_called_once()
        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        assert any(sql.startswith("DELETE FROM") for sql in executed)
        # #1121: replace() inserts via its own chunked, plain multi-row
        # INSERT (_insert_dlq_entries) -- NOT append()'s id-matching MERGE.
        # Sharing that MERGE here was tried and reverted after Codex review
        # on #1133 found it could silently corrupt a different sync's row
        # on an id collision (Snowflake enforces no id uniqueness).
        assert any("INSERT INTO" in sql and "PARSE_JSON(v2)" in sql for sql in executed)
        assert not any("MERGE INTO" in sql for sql in executed)

    def test_replace_does_not_touch_another_syncs_row_sharing_an_id(self) -> None:
        """Regression for the Codex-review finding on #1133: replace() must
        never match an existing row by id alone, since Snowflake enforces no
        id uniqueness and a legacy content-hash id can coincide across
        sync_names. A plain INSERT (not a MERGE) structurally cannot update
        a pre-existing row, no matter whose sync_name it belongs to."""
        conn = _mock_conn()
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).replace(
                "sync-b", [_dead_letter(id="shared-id")]
            )

        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        insert_calls = [sql for sql in executed if sql.startswith("INSERT INTO")]
        assert insert_calls
        assert not any("WHEN MATCHED" in sql or "ON t.id" in sql for sql in executed)

    def test_replace_rolls_back_and_reraises_on_failure(self) -> None:
        conn = _mock_conn()
        conn.cursor.return_value.execute.side_effect = [None, RuntimeError("boom")]
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            try:
                SnowflakeWarehouseDlqBackend(_profile()).replace(
                    "s",
                    [
                        DeadLetter(
                            record={"a": 1},
                            error_message="boom",
                            http_status=500,
                            timestamp="t0",
                            attempts=1,
                            sync_run_id="run-1",
                            id="id-1",
                        )
                    ],
                )
                raise AssertionError("expected RuntimeError to propagate")
            except RuntimeError:
                pass

        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()

    def test_reconcile_removes_with_explicit_placeholders(self) -> None:
        """Snowflake's connector doesn't auto-expand a Python sequence into
        a SQL list the way psycopg2's ANY(%s) does -- must be %s-per-value."""
        conn = _mock_conn(fetchall=[])
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).reconcile("s", remove_ids=["id-1", "id-2"])

        delete_call = next(
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("DELETE FROM")
        )
        sql, params = delete_call.args
        assert "IN (%s, %s)" in sql
        assert params == ("s", "id-1", "id-2")

    def test_reconcile_updates_via_values_merge(self) -> None:
        """#1121: reconcile()'s updates moved from a per-entry UPDATE onto a
        chunked, update-only MERGE (_update_dlq_entries) -- no WHEN NOT
        MATCHED branch, since these touch existing rows only."""
        conn = _mock_conn(fetchall=[])
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).reconcile(
                "s",
                updates={
                    "id-1": DeadLetter(
                        record={"a": 2},
                        error_message="still failing",
                        http_status=500,
                        timestamp="t1",
                        attempts=3,
                        sync_run_id="run-2",
                        id="id-1",
                    )
                },
            )

        merge_call = next(
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("MERGE INTO")
        )
        sql, params = merge_call.args
        assert "PARSE_JSON(v1)" in sql
        assert "WHEN NOT MATCHED" not in sql
        assert params[0] == "id-1"
        assert params[1] == '{"a": 2}'
        assert params[-1] == "s"  # sync_name, bound last

    def test_reconcile_chunks_many_updates_across_multiple_merge_statements(self) -> None:
        """285 rows fit per MERGE at 7 columns under the 2000-param budget
        -- 600 updates need three chunks."""
        conn = _mock_conn(fetchall=[])
        updates = {f"id-{i}": _dead_letter(id=f"id-{i}", record={"n": i}) for i in range(600)}
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).reconcile("s", updates=updates)

        merge_calls = [
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("MERGE INTO")
        ]
        assert len(merge_calls) == 3
        # Each chunk's params are 7 columns per row plus one trailing
        # sync_name -- subtract that shared param before dividing by 7.
        assert sum((len(c.args[1]) - 1) // 7 for c in merge_calls) == 600

    def test_reconcile_chunks_large_remove_id_lists(self) -> None:
        """#1121: remove_ids' DELETE is now chunked too -- an unbounded
        single statement's parameter count previously grew 1:1 with
        remove_ids, unlike Postgres's single ANY(%s) array param or
        Databricks' already-chunked equivalent."""
        conn = _mock_conn(fetchall=[])
        ids = [f"id-{i}" for i in range(2500)]
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).reconcile("s", remove_ids=ids)

        delete_calls = [
            c
            for c in conn.cursor.return_value.execute.call_args_list
            if str(c.args[0]).startswith("DELETE FROM")
        ]
        assert len(delete_calls) == 2
        assert sum(len(c.args[1]) - 1 for c in delete_calls) == 2500

    def test_clear_replaces_with_an_empty_list(self) -> None:
        conn = _mock_conn()
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseDlqBackend(_profile()).clear("s")

        executed = [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]
        assert any(sql.startswith("DELETE FROM") for sql in executed)
        assert not any("INSERT INTO" in sql for sql in executed)

    def test_read_reconstructs_dead_letter_from_a_json_string_variant(self) -> None:
        row = ("id-1", '{"a": 1}', "boom", 500, "t0", 2, "run-1")
        conn = _mock_conn(fetchall=[row])
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            entries = SnowflakeWarehouseDlqBackend(_profile()).read("s")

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
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            entries = SnowflakeWarehouseDlqBackend(_profile()).read("s")

        assert entries[0].record == {"a": 1}


class TestSnowflakeHistoryOptionalColumns:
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
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.sources.snowflake.SnowflakeSource.ensure_managed_schema"),
            patch("drt.sources.snowflake.SnowflakeSource.managed_table_exists", return_value=True),
        ):
            SnowflakeWarehouseHistoryStore(_profile()).append(entry)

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
        assert len(alters) == 1 and "ADD COLUMN IF NOT EXISTS guards TEXT" in alters[0]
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
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
        ):
            entries = SnowflakeWarehouseHistoryStore(_profile()).read("s")
        assert entries[0].guards == guards
        selects = [s for s, _ in conn.cursor.return_value.statements if "ORDER BY" in s]
        assert selects and "sync_run_id, guards" in selects[0]

        legacy = self._conn(self._BASE, rows=[row])
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=legacy),
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
        ):
            assert SnowflakeWarehouseHistoryStore(_profile()).read()[0].guards is None
        statements = [s for s, _ in legacy.cursor.return_value.statements]
        assert not any("ALTER TABLE" in s for s in statements)
        assert not any("guards" in s for s in statements if "ORDER BY" in s)

    def test_resolution_is_cached_per_store_instance(self) -> None:
        conn = self._conn([*self._BASE, "guards", "plan_id", "approved_by", "exact", "ddl"])
        src = "drt.sources.snowflake.SnowflakeSource"
        store = SnowflakeWarehouseHistoryStore(_profile())
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch(f"{src}.ensure_managed_schema"),
            patch(f"{src}.managed_table_exists", return_value=True),
        ):
            store.append(self._entry())
            store.append(self._entry())

        probes = [s for s, _ in conn.cursor.return_value.statements if "information_schema" in s]
        assert len(probes) == 1


class _MissingBoundaryError(Exception):
    """Snowflake ProgrammingError 000904 for the additive cursor_boundary column."""

    errno = 904
    sqlstate = "42000"

    def __init__(self) -> None:
        super().__init__("SQL compilation error: invalid identifier 'CURSOR_BOUNDARY'")


def _executed_sql(conn: MagicMock) -> list[str]:
    return [str(call.args[0]) for call in conn.cursor.return_value.execute.call_args_list]


class TestSnowflakeBackfillMarkerAndStrictDlq:
    """Exclusive-boundary marker and strict non-evicting DLQ append (ADR 0021)."""

    def test_is_undefined_cursor_boundary_is_specific(self) -> None:
        from drt.state.warehouse_snowflake import _is_undefined_cursor_boundary

        assert _is_undefined_cursor_boundary(_MissingBoundaryError())
        assert not _is_undefined_cursor_boundary(ValueError("invalid identifier cursor_boundary"))

        class _OtherColumn(_MissingBoundaryError):
            def __init__(self) -> None:
                Exception.__init__(self, "invalid identifier 'OTHER'")

        assert not _is_undefined_cursor_boundary(_OtherColumn())

    def test_get_last_sync_falls_back_to_the_legacy_select(self) -> None:
        conn = _mock_conn(fetchone=("2026-11-24T00:00:00+00:00", 3, "success", None, "7"))
        conn.cursor.return_value.execute.side_effect = [_MissingBoundaryError(), None]
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            state = SnowflakeWarehouseStateStore(_profile()).get_last_sync("s")

        first, second = _executed_sql(conn)
        assert "cursor_boundary" in first and "cursor_boundary" not in second
        assert state is not None and state.last_cursor_value == "7"
        assert state.cursor_boundary is None

    def test_get_last_sync_reraises_unrelated_errors(self) -> None:
        conn = _mock_conn()
        conn.cursor.return_value.execute.side_effect = RuntimeError("boom")
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            pytest.raises(RuntimeError, match="boom"),
        ):
            SnowflakeWarehouseStateStore(_profile()).get_last_sync("s")

    def test_get_all_falls_back_to_the_legacy_select(self) -> None:
        conn = _mock_conn(fetchall=[("s", "2026-11-24T00:00:00+00:00", 3, "success", None, "7")])
        conn.cursor.return_value.execute.side_effect = [_MissingBoundaryError(), None]
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
        ):
            states = SnowflakeWarehouseStateStore(_profile()).get_all()

        assert "cursor_boundary" not in _executed_sql(conn)[1]
        assert states["s"].last_cursor_value == "7"

    def test_get_all_reraises_unrelated_errors(self) -> None:
        conn = _mock_conn()
        conn.cursor.return_value.execute.side_effect = RuntimeError("boom")
        with (
            patch("drt.state.warehouse_snowflake._table_exists", return_value=True),
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            pytest.raises(RuntimeError, match="boom"),
        ):
            SnowflakeWarehouseStateStore(_profile()).get_all()

    def test_save_sync_adds_the_column_then_merges_the_boundary(self) -> None:
        conn = _mock_conn()
        store = SnowflakeWarehouseStateStore(_profile())
        state = SyncState("s", "t", 1, "success", last_cursor_value="10", cursor_boundary="excl")
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch.object(store, "_ensure_table"),
        ):
            store.save_sync(state)

        sqls = _executed_sql(conn)
        assert "ADD COLUMN IF NOT EXISTS cursor_boundary" in sqls[0]
        assert "cursor_boundary = s.cursor_boundary" in sqls[1]
        assert conn.cursor.return_value.execute.call_args_list[1].args[1][-2:] == ("10", "excl")

    def test_save_sync_without_a_boundary_never_alters_the_table(self) -> None:
        conn = _mock_conn()
        store = SnowflakeWarehouseStateStore(_profile())
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch.object(store, "_ensure_table"),
        ):
            store.save_sync(SyncState("s", "t", 1, "success"))

        assert not any("cursor_boundary" in sql for sql in _executed_sql(conn))

    def test_strict_append_merges_inside_one_transaction_without_deleting(self) -> None:
        conn = _mock_conn(fetchall=[("old",)])
        backend = SnowflakeWarehouseDlqBackend(_profile())
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch.object(backend, "_ensure_table"),
        ):
            depth = backend._append_strict(
                "s", [_dead_letter(id="a"), _dead_letter(id="a")], max_records=3
            )

        sqls = _executed_sql(conn)
        assert "SELECT id FROM" in sqls[0]
        assert sqls[1].startswith("MERGE INTO")
        assert not any("DELETE" in sql for sql in sqls)
        conn.autocommit.assert_called_once_with(False)
        conn.commit.assert_called_once()
        assert depth == 2

    def test_strict_append_over_capacity_rolls_back_and_writes_nothing(self) -> None:
        from drt.state.dlq import DlqCapacityExceeded

        conn = _mock_conn(fetchall=[("old",)])
        backend = SnowflakeWarehouseDlqBackend(_profile())
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch.object(backend, "_ensure_table"),
            pytest.raises(DlqCapacityExceeded),
        ):
            backend._append_strict("s", [_dead_letter(id="new")], max_records=1)

        assert len(_executed_sql(conn)) == 1
        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()

    def test_strict_append_replacing_an_existing_id_consumes_no_capacity(self) -> None:
        conn = _mock_conn(fetchall=[("same",)])
        backend = SnowflakeWarehouseDlqBackend(_profile())
        with (
            patch("drt.state.warehouse_snowflake._connect", return_value=conn),
            patch.object(backend, "_ensure_table"),
        ):
            depth = backend._append_strict("s", [_dead_letter(id="same")], max_records=1)

        assert depth == 1
        assert _executed_sql(conn)[1].startswith("MERGE INTO")
