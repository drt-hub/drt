"""Unit tests for PostgreSQL destination.

Uses a fake psycopg2 connection — no real database required.
"""

from __future__ import annotations

import pytest

pytest.importorskip("psycopg2.sql")

from typing import Any
from unittest.mock import MagicMock, patch

from drt.config.models import PostgresDestinationConfig, SyncOptions
from drt.destinations.postgres import (
    PostgresDestination,
    _qualified_ident,
    _split_qualified,
    _with_relation_suffix,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _options(**kwargs: Any) -> SyncOptions:
    return SyncOptions(**kwargs)


def _config(**overrides: Any) -> PostgresDestinationConfig:
    defaults: dict[str, Any] = {
        "type": "postgres",
        "host": "localhost",
        "dbname": "testdb",
        "user": "testuser",
        "password": "testpass",
        "table": "public.scores",
        "upsert_key": ["id"],
        # These tests assert exact driver call ordering; Layer-3 introspection
        # (#317) would add an INFORMATION_SCHEMA round-trip. It has its own
        # tests — keep it off here. Pass introspect_schema=True to opt in.
        "introspect_schema": False,
    }
    defaults.update(overrides)
    return PostgresDestinationConfig(**defaults)


def _fake_connection() -> MagicMock:
    conn = MagicMock()
    cur = conn.cursor.return_value = MagicMock()
    cur.fetchone.return_value = None
    cur.fetchall.return_value = []

    def fetchone() -> tuple[Any, ...] | None:
        query = _query_text(cur.execute.call_args.args[0]) if cur.execute.call_args else ""
        if "relrowsecurity" in query:
            return cur.fetchone.return_value or (False, False, False)
        if "c.relkind" in query:
            return ("r", False, "p", "d", False, False, False, False, False, False)
        if "rolsuper" in query:
            return ("testuser", "testuser", True, True, True)
        if "SELECT c.oid" in query:
            return (123,)
        return cur.fetchone.return_value

    cur.fetchone.side_effect = fetchone
    return conn


def _configure_swap_metadata(conn: MagicMock) -> None:
    """Give swap-finalization mocks the catalog rows a real PostgreSQL has."""
    cur = conn.cursor()

    def fetchall() -> list[tuple[Any, ...]]:
        query = _query_text(cur.execute.call_args.args[0])
        if "a.attname" in query:
            return []
        if "pg_depend" in query:
            return []
        return [(10, "testuser", 10, "testuser", "SELECT", True)]

    cur.fetchall.side_effect = fetchall


def _query_text(query: Any) -> str:
    return str(query)


def _split_identifier_text(schema: str, relation: str) -> str:
    return f"Identifier('{schema}', '{relation}')"


# ---------------------------------------------------------------------------
# Config validation
# ---------------------------------------------------------------------------


class TestPostgresDestinationConfig:
    def test_valid_config(self) -> None:
        config = _config()
        assert config.table == "public.scores"
        assert config.upsert_key == ["id"]

    def test_host_env_instead_of_host(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("PG_HOST", "db.example.com")
        config = _config(host=None, host_env="PG_HOST")
        assert config.host_env == "PG_HOST"

    def test_missing_host_and_host_env_raises(self) -> None:
        with pytest.raises(ValueError, match="host"):
            _config(host=None, host_env=None)

    def test_missing_dbname_and_dbname_env_raises(self) -> None:
        with pytest.raises(ValueError, match="dbname"):
            _config(dbname=None, dbname_env=None)


# ---------------------------------------------------------------------------
# SQL generation
# ---------------------------------------------------------------------------


class TestUpsertSql:
    def test_basic_upsert(self) -> None:
        sql = PostgresDestination._build_upsert_sql(
            table="public.scores",
            columns=["id", "score", "updated_at"],
            upsert_key=["id"],
            update_cols=["score", "updated_at"],
        )
        assert "INSERT INTO" in str(sql)
        assert _split_identifier_text("public", "scores") in str(sql)
        assert "ON CONFLICT" in str(sql)
        assert "DO UPDATE SET" in str(sql)
        assert "score" in str(sql)

    def test_composite_upsert_key(self) -> None:
        sql = PostgresDestination._build_upsert_sql(
            table="results",
            columns=["user_id", "metric_id", "value"],
            upsert_key=["user_id", "metric_id"],
            update_cols=["value"],
        )
        assert "user_id" in str(sql)
        assert "metric_id" in str(sql)
        assert "DO UPDATE SET" in str(sql)
        assert "value" in str(sql)

    def test_all_columns_are_key_does_nothing(self) -> None:
        sql = PostgresDestination._build_upsert_sql(
            table="lookup",
            columns=["id"],
            upsert_key=["id"],
            update_cols=[],
        )
        assert "DO NOTHING" in str(sql)


# ---------------------------------------------------------------------------
# Load behavior
# ---------------------------------------------------------------------------


class TestPostgresDestinationLoad:
    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_success_upsert(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        records = [
            {"id": 1, "score": 0.95, "updated_at": "2026-03-31"},
            {"id": 2, "score": 0.80, "updated_at": "2026-03-31"},
        ]
        result = PostgresDestination().load(records, _config(), _options())

        assert result.success == 2
        assert result.failed == 0
        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139).
        assert conn.cursor().execute.call_count == 2
        conn.commit.assert_called_once()

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_on_error_fail_never_issues_savepoints(self, mock_connect: MagicMock) -> None:
        """#1139: the per-row SAVEPOINT/RELEASE machinery (#1136) exists
        purely to recover from a per-row failure under on_error: skip --
        on_error: fail always rolls back the whole call on any failure
        regardless, so gate it to skip only rather than adding two
        no-benefit statements to every successful row on the default
        (fail) error-free path."""
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9},
            {"id": 3, "score": 1.5},
        ]
        result = PostgresDestination().load(records, _config(), _options(on_error="fail"))

        assert result.success == 3
        assert not any("SAVEPOINT" in _query_text(c.args[0]) for c in cur.execute.call_args_list)

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_upsert_uses_schema_qualified_identifier(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        config = _config(table="marketing.email_events")
        result = PostgresDestination().load(
            [{"id": 1, "score": 0.95}],
            config,
            _options(),
        )

        assert result.success == 1
        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139), so this is the only execute call.
        query = _query_text(cur.execute.call_args.args[0])
        assert "INSERT INTO" in query
        assert _split_identifier_text("marketing", "email_events") in query

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_query_tags_prepend_a_comment_when_present(self, mock_connect: MagicMock) -> None:
        """#768 — sync_options._query_tags flows through load() and lands on
        the actual executed query, via the sql_base.py cursor wrapper."""
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        options = _options()
        options._query_tags = {"sync": "s", "run_id": "r"}
        PostgresDestination().load([{"id": 1, "score": 0.95}], _config(), options)

        # The upsert path composes a psycopg2.sql.Composed object rather than
        # a plain string, so str() gives its repr — the comment fragment is
        # still the leading component (asserted precisely for the plain-str
        # and Composable cases in test_sql_base_tagging.py).
        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139), so this is the only execute call.
        query = _query_text(cur.execute.call_args.args[0])
        assert query.startswith("Composed([SQL('/* drt sync=s run_id=r */\\n')")

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_no_query_tags_is_byte_identical_to_before(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        PostgresDestination().load([{"id": 1, "score": 0.95}], _config(), _options())

        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139), so this is the only execute call.
        query = _query_text(cur.execute.call_args.args[0])
        assert not query.startswith("/* drt")

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_heterogeneous_batch_does_not_drop_a_field_appearing_in_a_later_record(
        self, mock_connect: MagicMock
    ) -> None:
        """#1091: a field absent from the first record but present in a
        later one used to be silently dropped for the *whole* batch
        (columns derived from records[0] alone). Now the batch splits into
        one write per distinct key signature, so the field reaches the
        destination for the records that actually have it."""
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9, "note": "flagged"},
        ]
        result = PostgresDestination().load(records, _config(), _options())

        assert result.success == 2
        assert result.failed == 0
        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139), so this is a plain 2 execute calls (one INSERT
        # per record/run). Filtering to calls with a params arg is still
        # robust if that ever changes.
        assert cur.execute.call_count == 2
        insert_calls = [c for c in cur.execute.call_args_list if len(c.args) > 1]
        queries = [_query_text(c.args[0]) for c in insert_calls]
        params = [c.args[1] for c in insert_calls]
        # First group: just id/score.
        assert "'note'" not in queries[0]
        assert "flagged" not in params[0]
        # Second group: id/score/note, with the note value actually bound.
        assert "'note'" in queries[1]
        assert "flagged" in params[1]

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_heterogeneous_batch_does_not_null_fill_a_field_the_row_never_sent(
        self, mock_connect: MagicMock
    ) -> None:
        """The rejected naive fix ("widen columns to the batch union") would
        make the first group's statement also mention `note`, binding NULL
        for the record that never sent it -- clobbering any pre-existing
        destination value. Confirm that never happens."""
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9, "note": "flagged"},
        ]
        PostgresDestination().load(records, _config(), _options())

        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139); index 0 is the first group's own INSERT.
        first_group_params = cur.execute.call_args_list[0].args[1]
        assert None not in first_group_params

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_empty_records(self, mock_connect: MagicMock) -> None:
        result = PostgresDestination().load([], _config(), _options())
        assert result.success == 0
        assert result.failed == 0
        mock_connect.assert_not_called()

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_row_error_on_error_skip(self, mock_connect: MagicMock) -> None:
        """#1136: the failing row's own INSERT raises, recovered via
        ``ROLLBACK TO SAVEPOINT`` (not a full ``conn.rollback()`` / fresh
        cursor -- the whole point of the fix is that no reconnect is
        needed and no earlier work is discarded)."""
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: Any, *args: Any) -> None:
            if args and args[0] == [1, 0.5]:
                raise Exception("duplicate key")

        cur.execute.side_effect = execute_side_effect
        mock_connect.return_value = conn

        records = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9},
        ]
        result = PostgresDestination().load(records, _config(), _options(on_error="skip"))

        assert result.failed == 1
        assert result.success == 1
        assert len(result.row_errors) == 1
        assert "duplicate key" in result.row_errors[0].error_message

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_row_error_on_error_skip_savepoint_recovery_fails(
        self, mock_connect: MagicMock
    ) -> None:
        """#1139 round 2: when even ``ROLLBACK TO SAVEPOINT`` itself fails
        (e.g. a MySQL-deadlock-style scenario where the whole transaction
        was already rolled back out from under it), the earlier successful
        row must not be left counted in ``result.success``, and every
        record in the batch -- including the one never attempted -- needs
        its own ``row_error`` so mirror-mode's "observed keys" accounting
        (``_accumulate_mirror_state``) doesn't treat any of them as
        actually persisted.
        """
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: Any, *args: Any) -> None:
            text = _query_text(sql)
            if args and args[0] == [2, 0.9]:
                raise Exception("duplicate key")
            if text.startswith("ROLLBACK TO SAVEPOINT"):
                raise Exception("current transaction is aborted")

        cur.execute.side_effect = execute_side_effect
        mock_connect.return_value = conn

        records = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9},
            {"id": 3, "score": 1.5},
        ]
        result = PostgresDestination().load(records, _config(), _options(on_error="skip"))

        assert result.success == 0
        assert result.failed == 3
        assert {e.batch_index for e in result.row_errors} == {0, 1, 2}
        assert "duplicate key" in next(
            e.error_message for e in result.row_errors if e.batch_index == 1
        )
        conn.rollback.assert_called_once()

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_row_success_not_double_counted_when_release_savepoint_fails(
        self, mock_connect: MagicMock
    ) -> None:
        """#1139 round 6 (Codex): the INSERT itself can succeed, but RELEASE
        SAVEPOINT immediately after it can still raise. The old code
        incremented result.success BEFORE that RELEASE call, so such a row
        was counted successful even though the except block's
        ROLLBACK TO SAVEPOINT recovery then actually undoes the INSERT --
        leaving the row recorded as both successful and failed. success
        must only be counted once RELEASE SAVEPOINT itself has succeeded.
        """
        conn = _fake_connection()
        cur = conn.cursor()
        release_call_count = {"n": 0}

        def execute_side_effect(sql: Any, *args: Any) -> None:
            text = _query_text(sql)
            if text.startswith("RELEASE SAVEPOINT"):
                release_call_count["n"] += 1
                if release_call_count["n"] == 2:
                    # Row 1 (index 1)'s own post-INSERT RELEASE fails.
                    raise Exception("connection reset")

        cur.execute.side_effect = execute_side_effect
        mock_connect.return_value = conn

        records = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9},
            {"id": 3, "score": 1.5},
        ]
        result = PostgresDestination().load(records, _config(), _options(on_error="skip"))

        # Row 1's failed RELEASE triggers _recover_row_savepoint, whose own
        # ROLLBACK TO SAVEPOINT + RELEASE SAVEPOINT succeed (recovery, not
        # the deadlock-fallback) -- row 1 must land ONLY in failed/row_errors,
        # never counted in success too.
        assert result.success == 2
        assert result.failed == 1
        assert {e.batch_index for e in result.row_errors} == {1}

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_row_error_on_error_fail(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        conn.cursor().execute.side_effect = Exception("constraint violation")
        mock_connect.return_value = conn

        records = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9},
        ]
        result = PostgresDestination().load(records, _config(), _options(on_error="fail"))

        # #1139: on_error: fail rolls back the whole call's transaction, so
        # every record in the batch is unrecoverable -- not just the one
        # whose statement actually raised -- and _mark_batch_aborted marks
        # them all failed (this also keeps mirror-mode's "observed keys"
        # accounting honest; see sql_base.py).
        assert result.failed == len(records)
        assert result.success == 0
        # Should stop after first failure
        conn.rollback.assert_called_once()

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_connection_closed_on_success(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        PostgresDestination().load([{"id": 1, "score": 0.5}], _config(), _options())
        conn.close.assert_called_once()

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_connection_closed_on_error(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        conn.cursor().execute.side_effect = Exception("fail")
        mock_connect.return_value = conn

        PostgresDestination().load([{"id": 1, "score": 0.5}], _config(), _options(on_error="fail"))
        conn.close.assert_called_once()


# ---------------------------------------------------------------------------
# Replace mode
# ---------------------------------------------------------------------------


class TestInsertSql:
    def test_basic_insert(self) -> None:
        sql = PostgresDestination._build_insert_sql(
            table="public.scores",
            columns=["id", "score", "updated_at"],
        )
        rendered = str(sql)
        assert "INSERT INTO" in rendered
        assert _split_identifier_text("public", "scores") in rendered
        assert "id" in rendered
        assert "score" in rendered
        assert "updated_at" in rendered

    def test_empty_columns_uses_default_values(self) -> None:
        """#1091, round 7 of Codex review on #1135: a replace-mode batch can
        legitimately contain a genuinely empty record (replace mode skips
        upsert_key validation entirely), which becomes a signature run with
        no columns at all. ``INSERT INTO t () VALUES ()`` is invalid
        PostgreSQL syntax — the empty case needs ``DEFAULT VALUES``."""
        sql = PostgresDestination._build_insert_sql(table="public.scores", columns=[])
        rendered = str(sql)
        assert "DEFAULT VALUES" in rendered
        assert "()" not in rendered


class TestQualifiedIdentifiers:
    def test_split_qualified_table_name(self) -> None:
        assert _split_qualified("marketing.email_events") == (
            "marketing",
            "email_events",
        )
        assert _split_qualified("email_events") == (None, "email_events")

    def test_qualified_identifier_quotes_schema_and_relation_separately(self) -> None:
        rendered = str(_qualified_ident("marketing.email_events"))
        assert _split_identifier_text("marketing", "email_events") in rendered

    def test_shadow_table_suffix_stays_on_relation(self) -> None:
        assert (
            _with_relation_suffix("marketing.email_events", "__drt_swap")
            == "marketing.email_events__drt_swap"
        )
        assert _with_relation_suffix("email_events", "__drt_swap") == "email_events__drt_swap"

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_get_row_count_uses_schema_qualified_identifier(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchone.return_value = (7,)
        mock_connect.return_value = conn

        count = PostgresDestination().get_row_count(_config(table="marketing.email_events"))

        assert count == 7
        query = _query_text(cur.execute.call_args.args[0])
        assert _split_identifier_text("marketing", "email_events") in query
        assert "marketing.email_events" not in query


class TestPostgresReplaceMode:
    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_replace_truncates_then_inserts(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [
            {"id": 1, "score": 0.95},
            {"id": 2, "score": 0.80},
        ]
        dest = PostgresDestination()
        result = dest.load(records, _config(), _options(mode="replace"))

        assert result.success == 2
        assert result.failed == 0
        # TRUNCATE + 2 INSERTs = 3 execute calls (on_error defaults to
        # "fail" -- no per-row SAVEPOINT overhead there, #1139).
        assert cur.execute.call_count == 3
        first_call_sql = str(cur.execute.call_args_list[0][0][0])
        assert "TRUNCATE" in first_call_sql
        conn.commit.assert_called_once()

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_replace_truncates_only_once_across_batches(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        dest = PostgresDestination()
        # First batch
        dest.load([{"id": 1, "score": 0.5}], _config(), _options(mode="replace"))
        # Second batch — should NOT truncate again
        dest.load([{"id": 2, "score": 0.9}], _config(), _options(mode="replace"))
        cur = conn.cursor()  # capture cursor once at top of test, then use it
        all_sqls = [str(call[0][0]) for call in cur.execute.call_args_list]
        truncate_count = sum(1 for s in all_sqls if "TRUNCATE" in s)
        assert truncate_count == 1

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_replace_skip_savepoint_recovery_failure_reissues_truncate_next_batch(
        self, mock_connect: MagicMock
    ) -> None:
        """#1139 round 4: Postgres's TRUNCATE is itself transactional, so
        when the first batch's savepoint-recovery fallback does a full
        conn.rollback(), it undoes that batch's own TRUNCATE too -- the
        table was never actually emptied. self._replace_truncated must be
        reset so the next batch reissues it, or the "replace" silently
        degrades into inserting on top of the untouched old data.
        """
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn
        dest = PostgresDestination()
        opts = _options(mode="replace", on_error="skip")

        def execute_side_effect(sql: Any, *args: Any) -> None:
            text = _query_text(sql)
            if args and args[0] == [1, 0.5]:
                raise Exception("deadlock detected")
            if text.startswith("ROLLBACK TO SAVEPOINT"):
                raise Exception("current transaction is aborted")

        cur.execute.side_effect = execute_side_effect
        batch1 = dest.load([{"id": 1, "score": 0.5}], _config(), opts)
        assert batch1.success == 0
        assert batch1.failed == 1
        # The rollback undid this call's own TRUNCATE too.
        assert dest._replace_truncated is False

        cur.execute.side_effect = None
        dest.load([{"id": 2, "score": 0.9}], _config(), opts)
        all_sqls = [_query_text(c[0][0]) for c in cur.execute.call_args_list]
        # Once for batch 1 (later undone by the rollback) and once more for
        # batch 2, which must reissue it since the table was never actually
        # emptied -- not left at 1 (which would mean batch 2 wrongly
        # skipped it, believing batch 1's TRUNCATE had stuck).
        truncate_count = sum(1 for s in all_sqls if "TRUNCATE" in s)
        assert truncate_count == 2

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_replace_uses_plain_insert(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        dest = PostgresDestination()
        dest.load([{"id": 1, "score": 0.5}], _config(), _options(mode="replace"))

        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139): calls are 0=TRUNCATE, 1=the actual INSERT.
        insert_sql = str(cur.execute.call_args_list[1][0][0])
        assert "INSERT INTO" in insert_sql

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_replace_uses_schema_qualified_identifier(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        config = _config(table="marketing.email_events")
        PostgresDestination().load(
            [{"id": 1, "score": 0.95}],
            config,
            _options(mode="replace"),
        )

        sqls = [_query_text(c[0][0]) for c in cur.execute.call_args_list]
        assert any(
            "TRUNCATE TABLE" in s and _split_identifier_text("marketing", "email_events") in s
            for s in sqls
        )
        assert any(
            "INSERT INTO" in s and _split_identifier_text("marketing", "email_events") in s
            for s in sqls
        )

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_replace_on_error_fail_rolls_back_and_returns(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        def execute_side_effect(sql: Any, *args: Any) -> None:
            if "INSERT INTO" in _query_text(sql):
                raise Exception("bad row")

        cur.execute.side_effect = execute_side_effect

        result = PostgresDestination().load(
            [{"id": 1, "score": 0.95}],
            _config(table="marketing.email_events"),
            _options(mode="replace", on_error="fail"),
        )

        assert result.failed == 1
        assert "bad row" in result.row_errors[0].error_message
        conn.rollback.assert_called_once()

    def test_list_passes_through(self) -> None:
        """Non-dict types (including list) must pass through unchanged."""
        from drt.destinations.postgres import _serialize_value

        assert _serialize_value([1, 2, 3]) == [1, 2, 3]
        assert _serialize_value(True) is True
        assert _serialize_value(0) == 0

    def test_pg_dict_encoder_falls_back_to_json_dumps_without_psycopg2(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """When ``psycopg2.extras.Json`` is unavailable, the encoder uses
        ``json.dumps`` so the destination still produces JSON-serializable
        output. Covers the optional-dep fallback path that CI (with
        psycopg2 installed) cannot otherwise exercise.
        """
        import json as _json

        from drt.destinations import postgres as pg

        monkeypatch.setattr(pg, "_Psycopg2Json", None)

        out = pg._pg_dict_encoder({"k": "v", "n": 1})
        assert out == _json.dumps({"k": "v", "n": 1}, ensure_ascii=False)

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_non_dict_record_no_json_wrap(self, mock_connect: MagicMock) -> None:
        """Integration: records without dict columns don't call Json at all."""
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [{"id": 1, "name": "alice", "score": 99}]
        PostgresDestination().load(records, _config(), _options())

        # All values should be plain Python types, no Json wrapping.
        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139), so this is the only execute call.
        call_args = cur.execute.call_args[0][1]
        for val in call_args:
            assert not hasattr(val, "adapted"), f"Expected plain value, got Json: {val}"


class TestPostgresJsonColumns:
    """Verify Postgres _serialize_value for json_columns config."""

    def test_serialize_value_dict_in_json_columns(self) -> None:
        """dict value for a json_columns column → Json() wrapper (or JSON string fallback)."""
        from drt.destinations.postgres import _serialize_value

        result = _serialize_value({"k": "v"}, column="profile", json_columns=["profile"])
        # Should be a Json wrapper when psycopg2 is available, or JSON string fallback
        try:
            from psycopg2.extras import Json

            assert isinstance(result, Json)
        except ImportError:
            assert isinstance(result, str)

    def test_serialize_value_dict_not_in_json_columns_raises(self) -> None:
        """dict value for non-json column with explicit json_columns → early ValueError."""
        from drt.destinations.postgres import _serialize_value

        with pytest.raises(ValueError, match="not listed in json_columns"):
            _serialize_value({"k": "v"}, column="other", json_columns=["profile"])

    def test_serialize_value_list_not_in_json_columns_raises(self) -> None:
        """list value for non-json column with explicit json_columns → early ValueError."""
        from drt.destinations.postgres import _serialize_value

        with pytest.raises(ValueError, match="not listed in json_columns"):
            _serialize_value([1, 2, 3], column="tags", json_columns=["profile"])

    def test_serialize_value_no_config(self) -> None:
        """No json_columns configured → backward compat (always wrap)."""
        from drt.destinations.postgres import _serialize_value

        result = _serialize_value({"k": "v"})
        # No config → always wrap with Json() or JSON string
        try:
            from psycopg2.extras import Json

            assert isinstance(result, Json)
        except ImportError:
            assert isinstance(result, str)

    def test_serialize_value_non_complex(self) -> None:
        """Non-dict/list values always pass through."""
        from drt.destinations.postgres import _serialize_value

        assert _serialize_value("alice") == "alice"
        assert _serialize_value(30) == 30
        assert _serialize_value(None) is None

    def test_serialize_value_error_message_mentions_column(self) -> None:
        """Error message includes the offending column name."""
        from drt.destinations.postgres import _serialize_value

        with pytest.raises(ValueError, match="'my_settings'"):
            _serialize_value({"a": 1}, column="my_settings", json_columns=["profile"])


# ---------------------------------------------------------------------------
# Replace mode — swap strategy
# ---------------------------------------------------------------------------


class TestPostgresReplaceSwap:
    def test_reset_write_state_keeps_swap_shadow_for_orphan_cleanup(self) -> None:
        dest = PostgresDestination()
        dest._swap_shadow_created = True
        dest._swap_table = "public.scores"

        dest.reset_write_state(_config(), _options(mode="replace", replace_strategy="swap"))

        assert dest._swap_shadow_created is True
        assert dest._swap_table == "public.scores"

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_creates_shadow_then_inserts(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn
        records = [{"id": 1, "score": 0.95}]

        dest = PostgresDestination()
        dest.load(records, _config(), _options(mode="replace", replace_strategy="swap"))

        queries = [c[0][0] for c in cur.execute.call_args_list]
        sqls = [_query_text(q) for q in queries]
        assert any("DROP TABLE IF EXISTS" in s and "__drt_swap" in s for s in sqls)
        assert any("CREATE TABLE" in s and "(LIKE " in s and "INCLUDING ALL" in s for s in sqls)
        assert any("INSERT INTO" in s and "__drt_swap" in s for s in sqls)
        assert not any(isinstance(q, str) and "__drt_swap" in q for q in queries)
        # No swap yet — happens in finalize_sync
        assert not any("RENAME TO" in s for s in sqls)

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_refuses_row_level_security_before_creating_shadow(
        self, mock_connect: MagicMock
    ) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchone.return_value = (True, False, False)
        mock_connect.return_value = conn

        with pytest.raises(ValueError, match=r"replace_strategy: truncate"):
            PostgresDestination().load(
                [{"id": 1, "score": 0.95}],
                _config(),
                _options(mode="replace", replace_strategy="swap"),
            )

        sqls = [_query_text(c.args[0]) for c in cur.execute.call_args_list]
        assert not any("CREATE TABLE" in sql for sql in sqls)
        conn.commit.assert_not_called()

    @pytest.mark.parametrize(
        "metadata, expected",
        [
            (("p", False, "p", "d", False, False, False, False, False, False), "partitioned"),
            (("r", True, "p", "d", False, False, False, False, False, False), "partition"),
            (("r", False, "p", "d", True, False, False, False, False, False), "inheritance"),
            (("r", False, "u", "d", False, False, False, False, False, False), "unlogged"),
            (("r", False, "p", "f", False, False, False, False, False, False), "replica identity"),
            (("r", False, "p", "d", False, False, True, False, False, False), "publication"),
            (("v", False, "p", "d", False, False, False, False, False, False), "ordinary table"),
        ],
    )
    def test_swap_refuses_unreproducible_table_metadata(
        self, metadata: tuple[Any, ...], expected: str
    ) -> None:
        cur = MagicMock()
        cur.fetchone.return_value = metadata

        with pytest.raises(ValueError, match=rf"{expected}.*replace_strategy: truncate"):
            PostgresDestination()._ensure_swap_compatible(cur, "public.scores")

    def test_swap_locks_shadow_before_rejecting_a_changed_oid(self) -> None:
        cur = MagicMock()
        cur.fetchone.return_value = (22,)
        dest = PostgresDestination()
        dest._swap_shadow_oid = 11

        with pytest.raises(ValueError, match="not owned by this run"):
            dest._lock_and_verify_swap_shadow(cur, "public.scores__drt_swap")

        assert "LOCK TABLE" in _query_text(cur.execute.call_args_list[0].args[0])

    def test_owner_transfer_preflight_fails_before_staging(self) -> None:
        cur = MagicMock()
        cur.fetchone.return_value = ("table_owner", "writer", False, False, True)

        with pytest.raises(ValueError, match="SET ROLE.*CREATE.*replace_strategy: truncate"):
            PostgresDestination()._ensure_swap_owner_transfer_permitted(cur, "public.scores")

    def test_restore_privileges_skips_redundant_owner_transfer(self) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        destination = PostgresDestination()
        with patch.object(
            destination,
            "_snapshot_table_privileges",
            return_value=("same_owner", [], {}),
        ):
            destination._restore_table_privileges(
                cur,
                "public.scores",
                owner_name="same_owner",
                table_acl=[],
                column_acl={},
            )

        assert not any(
            "OWNER TO" in _query_text(call.args[0]) for call in cur.execute.call_args_list
        )

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_finalize_renames_atomically(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        _configure_swap_metadata(conn)
        mock_connect.return_value = conn

        dest = PostgresDestination()
        dest.load(
            [{"id": 1, "score": 0.95}],
            _config(),
            _options(mode="replace", replace_strategy="swap"),
        )
        dest.finalize_sync(_config(), _options(mode="replace", replace_strategy="swap"))

        queries = [c[0][0] for c in cur.execute.call_args_list]
        sqls = [_query_text(q) for q in queries]
        # Two RENAME steps wrapped in a transaction
        rename_sqls = [s for s in sqls if "RENAME TO" in s]
        assert len(rename_sqls) >= 2
        assert not any(isinstance(q, str) and "RENAME TO" in q for q in queries)
        # Final DROP of old table
        assert any("DROP TABLE" in s and "__drt_old" in s for s in sqls)

    @patch.object(PostgresDestination, "_ensure_swap_has_no_rls")
    @patch.object(
        PostgresDestination,
        "_owned_sequences",
        return_value=[("public.scores_id_seq", "id")],
    )
    @patch.object(
        PostgresDestination,
        "_snapshot_table_privileges",
        return_value=(
            "owner",
            [(10, "owner", "SELECT", True)],
            {"score": [(0, "-", "SELECT", False)]},
        ),
    )
    def test_swap_reowns_sequences_and_rebuilds_acl(
        self,
        _snapshot: MagicMock,
        _sequences: MagicMock,
        _rls: MagicMock,
    ) -> None:
        conn = _fake_connection()
        cur = conn.cursor()

        PostgresDestination()._complete_swap(conn, cur, "public.scores", "public.scores__drt_swap")

        sqls = [_query_text(c.args[0]) for c in cur.execute.call_args_list]
        assert any("ALTER SEQUENCE" in sql and "OWNED BY" in sql for sql in sqls)
        assert any("SQL('GRANT ')" in sql and "WITH GRANT OPTION" in sql for sql in sqls)
        assert any("SQL('GRANT ')" in sql and "SQL('PUBLIC')" in sql for sql in sqls)
        assert not any("CASCADE" in sql for sql in sqls)
        conn.commit.assert_called_once()

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_uses_schema_qualified_identifiers(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        _configure_swap_metadata(conn)
        mock_connect.return_value = conn

        config = _config(table="marketing.email_events")
        dest = PostgresDestination()
        dest.load(
            [{"id": 1, "score": 0.95}],
            config,
            _options(mode="replace", replace_strategy="swap"),
        )
        dest.finalize_sync(config, _options(mode="replace", replace_strategy="swap"))

        sqls = [_query_text(c[0][0]) for c in cur.execute.call_args_list]
        assert any(
            "CREATE TABLE" in s
            and _split_identifier_text("marketing", "email_events__drt_swap") in s
            and _split_identifier_text("marketing", "email_events") in s
            for s in sqls
        )
        assert any(
            "ALTER TABLE" in s
            and _split_identifier_text("marketing", "email_events") in s
            and "Identifier('email_events__drt_old')" in s
            for s in sqls
        )
        assert any(
            "ALTER TABLE" in s
            and _split_identifier_text("marketing", "email_events__drt_swap") in s
            and "Identifier('email_events')" in s
            for s in sqls
        )

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_finalize_noop_when_no_swap_in_progress(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        dest = PostgresDestination()
        # finalize_sync without prior swap-mode load is a safe no-op
        result = dest.finalize_sync(_config(), _options(mode="full"))
        assert result is None or result.success == 0

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_finalize_failure_still_resets_state(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn
        dest = PostgresDestination()
        opts = _options(mode="replace", replace_strategy="swap")
        dest.load([{"id": 1, "score": 0.95}], _config(), opts)
        cur.execute.side_effect = Exception("rename boom")

        with pytest.raises(Exception, match="rename boom"):
            dest.finalize_sync(_config(), opts)

        assert dest._swap_shadow_created is False
        assert dest._swap_table is None

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_creates_shadow_only_once_across_batches(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        dest = PostgresDestination()
        dest.load(
            [{"id": 1, "score": 0.5}],
            _config(),
            _options(mode="replace", replace_strategy="swap"),
        )
        dest.load(
            [{"id": 2, "score": 0.9}],
            _config(),
            _options(mode="replace", replace_strategy="swap"),
        )

        sqls = [_query_text(c[0][0]) for c in cur.execute.call_args_list]
        create_count = sum(1 for s in sqls if "CREATE TABLE" in s and "INCLUDING ALL" in s)
        assert create_count == 1

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_on_error_fail_drops_shadow_and_resets_state(
        self, mock_connect: MagicMock
    ) -> None:
        """Mid-batch failure with on_error=fail must rollback, drop shadow,
        and reset state so finalize_sync cannot RENAME a partial shadow into
        the live table.
        """
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        # Fail only on INSERT — DROP/CREATE/cleanup succeed.
        insert_call_count = {"n": 0}

        def execute_side_effect(sql: Any, *args: Any) -> None:
            if _query_text(sql).startswith("Composed([SQL('INSERT INTO"):
                insert_call_count["n"] += 1
                if insert_call_count["n"] == 2:
                    raise Exception("constraint violation on row 2")
            return None

        cur.execute.side_effect = execute_side_effect

        dest = PostgresDestination()
        result = dest.load(
            [{"id": 1, "score": 0.5}, {"id": 2, "score": 0.9}],
            _config(),
            _options(mode="replace", replace_strategy="swap", on_error="fail"),
        )

        # #1136/#1139: the first row's success is discarded by the full
        # conn.rollback() this on_error: fail path still (correctly) does --
        # result.success must reflect that, not the pre-rollback count, and
        # _mark_batch_aborted records a row_error for that discarded row
        # too (not just the one whose statement actually raised).
        assert result.failed == 2
        assert result.success == 0
        # Rollback called on hard fail
        conn.rollback.assert_called()
        # The first-batch rollback already removed the shadow. Cleanup must
        # not issue an unconditional DROP that could race with another owner.
        sqls = [_query_text(c[0][0]) for c in cur.execute.call_args_list]
        drops = [s for s in sqls if "DROP TABLE IF EXISTS" in s and "__drt_swap" in s]
        assert len(drops) == 1  # initial orphan cleanup only
        # State reset → finalize_sync must be a no-op (no RENAME issued)
        finalize_result = dest.finalize_sync(
            _config(), _options(mode="replace", replace_strategy="swap")
        )
        assert finalize_result is None
        sqls_after = [_query_text(c[0][0]) for c in cur.execute.call_args_list]
        assert not any("RENAME TO" in s for s in sqls_after)

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_skip_savepoint_recovery_failure_preserves_earlier_batch(
        self, mock_connect: MagicMock
    ) -> None:
        """#1139 round 4: a sync's batches all reuse the same shadow table
        across separate load() calls. If a LATER batch hits a savepoint-
        recovery failure (e.g. a deadlock), dropping the shadow would
        silently discard an EARLIER batch's already-committed rows too --
        the next batch would then build a fresh, much smaller shadow that
        finalize_sync swaps in as if it were the whole dataset. The shadow
        must survive when it already held prior batches' work.
        """
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn
        dest = PostgresDestination()
        opts = _options(mode="replace", replace_strategy="swap", on_error="skip")

        # Batch 1: succeeds cleanly, creates + populates the shadow.
        batch1 = dest.load([{"id": 1, "score": 0.5}], _config(), opts)
        assert batch1.success == 1
        assert dest._swap_shadow_created is True

        # Batch 2: the row's INSERT fails, and the ROLLBACK TO SAVEPOINT
        # recovery itself fails too (deadlock-style scenario).
        def execute_side_effect(sql: Any, *args: Any) -> None:
            text = _query_text(sql)
            if args and args[0] == [2, 0.9]:
                raise Exception("deadlock detected")
            if text.startswith("ROLLBACK TO SAVEPOINT"):
                raise Exception("current transaction is aborted")

        cur.execute.side_effect = execute_side_effect
        drop_calls_before = sum(
            1 for c in cur.execute.call_args_list if "DROP TABLE IF EXISTS" in _query_text(c[0][0])
        )
        batch2 = dest.load([{"id": 2, "score": 0.9}], _config(), opts)
        assert batch2.success == 0
        assert batch2.failed == 1
        # The shadow must NOT have been dropped again, and state must still
        # point at a live shadow so batch 3 (and finalize_sync) can use it.
        drop_calls_after = sum(
            1 for c in cur.execute.call_args_list if "DROP TABLE IF EXISTS" in _query_text(c[0][0])
        )
        assert drop_calls_after == drop_calls_before
        assert dest._swap_shadow_created is True
        assert dest._swap_table is not None

        # Batch 3: succeeds and must NOT recreate the shadow (no new CREATE).
        cur.execute.side_effect = None
        create_calls_before = sum(
            1
            for c in cur.execute.call_args_list
            if "CREATE TABLE" in _query_text(c[0][0]) and "INCLUDING ALL" in _query_text(c[0][0])
        )
        batch3 = dest.load([{"id": 3, "score": 1.5}], _config(), opts)
        assert batch3.success == 1
        create_calls_after = sum(
            1
            for c in cur.execute.call_args_list
            if "CREATE TABLE" in _query_text(c[0][0]) and "INCLUDING ALL" in _query_text(c[0][0])
        )
        assert create_calls_after == create_calls_before

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_on_error_fail_drops_shadow_even_on_a_later_batch(
        self, mock_connect: MagicMock
    ) -> None:
        """#1139 round 5 (Codex): unlike on_error: skip's savepoint-recovery
        fallback, on_error: fail must ALWAYS drop the shadow, even when an
        earlier batch already populated it (shadow_preexisted). The engine
        calls finalize_sync() unconditionally after breaking out of its
        batch loop on a fail -- finalize_sync's only signal for "is there a
        shadow to swap in" is self._swap_shadow_created/_swap_table, so
        leaving those set after a later-batch failure would make it promote
        an incomplete, multi-batch shadow into the live table instead of
        leaving the destination untouched.
        """
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn
        dest = PostgresDestination()
        opts = _options(mode="replace", replace_strategy="swap", on_error="fail")

        # Batch 1: succeeds cleanly, creates + populates the shadow.
        batch1 = dest.load([{"id": 1, "score": 0.5}], _config(), opts)
        assert batch1.success == 1
        assert dest._swap_shadow_created is True

        # Batch 2: its own INSERT fails outright (on_error: fail).
        def execute_side_effect(sql: Any, *args: Any) -> None:
            if args and args[0] == [2, 0.9]:
                raise Exception("constraint violation")

        cur.execute.side_effect = execute_side_effect
        batch2 = dest.load([{"id": 2, "score": 0.9}], _config(), opts)
        assert batch2.success == 0
        assert batch2.failed == 1
        # The shadow must have been dropped and state reset, regardless of
        # batch 1 having already populated it.
        assert dest._swap_shadow_created is False
        assert dest._swap_table is None

        # finalize_sync must therefore be a no-op -- no RENAME issued.
        finalize_result = dest.finalize_sync(
            _config(), _options(mode="replace", replace_strategy="swap")
        )
        assert finalize_result is None
        sqls_after = [_query_text(c[0][0]) for c in cur.execute.call_args_list]
        assert not any("RENAME TO" in s for s in sqls_after)


# ---------------------------------------------------------------------------
# Replace mode — swap strategy + json_columns interaction (#448)
# ---------------------------------------------------------------------------


class TestPostgresReplaceSwapJsonColumns:
    """Swap mode must honor json_columns the same way truncate mode does.

    Discovered post-rebase of #435 onto #382 — the two features were
    developed in parallel and _load_replace_swap was missing the
    json_columns plumbing that _load_replace already had.
    """

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_wraps_dict_value_in_listed_json_column(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [{"id": 1, "profile": {"lang": "ja"}}]
        config = _config(json_columns=["profile"])

        PostgresDestination().load(
            records, config, _options(mode="replace", replace_strategy="swap")
        )

        # Find the INSERT call against the shadow table
        insert_calls = [
            c
            for c in cur.execute.call_args_list
            if "INSERT INTO" in _query_text(c[0][0]) and "__drt_swap" in _query_text(c[0][0])
        ]
        assert insert_calls, "expected at least one INSERT into shadow table"
        bound_values = insert_calls[0][0][1]
        # dict value must be wrapped (Json or fallback string), not pass-through
        try:
            from psycopg2.extras import Json

            assert isinstance(bound_values[1], Json)
        except ImportError:
            assert isinstance(bound_values[1], str)

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_swap_rejects_dict_in_unlisted_column(self, mock_connect: MagicMock) -> None:
        """Swap must surface the same fail-fast ValueError as truncate when
        a dict value lands in a column not declared in json_columns."""
        conn = _fake_connection()
        mock_connect.return_value = conn

        records = [{"id": 1, "extra": {"unexpected": "dict"}}]
        config = _config(json_columns=["profile"])  # 'extra' not listed

        result = PostgresDestination().load(
            records,
            config,
            _options(mode="replace", replace_strategy="swap"),
        )

        assert result.failed == 1
        assert "not listed in json_columns" in result.row_errors[0].error_message


class TestPostgresConnection:
    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_test_connection_success(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        dest = PostgresDestination()
        dest.test_connection(_config())

        mock_connect.assert_called_once()
        # Verify SELECT 1 was called
        cur = conn.cursor()
        assert any("SELECT 1" in str(call.args[0]) for call in cur.execute.call_args_list)


class TestPostgresSchemaIntrospection:
    """Layer 3 (#317) — INFORMATION_SCHEMA-driven serialization wiring."""

    def test_resolve_schema_disabled_when_introspect_schema_false(self) -> None:
        with patch("drt.destinations.schema.describe_columns") as desc:
            out = PostgresDestination()._resolve_schema(_config(introspect_schema=False))
        assert out is None
        desc.assert_not_called()

    def test_resolve_schema_disabled_when_json_columns_set(self) -> None:
        """Explicit json_columns (Layer 2) wins — introspection is skipped."""
        with patch("drt.destinations.schema.describe_columns") as desc:
            out = PostgresDestination()._resolve_schema(
                _config(introspect_schema=True, json_columns=["payload"])
            )
        assert out is None
        desc.assert_not_called()

    def test_resolve_schema_caches_across_batches(self) -> None:
        dest = PostgresDestination()
        cfg = _config(introspect_schema=True)
        with patch(
            "drt.destinations.schema.describe_columns",
            return_value={"payload": "json"},
        ) as desc:
            first = dest._resolve_schema(cfg)
            second = dest._resolve_schema(cfg)
        assert first == second == {"payload": "json"}
        desc.assert_called_once()  # introspected once, reused across batches

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_introspection_encodes_list_into_jsonb_column(self, mock_connect: MagicMock) -> None:
        """THE fix: a list bound for a JSONB column is encoded, not passed
        through to the ARRAY adapter — discovered via introspection, no
        json_columns needed."""
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        with patch(
            "drt.destinations.schema.describe_columns",
            return_value={"id": "scalar", "payload": "json"},
        ):
            PostgresDestination().load(
                [{"id": 1, "payload": [1, 2, 3]}],
                _config(introspect_schema=True),
                _options(),
            )

        bound = [c.args[1] for c in cur.execute.call_args_list if len(c.args) == 2][-1]
        payload = bound[1]
        assert not isinstance(payload, list)  # encoded (Json wrapper or JSON string)

    @patch("drt.destinations.postgres.PostgresDestination._connect")
    def test_no_introspection_passes_list_through(self, mock_connect: MagicMock) -> None:
        """Contrast: with introspection off, a list passes through to the driver's
        ARRAY adapter (pre-#317 behaviour)."""
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        PostgresDestination().load(
            [{"id": 1, "payload": [1, 2, 3]}],
            _config(introspect_schema=False),
            _options(),
        )

        bound = [c.args[1] for c in cur.execute.call_args_list if len(c.args) == 2][-1]
        assert bound[1] == [1, 2, 3]  # untouched


# ---------------------------------------------------------------------------
# Dialect hooks (#719)
# ---------------------------------------------------------------------------


SOME_PG_CONFIG = _config()


def test_pg_dialect_connect_delegates_to_connect(monkeypatch: Any) -> None:
    calls: dict[str, Any] = {}

    def _fake_connect(cfg: Any, **kwargs: Any) -> str:
        calls["cfg"] = cfg
        calls["kwargs"] = kwargs
        return "CONN"

    monkeypatch.setattr(PostgresDestination, "_connect", staticmethod(_fake_connect))
    d = PostgresDestination()
    assert d._dialect_connect(SOME_PG_CONFIG, {"sync": "users"}) == "CONN"
    assert calls["cfg"] is SOME_PG_CONFIG
    assert calls["kwargs"] == {"query_tags": {"sync": "users"}}


def test_pg_connection_string_application_name_is_not_overwritten(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "PG_DSN", "postgresql://user:password@localhost/db?application_name=user-app"
    )
    config = _config(
        connection_string_env="PG_DSN",
        host=None,
        dbname=None,
    )
    with patch("psycopg2.connect") as connect:
        PostgresDestination._connect(config, query_tags={"sync": "s"})

    connect.assert_called_once_with(
        "postgresql://user:password@localhost/db?application_name=user-app"
    )


def test_pgappname_is_not_overwritten_by_destination(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PGAPPNAME", "user-app")
    with patch("psycopg2.connect") as connect:
        PostgresDestination._connect(_config(), query_tags={"sync": "s"})

    assert "application_name" not in connect.call_args.kwargs


def test_pg_qualify_ident_delegates_to_module_fn() -> None:
    d = PostgresDestination()
    assert d._qualify_ident("public.scores") == _qualified_ident("public.scores")
