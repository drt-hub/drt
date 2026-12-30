"""Unit tests for MySQL destination.

Uses a fake pymysql connection — no real database required.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from drt.config.models import MySQLDestinationConfig, SyncOptions
from drt.destinations.base import MatchPolicyCapable
from drt.destinations.mysql import MySQLDestination

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _options(**kwargs: Any) -> SyncOptions:
    return SyncOptions(**kwargs)


def _config(**overrides: Any) -> MySQLDestinationConfig:
    defaults: dict[str, Any] = {
        "type": "mysql",
        "host": "localhost",
        "dbname": "testdb",
        "user": "testuser",
        "password": "testpass",
        "table": "learning_profiles",
        "upsert_key": ["user_id", "company_id"],
        # These tests assert exact driver call ordering; Layer-3 introspection
        # (#317) would add an INFORMATION_SCHEMA round-trip. It has its own
        # tests — keep it off here. Pass introspect_schema=True to opt in.
        "introspect_schema": False,
    }
    defaults.update(overrides)
    return MySQLDestinationConfig(**defaults)


def _fake_connection() -> MagicMock:
    conn = MagicMock()
    conn.cursor.return_value = MagicMock()
    conn.cursor.return_value.fetchall.return_value = []
    return conn


def test_connection_string_program_name_is_not_overwritten(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MYSQL_DSN", "mysql://user:password@localhost/db?program_name=user-app")
    config = _config(connection_string_env="MYSQL_DSN", host=None, dbname=None)
    fake_pymysql = MagicMock()
    monkeypatch.setitem(__import__("sys").modules, "pymysql", fake_pymysql)

    MySQLDestination._connect(config, query_tags={"sync": "s"})

    assert fake_pymysql.connect.call_args.kwargs["program_name"] == "user-app"


# ---------------------------------------------------------------------------
# Config validation
# ---------------------------------------------------------------------------


class TestMySQLDestinationConfig:
    def test_valid_config(self) -> None:
        config = _config()
        assert config.table == "learning_profiles"
        assert config.upsert_key == ["user_id", "company_id"]
        assert config.port == 3306

    def test_host_env_instead_of_host(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("MYSQL_HOST", "db.example.com")
        config = _config(host=None, host_env="MYSQL_HOST")
        assert config.host_env == "MYSQL_HOST"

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
        sql = MySQLDestination._build_upsert_sql(
            table="learning_profiles",
            columns=["user_id", "company_id", "score"],
            update_cols=["score"],
        )
        assert "INSERT INTO `learning_profiles`" in sql
        assert "ON DUPLICATE KEY UPDATE" in sql
        assert "`score` = VALUES(`score`)" in sql

    def test_composite_upsert_key(self) -> None:
        sql = MySQLDestination._build_upsert_sql(
            table="results",
            columns=["user_id", "metric_id", "value"],
            update_cols=["value"],
        )
        assert "`user_id`, `metric_id`, `value`" in sql
        assert "`value` = VALUES(`value`)" in sql

    def test_all_columns_are_key_uses_insert_ignore(self) -> None:
        sql = MySQLDestination._build_upsert_sql(
            table="lookup",
            columns=["id"],
            update_cols=[],
        )
        assert "INSERT IGNORE INTO" in sql
        assert "ON DUPLICATE KEY" not in sql

    def test_qualified_table_on_duplicate_key(self) -> None:
        sql = MySQLDestination._build_upsert_sql(
            table="mydb.scores",
            columns=["id", "score"],
            update_cols=["score"],
        )
        assert "INSERT INTO `mydb`.`scores`" in sql
        assert "`mydb.scores`" not in sql

    def test_qualified_table_all_key_uses_insert_ignore(self) -> None:
        sql = MySQLDestination._build_upsert_sql(
            table="mydb.lookup",
            columns=["id"],
            update_cols=[],
        )
        assert "INSERT IGNORE INTO `mydb`.`lookup`" in sql
        assert "`mydb.lookup`" not in sql

    def test_update_only_uses_composite_key_predicate(self) -> None:
        sql = MySQLDestination._build_update_only_sql(
            table="mydb.scores",
            update_cols=["score", "label"],
            upsert_key=["user_id", "company_id"],
        )
        assert sql == (
            "UPDATE `mydb`.`scores` SET `score` = %s, `label` = %s "
            "WHERE `user_id` = %s AND `company_id` = %s"
        )

    def test_match_exists_probe_uses_same_composite_key_predicate(self) -> None:
        sql = MySQLDestination._build_match_exists_sql(
            table="mydb.scores",
            upsert_key=["user_id", "company_id"],
        )
        assert sql == (
            "SELECT 1 FROM `mydb`.`scores` WHERE `user_id` = %s AND `company_id` = %s LIMIT 1"
        )

    def test_upsert_quotes_embedded_backticks_everywhere(self) -> None:
        hostile = "profile.name`; DROP TABLE audit; --"
        other = "note`field"
        quoted = "`profile.name``; DROP TABLE audit; --`"
        sql = MySQLDestination._build_upsert_sql(
            table="app.users",
            columns=["id`key", hostile, other],
            update_cols=[hostile, other],
            fill_cols={hostile},
        )
        assert f"(`id``key`, {quoted}, `note``field`)" in sql
        assert (
            f"{quoted} = IF({quoted} IS NULL OR TRIM(CAST({quoted} AS CHAR)) = '', "
            f"VALUES({quoted}), {quoted})"
        ) in sql
        assert "`note``field` = VALUES(`note``field`)" in sql
        assert "`profile.name`; DROP TABLE" not in sql

    def test_update_only_quotes_embedded_backticks_in_set_and_key_predicates(self) -> None:
        hostile = "profile.name`; DROP TABLE audit; --"
        sql = MySQLDestination._build_update_only_sql(
            table="app.users",
            update_cols=[hostile],
            upsert_key=["id`key"],
            fill_cols={hostile},
        )
        quoted = "`profile.name``; DROP TABLE audit; --`"
        assert sql == (
            f"UPDATE `app`.`users` SET {quoted} = IF({quoted} IS NULL OR "
            f"TRIM(CAST({quoted} AS CHAR)) = '', %s, {quoted}) WHERE `id``key` = %s"
        )

    def test_match_exists_quotes_embedded_backticks_in_key_predicates(self) -> None:
        sql = MySQLDestination._build_match_exists_sql(
            table="app.users",
            upsert_key=["tenant`id", "user`id"],
        )
        assert sql == (
            "SELECT 1 FROM `app`.`users` WHERE `tenant``id` = %s AND `user``id` = %s LIMIT 1"
        )


# ---------------------------------------------------------------------------
# Match policy (#757)
# ---------------------------------------------------------------------------


class TestMySQLMatchPolicy:
    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_create_only_counts_duplicate_as_skip_and_continues(
        self, mock_connect: MagicMock
    ) -> None:
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: str, *args: Any) -> None:
            if args and args[0] == [1, 5, 0.95]:
                raise Exception(1062, "Duplicate entry for PRIMARY")

        cur.execute.side_effect = execute_side_effect
        cur.fetchone.return_value = (1,)
        mock_connect.return_value = conn

        result = MySQLDestination().load(
            [
                {"user_id": 1, "company_id": 5, "score": 0.95},
                {"user_id": 2, "company_id": 5, "score": 0.80},
            ],
            _config(),
            _options(match_policy="create_only"),
        )

        writes = [
            call for call in cur.execute.call_args_list if call.args[0].startswith("INSERT INTO")
        ]
        assert len(writes) == 2
        assert all("IGNORE" not in call.args[0] for call in writes)
        assert all("ON DUPLICATE KEY" not in call.args[0] for call in writes)
        assert result.success == 1
        assert result.skipped == 1
        assert result.skipped_no_match == 1
        assert result.failed == 0
        conn.rollback.assert_not_called()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_create_only_does_not_swallow_non_duplicate_error(
        self, mock_connect: MagicMock
    ) -> None:
        conn = _fake_connection()
        conn.cursor().execute.side_effect = Exception(1048, "Column cannot be null")
        mock_connect.return_value = conn

        result = MySQLDestination().load(
            [{"user_id": 1, "company_id": 5, "score": None}],
            _config(),
            _options(match_policy="create_only"),
        )

        assert result.success == 0
        assert result.skipped == 0
        assert result.skipped_no_match == 0
        assert result.failed == 1
        conn.rollback.assert_called_once()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_create_only_does_not_swallow_unrelated_unique_collision(
        self, mock_connect: MagicMock
    ) -> None:
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: str, *args: Any) -> None:
            if sql.startswith("INSERT INTO"):
                raise Exception(1062, "Duplicate entry 'taken@example.com' for key 'email'")

        cur.execute.side_effect = execute_side_effect
        cur.fetchone.return_value = None
        mock_connect.return_value = conn

        result = MySQLDestination().load(
            [
                {
                    "user_id": 2,
                    "company_id": 5,
                    "score": 0.80,
                    "email": "taken@example.com",
                }
            ],
            _config(),
            _options(match_policy="create_only"),
        )

        probe = cur.execute.call_args_list[1]
        assert probe.args[0].startswith("SELECT 1 FROM `learning_profiles`")
        assert probe.args[1] == [2, 5]
        assert result.success == 0
        assert result.skipped == 0
        assert result.failed == 1
        conn.rollback.assert_called_once()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_create_only_duplicate_releases_skip_savepoint(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: str, *args: Any) -> None:
            if args and args[0] == [1, 5, 0.95]:
                raise Exception(1062, "Duplicate entry for PRIMARY")

        cur.execute.side_effect = execute_side_effect
        cur.fetchone.return_value = (1,)
        mock_connect.return_value = conn

        result = MySQLDestination().load(
            [{"user_id": 1, "company_id": 5, "score": 0.95}],
            _config(),
            _options(match_policy="create_only", on_error="skip"),
        )

        sql = [call.args[0] for call in cur.execute.call_args_list]
        assert any(statement.startswith("ROLLBACK TO SAVEPOINT") for statement in sql)
        assert any(statement.startswith("RELEASE SAVEPOINT") for statement in sql)
        assert result.skipped == 1
        assert result.skipped_no_match == 1
        assert result.failed == 0

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_create_only_probe_failure_is_a_row_error(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: str, *args: Any) -> None:
            if sql.startswith("INSERT INTO"):
                raise Exception(1062, "Duplicate entry for PRIMARY")
            if sql.startswith("SELECT 1 FROM"):
                raise Exception("lost connection during probe")

        cur.execute.side_effect = execute_side_effect
        mock_connect.return_value = conn

        result = MySQLDestination().load(
            [{"user_id": 1, "company_id": 5, "score": 0.95}],
            _config(),
            _options(match_policy="create_only", on_error="skip"),
        )

        assert result.skipped == 0
        assert result.skipped_no_match == 0
        assert result.failed == 1
        assert "could not verify a duplicate" in result.row_errors[0].error_message

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_create_only_duplicate_skip_aborts_when_savepoint_recovery_fails(
        self, mock_connect: MagicMock
    ) -> None:
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: str, *args: Any) -> None:
            if sql.startswith("INSERT INTO"):
                raise Exception(1062, "Duplicate entry for PRIMARY")
            if sql.startswith("ROLLBACK TO SAVEPOINT"):
                raise Exception("deadlock rolled back the whole transaction")

        cur.execute.side_effect = execute_side_effect
        cur.fetchone.return_value = (1,)
        mock_connect.return_value = conn

        result = MySQLDestination().load(
            [
                {"user_id": 1, "company_id": 5, "score": 0.95},
                {"user_id": 2, "company_id": 5, "score": 0.80},
            ],
            _config(),
            _options(match_policy="create_only", on_error="skip"),
        )

        assert result.success == 0
        assert result.failed == 1
        assert result.skipped == 1
        assert result.skipped_no_match == 1
        conn.rollback.assert_called()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_update_only_binds_updates_then_composite_key(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        conn.cursor().rowcount = 1
        mock_connect.return_value = conn

        result = MySQLDestination().load(
            [{"user_id": 1, "company_id": 5, "score": 0.95, "label": "gold"}],
            _config(),
            _options(match_policy="update_only"),
        )

        call = conn.cursor().execute.call_args
        assert call.args[0].startswith("UPDATE `learning_profiles` SET")
        assert call.args[1] == [0.95, "gold", 1, 5]
        assert result.success == 1
        assert result.skipped == 0

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_update_only_zero_changed_row_probes_and_counts_missing_as_skip(
        self, mock_connect: MagicMock
    ) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.rowcount = 0
        cur.fetchone.return_value = None
        mock_connect.return_value = conn

        result = MySQLDestination().load(
            [{"user_id": 99, "company_id": 5, "score": 0.95}],
            _config(),
            _options(match_policy="update_only"),
        )

        assert cur.execute.call_count == 2
        probe = cur.execute.call_args
        assert probe.args[0].startswith("SELECT 1 FROM `learning_profiles`")
        assert probe.args[1] == [99, 5]
        assert result.success == 0
        assert result.skipped == 1
        assert result.skipped_no_match == 1

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_update_only_zero_changed_row_counts_existing_as_success(
        self, mock_connect: MagicMock
    ) -> None:
        """MySQL reports changed rows, so assigning the same values returns
        rowcount zero even though the destination row exists."""
        conn = _fake_connection()
        cur = conn.cursor()
        cur.rowcount = 0
        cur.fetchone.return_value = (1,)
        mock_connect.return_value = conn

        result = MySQLDestination().load(
            [{"user_id": 1, "company_id": 5, "score": 0.95}],
            _config(),
            _options(match_policy="update_only"),
        )

        assert result.success == 1
        assert result.skipped == 0
        assert result.skipped_no_match == 0

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_update_only_requires_a_non_key_column(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        with pytest.raises(ValueError, match="at least one non-key column"):
            MySQLDestination().load(
                [{"user_id": 1, "company_id": 5}],
                _config(),
                _options(match_policy="update_only"),
            )

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    @pytest.mark.parametrize("policy", ["update_only", "create_only"])
    def test_narrowed_policy_requires_upsert_key(
        self, mock_connect: MagicMock, policy: str
    ) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        with pytest.raises(ValueError, match="at least one destination.upsert_key"):
            MySQLDestination().load(
                [{"user_id": 1, "score": 0.95}],
                _config(upsert_key=[]),
                _options(match_policy=policy),
            )

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_batch_abort_does_not_reclassify_earlier_no_match_skip(
        self, mock_connect: MagicMock
    ) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchone.return_value = None

        def execute_side_effect(sql: str, *args: Any) -> None:
            if args and args[0] == [1, 99]:
                cur.rowcount = 0
                return
            if args and args[0] == [42, 7]:
                raise Exception("deadlock detected")
            if sql.startswith("ROLLBACK TO SAVEPOINT"):
                raise Exception("savepoint does not exist")

        cur.execute.side_effect = execute_side_effect
        mock_connect.return_value = conn
        records = [{"id": 99, "score": 1}, {"id": 7, "score": 42}]

        result = MySQLDestination().load(
            records,
            _config(upsert_key=["id"]),
            _options(match_policy="update_only", on_error="skip"),
        )

        assert result.skipped == 1
        assert result.skipped_no_match == 1
        assert result.failed == 1
        assert result.success == 0
        assert {error.batch_index for error in result.row_errors} == {1}


# ---------------------------------------------------------------------------
# Load behavior
# ---------------------------------------------------------------------------


class TestMySQLDestinationLoad:
    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_success_upsert(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        records = [
            {"user_id": 1, "company_id": 5, "score": 0.95},
            {"user_id": 2, "company_id": 5, "score": 0.80},
        ]
        result = MySQLDestination().load(records, _config(), _options())

        assert result.success == 2
        assert result.failed == 0
        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139).
        assert conn.cursor().execute.call_count == 2
        conn.commit.assert_called_once()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_on_error_fail_never_issues_savepoints(self, mock_connect: MagicMock) -> None:
        """#1139: see PostgresDestination's identical test -- the per-row
        SAVEPOINT/RELEASE machinery (#1136) only helps on_error: skip, so
        it's gated to skip only rather than adding two no-benefit
        statements to every successful row on the default (fail) path."""
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [
            {"user_id": 1, "company_id": 5, "score": 0.5},
            {"user_id": 2, "company_id": 5, "score": 0.9},
        ]
        result = MySQLDestination().load(records, _config(), _options(on_error="fail"))

        assert result.success == 2
        assert not any("SAVEPOINT" in c.args[0] for c in cur.execute.call_args_list)

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_heterogeneous_batch_does_not_drop_a_field_appearing_in_a_later_record(
        self, mock_connect: MagicMock
    ) -> None:
        """#1091: a field absent from the first record but present in a
        later one used to be silently dropped for the whole batch. Now the
        batch splits into one write per distinct key signature."""
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records: list[dict[str, Any]] = [
            {"user_id": 1, "company_id": 5, "score": 0.95},
            {"user_id": 2, "company_id": 5, "score": 0.80, "note": "flagged"},
        ]
        result = MySQLDestination().load(records, _config(), _options())

        assert result.success == 2
        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139), so this is a plain 2 execute calls.
        assert cur.execute.call_count == 2
        insert_calls = [c for c in cur.execute.call_args_list if len(c.args) > 1]
        queries = [c.args[0] for c in insert_calls]
        params = [c.args[1] for c in insert_calls]
        assert "note" not in queries[0]
        assert None not in params[0]
        assert "note" in queries[1]
        assert "flagged" in params[1]

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_query_tags_prepend_a_comment_when_present(self, mock_connect: MagicMock) -> None:
        """#768 — sync_options._query_tags flows through load() and lands on
        the actual executed query, via the sql_base.py cursor wrapper."""
        conn = _fake_connection()
        mock_connect.return_value = conn

        options = _options()
        options._query_tags = {"sync": "s", "run_id": "r"}
        records = [{"user_id": 1, "company_id": 5, "score": 0.95}]
        MySQLDestination().load(records, _config(), options)

        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139), so this is the only execute call.
        query = conn.cursor().execute.call_args.args[0]
        assert query.startswith("/* drt sync=s run_id=r */\n")

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_no_query_tags_is_byte_identical_to_before(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        records = [{"user_id": 1, "company_id": 5, "score": 0.95}]
        MySQLDestination().load(records, _config(), _options())

        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139), so this is the only execute call.
        query = conn.cursor().execute.call_args.args[0]
        assert not query.startswith("/* drt")

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_empty_records(self, mock_connect: MagicMock) -> None:
        result = MySQLDestination().load([], _config(), _options())
        assert result.success == 0
        assert result.failed == 0
        mock_connect.assert_not_called()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_row_error_on_error_skip(self, mock_connect: MagicMock) -> None:
        """#1136: the failing row's own INSERT raises, recovered via
        ``ROLLBACK TO SAVEPOINT`` (not a full ``conn.rollback()`` / fresh
        cursor -- the whole point of the fix is that no reconnect is
        needed and no earlier work is discarded)."""
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: str, *args: Any) -> None:
            if args and args[0] == [1, 5, 0.5]:
                raise Exception("duplicate key")

        cur.execute.side_effect = execute_side_effect
        mock_connect.return_value = conn

        records = [
            {"user_id": 1, "company_id": 5, "score": 0.5},
            {"user_id": 2, "company_id": 5, "score": 0.9},
        ]
        result = MySQLDestination().load(records, _config(), _options(on_error="skip"))

        assert result.failed == 1
        assert result.success == 1
        assert len(result.row_errors) == 1
        assert "duplicate key" in result.row_errors[0].error_message

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_row_error_on_error_skip_savepoint_recovery_fails(
        self, mock_connect: MagicMock
    ) -> None:
        """#1139 round 2: a MySQL deadlock rolls back the *whole*
        transaction on its own, so ``ROLLBACK TO SAVEPOINT`` for the
        failing row also fails. The earlier successful row must not stay
        counted in ``result.success``, and every record in the batch --
        including the one never attempted -- needs its own ``row_error``
        so mirror-mode's "observed keys" accounting doesn't treat any of
        them as actually persisted.
        """
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: str, *args: Any) -> None:
            if args and args[0] == [2, 5, 0.9]:
                raise Exception("Deadlock found when trying to get lock")
            if sql.startswith("ROLLBACK TO SAVEPOINT"):
                raise Exception("savepoint does not exist")

        cur.execute.side_effect = execute_side_effect
        mock_connect.return_value = conn

        records = [
            {"user_id": 1, "company_id": 5, "score": 0.5},
            {"user_id": 2, "company_id": 5, "score": 0.9},
            {"user_id": 3, "company_id": 5, "score": 1.5},
        ]
        result = MySQLDestination().load(records, _config(), _options(on_error="skip"))

        assert result.success == 0
        assert result.failed == 3
        assert {e.batch_index for e in result.row_errors} == {0, 1, 2}
        assert "Deadlock" in next(e.error_message for e in result.row_errors if e.batch_index == 1)
        conn.rollback.assert_called_once()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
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

        def execute_side_effect(sql: str, *args: Any) -> None:
            if sql.startswith("RELEASE SAVEPOINT"):
                release_call_count["n"] += 1
                if release_call_count["n"] == 2:
                    # Row 1 (index 1)'s own post-INSERT RELEASE fails.
                    raise Exception("connection reset")

        cur.execute.side_effect = execute_side_effect
        mock_connect.return_value = conn

        records = [
            {"user_id": 1, "company_id": 5, "score": 0.5},
            {"user_id": 2, "company_id": 5, "score": 0.9},
            {"user_id": 3, "company_id": 5, "score": 1.5},
        ]
        result = MySQLDestination().load(records, _config(), _options(on_error="skip"))

        assert result.success == 2
        assert result.failed == 1
        assert {e.batch_index for e in result.row_errors} == {1}

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_row_error_on_error_fail(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        conn.cursor().execute.side_effect = Exception("constraint violation")
        mock_connect.return_value = conn

        records = [
            {"user_id": 1, "company_id": 5, "score": 0.5},
            {"user_id": 2, "company_id": 5, "score": 0.9},
        ]
        result = MySQLDestination().load(records, _config(), _options(on_error="fail"))

        # #1139: on_error: fail rolls back the whole call's transaction, so
        # every record in the batch is unrecoverable -- not just the one
        # whose statement actually raised -- and _mark_batch_aborted marks
        # them all failed (this also keeps mirror-mode's "observed keys"
        # accounting honest; see sql_base.py).
        assert result.failed == len(records)
        assert result.success == 0
        conn.rollback.assert_called_once()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_connection_closed_on_success(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        MySQLDestination().load(
            [{"user_id": 1, "company_id": 5, "score": 0.5}], _config(), _options()
        )
        conn.close.assert_called_once()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_dict_and_list_values_are_json_serialized(self, mock_connect: MagicMock) -> None:
        """dict/list values (e.g. from BigQuery JSON columns) must be
        serialized to JSON strings before being passed to pymysql."""
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [
            {
                "user_id": 1,
                "company_id": 5,
                "profile": {"lang": "日本語", "level": "N1"},
                "tags": ["a", "b"],
                "score": 0.9,
            },
        ]
        result = MySQLDestination().load(records, _config(), _options())

        assert result.success == 1
        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139), so this is the only execute call.
        args, _ = cur.execute.call_args
        _sql, values = args
        assert values[2] == '{"lang": "日本語", "level": "N1"}'
        assert values[3] == '["a", "b"]'
        assert values[4] == 0.9

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_get_row_count_with_qualified_table(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchone.return_value = (42,)
        mock_connect.return_value = conn

        count = MySQLDestination().get_row_count(_config(table="mydb.learning_profiles"))

        assert count == 42
        sql = cur.execute.call_args.args[0]
        assert "`mydb`.`learning_profiles`" in sql
        assert "`mydb.learning_profiles`" not in sql

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_connection_closed_on_error(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        conn.cursor().execute.side_effect = Exception("fail")
        mock_connect.return_value = conn

        MySQLDestination().load(
            [{"user_id": 1, "company_id": 5, "score": 0.5}],
            _config(),
            _options(on_error="fail"),
        )
        conn.close.assert_called_once()


# ---------------------------------------------------------------------------
# Replace mode
# ---------------------------------------------------------------------------


class TestInsertSql:
    def test_basic_insert(self) -> None:
        sql = MySQLDestination._build_insert_sql(
            table="learning_profiles",
            columns=["user_id", "company_id", "score"],
        )
        assert "INSERT INTO `learning_profiles`" in sql
        assert "ON DUPLICATE KEY" not in sql
        assert "VALUES (%s, %s, %s)" in sql

    def test_qualified_insert_sql(self) -> None:
        sql = MySQLDestination._build_insert_sql(
            table="mydb.scores",
            columns=["id", "score"],
        )
        assert "INSERT INTO `mydb`.`scores`" in sql
        assert "`mydb.scores`" not in sql

    def test_insert_quotes_embedded_backticks_in_columns(self) -> None:
        sql = MySQLDestination._build_insert_sql(
            table="app.users",
            columns=["id", "profile.name`; DROP TABLE audit; --"],
        )
        assert sql == (
            "INSERT INTO `app`.`users` (`id`, `profile.name``; DROP TABLE audit; --`) "
            "VALUES (%s, %s)"
        )


class TestMySQLReplaceMode:
    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_replace_truncates_then_inserts(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [
            {"user_id": 1, "company_id": 5, "score": 0.95},
            {"user_id": 2, "company_id": 5, "score": 0.80},
        ]
        dest = MySQLDestination()
        result = dest.load(records, _config(), _options(mode="replace"))

        assert result.success == 2
        assert result.failed == 0
        # TRUNCATE + 2 INSERTs = 3 execute calls (on_error defaults to
        # "fail" -- no per-row SAVEPOINT overhead there, #1139).
        assert cur.execute.call_count == 3
        first_call_sql = cur.execute.call_args_list[0][0][0]
        assert "TRUNCATE TABLE" in first_call_sql
        conn.commit.assert_called_once()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_replace_row_error_on_error_skip(self, mock_connect: MagicMock) -> None:
        """#1136: replace path — TRUNCATE ok, row 0's own INSERT raises,
        recovered via ``ROLLBACK TO SAVEPOINT`` (no reconnect, and row 1
        still lands in the same transaction as the TRUNCATE)."""
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: str, *args: Any) -> None:
            if args and args[0] == [1, 5, 0.5]:
                raise Exception("duplicate key")

        cur.execute.side_effect = execute_side_effect
        mock_connect.return_value = conn

        records = [
            {"user_id": 1, "company_id": 5, "score": 0.5},
            {"user_id": 2, "company_id": 5, "score": 0.9},
        ]
        result = MySQLDestination().load(
            records, _config(), _options(mode="replace", on_error="skip")
        )

        assert result.failed == 1
        assert result.success == 1
        assert len(result.row_errors) == 1
        assert result.row_errors[0].batch_index == 0
        assert "duplicate key" in result.row_errors[0].error_message
        conn.rollback.assert_not_called()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_replace_truncates_only_once_across_batches(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        dest = MySQLDestination()
        opts = _options(mode="replace")
        dest.load(
            [{"user_id": 1, "company_id": 5, "score": 0.5}],
            _config(),
            opts,
        )
        dest.load(
            [{"user_id": 2, "company_id": 5, "score": 0.9}],
            _config(),
            opts,
        )

        all_sqls = [call[0][0] for call in conn.cursor().execute.call_args_list]
        truncate_count = sum(1 for sql in all_sqls if "TRUNCATE" in sql)
        assert truncate_count == 1

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_replace_uses_plain_insert(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        dest = MySQLDestination()
        dest.load(
            [{"user_id": 1, "company_id": 5, "score": 0.5}],
            _config(),
            _options(mode="replace"),
        )

        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139): calls are 0=TRUNCATE, 1=the actual INSERT.
        insert_sql = cur.execute.call_args_list[1][0][0]
        assert "ON DUPLICATE KEY" not in insert_sql
        assert "INSERT INTO" in insert_sql

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_replace_uses_qualified_identifier(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        MySQLDestination().load(
            [{"user_id": 1, "company_id": 5, "score": 0.5}],
            _config(table="mydb.learning_profiles"),
            _options(mode="replace"),
        )

        sqls = [c[0][0] for c in cur.execute.call_args_list]
        assert any("TRUNCATE TABLE `mydb`.`learning_profiles`" in s for s in sqls)
        assert any("INSERT INTO `mydb`.`learning_profiles`" in s for s in sqls)

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_replace_serializes_json_values(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [{"user_id": 1, "company_id": 5, "profile": {"lang": "ja"}}]
        dest = MySQLDestination()
        dest.load(records, _config(), _options(mode="replace"))

        # on_error defaults to "fail" -- no per-row SAVEPOINT overhead
        # there (#1139): calls are 0=TRUNCATE, 1=the actual INSERT.
        _sql, values = cur.execute.call_args_list[1][0]
        assert values[2] == '{"lang": "ja"}'


# ---------------------------------------------------------------------------
# json_columns tests
# ---------------------------------------------------------------------------


class TestJsonColumns:
    """Verify that json_columns config controls which columns get JSON-serialized."""

    def test_json_columns_serializes_listed_column(self) -> None:
        """Columns in json_columns should be json.dumps'd."""
        from drt.destinations.mysql import _serialize_value

        result = _serialize_value({"key": "val"}, "profile", ["profile"])
        assert isinstance(result, str)
        import json

        assert json.loads(result) == {"key": "val"}

    def test_json_columns_skips_unlisted_column_raises(self) -> None:
        """Columns NOT in json_columns with explicit config → early ValueError."""
        from drt.destinations.mysql import _serialize_value

        with pytest.raises(ValueError, match="not listed in json_columns"):
            _serialize_value([1, 2, 3], "tags", ["profile"])

    def test_json_columns_none_serializes_all(self) -> None:
        """Backward compat: json_columns=None serializes all dict/list."""
        from drt.destinations.mysql import _serialize_value

        assert isinstance(_serialize_value({"a": 1}, "any_col", None), str)
        assert isinstance(_serialize_value([1, 2], "any_col", None), str)

    def test_json_columns_non_complex_passthrough(self) -> None:
        """Non-dict/list values always pass through regardless of json_columns."""
        from drt.destinations.mysql import _serialize_value

        assert _serialize_value("hello", "col", ["col"]) == "hello"
        assert _serialize_value(42, "col", ["col"]) == 42
        assert _serialize_value(None, "col", ["col"]) is None


# ---------------------------------------------------------------------------
# Replace mode — swap strategy
# ---------------------------------------------------------------------------


class TestMySQLReplaceSwap:
    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_lock_session_cannot_expire_between_batches(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchone.side_effect = [("lock-name",), (1,)]
        mock_connect.return_value = conn

        destination = MySQLDestination()
        destination._acquire_swap_lock(_config(), "learning_profiles")

        assert cur.execute.call_args_list[0].args == ("SET SESSION wait_timeout = 31536000",)

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_creates_shadow_then_inserts(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn
        records = [{"user_id": 1, "company_id": 5, "score": 0.95}]

        dest = MySQLDestination()
        dest.load(records, _config(), _options(mode="replace", replace_strategy="swap"))

        sqls = [c[0][0] for c in cur.execute.call_args_list]
        assert any("DROP TABLE IF EXISTS" in s and "__drt_swap" in s for s in sqls)
        # MySQL: CREATE TABLE ... LIKE ... (NOT "INCLUDING ALL")
        assert any("CREATE TABLE" in s and " LIKE " in s and "__drt_swap" in s for s in sqls)
        assert any("INSERT INTO" in s and "__drt_swap" in s for s in sqls)
        # No RENAME yet — happens in finalize_sync
        assert not any("RENAME TABLE" in s for s in sqls)

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_finalize_atomic_rename(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        dest = MySQLDestination()
        dest.load(
            [{"user_id": 1, "company_id": 5, "score": 0.95}],
            _config(),
            _options(mode="replace", replace_strategy="swap"),
        )
        dest.finalize_sync(_config(), _options(mode="replace", replace_strategy="swap"))

        sqls = [c[0][0] for c in cur.execute.call_args_list]
        # MySQL: a SINGLE atomic multi-table RENAME statement
        rename_sqls = [s for s in sqls if "RENAME TABLE" in s]
        assert len(rename_sqls) == 1
        rename_sql = rename_sqls[0]
        # Both pairs in one statement, comma-separated
        assert "__drt_old" in rename_sql
        assert "__drt_swap" in rename_sql
        assert "," in rename_sql
        # Final DROP of old table
        assert any("DROP TABLE" in s and "__drt_old" in s for s in sqls)

    def test_qualified_swap_names_split_at_the_last_dot(self) -> None:
        assert MySQLDestination._mysql_table_parts("analytics.learning_profiles") == (
            "analytics",
            "learning_profiles",
        )

    def test_swap_catalog_checks_use_schema_for_qualified_target_and_old_table(self) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchall.side_effect = [[], [], [], [], [], [], []]

        MySQLDestination()._validate_swap_target(cur, "analytics.learning_profiles")

        calls = cur.execute.call_args_list
        assert calls[0].args[1] == (
            "analytics",
            "learning_profiles",
            "analytics",
            "learning_profiles",
        )
        assert "table_schema = %s AND table_name = %s" in calls[0].args[0]
        assert calls[1].args[1] == ("analytics", "learning_profiles")
        assert calls[2].args[1] == ("analytics", "learning_profiles__drt_old")
        assert calls[2].args[0].endswith("WHERE table_schema = %s AND table_name = %s")

    def test_swap_refuses_when_trigger_metadata_has_unsupported_shape(self) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchall.side_effect = [[], object()]

        with pytest.raises(RuntimeError, match="could not verify"):
            MySQLDestination()._validate_swap_target(cur, "learning_profiles")

        assert len(cur.execute.call_args_list) == 2

    def test_swap_refuses_when_prior_swap_metadata_has_unsupported_shape(self) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchall.side_effect = [[], [], object()]

        with pytest.raises(RuntimeError, match="could not verify"):
            MySQLDestination()._validate_swap_target(cur, "learning_profiles")

        assert len(cur.execute.call_args_list) == 3

    def test_fresh_auto_increment_uses_qualified_catalog_and_lowercase_mapping_key(self) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchone.return_value = {"auto_increment": "42"}

        value = MySQLDestination()._fresh_auto_increment(cur, "analytics.learning_profiles")

        assert value == 42
        assert [call.args[0] for call in cur.execute.call_args_list] == [
            "SET SESSION information_schema_stats_expiry = 0",
            "SELECT AUTO_INCREMENT FROM information_schema.tables "
            "WHERE table_schema = %s AND table_name = %s",
        ]
        assert cur.execute.call_args_list[1].args[1] == ("analytics", "learning_profiles")

    def test_drop_shadow_after_refusal_swallows_drop_and_rollback_failures(self) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.execute.side_effect = RuntimeError("drop shadow failed")
        conn.rollback.side_effect = RuntimeError("rollback failed")

        MySQLDestination()._drop_shadow_after_refusal(conn, cur, "learning_profiles__drt_swap")

        cur.execute.assert_called_once_with("DROP TABLE IF EXISTS `learning_profiles__drt_swap`")
        conn.commit.assert_not_called()
        conn.rollback.assert_called_once()

    def test_swap_reports_both_drop_and_recovery_failures(self) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchall.side_effect = [[], [], [], [], [], [], []]
        cur.fetchone.return_value = None

        def execute_side_effect(sql: str, *args: Any) -> None:
            del args
            if sql == "DROP TABLE `learning_profiles__drt_old`":
                raise RuntimeError("old table is locked")
            if sql == (
                "RENAME TABLE `learning_profiles` TO `learning_profiles__drt_swap`, "
                "`learning_profiles__drt_old` TO `learning_profiles`"
            ):
                raise RuntimeError("recovery rename failed")

        cur.execute.side_effect = execute_side_effect
        conn.rollback.side_effect = [None, RuntimeError("recovery rollback failed")]

        with pytest.raises(RuntimeError, match="dropped neither") as raised:
            MySQLDestination()._complete_swap(
                conn,
                cur,
                "learning_profiles",
                "learning_profiles__drt_swap",
            )

        assert "old table is locked" in str(raised.value)
        assert "recovery rename failed" in str(raised.value)
        assert "learning_profiles__drt_old" in str(raised.value)
        assert not any(
            call.args[0] == "DROP TABLE `learning_profiles__drt_swap`"
            for call in cur.execute.call_args_list
        )

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_refuses_incoming_foreign_key_before_staging(
        self, mock_connect: MagicMock
    ) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchall.side_effect = [
            [("fk_child_target", "testdb", "child", "testdb", "learning_profiles")],
            [],
            [],
        ]
        mock_connect.return_value = conn

        with pytest.raises(ValueError, match="incoming foreign key") as raised:
            MySQLDestination().load(
                [{"user_id": 1, "company_id": 5, "score": 0.95}],
                _config(),
                _options(mode="replace", replace_strategy="swap"),
            )

        assert "replace_strategy: truncate" not in str(raised.value)
        sqls = [call.args[0] for call in cur.execute.call_args_list]
        assert not any("CREATE TABLE" in sql for sql in sqls)
        assert not any("__drt_swap" in sql for sql in sqls)

    @pytest.mark.parametrize(
        ("row", "message"),
        [
            (
                ("fk_target_parent", "testdb", "learning_profiles", "testdb", "parents"),
                "outgoing foreign key",
            ),
        ],
    )
    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_refuses_outgoing_foreign_key_and_explains_truncate(
        self, mock_connect: MagicMock, row: tuple[str, ...], message: str
    ) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchall.side_effect = [[row], [], []]
        mock_connect.return_value = conn

        with pytest.raises(ValueError, match=message) as raised:
            MySQLDestination().load(
                [{"user_id": 1, "company_id": 5, "score": 0.95}],
                _config(),
                _options(mode="replace", replace_strategy="swap"),
            )

        assert "replace_strategy: truncate" in str(raised.value)
        assert not any("CREATE TABLE" in call.args[0] for call in cur.execute.call_args_list)

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_refuses_triggers_before_staging(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchall.side_effect = [[], [("profiles_after_update",)], []]
        mock_connect.return_value = conn

        with pytest.raises(ValueError, match="trigger"):
            MySQLDestination().load(
                [{"user_id": 1, "company_id": 5, "score": 0.95}],
                _config(),
                _options(mode="replace", replace_strategy="swap"),
            )

        assert not any("CREATE TABLE" in call.args[0] for call in cur.execute.call_args_list)

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_refuses_stale_old_table_before_staging(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchall.side_effect = [[], [], [("learning_profiles__drt_old",)]]
        mock_connect.return_value = conn

        with pytest.raises(RuntimeError, match="incomplete prior swap"):
            MySQLDestination().load(
                [{"user_id": 1, "company_id": 5, "score": 0.95}],
                _config(),
                _options(mode="replace", replace_strategy="swap"),
            )

        assert not any("CREATE TABLE" in call.args[0] for call in cur.execute.call_args_list)

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_rechecks_dependencies_immediately_before_rename(
        self, mock_connect: MagicMock
    ) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchall.side_effect = [
            [],
            [],
            [],
            [("fk_child_target", "testdb", "child", "testdb", "learning_profiles")],
            [],
            [],
        ]
        mock_connect.return_value = conn
        dest = MySQLDestination()
        opts = _options(mode="replace", replace_strategy="swap")
        dest.load([{"user_id": 1, "company_id": 5, "score": 0.95}], _config(), opts)

        with pytest.raises(ValueError, match="incoming foreign key"):
            dest.finalize_sync(_config(), opts)

        sqls = [call.args[0] for call in cur.execute.call_args_list]
        assert not any("RENAME TABLE" in sql for sql in sqls)
        assert sum("DROP TABLE IF EXISTS" in sql and "__drt_swap" in sql for sql in sqls) == 2

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_carries_fresh_auto_increment_before_rename(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        cur.fetchone.return_value = (100,)
        mock_connect.return_value = conn
        dest = MySQLDestination()
        opts = _options(mode="replace", replace_strategy="swap")
        dest.load([{"user_id": 1, "company_id": 5, "score": 0.95}], _config(), opts)
        dest.finalize_sync(_config(), opts)

        sqls = [call.args[0] for call in cur.execute.call_args_list]
        alter_index = next(i for i, sql in enumerate(sqls) if "AUTO_INCREMENT = 100" in sql)
        rename_index = next(i for i, sql in enumerate(sqls) if "RENAME TABLE" in sql)
        assert alter_index < rename_index
        assert any("SELECT AUTO_INCREMENT" in sql for sql in sqls)

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_rolls_back_rename_when_old_drop_fails(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()

        def execute_side_effect(sql: str, *args: Any) -> None:
            del args
            if sql == "DROP TABLE `learning_profiles__drt_old`":
                raise RuntimeError("metadata lock")

        cur.execute.side_effect = execute_side_effect
        mock_connect.return_value = conn
        dest = MySQLDestination()
        opts = _options(mode="replace", replace_strategy="swap")
        dest.load([{"user_id": 1, "company_id": 5, "score": 0.95}], _config(), opts)

        with pytest.raises(RuntimeError, match="cutover was rolled back"):
            dest.finalize_sync(_config(), opts)

        rename_sqls = [
            call.args[0] for call in cur.execute.call_args_list if "RENAME TABLE" in call.args[0]
        ]
        assert len(rename_sqls) == 2
        assert any(
            "DROP TABLE `learning_profiles__drt_swap`" in sql
            for sql in (call.args[0] for call in cur.execute.call_args_list)
        )

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_finalize_noop_when_no_swap_in_progress(self, mock_connect: MagicMock) -> None:
        dest = MySQLDestination()
        # finalize_sync without prior swap-mode load is a safe no-op
        result = dest.finalize_sync(_config(), _options(mode="full"))
        assert result is None or result.success == 0
        # Should not have connected
        mock_connect.assert_not_called()

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_finalize_failure_still_resets_state(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn
        dest = MySQLDestination()
        opts = _options(mode="replace", replace_strategy="swap")
        dest.load(
            [{"user_id": 1, "company_id": 5, "score": 0.95}],
            _config(),
            opts,
        )

        def execute_side_effect(sql: str, *args: Any) -> None:
            del args
            if "RENAME TABLE" in sql:
                raise Exception("rename boom")

        cur.execute.side_effect = execute_side_effect

        with pytest.raises(Exception, match="rename boom"):
            dest.finalize_sync(_config(), opts)

        assert dest._swap_shadow_created is False
        assert dest._swap_table is None

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_creates_shadow_only_once_across_batches(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        dest = MySQLDestination()
        dest.load(
            [{"user_id": 1, "company_id": 5, "score": 0.5}],
            _config(),
            _options(mode="replace", replace_strategy="swap"),
        )
        dest.load(
            [{"user_id": 2, "company_id": 5, "score": 0.9}],
            _config(),
            _options(mode="replace", replace_strategy="swap"),
        )

        sqls = [c[0][0] for c in cur.execute.call_args_list]
        create_count = sum(1 for s in sqls if "CREATE TABLE" in s and " LIKE " in s)
        assert create_count == 1

    @patch("drt.destinations.mysql.MySQLDestination._connect")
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

        insert_call_count = {"n": 0}

        def execute_side_effect(sql: str, *args: Any) -> None:
            if sql.startswith("INSERT INTO"):
                insert_call_count["n"] += 1
                if insert_call_count["n"] == 2:
                    raise Exception("data too long for column")
            return None

        cur.execute.side_effect = execute_side_effect

        dest = MySQLDestination()
        result = dest.load(
            [
                {"user_id": 1, "company_id": 5, "score": 0.5},
                {"user_id": 2, "company_id": 5, "score": 0.9},
            ],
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
        conn.rollback.assert_called()
        sqls = [c[0][0] for c in cur.execute.call_args_list]
        drops = [s for s in sqls if "DROP TABLE IF EXISTS" in s and "__drt_swap" in s]
        assert len(drops) >= 2
        # State reset → finalize_sync must be a no-op
        finalize_result = dest.finalize_sync(
            _config(), _options(mode="replace", replace_strategy="swap")
        )
        assert finalize_result is None
        sqls_after = [c[0][0] for c in cur.execute.call_args_list]
        assert not any("RENAME TABLE" in s for s in sqls_after)

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_skip_savepoint_recovery_failure_preserves_earlier_batch(
        self, mock_connect: MagicMock
    ) -> None:
        """#1139 round 4: a sync's batches all reuse the same shadow table
        across separate load() calls. If a LATER batch hits a savepoint-
        recovery failure (a MySQL deadlock rolling back the whole
        transaction), dropping the shadow would silently discard an
        EARLIER batch's already-committed rows too -- the next batch would
        then build a fresh, much smaller shadow that finalize_sync swaps
        in as if it were the whole dataset. The shadow must survive when
        it already held prior batches' work.
        """
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn
        dest = MySQLDestination()
        opts = _options(mode="replace", replace_strategy="swap", on_error="skip")

        batch1 = dest.load([{"user_id": 1, "company_id": 5, "score": 0.5}], _config(), opts)
        assert batch1.success == 1
        assert dest._swap_shadow_created is True

        def execute_side_effect(sql: str, *args: Any) -> None:
            if args and args[0] == [2, 5, 0.9]:
                raise Exception("Deadlock found when trying to get lock")
            if sql.startswith("ROLLBACK TO SAVEPOINT"):
                raise Exception("savepoint does not exist")

        cur.execute.side_effect = execute_side_effect
        drop_calls_before = sum(
            1 for c in cur.execute.call_args_list if "DROP TABLE IF EXISTS" in c[0][0]
        )
        batch2 = dest.load([{"user_id": 2, "company_id": 5, "score": 0.9}], _config(), opts)
        assert batch2.success == 0
        assert batch2.failed == 1
        drop_calls_after = sum(
            1 for c in cur.execute.call_args_list if "DROP TABLE IF EXISTS" in c[0][0]
        )
        assert drop_calls_after == drop_calls_before
        assert dest._swap_shadow_created is True
        assert dest._swap_table is not None

        cur.execute.side_effect = None
        create_calls_before = sum(
            1 for c in cur.execute.call_args_list if c[0][0].startswith("CREATE TABLE")
        )
        batch3 = dest.load([{"user_id": 3, "company_id": 5, "score": 1.5}], _config(), opts)
        assert batch3.success == 1
        create_calls_after = sum(
            1 for c in cur.execute.call_args_list if c[0][0].startswith("CREATE TABLE")
        )
        assert create_calls_after == create_calls_before

    @patch("drt.destinations.mysql.MySQLDestination._connect")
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
        dest = MySQLDestination()
        opts = _options(mode="replace", replace_strategy="swap", on_error="fail")

        batch1 = dest.load([{"user_id": 1, "company_id": 5, "score": 0.5}], _config(), opts)
        assert batch1.success == 1
        assert dest._swap_shadow_created is True

        def execute_side_effect(sql: str, *args: Any) -> None:
            if args and args[0] == [2, 5, 0.9]:
                raise Exception("data too long for column")

        cur.execute.side_effect = execute_side_effect
        batch2 = dest.load([{"user_id": 2, "company_id": 5, "score": 0.9}], _config(), opts)
        assert batch2.success == 0
        assert batch2.failed == 1
        assert dest._swap_shadow_created is False
        assert dest._swap_table is None

        finalize_result = dest.finalize_sync(
            _config(), _options(mode="replace", replace_strategy="swap")
        )
        assert finalize_result is None
        sqls_after = [c[0][0] for c in cur.execute.call_args_list]
        assert not any("RENAME TABLE" in s for s in sqls_after)


# ---------------------------------------------------------------------------
# Replace mode — swap strategy + json_columns interaction (#448)
# ---------------------------------------------------------------------------


class TestMySQLReplaceSwapJsonColumns:
    """Swap mode must honor json_columns the same way truncate mode does.

    Discovered post-rebase of #435 onto #382 — the two features were
    developed in parallel and _load_replace_swap was missing the
    json_columns plumbing that _load_replace already had.
    """

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_serializes_dict_in_listed_json_column(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        cur = conn.cursor()
        mock_connect.return_value = conn

        records = [
            {
                "user_id": 1,
                "company_id": 5,
                "score": 0.9,
                "profile": {"lang": "ja"},
            }
        ]
        config = _config(json_columns=["profile"])

        MySQLDestination().load(
            records,
            config,
            _options(mode="replace", replace_strategy="swap"),
        )

        insert_calls = [
            c
            for c in cur.execute.call_args_list
            if "INSERT INTO" in c[0][0] and "__drt_swap" in c[0][0]
        ]
        assert insert_calls, "expected at least one INSERT into shadow table"
        bound_values = insert_calls[0][0][1]
        # dict value must be JSON-serialized to a string
        assert '{"lang": "ja"}' in bound_values

    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_swap_rejects_dict_in_unlisted_column(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        records = [
            {
                "user_id": 1,
                "company_id": 5,
                "score": 0.5,
                "extra": {"unexpected": "dict"},
            }
        ]
        config = _config(json_columns=["profile"])  # 'extra' not listed

        result = MySQLDestination().load(
            records,
            config,
            _options(mode="replace", replace_strategy="swap"),
        )

        assert result.failed == 1
        assert "not listed in json_columns" in result.row_errors[0].error_message


class TestMySQLConnection:
    @patch("drt.destinations.mysql.MySQLDestination._connect")
    def test_test_connection_success(self, mock_connect: MagicMock) -> None:
        conn = _fake_connection()
        mock_connect.return_value = conn

        dest = MySQLDestination()
        dest.test_connection(_config())

        mock_connect.assert_called_once()
        # Verify SELECT 1 was called
        cur = conn.cursor()
        assert any("SELECT 1" in str(call.args[0]) for call in cur.execute.call_args_list)


# ---------------------------------------------------------------------------
# Dialect hooks (#719)
# ---------------------------------------------------------------------------


SOME_MYSQL_CONFIG = _config()


def test_mysql_dialect_connect_delegates_to_connect(monkeypatch: Any) -> None:
    calls: dict[str, Any] = {}

    def _fake_connect(cfg: Any, **kwargs: Any) -> str:
        calls["cfg"] = cfg
        calls["kwargs"] = kwargs
        return "CONN"

    monkeypatch.setattr(MySQLDestination, "_connect", staticmethod(_fake_connect))
    d = MySQLDestination()
    assert d._dialect_connect(SOME_MYSQL_CONFIG, {"sync": "users"}) == "CONN"
    assert calls["cfg"] is SOME_MYSQL_CONFIG
    assert calls["kwargs"] == {"query_tags": {"sync": "users"}}


def test_mysql_qualify_ident_delegates_to_quote_ident() -> None:
    d = MySQLDestination()
    assert d._qualify_ident("mydb.scores") == MySQLDestination._quote_ident("mydb.scores")


def test_mysql_declares_match_policy_capability() -> None:
    destination = MySQLDestination()
    assert isinstance(destination, MatchPolicyCapable)
    assert destination.supported_match_policies() == frozenset(
        {"upsert", "update_only", "create_only"}
    )
