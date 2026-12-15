"""Unit tests for ClickHouse destination.

Uses a mock clickhouse-connect client — no real database required.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from drt.config.models import ClickHouseDestinationConfig, SyncOptions
from drt.destinations.clickhouse import ClickHouseDestination
from drt.sources.base import HookExecutionStatement, SqlHookExecutionError

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _options(**kwargs: Any) -> SyncOptions:
    return SyncOptions(**kwargs)


def _config(**overrides: Any) -> ClickHouseDestinationConfig:
    defaults: dict[str, Any] = {
        "type": "clickhouse",
        "host": "localhost",
        "database": "default",
        "user": "default",
        "password": "",
        "table": "analytics_scores",
    }
    defaults.update(overrides)
    return ClickHouseDestinationConfig(**defaults)


def _fake_client() -> MagicMock:
    client = MagicMock()
    return client


# ---------------------------------------------------------------------------
# Config validation
# ---------------------------------------------------------------------------


class TestClickHouseDestinationConfig:
    def test_valid_config(self) -> None:
        config = _config()
        assert config.table == "analytics_scores"
        assert config.upsert_key is None
        assert config.port == 8123

    def test_upsert_key_optional(self) -> None:
        config = _config(upsert_key=["id", "ts"])
        assert config.upsert_key == ["id", "ts"]

    def test_host_env_instead_of_host(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("CH_HOST", "ch.example.com")
        config = _config(host=None, host_env="CH_HOST")
        assert config.host_env == "CH_HOST"

    def test_missing_host_and_host_env_raises(self) -> None:
        with pytest.raises(ValueError, match="host"):
            _config(host=None, host_env=None)

    def test_missing_database_and_database_env_raises(self) -> None:
        with pytest.raises(ValueError, match="database"):
            _config(database=None, database_env=None)

    def test_connection_string_env_skips_validation(self) -> None:
        config = _config(
            host=None,
            host_env=None,
            database=None,
            database_env=None,
            connection_string_env="CH_DSN",
        )
        assert config.connection_string_env == "CH_DSN"

    def test_default_port(self) -> None:
        config = _config()
        assert config.port == 8123

    def test_custom_port(self) -> None:
        config = _config(port=9000)
        assert config.port == 9000

    def test_secure_default_false(self) -> None:
        config = _config()
        assert config.secure is False


class TestClickHouseDestinationHooks:
    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_executes_tagged_statement_with_server_timeout(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        outcomes = ClickHouseDestination().execute_hook(
            [HookExecutionStatement("INSERT INTO audit VALUES (1)", 3.5)],
            _config(),
            {"phase": "post_load"},
            {"sync": "users"},
        )

        assert outcomes[0].status == "success"
        client.command.assert_called_once_with(
            "/* drt sync=users hook_phase=post_load */\nINSERT INTO audit VALUES (1)",
            settings={
                "max_execution_time": 3,
                "mutations_sync": 1,
                "log_comment": "/* drt sync=users hook_phase=post_load */",
            },
        )
        client.close.assert_called_once_with()

    @pytest.mark.parametrize(
        "tags",
        [
            {"bad*/key": "safe"},
            {"bad\nkey": "safe"},
            {"bad;key": "safe"},
            {"bad\"key": "safe"},
            {"safe": "bad*/value\n;\""},
        ],
    )
    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_sanitizes_unsafe_tag_keys_and_values_before_comment_guard(
        self, mock_connect: MagicMock, tags: dict[str, str]
    ) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        ClickHouseDestination().execute_hook(
            [HookExecutionStatement("SELECT 1", 3.5)],
            _config(),
            {"phase": "post_load"},
            tags,
        )

        sql = client.command.call_args.args[0]
        log_comment = client.command.call_args.kwargs["settings"]["log_comment"]
        for rendered in (sql, log_comment):
            comment = rendered.split("\n", 1)[0]
            assert comment.count("*/") == 1
            assert not any(character in comment for character in (";", "\r", "\n", "'", '"'))

    @pytest.mark.parametrize("sql", ["SELECT 1;", "SELECT 1; SELECT 2", "SELECT ';'"])
    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_rejects_semicolons_before_sending_command(
        self, mock_connect: MagicMock, sql: str
    ) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        with pytest.raises(SqlHookExecutionError) as raised:
            ClickHouseDestination().execute_hook(
                [HookExecutionStatement(sql, 3.5)],
                _config(),
                {"phase": "post_load"},
                None,
            )

        assert raised.value.outcome.error_code == "hook_statement_not_allowed"
        client.command.assert_not_called()
        client.close.assert_called_once_with()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_rejects_a_semicolon_added_to_the_final_tagged_statement(
        self, mock_connect: MagicMock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = _fake_client()
        mock_connect.return_value = client
        monkeypatch.setattr(
            "drt.sources.hooks.hook_sql",
            lambda _sql, _phase, _query_tags: "/* drt unsafe */\nSELECT 1; SELECT 2",
        )

        with pytest.raises(SqlHookExecutionError) as raised:
            ClickHouseDestination().execute_hook(
                [HookExecutionStatement("SELECT 1", 3.5)],
                _config(),
                {"phase": "post_load"},
                {"sync": "users"},
            )

        assert raised.value.outcome.error_code == "hook_statement_not_allowed"
        client.command.assert_not_called()

    @pytest.mark.parametrize("timeout_marker", [(159, None), (None, "TIMEOUT_EXCEEDED")])
    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_maps_server_timeout_to_stable_timeout_outcome(
        self, mock_connect: MagicMock, timeout_marker: tuple[int | None, str | None]
    ) -> None:
        client = _fake_client()
        timeout = RuntimeError("query timed out")
        timeout.code = timeout_marker[0]  # type: ignore[attr-defined]
        timeout.name = timeout_marker[1]  # type: ignore[attr-defined]
        client.command.side_effect = timeout
        mock_connect.return_value = client

        with pytest.raises(SqlHookExecutionError) as raised:
            ClickHouseDestination().execute_hook(
                [HookExecutionStatement("SELECT sleep(2)", 1.0)],
                _config(),
                {"phase": "post_load"},
                None,
            )

        assert raised.value.outcome.status == "timeout"
        assert raised.value.outcome.error_code == "hook_timed_out"
        client.close.assert_called_once_with()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_reduces_server_error_without_leaking_driver_text(
        self, mock_connect: MagicMock
    ) -> None:
        client = _fake_client()
        client.command.side_effect = RuntimeError("server rejected secret_hook_value")
        mock_connect.return_value = client

        with pytest.raises(SqlHookExecutionError) as raised:
            ClickHouseDestination().execute_hook(
                [HookExecutionStatement("SELECT secret_hook_value", 1.0)],
                _config(),
                {"phase": "post_load"},
                None,
            )

        assert raised.value.outcome.status == "failed"
        assert raised.value.outcome.error_code == "RuntimeError"
        assert "secret_hook_value" not in str(raised.value)


# ---------------------------------------------------------------------------
# Load behavior
# ---------------------------------------------------------------------------


class TestClickHouseDestinationLoad:
    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_success_insert(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        records = [
            {"id": 1, "score": 0.95, "updated_at": "2026-03-31"},
            {"id": 2, "score": 0.80, "updated_at": "2026-03-31"},
        ]
        result = ClickHouseDestination().load(records, _config(), _options())

        assert result.success == 2
        assert result.failed == 0
        client.insert.assert_called_once()
        call = client.insert.call_args
        assert call.args == (
            "`analytics_scores`",
            [
                [1, 0.95, "2026-03-31"],
                [2, 0.80, "2026-03-31"],
            ],
        )
        assert call.kwargs["column_names"] == ["id", "score", "updated_at"]
        assert set(call.kwargs["settings"]) == {"insert_deduplication_token"}
        client.close.assert_called_once()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_heterogeneous_batch_does_not_drop_a_field_appearing_in_a_later_record(
        self, mock_connect: MagicMock
    ) -> None:
        """#1091: a field absent from the first record but present in a
        later one used to be silently dropped for the whole batch (columns
        derived from records[0] alone). Dispatches one insert() per
        contiguous key-signature run, each with exactly that run's own
        columns — not a batch-wide union, which would bind an explicit
        None (overriding any column DEFAULT) for the run lacking the field
        (caught in Codex review on #1135)."""
        client = _fake_client()
        mock_connect.return_value = client

        records = [
            {"id": 1, "score": 0.95},
            {"id": 2, "score": 0.80, "note": "flagged"},
        ]
        result = ClickHouseDestination().load(records, _config(), _options())

        assert result.success == 2
        assert result.failed == 0
        assert client.insert.call_count == 2
        first, second = client.insert.call_args_list
        assert first.kwargs["column_names"] == ["id", "score"]
        assert first.args[1] == [[1, 0.95]]
        assert second.kwargs["column_names"] == ["id", "score", "note"]
        assert second.args[1] == [[2, 0.80, "flagged"]]

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_insert_batches_by_sync_batch_size(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        records = [{"id": i} for i in range(250)]
        result = ClickHouseDestination().load(records, _config(), _options(batch_size=100))

        assert result.success == 250
        assert client.insert.call_count == 3
        assert [len(call.args[1]) for call in client.insert.call_args_list] == [
            100,
            100,
            50,
        ]

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_ambiguous_batch_failure_retries_with_same_token(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        client.insert.side_effect = [Exception("response lost"), None]
        mock_connect.return_value = client

        records = [{"id": 1}, {"id": 2}]
        result = ClickHouseDestination().load(records, _config(), _options())

        assert result.success == 2
        assert result.failed == 0
        assert result.row_errors == []
        assert client.insert.call_count == 2
        first, retry = client.insert.call_args_list
        assert first.args[1] == [[1], [2]]
        assert retry.args[1] == [[1], [2]]
        assert first.kwargs["settings"] == retry.kwargs["settings"]
        assert set(first.kwargs["settings"]) == {"insert_deduplication_token"}

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_empty_records(self, mock_connect: MagicMock) -> None:
        result = ClickHouseDestination().load([], _config(), _options())
        assert result.success == 0
        assert result.failed == 0
        mock_connect.assert_not_called()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_query_tags_prepend_a_comment_on_the_truncate(self, mock_connect: MagicMock) -> None:
        """#768 — client.insert() (the main row-write path) has no SQL to
        tag, but client.command() (TRUNCATE/DDL/mutations) does."""
        client = _fake_client()
        mock_connect.return_value = client

        options = _options(mode="replace")
        options._query_tags = {"sync": "s", "run_id": "r"}
        ClickHouseDestination().load([{"id": 1, "score": 0.95}], _config(), options)

        command_sql = client.command.call_args.args[0]
        assert command_sql.startswith("/* drt sync=s run_id=r */\n")
        assert "TRUNCATE TABLE" in command_sql

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_row_error_on_error_skip(self, mock_connect: MagicMock) -> None:
        client = _fake_client()

        def insert_with_one_bad_record(_table: str, rows: list[list[Any]], **_kwargs: Any) -> None:
            ids = [row[0] for row in rows]
            if ids == [3, 4]:
                raise Exception("batch rejected")
            if ids == [4]:
                raise Exception("type mismatch")

        client.insert.side_effect = insert_with_one_bad_record
        mock_connect.return_value = client

        records = [
            {"id": 1, "score": 0.1},
            {"id": 2, "score": 0.2},
            {"id": 3, "score": 0.3},
            {"id": 4, "score": "bad"},
            {"id": 5, "score": 0.5},
        ]
        result = ClickHouseDestination().load(
            records,
            _config(),
            _options(on_error="skip", batch_size=2),
        )

        assert result.failed == 1
        assert result.success == 4
        assert len(result.row_errors) == 1
        assert result.row_errors[0].batch_index == 3
        assert result.row_errors[0].record_preview == '{"id": 4, "score": "bad"}'
        assert result.row_errors[0].http_status is None
        assert result.row_errors[0].error_message == "type mismatch"
        assert [call.args[1] for call in client.insert.call_args_list] == [
            [[1, 0.1], [2, 0.2]],
            [[3, 0.3], [4, "bad"]],
            [[3, 0.3], [4, "bad"]],
            [[3, 0.3]],
            [[4, "bad"]],
            [[5, 0.5]],
        ]

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_row_error_on_error_fail(self, mock_connect: MagicMock) -> None:
        client = _fake_client()

        def fail_during_batch_fallback(_table: str, rows: list[list[Any]], **_kwargs: Any) -> None:
            if len(rows) > 1:
                raise Exception("batch rejected")
            if rows[0][0] == 2:
                raise Exception("connection lost")

        client.insert.side_effect = fail_during_batch_fallback
        mock_connect.return_value = client

        records = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9},
            {"id": 3, "score": 0.7},
            {"id": 4, "score": 0.6},
        ]
        result = ClickHouseDestination().load(
            records,
            _config(),
            _options(on_error="fail", batch_size=3),
        )

        assert result.failed == 1
        assert result.success == 1
        assert result.row_errors[0].batch_index == 1
        # Two batch attempts, row 0 success, row 1 failure; rows 2+ untouched.
        assert [call.args[1] for call in client.insert.call_args_list] == [
            [[1, 0.5], [2, 0.9], [3, 0.7]],
            [[1, 0.5], [2, 0.9], [3, 0.7]],
            [[1, 0.5]],
            [[2, 0.9]],
        ]

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_connection_closed_on_success(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        ClickHouseDestination().load([{"id": 1, "score": 0.5}], _config(), _options())
        client.close.assert_called_once()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_connection_closed_on_error(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        client.insert.side_effect = Exception("fail")
        mock_connect.return_value = client

        ClickHouseDestination().load(
            [{"id": 1, "score": 0.5}], _config(), _options(on_error="fail")
        )
        client.close.assert_called_once()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_insert_passes_correct_columns(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        records = [{"id": 1, "name": "test", "value": 42}]
        ClickHouseDestination().load(records, _config(), _options())

        call_args = client.insert.call_args
        assert call_args[0][0] == "`analytics_scores`"  # backtick-quoted (#512)
        assert call_args[1]["column_names"] == ["id", "name", "value"]

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_row_error_preview_truncated(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        client.insert.side_effect = Exception("fail")
        mock_connect.return_value = client

        big_record = {"id": 1, "data": "x" * 500}
        result = ClickHouseDestination().load([big_record], _config(), _options(on_error="skip"))

        assert len(result.row_errors[0].record_preview) <= 200


# ---------------------------------------------------------------------------
# Replace mode
# ---------------------------------------------------------------------------


class TestClickHouseReplaceMode:
    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_replace_truncates_then_inserts(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        records = [
            {"id": 1, "score": 0.95},
            {"id": 2, "score": 0.80},
        ]
        dest = ClickHouseDestination()
        result = dest.load(records, _config(), _options(mode="replace"))

        assert result.success == 2
        assert result.failed == 0
        client.command.assert_called_once_with("TRUNCATE TABLE `analytics_scores`")
        assert client.insert.call_count == 1

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_replace_truncates_only_once_across_batches(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        dest = ClickHouseDestination()
        dest.load([{"id": 1, "score": 0.5}], _config(), _options(mode="replace"))
        dest.load([{"id": 2, "score": 0.9}], _config(), _options(mode="replace"))

        # TRUNCATE should be called exactly once
        client.command.assert_called_once()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_replace_no_truncate_on_normal_mode(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        dest = ClickHouseDestination()
        dest.load([{"id": 1, "score": 0.5}], _config(), _options(mode="full"))

        client.command.assert_not_called()


# ---------------------------------------------------------------------------
# Replace mode — swap strategy
# ---------------------------------------------------------------------------


class TestClickHouseReplaceSwap:
    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_swap_creates_shadow_via_create_table_as(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client
        records = [
            {"id": 1, "score": 0.95},
            {"id": 2, "score": 0.80},
        ]

        dest = ClickHouseDestination()
        dest.load(records, _config(), _options(mode="replace", replace_strategy="swap"))

        commands = [c[0][0] for c in client.command.call_args_list]
        assert any("DROP TABLE IF EXISTS" in s and "__drt_swap" in s for s in commands)
        assert any("CREATE TABLE" in s and "__drt_swap" in s and " AS " in s for s in commands)
        # Insert goes to shadow, not the original table, backtick-quoted (#512)
        assert client.insert.call_count == 1
        assert client.insert.call_args[0][0] == "`analytics_scores__drt_swap`"
        assert client.insert.call_args[0][1] == [[1, 0.95], [2, 0.80]]
        assert client.insert.call_args[1]["column_names"] == ["id", "score"]
        assert set(client.insert.call_args[1]["settings"]) == {"insert_deduplication_token"}
        # No EXCHANGE TABLES yet — that happens in finalize_sync
        assert not any("EXCHANGE TABLES" in s for s in commands)

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_swap_finalize_uses_exchange_tables(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        dest = ClickHouseDestination()
        dest.load(
            [{"id": 1, "score": 0.95}],
            _config(),
            _options(mode="replace", replace_strategy="swap"),
        )
        dest.finalize_sync(_config(), _options(mode="replace", replace_strategy="swap"))

        commands = [c[0][0] for c in client.command.call_args_list]
        # EXCHANGE TABLES original AND shadow
        exchange_sqls = [s for s in commands if "EXCHANGE TABLES" in s and "__drt_swap" in s]
        assert len(exchange_sqls) >= 1
        # Drop the (now-old) shadow table after exchange
        drop_after_exchange = [
            s
            for s in commands
            if s.startswith("DROP TABLE") and "IF EXISTS" not in s and "__drt_swap" in s
        ]
        assert len(drop_after_exchange) >= 1

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_swap_finalize_noop_when_no_swap_in_progress(self, mock_connect: MagicMock) -> None:
        dest = ClickHouseDestination()
        result = dest.finalize_sync(_config(), _options(mode="full"))
        assert result is None
        mock_connect.assert_not_called()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_swap_creates_shadow_only_once_across_batches(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        dest = ClickHouseDestination()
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

        commands = [c[0][0] for c in client.command.call_args_list]
        create_count = sum(
            1 for s in commands if s.startswith("CREATE TABLE") and "__drt_swap" in s
        )
        assert create_count == 1

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_swap_on_error_fail_drops_shadow_and_resets_state(
        self, mock_connect: MagicMock
    ) -> None:
        """Mid-batch failure with on_error=fail must drop shadow + reset state
        so finalize_sync cannot EXCHANGE partial data into the live table.
        """
        client = _fake_client()
        # Reject both batch attempts, then succeed on row 1 and fail on row 2.
        client.insert.side_effect = [
            Exception("batch rejected"),
            Exception("batch rejected"),
            None,
            Exception("type mismatch in row 2"),
        ]
        mock_connect.return_value = client

        dest = ClickHouseDestination()
        result = dest.load(
            [{"id": 1, "score": 0.5}, {"id": 2, "score": "NaN"}],
            _config(),
            _options(mode="replace", replace_strategy="swap", on_error="fail"),
        )

        # Failure tracked
        assert result.failed == 1
        # Shadow was dropped on hard fail (DROP IF EXISTS issued AFTER the create)
        commands = [c[0][0] for c in client.command.call_args_list]
        drop_after_create = [
            s for s in commands if "DROP TABLE IF EXISTS" in s and "__drt_swap" in s
        ]
        assert len(drop_after_create) >= 2  # one before CREATE, one on failure
        # State reset → finalize_sync must be a no-op
        finalize_result = dest.finalize_sync(
            _config(), _options(mode="replace", replace_strategy="swap")
        )
        assert finalize_result is None
        # Critically: no EXCHANGE TABLES was issued
        assert not any("EXCHANGE TABLES" in s for s in commands)

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_swap_on_error_fail_resets_state_even_if_drop_fails(
        self, mock_connect: MagicMock
    ) -> None:
        """If the cleanup DROP itself fails, state must still be reset
        (orphan shadow is acceptable and tracked by #433; partial-data
        EXCHANGE is not).
        """
        client = _fake_client()
        client.insert.side_effect = Exception("insert failed")

        # Make the cleanup DROP itself raise — the initial DROP IF EXISTS at
        # shadow setup must succeed; only the cleanup one fails.
        drop_call_count = {"n": 0}

        def command_side_effect(sql: str) -> None:
            if "DROP TABLE IF EXISTS" in sql:
                drop_call_count["n"] += 1
                if drop_call_count["n"] >= 2:
                    raise Exception("cluster busy")
            return None

        client.command.side_effect = command_side_effect
        mock_connect.return_value = client

        dest = ClickHouseDestination()
        with pytest.raises(Exception, match="cluster busy"):
            dest.load(
                [{"id": 1, "score": 0.5}],
                _config(),
                _options(mode="replace", replace_strategy="swap", on_error="fail"),
            )

        # Even though DROP raised, state must be reset (try/finally)
        finalize_result = dest.finalize_sync(
            _config(), _options(mode="replace", replace_strategy="swap")
        )
        assert finalize_result is None


class TestClickHouseConnection:
    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_test_connection_success(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        dest = ClickHouseDestination()
        dest.test_connection(_config())

        mock_connect.assert_called_once()
        # ClickHouse uses client.command("SELECT 1")
        client.command.assert_called_once_with("SELECT 1")


# ---------------------------------------------------------------------------
# Identifier quoting — schema-qualified table names (#512)
# ---------------------------------------------------------------------------


class TestClickHouseIdentifierQuoting:
    """All SQL command paths must backtick-quote (possibly db-qualified)
    table identifiers via ``_quote_ident`` so reserved words / mixed case /
    ``db.table`` names render as valid ClickHouse references (#512).
    """

    def test_quote_ident_plain_and_qualified(self) -> None:
        assert ClickHouseDestination._quote_ident("scores") == "`scores`"
        assert ClickHouseDestination._quote_ident("db.scores") == "`db`.`scores`"

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_replace_truncate_quotes_qualified_table(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        dest = ClickHouseDestination()
        dest.load(
            [{"id": 1, "score": 0.5}],
            _config(table="analytics.scores"),
            _options(mode="replace"),
        )

        client.command.assert_called_once_with("TRUNCATE TABLE `analytics`.`scores`")

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_swap_quotes_qualified_table_create_and_exchange(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        dest = ClickHouseDestination()
        opts = _options(mode="replace", replace_strategy="swap")
        dest.load([{"id": 1, "score": 0.5}], _config(table="analytics.scores"), opts)
        dest.finalize_sync(_config(table="analytics.scores"), opts)

        commands = [c[0][0] for c in client.command.call_args_list]
        # CREATE clones the qualified live table into a qualified shadow
        assert any(
            "CREATE TABLE `analytics`.`scores__drt_swap` AS `analytics`.`scores`" == s
            for s in commands
        )
        # EXCHANGE references both fully-quoted qualified identifiers
        assert any(
            "EXCHANGE TABLES `analytics`.`scores` AND `analytics`.`scores__drt_swap`" == s
            for s in commands
        )
        # No path leaks an unquoted qualified identifier
        assert not any("analytics.scores" in s and "`analytics`.`scores" not in s for s in commands)

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_insert_quotes_qualified_table_non_swap(self, mock_connect: MagicMock) -> None:
        """clickhouse-connect's client.insert interpolates the table arg raw
        into ``INSERT INTO {table} ...`` (see
        clickhouse_connect/driver/insert.py), so the destination must
        pre-quote (#512).
        """
        client = _fake_client()
        mock_connect.return_value = client

        dest = ClickHouseDestination()
        dest.load(
            [{"id": 1, "score": 0.5}],
            _config(table="analytics.scores"),
            _options(),
        )

        assert client.insert.call_args[0][0] == "`analytics`.`scores`"

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_insert_quotes_qualified_shadow_under_swap(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        dest = ClickHouseDestination()
        dest.load(
            [{"id": 1, "score": 0.5}],
            _config(table="analytics.scores"),
            _options(mode="replace", replace_strategy="swap"),
        )

        assert client.insert.call_args[0][0] == "`analytics`.`scores__drt_swap`"
