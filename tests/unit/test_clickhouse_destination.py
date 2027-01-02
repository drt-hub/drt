"""Unit tests for ClickHouse destination.

Uses a mock clickhouse-connect client — no real database required.
"""

from __future__ import annotations

import uuid
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from drt.config.models import ClickHouseDestinationConfig, SyncConfig, SyncOptions
from drt.destinations.clickhouse import ClickHouseDestination

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _fixed_shadow_suffix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "drt.destinations.clickhouse.uuid.uuid4",
        lambda: uuid.UUID("a1b2c3d4-0000-0000-0000-000000000000"),
    )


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


def _query_result(rows: list[tuple[Any, ...]]) -> MagicMock:
    result = MagicMock()
    result.result_rows = rows
    return result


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

    def test_update_only_requires_a_key_at_config_validation(self) -> None:
        with pytest.raises(ValueError, match="ClickHouse.*update_only.*upsert_key"):
            SyncConfig(
                name="clickhouse_sync",
                model="select 1",
                destination=_config(),
                sync=SyncOptions(match_policy="update_only"),
            )

    def test_create_only_is_rejected_at_config_validation(self) -> None:
        with pytest.raises(ValueError, match="ClickHouse.*create_only.*eventual merges"):
            SyncConfig(
                name="clickhouse_sync",
                model="select 1",
                destination=_config(upsert_key=["id"]),
                sync=SyncOptions(match_policy="create_only"),
            )


# ---------------------------------------------------------------------------
# Load behavior
# ---------------------------------------------------------------------------


class TestClickHouseDestinationLoad:
    @pytest.mark.parametrize(
        ("on_error", "expected_command_calls", "expected_success"),
        [("skip", 2, 1), ("fail", 1, 0)],
    )
    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_update_only_records_mutation_failures(
        self,
        mock_connect: MagicMock,
        on_error: str,
        expected_command_calls: int,
        expected_success: int,
    ) -> None:
        client = _fake_client()
        client.query.side_effect = [
            _query_result([("id", "UInt64")]),
            _query_result([("1",), ("2",)]),
        ]
        client.command.side_effect = [RuntimeError("mutation failed"), None]
        mock_connect.return_value = client

        result = ClickHouseDestination().load(
            [{"id": 1, "score": 0.95}, {"id": 2, "score": 0.80}],
            _config(upsert_key=["id"]),
            _options(match_policy="update_only", on_error=on_error),
        )

        assert result.success == expected_success
        assert result.failed == 1
        assert result.row_errors[0].batch_index == 0
        assert result.row_errors[0].record_preview == '{"id": 1, "score": 0.95}'
        assert result.row_errors[0].error_message == "mutation failed"
        assert client.command.call_count == expected_command_calls

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_update_only_uses_composite_keys_and_skips_missing_rows(
        self, mock_connect: MagicMock
    ) -> None:
        client = _fake_client()
        client.query.side_effect = [
            _query_result([("account_id", "UInt64"), ("region", "String")]),
            _query_result([("1", "us")]),
        ]
        mock_connect.return_value = client

        result = ClickHouseDestination().load(
            [
                {"account_id": 1, "region": "us", "score": 0.95},
                {"account_id": 2, "region": "us", "score": 0.80},
            ],
            _config(upsert_key=["account_id", "region"]),
            _options(match_policy="update_only"),
        )

        assert result.success == 1
        assert result.skipped == 1
        assert result.skipped_no_match == 1
        query = client.query.call_args
        assert "Array(Tuple(String, String))" in query.args[0]
        assert set(query.kwargs["parameters"]["keys"]) == {("1", "us"), ("2", "us")}
        command = client.command.call_args
        assert "WHERE `account_id` = %(key_0)s AND `region` = %(key_1)s" in command.args[0]
        assert command.kwargs["parameters"] == {
            "value_0": 0.95,
            "key_0": 1,
            "key_1": "us",
        }

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_update_only_rejects_missing_upsert_key_at_load(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        with pytest.raises(ValueError, match="update_only requires destination.upsert_key"):
            ClickHouseDestination().load(
                [{"id": 1, "score": 0.95}],
                _config(),
                _options(match_policy="update_only"),
            )

        client.query.assert_not_called()
        client.command.assert_not_called()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_update_only_rejects_key_only_records(self, mock_connect: MagicMock) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        with pytest.raises(
            ValueError,
            match="update_only needs at least one non-key column to update",
        ):
            ClickHouseDestination().load(
                [{"id": 1}],
                _config(upsert_key=["id"]),
                _options(match_policy="update_only"),
            )

        client.query.assert_not_called()
        client.command.assert_not_called()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_update_only_validates_every_record_before_existence_probe(
        self, mock_connect: MagicMock
    ) -> None:
        client = _fake_client()
        mock_connect.return_value = client

        with pytest.raises(ValueError, match=r"upsert_key column\(s\) missing by record"):
            ClickHouseDestination().load(
                [{"id": 1, "score": 0.95}, {"score": 0.80}],
                _config(upsert_key=["id"]),
                _options(match_policy="update_only"),
            )

        client.query.assert_not_called()
        client.command.assert_not_called()

    @pytest.mark.parametrize(
        ("clickhouse_type", "value", "expected_python_type"),
        [("UInt64", "1", "int"), ("String", 1, "str")],
    )
    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_update_only_rejects_key_values_with_wrong_python_type(
        self,
        mock_connect: MagicMock,
        clickhouse_type: str,
        value: Any,
        expected_python_type: str,
    ) -> None:
        client = _fake_client()
        client.query.side_effect = [_query_result([("id", clickhouse_type)])]
        mock_connect.return_value = client

        with pytest.raises(ValueError, match=f"must be a Python {expected_python_type}"):
            ClickHouseDestination().load(
                [{"id": value, "score": 0.95}],
                _config(upsert_key=["id"]),
                _options(match_policy="update_only"),
            )

        assert client.query.call_count == 1
        client.command.assert_not_called()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_update_only_rejects_unsupported_key_type_before_existence_probe(
        self, mock_connect: MagicMock
    ) -> None:
        client = _fake_client()
        client.query.side_effect = [_query_result([("id", "DateTime")])]
        mock_connect.return_value = client

        with pytest.raises(ValueError, match="only supports integer or String"):
            ClickHouseDestination().load(
                [{"id": "2026-01-01 00:00:00", "score": 0.95}],
                _config(upsert_key=["id"]),
                _options(match_policy="update_only"),
            )

        assert client.query.call_count == 1
        client.command.assert_not_called()

    @patch("drt.destinations.clickhouse.ClickHouseDestination._connect")
    def test_update_only_declares_capability_and_mutates_existing_keys(
        self, mock_connect: MagicMock
    ) -> None:
        client = _fake_client()
        client.query.side_effect = [
            _query_result([("id", "Nullable(LowCardinality(UInt64))")]),
            _query_result([("1",)]),
        ]
        mock_connect.return_value = client

        result = ClickHouseDestination().load(
            [{"id": 1, "score": 0.95}, {"id": 2, "score": 0.80}],
            _config(upsert_key=["id"]),
            _options(match_policy="update_only"),
        )

        assert ClickHouseDestination().supported_match_policies() == frozenset(
            {"upsert", "update_only"}
        )
        assert result.success == 1
        assert result.skipped == 1
        assert result.skipped_no_match == 1
        client.insert.assert_not_called()
        client.command.assert_called_once()
        statement = client.command.call_args.args[0]
        assert "ALTER TABLE `analytics_scores` UPDATE `score` = %(value_0)s" in statement
        assert "WHERE `id` = %(key_0)s" in statement
        assert client.command.call_args.kwargs["settings"] == {"mutations_sync": 1}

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
    def test_reset_write_state_keeps_swap_shadow_for_orphan_cleanup(
        self, mock_connect: MagicMock
    ) -> None:
        dest = ClickHouseDestination()
        dest._swap_shadow_created = True
        dest._swap_table = "analytics_scores"

        dest.reset_write_state(_config(), _options(mode="replace", replace_strategy="swap"))

        mock_connect.assert_not_called()
        assert dest._swap_shadow_created is False
        assert dest._swap_table is None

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
        # A table that already has this name is not ours to drop.
        assert not any("DROP TABLE" in s for s in commands)
        assert any("CREATE TABLE" in s and "__drt_swap" in s and " AS " in s for s in commands)
        # Insert goes to shadow, not the original table, backtick-quoted (#512)
        assert client.insert.call_count == 1
        assert client.insert.call_args[0][0] == "`analytics_scores__drt_swap_a1b2c3d400000000`"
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
        assert len(drop_after_create) == 1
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

        def command_side_effect(sql: str) -> None:
            if "DROP TABLE IF EXISTS" in sql:
                raise Exception("cluster busy")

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

    def test_query_tags_do_not_set_log_comment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        fake_module = MagicMock()
        monkeypatch.setitem(__import__("sys").modules, "clickhouse_connect", fake_module)

        ClickHouseDestination._connect(_config(), query_tags={"sync": "s"})

        assert "settings" not in fake_module.get_client.call_args.kwargs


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
            "CREATE TABLE `analytics`.`scores__drt_swap_a1b2c3d400000000` AS `analytics`.`scores`"
            == s
            for s in commands
        )
        # EXCHANGE references both fully-quoted qualified identifiers
        assert any(
            "EXCHANGE TABLES `analytics`.`scores` AND "
            "`analytics`.`scores__drt_swap_a1b2c3d400000000`" == s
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

        assert client.insert.call_args[0][0] == "`analytics`.`scores__drt_swap_a1b2c3d400000000`"


def test_swap_runs_do_not_share_a_shadow(monkeypatch: pytest.MonkeyPatch) -> None:
    suffixes = iter(["11111111-0000-0000", "22222222-0000-0000"])
    monkeypatch.setattr(
        "drt.destinations.clickhouse.uuid.uuid4",
        lambda: uuid.UUID(next(suffixes) + "-0000-000000000000"),
    )
    options = SyncOptions(mode="replace", replace_strategy="swap")
    config = ClickHouseDestinationConfig(
        type="clickhouse", host="h", database="drt", table="scores"
    )
    shadows = []
    for destination in (ClickHouseDestination(), ClickHouseDestination()):
        with patch.object(ClickHouseDestination, "_connect", return_value=MagicMock()):
            destination.load([{"id": 1}], config, options)
        shadows.append(destination._swap_shadow)

    assert shadows == [
        "scores__drt_swap_1111111100000000",
        "scores__drt_swap_2222222200000000",
    ]


@pytest.mark.parametrize("drop_fails", [False, True])
def test_swap_reset_drops_the_shadow_of_an_unfinished_run(drop_fails: bool) -> None:
    options = SyncOptions(mode="replace", replace_strategy="swap")
    config = ClickHouseDestinationConfig(
        type="clickhouse", host="h", database="drt", table="scores"
    )
    destination = ClickHouseDestination()
    client = MagicMock()
    with patch.object(ClickHouseDestination, "_connect", return_value=client):
        destination.load([{"id": 1}], config, options)
        client.command.reset_mock()
        if drop_fails:
            client.command.side_effect = RuntimeError("unreachable")
        destination.reset_write_state(config, options)
        destination.reset_write_state(config, options)

    client.command.assert_called_once_with(
        "DROP TABLE IF EXISTS `scores__drt_swap_a1b2c3d400000000`"
    )
    assert destination._swap_shadow_created is False


def test_swap_failed_exchange_drops_the_shadow() -> None:
    options = SyncOptions(mode="replace", replace_strategy="swap")
    config = ClickHouseDestinationConfig(
        type="clickhouse", host="h", database="drt", table="scores"
    )
    destination = ClickHouseDestination()
    client = MagicMock()
    with patch.object(ClickHouseDestination, "_connect", return_value=client):
        destination.load([{"id": 1}], config, options)
        client.command.side_effect = [RuntimeError("exchange failed"), None]
        with pytest.raises(RuntimeError, match="exchange failed"):
            destination.finalize_sync(config, options)

    assert client.command.call_args.args[0].startswith("DROP TABLE IF EXISTS")


def test_swap_guard_error_drops_the_shadow(monkeypatch: pytest.MonkeyPatch) -> None:
    """A guard that cannot be evaluated (count timeout etc.) leaves no shadow."""
    options = SyncOptions(mode="replace", replace_strategy="swap")
    config = ClickHouseDestinationConfig(
        type="clickhouse", host="h", database="drt", table="scores"
    )
    destination = ClickHouseDestination()
    client = MagicMock()
    monkeypatch.setattr("drt.destinations.clickhouse.delete_guards_enabled", lambda _options: True)
    monkeypatch.setattr(
        destination, "_judge_swap", MagicMock(side_effect=RuntimeError("count failed"))
    )
    with patch.object(ClickHouseDestination, "_connect", return_value=client):
        destination.load([{"id": 1}], config, options)
        client.command.reset_mock()
        with pytest.raises(RuntimeError, match="count failed"):
            destination.finalize_sync(config, options)

    client.command.assert_called_once_with(
        "DROP TABLE IF EXISTS `scores__drt_swap_a1b2c3d400000000`"
    )


@pytest.mark.parametrize("table", ["scores", "analytics.scores"])
def test_swap_stops_when_leftover_shadows_pile_up(table: str) -> None:
    options = SyncOptions(mode="replace", replace_strategy="swap")
    config = ClickHouseDestinationConfig(type="clickhouse", host="h", database="drt", table=table)
    client = MagicMock()
    client.query.return_value.result_rows = [("a",), ("b",), ("c",)]
    with patch.object(ClickHouseDestination, "_connect", return_value=client):
        with pytest.raises(RuntimeError, match="3 swap shadow tables already exist"):
            ClickHouseDestination().load([{"id": 1}], config, options)

    client.command.assert_not_called()
    client.insert.assert_not_called()


def test_swap_failed_create_attempts_a_drop_and_keeps_the_error() -> None:
    options = SyncOptions(mode="replace", replace_strategy="swap")
    config = ClickHouseDestinationConfig(
        type="clickhouse", host="h", database="drt", table="scores"
    )
    client = MagicMock()
    client.command.side_effect = [RuntimeError("response lost"), RuntimeError("still down")]
    with patch.object(ClickHouseDestination, "_connect", return_value=client):
        with pytest.raises(RuntimeError, match="response lost"):
            ClickHouseDestination().load([{"id": 1}], config, options)

    assert client.command.call_args.args[0].startswith("DROP TABLE IF EXISTS")


def test_swap_warns_when_the_shadow_cannot_be_dropped(caplog: pytest.LogCaptureFixture) -> None:
    options = SyncOptions(mode="replace", replace_strategy="swap")
    config = ClickHouseDestinationConfig(
        type="clickhouse", host="h", database="drt", table="scores"
    )
    destination = ClickHouseDestination()
    client = MagicMock()
    with patch.object(ClickHouseDestination, "_connect", return_value=client):
        destination.load([{"id": 1}], config, options)
        client.command.side_effect = RuntimeError("denied")
        with pytest.raises(RuntimeError, match="denied"):
            destination.finalize_sync(config, options)

    assert "scores__drt_swap_a1b2c3d400000000" in caplog.text
