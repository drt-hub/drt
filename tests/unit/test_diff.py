"""Unit tests for the diff engine (#413).

Covers compute_diff() across:
- Queryable destinations (true add/update/delete diff)
- Non-queryable destinations (sample-only fallback)
- Mode-specific behavior (deleted only relevant for replace)
- Limit application (truncation)
- Field-level change detection in updated rows
"""

from __future__ import annotations

import importlib.util
from typing import Any, Literal
from unittest.mock import MagicMock, patch

import pytest

from drt.config.models import (
    BigQueryDestinationConfig,
    ClickHouseDestinationConfig,
    DatabricksDestinationConfig,
    DuckDBDestinationConfig,
    MySQLDestinationConfig,
    PostgresDestinationConfig,
    RestApiDestinationConfig,
    SlackDestinationConfig,
    SnowflakeDestinationConfig,
    SyncOptions,
)
from drt.destinations._mirror_state import key_hash, key_json
from drt.destinations.duckdb import DuckDBDestination
from drt.engine.diff import (
    RESET_TO_DESTINATION_DEFAULT,
    DiffResult,
    _align_case_insensitive,
    _preview_tracked_mirror_deletes,
    _resolve_key_columns,
    compute_diff,
    normalize_diff_fields,
)


def _has_psycopg2() -> bool:
    try:
        return importlib.util.find_spec("psycopg2") is not None
    except (ImportError, ValueError):
        return False


# The two read-only proofs below deliberately run the *real* query helper
# (rather than a mock) to show no write statement is issued — which means they
# need the [postgres] extra. Every other case here mocks the fetch, so only
# these two are marked.
needs_psycopg2 = pytest.mark.skipif(not _has_psycopg2(), reason="requires drt-core[postgres]")


def _pg_config(
    table: str = "users", upsert_key: list[str] | None = None
) -> PostgresDestinationConfig:
    return PostgresDestinationConfig(
        type="postgres",
        host="localhost",
        dbname="test",
        user="test",
        password="test",
        table=table,
        upsert_key=upsert_key or ["id"],
    )


def _mysql_config(
    table: str = "users", upsert_key: list[str] | None = None
) -> MySQLDestinationConfig:
    return MySQLDestinationConfig(
        type="mysql",
        host="localhost",
        dbname="test",
        user="test",
        password="test",
        table=table,
        upsert_key=upsert_key or ["id"],
    )


def _clickhouse_config(
    table: str = "users", upsert_key: list[str] | None = None
) -> ClickHouseDestinationConfig:
    return ClickHouseDestinationConfig(
        type="clickhouse",
        host="localhost",
        database="test",
        table=table,
        upsert_key=upsert_key or ["id"],
    )


def _databricks_config(
    table: str = "users", upsert_key: list[str] | None = None
) -> DatabricksDestinationConfig:
    return DatabricksDestinationConfig.model_validate(
        {
            "type": "databricks",
            "host_env": "DB_HOST",
            "http_path_env": "DB_HTTP_PATH",
            "token_env": "DB_TOKEN",
            "catalog": "main",
            "schema": "default",
            "table": table,
            "upsert_key": upsert_key or ["id"],
        }
    )


def _duckdb_config(table: str = "users") -> DuckDBDestinationConfig:
    return DuckDBDestinationConfig(
        type="duckdb",
        database="warehouse.duckdb",
        table=table,
        mode="merge",
        upsert_key=["id"],
    )


def _options(mode: str = "full") -> SyncOptions:
    return SyncOptions(mode=mode)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Non-queryable destinations: sample-mode fallback
# ---------------------------------------------------------------------------


class TestComputeDiffSampleMode:
    @pytest.mark.parametrize("value", ["-score", "!score", " , "])
    def test_diff_fields_rejects_negation_and_empty_values(self, value: str) -> None:
        with pytest.raises(ValueError, match="positive field names|at least one"):
            normalize_diff_fields(value)

    def test_diff_fields_rejects_an_empty_list(self) -> None:
        with pytest.raises(ValueError, match="at least one"):
            normalize_diff_fields([])

    def test_rest_api_returns_sample(self) -> None:
        config = RestApiDestinationConfig(type="rest_api", url="https://x", method="POST")
        records = [{"id": i, "name": f"u{i}"} for i in range(50)]

        result = compute_diff(records, config, _options(), limit=10)

        assert not result.supported
        assert result.fallback_reason
        reason = result.fallback_reason.lower()
        assert "rest_api" in reason or "comparison" in reason
        assert len(result.sample) == 10
        assert result.sample[0] == {"id": 0, "name": "u0"}
        assert result.total_source_rows == 50
        assert result.added == [] and result.updated == [] and result.deleted == []

    def test_slack_returns_sample(self) -> None:
        config = SlackDestinationConfig(
            type="slack", webhook_url="https://hook.slack.com/x", message_template="{{ row.msg }}"
        )
        records = [{"msg": f"alert {i}"} for i in range(5)]

        result = compute_diff(records, config, _options(), limit=20)

        assert not result.supported
        assert len(result.sample) == 5
        assert result.total_source_rows == 5

    def test_sample_truncated_when_records_exceed_limit(self) -> None:
        config = RestApiDestinationConfig(type="rest_api", url="https://x", method="POST")
        records = [{"id": i} for i in range(100)]

        result = compute_diff(records, config, _options(), limit=20)

        assert len(result.sample) == 20
        assert result.truncated is True
        assert result.total_source_rows == 100


def test_duckdb_read_back_failure_is_unavailable_not_no_changes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FailingConnection:
        def execute(self, *_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("secret connection details")

        def close(self) -> None:
            pass

    def fail_read(_cls: Any, _config: DuckDBDestinationConfig) -> _FailingConnection:
        return _FailingConnection()

    monkeypatch.setattr(DuckDBDestination, "_connect_read_only", classmethod(fail_read))

    result = compute_diff([{"id": 1, "name": "Ada"}], _duckdb_config(), _options())

    assert result.supported is False
    assert result.added == []
    assert result.updated == []
    assert result.deleted == []
    assert result.fallback_reason == (
        "could not read the DuckDB destination for the diff: RuntimeError"
    )
    assert "secret connection details" not in result.fallback_reason


def test_duckdb_diff_helper_edge_cases(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise defensive branches used by DuckDB's keyed diff path."""
    assert _resolve_key_columns({"id": 1}, ["id"], case_insensitive=False) == ["id"]
    with pytest.raises(ValueError, match="ambiguous"):
        _align_case_insensitive({"ID": 1, "id": 2}, {"Id": 3})

    options = SyncOptions(mode="mirror", mirror={"strategy": "tracked"})  # type: ignore[arg-type]
    config = _duckdb_config()
    with patch("drt.engine.diff.fetch_tracked_state", return_value={"bad": "{"}):
        deleted, reason, baseline = _preview_tracked_mirror_deletes(
            config, options, ["id"], {(1,)}, [{"id": 1}]
        )
    assert deleted == []
    assert reason is not None
    assert baseline is None

    monkeypatch.setattr("drt.engine.diff.fetch_tracked_state", lambda *_args: {})
    assert _preview_tracked_mirror_deletes(config, options, ["id"], {(1,)}, [{"id": 1}]) == (
        [],
        None,
        0,
    )
    monkeypatch.setattr(
        "drt.engine.diff.fetch_tracked_state",
        lambda *_args: {key_hash((2,)): key_json((2,))},
    )
    assert _preview_tracked_mirror_deletes(config, options, ["id"], {(1,)}, [{"id": 1}]) == (
        [{"id": 2}],
        None,
        1,
    )


# ---------------------------------------------------------------------------
# Queryable destinations: true diff
# ---------------------------------------------------------------------------


class TestComputeDiffQueryable:
    @pytest.mark.parametrize("config", [_pg_config(), _mysql_config()])
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_create_only_previews_repeated_missing_key_once(
        self,
        mock_fetch_keys: Any,
        config: PostgresDestinationConfig | MySQLDestinationConfig,
    ) -> None:
        """The first create makes later same-key source rows expected skips."""
        mock_fetch_keys.return_value = []

        result = compute_diff(
            [{"id": 1, "score": 0.7}, {"id": 1, "score": 0.8}],
            config,
            SyncOptions(mode="upsert", match_policy="create_only"),
            limit=20,
        )

        assert result.added == [{"id": 1, "score": 0.7}]
        assert result.updated == []

    @pytest.mark.parametrize("config", [_pg_config(), _mysql_config()])
    @pytest.mark.parametrize("policy", ["update_only", "create_only"])
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_supported_match_policy_filters_rows_the_destination_skips(
        self,
        mock_fetch_keys: Any,
        policy: Literal["update_only", "create_only"],
        config: PostgresDestinationConfig | MySQLDestinationConfig,
    ) -> None:
        """The preview uses the same existing/missing-row policy as the write."""
        mock_fetch_keys.return_value = [{"id": 1, "score": 0.5}]
        options = SyncOptions(mode="upsert", match_policy=policy)

        result = compute_diff(
            [{"id": 1, "score": 0.95}, {"id": 2, "score": 0.7}],
            config,
            options,
            limit=20,
        )

        if policy == "update_only":
            assert result.added == []
            assert [new["id"] for _, new in result.updated] == [1]
        else:
            assert [row["id"] for row in result.added] == [2]
            assert result.updated == []

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_unsupported_match_policy_capability_keeps_normal_diff_shape(
        self, mock_fetch_keys: Any
    ) -> None:
        """Only destinations declaring the capability get policy-specific filtering."""
        mock_fetch_keys.return_value = []

        result = compute_diff(
            [{"id": 1, "score": 0.7}],
            _clickhouse_config(),
            SyncOptions(mode="upsert", match_policy="update_only"),
            limit=20,
        )

        assert [row["id"] for row in result.inserted] == [1]

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_diff_fields_only_change_display_projection(self, mock_fetch_keys: Any) -> None:
        """An unlisted change still produces an update for the renderer."""
        mock_fetch_keys.return_value = [
            {"id": 1, "score": 0.5, "updated_at": "2026-12-19", "secret": "old"}
        ]

        result = compute_diff(
            [{"id": 1, "score": 0.5, "updated_at": "2026-12-20", "secret": "new"}],
            _pg_config(),
            _options("full"),
            diff_fields="id,score,updated_at",
        )

        assert result.display_fields == ["id", "score", "updated_at"]
        assert len(result.updated) == 1
        old, new = result.updated[0]
        assert old["secret"] == "old" and new["secret"] == "new"

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_unknown_diff_field_lists_columns_without_row_values(
        self, mock_fetch_keys: Any
    ) -> None:
        mock_fetch_keys.return_value = []

        with pytest.raises(ValueError, match=r"Unknown --diff-fields field\(s\)") as exc_info:
            compute_diff(
                [{"id": 42, "score": 0.5, "updated_at": "2026-12-20"}],
                _pg_config(),
                _options("full"),
                diff_fields="missing",
            )

        message = str(exc_info.value)
        assert "Available columns: id, score, updated_at" in message
        assert "42" not in message
        mock_fetch_keys.assert_not_called()

    @patch("drt.engine.diff.fetch_rows")
    def test_added_only(self, mock_fetch: Any) -> None:
        """Source has rows that destination doesn't — all added."""
        mock_fetch.return_value = []  # destination empty
        records = [{"id": 1, "score": 0.9}, {"id": 2, "score": 0.8}]

        result = compute_diff(records, _pg_config(), _options("replace"), limit=20)

        assert result.supported
        assert len(result.added) == 2
        assert result.added[0] == {"id": 1, "score": 0.9}
        assert result.updated == []
        assert result.deleted == []
        assert result.total_destination_rows == 0

    @patch("drt.engine.diff.fetch_rows")
    def test_replaced_with_field_level_diff(self, mock_fetch: Any) -> None:
        """Same key, different values — replace mode rebuilds the row."""
        mock_fetch.return_value = [
            {"id": 1, "score": 0.5, "name": "Alice"},
            {"id": 2, "score": 0.9, "name": "Bob"},
        ]
        records = [
            {"id": 1, "score": 0.95, "name": "Alice"},  # score changed
            {"id": 2, "score": 0.9, "name": "Bob"},  # unchanged → not updated
        ]

        result = compute_diff(records, _pg_config(), _options("replace"), limit=20)

        assert len(result.replaced) == 1
        old, new = result.replaced[0]
        assert old["score"] == 0.5
        assert new["score"] == 0.95
        assert result.added == []
        assert result.updated == []
        assert result.deleted == []

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_partial_update_omitted_fields_are_unchanged(self, mock_fetch_keys: Any) -> None:
        """Alternating sparse upserts preserve each record's omitted fields."""
        mock_fetch_keys.return_value = [
            {"id": 1, "score": 0.5, "note": "keep me"},
            {"id": 2, "score": 0.8, "note": "flagged"},
        ]

        result = compute_diff(
            [{"id": 1, "score": 0.5}, {"id": 2, "score": 0.8, "note": "flagged"}],
            _pg_config(),
            _options("full"),
            limit=20,
        )

        assert result.added == []
        assert result.updated == []
        assert result.replaced == []
        assert mock_fetch_keys.call_args.kwargs["columns"] == ["id", "note", "score"]
        assert (
            DiffResult.changed_fields(
                {"id": 1, "score": 0.5, "note": "keep me"}, {"id": 1, "score": 0.5}
            )
            == {}
        )

    @patch("drt.engine.diff.fetch_rows")
    def test_replace_omitted_fields_reset_to_destination_default(self, mock_fetch: Any) -> None:
        """A replace rebuild surfaces an omitted target field as a reset."""
        mock_fetch.return_value = [{"id": 1, "score": 0.5, "note": "old note"}]

        result = compute_diff([{"id": 1, "score": 0.5}], _pg_config(), _options("replace"))

        assert result.updated == []
        assert len(result.replaced) == 1
        old, new = result.replaced[0]
        assert DiffResult.changed_fields(old, new, include_removed=True) == {
            "note": ("old note", RESET_TO_DESTINATION_DEFAULT)
        }
        assert result.writes_full_row is True

    @pytest.mark.parametrize(
        "config",
        [
            _clickhouse_config(),
            DatabricksDestinationConfig(
                type="databricks",
                host_env="DATABRICKS_HOST",
                http_path_env="DATABRICKS_HTTP_PATH",
                token_env="DATABRICKS_TOKEN",
                catalog="main",
                schema="analytics",
                table="users",
                mode="insert",
                upsert_key=["id"],
            ),
        ],
        ids=["clickhouse", "databricks-insert"],
    )
    @patch("drt.engine.diff.fetch_rows")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_append_only_duplicate_key_is_an_insert(
        self, mock_fetch_keys: Any, mock_fetch: Any, config: Any
    ) -> None:
        """Append-only destinations do not compare a duplicate key as an update."""
        records = [{"id": 1, "score": 0.95}]
        mock_fetch_keys.return_value = [{"id": 1, "score": 0.5}]
        mock_fetch.return_value = [{"id": 1, "score": 0.5}]

        result = compute_diff(records, config, _options("full"), limit=20)

        mock_fetch_keys.assert_not_called()
        mock_fetch.assert_not_called()
        assert result.inserted == records
        assert result.added == []
        assert result.updated == []
        assert result.replaced == []
        assert result.total_destination_rows is None

    @patch("drt.engine.diff.is_queryable")
    def test_nonqueryable_append_only_destination_is_an_insert(
        self, mock_is_queryable: Any
    ) -> None:
        """BigQuery streaming inserts need no target-read capability to preview."""
        mock_is_queryable.side_effect = AssertionError("append preview must not query the target")
        config = BigQueryDestinationConfig(
            type="bigquery",
            project="project",
            dataset="dataset",
            table="users",
            mode="insert",
        )

        result = compute_diff([{"id": 1}], config, _options("full"), limit=20)

        assert result.supported
        assert result.inserted == [{"id": 1}]
        assert result.sample == []
        mock_is_queryable.assert_not_called()

    def test_merge_without_upsert_key_falls_back_to_sample(self) -> None:
        """Only append mode can preview writes without a matching key."""
        config = DatabricksDestinationConfig(
            type="databricks",
            host_env="DATABRICKS_HOST",
            http_path_env="DATABRICKS_HTTP_PATH",
            token_env="DATABRICKS_TOKEN",
            catalog="main",
            schema="analytics",
            table="users",
            mode="merge",
        )

        result = compute_diff([{"id": 1}], config, _options("full"), limit=20)

        assert result.supported is False
        assert result.sample == [{"id": 1}]
        assert result.fallback_reason is not None
        assert "upsert_key not configured" in result.fallback_reason

    @patch("drt.engine.diff.fetch_rows")
    def test_deleted_when_mode_is_replace(self, mock_fetch: Any) -> None:
        """In replace mode, destination rows missing from source are deleted."""
        mock_fetch.return_value = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9},
            {"id": 3, "score": 0.7},  # not in source
        ]
        records = [{"id": 1, "score": 0.95}, {"id": 2, "score": 0.9}]

        result = compute_diff(records, _pg_config(), _options("replace"), limit=20)

        assert len(result.deleted) == 1
        assert result.deleted[0]["id"] == 3
        assert len(result.replaced) == 1  # id=1 score changed
        # The rows disappear because the table is rebuilt (#693, Task B2)
        assert result.delete_reason == "replace"

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_deleted_hidden_when_mode_is_full(self, mock_fetch_keys: Any) -> None:
        """In full (upsert) mode, 'deleted' has no semantic — must be empty.

        Full mode (#470) uses the keyed fetch, which by design only returns
        dest rows whose key is in the source set — so the id=99 dest-only row
        is never seen. ``deleted`` stays empty regardless.
        """
        mock_fetch_keys.return_value = [
            {"id": 1, "score": 0.5},
        ]
        records = [{"id": 1, "score": 0.95}]

        result = compute_diff(records, _pg_config(), _options("full"), limit=20)

        # Deleted is suppressed for non-replace mode
        assert result.deleted == []
        # Nothing is dropped, so there is no delete story to tell (#693 B2)
        assert result.delete_reason is None

    @patch("drt.engine.diff.fetch_rows")
    def test_composite_key(self, mock_fetch: Any) -> None:
        """Composite upsert_key: tuple matching across columns."""
        mock_fetch.return_value = [
            {"company_id": "c1", "user_id": "u1", "score": 0.5},
        ]
        records = [
            {"company_id": "c1", "user_id": "u1", "score": 0.99},  # update
            {"company_id": "c2", "user_id": "u2", "score": 0.7},  # add
        ]

        result = compute_diff(
            records,
            _pg_config(upsert_key=["company_id", "user_id"]),
            _options("replace"),
            limit=20,
        )

        assert len(result.added) == 1
        assert result.added[0]["company_id"] == "c2"
        assert len(result.replaced) == 1

    @patch("drt.engine.diff.fetch_rows")
    def test_truncation_with_added_exceeding_limit(self, mock_fetch: Any) -> None:
        mock_fetch.return_value = []
        records = [{"id": i, "score": 0.5} for i in range(30)]

        result = compute_diff(records, _pg_config(), _options("replace"), limit=10)

        assert len(result.added) == 10
        assert result.truncated is True

    @patch("drt.engine.diff.fetch_rows")
    def test_no_changes(self, mock_fetch: Any) -> None:
        mock_fetch.return_value = [{"id": 1, "score": 0.5}]
        records = [{"id": 1, "score": 0.5}]

        result = compute_diff(records, _pg_config(), _options("replace"), limit=20)

        assert result.added == []
        assert result.updated == []
        assert result.deleted == []
        assert result.total_source_rows == 1
        assert result.total_destination_rows == 1


# ---------------------------------------------------------------------------
# Keyed fetch (#470): compute_diff batches destination lookup by source PKs
# ---------------------------------------------------------------------------


class TestComputeDiffKeyedFetch:
    @patch("drt.engine.diff.fetch_rows")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_compute_diff_uses_keyed_fetch_for_upsert_mode(
        self, mock_fetch_keys: Any, mock_fetch: Any
    ) -> None:
        """Upsert (non-replace) mode + upsert_key -> keyed fetch, not SELECT *.

        added/updated must match the full-scan behaviour for the same rows.
        """
        mock_fetch_keys.return_value = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9},
        ]
        records = [
            {"id": 1, "score": 0.95},  # update
            {"id": 2, "score": 0.9},  # unchanged
            {"id": 3, "score": 0.7},  # add
        ]

        result = compute_diff(records, _pg_config(), _options("full"), limit=20)

        # keyed fetch used; full-table SELECT * never issued
        assert mock_fetch_keys.called
        assert not mock_fetch.called

        # fetch bounded to the source key set (order-insensitive)
        call = mock_fetch_keys.call_args
        assert call.args[1] == ["id"]  # key_cols
        assert set(call.args[2]) == {(1,), (2,), (3,)}  # source key tuples
        assert call.kwargs["columns"] == ["id", "score"]

        assert len(result.added) == 1
        assert result.added[0]["id"] == 3
        assert len(result.updated) == 1
        old, new = result.updated[0]
        assert old["score"] == 0.5 and new["score"] == 0.95
        assert result.deleted == []

    @patch("drt.engine.diff.fetch_rows")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_compute_diff_replace_mode_still_full_scans(
        self, mock_fetch_keys: Any, mock_fetch: Any
    ) -> None:
        """Replace mode must NOT use keyed fetch — deleted set must survive."""
        mock_fetch.return_value = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9},
            {"id": 3, "score": 0.7},  # not in source -> deleted
        ]
        records = [{"id": 1, "score": 0.95}, {"id": 2, "score": 0.9}]

        result = compute_diff(records, _pg_config(), _options("replace"), limit=20)

        # full scan used; keyed fetch never issued in replace mode
        assert mock_fetch.called
        assert not mock_fetch_keys.called

        assert len(result.deleted) == 1
        assert result.deleted[0]["id"] == 3
        assert len(result.replaced) == 1

    def test_compute_diff_replace_mode_snowflake_uppercase_columns_end_to_end(
        self,
    ) -> None:
        """A second review pass caught the first #1062 fix's test only
        exercising fetch_rows() in isolation -- not the real
        compute_diff() -> fetch_rows() -> _fetch_rows_snowflake() chain
        where the casing mismatch actually bites. Mocks the real Snowflake
        cursor (uppercase, unquoted column names) rather than fetch_rows
        itself, proving the full pipeline no longer collapses every
        destination row into one keyless entry."""
        cursor = MagicMock()
        cursor.description = [("ID", None), ("SCORE", None)]
        cursor.fetchall.return_value = [(1, 0.5), (2, 0.9), (3, 0.7)]
        conn = MagicMock()
        conn.cursor.return_value.__enter__ = MagicMock(return_value=cursor)
        conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        sf_config = SnowflakeDestinationConfig(
            type="snowflake",
            account_env="SF_ACCOUNT",
            user_env="SF_USER",
            password_env="SF_PASSWORD",
            database="ANALYTICS",
            schema="PUBLIC",
            table="USERS",
            warehouse="COMPUTE_WH",
            upsert_key=["id"],
        )
        records = [{"id": 1, "score": 0.95}, {"id": 2, "score": 0.9}]

        with patch(
            "drt.destinations.snowflake.SnowflakeDestination._connect",
            return_value=conn,
        ):
            result = compute_diff(records, sf_config, _options("replace"), limit=20)

        # If uppercase ID/SCORE leaked through unlowered, every destination
        # row would collapse into one (None, ...)-keyed entry: 2 spurious
        # "added" (real rows 1/2 misreported as new) and at most 1 deletion
        # instead of the correct 1.
        assert len(result.deleted) == 1
        assert result.deleted[0]["id"] == 3
        assert result.added == []
        assert len(result.replaced) == 1

    def test_compute_diff_replace_mode_snowflake_uppercase_upsert_key_preserved(
        self,
    ) -> None:
        """A third review pass caught the second #1062-followup fix's blanket
        lowercase corrupting a sync genuinely configured with an uppercase
        upsert_key (itself Snowflake-native for unquoted DDL) -- 'ID' must
        stay 'ID', not fold to 'id', or the same collapse-to-one-entry bug
        reappears from the opposite direction. compute_diff() now passes
        upsert_key through as key_hint for case-insensitive reconciliation."""
        cursor = MagicMock()
        cursor.description = [("ID", None), ("SCORE", None)]
        cursor.fetchall.return_value = [(1, 0.5), (2, 0.9), (3, 0.7)]
        conn = MagicMock()
        conn.cursor.return_value.__enter__ = MagicMock(return_value=cursor)
        conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        sf_config = SnowflakeDestinationConfig(
            type="snowflake",
            account_env="SF_ACCOUNT",
            user_env="SF_USER",
            password_env="SF_PASSWORD",
            database="ANALYTICS",
            schema="PUBLIC",
            table="USERS",
            warehouse="COMPUTE_WH",
            upsert_key=["ID"],
        )
        records = [{"ID": 1, "score": 0.95}, {"ID": 2, "score": 0.9}]

        with patch(
            "drt.destinations.snowflake.SnowflakeDestination._connect",
            return_value=conn,
        ):
            result = compute_diff(records, sf_config, _options("replace"), limit=20)

        assert len(result.deleted) == 1
        assert result.deleted[0]["ID"] == 3
        assert result.added == []
        assert len(result.replaced) == 1

    def test_compute_diff_replace_mode_snowflake_reconciles_non_key_column_casing(
        self,
    ) -> None:
        """#1064: an unreconciled *non-key* column casing mismatch made
        changed_fields() see the destination's folded 'PLAYERSCORE' -> lowered
        to 'playerscore' and the source's 'PlayerScore' as two different
        columns, so every identical row was misreported as updated. field_hint
        now covers the full source field set, not just upsert_key, so an
        unchanged row must report no update."""
        cursor = MagicMock()
        cursor.description = [("ID", None), ("PLAYERSCORE", None)]
        cursor.fetchall.return_value = [(1, 42), (2, 7)]
        conn = MagicMock()
        conn.cursor.return_value.__enter__ = MagicMock(return_value=cursor)
        conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        sf_config = SnowflakeDestinationConfig(
            type="snowflake",
            account_env="SF_ACCOUNT",
            user_env="SF_USER",
            password_env="SF_PASSWORD",
            database="ANALYTICS",
            schema="PUBLIC",
            table="USERS",
            warehouse="COMPUTE_WH",
            upsert_key=["id"],
        )
        # id unchanged, PlayerScore unchanged for id=1; genuinely changed for id=2.
        records = [{"id": 1, "PlayerScore": 42}, {"id": 2, "PlayerScore": 99}]

        with patch(
            "drt.destinations.snowflake.SnowflakeDestination._connect",
            return_value=conn,
        ):
            result = compute_diff(records, sf_config, _options("replace"), limit=20)

        assert result.deleted == []
        assert result.added == []
        assert len(result.replaced) == 1
        old, new = result.replaced[0]
        assert new["id"] == 2
        assert result.changed_fields(old, new) == {"PlayerScore": (7, 99)}

    def test_compute_diff_replace_mode_snowflake_field_hint_covers_later_batch_fields(
        self,
    ) -> None:
        """Caught in Codex adversarial review: field_hint built only from
        records[0] misses a field that first appears in a later record.
        dry_run_records accumulates across the whole run (potentially many
        batches), and source rows can legitimately have heterogeneous
        optional fields, so the hint must be the union across all records,
        not just the first one."""
        cursor = MagicMock()
        cursor.description = [("ID", None), ("PLAYERSCORE", None)]
        cursor.fetchall.return_value = [(1, None), (2, 42)]
        conn = MagicMock()
        conn.cursor.return_value.__enter__ = MagicMock(return_value=cursor)
        conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        sf_config = SnowflakeDestinationConfig(
            type="snowflake",
            account_env="SF_ACCOUNT",
            user_env="SF_USER",
            password_env="SF_PASSWORD",
            database="ANALYTICS",
            schema="PUBLIC",
            table="USERS",
            warehouse="COMPUTE_WH",
            upsert_key=["id"],
        )
        # records[0] has no PlayerScore at all; it first appears in records[1].
        records = [{"id": 1}, {"id": 2, "PlayerScore": 42}]

        with patch(
            "drt.destinations.snowflake.SnowflakeDestination._connect",
            return_value=conn,
        ):
            result = compute_diff(records, sf_config, _options("replace"), limit=20)

        assert result.deleted == []
        assert result.added == []
        assert len(result.replaced) == 1
        old, new = result.replaced[0]
        assert DiffResult.changed_fields(old, new, include_removed=True) == {
            "PlayerScore": (None, RESET_TO_DESTINATION_DEFAULT)
        }

    def test_compute_diff_snowflake_field_hint_includes_upsert_key_even_if_first_record_omits_it(
        self,
    ) -> None:
        """Caught in Codex adversarial review: if the first record happens to
        omit an uppercase-configured upsert key, the key hint must still be
        present — upsert_key is unioned into field_hint unconditionally, not
        read off records[0] alone."""
        cursor = MagicMock()
        cursor.description = [("ID", None)]
        cursor.fetchall.return_value = [(1,), (2,)]
        conn = MagicMock()
        conn.cursor.return_value.__enter__ = MagicMock(return_value=cursor)
        conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        sf_config = SnowflakeDestinationConfig(
            type="snowflake",
            account_env="SF_ACCOUNT",
            user_env="SF_USER",
            password_env="SF_PASSWORD",
            database="ANALYTICS",
            schema="PUBLIC",
            table="USERS",
            warehouse="COMPUTE_WH",
            upsert_key=["ID"],
        )
        # records[0] is missing the "ID" key entirely (an unrelated data
        # gap); records[1] has it. The hint must still preserve "ID"'s
        # configured uppercase casing regardless of which record supplied it.
        records = [{"other": "x"}, {"ID": 2}]

        with patch(
            "drt.destinations.snowflake.SnowflakeDestination._connect",
            return_value=conn,
        ):
            result = compute_diff(records, sf_config, _options("replace"), limit=20)

        # If "ID" had collapsed to lowercase "id", every destination row
        # would key on None and collapse into one keyless deleted entry
        # instead of the correct one (id=1, absent from source).
        assert len(result.deleted) == 1
        assert result.deleted[0]["ID"] == 1

    @patch("drt.engine.diff.fetch_rows")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_compute_diff_clickhouse_falls_back_to_full_scan(
        self, mock_fetch_keys: Any, mock_fetch: Any
    ) -> None:
        """NotImplementedError (ClickHouse) -> fall back to full SELECT * scan."""
        mock_fetch_keys.side_effect = NotImplementedError("ClickHouse unsupported")
        mock_fetch.return_value = [
            {"id": 1, "score": 0.5},
            {"id": 2, "score": 0.9},
        ]
        records = [
            {"id": 1, "score": 0.95},  # update
            {"id": 3, "score": 0.7},  # add
        ]

        result = compute_diff(records, _pg_config(), _options("full"), limit=20)

        # keyed fetch attempted, then full scan used as the fallback
        assert mock_fetch_keys.called
        assert mock_fetch.called

        assert len(result.added) == 1
        assert result.added[0]["id"] == 3
        assert len(result.updated) == 1
        assert result.deleted == []

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_compute_diff_keyed_fetch_query_failure_falls_back_to_sample(
        self, mock_fetch_keys: Any
    ) -> None:
        """A non-NotImplementedError from the keyed fetch → sample fallback.

        The query-failure fallback (shared with the full-scan path) must still
        fire when the keyed fetch itself errors.
        """
        mock_fetch_keys.side_effect = RuntimeError("connection refused")
        records = [{"id": 1, "score": 0.95}]

        result = compute_diff(records, _pg_config(), _options("full"), limit=20)

        assert not result.supported
        assert result.fallback_reason is not None
        assert "Could not query destination" in result.fallback_reason
        assert result.sample == records


# ---------------------------------------------------------------------------
# Mirror tracked-strategy delete preview (#693, Task B1)
# ---------------------------------------------------------------------------


def _mirror_tracked_options(sync_name: str | None = "users_sync") -> SyncOptions:
    options = SyncOptions(mode="mirror", mirror={"strategy": "tracked"})  # type: ignore[arg-type]
    if sync_name is not None:
        options._sync_name = sync_name
    return options


def _scoped_mirror_tracked_options() -> SyncOptions:
    options = SyncOptions(
        mode="mirror",
        mirror={"strategy": "tracked", "scope": ["tenant_id"]},  # type: ignore[arg-type]
    )
    options._sync_name = "users_sync"
    return options


SCOPED_TRACKED_CONFIGS = [
    _pg_config(upsert_key=["tenant_id", "id"]),
    MySQLDestinationConfig(
        type="mysql",
        host="localhost",
        dbname="test",
        table="users",
        upsert_key=["tenant_id", "id"],
    ),
    SnowflakeDestinationConfig(
        type="snowflake",
        account_env="SF_ACCOUNT",
        user_env="SF_USER",
        password_env="SF_PASSWORD",
        database="ANALYTICS",
        schema="PUBLIC",
        table="USERS",
        warehouse="COMPUTE_WH",
        upsert_key=["tenant_id", "id"],
    ),
    _clickhouse_config(upsert_key=["tenant_id", "id"]),
    DatabricksDestinationConfig(
        type="databricks",
        host_env="DATABRICKS_HOST",
        http_path_env="DATABRICKS_HTTP_PATH",
        token_env="DATABRICKS_TOKEN",
        catalog="main",
        schema="analytics",
        table="users",
        upsert_key=["tenant_id", "id"],
    ),
]


class TestComputeDiffMirrorTracked:
    @pytest.mark.parametrize(
        "config",
        SCOPED_TRACKED_CONFIGS,
        ids=["postgres", "mysql", "snowflake", "clickhouse", "databricks"],
    )
    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_scoped_preview_only_deletes_keys_in_observed_scope(
        self, mock_fetch_keys: Any, mock_state: Any, config: Any
    ) -> None:
        """Tracked state outside this run's observed scope remains untouched."""
        current = ("tenant-a", "current")
        stale_observed = ("tenant-a", "stale")
        stale_unobserved = ("tenant-b", "stale")
        mock_fetch_keys.return_value = []
        mock_state.return_value = {
            key_hash(current): key_json(current),
            key_hash(stale_observed): key_json(stale_observed),
            key_hash(stale_unobserved): key_json(stale_unobserved),
        }

        result = compute_diff(
            [{"tenant_id": "tenant-a", "id": "current"}],
            config,
            _scoped_mirror_tracked_options(),
            limit=20,
        )

        assert result.deleted == [{"tenant_id": "tenant-a", "id": "stale"}]

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_unscoped_preview_still_diffs_all_tracked_keys(
        self, mock_fetch_keys: Any, mock_state: Any
    ) -> None:
        """Without mirror.scope, stale keys from every scope remain candidates."""
        current = ("tenant-a", "current")
        stale_a = ("tenant-a", "stale")
        stale_b = ("tenant-b", "stale")
        mock_fetch_keys.return_value = []
        mock_state.return_value = {
            key_hash(current): key_json(current),
            key_hash(stale_a): key_json(stale_a),
            key_hash(stale_b): key_json(stale_b),
        }

        result = compute_diff(
            [{"tenant_id": "tenant-a", "id": "current"}],
            _pg_config(upsert_key=["tenant_id", "id"]),
            _mirror_tracked_options(),
            limit=20,
        )

        assert result.deleted == [
            {"tenant_id": "tenant-a", "id": "stale"},
            {"tenant_id": "tenant-b", "id": "stale"},
        ]

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_malformed_tracked_state_degrades_instead_of_crashing(
        self, mock_fetch_keys: Any, mock_state: Any
    ) -> None:
        """Caught in review, #1061: scope decoding/filtering must stay inside
        the same failure-handling guard as the state fetch itself --
        malformed/legacy key_json (decode_key() raises) must degrade the
        delete preview to "unavailable", not crash the whole --dry-run
        --diff command when the add/update comparison is otherwise fine."""
        mock_fetch_keys.return_value = []
        mock_state.return_value = {"deadbeef": "not valid json"}

        result = compute_diff(
            [{"tenant_id": "tenant-a", "id": "current"}],
            _pg_config(upsert_key=["tenant_id", "id"]),
            _scoped_mirror_tracked_options(),
            limit=20,
        )

        assert result.deleted == []
        assert result.delete_preview_unavailable_reason is not None
        # The add/update comparison must still be usable -- not itself part
        # of what failed.
        assert result.supported

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_previews_tracked_mirror_deletes(self, mock_fetch_keys: Any, mock_state: Any) -> None:
        """previous={a,b,c}, source={a,b} → deleted previews {c}, read-only.

        Mirror mode takes the keyed-fetch path (#470), which structurally can
        never see dest-only rows — so the delete preview must come from the
        tracked state table, not from ``dest_rows``.
        """
        mock_fetch_keys.return_value = [{"id": "a", "score": 0.5}]
        mock_state.return_value = {
            key_hash(("a",)): key_json(("a",)),
            key_hash(("b",)): key_json(("b",)),
            key_hash(("c",)): key_json(("c",)),
        }
        records = [{"id": "a", "score": 0.9}, {"id": "b", "score": 0.8}]

        result = compute_diff(records, _pg_config(), _mirror_tracked_options(), limit=20)

        assert result.supported
        assert result.deleted == [{"id": "c"}]
        # These rows are DELETEd by statement, not lost to a rebuild (#693 B2)
        assert result.delete_reason == "mirror"
        # sync_name derivation: SyncOptions._sync_name, falling back to table
        assert mock_state.call_args.args[1] == "users_sync"

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    @needs_psycopg2
    def test_tracked_preview_is_read_only(self, mock_fetch_keys: Any, mock_state: Any) -> None:
        """The preview must never write: only SELECTs reach the cursor.

        ``fetch_tracked_state`` is exercised for real against a fake cursor so
        the read-only guarantee is proved end-to-end, not just at the seam.
        """
        from drt.destinations.query import fetch_tracked_state as real_fetch

        cursor = MagicMock()
        cursor.fetchone.return_value = ("public._drt_synced_keys",)
        cursor.fetchall.return_value = [(key_hash(("c",)), key_json(("c",)))]
        conn = MagicMock()
        conn.cursor.return_value = cursor

        mock_fetch_keys.return_value = []
        mock_state.side_effect = real_fetch
        records = [{"id": "a"}]

        with patch(
            "drt.destinations.postgres.PostgresDestination._connect",
            return_value=conn,
        ):
            result = compute_diff(
                records,
                _pg_config(table="public.users"),
                _mirror_tracked_options(),
                limit=20,
            )

        assert result.deleted == [{"id": "c"}]
        assert cursor.execute.call_count == 2  # existence probe + state SELECT
        for call in cursor.execute.call_args_list:
            stmt = call[0][0]
            text = str(stmt.seq) if hasattr(stmt, "seq") else str(stmt)
            upper = text.upper()
            for kw in ("INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "TRUNCATE"):
                assert kw not in upper, f"write keyword {kw} in {text}"
        cursor.executemany.assert_not_called()
        conn.commit.assert_not_called()

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_tracked_preview_empty_when_state_absent(
        self, mock_fetch_keys: Any, mock_state: Any
    ) -> None:
        """No state table (first run) → baseline semantics, nothing deleted."""
        mock_fetch_keys.return_value = []
        mock_state.return_value = {}
        records = [{"id": "a"}]

        result = compute_diff(records, _pg_config(), _mirror_tracked_options(), limit=20)

        assert result.deleted == []
        assert result.supported
        assert result.delete_preview_unavailable_reason is None

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_tracked_preview_surfaces_state_read_failure(
        self, mock_fetch_keys: Any, mock_state: Any
    ) -> None:
        """A failed state read keeps the diff but marks deletes as unknown."""
        mock_fetch_keys.return_value = [{"id": "a", "score": 0.5}]
        mock_state.side_effect = RuntimeError("permission denied for _drt_synced_keys")
        records = [{"id": "a", "score": 0.9}]

        result = compute_diff(records, _pg_config(), _mirror_tracked_options(), limit=20)

        assert result.supported  # diff itself still usable
        assert result.deleted == []
        assert len(result.updated) == 1
        assert result.delete_preview_unavailable_reason == (
            "RuntimeError: permission denied for _drt_synced_keys"
        )

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_tracked_preview_sync_name_falls_back_to_table(
        self, mock_fetch_keys: Any, mock_state: Any
    ) -> None:
        """Same derivation as ``_finalize_mirror_tracked``: ``_sync_name or table``."""
        mock_fetch_keys.return_value = []
        mock_state.return_value = {}

        compute_diff(
            [{"id": "a"}],
            _pg_config(table="public.users"),
            _mirror_tracked_options(sync_name=None),
            limit=20,
        )

        assert mock_state.call_args.args[1] == "public.users"

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_destination_strategy_does_not_read_tracked_state(
        self, mock_fetch_keys: Any, mock_state: Any, mock_all_keys: Any
    ) -> None:
        """The destination strategy has no state table — don't go looking.

        Was ``test_destination_strategy_mirror_not_previewed`` in #833 (B1), when
        the destination strategy was deliberately left unpreviewed. B4 previews
        it from the destination's own key set, so what remains to guard is that
        the two strategies use *disjoint* reads.
        """
        mock_fetch_keys.return_value = []
        mock_all_keys.return_value = []
        options = SyncOptions(mode="mirror")  # type: ignore[arg-type]

        result = compute_diff([{"id": "a"}], _pg_config(), options, limit=20)

        assert result.deleted == []
        mock_state.assert_not_called()
        assert mock_all_keys.called

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_tracked_preview_composite_key_and_truncation(
        self, mock_fetch_keys: Any, mock_state: Any
    ) -> None:
        """Composite keys map back to columns; over-limit sets ``truncated``."""
        mock_fetch_keys.return_value = []
        previous = {}
        for i in range(3):
            key = ("c1", f"u{i}")
            previous[key_hash(key)] = key_json(key)
        mock_state.return_value = previous

        result = compute_diff(
            [{"company_id": "c1", "user_id": "u0"}],
            _pg_config(upsert_key=["company_id", "user_id"]),
            _mirror_tracked_options(),
            limit=1,
        )

        assert result.truncated is True
        assert len(result.deleted) == 1
        assert set(result.deleted[0]) == {"company_id", "user_id"}
        assert result.deleted[0]["company_id"] == "c1"

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows")
    def test_tracked_preview_deletes_nothing_on_empty_source(
        self, mock_fetch: Any, mock_state: Any
    ) -> None:
        """Empty source → no deletes previewed, matching what the run would do.

        ``BaseSqlDestination._finalize_mirror`` bails out with
        ``if not self._mirror_keys: return None`` *before* dispatching to the
        tracked strategy, so a transient empty source keeps the destination (and
        the tracked baseline) intact. Previewing a full wipe here would tell the
        operator the opposite of what actually happens.
        """
        mock_fetch.return_value = []
        mock_state.return_value = {key_hash(("a",)): key_json(("a",))}

        result = compute_diff([], _pg_config(), _mirror_tracked_options(), limit=20)

        assert result.deleted == []
        assert result.delete_reason is None


# ---------------------------------------------------------------------------
# Mirror destination-strategy + scoped delete preview (#693, Tasks B3/B4)
#
# The destination strategy DELETEs ``dest_keys - source_keys`` (the ``NOT IN``
# form of ``_build_mirror_delete``), so previewing it needs the destination's own
# key set — a read #470's keyed fetch structurally cannot supply. ``mirror.scope``
# (#687) is not a separate strategy but a narrowing of this same path.
# ---------------------------------------------------------------------------


def _mirror_destination_options(scope: list[str] | None = None) -> SyncOptions:
    mirror: dict[str, Any] = {"strategy": "destination"}
    if scope is not None:
        mirror["scope"] = scope
    return SyncOptions(mode="mirror", mirror=mirror)  # type: ignore[arg-type]


class TestComputeDiffMirrorDestination:
    @pytest.mark.parametrize("config", [_pg_config(), _mysql_config()], ids=["postgres", "mysql"])
    def test_null_destination_keys_are_not_delete_candidates(
        self, config: PostgresDestinationConfig | MySQLDestinationConfig
    ) -> None:
        """Mirror preview matches SQL NOT IN for nullable UNIQUE keys."""
        with (
            patch("drt.engine.diff.fetch_rows_by_keys", return_value=[]),
            patch(
                "drt.engine.diff.fetch_all_keys",
                return_value=[(None,), ("live",), ("stale",)],
            ),
        ):
            result = compute_diff([{"id": "live"}], config, _mirror_destination_options(), limit=20)

        assert result.deleted == [{"id": "stale"}]

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_previews_destination_mirror_deletes(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """dest={a,b,c}, source={a,b} → deleted previews {c}."""
        mock_fetch_keys.return_value = [{"id": "a", "score": 0.5}]
        mock_all_keys.return_value = [("a",), ("b",), ("c",)]
        records = [{"id": "a", "score": 0.9}, {"id": "b", "score": 0.8}]

        result = compute_diff(records, _pg_config(), _mirror_destination_options(), limit=20)

        assert result.supported
        assert result.deleted == [{"id": "c"}]
        # Distinct from tracked "mirror": this preview cost a destination read.
        assert result.delete_reason == "mirror_scan"

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_append_only_mirror_reports_a_key_scan_when_it_finds_no_deletes(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """ClickHouse append writes do not match rows, but mirror still scans keys.

        A successful empty delete set must not be rendered as though no target
        read happened: the scan is a real round trip and can be expensive.
        """
        mock_all_keys.return_value = [("a",)]
        records = [{"id": "a"}]

        result = compute_diff(
            records, _clickhouse_config(), _mirror_destination_options(), limit=20
        )

        mock_fetch_keys.assert_not_called()
        assert result.inserted == records
        assert result.deleted == []
        assert result.total_destination_rows is None
        assert result.destination_keys_scanned is True

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_clickhouse_dest_and_source_keys_compare_by_string_form(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """Caught in review, #1060: ClickHouse's key SELECT wraps columns in
        toString() (matching its real DELETE's own comparison), so
        fetch_all_keys returns strings even when the source produced a
        different Python type (e.g. int) for the same logical value. The
        comparison must not misreport a live row as a preview deletion just
        because the two sides' native types differ, as long as their string
        forms match. ClickHouse-only -- see the sibling test below proving
        other dialects are NOT coerced this way.
        """
        mock_fetch_keys.return_value = []
        # Destination key "1" (string) is the same row as source key 1 (int).
        mock_all_keys.return_value = [("1",), ("2",)]
        records = [{"id": 1}]  # source has row 1; destination also has "1" and "2"

        result = compute_diff(
            records, _clickhouse_config(), _mirror_destination_options(), limit=20
        )

        # Only "2" (unseen by the source, in either type) previews as deleted.
        assert result.deleted == [{"id": "2"}]
        assert result.inserted == records
        mock_fetch_keys.assert_not_called()

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_non_clickhouse_keys_are_not_stringified(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """A second review pass caught the first version of the ClickHouse
        fix comparing every dialect by string form -- wrong, not just
        unnecessary: coercing to strings can turn two natively-equal values
        into a false mismatch (e.g. numeric types whose string forms differ)
        just as easily as it can fix one. This proves non-ClickHouse
        dialects still compare keys with plain native equality, unchanged
        from before #1060 -- Postgres' own driver already returns the same
        Python type the source produced, so no coercion was ever needed
        there."""
        mock_fetch_keys.return_value = []
        mock_all_keys.return_value = [(1,)]  # destination key: int 1
        records = [{"id": "1"}]  # source key: str "1" (mismatched type)

        result = compute_diff(records, _pg_config(), _mirror_destination_options(), limit=20)

        # If this were stringified (as the first version of the fix did for
        # every dialect), str(1) == "1" and this would wrongly show as
        # nothing to delete. Native comparison correctly treats int 1 and
        # str "1" as different keys, so 1 previews as deleted.
        assert result.deleted == [{"id": 1}]

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_omitted_strategy_defaults_to_destination(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """``mirror:`` absent entirely is the destination strategy (#340)."""
        mock_fetch_keys.return_value = []
        mock_all_keys.return_value = [("a",), ("b",)]

        result = compute_diff(
            [{"id": "a"}],
            _pg_config(),
            SyncOptions(mode="mirror"),  # type: ignore[arg-type]
            limit=20,
        )

        assert result.deleted == [{"id": "b"}]
        assert result.delete_reason == "mirror_scan"
        # No scope configured → no scope narrowing passed to the read.
        assert mock_all_keys.call_args.args[2] is None
        assert mock_all_keys.call_args.args[3] is None

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_key_read_is_bounded_to_upsert_key(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """The extra read pulls key columns only, for the configured key."""
        mock_fetch_keys.return_value = []
        mock_all_keys.return_value = []

        compute_diff(
            [{"company_id": "c1", "user_id": "u1"}],
            _pg_config(upsert_key=["company_id", "user_id"]),
            _mirror_destination_options(),
            limit=20,
        )

        assert mock_all_keys.call_args.args[1] == ["company_id", "user_id"]

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_composite_key_deletes_map_back_to_columns(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        mock_fetch_keys.return_value = []
        mock_all_keys.return_value = [("c1", "u1"), ("c1", "u2")]

        result = compute_diff(
            [{"company_id": "c1", "user_id": "u1"}],
            _pg_config(upsert_key=["company_id", "user_id"]),
            _mirror_destination_options(),
            limit=20,
        )

        assert result.deleted == [{"company_id": "c1", "user_id": "u2"}]

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_scope_narrows_the_read_to_observed_scope_values(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """Scope values are re-derived from the source records, not from state.

        ``_mirror_scopes`` is accumulated during ``load()``, which a dry run never
        calls — so the preview must recompute the observed scope tuples the same
        way ``_accumulate_mirror_state`` does, and hand them to the read so the
        server-side filter matches ``_build_mirror_delete``'s scope clause.
        """
        mock_fetch_keys.return_value = []
        mock_all_keys.return_value = [("a",), ("b",)]
        records = [
            {"id": "a", "region": "eu"},
            {"id": "x", "region": "eu"},
        ]

        result = compute_diff(
            records, _pg_config(), _mirror_destination_options(scope=["region"]), limit=20
        )

        scope_cols = mock_all_keys.call_args.args[2]
        scopes = mock_all_keys.call_args.args[3]
        assert scope_cols == ["region"]
        assert scopes == [("eu",)]  # deduped, only observed values
        # 'b' is inside the scope the read returned, and unobserved → deleted.
        assert result.deleted == [{"id": "b"}]
        assert result.delete_reason == "mirror_scan"

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_composite_scope_tuples_are_deduped(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        mock_fetch_keys.return_value = []
        mock_all_keys.return_value = []
        records = [
            {"id": "a", "region": "eu", "tier": "gold"},
            {"id": "b", "region": "eu", "tier": "gold"},
            {"id": "c", "region": "us", "tier": "silver"},
        ]

        compute_diff(
            records,
            _pg_config(),
            _mirror_destination_options(scope=["region", "tier"]),
            limit=20,
        )

        scopes = mock_all_keys.call_args.args[3]
        assert scopes is not None
        assert sorted(scopes) == [("eu", "gold"), ("us", "silver")]

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_missing_scope_column_yields_none_scope_value(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """A record without the scope column contributes ``None``.

        Same ``record.get(c)`` derivation as ``_accumulate_mirror_state`` — the
        real run fails fast on a missing scope column via
        ``_validate_mirror_scope``, so the preview only has to not crash.
        """
        mock_fetch_keys.return_value = []
        mock_all_keys.return_value = []

        compute_diff(
            [{"id": "a"}],
            _pg_config(),
            _mirror_destination_options(scope=["region"]),
            limit=20,
        )

        assert mock_all_keys.call_args.args[3] == [(None,)]

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows")
    def test_empty_source_previews_no_deletes(self, mock_fetch: Any, mock_all_keys: Any) -> None:
        """Empty source → no preview, because the real run skips the DELETE.

        ``_finalize_mirror`` returns early on an empty ``_mirror_keys`` so a
        transient empty source cannot wipe the destination. Previewing a full
        wipe here would contradict what the run would actually do.
        """
        mock_fetch.return_value = []

        result = compute_diff([], _pg_config(), _mirror_destination_options(), limit=20)

        assert result.deleted == []
        assert result.delete_reason is None
        mock_all_keys.assert_not_called()

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_unsupported_config_marks_preview_unavailable(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """An unsupported reader is distinct from a successful zero-delete read."""
        mock_fetch_keys.return_value = [{"id": "a"}]
        mock_all_keys.side_effect = NotImplementedError("clickhouse")

        result = compute_diff([{"id": "a"}], _pg_config(), _mirror_destination_options(), limit=20)

        assert result.supported
        assert result.deleted == []
        assert result.delete_reason is None
        assert result.delete_preview_unavailable_reason == ("NotImplementedError: clickhouse")

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_key_read_failure_does_not_break_the_diff(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """Same degradation as the tracked preview: lose the deletes, keep the diff."""
        mock_fetch_keys.return_value = [{"id": "a", "score": 0.5}]
        mock_all_keys.side_effect = RuntimeError("permission denied for users")

        result = compute_diff(
            [{"id": "a", "score": 0.9}],
            _pg_config(),
            _mirror_destination_options(),
            limit=20,
        )

        assert result.supported
        assert result.deleted == []
        assert len(result.updated) == 1
        assert result.delete_preview_unavailable_reason == (
            "RuntimeError: permission denied for users"
        )

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    @needs_psycopg2
    def test_destination_preview_is_read_only(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        """The key read must never write: only SELECTs reach the cursor.

        ``fetch_all_keys`` runs for real against a fake cursor so the read-only
        guarantee is proved end-to-end, not just at the seam.
        """
        from drt.destinations.query import fetch_all_keys as real_fetch

        cursor = MagicMock()
        cursor.fetchall.return_value = [("a",), ("b",)]
        conn = MagicMock()
        conn.cursor.return_value = cursor

        mock_fetch_keys.return_value = []
        mock_all_keys.side_effect = real_fetch

        with patch(
            "drt.destinations.postgres.PostgresDestination._connect",
            return_value=conn,
        ):
            result = compute_diff(
                [{"id": "a", "region": "eu"}],
                _pg_config(table="public.users"),
                _mirror_destination_options(scope=["region"]),
                limit=20,
            )

        assert result.deleted == [{"id": "b"}]
        assert cursor.execute.call_count == 1
        for call in cursor.execute.call_args_list:
            stmt = call[0][0]
            text = str(stmt.seq) if hasattr(stmt, "seq") else str(stmt)
            upper = text.upper()
            assert "SELECT" in upper
            for kw in ("INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "TRUNCATE"):
                assert kw not in upper, f"write keyword {kw} in {text}"
        cursor.executemany.assert_not_called()
        conn.commit.assert_not_called()

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_truncation_applies_to_destination_preview(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        mock_fetch_keys.return_value = []
        mock_all_keys.return_value = [("a",), ("b",), ("c",)]

        result = compute_diff([{"id": "a"}], _pg_config(), _mirror_destination_options(), limit=1)

        assert result.truncated is True
        assert len(result.deleted) == 1


# ---------------------------------------------------------------------------
# Mirror mode: strategy: diff (#1110)
# ---------------------------------------------------------------------------


def _mirror_diff_options(diff_removed_keys: list[dict[str, Any]] | None) -> SyncOptions:
    options = SyncOptions(
        mode="mirror",
        incremental_strategy="diff",
        mirror={"strategy": "diff"},  # type: ignore[arg-type]
    )
    # Smuggled onto the instance the same way the engine does at run time
    # (drt/engine/sync.py) — SyncOptions._diff_removed_keys, not a YAML field.
    options._diff_removed_keys = diff_removed_keys
    return options


class TestComputeDiffMirrorDiffStrategy:
    """Regression for a Codex-review finding on #1110: the dry-run preview
    never had a branch for ``mirror.strategy: diff`` at all, so it silently
    reported zero deletions regardless of what the real run would delete —
    contradicting the real ``_finalize_mirror_diff`` behavior."""

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_previews_diff_strategy_deletes_from_removed_keys(self, mock_fetch_keys: Any) -> None:
        mock_fetch_keys.return_value = [{"id": "a", "score": 0.9}]

        result = compute_diff(
            [{"id": "a", "score": 0.9}],
            _pg_config(),
            _mirror_diff_options([{"id": "c"}]),
            limit=20,
        )

        assert result.supported
        assert result.deleted == [{"id": "c"}]
        assert result.delete_reason == "mirror"

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_no_destination_read_needed_for_the_delete_half(self, mock_fetch_keys: Any) -> None:
        """Unlike tracked/destination, the diff strategy's delete set comes
        entirely from the engine-computed removed-key list -- no additional
        destination fetch beyond the ordinary add/update keyed lookup."""
        mock_fetch_keys.return_value = []

        compute_diff(
            [{"id": "a"}],
            _pg_config(),
            _mirror_diff_options([{"id": "c"}]),
            limit=20,
        )

        mock_fetch_keys.assert_called_once()

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_empty_removed_keys_previews_no_deletions(self, mock_fetch_keys: Any) -> None:
        mock_fetch_keys.return_value = []

        result = compute_diff(
            [{"id": "a"}],
            _pg_config(),
            _mirror_diff_options([]),
            limit=20,
        )

        assert result.deleted == []
        assert result.delete_reason is None

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_missing_diff_removed_keys_attribute_previews_no_deletions(
        self, mock_fetch_keys: Any
    ) -> None:
        """A dry run that never actually extracted (e.g. an error before
        this point) must degrade to "nothing to preview", not crash on a
        missing private attribute."""
        mock_fetch_keys.return_value = []

        result = compute_diff(
            [{"id": "a"}],
            _pg_config(),
            _mirror_diff_options(None),
            limit=20,
        )

        assert result.deleted == []
        assert result.delete_reason is None

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_clickhouse_diff_mirror_inserts_without_matching_target_rows(
        self, mock_fetch_keys: Any
    ) -> None:
        """ClickHouse mirror appends source rows while diff strategy deletes separately."""
        records = [{"id": "a"}]

        result = compute_diff(
            records,
            _clickhouse_config(),
            _mirror_diff_options([{"id": "stale"}]),
            limit=20,
        )

        assert result.inserted == records
        assert result.deleted == [{"id": "stale"}]
        assert result.delete_reason == "mirror"
        mock_fetch_keys.assert_not_called()

    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_databricks_diff_mirror_previews_removed_keys(self, mock_fetch_keys: Any) -> None:
        """Databricks uses the shared removed-key preview without a delete scan."""
        mock_fetch_keys.return_value = [{"tenant_id": "a", "id": 1, "score": 0.9}]
        removed = [{"tenant_id": "b", "id": 2}]

        result = compute_diff(
            [{"tenant_id": "a", "id": 1, "score": 0.9}],
            _databricks_config(upsert_key=["tenant_id", "id"]),
            _mirror_diff_options(removed),
            limit=20,
        )

        assert result.deleted == removed
        assert result.delete_reason == "mirror"
        mock_fetch_keys.assert_called_once()


# ---------------------------------------------------------------------------
# DiffResult helpers
# ---------------------------------------------------------------------------


class TestDiffResult:
    def test_reset_to_destination_default_sentinel_is_stable(self) -> None:
        """The reset marker is comparable and hashable for diff consumers."""
        assert RESET_TO_DESTINATION_DEFAULT == type(RESET_TO_DESTINATION_DEFAULT)()
        assert hash(RESET_TO_DESTINATION_DEFAULT) == hash(type(RESET_TO_DESTINATION_DEFAULT)())

    def test_changed_fields_helper(self) -> None:
        """DiffResult.changed_fields returns dict of {col: (old, new)} per updated row."""
        old = {"id": 1, "score": 0.5, "name": "Alice"}
        new = {"id": 1, "score": 0.95, "name": "Alice"}

        changed = DiffResult.changed_fields(old, new)

        assert changed == {"score": (0.5, 0.95)}

    def test_changed_fields_multiple(self) -> None:
        old = {"id": 1, "score": 0.5, "name": "Alice"}
        new = {"id": 1, "score": 0.95, "name": "Allison"}

        changed = DiffResult.changed_fields(old, new)

        assert changed == {"score": (0.5, 0.95), "name": ("Alice", "Allison")}

    def test_changed_fields_with_dict_value(self) -> None:
        """dict / list values compare by equality (order-insensitive for dict)."""
        old = {"id": 1, "metadata": {"a": 1}}
        new = {"id": 1, "metadata": {"a": 1}}

        changed = DiffResult.changed_fields(old, new)

        assert changed == {}


class TestDeleteBaseline:
    """The denominator a delete-percentage guard needs (#1218)."""

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_destination_mirror_reports_the_scanned_key_count(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        mock_fetch_keys.return_value = []
        mock_all_keys.return_value = [("a",), ("b",), ("c",), ("d",)]

        result = compute_diff(
            [{"id": "a", "score": 1}], _pg_config(), _mirror_destination_options(), limit=20
        )

        assert result.delete_baseline == 4

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_tracked_mirror_reports_the_tracked_key_count(
        self, mock_fetch_keys: Any, mock_state: Any
    ) -> None:
        mock_fetch_keys.return_value = []
        mock_state.return_value = {key_hash((k,)): key_json((k,)) for k in ("a", "b", "c")}

        result = compute_diff(
            [{"id": "a", "score": 1}], _pg_config(), _mirror_tracked_options(), limit=20
        )

        assert result.delete_baseline == 3

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_tracked_mirror_with_no_prior_state_has_a_zero_baseline(
        self, mock_fetch_keys: Any, mock_state: Any
    ) -> None:
        mock_fetch_keys.return_value = []
        mock_state.return_value = {}

        result = compute_diff(
            [{"id": "a", "score": 1}], _pg_config(), _mirror_tracked_options(), limit=20
        )

        assert result.delete_baseline == 0

    @patch("drt.engine.diff.fetch_rows")
    def test_replace_reports_the_table_size(self, mock_fetch: Any) -> None:
        mock_fetch.return_value = [{"id": i, "score": 0.5, "name": "x"} for i in range(5)]

        result = compute_diff(
            [{"id": 0, "score": 0.5, "name": "x"}], _pg_config(), _options("replace"), limit=20
        )

        assert result.delete_baseline == 5

    @patch("drt.engine.diff.fetch_all_keys")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_unreadable_delete_set_has_no_baseline(
        self, mock_fetch_keys: Any, mock_all_keys: Any
    ) -> None:
        mock_fetch_keys.return_value = []
        mock_all_keys.side_effect = RuntimeError("boom")

        result = compute_diff(
            [{"id": "a", "score": 1}], _pg_config(), _mirror_destination_options(), limit=20
        )

        assert result.delete_baseline is None
        assert result.delete_preview_unavailable_reason is not None

    @patch("drt.engine.diff.fetch_tracked_state")
    @patch("drt.engine.diff.fetch_rows_by_keys")
    def test_unreadable_tracked_state_has_no_baseline(
        self, mock_fetch_keys: Any, mock_state: Any
    ) -> None:
        mock_fetch_keys.return_value = []
        mock_state.side_effect = RuntimeError("boom")

        result = compute_diff(
            [{"id": "a", "score": 1}], _pg_config(), _mirror_tracked_options(), limit=20
        )

        assert result.delete_baseline is None


class TestReplaceDeletesCountPhysicalRows:
    @patch("drt.engine.diff.fetch_rows")
    def test_duplicate_destination_keys_are_all_counted(self, mock_fetch: Any) -> None:
        mock_fetch.return_value = [{"id": 1, "score": 0.5, "name": "x"} for _ in range(100)]

        result = compute_diff([], _pg_config(), _options("replace"), limit=500)

        assert len(result.deleted) == 100
        assert result.delete_baseline == 100
