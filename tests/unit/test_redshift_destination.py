"""Unit and driver-double tests for ADR 0029 Redshift destination slice 2."""

from __future__ import annotations

import datetime as dt
import sys
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock, patch

import pytest

from drt.config.models import RedshiftDestinationConfig, SyncConfig, SyncOptions
from drt.connectors.registry import get_destination
from drt.destinations.redshift import (
    RedshiftDestination,
    _TargetColumn,
    redshift_quote_ident,
    redshift_quote_ident_part,
)
from drt.destinations.retry import DeliveryUnknownError


def _password_config(**overrides: object) -> RedshiftDestinationConfig:
    values: dict[str, Any] = {
        "type": "redshift",
        "host": "cluster.example.redshift.amazonaws.com",
        "database": "analytics",
        "user": "drt_writer",
        "table": "scores",
        "password_env": "REDSHIFT_PASSWORD",
    }
    values.update(overrides)
    return RedshiftDestinationConfig(**values)


def _iam_config(**overrides: object) -> RedshiftDestinationConfig:
    values: dict[str, Any] = {
        "type": "redshift",
        "host": "cluster.example.redshift.amazonaws.com",
        "database": "analytics",
        "user": "drt_writer",
        "table": "scores",
        "auth": "iam",
        "region": "us-east-1",
        "cluster_identifier": "analytics-cluster",
    }
    values.update(overrides)
    return RedshiftDestinationConfig(**values)


def test_password_config_defaults_and_secret_safe_round_trip() -> None:
    config = _password_config()

    assert config.port == 5439
    assert config.schema_ == "public"
    assert config.ssl is True
    assert config.sslmode == "verify-full"
    dumped = config.model_dump(by_alias=True)
    assert dumped["password_env"] == "REDSHIFT_PASSWORD"
    assert "password" not in dumped


def test_sslmode_accepts_only_redshift_connector_verifying_modes() -> None:
    assert _password_config(sslmode="verify-ca").sslmode == "verify-ca"
    with pytest.raises(ValueError):
        _password_config(sslmode="require")


def test_ssl_false_is_rejected_and_schema_requires_true() -> None:
    with pytest.raises(ValueError):
        _password_config(ssl=False)

    schema = RedshiftDestinationConfig.model_json_schema()
    assert schema["properties"]["ssl"] == {
        "const": True,
        "default": True,
        "title": "Ssl",
        "type": "boolean",
    }


def test_iam_config_requires_identity_and_rejects_password_env() -> None:
    config = _iam_config(workgroup_name=None)
    assert config.cluster_identifier == "analytics-cluster"

    with pytest.raises(ValueError, match="requires region"):
        _iam_config(region=None)
    with pytest.raises(ValueError, match="exactly one"):
        _iam_config(cluster_identifier=None, workgroup_name=None)
    with pytest.raises(ValueError, match="only valid with auth='password'"):
        _iam_config(password_env="REDSHIFT_PASSWORD")
    with pytest.raises(ValueError, match="IAM fields"):
        _password_config(region="us-east-1")


def test_merge_requires_a_non_empty_key() -> None:
    with pytest.raises(ValueError, match="merge.*requires a non-empty upsert_key"):
        _password_config(mode="merge")


def test_direct_load_dispatches_merge_after_connecting() -> None:
    destination = RedshiftDestination()
    config = _password_config(mode="merge", upsert_key=["id"])
    conn = _DriverConnection()
    conn.cur.metadata_rows = [("id", "integer", None, None, None)]

    with patch.object(destination, "_connect", return_value=conn):
        result = destination.load([{"id": 1}], config, SyncOptions())

    assert result.success == 1
    assert conn.commits == 1


def _merge_config(**overrides: object) -> RedshiftDestinationConfig:
    values: dict[str, Any] = {
        "mode": "merge",
        "upsert_key": ["id"],
    }
    values.update(overrides)
    return _password_config(**values)


def _merge_connection() -> _DriverConnection:
    conn = _DriverConnection()
    conn.cur.metadata_rows = [
        ("id", "integer", None, None, None),
        ("name", "character varying", 40, None, None),
        ("payload", "super", None, None, None),
    ]
    return conn


def test_merge_stages_quoted_rows_and_executes_parameter_free_merge() -> None:
    conn = _merge_connection()
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        result = destination.load(
            [{"id": 1, "name": "Ada", "payload": {"active": True}}],
            _merge_config(),
            SyncOptions(mode="upsert"),
        )

    assert result.success == 1
    assert conn.commits == 1
    assert conn.rollbacks == 0
    statements = [statement for statement, _ in conn.cur.calls]
    assert statements[0] == "BEGIN"
    assert statements[1].startswith("SELECT column_name")
    assert statements[2].startswith('CREATE TEMP TABLE "__drt_merge_stage_0"')
    stage_insert = conn.cur.calls[3]
    assert "JSON_PARSE(%s)" in stage_insert[0]
    assert stage_insert[1] == (1, "Ada", '{"active":true}')
    assert statements[4] == 'LOCK TABLE "public"."scores"'
    assert statements[5].startswith(
        'SELECT "id", COUNT(*) AS "__drt_count" FROM "__drt_merge_stage_0"'
    )
    assert statements[6].startswith(
        'SELECT target."id", COUNT(*) AS "__drt_count" FROM "public"."scores" AS target'
    )
    assert statements[7] == (
        'MERGE INTO "public"."scores" USING "__drt_merge_stage_0" AS source '
        'ON "public"."scores"."id" = source."id" '
        'WHEN MATCHED THEN UPDATE SET "name" = source."name", '
        '"payload" = source."payload" '
        'WHEN NOT MATCHED THEN INSERT ("id", "name", "payload") '
        'VALUES (source."id", source."name", source."payload")'
    )
    assert " AS target USING " not in statements[7]
    assert conn.cur.calls[-1][1] is None


def test_merge_catalog_metadata_is_the_type_contract() -> None:
    conn = _merge_connection()
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(OverflowError, match="would overflow"):
            destination.load(
                [{"id": 2**40, "name": "too wide", "payload": {}}],
                _merge_config(),
                SyncOptions(),
            )
    assert conn.commits == 0
    assert conn.rollbacks == 1
    assert any(statement == "BEGIN" for statement, _ in conn.cur.calls)


def test_merge_rejects_duplicate_source_keys_before_writing() -> None:
    conn = _merge_connection()
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(ValueError, match="duplicate upsert_key"):
            destination.load(
                [{"id": 1, "name": "Ada"}, {"id": 1, "name": "Ada again"}],
                _merge_config(),
                SyncOptions(),
            )
    assert conn.commits == 0
    assert conn.rollbacks == 1


def test_merge_rejects_affected_target_duplicates_and_rolls_back() -> None:
    conn = _merge_connection()
    conn.cur.fetchone_results = [None, (1, 2)]
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(ValueError, match="target contains duplicate"):
            destination.load([{"id": 1, "name": "Ada"}], _merge_config(), SyncOptions())

    assert conn.commits == 0
    assert conn.rollbacks == 1
    assert not any(statement.startswith("MERGE") for statement, _ in conn.cur.calls)


def test_merge_commit_response_loss_is_delivery_unknown_without_replay() -> None:
    conn = _merge_connection()
    conn.fail_commit = True
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
            destination.load([{"id": 1, "name": "Ada"}], _merge_config(), SyncOptions())

    assert conn.commits == 1
    assert conn.rollbacks == 1
    assert len([call for call in conn.cur.calls if call[0].startswith("MERGE")]) == 1


def test_merge_catalog_and_identifier_fail_closed_paths() -> None:
    destination = RedshiftDestination()
    assert destination._table_parts(_merge_config(table="analytics.scores")) == (
        "analytics",
        "scores",
    )
    with pytest.raises(ValueError, match="catalog.schema.table"):
        destination._table_parts(_merge_config(table="catalog.analytics.scores"))
    with pytest.raises(ValueError, match="does not exist"):
        destination._resolve_column("missing", [_TargetColumn("id", "integer")])
    with pytest.raises(ValueError, match="ambiguous"):
        destination._resolve_column(
            "ID", [_TargetColumn("id", "integer"), _TargetColumn("ID", "integer")]
        )
    assert destination._metadata_value({"column_name": "id"}, 0, "column_name") == "id"
    with pytest.raises(ValueError, match="non-integer"):
        destination._as_int("not-a-number")


def test_merge_catalog_rejects_missing_and_case_colliding_targets() -> None:
    destination = RedshiftDestination()
    conn = _DriverConnection()
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(ValueError, match="does not exist"):
            destination.load([{"id": 1}], _merge_config(), SyncOptions())

    conn = _DriverConnection()
    conn.cur.metadata_rows = [
        ("id", "integer", None, None, None),
        ("ID", "integer", None, None, None),
    ]
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(ValueError, match="case-colliding"):
            destination.load([{"id": 1}], _merge_config(), SyncOptions())


@pytest.mark.parametrize(
    ("column", "value", "expected"),
    [
        (_TargetColumn("flag", "boolean"), True, True),
        (
            _TargetColumn("amount", "numeric", numeric_precision=6, numeric_scale=2),
            Decimal("1.20"),
            Decimal("1.20"),
        ),
        (_TargetColumn("when", "date"), dt.date(2027, 1, 2), dt.date(2027, 1, 2)),
        (
            _TargetColumn("at", "timestamp without time zone"),
            dt.datetime(2027, 1, 2),
            dt.datetime(2027, 1, 2),
        ),
        (
            _TargetColumn("at", "timestamp with time zone"),
            dt.datetime(2027, 1, 2, tzinfo=dt.timezone.utc),
            dt.datetime(2027, 1, 2, tzinfo=dt.timezone.utc),
        ),
        (_TargetColumn("blob", "varbyte"), bytearray(b"x"), b"x"),
        (_TargetColumn("nullable", "integer"), None, None),
    ],
)
def test_merge_type_contract_accepts_supported_values(
    column: _TargetColumn, value: Any, expected: Any
) -> None:
    assert RedshiftDestination._bind_value(value, column) == expected


@pytest.mark.parametrize(
    ("column", "value", "message"),
    [
        (_TargetColumn("flag", "boolean"), 1, "boolean"),
        (_TargetColumn("amount", "numeric"), "1", "numeric"),
        (_TargetColumn("when", "date"), dt.datetime(2027, 1, 2), "DATE"),
        (_TargetColumn("at", "timestamp"), dt.date(2027, 1, 2), "TIMESTAMP"),
        (
            _TargetColumn("at", "timestamp"),
            dt.datetime(2027, 1, 2, tzinfo=dt.timezone.utc),
            "naive datetime",
        ),
        (
            _TargetColumn("at", "timestamptz"),
            dt.datetime(2027, 1, 2),
            "timezone-aware datetime",
        ),
        (_TargetColumn("name", "varchar", character_length=3), "long", "truncated"),
        (_TargetColumn("blob", "varbyte"), "bytes", "binary"),
        (_TargetColumn("other", "geography"), "x", "not in the supported"),
        (_TargetColumn("payload", "super"), "json", "SUPER"),
    ],
)
def test_merge_type_contract_rejects_incompatible_values(
    column: _TargetColumn, value: Any, message: str
) -> None:
    with pytest.raises((TypeError, ValueError), match=message):
        RedshiftDestination._bind_value(value, column)


def test_merge_type_contract_rejects_invalid_json_and_numeric_overflow() -> None:
    with pytest.raises(TypeError, match="non-JSON"):
        RedshiftDestination._bind_value({"bad": float("nan")}, _TargetColumn("payload", "super"))
    with pytest.raises(OverflowError, match="lose scale"):
        RedshiftDestination._bind_value(
            Decimal("1.234"),
            _TargetColumn("amount", "numeric", numeric_precision=6, numeric_scale=2),
        )


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_merge_type_contract_rejects_non_finite_decimal_floats(value: float) -> None:
    with pytest.raises(OverflowError, match="finite"):
        RedshiftDestination._bind_value(
            value, _TargetColumn("amount", "decimal", numeric_precision=6, numeric_scale=2)
        )


def test_merge_rejects_decimal_float_rounding_before_staging() -> None:
    conn = _merge_connection()
    conn.cur.metadata_rows = [
        ("id", "integer", None, None, None),
        ("amount", "numeric", None, 6, 2),
    ]
    destination = RedshiftDestination()

    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(OverflowError, match="lose scale"):
            destination.load(
                [{"id": 1, "amount": 1.234}],
                _merge_config(),
                SyncOptions(mode="upsert"),
            )

    assert conn.rollbacks == 1
    assert not any(statement.startswith("CREATE TEMP TABLE") for statement, _ in conn.cur.calls)


def test_merge_datetime_kind_mismatch_is_a_batch_error() -> None:
    conn = _DriverConnection()
    conn.cur.metadata_rows = [("at", "timestamp with time zone", None, None, None)]
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(TypeError, match="TIMESTAMPTZ.*timezone-aware datetime"):
            destination.load(
                [{"at": dt.datetime(2027, 1, 2)}],
                _merge_config(upsert_key=["at"]),
                SyncOptions(),
            )

    assert conn.commits == 0
    assert conn.rollbacks == 1
    assert not any(statement.startswith("CREATE TEMP TABLE") for statement, _ in conn.cur.calls)


def test_merge_sql_builders_and_limits_fail_closed() -> None:
    columns = [_TargetColumn("id", "integer"), _TargetColumn("name", "varchar", 10)]
    assert RedshiftDestination._stage_type(_TargetColumn("code", "char", 4)) == "CHAR(4)"
    assert (
        RedshiftDestination._stage_type(
            _TargetColumn("amount", "decimal", numeric_precision=8, numeric_scale=2)
        )
        == "DECIMAL(8,2)"
    )
    assert (
        RedshiftDestination._stage_type(_TargetColumn("at", "timestamp with time zone"))
        == "TIMESTAMPTZ"
    )
    assert RedshiftDestination._build_stage_ddl("stage", columns).startswith(
        'CREATE TEMP TABLE "stage"'
    )
    assert "JSON_PARSE(%s)" in RedshiftDestination._build_stage_insert_sql(
        "stage", [_TargetColumn("payload", "super")], 1
    )
    with pytest.raises(ValueError, match="at least one column"):
        RedshiftDestination._build_stage_ddl("stage", [])
    with pytest.raises(ValueError, match="row_count"):
        RedshiftDestination._build_stage_insert_sql("stage", columns, 0)
    with pytest.raises(ValueError, match="at least one column"):
        RedshiftDestination._rows_per_stage_statement([], "stage")
    with patch.object(RedshiftDestination, "PARAMETER_BUDGET", 1):
        with pytest.raises(ValueError, match="parameters per row"):
            RedshiftDestination._rows_per_stage_statement(columns, "stage")


def test_merge_source_duplicate_preflight_and_transport_failure_paths() -> None:
    conn = _merge_connection()
    conn.cur.fetchone_results = [(1, 2)]
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(ValueError, match="source contains duplicate"):
            destination.load([{"id": 1, "name": "Ada"}], _merge_config(), SyncOptions())

    conn = _merge_connection()
    conn.cur.fail_if = lambda statement, _params: (
        ConnectionError("socket lost during stage")
        if statement.startswith("INSERT INTO")
        else False
    )
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
            destination.load([{"id": 1, "name": "Ada"}], _merge_config(), SyncOptions())
    assert conn.rollbacks == 1


def test_redshift_identifiers_are_quoted_component_wise() -> None:
    assert redshift_quote_ident_part('a"b') == '"a""b"'
    assert redshift_quote_ident("analytics.scores") == '"analytics"."scores"'
    assert redshift_quote_ident('a.b"c') == '"a"."b""c"'

    with pytest.raises(ValueError, match="empty"):
        redshift_quote_ident_part("")
    with pytest.raises(ValueError, match="empty"):
        redshift_quote_ident("analytics.")
    with pytest.raises(ValueError, match="at most"):
        redshift_quote_ident("catalog.analytics.scores")


def test_registry_resolves_redshift_without_importing_driver() -> None:
    assert "redshift_connector" not in sys.modules
    destination = get_destination(_password_config())
    assert isinstance(destination, RedshiftDestination)
    assert "redshift_connector" not in sys.modules


class _DriverCursor:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.fail_if: Any = None
        self.fail_close = False
        self.metadata_rows: list[Any] = []
        self.fetchone_results: list[Any] = []

    def execute(self, statement: str, params: Any = None) -> None:
        self.calls.append((statement, params))
        failure = self.fail_if(statement, params) if self.fail_if is not None else False
        if isinstance(failure, BaseException):
            raise failure
        if failure:
            raise RuntimeError("constraint violation")

    def close(self) -> None:
        if self.fail_close:
            raise RuntimeError("cursor close failed")

    def fetchall(self) -> list[Any]:
        return self.metadata_rows

    def fetchone(self) -> Any:
        return self.fetchone_results.pop(0) if self.fetchone_results else None


class _DriverConnection:
    def __init__(self) -> None:
        self.cur = _DriverCursor()
        self.commits = 0
        self.rollbacks = 0
        self.fail_commit = False
        self.fail_close = False

    def cursor(self) -> _DriverCursor:
        return self.cur

    def commit(self) -> None:
        self.commits += 1
        if self.fail_commit:
            raise RuntimeError("lost commit response")

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        if self.fail_close:
            raise RuntimeError("connection close failed")


def _load_with_driver_double(
    records: list[dict[str, Any]],
    *,
    on_error: str = "fail",
    connection: _DriverConnection | None = None,
) -> tuple[_DriverConnection, Any]:
    conn = connection or _DriverConnection()
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        result = destination.load(records, _password_config(), SyncOptions(on_error=on_error))
    return conn, result


def test_insert_uses_quoted_parameterized_multi_row_sql_and_explicit_transaction() -> None:
    conn, result = _load_with_driver_double([{"id": 1, "name": "Ada"}, {"id": 2, "name": "Lin"}])

    assert result.success == 2
    assert conn.commits == 1
    assert conn.rollbacks == 0
    assert conn.cur.calls[0] == ("BEGIN", None)
    statement, params = conn.cur.calls[1]
    assert statement == ('INSERT INTO "public"."scores" ("id", "name") VALUES (%s, %s), (%s, %s)')
    assert params == (1, "Ada", 2, "Lin")


def test_insert_splits_at_conservative_parameter_budget() -> None:
    destination = RedshiftDestination()
    conn = _DriverConnection()
    with patch.object(RedshiftDestination, "PARAMETER_BUDGET", 2):
        with patch.object(destination, "_connect", return_value=conn):
            result = destination.load(
                [{"id": 1}, {"id": 2}, {"id": 3}], _password_config(), SyncOptions()
            )

    inserts = [call for call in conn.cur.calls if call[0].startswith("INSERT")]
    assert result.success == 3
    assert len(inserts) == 2
    assert inserts[0][1] == (1, 2)
    assert inserts[1][1] == (3,)


@pytest.mark.parametrize("driver_error", ["relation does not exist", "permission denied"])
def test_insert_failure_is_batch_error_even_with_on_error_skip(driver_error: str) -> None:
    conn = _DriverConnection()
    conn.cur.fail_if = lambda statement, params: (
        RuntimeError(driver_error)
        if statement.startswith("INSERT") and params is not None and 2 in params and "bad" in params
        else False
    )

    with pytest.raises(RuntimeError, match="batch failed.*on_error does not skip"):
        _load_with_driver_double(
            [{"id": 1, "name": "ok"}, {"id": 2, "name": "bad"}, {"id": 3, "name": "ok"}],
            on_error="skip",
            connection=conn,
        )

    assert conn.rollbacks == 1
    assert conn.commits == 0
    assert len([call for call in conn.cur.calls if call[0].startswith("INSERT")]) == 1


def test_insert_failure_is_batch_error_even_with_on_error_fail() -> None:
    conn = _DriverConnection()
    conn.cur.fail_if = lambda statement, params: (
        statement.startswith("INSERT") and params is not None and 2 in params
    )

    with pytest.raises(RuntimeError, match="Redshift INSERT batch failed"):
        _load_with_driver_double(
            [{"id": 1}, {"id": 2}, {"id": 3}], on_error="fail", connection=conn
        )

    assert conn.commits == 0
    assert conn.rollbacks == 1


def test_insert_transport_failure_is_delivery_unknown_without_replay() -> None:
    conn = _DriverConnection()
    conn.cur.fail_if = lambda statement, params: (
        ConnectionError("socket lost during INSERT") if statement.startswith("INSERT") else False
    )
    destination = RedshiftDestination()

    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
            destination.load(
                [{"id": 1}, {"id": 2}], _password_config(), SyncOptions(on_error="fail")
            )

    assert conn.rollbacks == 1


def test_commit_response_loss_stays_delivery_unknown_when_cleanup_fails() -> None:
    conn = _DriverConnection()
    conn.fail_commit = True
    conn.cur.fail_close = True
    conn.fail_close = True

    with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
        _load_with_driver_double([{"id": 1}], connection=conn)

    assert conn.commits == 1
    assert conn.rollbacks == 1


def test_success_survives_cursor_and_connection_close_failures(
    caplog: pytest.LogCaptureFixture,
) -> None:
    conn = _DriverConnection()
    conn.cur.fail_close = True
    conn.fail_close = True

    _, result = _load_with_driver_double([{"id": 1}], connection=conn)

    assert result.success == 1
    assert "cursor close failed" in caplog.text
    assert "connection close failed" in caplog.text


def test_insert_statement_size_failure_rolls_back_and_propagates() -> None:
    conn = _DriverConnection()
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with patch.object(destination, "STATEMENT_SIZE_BUDGET", 1):
            with pytest.raises(ValueError, match="statement exceeds"):
                destination.load([{"id": 1}], _password_config(), SyncOptions())

    assert conn.rollbacks == 1
    assert not [call for call in conn.cur.calls if call[0].startswith("INSERT")]


def test_insert_statement_size_failure_with_rollback_failure_is_delivery_unknown() -> None:
    conn = _DriverConnection()
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with patch.object(destination, "STATEMENT_SIZE_BUDGET", 1):
            with patch.object(conn, "rollback", side_effect=RuntimeError("connection lost")):
                with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
                    destination.load([{"id": 1}], _password_config(), SyncOptions())


@pytest.mark.parametrize(
    ("method", "args", "message"),
    [
        ("_load_replace_swap", (), "replace is not supported"),
        ("_load_replace", (), "replace is not supported"),
        ("_shadow_name", ("scores",), "shadow tables are not supported"),
    ],
)
def test_redshift_does_not_expose_destructive_sql_hooks(
    method: str, args: tuple[str, ...], message: str
) -> None:
    with pytest.raises(NotImplementedError, match=message):
        getattr(RedshiftDestination(), method)(*args)


def test_redshift_qualifies_identifiers_through_the_sql_hook() -> None:
    assert RedshiftDestination()._qualify_ident("analytics.scores") == '"analytics"."scores"'


def test_redshift_sql_helpers_fail_closed_for_invalid_statement_shapes() -> None:
    with pytest.raises(ValueError, match="no columns"):
        RedshiftDestination._build_insert_sql("public.scores", [])
    with pytest.raises(ValueError, match="row_count"):
        RedshiftDestination._build_insert_sql("public.scores", ["id"], 0)
    with pytest.raises(ValueError, match="no columns"):
        RedshiftDestination._rows_per_statement([])
    with patch.object(RedshiftDestination, "PARAMETER_BUDGET", 1):
        with pytest.raises(ValueError, match="parameters per row"):
            RedshiftDestination._rows_per_statement(["id", "name"])


def test_redshift_iam_connection_uses_serverless_workgroup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connect = Mock(return_value="connection")
    monkeypatch.setitem(sys.modules, "redshift_connector", SimpleNamespace(connect=connect))

    RedshiftDestination()._connect(
        _iam_config(cluster_identifier=None, workgroup_name="analytics-workgroup")
    )

    connect.assert_called_once_with(
        host="cluster.example.redshift.amazonaws.com",
        port=5439,
        database="analytics",
        user="drt_writer",
        ssl=True,
        sslmode="verify-full",
        iam=True,
        region="us-east-1",
        db_user="drt_writer",
        is_serverless=True,
        serverless_work_group="analytics-workgroup",
    )


def test_insert_commit_failure_is_delivery_unknown_and_never_retried() -> None:
    conn = _DriverConnection()
    conn.fail_commit = True
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
            destination.load([{"id": 1}], _password_config(), SyncOptions())

    assert conn.commits == 1
    assert len([call for call in conn.cur.calls if call[0].startswith("INSERT")]) == 1


def test_insert_rollback_failure_is_delivery_unknown() -> None:
    conn = _DriverConnection()
    conn.cur.fail_if = lambda statement, _params: statement.startswith("INSERT")
    destination = RedshiftDestination()
    with patch.object(conn, "rollback", side_effect=RuntimeError("connection lost")):
        with patch.object(destination, "_connect", return_value=conn):
            with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
                destination.load([{"id": 1}], _password_config(), SyncOptions(on_error="skip"))


def test_insert_transport_failure_is_delivery_unknown_and_not_row_replayed() -> None:
    conn = _DriverConnection()

    def fail_transport(statement: str, _params: Any) -> bool:
        if statement.startswith("INSERT"):
            raise ConnectionError("socket lost")
        return False

    conn.cur.fail_if = fail_transport
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
            destination.load([{"id": 1}], _password_config(), SyncOptions(on_error="skip"))

    assert len([call for call in conn.cur.calls if call[0].startswith("INSERT")]) == 1


def test_password_connection_uses_lazy_driver_and_ssl_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connect = Mock(return_value="connection")
    monkeypatch.setitem(sys.modules, "redshift_connector", SimpleNamespace(connect=connect))
    monkeypatch.setenv("REDSHIFT_PASSWORD", "secret-value")

    result = RedshiftDestination()._connect(_password_config())

    assert result == "connection"
    connect.assert_called_once_with(
        host="cluster.example.redshift.amazonaws.com",
        port=5439,
        database="analytics",
        user="drt_writer",
        ssl=True,
        sslmode="verify-full",
        password="secret-value",
    )


def test_missing_driver_has_actionable_extra_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "redshift_connector", None)

    with pytest.raises(ImportError, match=r"pip install 'drt-core\[redshift\]'"):
        RedshiftDestination()._connect(_password_config())


def test_iam_connection_uses_cluster_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connect = Mock(return_value="connection")
    monkeypatch.setitem(sys.modules, "redshift_connector", SimpleNamespace(connect=connect))

    RedshiftDestination()._connect(_iam_config())

    connect.assert_called_once_with(
        host="cluster.example.redshift.amazonaws.com",
        port=5439,
        database="analytics",
        user="drt_writer",
        ssl=True,
        sslmode="verify-full",
        iam=True,
        region="us-east-1",
        db_user="drt_writer",
        cluster_identifier="analytics-cluster",
    )


def test_sync_replace_and_mirror_are_rejected() -> None:
    base = {
        "name": "redshift_sync",
        "model": "SELECT 1 AS id",
        "destination": _password_config().model_dump(by_alias=True),
    }
    with pytest.raises(ValueError, match="sync.mode: replace.*not supported"):
        SyncConfig.model_validate({**base, "sync": {"mode": "replace"}})
    with pytest.raises(ValueError, match="sync.mode: mirror.*not supported"):
        SyncConfig.model_validate({**base, "sync": {"mode": "mirror"}})


def test_redshift_merge_diff_and_hooks_are_rejected_before_extraction() -> None:
    base = {
        "name": "redshift_sync",
        "model": "SELECT 1 AS id",
        "destination": _password_config().model_dump(by_alias=True),
    }
    merged = SyncConfig.model_validate(
        {
            **base,
            "destination": _password_config(mode="merge", upsert_key=["id"]).model_dump(
                by_alias=True
            ),
            "sync": {"mode": "upsert"},
        }
    )
    assert merged.destination.mode == "merge"
    with pytest.raises(ValueError, match="incremental_strategy: diff"):
        SyncConfig.model_validate(
            {**base, "sync": {"mode": "upsert", "incremental_strategy": "diff"}}
        )
    with pytest.raises(ValueError, match="sync.hooks.*not supported"):
        SyncConfig.model_validate(
            {
                **base,
                "sync": {
                    "hooks": {"pre_extract": [{"sql": "SELECT 1"}]},
                },
            }
        )
    with pytest.raises(ValueError, match="manage_table"):
        SyncConfig.model_validate(
            {**base, "destination": {**base["destination"], "manage_table": True}}
        )
    with pytest.raises(ValueError, match="match_policy"):
        SyncConfig.model_validate({**base, "sync": {"match_policy": "create_only"}})
    with pytest.raises(ValueError, match="write_policy"):
        SyncConfig.model_validate({**base, "sync": {"write_policy": "fill_empty"}})
    with pytest.raises(ValueError, match="sync.mirror"):
        SyncConfig.model_validate({**base, "sync": {"mirror": {}}})


@pytest.mark.parametrize("mode", ["replace", "mirror"])
def test_direct_load_refuses_destructive_sync_modes_before_connecting(mode: str) -> None:
    destination = RedshiftDestination()
    with patch.object(RedshiftDestination, "_connect") as connect:
        with pytest.raises(ValueError, match="only sync.mode full, incremental, or upsert"):
            destination.load([{"id": 1}], _password_config(), SyncOptions(mode=mode))
    connect.assert_not_called()
