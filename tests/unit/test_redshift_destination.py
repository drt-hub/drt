"""Unit and driver-double tests for ADR 0029 Redshift destination slice 2."""

from __future__ import annotations

import sys
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock, patch

import pytest

from drt.config.models import RedshiftDestinationConfig, SyncConfig, SyncOptions
from drt.connectors.registry import get_destination
from drt.destinations.redshift import (
    RedshiftDestination,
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


def test_direct_load_rejects_merge_before_connecting() -> None:
    destination = RedshiftDestination()
    config = _password_config(mode="merge", upsert_key=["id"])

    with patch.object(destination, "_connect") as connect:
        with pytest.raises(ValueError, match="only 'insert' is supported"):
            destination.load([{"id": 1}], config, SyncOptions())

    connect.assert_not_called()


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

    def execute(self, statement: str, params: Any = None) -> None:
        self.calls.append((statement, params))
        failure = self.fail_if(statement, params) if self.fail_if is not None else False
        if isinstance(failure, BaseException):
            raise failure
        if failure:
            raise RuntimeError("constraint violation")

    def close(self) -> None:
        return None


class _DriverConnection:
    def __init__(self) -> None:
        self.cur = _DriverCursor()
        self.commits = 0
        self.rollbacks = 0
        self.fail_commit = False

    def cursor(self) -> _DriverCursor:
        return self.cur

    def commit(self) -> None:
        self.commits += 1
        if self.fail_commit:
            raise RuntimeError("lost commit response")

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        return None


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


def test_insert_replay_row_error_after_committed_prefix_is_delivery_unknown() -> None:
    conn = _DriverConnection()
    conn.cur.fail_if = lambda statement, params: (
        statement.startswith("INSERT") and params is not None and 2 in params and "bad" in params
    )

    with pytest.raises(DeliveryUnknownError, match=r"1 row\(s\) committed during replay"):
        _load_with_driver_double(
            [{"id": 1, "name": "ok"}, {"id": 2, "name": "bad"}, {"id": 3, "name": "ok"}],
            on_error="skip",
            connection=conn,
        )

    assert conn.rollbacks == 2  # failed multi-row statement and the committed-prefix failure
    assert conn.commits == 1


def test_insert_on_error_fail_marks_the_rolled_back_batch() -> None:
    conn = _DriverConnection()
    conn.cur.fail_if = lambda statement, params: (
        statement.startswith("INSERT") and params is not None and 2 in params
    )

    _, result = _load_with_driver_double(
        [{"id": 1}, {"id": 2}, {"id": 3}], on_error="fail", connection=conn
    )

    assert result.success == 0
    assert result.failed == 3
    assert [error.batch_index for error in result.row_errors] == [1, 0, 2]
    assert conn.commits == 0
    assert conn.rollbacks == 2


def test_insert_on_error_fail_replay_transport_failure_is_delivery_unknown() -> None:
    conn = _DriverConnection()
    conn.cur.fail_if = lambda statement, params: (
        ConnectionError("socket lost during row replay")
        if statement.startswith("INSERT") and params == (1,)
        else statement.startswith("INSERT") and params is not None and len(params) > 1
    )
    destination = RedshiftDestination()

    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
            destination.load(
                [{"id": 1}, {"id": 2}], _password_config(), SyncOptions(on_error="fail")
            )


def test_insert_replay_fail_mode_with_no_bad_row_reports_batch_diagnostic() -> None:
    conn = _DriverConnection()
    conn.cur.fail_if = lambda statement, params: (
        statement.startswith("INSERT") and params is not None and len(params) > 1
    )
    destination = RedshiftDestination()

    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(RuntimeError, match="no individual row"):
            destination.load(
                [{"id": 1}, {"id": 2}], _password_config(), SyncOptions(on_error="fail")
            )

    assert conn.rollbacks == 3


def test_insert_replay_transport_failure_is_delivery_unknown() -> None:
    conn = _DriverConnection()

    def fail_replay_transport(statement: str, params: Any) -> bool | BaseException:
        if not statement.startswith("INSERT") or params is None:
            return False
        if len(params) > 1:
            return True  # fail the original multi-row statement, then diagnose rows
        if params == (1,):
            return ConnectionError("socket lost during row replay")
        return False

    conn.cur.fail_if = fail_replay_transport
    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn) as connect:
        with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
            destination.load(
                [{"id": 1}, {"id": 2}], _password_config(), SyncOptions(on_error="skip")
            )
    connect.assert_called_once()


def test_insert_replay_commit_failure_is_delivery_unknown() -> None:
    conn = _DriverConnection()
    conn.fail_commit = True
    conn.cur.fail_if = lambda statement, params: (
        statement.startswith("INSERT") and params is not None and len(params) > 1
    )

    destination = RedshiftDestination()
    with patch.object(destination, "_connect", return_value=conn):
        with pytest.raises(DeliveryUnknownError, match="delivery is unknown"):
            destination.load(
                [{"id": 1}, {"id": 2}], _password_config(), SyncOptions(on_error="skip")
            )

    assert conn.commits == 1
    assert conn.rollbacks == 2


def test_insert_replay_failure_after_committed_prefix_is_delivery_unknown() -> None:
    conn = _DriverConnection()

    def fail_after_first_replay_commit(statement: str, params: Any) -> bool | BaseException:
        if statement == "BEGIN":
            if conn.commits:
                return RuntimeError("BEGIN failed after committed replay row")
            return False
        if statement.startswith("INSERT") and params is not None and len(params) > 1:
            return True
        return False

    conn.cur.fail_if = fail_after_first_replay_commit
    destination = RedshiftDestination()

    with patch.object(destination, "_connect", return_value=conn) as connect:
        with pytest.raises(DeliveryUnknownError, match=r"1 row\(s\) committed during replay"):
            destination.load(
                [{"id": 1}, {"id": 2}], _password_config(), SyncOptions(on_error="skip")
            )

    connect.assert_called_once()
    assert conn.commits == 1
    assert conn.rollbacks == 2
    assert [params for statement, params in conn.cur.calls if statement.startswith("INSERT")] == [
        (1, 2),
        (1,),
    ]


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
    with pytest.raises(ValueError, match="destination.mode: merge.*not supported"):
        SyncConfig.model_validate(
            {
                **base,
                "destination": _password_config(mode="merge", upsert_key=["id"]).model_dump(
                    by_alias=True
                ),
            }
        )
    for extra in ({}, {"incremental_strategy": "diff"}):
        with pytest.raises(ValueError, match="sync.mode: upsert.*not supported"):
            SyncConfig.model_validate({**base, "sync": {"mode": "upsert", **extra}})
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


@pytest.mark.parametrize("mode", ["upsert", "replace", "mirror"])
def test_direct_load_refuses_non_append_sync_modes_before_connecting(mode: str) -> None:
    destination = RedshiftDestination()
    with patch.object(RedshiftDestination, "_connect") as connect:
        with pytest.raises(ValueError, match="only sync.mode full or incremental"):
            destination.load([{"id": 1}], _password_config(), SyncOptions(mode=mode))
    connect.assert_not_called()
