"""Unit tests for the Redshift destination foundation (ADR 0029 slice 1)."""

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


def test_load_fails_closed_before_connection() -> None:
    destination = RedshiftDestination()
    with patch.object(
        destination, "_connect", side_effect=AssertionError("connection must not be opened")
    ) as connect:
        with pytest.raises(RuntimeError, match="not implemented.*no connection was opened"):
            destination.load([], _password_config(), SyncOptions())
    connect.assert_not_called()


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
