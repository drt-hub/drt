"""Unit tests for the Redshift destination foundation (ADR 0029 slice 1)."""

from __future__ import annotations

import sys
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock, patch

import pytest

from drt.config.credentials import BigQueryProfile
from drt.config.models import RedshiftDestinationConfig, SyncConfig, SyncOptions
from drt.config.profiles import ProfileConfigLike
from drt.connectors.registry import get_destination
from drt.destinations.redshift import (
    RedshiftDestination,
    redshift_quote_ident,
    redshift_quote_ident_part,
)
from drt.engine.observer import CompositeObserver, StatePersistingObserver, SyncObserver
from drt.engine.sync import run_sync
from drt.state.manager import StateManager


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


class _CountingSource:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.extract_calls = 0

    def extract(
        self,
        query: str,
        config: ProfileConfigLike,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        self.extract_calls += 1
        yield from self.rows

    def test_connection(self, config: ProfileConfigLike) -> bool:
        return True


def _redshift_sync() -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "redshift_sync",
            "model": "SELECT id, updated_at FROM source_table",
            "destination": _password_config().model_dump(by_alias=True),
            "sync": {
                "mode": "incremental",
                "cursor_field": "updated_at",
                "idempotency_key": "{{ row.id }}",
            },
        }
    )


@pytest.mark.parametrize(
    "rows",
    [[], [{"id": 1, "updated_at": "2026-01-01"}]],
    ids=["zero-row", "all-filtered"],
)
def test_non_dry_run_redshift_refuses_before_empty_or_filtered_run(
    tmp_path: Path,
    rows: list[dict[str, Any]],
) -> None:
    source = _CountingSource(rows)
    state_manager = StateManager(tmp_path)
    recording_observer = Mock(spec=SyncObserver)
    observer = CompositeObserver([recording_observer, StatePersistingObserver(state_manager, None)])
    ledger = Mock()
    ledger.already_delivered.return_value = {"1"}

    with pytest.raises(RuntimeError, match="does not support writes"):
        run_sync(
            _redshift_sync(),
            source,
            RedshiftDestination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            state_manager=state_manager,
            observer=observer,
            idempotency_ledger=ledger,
        )

    assert source.extract_calls == 0
    recording_observer.on_sync_completed.assert_not_called()
    ledger.already_delivered.assert_not_called()
    assert state_manager.get_last_sync("redshift_sync") is None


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


def test_dry_run_redshift_refuses_before_extraction(tmp_path: Path) -> None:
    source = _CountingSource([{"id": 1, "updated_at": "2026-01-01"}])
    with pytest.raises(RuntimeError, match="dry-run and execution is unavailable"):
        run_sync(
            _redshift_sync(),
            source,
            RedshiftDestination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            True,
            state_manager=StateManager(tmp_path),
        )
    assert source.extract_calls == 0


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
