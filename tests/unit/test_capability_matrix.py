"""Tests for the generated destination capability matrix."""

from __future__ import annotations

import importlib
import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml


def _generator() -> Any:
    path = Path(__file__).resolve().parents[2] / "scripts" / "gen_capability_matrix.py"
    spec = importlib.util.spec_from_file_location("gen_capability_matrix", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_generated_matrix_is_current() -> None:
    module = _generator()

    assert module.DOC.read_text() == module.render()


def test_audit_asymmetries_are_reflected_in_runtime_matrix() -> None:
    module = _generator()
    rows = {row.name: row for row in module.build_capabilities()}

    assert rows["duckdb"].replace == "truncate (staged)"
    assert rows["duckdb"].mirror == "destination; no scope"
    assert rows["sqlserver"].replace == "truncate / swap"
    assert rows["sqlserver"].mirror == "destination; no scope"
    for name in ("snowflake", "databricks", "bigquery"):
        assert rows[name].managed_tables == "no"
    for name in ("postgres", "mysql"):
        assert rows[name].hooks == "pre_extract + post_load"
    assert rows["snowflake"].hooks == "post_load"
    for name in ("postgres", "snowflake", "databricks", "bigquery"):
        assert rows[name].warehouse_state == "yes (state / history / DLQ)"
    for name in ("duckdb", "sqlserver", "clickhouse", "mysql"):
        assert rows[name].warehouse_state == "no"
    for name in ("clickhouse", "postgres", "mysql", "snowflake", "databricks", "sqlserver"):
        assert rows[name].replace == "truncate / swap"
    assert rows["bigquery"].replace == "truncate / swap (base tables only)"
    assert rows["clickhouse"].plan_readback == "full plan + dry-run read-back (full scan)"
    assert "keyed dry-run read-back" not in rows["clickhouse"].plan_readback


def test_evidence_rejects_unknown_destination(tmp_path: Path) -> None:
    module = _generator()
    data = yaml.safe_load(module.EVIDENCE.read_text())
    data["destinations"]["not_a_destination"] = data["destinations"]["duckdb"]
    path = tmp_path / "evidence.yml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))

    with pytest.raises(ValueError, match="unknown destinations: not_a_destination"):
        module.load_evidence(path)


def test_evidence_rejects_missing_destination(tmp_path: Path) -> None:
    module = _generator()
    data = yaml.safe_load(module.EVIDENCE.read_text())
    del data["destinations"]["duckdb"]
    path = tmp_path / "evidence.yml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))

    with pytest.raises(ValueError, match="missing destinations: duckdb"):
        module.load_evidence(path)


def test_registered_destination_must_have_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = _generator()
    config_class = type("NewSqlDestinationConfig", (), {})
    config_class.__module__ = module.SQL_CONFIG_MODULE
    monkeypatch.setitem(
        module.registry._destination_registry,
        "new_sql",
        (config_class, object),
    )
    path = tmp_path / "evidence.yml"
    path.write_text(module.EVIDENCE.read_text())

    with pytest.raises(ValueError, match="missing destinations: new_sql"):
        module.load_evidence(path)


def test_entry_point_destination_is_listed_as_external_plugin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = _generator()
    config_class = type("ExternalDestinationConfig", (), {})
    config_class.__module__ = "external_package.config"
    plugin_name = "external_destination"
    monkeypatch.setitem(module.registry._destination_registry, plugin_name, (config_class, object))
    monkeypatch.setattr(
        module,
        "load_plugins",
        lambda: [SimpleNamespace(group="drt.destinations", loaded=True)],
    )

    raw = yaml.safe_load(module.EVIDENCE.read_text())
    exclusions = module._destination_exclusions(raw, tmp_path / "evidence.yml")

    external = next(item for item in exclusions if item.name == "external_plugin")
    assert external.patterns == (plugin_name,)
    assert "external connector evidence" in external.reason


def test_new_registered_destination_must_have_row_or_exclusion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = _generator()
    config_class = type("NewSaaSDestinationConfig", (), {})
    monkeypatch.setitem(module.registry._destination_registry, "new_saas", (config_class, object))
    path = tmp_path / "evidence.yml"
    path.write_text(module.EVIDENCE.read_text())

    with pytest.raises(ValueError, match="missing destinations: new_saas"):
        module.load_evidence(path)


def test_destination_exclusion_must_match_registered_name(tmp_path: Path) -> None:
    module = _generator()
    data = yaml.safe_load(module.EVIDENCE.read_text())
    data["destination_exclusions"]["not_a_warehouse_destination"]["patterns"].append(
        "not_registered"
    )
    path = tmp_path / "evidence.yml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))

    with pytest.raises(ValueError, match="not_registered"):
        module.load_evidence(path)


def test_evidence_rejects_unreferenced_real_engine_test(tmp_path: Path) -> None:
    module = _generator()
    data = yaml.safe_load(module.EVIDENCE.read_text())
    data["destinations"]["bigquery"]["tests"].remove(
        "tests/integration/dwh/test_bigquery_sparse_merge_smoke.py"
    )
    path = tmp_path / "evidence.yml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))

    with pytest.raises(ValueError, match="test_bigquery_sparse_merge_smoke.py"):
        module.load_evidence(path)


def test_evidence_can_explicitly_exclude_real_engine_test(tmp_path: Path) -> None:
    module = _generator()
    data = yaml.safe_load(module.EVIDENCE.read_text())
    data["destinations"]["bigquery"]["tests"].remove(
        "tests/integration/dwh/test_bigquery_sparse_merge_smoke.py"
    )
    data.setdefault("excluded_tests", {})[
        "tests/integration/dwh/test_bigquery_sparse_merge_smoke.py"
    ] = "covered by a separate provider contract"
    path = tmp_path / "evidence.yml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))

    assert module.load_evidence(path)["bigquery"].tier == "live cloud smoke"


def test_evidence_can_exclude_required_tests_with_a_glob(tmp_path: Path) -> None:
    module = _generator()
    data = yaml.safe_load(module.EVIDENCE.read_text())
    data["destinations"]["bigquery"]["tests"].remove(
        "tests/integration/dwh/test_bigquery_sparse_merge_smoke.py"
    )
    data.setdefault("excluded_tests", {})["tests/integration/dwh/test_bigquery_*_smoke.py"] = (
        "covered by a separate provider contract"
    )
    path = tmp_path / "evidence.yml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))

    assert module.load_evidence(path)["bigquery"].tier == "live cloud smoke"


def test_evidence_rejects_missing_symbol_check(tmp_path: Path) -> None:
    module = _generator()
    data = yaml.safe_load(module.EVIDENCE.read_text())
    data["destinations"]["bigquery"]["symbol_checks"][0]["symbol"] = "BigQueryDestination._missing"
    path = tmp_path / "evidence.yml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))

    with pytest.raises(ValueError, match=r"bigquery.*_missing"):
        module.load_evidence(path)


def test_evidence_rejects_stale_exclusion_glob(tmp_path: Path) -> None:
    module = _generator()
    data = yaml.safe_load(module.EVIDENCE.read_text())
    data["excluded_tests"] = {"tests/integration/no_longer_exists/*.py": "stale"}
    path = tmp_path / "evidence.yml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))

    with pytest.raises(ValueError, match="matches no required test files"):
        module.load_evidence(path)


def test_hand_maintained_symbol_checks_resolve() -> None:
    module = _generator()

    for evidence in module.load_evidence().values():
        for module_name, symbol in evidence.symbol_checks:
            target = importlib.import_module(module_name)
            for part in symbol.split("."):
                assert hasattr(target, part), f"{module_name}.{symbol} no longer exists"
                target = getattr(target, part)
