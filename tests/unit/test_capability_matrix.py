"""Tests for the generated destination capability matrix."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest
import yaml


def _generator():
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

    assert rows["duckdb"].replace == rows["duckdb"].mirror == "—"
    assert rows["sqlserver"].replace == rows["sqlserver"].mirror == "—"
    for name in ("snowflake", "databricks", "bigquery"):
        assert rows[name].managed_tables == "no"
    assert rows["postgres"].hooks == "pre_extract + post_load"
    for name in ("postgres", "snowflake", "databricks", "bigquery"):
        assert rows[name].warehouse_state == "yes (state / history / DLQ)"
    for name in ("duckdb", "sqlserver", "clickhouse", "mysql"):
        assert rows[name].warehouse_state == "no"
    for name in ("clickhouse", "postgres", "mysql", "snowflake", "databricks", "bigquery"):
        assert rows[name].replace == "truncate / swap"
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
