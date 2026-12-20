#!/usr/bin/env python3
"""Generate the destination capability matrix from the runtime code.

Runtime-checkable Protocols and the connector registry are the source of truth
for capabilities. Test evidence and explanatory caveats live in
``capability_matrix_evidence.yml`` because those facts are not represented by
runtime connector objects.
"""

from __future__ import annotations

import inspect
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import Any, get_args

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import drt.connectors  # noqa: F401 — registers the built-in destinations
from drt.connectors import registry
from drt.destinations.base import (
    ManagedDestinationTableCapable,
    MatchPolicyCapable,
    ModeCapable,
    QueryableDestination,
    SqlHookDestination,
    WritePolicyCapable,
)
from drt.destinations.query import supports_keyed_readback
from drt.engine.plan_coverage import PLAN_COVERAGE
from drt.sources.base import ManagedTableCapable, SnapshotDiffSource, SqlHookSource

ROOT = Path(__file__).resolve().parent.parent
DOC = ROOT / "docs" / "guides" / "destination-capability-matrix.md"
EVIDENCE = Path(__file__).resolve().with_name("capability_matrix_evidence.yml")

# Elasticsearch is configured in ``destinations_sql.py`` but writes documents
# through an API rather than rows to a SQL/warehouse table. Keep that decision
# explicit so a new SQL/warehouse registration cannot silently disappear from
# this matrix.
EXCLUDED_DESTINATIONS = {
    "elasticsearch": (
        "Document API destination; it has no comparable SQL/warehouse table-write semantics."
    ),
}
SQL_CONFIG_MODULE = "drt.config.destinations_sql"


def registered_matrix_destinations() -> tuple[str, ...]:
    """Return registered SQL/warehouse destinations covered by this matrix."""
    registered = {
        name
        for name, (config_class, _) in registry._destination_registry.items()
        if config_class.__module__ == SQL_CONFIG_MODULE
    }
    excluded = set(EXCLUDED_DESTINATIONS)
    unknown_exclusions = excluded - set(registry._destination_registry)
    if unknown_exclusions:
        raise ValueError(
            "destination exclusions are not registered: " + ", ".join(sorted(unknown_exclusions))
        )
    return tuple(sorted(registered - excluded))


@dataclass(frozen=True)
class Evidence:
    tier: str
    tests: tuple[str, ...]
    notes: tuple[str, ...]


@dataclass(frozen=True)
class Capabilities:
    name: str
    write_modes: str
    replace: str
    mirror: str
    managed_tables: str
    plan_readback: str
    snapshot_diff: str
    warehouse_state: str
    hooks: str
    fill_empty: str
    match_policy: str
    query_tagging: str
    guards: str


def _source_text(cls: type[Any]) -> str:
    """Return implementation text, including shared base-class code."""
    parts: list[str] = []
    for base in cls.__mro__:
        try:
            parts.append(inspect.getsource(base))
        except (OSError, TypeError):
            continue
    return "\n".join(parts)


def _literal_field_values(config_class: type[Any], field_name: str) -> tuple[str, ...]:
    field = getattr(config_class, "model_fields", {}).get(field_name)
    if field is None:
        return ()
    return tuple(value for value in get_args(field.annotation) if isinstance(value, str))


def _write_modes(config_class: type[Any], implementation: type[Any]) -> str:
    configured = _literal_field_values(config_class, "mode")
    if configured:
        return " / ".join(configured)
    source = _source_text(implementation)
    modes = ["insert"] if "INSERT INTO" in source else []
    if "ON CONFLICT" in source or "ON DUPLICATE KEY" in source:
        modes.append("merge")
    return " / ".join(modes) or "—"


def _replace_strategies(implementation: type[Any], modes: set[str]) -> str:
    if "replace" not in modes:
        return "—"
    source = _source_text(implementation)
    strategies = ["truncate"] if "TRUNCATE" in source or "WRITE_TRUNCATE" in source else []
    own_swap = implementation.__dict__.get("_complete_swap")
    swap_source = inspect.getsource(own_swap) if own_swap is not None else ""
    swap_supported = (
        "EXCHANGE TABLES" in source
        or (own_swap is not None and "not support" not in swap_source.casefold())
        or ("_swap_shadow_created" in source and "copy_table(" in source)
    )
    if swap_supported:
        # BigQuery rejects swap for partition decorators (``table$YYYYMMDD``)
        # in _validate_sync_options; only base-table targets support it.
        partition_swap_rejected = (
            "replace_strategy: swap" in source and "partition-decorated target" in source
        )
        strategies.append("swap (base tables only)" if partition_swap_rejected else "swap")
    return " / ".join(strategies) or "replace (strategy not classified)"


def _mirror_capabilities(implementation: type[Any], modes: set[str]) -> str:
    if "mirror" not in modes:
        return "—"
    source = _source_text(implementation)
    strategies = ["destination"]
    tracked_rejected = "unsupported_tracked_scope_msg" in source and (
        'strategy == "tracked"' in source or "strategy == 'tracked'" in source
    )
    if not tracked_rejected:
        strategies.append("tracked")
    if "supports_diff_strategy=True" in source or "_finalize_mirror_diff" in source:
        strategies.append("diff")
    scope = (
        "scope"
        if "mirror.scope" in source or "supports_tracked_scope=True" in source
        else "no scope"
    )
    return f"{', '.join(strategies)}; {scope}"


def _managed_tables(config_class: type[Any], implementation: object) -> str:
    if "manage_table" not in getattr(config_class, "model_fields", {}):
        return "no"
    if not isinstance(implementation, ManagedDestinationTableCapable):
        return "no"
    # SQL Server inherits the generic preparation helper but its config
    # validator rejects manage_table/on_schema_change.
    if "managed DDL is not supported" in inspect.getsource(config_class):
        return "no (rejected by config)"
    policies = _literal_field_values(config_class, "on_schema_change")
    return "yes (" + ", ".join(policies) + ")"


def _plan_readback(name: str, implementation: object, config: Any) -> str:
    coverage = PLAN_COVERAGE[name]
    queryable = isinstance(implementation, QueryableDestination)
    keyed = supports_keyed_readback(config)
    if coverage.status == "available" and queryable:
        return (
            "full plan + keyed dry-run read-back"
            if keyed
            else "full plan + dry-run read-back (full scan)"
        )
    if coverage.status == "partial":
        suffix = "; keyed dry-run read-back" if keyed else "; no keyed query protocol"
        return f"partial ({coverage.reason}){suffix}"
    return f"{coverage.status} ({coverage.reason})"


def _warehouse_state(name: str) -> str:
    module_name = "drt.state.warehouse" if name == "postgres" else f"drt.state.warehouse_{name}"
    try:
        module = import_module(module_name)
    except ModuleNotFoundError:
        return "no"
    prefix = {
        "postgres": "Postgres",
        "bigquery": "BigQuery",
    }.get(name, name.title().replace("_", ""))
    required = (
        f"{prefix}WarehouseStateStore",
        f"{prefix}WarehouseHistoryStore",
        f"{prefix}WarehouseDlqBackend",
    )
    return (
        "yes (state / history / DLQ)" if all(hasattr(module, item) for item in required) else "no"
    )


def _query_tagging(implementation: type[Any]) -> str:
    source = _source_text(implementation)
    if "_labels" in source:
        return "yes (SQL comment + BigQuery labels)"
    if "QUERY_TAG" in source:
        return "yes (SQL comment + native session tags)"
    return "yes (SQL comment)" if "tagged_cursor" in source or "tag_query" in source else "no"


def _guards(implementation: object, modes: set[str], implementation_class: type[Any]) -> str:
    if "mirror" in modes and (
        callable(getattr(implementation, "_supports_runtime_delete_guards", None))
        or "delete_guards_enabled" in _source_text(implementation_class)
    ):
        return "yes (engine guards + runtime delete/swap guards)"
    return "yes (engine create/update/delete guards)"


def build_capabilities() -> tuple[Capabilities, ...]:
    rows: list[Capabilities] = []
    for name in registered_matrix_destinations():
        config_class, implementation_ref = registry._destination_registry[name]
        implementation_class = (
            implementation_ref.resolve()
            if isinstance(implementation_ref, registry._LazyConnector)
            else implementation_ref
        )
        implementation = implementation_class()
        source_ref = registry._source_registry[name][1]
        source_class = (
            source_ref.resolve() if isinstance(source_ref, registry._LazyConnector) else source_ref
        )
        source = source_class()
        mode_values = set(_literal_field_values(config_class, "mode"))
        if not mode_values:
            mode_values = set(_write_modes(config_class, implementation_class).split(" / "))
        advanced_modes = (
            implementation.supported_modes()
            if isinstance(implementation, ModeCapable)
            else frozenset()
        )
        modes = mode_values | set(advanced_modes)
        source_diff = isinstance(source, ManagedTableCapable) and isinstance(
            source, SnapshotDiffSource
        )
        if isinstance(source, SqlHookSource) and isinstance(implementation, SqlHookDestination):
            hooks = "pre_extract + post_load"
        elif isinstance(source, SqlHookSource):
            hooks = "pre_extract"
        elif isinstance(implementation, SqlHookDestination):
            hooks = "post_load"
        else:
            hooks = "no"
        rows.append(
            Capabilities(
                name=name,
                write_modes=_write_modes(config_class, implementation_class),
                replace=_replace_strategies(implementation_class, modes),
                mirror=_mirror_capabilities(implementation_class, modes),
                managed_tables=_managed_tables(config_class, implementation),
                plan_readback=_plan_readback(
                    name, implementation, config_class.model_construct(type=name)
                ),
                snapshot_diff=(
                    "yes (source ManagedTableCapable + SnapshotDiffSource)" if source_diff else "no"
                ),
                warehouse_state=_warehouse_state(name),
                hooks=hooks,
                fill_empty=(
                    "yes (" + ", ".join(sorted(implementation.supported_write_policies())) + ")"
                    if isinstance(implementation, WritePolicyCapable)
                    else "no"
                ),
                match_policy=(
                    "yes (" + ", ".join(sorted(implementation.supported_match_policies())) + ")"
                    if isinstance(implementation, MatchPolicyCapable)
                    else "no"
                ),
                query_tagging=_query_tagging(implementation_class),
                guards=_guards(implementation, set(advanced_modes), implementation_class),
            )
        )
    return tuple(rows)


def load_evidence(path: Path = EVIDENCE) -> dict[str, Evidence]:
    raw = yaml.safe_load(path.read_text())
    if not isinstance(raw, Mapping) or not isinstance(raw.get("destinations"), Mapping):
        raise ValueError(f"{path} must contain a destinations mapping")
    entries = raw["destinations"]
    destinations = registered_matrix_destinations()
    unknown = sorted(set(entries) - set(destinations))
    missing = sorted(set(destinations) - set(entries))
    if unknown or missing:
        detail = []
        if unknown:
            detail.append("unknown destinations: " + ", ".join(unknown))
        if missing:
            detail.append("missing destinations: " + ", ".join(missing))
        raise ValueError("; ".join(detail))
    result: dict[str, Evidence] = {}
    referenced_tests: set[str] = set()
    for name in destinations:
        entry = entries[name]
        if not isinstance(entry, Mapping) or not isinstance(entry.get("evidence_tier"), str):
            raise ValueError(f"{path}: {name} needs a string evidence_tier")
        tests = entry.get("tests", [])
        notes = entry.get("notes", [])
        if not isinstance(tests, list) or not all(isinstance(item, str) for item in tests):
            raise ValueError(f"{path}: {name}.tests must be a list of strings")
        missing_tests = [item for item in tests if not (ROOT / item).is_file()]
        if missing_tests:
            raise ValueError(f"{path}: {name}.tests has missing files: {', '.join(missing_tests)}")
        if not isinstance(notes, list) or not all(isinstance(item, str) for item in notes):
            raise ValueError(f"{path}: {name}.notes must be a list of strings")
        referenced_tests.update(tests)
        result[name] = Evidence(entry["evidence_tier"], tuple(tests), tuple(notes))

    exclusions = raw.get("excluded_tests", {})
    if not isinstance(exclusions, Mapping) or not all(
        isinstance(item, str) for item in exclusions.values()
    ):
        raise ValueError(f"{path}: excluded_tests must map paths to reasons")
    missing_excluded = [item for item in exclusions if not (ROOT / item).is_file()]
    if missing_excluded:
        raise ValueError(f"{path}: excluded_tests has missing files: {', '.join(missing_excluded)}")

    required_tests = {
        str(item.relative_to(ROOT))
        for directory, pattern in (
            (ROOT / "tests" / "integration" / "local_sql", "test_*.py"),
            (ROOT / "tests" / "integration" / "dwh", "test_*_smoke.py"),
        )
        for item in directory.glob(pattern)
        if item.is_file()
    }
    uncovered = sorted(required_tests - referenced_tests - set(exclusions))
    if uncovered:
        raise ValueError(
            f"{path}: real-engine test files are not referenced or excluded: {', '.join(uncovered)}"
        )
    stale_exclusions = sorted(set(exclusions) - required_tests)
    if stale_exclusions:
        raise ValueError(
            f"{path}: excluded_tests contains files outside the real-engine test set: "
            + ", ".join(stale_exclusions)
        )
    return result


def _cell(value: str) -> str:
    return value.replace("|", "\\|").replace("\n", "<br>")


def render(evidence: Mapping[str, Evidence] | None = None) -> str:
    evidence = dict(evidence or load_evidence())
    rows = build_capabilities()
    lines = [
        "# Destination capability matrix",
        "",
        "<!-- Generated by scripts/gen_capability_matrix.py from runtime capability Protocols, "
        "the connector registry, drt/engine/plan_coverage.py, and "
        "scripts/capability_matrix_evidence.yml. Do not edit by hand. -->",
        "",
        "This matrix covers the SQL and warehouse destinations with comparable table-write "
        "semantics. Capability cells are generated from the registered implementation and "
        "runtime-checkable Protocols; plan status comes from `drt.engine.plan_coverage`. "
        "The evidence tier, test file list, and caveats are the small hand-maintained input "
        "in `scripts/capability_matrix_evidence.yml`.",
        "",
        "`insert` is append; `merge` is keyed upsert. `—` means the destination does not "
        "declare or implement that capability. `scope` is the mirror scope restriction, "
        "not a separate mirror strategy.",
        "",
        "## Write, schema, and read-back capabilities",
        "",
        "| Destination | Insert / merge | Replace (truncate / swap) | Mirror strategies / scope | "
        "Managed destination table / `on_schema_change` | Plan / dry-run read-back | "
        "Source snapshot-diff | Warehouse state / history / DLQ |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        values = (
            f"`{row.name}`",
            row.write_modes,
            row.replace,
            row.mirror,
            row.managed_tables,
            row.plan_readback,
            row.snapshot_diff,
            row.warehouse_state,
        )
        lines.append("| " + " | ".join(_cell(value) for value in values) + " |")
    lines += [
        "",
        "## Cross-cutting capabilities",
        "",
        "| Destination | Hooks (`pre_extract` / `post_load`) | `write_policy: fill_empty` | "
        "`match_policy` | Query tagging | Guards |",
        "|---|---|---|---|---|---|",
    ]
    for row in rows:
        values = (
            f"`{row.name}`",
            row.hooks,
            row.fill_empty,
            row.match_policy,
            row.query_tagging,
            row.guards,
        )
        lines.append("| " + " | ".join(_cell(value) for value in values) + " |")
    lines += [
        "",
        "## Test evidence and notes",
        "",
        "| Destination | Evidence tier | Test files | Notes |",
        "|---|---|---|---|",
    ]
    for row in rows:
        item = evidence[row.name]
        tests = "<br>".join(f"`{test}`" for test in item.tests) or "—"
        notes = "<br>".join(item.notes) or "—"
        lines.append(f"| `{row.name}` | {_cell(item.tier)} | {tests} | {_cell(notes)} |")
    lines += [
        "",
        "## How to keep this page current",
        "",
        "When a capability or connector implementation changes, run "
        "`python scripts/gen_capability_matrix.py`. "
        "CI runs the same command with `--check`; a stale committed page fails the drift check. "
        "Only test evidence and explanatory notes belong in the YAML input. Its destination "
        "keys are validated against the registered SQL/warehouse destinations; intentionally "
        "excluded destinations and excluded real-engine tests must carry a reason.",
        "",
    ]
    return "\n".join(lines)


def main(argv: list[str]) -> int:
    text = render()
    if "--check" in argv:
        if not DOC.exists() or DOC.read_text() != text:
            print(f"{DOC} is stale; run: python scripts/gen_capability_matrix.py", file=sys.stderr)
            return 1
        return 0
    DOC.write_text(text)
    print(f"wrote {DOC}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
