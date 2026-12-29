"""YAML config parser for drt project and sync definitions."""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import yaml
from pydantic import ValidationError
from pydantic_core import InitErrorDetails, PydanticCustomError

from drt.config.ai_prompt import load_context_blocks, load_prompt_file
from drt.config.models import ColumnConfig, DuckDBDestinationConfig, ProjectConfig, SyncConfig
from drt.config.vars import expand_vars, has_var_template, render_vars, resolve_vars

if TYPE_CHECKING:
    from drt.integrations.dbt import ManifestCache
    from drt.mcp._context import DescriptorSafeManifestPath

_ENV_VAR_PATTERN = re.compile(r"\$\{([^}]+)\}")


def _expand_env_vars_in_str(value: str) -> str:
    """Expand ``${VAR}`` placeholders in a single string.

    Raises ``ValueError`` if a referenced variable is not set.
    """

    def _replace(match: re.Match[str]) -> str:
        var = match.group(1)
        val = os.environ.get(var)
        if val is None:
            raise ValueError(f"Environment variable ${{{var}}} is not set")
        return val

    return _ENV_VAR_PATTERN.sub(_replace, value)


def expand_env_vars(data: Any) -> Any:
    """Recursively expand ``${VAR}`` in all string values of a parsed YAML tree.

    Dicts, lists, and nested structures are walked. Non-string leaves
    are returned unchanged.  Raises ``ValueError`` for unset variables.
    """
    if isinstance(data, str):
        return _expand_env_vars_in_str(data)
    if isinstance(data, dict):
        return {k: expand_env_vars(v) for k, v in data.items()}
    if isinstance(data, list):
        return [expand_env_vars(item) for item in data]
    return data


@dataclass
class SyncLoadResult:
    """Result of loading sync YAML files — valid syncs, errors, and warnings.

    ``selection_candidates`` also retains schema-valid syncs that fail a
    later dbt-contract or model-template check.  Validation commands can still
    resolve their name/tag/destination/state selectors without treating those
    candidates as runnable, valid syncs.
    """

    syncs: list[SyncConfig] = field(default_factory=list)
    errors: dict[str, list[str]] = field(default_factory=dict)
    deprecations: dict[str, list[dict[str, str]]] = field(default_factory=dict)
    warnings: dict[str, list[str]] = field(default_factory=dict)
    selection_candidates: list[SyncConfig] = field(default_factory=list)

    def __post_init__(self) -> None:
        # Preserve compatibility for callers/tests that construct the result
        # directly with only the pre-existing ``syncs`` field.
        if self.syncs and not self.selection_candidates:
            self.selection_candidates = list(self.syncs)


class ConfigValidationError(ValueError):
    """Content-free hook-expansion failure."""


class ConfigYamlError(yaml.YAMLError, ValueError):
    """Content-free YAML parse failure for a project or sync file.

    This deliberately inherits both exception types so existing callers that
    catch either PyYAML errors or configuration ``ValueError`` instances keep
    working.  ``diagnostic`` is the only retained detail; the original PyYAML
    exception, including its source buffer and context, is never attached.
    """

    def __init__(self, diagnostic: str) -> None:
        self.diagnostic = diagnostic
        super().__init__(diagnostic)


class HookValidationError(ValidationError):
    """Pydantic-compatible hook failure with expanded input omitted.

    Hook SQL may contain values expanded from the environment, and Pydantic's
    normal exception string includes the rejected input.  Rebuilding only
    hook-bearing failures keeps ``except ValidationError`` and ``.errors()``
    compatibility while ensuring the exception itself is safe at boundaries
    that historically stringify ``ValueError`` instances.
    """

    def __str__(self) -> str:
        return format_validation_error(self)


def _yaml_error_message(path: Path, exc: yaml.YAMLError) -> str:
    """Return a content-free YAML diagnostic for a loader boundary.

    PyYAML's exception string includes source snippets. Only the file name and
    parser-provided location are safe to expose.
    """
    message = f"{path.name}: invalid YAML"
    mark = getattr(exc, "problem_mark", None)
    if mark is not None:
        message += f" at line {mark.line + 1}, column {mark.column + 1}"
    return message


def _load_strict_yaml(path: Path) -> Any:
    """Load YAML with a content-free diagnostic for every parser failure.

    The safe diagnostic is constructed from ``problem_mark`` inside the
    handler, but the dedicated exception is instantiated and raised after the
    handler has ended. That keeps the original PyYAML exception out of both
    ``__context__`` and the retained exception object.
    """
    with path.open() as stream:
        data: Any = None
        safe_message: str | None = None
        try:
            data = yaml.safe_load(stream)
        except yaml.YAMLError as exc:
            safe_message = _yaml_error_message(path, exc)
    if safe_message is not None:
        raise ConfigYamlError(safe_message)
    return data


def _expand_hook_env_vars(data: Any, *, prefix: str) -> Any:
    """Expand hook ``${ENV}`` values without disclosing missing names."""
    if isinstance(data, list):
        expanded_items = []
        safe_error: ConfigValidationError | None = None
        for index, item in enumerate(data, start=1):
            try:
                expanded_items.append(expand_env_vars(item))
            except ValueError:
                safe_error = ConfigValidationError(
                    f"{prefix}[{index}]: an environment variable referenced by the hook is not set"
                )
                break
        if safe_error is not None:
            raise safe_error from None
        return expanded_items
    if not isinstance(data, dict):
        safe_error = None
        try:
            return expand_env_vars(data)
        except ValueError:
            safe_error = ConfigValidationError(
                f"{prefix}: an environment variable referenced by the hook is not set"
            )
        if safe_error is not None:
            raise safe_error from None
    expanded = dict(data)
    for phase, statements in data.items():
        if not isinstance(statements, list):
            safe_error = None
            try:
                expanded[phase] = expand_env_vars(statements)
            except ValueError:
                location = f"{prefix}.{phase}" if prefix else str(phase)
                safe_error = ConfigValidationError(
                    f"{location}[1]: an environment variable referenced by the hook is not set"
                )
            if safe_error is not None:
                raise safe_error from None
            continue
        expanded_statements = []
        for index, statement in enumerate(statements, start=1):
            safe_error = None
            try:
                expanded_statements.append(expand_env_vars(statement))
            except ValueError:
                location = f"{prefix}.{phase}" if prefix else str(phase)
                safe_error = ConfigValidationError(
                    f"{location}[{index}]: an environment variable referenced "
                    "by the hook is not set"
                )
            if safe_error is not None:
                raise safe_error from None
        expanded[phase] = expanded_statements
    return expanded


def _expand_sync_env_vars(data: Any) -> Any:
    """Expand sync YAML, applying content-free diagnostics inside hooks."""
    if not isinstance(data, dict):
        return expand_env_vars(data)
    expanded = dict(data)
    sync = data.get("sync")
    if isinstance(sync, dict) and "hooks" in sync:
        sync_without_hooks = {key: value for key, value in sync.items() if key != "hooks"}
        ai = sync_without_hooks.get("ai")
        prompt_file: Any = None
        context: Any = None
        has_prompt_file = isinstance(ai, dict) and "prompt_file" in ai
        has_context = isinstance(ai, dict) and "context" in ai
        if isinstance(ai, dict) and "prompt_file" in ai:
            ai = dict(ai)
            prompt_file = ai.pop("prompt_file")
        if isinstance(ai, dict) and "context" in ai:
            ai = dict(ai)
            context = ai.pop("context")
        if has_prompt_file or has_context:
            sync_without_hooks["ai"] = ai
        expanded_sync = expand_env_vars(sync_without_hooks)
        if has_prompt_file:
            assert isinstance(expanded_sync.get("ai"), dict)
            expanded_sync["ai"]["prompt_file"] = prompt_file
        if has_context:
            assert isinstance(expanded_sync.get("ai"), dict)
            expanded_sync["ai"]["context"] = context
        expanded["sync"] = {
            **expanded_sync,
            "hooks": _expand_hook_env_vars(sync["hooks"], prefix="sync.hooks"),
        }
    for key, value in data.items():
        if key != "sync":
            expanded[key] = expand_env_vars(value)
        elif not isinstance(sync, dict) or "hooks" not in sync:
            if isinstance(value, dict) and isinstance(value.get("ai"), dict):
                sync_value = dict(value)
                ai = dict(sync_value["ai"])
                prompt_file = ai.pop("prompt_file", None)
                context = ai.pop("context", None)
                sync_value["ai"] = expand_env_vars(ai)
                if prompt_file is not None:
                    sync_value["ai"]["prompt_file"] = prompt_file
                if context is not None:
                    sync_value["ai"]["context"] = context
                expanded[key] = sync_value
            else:
                expanded[key] = expand_env_vars(value)
    return expanded


def _manifest_path(
    project_dir: Path, manifest_path: Path | DescriptorSafeManifestPath | None
) -> Path | DescriptorSafeManifestPath:
    if manifest_path is None:
        return project_dir / "target" / "manifest.json"
    return manifest_path if manifest_path.is_absolute() else project_dir / manifest_path


def _resolve_destination_paths(sync: SyncConfig, project_dir: Path) -> SyncConfig:
    """Resolve local DuckDB destination paths against the project root.

    This mirrors ``resolve_profile_paths`` for the source profile. The
    destination protocol intentionally receives only its config, so resolving
    at project-load time keeps direct destination calls simple and makes every
    CLI/MCP/integration entry point use the same path.
    """
    destination = sync.destination
    if not isinstance(destination, DuckDBDestinationConfig):
        return sync
    database = destination.database
    if database == ":memory:" or Path(database).is_absolute():
        return sync
    try:
        base = project_dir.resolve()
        resolved = (base / database).resolve()
    except (OSError, RuntimeError) as exc:
        raise ValueError(
            f"Cannot resolve DuckDB destination database path {database!r} under "
            f"{project_dir}: {exc}"
        ) from exc
    if not resolved.is_relative_to(base):
        raise ValueError(
            f"Relative DuckDB destination database path {database!r} escapes project "
            f"directory {project_dir}."
        )
    return sync.model_copy(
        update={"destination": destination.model_copy(update={"database": str(resolved)})}
    )


def _dbt_disagreement(
    model_name: str, authored: list[ColumnConfig], derived: list[ColumnConfig]
) -> str | None:
    """Describe a hand-written/dbt disagreement; authored columns still win."""
    from drt.integrations.dbt import _safe

    authored_by_name = {column.name: column for column in authored}
    derived_by_name = {column.name: column for column in derived}
    details: list[str] = []
    only_authored = sorted(authored_by_name.keys() - derived_by_name.keys())
    only_dbt = sorted(derived_by_name.keys() - authored_by_name.keys())
    if only_authored:
        details.append("only hand-written: " + ", ".join(only_authored))
    if only_dbt:
        details.append("only in dbt: " + ", ".join(_safe(name) for name in only_dbt))
    for name in sorted(authored_by_name.keys() & derived_by_name.keys()):
        authored_column = authored_by_name[name]
        dbt_column = derived_by_name[name]
        if authored_column.type != dbt_column.type:
            details.append(
                f"{name} type is {authored_column.type} (hand-written) vs {dbt_column.type} (dbt)"
            )
        if authored_column.description != dbt_column.description:
            details.append(f"{name} description differs")
    if not details:
        return None
    return (
        f"hand-written columns override dbt model {model_name!r}, but disagree with its "
        f"manifest declaration ({'; '.join(details)})"
    )


def _resolve_dbt_contract(
    sync: SyncConfig,
    project_dir: Path,
    manifest_path: Path | DescriptorSafeManifestPath | None,
    manifest_cache: ManifestCache,
) -> tuple[SyncConfig, str | None]:
    """Resolve ``contract.source: dbt`` once into ordinary ``columns``."""
    if sync.contract is None or sync.contract.source != "dbt":
        return sync, None

    from drt.engine.resolver import parse_ref
    from drt.integrations.dbt import _safe, resolve_contract_from_manifest

    model_name = parse_ref(sync.model)
    if model_name is None:
        raise ValueError(
            f"contract.source: dbt requires model: ref('model_name'); got {sync.model!r}."
        )
    if (project_dir / "syncs" / "models" / f"{model_name}.sql").is_file():
        raise ValueError(
            f"contract.source: dbt cannot be used with ref({model_name!r}): the local SQL "
            f"override syncs/models/{model_name}.sql runs instead of the dbt model, so the "
            "dbt contract would describe a different query. Write columns: by hand."
        )
    path = _manifest_path(project_dir, manifest_path)
    try:
        dbt_model = resolve_contract_from_manifest(model_name, path, manifest_cache)
    except FileNotFoundError as exc:
        raise ValueError(str(exc)) from exc

    derived = []
    for column in dbt_model.columns:
        derived_column = ColumnConfig(
            name=column.name, type=column.type, description=column.description
        )
        # Matching must use the exact manifest name. Only its diagnostic form is
        # sanitized, preserving hand-written ColumnConfig names verbatim.
        derived_column._diagnostic_name = _safe(column.name)
        derived.append(derived_column)
    names = [column.name for column in derived]
    duplicates = sorted({name for name in names if names.count(name) > 1})
    if duplicates:
        raise ValueError(
            f"dbt model {model_name!r} declares duplicate column name(s): "
            + ", ".join(repr(_safe(name)) for name in duplicates)
        )

    authored = sync.columns
    warning = _dbt_disagreement(model_name, authored, derived) if authored is not None else None
    resolved = sync.model_copy(update={"columns": authored or derived})
    resolved._dbt_relation_name = dbt_model.relation_name
    resolved._dbt_contract_resolved = True
    resolved._columns_source = "declared" if authored is not None else "dbt"
    return resolved, warning


def _format_validation_errors(exc: ValidationError) -> list[str]:
    """Convert a ValidationError without retaining expanded config input."""
    messages: list[str] = []
    for err in exc.errors(include_input=False, include_url=False):
        loc = " → ".join(str(part) for part in err["loc"]) if err["loc"] else "(root)"
        messages.append(f"{loc}: {err['msg']}")
    return messages


def format_validation_error(exc: ValidationError) -> str:
    """Return boundary-safe Pydantic diagnostics as one user-facing string."""
    return "; ".join(_format_validation_errors(exc))


def safe_hook_validation_error(exc: ValidationError) -> HookValidationError:
    """Return a Pydantic-compatible error without expanded hook input.

    ``ValidationError.__str__`` includes ``input_value`` and can therefore
    disclose values expanded from ``${ENV}``, including complete hook SQL.
    The reconstructed error deliberately has ``None`` inputs and preserves
    only locations, types, and messages.  In particular it never copies
    validator ``ctx``: Pydantic's ``value_error`` context contains the
    original validator exception, whose chain may retain Jinja source.
    Ordinary non-hook
    configuration failures are never passed here: strict loaders re-raise the
    original ``ValidationError`` as their established public contract.
    """
    line_errors = [
        cast(
            InitErrorDetails,
            {
                "type": PydanticCustomError(str(error["type"]), str(error["msg"])),
                "loc": tuple(error["loc"]),
                "input": None,
            },
        )
        for error in exc.errors(include_input=False, include_url=False)
    ]
    return HookValidationError.from_exception_data(exc.title, line_errors)


def _project_has_hooks(data: Any) -> bool:
    return isinstance(data, dict) and any(phase in data for phase in ("on_run_start", "on_run_end"))


def _sync_has_hooks(data: Any) -> bool:
    if not isinstance(data, dict):
        return False
    sync = data.get("sync")
    return isinstance(sync, dict) and "hooks" in sync


def _check_deprecated_keys(data: dict[str, Any]) -> list[dict[str, str]]:
    """Check for deprecated sync keys in the raw YAML data.

    Returns a list of deprecation warnings for the given sync.
    """
    from drt.deprecations import DEPRECATED_SYNC_KEYS

    warnings: list[dict[str, str]] = []

    # Check top-level sync options
    sync_config = data.get("sync", {})
    if isinstance(sync_config, dict):
        for deprecated_key, feature in DEPRECATED_SYNC_KEYS.items():
            if deprecated_key in sync_config:
                warnings.append(
                    {
                        "key": f"sync.{deprecated_key}",
                        "replacement": feature.replacement,
                        "removed_in": feature.removed_in,
                        "docs_link": feature.docs_link or "",
                    }
                )

    return warnings


def _emit_config_changed(*, source: str, project_dir: Path, **details: Any) -> None:
    """Emit a ``config_changed`` audit event (#299, ADR 0008) — no-op under
    the OSS default (``NoOpAuditLogger``).

    Wrapped in a broad try/except: a logging failure — an unreachable
    audit sink, say — must never turn successful config loading into a
    CLI failure. This catch is the enforcement of ``AuditLogger.log_event``'s
    documented best-effort contract (caught in Codex review on this PR: the
    unguarded call previously let an audit-sink error break the operation
    being audited).
    """
    from datetime import datetime, timezone

    from drt.observability.audit import AuditEvent, get_audit_logger

    try:
        get_audit_logger().log_event(
            AuditEvent(
                event_type="config_changed",
                timestamp=datetime.now(timezone.utc).isoformat(),
                details={"source": source, "project_dir": str(project_dir), **details},
            )
        )
    except Exception as exc:  # noqa: BLE001 — fire-and-forget contract
        logging.getLogger(__name__).warning("audit log_event failed: %s", exc)


def load_project(project_dir: Path = Path(".")) -> ProjectConfig:
    """Load and validate drt_project.yml."""
    config_path = project_dir / "drt_project.yml"
    if not config_path.exists():
        raise FileNotFoundError(
            f"drt_project.yml not found in {project_dir}. Run `drt init` first."
        )
    data = _load_strict_yaml(config_path)
    # Project hook fields share sync-hook trust semantics: ${ENV_VAR} is trusted
    # deployment configuration, while SQL Jinja remains untouched for the
    # strict phase-aware renderer. Existing project fields keep their behavior.
    if isinstance(data, dict):
        for phase in ("on_run_start", "on_run_end"):
            if phase in data:
                data[phase] = _expand_hook_env_vars({phase: data[phase]}, prefix="")[phase]
    hook_error: HookValidationError | None = None
    try:
        project = ProjectConfig.model_validate(data)
    except ValidationError as exc:
        if _project_has_hooks(data):
            hook_error = safe_hook_validation_error(exc)
        else:
            raise
    if hook_error is not None:
        raise hook_error from None

    # Enterprise audit extension point (#299, ADR 0008) — ADR 0008 names
    # both load_syncs and load_project as config_changed's trigger points;
    # this is the load_project half, covering direct callers that never go
    # through load_syncs (e.g. `drt status`'s own load_project() call,
    # caught missing in Codex review on this PR). Also fires from
    # project_vars()'s best-effort call below — a config read is a config
    # read, regardless of how many CLI paths lead to it.
    _emit_config_changed(source="load_project", project_dir=project_dir)
    return project


def expand_sync_vars(data: Any, variables: dict[str, Any]) -> Any:
    """Render ``var()`` in a sync's YAML string fields, leaving ``model:`` alone.

    Model SQL shares its template surface with ``{{ cursor_value }}`` /
    ``{{ watermark }}``, which only :func:`drt.engine.resolver.resolve_model_ref`
    can supply. Rendering the model here would resolve ``var()`` but blank the
    cursor template (undefined at load time), silently breaking an incremental
    predicate — so the resolver owns the whole SQL template surface, and this
    owns the rest of the YAML.
    """
    if not isinstance(data, dict):
        return expand_vars(data, variables)
    expanded: dict[Any, Any] = {}
    for key, value in data.items():
        if key == "model":
            expanded[key] = value
            continue
        if key == "sync" and isinstance(value, dict) and "hooks" in value:
            sync_value = dict(value)
            # Hook SQL (and its timeout policy) is locally authored executable
            # configuration.  Invocation vars must never rewrite it.  ${ENV}
            # has already expanded in the preceding parser pass.
            hooks = sync_value.pop("hooks")
            ai = sync_value.get("ai")
            prompt_file: Any = None
            context: Any = None
            if isinstance(ai, dict) and "prompt_file" in ai:
                ai = dict(ai)
                prompt_file = ai.pop("prompt_file")
            if isinstance(ai, dict) and "context" in ai:
                ai = dict(ai)
                context = ai.pop("context")
            if prompt_file is not None or context is not None:
                sync_value["ai"] = ai
            expanded_sync = expand_vars(sync_value, variables)
            if prompt_file is not None:
                assert isinstance(expanded_sync.get("ai"), dict)
                expanded_sync["ai"]["prompt_file"] = prompt_file
            if context is not None:
                assert isinstance(expanded_sync.get("ai"), dict)
                expanded_sync["ai"]["context"] = context
            expanded[key] = {**expanded_sync, "hooks": hooks}
            continue
        if key == "sync" and isinstance(value, dict) and isinstance(value.get("ai"), dict):
            sync_value = dict(value)
            ai = dict(sync_value["ai"])
            prompt_file = ai.pop("prompt_file", None)
            context = ai.pop("context", None)
            sync_value["ai"] = expand_vars(ai, variables)
            if prompt_file is not None:
                sync_value["ai"]["prompt_file"] = prompt_file
            if context is not None:
                sync_value["ai"]["context"] = context
            expanded[key] = sync_value
            continue
        expanded[key] = expand_vars(value, variables)
    return expanded


def project_vars(
    project_dir: Path = Path("."), cli_vars: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Resolve the project's vars (#783): ``vars:`` block < ``DRT_VAR_*`` < *cli_vars*.

    Best-effort on the project file: a directory with syncs but no (or an
    invalid) ``drt_project.yml`` still resolves vars from the environment and
    ``cli_vars``, so loading syncs never starts requiring a project file.
    """
    declared: dict[str, Any] = {}
    try:
        declared = load_project(project_dir).vars
    except (FileNotFoundError, ValidationError, ValueError, yaml.YAMLError):
        pass  # no/invalid project file — env + CLI vars still apply
    return resolve_vars(declared, cli_vars)


def load_syncs(
    project_dir: Path = Path("."),
    vars: dict[str, Any] | None = None,
    manifest_path: Path | DescriptorSafeManifestPath | None = None,
) -> list[SyncConfig]:
    """Load and validate all sync YAML files from syncs/.

    Raises ``ValidationError`` on the first invalid file (original behaviour).
    ``vars`` overrides the resolved project vars (#783) — pass the ``--vars``
    result; omit it to resolve from ``drt_project.yml`` + ``DRT_VAR_*``.
    """
    syncs_dir = project_dir / "syncs"
    if not syncs_dir.exists():
        return []
    resolved = vars if vars is not None else project_vars(project_dir)
    syncs = []
    manifest_cache: ManifestCache = {}
    for path in sorted(syncs_dir.glob("*.yml")):
        data = _load_strict_yaml(path)
        data = _expand_sync_env_vars(data)
        data = expand_sync_vars(data, resolved)
        hook_error: HookValidationError | None = None
        try:
            sync = _resolve_destination_paths(SyncConfig.model_validate(data), project_dir)
            if sync.sync.ai is not None and sync.sync.ai.prompt_file is not None:
                sync.sync.ai._prompt_file_info = load_prompt_file(
                    project_dir, sync.sync.ai.prompt_file
                )
            if sync.sync.ai is not None and sync.sync.ai.context:
                sync.sync.ai._context_info = load_context_blocks(project_dir, sync.sync.ai.context)
        except ValidationError as exc:
            if _sync_has_hooks(data):
                hook_error = safe_hook_validation_error(exc)
            else:
                raise
        if hook_error is not None:
            raise hook_error from None
        sync, _warning = _resolve_dbt_contract(sync, project_dir, manifest_path, manifest_cache)
        syncs.append(sync)

    # Enterprise audit extension point (#299, ADR 0008) — fires once per
    # successful load, not per file. project_vars(project_dir)'s own
    # best-effort load_project() call above may have already fired a
    # separate "load_project" event if drt_project.yml exists; this one is
    # the "load_syncs" half, distinguished by `source` in details.
    _emit_config_changed(source="load_syncs", project_dir=project_dir, sync_count=len(syncs))
    return syncs


def load_syncs_safe(
    project_dir: Path = Path("."),
    vars: dict[str, Any] | None = None,
    manifest_path: Path | DescriptorSafeManifestPath | None = None,
) -> SyncLoadResult:
    """Load sync YAML files, collecting errors instead of raising.

    An undefined ``var()`` without a default lands in ``errors`` for that file
    (``VarError`` subclasses ``ValueError``), so ``drt validate`` reports it.
    """
    syncs_dir = project_dir / "syncs"
    if not syncs_dir.exists():
        return SyncLoadResult()
    resolved = vars if vars is not None else project_vars(project_dir)
    result = SyncLoadResult()
    manifest_cache: ManifestCache = {}
    for path in sorted(syncs_dir.glob("*.yml")):
        candidate: SyncConfig | None = None
        try:
            data = _load_strict_yaml(path)
            data = _expand_sync_env_vars(data)
            data = expand_sync_vars(data, resolved)
            # Check for deprecated keys before validation
            deprecations = _check_deprecated_keys(data)
            sync = _resolve_destination_paths(SyncConfig.model_validate(data), project_dir)
            if sync.sync.ai is not None and sync.sync.ai.prompt_file is not None:
                sync.sync.ai._prompt_file_info = load_prompt_file(
                    project_dir, sync.sync.ai.prompt_file
                )
            if sync.sync.ai is not None and sync.sync.ai.context:
                sync.sync.ai._context_info = load_context_blocks(project_dir, sync.sync.ai.context)
            candidate = sync
            result.selection_candidates.append(candidate)
            sync, dbt_warning = _resolve_dbt_contract(
                sync, project_dir, manifest_path, manifest_cache
            )
            # Successful dbt resolution enriches the fingerprint candidate.
            # If resolution failed, the original schema-valid candidate stays
            # available for selector metadata without entering ``syncs``.
            result.selection_candidates[-1] = sync
            # `model:` is rendered by the resolver at run time (it owns
            # cursor_value too), so trial-render it here purely to surface an
            # undefined var now rather than mid-run — the output is discarded.
            if has_var_template(sync.model):
                render_vars(sync.model, resolved)
            if deprecations:
                # Store deprecations using the actual sync name, not the file name
                result.deprecations[sync.name] = deprecations
            if dbt_warning is not None:
                result.warnings.setdefault(sync.name, []).append(dbt_warning)
            result.syncs.append(sync)
        except ConfigYamlError as exc:
            result.errors[path.stem] = [exc.diagnostic]
        except (ValidationError, ValueError) as e:
            error_name = candidate.name if candidate is not None else path.stem
            if isinstance(e, ValidationError):
                result.errors[error_name] = _format_validation_errors(e)
            else:
                result.errors[error_name] = [str(e)]
    return result
