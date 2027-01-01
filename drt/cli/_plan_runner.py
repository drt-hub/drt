"""Shared path that computes a plan, used by ``drt plan`` and ``drt apply``.

``drt apply`` verifies a plan by recomputing it, so both commands must go
through exactly the same code or "the plan still matches" would mean nothing.
"""

from __future__ import annotations

import dataclasses
import os
import secrets
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import ValidationError

from drt import __version__
from drt.cli._helpers import (
    get_destination,
    get_source,
    get_watermark_storage,
    resolve_profile_name,
)
from drt.config.models import SyncConfig
from drt.config.sync_options import ensure_ai_exact_replay_policy, ensure_ai_review_write_policy
from drt.destinations.base import writes_disabled_reason
from drt.engine.diff import DiffResult
from drt.engine.plan import (
    Plan,
    build_plan,
    canonical_sync_dump,
    config_hash,
    hash_value,
    unsupported_reason,
)

if TYPE_CHECKING:
    from drt.mcp._context import DescriptorSafeManifestPath


class PlanCliError(Exception):
    """A user-facing failure; the command prints the message and exits 1."""


@dataclass
class PlanContext:
    plan: Plan
    sync: SyncConfig
    project: Any
    profile: Any
    state_bundle: Any
    project_vars: dict[str, Any] | None
    # In-memory only (never written to plan.json): the window the plan was
    # computed over, so `drt apply` can run the same window.
    cursor_value_used: str | None = None
    # In-memory only and populated solely for ``plan --include-values``.
    # Rows are already through all destination-facing transforms, including
    # run-specific metadata columns from the plan run.
    payload_records: list[dict[str, Any]] | None = None


def sync_fingerprint(
    sync: SyncConfig,
    project_dir: Path = Path("."),
    *,
    project: Any | None = None,
    plan_key: bytes | None = None,
) -> str:
    """Hash config without ever storing hook SQL in the plan artifact."""
    from drt.config.fingerprint import resolved_sync_fingerprint
    from drt.config.hooks import configured_hook_phases, hook_config_digest

    from_files = resolved_sync_fingerprint(sync, project_dir)
    base = f"sha256:{from_files}" if from_files else config_hash(sync)
    if project is None or plan_key is None:
        return base
    hook_digest = hook_config_digest(project, sync, key=plan_key)
    if hook_digest is None:
        return base
    return hash_value(
        {
            "config": base,
            "hook_digest": hook_digest,
            "hook_phases": configured_hook_phases(project, sync),
        },
        plan_key,
    )


def hook_binding(
    project: Any, sync: SyncConfig, plan_key: bytes
) -> tuple[str | None, tuple[str, ...]]:
    """Return SQL-free hook metadata to bind a plan to its hook configuration."""
    from drt.config.hooks import configured_hook_phases, hook_config_digest

    phases = configured_hook_phases(project, sync)
    return hook_config_digest(project, sync, key=plan_key), phases


def load_plan_key(project_dir: Path = Path(".")) -> bytes:
    """The secret that keys every hash in a plan.

    ``DRT_PLAN_KEY`` wins (set the same secret in the jobs that plan and apply);
    otherwise a random key is created once in ``.drt/plan.key`` (mode 0600), so a
    plan applies in the workspace that made it. The key is never written to a plan.
    """
    env = os.environ.get("DRT_PLAN_KEY")
    if env:
        return env.encode("utf-8")
    path = project_dir / ".drt" / "plan.key"
    try:
        return path.read_bytes()
    except FileNotFoundError:
        pass
    path.parent.mkdir(parents=True, exist_ok=True)
    key = secrets.token_hex(32).encode("ascii")
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:  # another process created it first
        return path.read_bytes()
    with os.fdopen(fd, "wb") as handle:
        handle.write(key)
    return key


def _canonical_profile(profile: Any) -> Any:
    if hasattr(profile, "model_dump"):
        return profile.model_dump(mode="json")
    if dataclasses.is_dataclass(profile) and not isinstance(profile, type):
        return dataclasses.asdict(profile)
    if hasattr(profile, "__dict__"):
        return vars(profile)
    raise PlanCliError(
        f"The profile type {type(profile).__name__} cannot be fingerprinted for a plan; "
        "it must be a Pydantic model or a dataclass."
    )


def environment_fingerprint(
    sync: SyncConfig, project_vars: dict[str, Any] | None, profile: Any, plan_key: bytes
) -> str:
    """Keyed hash of what the sync *resolves to* in this environment.

    The file fingerprint deliberately ignores environment variables, project
    vars and the profile; for a plan those decide where and what gets written,
    so a plan made in one environment must not verify in another. The inputs
    include resolved secrets, so the hash is keyed and only the hash is stored.
    It is deliberately conservative: any change to the resolved config, any
    project var or the profile (including a rotated literal credential) is
    treated as a different environment.
    """
    body = {
        "sync": canonical_sync_dump(sync),
        "vars": project_vars or {},
        "profile": _canonical_profile(profile),
    }
    return hash_value(body, plan_key)


def _engine_written_columns(sync: SyncConfig) -> set[str]:
    metadata = getattr(sync.sync, "metadata_columns", None)
    if metadata is None:
        return set()
    return {
        target
        for name in ("synced_at", "run_id", "sync_name")
        if (target := getattr(metadata, name, None))
    }


def _plan_key_columns(sync: SyncConfig) -> list[str]:
    """The columns that identify a planned row at the destination.

    ``destination.upsert_key`` for SQL destinations; a SaaS destination planned through
    API reads (#472) names its own (HubSpot: ``id_property``).
    """
    destination = sync.destination
    if sync.plan is not None and sync.plan.api_reads is not None:
        from drt.destinations.base import KeyedReadDestination

        implementation = get_destination(sync)
        if isinstance(implementation, KeyedReadDestination):
            return implementation.plan_key_columns(destination)
    return list(getattr(destination, "upsert_key", None) or [])


def _cursor_value_for_fingerprint(
    sync: SyncConfig,
    state_bundle: Any,
    project_dir: Path,
    cursor_value_override: str | None,
) -> str | None:
    """Resolve the cursor without extracting rows or reading a destination."""
    if sync.sync.mode != "incremental":
        return None
    if cursor_value_override is not None:
        return cursor_value_override

    watermark_storage = get_watermark_storage(sync, project_dir)
    value: str | None = None
    from_storage = False
    if watermark_storage is not None:
        value = watermark_storage.get(sync.name)
        from_storage = value is not None
    else:
        previous = state_bundle.state.get_last_sync(sync.name)
        if previous is not None:
            value = previous.last_cursor_value
            from_storage = value is not None
    if value is None and sync.sync.watermark is not None:
        default = sync.sync.watermark.default_value
        if default is not None:
            value = str(default)

    watermark = sync.sync.watermark
    if from_storage and value is not None and watermark is not None and watermark.lag is not None:
        from drt.engine.sync import _apply_watermark_lag

        value = _apply_watermark_lag(value, watermark.lag)
    return value


def _verify_expected_fingerprints(
    sync: SyncConfig,
    project: Any,
    project_vars: dict[str, Any] | None,
    profile: Any,
    state_bundle: Any,
    project_dir: Path,
    plan_key: bytes,
    expected: dict[str, Any] | None,
    cursor_value_override: str | None,
) -> None:
    """Fail before extraction or keyed destination reads when a plan is stale."""
    if expected is None:
        return
    current_config = sync_fingerprint(sync, project_dir, project=project, plan_key=plan_key)
    current_environment = environment_fingerprint(sync, project_vars, profile, plan_key)
    cursor_value = _cursor_value_for_fingerprint(
        sync, state_bundle, project_dir, cursor_value_override
    )
    current_cursor = hash_value(cursor_value, plan_key) if cursor_value is not None else None
    if current_config != expected.get("config_hash"):
        raise PlanCliError(
            "The sync definition (or the model SQL it references) changed since the plan "
            "was made. Re-run `drt plan`."
        )
    if current_environment != expected.get("environment_hash"):
        raise PlanCliError(
            "The environment differs from the one the plan was made in (profile, project "
            "vars, environment variables or the resolved destination). Re-run `drt plan` "
            "here, or apply from the environment that made the plan."
        )
    if current_cursor != expected.get("cursor_hash"):
        raise PlanCliError(
            "The incremental watermark moved since the plan was made, so the plan covers a "
            "different window. Re-run `drt plan`."
        )


def compute_plan(
    sync_name: str,
    *,
    redact_keys: bool = False,
    cursor_value: str | None = None,
    cli_vars: dict[str, Any] | None = None,
    profile_name: str | None = None,
    manifest_path: Path | DescriptorSafeManifestPath | None = None,
    project_dir: Path = Path("."),
    preflight: Callable[[Any, Any, SyncConfig], None] | None = None,
    include_values: bool = False,
    allow_api_reads: bool = False,
    generate_ai: bool = False,
    max_payload_rows: int = 10_000,
    expected_fingerprints: dict[str, Any] | None = None,
) -> PlanContext:
    """Plan one sync, read-only. Raises :class:`PlanCliError` when it cannot run at all.

    A sync that simply cannot be planned (unsupported destination, failed
    extraction) is not an exception: the returned plan has ``available=False``
    and a reason, so callers can render it.

    ``preflight(project, state_bundle, sync)`` may raise :class:`PlanCliError` to
    stop before anything is extracted.
    """
    from drt.config.credentials import load_profile, resolve_profile_paths
    from drt.config.parser import format_validation_error, load_project, load_syncs
    from drt.config.vars import VarError, resolve_vars
    from drt.engine.sync import run_sync
    from drt.state.factory import build_state_bundle

    try:
        project = load_project(project_dir)
    except ValidationError as e:
        raise PlanCliError(format_validation_error(e)) from None
    except FileNotFoundError as e:
        raise PlanCliError(str(e)) from e

    try:
        profile = resolve_profile_paths(
            load_profile(resolve_profile_name(profile_name, project.profile)),
            project_dir,
        )
    except (FileNotFoundError, KeyError, ValueError) as e:
        raise PlanCliError(str(e)) from e

    try:
        project_vars = resolve_vars(project.vars, cli_vars)
        syncs = (
            load_syncs(project_dir, vars=project_vars)
            if manifest_path is None
            else load_syncs(project_dir, vars=project_vars, manifest_path=manifest_path)
        )
    except ValidationError as e:
        raise PlanCliError(format_validation_error(e)) from None
    except (VarError, ValueError) as e:
        raise PlanCliError(str(e)) from e

    matches = [s for s in syncs if s.name == sync_name]
    if not matches:
        raise PlanCliError(f"Sync '{sync_name}' not found in syncs/.")
    if len(matches) > 1:
        raise PlanCliError(
            f"Sync name '{sync_name}' is defined more than once; sync names must be unique."
        )
    sync = matches[0]
    plan_key = load_plan_key(project_dir)
    if sync.plan is not None and sync.plan.api_reads is not None and not include_values:
        raise PlanCliError(
            f"Sync '{sync_name}' enables plan.api_reads, which spends vendor API quota. "
            "Exact payload capture is required; re-run with "
            "`--include-values --recipient <age X25519 recipient>` "
            "(and `--out plan.json`, or `--all --out-dir plans`)."
        )
    if generate_ai and not include_values:
        raise PlanCliError("--generate-ai requires --include-values and an age recipient.")
    if generate_ai and (sync.sync.ai is None or sync.sync.ai.narrative is not None):
        raise PlanCliError(
            "--generate-ai requires a realtime sync.ai configuration; batch and narrative "
            "plans remain unavailable."
        )
    if generate_ai:
        try:
            ensure_ai_review_write_policy(sync.sync)
            ensure_ai_exact_replay_policy(sync.sync)
        except ValueError as exc:
            raise PlanCliError(str(exc)) from None
        from drt.cli._plan_payload import MAX_PAYLOAD_BYTES, serialize_rows

        sync.sync._plan_payload_max_rows = max_payload_rows
        sync.sync._plan_payload_max_bytes = MAX_PAYLOAD_BYTES
        sync.sync._plan_payload_serializer = serialize_rows
    if include_values and sync.sync.ai is not None and sync.sync.ai.narrative is not None:
        raise PlanCliError(
            "--include-values is not supported for sync.ai.narrative: narrative execution is "
            "not implemented, so the plan cannot be replayed."
        )
    destination = get_destination(sync)
    from drt.ai import ensure_ai_execution_allowed

    try:
        ensure_ai_execution_allowed(
            sync,
            dry_run=True,
            entrypoint="plan",
            allow_plan_generation=generate_ai,
        )
    except ValueError as exc:
        raise PlanCliError(str(exc)) from None
    from drt.config.hooks import ensure_hook_configuration

    try:
        ensure_hook_configuration(
            project,
            [sync],
            source_type=getattr(profile, "type", ""),
            allow_project_run_hooks=True,
        )
    except ValueError as exc:
        raise PlanCliError(str(exc)) from exc

    blocker = writes_disabled_reason(destination, sync.destination.type) or unsupported_reason(sync)
    state_bundle = build_state_bundle(project, project_dir)
    _verify_expected_fingerprints(
        sync,
        project,
        project_vars,
        profile,
        state_bundle,
        project_dir,
        plan_key,
        expected_fingerprints,
        cursor_value,
    )
    result: Any | None = None
    if blocker is not None:
        # Known-unplannable is a result, not an error: `plan --all` records it as
        # unavailable and carries on, and MCP answers `available: false`.
        diff = DiffResult(supported=False, fallback_reason=blocker)
        cursor_value_used = None
        planned_ddl: list[str] = []
    else:
        if preflight is not None:
            # Cheap checks that must run before the (possibly expensive) extraction.
            preflight(project, state_bundle, sync)
        try:
            sync.sync._capture_plan_payload = include_values
            sync.sync._planning = True
            try:
                result = run_sync(
                    sync,
                    get_source(profile),
                    destination,
                    profile,
                    project_dir,
                    True,
                    state_bundle.state,
                    watermark_storage=get_watermark_storage(sync, project_dir),
                    cursor_value_override=(
                        cursor_value if sync.sync.mode == "incremental" else None
                    ),
                    compute_diff=True,
                    # Not a sample: a plan needs every changed key.
                    diff_limit=sys.maxsize,
                    vars=project_vars,
                    project=project,
                    query_tagging=project.query_tagging,
                    hook_entry_point="drt plan",
                    allow_api_reads=allow_api_reads,
                    allow_ai_execution=generate_ai,
                    ai_entry_point="plan",
                    generate_ai=generate_ai,
                    # This is still a read-only preview. The flag permits the
                    # configured hooks to reach the engine's dry-run skip
                    # seam; no hook connector call is made.
                    allow_hooks=True,
                    allow_project_run_hooks=True,
                )
            finally:
                sync.sync._planning = False
        except FileNotFoundError as e:
            if not str(e).startswith("DuckDB destination database file"):
                raise PlanCliError(f"Could not compute a plan for '{sync_name}': {e}") from e
            # A missing local DuckDB file is a destination precondition, not a
            # planner crash. Keep the reason in the normal unavailable-plan
            # result, matching an unavailable destination table.
            diff = DiffResult(supported=False, fallback_reason=str(e))
            cursor_value_used = None
            planned_ddl = []
        except Exception as e:
            raise PlanCliError(f"Could not compute a plan for '{sync_name}': {e}") from e

        if result is not None and result.diff is None:
            raise PlanCliError(f"No diff was produced for '{sync_name}'.")
        if result is not None and (result.failed or result.interrupted):
            # A diff over a partial extraction would read as "nothing else changes".
            errors = getattr(result, "errors", [])
            if errors and errors[0].startswith("Column contract violation:"):
                raise PlanCliError(f"Plan unavailable for '{sync_name}': {errors[0]}")
            detail = f": {errors[0].rstrip('.')}" if errors else ""
            raise PlanCliError(
                f"Plan unavailable for '{sync_name}': extraction did not complete "
                f"({result.failed} failed row(s)"
                f"{', interrupted' if result.interrupted else ''}){detail}."
            )
        if result is not None:
            diff = result.diff
            cursor_value_used = result.cursor_value_used
            planned_ddl = list(getattr(result, "ddl", []))
    payload_records = (
        getattr(result, "_plan_payload_records", None)
        if blocker is None and include_values and result is not None
        else None
    )

    destination_config = sync.destination
    hook_digest, hook_phases = hook_binding(project, sync, plan_key)
    plan = build_plan(
        diff,
        sync_name=sync.name,
        sync_mode=sync.sync.mode,
        match_policy=sync.sync.match_policy,
        destination=getattr(
            destination_config, "describe_safe", lambda: str(destination_config.type)
        )(),
        config_fingerprint=sync_fingerprint(sync, project_dir, project=project, plan_key=plan_key),
        environment_fingerprint=environment_fingerprint(sync, project_vars, profile, plan_key),
        plan_key=plan_key,
        drt_version=__version__,
        key_columns=_plan_key_columns(sync),
        mask_columns=set(sync.sync.mask or {}),
        redact_keys=redact_keys,
        exclude_columns=_engine_written_columns(sync),
        guards=sync.sync.guards,
        cursor_value=cursor_value_used,
        ddl=planned_ddl,
        hook_digest=hook_digest,
        hook_phases=hook_phases,
        ai_narrative=(getattr(result, "ai_narrative", None) if result is not None else None),
        ai_realtime=(
            {
                "status": "generated",
            }
            if generate_ai
            else None
        ),
        ai_review_rows=payload_records if generate_ai else None,
        ai_output_columns=(sync.sync.ai.output_columns if sync.sync.ai is not None else None),
    )
    return PlanContext(
        plan,
        sync,
        project,
        profile,
        state_bundle,
        project_vars,
        cursor_value_used,
        payload_records,
    )


def compute_plan_from_records(
    sync_name: str,
    records: list[dict[str, Any]],
    *,
    redact_keys: bool = False,
    cursor_value: str | None = None,
    cli_vars: dict[str, Any] | None = None,
    profile_name: str | None = None,
    manifest_path: Path | DescriptorSafeManifestPath | None = None,
    project_dir: Path = Path("."),
    preflight: Callable[[Any, Any, SyncConfig], None] | None = None,
    allow_api_reads: bool = False,
    generated_ai: bool = False,
    expected_fingerprints: dict[str, Any] | None = None,
) -> PlanContext:
    """Recompute a plan from decrypted destination-facing rows without reading the source."""
    from drt.config.credentials import load_profile, resolve_profile_paths
    from drt.config.parser import format_validation_error, load_project, load_syncs
    from drt.config.vars import VarError, resolve_vars
    from drt.engine.diff import compute_diff
    from drt.state.factory import build_state_bundle

    try:
        project = load_project(project_dir)
    except ValidationError as e:
        raise PlanCliError(format_validation_error(e)) from None
    except FileNotFoundError as e:
        raise PlanCliError(str(e)) from e
    try:
        profile = resolve_profile_paths(
            load_profile(resolve_profile_name(profile_name, project.profile)),
            project_dir,
        )
    except (FileNotFoundError, KeyError, ValueError) as e:
        raise PlanCliError(str(e)) from e
    try:
        project_vars = resolve_vars(project.vars, cli_vars)
        syncs = (
            load_syncs(project_dir, vars=project_vars)
            if manifest_path is None
            else load_syncs(project_dir, vars=project_vars, manifest_path=manifest_path)
        )
    except ValidationError as e:
        raise PlanCliError(format_validation_error(e)) from None
    except (VarError, ValueError) as e:
        raise PlanCliError(str(e)) from e

    matches = [sync for sync in syncs if sync.name == sync_name]
    if not matches:
        raise PlanCliError(f"Sync '{sync_name}' not found in syncs/.")
    if len(matches) > 1:
        raise PlanCliError(
            f"Sync name '{sync_name}' is defined more than once; sync names must be unique."
        )
    sync = matches[0]
    plan_key = load_plan_key(project_dir)
    if generated_ai:
        ai_config = sync.sync.ai
        if ai_config is None:
            raise PlanCliError(
                "The generated-AI exact replay payload has no realtime AI configuration; "
                "refusing delivery. Re-run drt plan --generate-ai."
            )
        if ai_config.include_ai:
            missing_output = any(not isinstance(record.get("ai"), dict) for record in records)
        else:
            required = set(ai_config.output_schema.get("required", []))
            required_columns = {
                ai_config.output_columns[property_name]
                for property_name in required
                if property_name in ai_config.output_columns
            }
            missing_output = any(
                any(column not in record for column in required_columns) for record in records
            )
            if not ai_config.output_columns:
                missing_output = True
        if missing_output:
            raise PlanCliError(
                "The generated-AI exact replay payload is missing validated AI output; "
                "refusing delivery. Re-run drt plan --generate-ai."
            )
    destination_impl = get_destination(sync)
    from drt.ai import ensure_ai_execution_allowed

    try:
        if not generated_ai:
            ensure_ai_execution_allowed(sync, dry_run=True, entrypoint="apply")
        else:
            ensure_ai_review_write_policy(sync.sync)
            ensure_ai_exact_replay_policy(sync.sync)
    except ValueError as exc:
        raise PlanCliError(str(exc)) from None
    from drt.config.hooks import ensure_hook_configuration

    try:
        ensure_hook_configuration(
            project,
            [sync],
            source_type=getattr(profile, "type", ""),
            allow_project_run_hooks=True,
        )
    except ValueError as exc:
        raise PlanCliError(str(exc)) from exc
    from drt.engine.contract import declared_destination_types

    sync.sync._source_column_types = declared_destination_types(
        sync.columns, sync.sync.field_mappings, sync.sync.mask
    )
    state_bundle = build_state_bundle(project, project_dir)
    _verify_expected_fingerprints(
        sync,
        project,
        project_vars,
        profile,
        state_bundle,
        project_dir,
        plan_key,
        expected_fingerprints,
        cursor_value,
    )
    blocker = writes_disabled_reason(destination_impl, sync.destination.type) or unsupported_reason(
        sync
    )
    planned_ddl: list[str] = []
    if blocker is not None:
        diff = DiffResult(supported=False, fallback_reason=blocker)
    else:
        if preflight is not None:
            preflight(project, state_bundle, sync)
        from drt.destinations.base import ManagedDestinationTableCapable

        try:
            sync.sync._planning = True
            if isinstance(destination_impl, ManagedDestinationTableCapable):
                prepared_records: list[dict[str, Any]] = []
                for offset in range(0, len(records), sync.sync.batch_size):
                    preparation = destination_impl.prepare_table(
                        records[offset : offset + sync.sync.batch_size],
                        sync.destination,
                        sync.sync,
                        dry_run=True,
                    )
                    prepared_records.extend(preparation.records)
                    planned_ddl.extend(preparation.ddl)
                records = prepared_records
            diff = compute_diff(
                records,
                sync.destination,
                sync.sync,
                limit=sys.maxsize,
                api_reads=(
                    sync.plan.api_reads if allow_api_reads and sync.plan is not None else None
                ),
            )
        except Exception as e:
            raise PlanCliError(f"Could not verify exact replay for '{sync_name}': {e}") from e
        finally:
            if isinstance(destination_impl, ManagedDestinationTableCapable):
                destination_impl.reset_write_state(sync.destination, sync.sync)
            sync.sync._planning = False

    destination_config = sync.destination
    hook_digest, hook_phases = hook_binding(project, sync, plan_key)
    plan = build_plan(
        diff,
        sync_name=sync.name,
        sync_mode=sync.sync.mode,
        match_policy=sync.sync.match_policy,
        destination=getattr(
            destination_config, "describe_safe", lambda: str(destination_config.type)
        )(),
        config_fingerprint=sync_fingerprint(sync, project_dir, project=project, plan_key=plan_key),
        environment_fingerprint=environment_fingerprint(sync, project_vars, profile, plan_key),
        plan_key=plan_key,
        drt_version=__version__,
        key_columns=_plan_key_columns(sync),
        mask_columns=set(sync.sync.mask or {}),
        redact_keys=redact_keys,
        exclude_columns=_engine_written_columns(sync),
        guards=sync.sync.guards,
        ddl=planned_ddl,
        ai_realtime={"status": "generated"} if generated_ai else None,
        ai_review_rows=records if generated_ai else None,
        ai_output_columns=(
            sync.sync.ai.output_columns if generated_ai and sync.sync.ai is not None else None
        ),
        hook_digest=hook_digest,
        hook_phases=hook_phases,
    )
    return PlanContext(plan, sync, project, profile, state_bundle, project_vars)


def parse_vars_option(vars_raw: str | None) -> dict[str, Any] | None:
    """The CLI's ``--vars 'k: v'`` string as the dict ``compute_plan`` takes."""
    from drt.config.vars import VarError, parse_cli_vars

    try:
        return parse_cli_vars(vars_raw) if vars_raw else None
    except VarError as e:
        raise PlanCliError(str(e)) from e
