"""Build a `Manifest` from a drt project on disk."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from drt import __version__
from drt._redaction import redact_error_text as _redact_error_text
from drt.config.duration import parse_max_age
from drt.config.fingerprint import resolved_sync_fingerprint
from drt.config.models import SyncConfig
from drt.config.parser import load_project, load_syncs_safe
from drt.docs.manifest import (
    SCHEMA_VERSION,
    ColumnsSource,
    Destination,
    DestinationPlan,
    Edge,
    Manifest,
    Project,
    SchemaChangePolicy,
    Source,
    Sync,
    SyncColumn,
    SyncField,
    SyncFreshness,
    SyncMeta,
    SyncRun,
    SyncStateSnapshot,
)
from drt.engine.plan import unsupported_reason
from drt.engine.plan_coverage import plan_coverage
from drt.engine.resolver import parse_ref
from drt.state.factory import build_state_bundle
from drt.state.history import HistoryEntry, HistoryStore
from drt.state.manager import SyncState

if TYPE_CHECKING:
    from drt.mcp._context import DescriptorSafeManifestPath

_SLUG_RE = re.compile(r"[^A-Za-z0-9_]+")
_UNRENDERED_VAR_RE = re.compile(r"\bvar\s*\(", re.IGNORECASE)


@dataclass(frozen=True)
class DbtExposureInputs:
    """The model facts the dbt-exposures renderer needs but the public
    docs manifest deliberately does not carry.

    Only parsed ``ref()`` names cross this boundary. Raw model SQL and local
    SQL overrides stay out of both the manifest and the generated exposure
    artifact.
    """

    model_refs: dict[str, str]
    skipped_syncs: dict[str, str]


def _slug(value: str) -> str:
    """Mermaid-safe node id."""
    return _SLUG_RE.sub("_", value).strip("_") or "node"


def _allocate_destination_ids(syncs: list[SyncConfig]) -> dict[str, str]:
    """Map each destination identity to a node id that never touches a
    sensitive value (#696): ``dest_<slug(describe_safe())>``, plus a
    deterministic ``_2``/``_3`` suffix when two *distinct* destinations share
    a safe label (two ``rest_api`` endpoints).

    Two review findings shaped this shape:

    - The first cut hashed the unredacted ``describe()``; a truncated hash of
      a low-entropy value (phone number, email with a known domain) is
      brute-forceable, so no function of the sensitive string may ship at all.
      Distinctness is therefore tracked by the full ``describe()`` **in
      memory only** — the returned dict is keyed by it, but only the values
      reach the output.
    - Suffixes were then allocated in sync-file encounter order, so renaming
      ``a.yml`` → ``z.yml`` silently swapped which endpoint owned
      ``dest_rest_api`` vs ``_2`` — a bookmarked page started showing the
      other destination's syncs (@Pawansingh3889). Suffixes now follow the
      lexicographically smallest *referencing sync name*: sync names are
      manifest-public (no ordering leak, unlike sorting by the secret string)
      and survive file renames — ids move only when the set of same-label
      destinations actually changes.

    Independent of ``--full-labels``, so switching label modes never rewires
    the graph or renames pages.
    """
    # identity -> (base slug, smallest referencing sync name)
    info: dict[str, tuple[str, str]] = {}
    for sync in syncs:
        dest = sync.destination
        identity = f"{dest.type}|{dest.describe()}"
        base = f"dest_{_slug(_safe_label(sync))}"
        prev = info.get(identity)
        if prev is None or sync.name < prev[1]:
            info[identity] = (base, sync.name)

    groups: dict[str, list[tuple[str, str]]] = {}  # base -> [(anchor sync, identity)]
    for identity, (base, anchor) in info.items():
        groups.setdefault(base, []).append((anchor, identity))

    ids: dict[str, str] = {}
    for base, members in groups.items():
        members.sort()  # by anchor sync name — public, rename-stable
        for i, (_anchor, identity) in enumerate(members):
            ids[identity] = base if i == 0 else f"{base}_{i + 1}"
    return ids


def _safe_label(sync: SyncConfig) -> str:
    """The docs-safe label — the only destination string allowed to ship."""
    dest = sync.destination
    safe = getattr(dest, "describe_safe", None)
    return safe() if callable(safe) else str(dest.type)


def _destination_label(sync: SyncConfig, full_labels: bool) -> str:
    """Docs label for a destination (#696): safe by default, verbatim on opt-in.

    ``describe_safe`` is duck-typed so configs that don't inherit
    :class:`DescribableConfig` still participate; anything without the method
    (e.g. a future connector added without thinking about docs exposure)
    falls back to its bare ``type`` — safe by default.
    """
    if full_labels:
        return sync.destination.describe()
    return _safe_label(sync)


def _destination_table(sync: SyncConfig) -> str | None:
    """SQL-shaped destinations expose `.table`; non-SQL ones do not."""
    table = getattr(sync.destination, "table", None)
    return str(table) if table else None


def _destination_lookup_tables(sync: SyncConfig) -> list[str]:
    """Tables referenced via `lookups` on the destination, if any."""
    lookups = getattr(sync.destination, "lookups", None)
    if not lookups:
        return []
    return [str(cfg.table) for cfg in lookups.values()]


def _table_aliases(table: str) -> tuple[str, ...]:
    aliases = [table]
    if "." in table:
        aliases.append(table.rsplit(".", maxsplit=1)[-1])
    return tuple(dict.fromkeys(aliases))


def _raw_model_sql(sync_cfg: SyncConfig, project_dir: Path) -> str | None:
    """Return executable hand-written SQL, never a dbt/profile ``ref()``.

    A local ``syncs/models/<ref>.sql`` takes precedence at run time, so it is
    raw SQL for lineage purposes too. A bare ``ref()`` without that override is
    deliberately left alone: resolving it would require a dbt manifest or a
    profile and could claim a relation this docs build has not inspected.
    """
    model_ref = parse_ref(sync_cfg.model)
    if model_ref is None:
        return sync_cfg.model

    sql_file = project_dir / "syncs" / "models" / f"{model_ref}.sql"
    if not sql_file.is_file():
        return None
    try:
        return sql_file.read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        # Keep docs generation available if a local model disappears between
        # config loading and this best-effort catalog pass.
        return None


def _postgres_relation_name(table: Any, exp: Any) -> str | None:
    """Return a table identity from identifiers only, never SQL comments.

    SQLGlot keeps trailing comments on the ``Table`` expression, so rendering
    the table expression itself can accidentally publish text from the model.
    Rebuild the catalog/database/name path from fresh identifier expressions
    instead. Quoting is preserved, comments and aliases are not.
    """
    identifiers = [
        table.args[key] for key in ("catalog", "db", "this") if table.args.get(key) is not None
    ]
    if not identifiers or not all(
        isinstance(identifier, exp.Identifier) for identifier in identifiers
    ):
        return None
    return ".".join(
        exp.Identifier(
            this=identifier.this,
            quoted=bool(identifier.args.get("quoted")),
        ).sql(dialect="postgres")
        for identifier in identifiers
    )


def _is_read_only_query(statement: Any, exp: Any) -> bool:
    """Accept one query only when its complete expression tree is read-only."""
    if not isinstance(statement, exp.Query):
        return False
    write_types = tuple(
        getattr(exp, name)
        for name in (
            "Into",
            "Insert",
            "Update",
            "Delete",
            "Merge",
            "Create",
            "Drop",
            "Alter",
            "Copy",
            "Transaction",
            "TruncateTable",
        )
        if hasattr(exp, name)
    )
    return not any(isinstance(node, write_types) for node in statement.walk())


def _postgres_source_relations(sql: str | None) -> tuple[str, ...]:
    """Extract physical Postgres relations from one read-only SQL statement.

    SQLGlot's scope walker, rather than a regex over ``FROM``/``JOIN``, keeps
    nested queries and CTE references straight: CTEs become nested ``Scope``
    objects while only real tables remain :class:`~sqlglot.exp.Table` sources.
    Parser failure, unavailable optional parser support, unrendered ``var()``
    calls, a non-read-only query, an empty model, or multiple statements
    produces no partial lineage — callers retain the established generic
    profile source instead.
    """
    if not sql or _UNRENDERED_VAR_RE.search(sql):
        return ()

    # SQL parsing is an optional docs enhancement. A regular drt installation
    # still generates the pre-#1045 profile-level lineage when it is absent.
    try:
        from sqlglot import exp, parse
        from sqlglot.errors import SqlglotError
        from sqlglot.optimizer.scope import traverse_scope
    except ModuleNotFoundError:
        return ()

    try:
        statements = [
            statement for statement in parse(sql, read="postgres") if statement is not None
        ]
        if len(statements) != 1 or not _is_read_only_query(statements[0], exp):
            return ()

        relations: set[str] = set()
        for scope in traverse_scope(statements[0]):
            for source in scope.sources.values():
                # CTEs and derived tables are scopes, not physical source tables.
                # Table-valued functions do not carry an Identifier and are not
                # relations that the manifest can name truthfully.
                if not isinstance(source, exp.Table):
                    continue
                relation = _postgres_relation_name(source, exp)
                if relation is not None:
                    relations.add(relation)
        return tuple(sorted(relations))
    except (SqlglotError, RecursionError):
        return ()


def _profile_source_name(profile: str, relation_names: set[str]) -> str:
    """Keep a profile source distinct when a physical relation has its name."""
    if profile not in relation_names:
        return profile
    # A colon cannot occur in an unquoted Postgres identifier, and quoted
    # identifiers retain quotes, so this namespace cannot collide with the
    # canonical relation names emitted by ``_postgres_relation_name``.
    return f"profile:{profile}"


def _state_snapshot(state: SyncState, redact: bool) -> SyncStateSnapshot:
    """Rename internal SyncState fields to the public manifest schema.

    ``last_error`` passes through :func:`_redact_error_text` unless
    *redact* is off (``--full-labels``) — connector error strings routinely
    embed endpoints, DSNs, and addresses (#698 interlock with #696).
    """
    error = state.error
    if error is not None and redact:
        error = _redact_error_text(error)
    return SyncStateSnapshot(
        last_sync_at=state.last_run_at,
        last_cursor_value=state.last_cursor_value,
        rows_synced=state.records_synced,
        last_status=state.status,
        last_error=error,
    )


def _sync_runs(entries: list[HistoryEntry], redact: bool) -> tuple[SyncRun, ...]:
    """Map history entries (newest first) to the public ``runs`` shape (v2)."""
    runs: list[SyncRun] = []
    for e in entries:
        errors = tuple(_redact_error_text(t) for t in e.errors) if redact else tuple(e.errors)
        runs.append(
            SyncRun(
                started_at=e.started_at,
                completed_at=e.completed_at,
                duration_seconds=e.duration_seconds,
                status=e.status,
                records_synced=e.records_synced,
                records_failed=e.records_failed,
                errors=errors,
                cursor_value_used=e.cursor_value_used,
                plan_id=e.plan_id,
                guards=e.guards,
                # A person's name: same opt-in as the other redacted labels (#696).
                approved_by=None if redact else e.approved_by,
                exact=e.exact,
                hook_outcomes=tuple(dict(outcome) for outcome in e.hook_outcomes),
            )
        )
    return tuple(runs)


def _sync_meta(sync_cfg: SyncConfig, full_labels: bool) -> SyncMeta | None:
    """The sync's ``meta`` block; ``owner_email`` is personal data (--full-labels only)."""
    meta = sync_cfg.meta
    if meta is None:
        return None
    return SyncMeta(
        owner=meta.owner,
        owner_email=meta.owner_email if full_labels else None,
        maturity=meta.maturity,
    )


def _sync_freshness(sync_cfg: SyncConfig) -> SyncFreshness | None:
    """The declared ``alerts.on_stale`` contract. A declaration, never a time-dependent verdict."""
    on_stale = sync_cfg.alerts.on_stale if sync_cfg.alerts is not None else None
    if on_stale is None:
        return None
    return SyncFreshness(
        max_age_seconds=int(parse_max_age(on_stale.max_age).total_seconds()),
        never_run=on_stale.never_run,
    )


def _declared_fields(sync_cfg: SyncConfig) -> tuple[SyncField, ...]:
    """Write-side column facts declared on the sync (v2, #808 column lineage).

    Union of ``field_mappings`` targets and ``mask`` keys, keyed by the
    destination-side name (mask keys reference the post-rename name — see
    ``SyncOptions.mask``). Sorted by name for deterministic output. Declared
    facts only: a mask key that matches no mapping is still emitted verbatim,
    never validated here.
    """
    opts = sync_cfg.sync
    by_name: dict[str, SyncField] = {}
    for src, dst in (opts.field_mappings or {}).items():
        by_name[dst] = SyncField(name=dst, source_name=src)
    for field_name, spec in (opts.mask or {}).items():
        strategy = spec if isinstance(spec, str) else spec.strategy
        prev = by_name.get(field_name)
        by_name[field_name] = SyncField(
            name=field_name,
            source_name=prev.source_name if prev is not None else field_name,
            mask=strategy,
        )
    return tuple(sorted(by_name.values(), key=lambda f: f.name))


def _declared_columns(sync_cfg: SyncConfig) -> tuple[SyncColumn, ...]:
    """Portable model-output columns in authored order (schema v6, #761)."""
    return tuple(
        SyncColumn(name=column.name, type=column.type, description=column.description)
        for column in (sync_cfg.columns or [])
    )


def _columns_source(sync_cfg: SyncConfig) -> ColumnsSource | None:
    """Where the effective column declaration came from (schema v7)."""
    if not sync_cfg.columns:
        return None
    return sync_cfg._columns_source or "declared"


def _managed_table_declaration(
    sync_cfg: SyncConfig,
) -> tuple[bool | None, SchemaChangePolicy | None]:
    """Explicitly authored managed-table settings, never Pydantic defaults."""
    destination = sync_cfg.destination
    fields_set: set[str] = getattr(destination, "model_fields_set", set())
    manage_table = (
        bool(getattr(destination, "manage_table")) if "manage_table" in fields_set else None
    )
    on_schema_change = (
        cast(SchemaChangePolicy, getattr(destination, "on_schema_change"))
        if "on_schema_change" in fields_set
        else None
    )
    return manage_table, on_schema_change


def collect_dbt_exposure_inputs(
    project_dir: Path = Path("."),
    manifest_path: Path | DescriptorSafeManifestPath | None = None,
) -> DbtExposureInputs:
    """Collect deterministic, ref-only inputs for dbt exposure generation.

    ``Sync.model`` is intentionally absent from the public docs manifest: raw
    SQL may contain values that should not be copied into a hosted artifact.
    The dbt exporter needs only the model name inside an exact ``ref()``. Keep
    that narrow fact in the builder layer so the renderer remains independent
    of config parsing, matching the other docs formats' architecture.
    """
    from drt.engine.resolver import parse_ref

    model_refs: dict[str, str] = {}
    skipped: dict[str, str] = {}
    result = (
        load_syncs_safe(project_dir)
        if manifest_path is None
        else load_syncs_safe(project_dir, manifest_path=manifest_path)
    )
    for sync in sorted(result.syncs, key=lambda item: item.name):
        model_ref = parse_ref(sync.model)
        if model_ref is None:
            skipped[sync.name] = "raw_sql"
        # Keep this check aligned with resolve_model_ref(): a hand-written
        # syncs/models/<ref>.sql file is resolution step 1 and therefore wins
        # over the dbt manifest. Publishing the ref here would claim lineage
        # for a dbt model that drt never executes.
        elif (project_dir / "syncs" / "models" / f"{model_ref}.sql").exists():
            skipped[sync.name] = "local_override"
        else:
            model_refs[sync.name] = model_ref
    return DbtExposureInputs(model_refs=model_refs, skipped_syncs=skipped)


def build_manifest(
    project_dir: Path = Path("."),
    include_state: bool = False,
    full_labels: bool = False,
    history_depth: int = 10,
    manifest_path: Path | DescriptorSafeManifestPath | None = None,
) -> Manifest:
    """Build a `Manifest` from sync YAMLs + project config under *project_dir*.

    Destination labels are **docs-safe by default** (#696): object identity
    (table, channel, sheet, bucket) stays, network locations and personal
    identifiers (URLs, hosts, phone numbers, emails) do not. Pass
    *full_labels=True* (CLI: ``--full-labels``) to restore verbatim
    ``describe()`` output for trusted/internal hosting. The same switch
    governs error text embedded in ``state`` / ``runs`` — safe mode passes it
    through :func:`_redact_error_text` (#698).

    When *include_state* is true, each sync additionally carries what is
    machine-local (schema v2, #698): the latest persisted state from
    ``.drt/state.json`` (``state`` block, omitted for never-run syncs), up to
    *history_depth* recent executions from ``.drt/history/`` (``runs``,
    newest first; 0 disables), and the current Dead Letter Queue depth
    (``dlq_depth``). Declared column facts (``fields``) are a function of the
    repo like the rest of the catalog, so they are always emitted.
    """
    project = load_project(project_dir)
    syncs_result = (
        load_syncs_safe(project_dir)
        if manifest_path is None
        else load_syncs_safe(project_dir, manifest_path=manifest_path)
    )
    fingerprints = {
        sync.name: resolved_sync_fingerprint(sync, project_dir) for sync in syncs_result.syncs
    }

    states: dict[str, SyncState] = {}
    dlq_depths: dict[str, int] = {}
    history: HistoryStore | None = None
    if include_state:
        state_bundle = build_state_bundle(project, project_dir)
        states = state_bundle.state.get_all()
        dlq_depths = state_bundle.dlq.all_depths()
        if history_depth > 0:
            history = state_bundle.history

    # Source: project.profile is authoritative; type from inline ProjectConfig.source if present,
    # else "configured" because profiles.yml resolves the concrete type later.
    source_type = project.source.type if project.source else "configured"

    # Parse before allocating source nodes so a generic profile source cannot
    # overwrite a physical relation with the same name (for example profile
    # ``users`` and a raw ``FROM users`` model in the same catalog).
    relations_by_sync = {
        sync_cfg.name: (
            _postgres_source_relations(_raw_model_sql(sync_cfg, project_dir))
            if source_type == "postgres"
            else ()
        )
        for sync_cfg in syncs_result.syncs
    }
    relation_names = {
        relation for relations in relations_by_sync.values() for relation in relations
    }
    source = Source(
        name=_profile_source_name(project.profile, relation_names),
        type=source_type,
    )

    sources: dict[str, Source] = {}
    destinations: dict[str, Destination] = {}
    syncs: list[Sync] = []
    edges: list[Edge] = []
    dest_ids = _allocate_destination_ids(syncs_result.syncs)

    for sync_cfg in syncs_result.syncs:
        relations = relations_by_sync[sync_cfg.name]
        input_sources = relations or (source.name,)
        for source_name in input_sources:
            sources.setdefault(
                source_name,
                Source(name=source_name, type="postgres" if relations else source_type),
            )

        dest = sync_cfg.destination
        dest_id = dest_ids[f"{dest.type}|{dest.describe()}"]
        coverage = plan_coverage(sync_cfg.destination.type)
        destination_plan = (
            DestinationPlan(status=coverage.status, reason=coverage.reason)
            if coverage is not None
            else None
        )
        if dest_id not in destinations:
            destinations[dest_id] = Destination(
                name=dest_id,
                type=sync_cfg.destination.type,
                label=_destination_label(sync_cfg, full_labels),
                plan=destination_plan,
            )

        sync_state = states.get(sync_cfg.name)
        blocker = unsupported_reason(sync_cfg)
        manage_table, on_schema_change = _managed_table_declaration(sync_cfg)
        syncs.append(
            Sync(
                name=sync_cfg.name,
                # ``source`` stays populated for existing consumers. ``sources``
                # is the complete, deterministic list when raw SQL yielded more
                # than one physical Postgres relation (schema v8).
                source=input_sources[0],
                destination=dest_id,
                mode=sync_cfg.sync.mode,
                description=sync_cfg.description,
                tags=tuple(sync_cfg.tags),
                state=_state_snapshot(sync_state, redact=not full_labels) if sync_state else None,
                runs=_sync_runs(
                    history.read(sync_cfg.name, limit=history_depth), redact=not full_labels
                )
                if history is not None
                else (),
                fields=_declared_fields(sync_cfg),
                dlq_depth=dlq_depths.get(sync_cfg.name, 0) if include_state else None,
                config_hash=fingerprints.get(sync_cfg.name),
                meta=_sync_meta(sync_cfg, full_labels),
                freshness=_sync_freshness(sync_cfg),
                columns=_declared_columns(sync_cfg),
                columns_source=_columns_source(sync_cfg),
                plan=(
                    DestinationPlan(status="unavailable", reason=blocker)
                    if blocker is not None
                    else destination_plan
                ),
                manage_table=manage_table,
                on_schema_change=on_schema_change,
                sources=relations,
                pre_extract_configured=bool(
                    sync_cfg.sync.hooks is not None and sync_cfg.sync.hooks.pre_extract
                )
                or None,
                post_load_configured=bool(
                    sync_cfg.sync.hooks is not None and sync_cfg.sync.hooks.post_load
                )
                or None,
            )
        )

        edges.extend(
            Edge(kind="source_to_sync", from_=source_name, to=sync_cfg.name)
            for source_name in input_sources
        )
        edges.append(Edge(kind="sync_to_destination", from_=sync_cfg.name, to=dest_id))

    # Heuristic lookup edges: if sync A's destination has lookups pointing at a table
    # that matches sync B's destination.table, draw a `B -> A` lookup edge (A depends on B).
    sync_by_dest_table: dict[str, str] = {}
    for sync_cfg in syncs_result.syncs:
        table = _destination_table(sync_cfg)
        if table:
            for alias in _table_aliases(table):
                sync_by_dest_table.setdefault(alias, sync_cfg.name)

    lookup_edges_seen: set[tuple[str, str]] = set()
    for sync_cfg in syncs_result.syncs:
        for lookup_table in _destination_lookup_tables(sync_cfg):
            producer = None
            for alias in _table_aliases(lookup_table):
                producer = sync_by_dest_table.get(alias)
                if producer:
                    break
            if not producer or producer == sync_cfg.name:
                continue
            edge_key = (producer, sync_cfg.name)
            if edge_key in lookup_edges_seen:
                continue
            lookup_edges_seen.add(edge_key)
            edges.append(Edge(kind="lookup", from_=producer, to=sync_cfg.name))

    return Manifest(
        schema_version=SCHEMA_VERSION,
        drt_version=__version__,
        generated_at=datetime.now(timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z"),
        project=Project(name=project.name, profile=project.profile),
        syncs=syncs,
        sources=[sources[name] for name in sorted(sources)],
        destinations=list(destinations.values()),
        edges=edges,
    )


# Free-text redaction for error strings embedded in the manifest (#698) --
# ``state.last_error`` and ``runs[].errors`` come straight from connector
# exceptions, which routinely embed the very things #696 keeps out of labels
# (URLs/DSNs, hosts, e-mails, phone numbers, key=value credential fragments).
# ``--full-labels`` bypasses it, same trust model as labels. The pattern sweep
# itself lives in drt._redaction (#778 gave it a second consumer: `drt run`'s
# run_results.json artifact).


# Inline value redaction for the raw-YAML docs tab (#696). The tab publishes the
# sync file verbatim, so an inlined credential / endpoint / PII value would land
# in a docs site that may be committed or hosted. We mask the value of any key
# whose name matches one of these (case-insensitive substring), covering
# secrets, connection endpoints, and PII. ``*_env`` keys are env-var *references*
# (drt's recommended pattern), never secrets, so they are left intact.
_SENSITIVE_KEY_RE = re.compile(
    r"(?i)(password|passwd|passphrase|secret|token|api[_-]?key|access[_-]?key|"
    r"private[_-]?key|client[_-]?secret|credential|connection[_-]?string|dsn|"
    r"auth|webhook|url|endpoint|host|hostname|email|phone|number|sender|recipient|"
    r"bucket|container|path)"
)
# key: value line, allowing an optional "- " list-item prefix; value must be a
# scalar on the same line (block scalars / nested maps have no inline value).
_YAML_KV_RE = re.compile(r"^(\s*(?:-\s+)?)([A-Za-z0-9_.\-]+)(\s*:\s+)(\S.*)$")
_REDACTION = "'« redacted »'"
# `key: value` pairs inside a one-line flow mapping, e.g. `meta: {owner: A, owner_email: b@c}`.
_FLOW_PAIR_RE = re.compile(r"([A-Za-z0-9_.\-]+)(\s*:\s*)([^,{}\[\]]+)")
_MAX_YAML_BYTES = 64 * 1024  # a sync definition beyond this is pathological
_HOOK_SQL_OMISSION = "« hook SQL omitted »"


def _mask_flow_pair(match: re.Match[str]) -> str:
    key, sep, _value = match.groups()
    if key.endswith("_env") or not _SENSITIVE_KEY_RE.search(key):
        return match.group(0)
    return f"{key}{sep}{_REDACTION}"


def _redact_sensitive_yaml(raw: str) -> tuple[str, bool]:
    """Mask inline secret / endpoint / PII values, preserving the file's layout.

    Line-based so the "as written" formatting survives — only the scalar value
    after a sensitive ``key:`` is replaced. Keys ending in ``_env`` (env-var
    references) and block scalars / anchors / nested maps (no inline value) are
    left untouched. Returns ``(text, redacted_any)``.
    """
    redacted = False
    out: list[str] = []
    for line in raw.split("\n"):
        m = _YAML_KV_RE.match(line)
        if m:
            prefix, key, sep, value = m.groups()
            block_or_anchor = value[:1] in {"|", ">", "&", "*", "#"}
            if value[:1] in {"{", "["} and not (
                _SENSITIVE_KEY_RE.search(key) and not key.endswith("_env")
            ):
                # A flow collection hides its own keys from the line rule above.
                masked = _FLOW_PAIR_RE.sub(_mask_flow_pair, value)
                redacted = redacted or masked != value
                out.append(f"{prefix}{key}{sep}{masked}")
            elif key.endswith("_env") or block_or_anchor or not _SENSITIVE_KEY_RE.search(key):
                out.append(line)
            else:
                out.append(f"{prefix}{key}{sep}{_REDACTION}")
                redacted = True
        else:
            out.append(line)
    return "\n".join(out), redacted


def _omit_hook_sql(raw: str, parsed: dict[str, Any]) -> tuple[str, bool]:
    """Structurally remove sync hook SQL before it reaches any docs renderer.

    Re-serializing only hook-bearing files is intentional: line redaction
    cannot safely cover block scalars, flow mappings, anchors, or aliases. A
    hook SQL scalar may also be defined outside ``sync.hooks`` and referenced
    by an alias, so every copied node with the same identity is replaced.
    """
    import copy

    import yaml

    sync = parsed.get("sync")
    hooks = sync.get("hooks") if isinstance(sync, dict) else None
    if not isinstance(hooks, dict):
        return raw, False
    safe = copy.deepcopy(parsed)
    safe_hooks = safe["sync"]["hooks"]
    hook_sql_nodes: set[int] = set()
    for phase in ("pre_extract", "post_load", "on_run_start", "on_run_end"):
        statements = safe_hooks.get(phase)
        if not isinstance(statements, list):
            continue
        for statement in statements:
            if isinstance(statement, dict) and "sql" in statement:
                hook_sql_nodes.add(id(statement["sql"]))
    if not hook_sql_nodes:
        return raw, False

    def replace_aliases(value: Any, seen: set[int]) -> Any:
        if id(value) in hook_sql_nodes:
            return _HOOK_SQL_OMISSION
        if isinstance(value, dict):
            identity = id(value)
            if identity in seen:
                return value
            seen.add(identity)
            items = list(value.items())
            value.clear()
            for key, item in items:
                value[replace_aliases(key, seen)] = replace_aliases(item, seen)
        elif isinstance(value, list):
            identity = id(value)
            if identity in seen:
                return value
            seen.add(identity)
            value[:] = [replace_aliases(item, seen) for item in value]
        return value

    replace_aliases(safe, set())
    return yaml.safe_dump(safe, sort_keys=False, allow_unicode=True), True


def collect_sync_yaml_texts(project_dir: Path = Path(".")) -> dict[str, tuple[str, str]]:
    """Best-effort map of sync name -> (relative path, raw YAML text).

    Reads ``<project_dir>/syncs/*.yml`` off disk so the docs site can show the
    sync definition as written (including ``model`` SQL, which manifest schema
    v1 does not carry). Purely presentational: the texts are NOT part of the
    manifest. Files that cannot be read or parsed, or that carry no ``name``,
    are silently skipped — the renderer falls back to its manifest-derived
    view for those syncs.

    Hardened for a docs artifact that may be committed / hosted:
    - **symlinks are not followed** — they could point outside ``syncs/`` while
      the code header still shows the in-project path;
    - **non-mapping YAML** (e.g. a top-level list) is skipped, not crashed on;
    - text is **capped** at 64 KiB with a truncation note;
    - inline **secrets / endpoints / PII are masked** (#696), with a leading
      note when anything was redacted.
    """
    import yaml

    texts: dict[str, tuple[str, str]] = {}
    syncs_dir = project_dir / "syncs"
    if not syncs_dir.is_dir():
        return texts
    for path in sorted(syncs_dir.glob("*.yml")):
        if path.is_symlink():
            # A symlink could read outside syncs/ under a masked in-project path.
            continue
        try:
            raw = path.read_text(encoding="utf-8")
            parsed = yaml.safe_load(raw)
        except (OSError, UnicodeDecodeError, yaml.YAMLError):
            continue
        if not isinstance(parsed, dict):
            # Valid YAML but not a mapping (list / scalar) — has no sync name and
            # would AttributeError on ``.get``; skip per the best-effort contract.
            continue
        name = parsed.get("name")
        if not (isinstance(name, str) and name):
            continue

        display, hook_sql_omitted = _omit_hook_sql(raw, parsed)
        display = display.rstrip("\n")
        encoded = display.encode("utf-8")
        if len(encoded) > _MAX_YAML_BYTES:
            display = encoded[:_MAX_YAML_BYTES].decode("utf-8", "ignore").rstrip()
            display += f"\n# … truncated by drt docs (file exceeds {_MAX_YAML_BYTES // 1024} KiB)"
        display, redacted = _redact_sensitive_yaml(display)
        redacted = redacted or hook_sql_omitted
        # Belt and braces: the line rules cannot see every YAML shape (anchors, block
        # scalars, odd flow layouts), so the owner's e-mail address is also removed by value.
        meta_block = parsed.get("meta")
        email = meta_block.get("owner_email") if isinstance(meta_block, dict) else None
        if isinstance(email, str) and email and email in display:
            display = display.replace(email, "« redacted »")
            redacted = True
        if redacted:
            display = (
                "# drt docs: inline secrets / PII masked — prefer *_env references\n" + display
            )

        rel = path.relative_to(project_dir).as_posix()
        texts[name] = (rel, display)
    return texts
