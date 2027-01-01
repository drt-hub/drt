"""Reviewable change-set artifact behind ``drt plan`` (#1216, epic #1227).

A plan is the *complete* key-level result of the same read-only diff that backs
``drt run --dry-run --diff`` (``drt/engine/diff.py``), serialized as a
versioned, deterministic document. This module is pure: it turns a
:class:`~drt.engine.diff.DiffResult` into a :class:`Plan` and renders it. It
never touches the destination or run state.

Determinism: entries are sorted, JSON is canonical, and ``digest`` /
``plan_id`` derive from content only. ``created_at`` is the one wall-clock
field (``drt apply --max-age`` needs it) and is excluded from both.

Redaction: row *values* never appear. Key columns are shown so a reviewer can
tell which record changes, except columns covered by ``sync.mask`` (or all key
columns under ``redact_keys``), which are replaced by an unsalted SHA-256
prefix. That hash supports comparing two plans; it does not make a
low-entropy key (an email address) unguessable.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, cast

from drt.config.ai_prompt import context_descriptors
from drt.engine.diff import DiffResult
from drt.engine.guards import GuardTrip, evaluate_guards
from drt.engine.key_safety import destination_key_overlaps

PLAN_SCHEMA_VERSION = 2
API_READS_PLAN_SCHEMA_VERSION = 3
_SUPPORTED_PLAN_SCHEMA_VERSIONS = {PLAN_SCHEMA_VERSION, API_READS_PLAN_SCHEMA_VERSION}

# Review order: destructive actions last, so a reader meets them at the end of
# a long list rather than buried in the middle.
_ACTION_ORDER = {"create": 0, "insert": 1, "update": 2, "replace": 3, "delete": 4}


@dataclass
class PlanEntry:
    key: dict[str, Any]
    action: str
    changed_columns: list[str] = field(default_factory=list)
    delete_reason: str | None = None
    # Salted hash of the row that would be written, so a changed *value* is
    # drift even when key, action and changed column names are unchanged.
    value_hash: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"key": self.key, "action": self.action}
        if self.value_hash:
            out["value_hash"] = self.value_hash
        if self.changed_columns:
            out["changed_columns"] = self.changed_columns
        if self.delete_reason:
            out["delete_reason"] = self.delete_reason
        return out


@dataclass
class Plan:
    sync_name: str
    sync_mode: str
    match_policy: str
    destination: str
    config_hash: str
    environment_hash: str
    drt_version: str
    created_at: str
    cursor_hash: str | None = None
    redact_keys: bool = False
    key_id: str = ""
    available: bool = True
    unavailable_reason: str | None = None
    total_source_rows: int = 0
    total_destination_rows: int | None = None
    delete_baseline: int | None = None
    kept_values: int = 0
    # Vendor read calls this plan spent (#472): ``{"calls", "rows"}``; absent otherwise.
    api_reads: dict[str, int] | None = None
    guards_configured: dict[str, Any] | None = None
    guard_trips: list[GuardTrip] = field(default_factory=list)
    entries: list[PlanEntry] = field(default_factory=list)
    # Read-only schema reconciliation preview (#760). Statements contain only
    # safely quoted identifiers and type names selected by drt.
    ddl: list[str] = field(default_factory=list)
    # Metadata only. The real rows stay in an adjacent age-encrypted sidecar.
    payload: dict[str, Any] | None = None
    # Hook binding is safe metadata only: the keyed digest and phase names
    # invalidate an artifact without publishing authored or rendered SQL.
    hook_digest: str | None = None
    hook_phases: tuple[str, ...] = ()
    # Safe metadata only; narrative input rows never enter a plan artifact.
    ai: dict[str, Any] | None = None
    # Bounded, sensitive review values. These are rendered for text/Markdown
    # review only and deliberately never enter the JSON artifact. The aggregate
    # counts are safe metadata and are sealed in the ``ai.review`` block.
    ai_review: list[dict[str, Any]] = field(default_factory=list, repr=False)
    # Changed rows with AI output, and how many shown values were shortened, so
    # a review can never look complete when it is not.
    ai_review_total: int = 0
    ai_review_shortened: int = 0
    plan_key: bytes = field(default=b"", repr=False)

    @property
    def summary(self) -> dict[str, int]:
        counts = {action: 0 for action in _ACTION_ORDER}
        for entry in self.entries:
            counts[entry.action] += 1
        return counts

    @property
    def has_changes(self) -> bool:
        return bool(self.entries or self.ddl)

    @property
    def digest(self) -> str:
        """Hash of the action set (what would change), not of the metadata."""
        entries = [e.to_dict() for e in self.entries]
        if self.api_reads is None and self.ai is None:
            # Keep the pre-api_reads digest input and ordering byte-for-byte stable.
            return digest_of(self.sync_name, self.config_hash, self.environment_hash, entries)
        return digest_of(
            self.sync_name,
            self.config_hash,
            self.environment_hash,
            entries,
            self.ai,
            api_reads=self.api_reads,
        )

    @property
    def plan_id(self) -> str:
        """Unique per plan *artifact* (the digest is the deterministic part), so a
        later plan over the same drift is not mistaken for an already-applied one."""
        return plan_id_of(self.digest, self.cursor_hash, self.created_at)

    def to_dict(self) -> dict[str, Any]:
        document = self._body()
        document["seal"] = seal_of(document, self.plan_key)
        return document

    def _body(self) -> dict[str, Any]:
        body = {
            "schema_version": (
                API_READS_PLAN_SCHEMA_VERSION if self.api_reads is not None else PLAN_SCHEMA_VERSION
            ),
            "plan_id": self.plan_id,
            "created_at": self.created_at,
            "drt_version": self.drt_version,
            "sync": {
                "name": self.sync_name,
                "mode": self.sync_mode,
                "match_policy": self.match_policy,
            },
            "destination": self.destination,
            "options": {"redact_keys": self.redact_keys, "key_id": self.key_id},
            "fingerprints": {
                "config_hash": self.config_hash,
                "environment_hash": self.environment_hash,
                "cursor_hash": self.cursor_hash,
            },
            "status": {
                "available": self.available,
                "reason": self.unavailable_reason,
            },
            "summary": {
                **self.summary,
                "total_source_rows": self.total_source_rows,
                "total_destination_rows": self.total_destination_rows,
                "delete_baseline": self.delete_baseline,
                "kept_values": self.kept_values,
            },
            "guards": {
                "configured": self.guards_configured,
                "tripped": [t.to_dict() for t in self.guard_trips],
            },
            "digest": self.digest,
            "entries": [e.to_dict() for e in self.entries],
        }
        if self.payload is not None:
            body["payload"] = self.payload
        if self.api_reads is not None:
            # Additive and sealed. Comparison is conservative by design (ADR 0018): a vendor
            # normalises values, so an "update" can be a formatting difference.
            body["api_reads"] = {**self.api_reads, "fidelity": "conservative"}
        if self.ai is not None:
            body["ai"] = self.ai
        if self.ddl:
            body["ddl"] = self.ddl
        if self.hook_digest is not None:
            body["hooks"] = {
                "digest": self.hook_digest,
                "phases": list(self.hook_phases),
            }
        return body

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, sort_keys=True, default=str) + "\n"


def digest_of(
    sync_name: str,
    config_fingerprint: str,
    environment_fingerprint: str,
    entries: list[dict[str, Any]],
    ai: dict[str, Any] | None = None,
    *,
    api_reads: dict[str, int] | None = None,
) -> str:
    body: dict[str, Any] = {
        "sync": sync_name,
        "config_hash": config_fingerprint,
        "environment_hash": environment_fingerprint,
        "entries": entries,
    }
    if api_reads is not None:
        body["api_reads"] = {"calls": api_reads["calls"], "rows": api_reads["rows"]}
    if ai is not None:
        body["ai"] = ai
    return "sha256:" + _sha256(_canonical(body))


def plan_id_of(digest: str, cursor_hash: str | None, created_at: str) -> str:
    seed = _canonical({"digest": digest, "cursor": cursor_hash, "created_at": created_at})
    return "plan-" + _sha256(seed)[:16]


def seal_of(document: dict[str, Any], plan_key: bytes) -> str:
    """HMAC-SHA256 over the whole document except the seal itself.

    Keyed with the plan key, so nobody who can read or write the file but does
    not hold ``DRT_PLAN_KEY`` can refresh ``created_at`` (to dodge ``--max-age``),
    mint a new ``plan_id`` (to dodge single use) or edit anything else and still
    produce a valid seal. ``drt apply`` additionally re-verifies the plan against
    the live world.
    """
    body = {k: v for k, v in document.items() if k != "seal"}
    mac = hmac.new(plan_key, _canonical(body).encode("utf-8"), hashlib.sha256)
    return "hmac-sha256:" + mac.hexdigest()


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def hash_value(value: Any, plan_key: bytes) -> str:
    """Keyed hash (HMAC-SHA256) of a value.

    Keyed, not salted with public data: anyone holding a ``plan.json`` could
    otherwise test guesses for a low-entropy email, status or password offline.
    The key never appears in the artifact.
    """
    mac = hmac.new(plan_key, _canonical(value).encode("utf-8"), hashlib.sha256)
    return "hmac-sha256:" + mac.hexdigest()[:32]


def key_id_of(plan_key: bytes) -> str:
    """Identifies which key made a plan without revealing it (so apply can say why)."""
    return hmac.new(plan_key, b"drt-plan-key-id", hashlib.sha256).hexdigest()[:16]


def config_hash(sync_config: Any) -> str:
    """Fingerprint of the parsed sync definition (a changed sync invalidates a plan)."""
    return "sha256:" + _sha256(_canonical(canonical_sync_dump(sync_config)))


def canonical_sync_dump(sync_config: Any) -> dict[str, Any]:
    """Return the plan-era JSON shape for a parsed sync config.

    ``SyncOptions.hooks`` was added after plans were already persisted.  A
    default ``None`` must therefore not become a new serialized key: doing so
    would reject every pre-hooks plan for an otherwise unchanged sync. The same
    compatibility rule applies to the additive phase-one ``ai`` block and the
    top-level ``plan`` block; configured values remain in the dump and therefore
    change its hash.
    """
    dumped = cast(dict[str, Any], sync_config.model_dump(mode="json"))
    options = dumped.get("sync")
    if isinstance(options, dict):
        for optional_surface in ("hooks", "ai"):
            if options.get(optional_surface) is None:
                options.pop(optional_surface, None)
        ai = sync_config.sync.ai
        prompt_file_info = getattr(ai, "_prompt_file_info", None) if ai is not None else None
        if prompt_file_info is not None and isinstance(options.get("ai"), dict):
            options["ai"]["prompt_source"] = prompt_file_info.descriptor
        if ai is not None and getattr(ai, "context", None) and isinstance(options.get("ai"), dict):
            options["ai"]["context"] = context_descriptors(ai)
    plan = dumped.get("plan")
    if plan is None or (isinstance(plan, dict) and plan.get("api_reads") is None):
        dumped.pop("plan", None)
    return dumped


def _key_of(
    record: dict[str, Any],
    key_columns: list[str],
    hashed_columns: set[str],
    redact_keys: bool,
    plan_key: bytes,
) -> dict[str, Any]:
    key: dict[str, Any] = {}
    for column in key_columns:
        value = record.get(column)
        if redact_keys or column in hashed_columns:
            key[column] = hash_value(value, plan_key)
        else:
            key[column] = value
    return key


def _entry_sort_key(entry: PlanEntry) -> tuple[int, str, str, str, str]:
    # Full tie-breaker: two entries for one key (a source with duplicate keys)
    # must not depend on the order an unordered query returned them in.
    return (
        _ACTION_ORDER[entry.action],
        _canonical(entry.key),
        _canonical(entry.changed_columns),
        entry.delete_reason or "",
        entry.value_hash or "",
    )


AI_REVIEW_ROWS = 50
AI_REVIEW_VALUE_LIMIT = 500


def _bounded_ai_review_value(value: Any) -> tuple[Any, bool]:
    rendered = json.dumps(value, sort_keys=True, default=str, separators=(",", ":"))
    shortened = len(rendered) > AI_REVIEW_VALUE_LIMIT
    if shortened:
        rendered = f"{rendered[: AI_REVIEW_VALUE_LIMIT - 3]}..."
    try:
        bounded = json.loads(rendered)
    except json.JSONDecodeError:
        bounded = rendered
    return bounded, shortened


def build_plan(
    diff: DiffResult,
    *,
    sync_name: str,
    sync_mode: str,
    match_policy: str,
    destination: str,
    config_fingerprint: str,
    environment_fingerprint: str,
    plan_key: bytes,
    drt_version: str,
    key_columns: list[str],
    mask_columns: set[str] | None = None,
    redact_keys: bool = False,
    exclude_columns: set[str] | None = None,
    guards: Any = None,
    cursor_value: str | None = None,
    created_at: str | None = None,
    ddl: list[str] | None = None,
    hook_digest: str | None = None,
    hook_phases: tuple[str, ...] = (),
    ai_narrative: dict[str, Any] | None = None,
    ai_realtime: dict[str, Any] | None = None,
    ai_review_rows: list[dict[str, Any]] | None = None,
    ai_output_columns: dict[str, str] | None = None,
) -> Plan:
    """Build a :class:`Plan` from a *complete* (un-truncated) diff.

    A diff that could not enumerate the change set yields an *unavailable* plan
    with a reason and no entries, never a partial one: a reviewer must not
    mistake "we could not look" for "nothing changes".
    """
    ai_metadata: dict[str, Any] = {
        **({"narrative": dict(ai_narrative)} if ai_narrative is not None else {}),
        **({"realtime": dict(ai_realtime)} if ai_realtime is not None else {}),
    }
    if ai_realtime is not None:
        ai_metadata["review"] = {"hidden": 0, "shortened": 0}

    plan = Plan(
        sync_name=sync_name,
        sync_mode=sync_mode,
        match_policy=match_policy,
        destination=destination,
        config_hash=config_fingerprint,
        environment_hash=environment_fingerprint,
        drt_version=drt_version,
        created_at=created_at or datetime.now(timezone.utc).isoformat(),
        cursor_hash=hash_value(cursor_value, plan_key) if cursor_value is not None else None,
        redact_keys=redact_keys,
        key_id=key_id_of(plan_key),
        plan_key=plan_key,
        hook_digest=hook_digest,
        hook_phases=hook_phases,
        total_source_rows=diff.total_source_rows,
        total_destination_rows=diff.total_destination_rows,
        delete_baseline=diff.delete_baseline,
        kept_values=diff.kept_values,
        api_reads=diff.api_reads,
        ddl=list(ddl or []),
        ai=ai_metadata or None,
    )

    if not diff.supported:
        plan.available = False
        plan.unavailable_reason = diff.fallback_reason or "destination cannot report its contents"
        return plan
    if diff.delete_preview_unavailable_reason:
        plan.available = False
        # Class name only: the reason is the exception text, which can carry a DSN,
        # host or request detail, and this ends up in plan.json and the PR comment.
        error_class = diff.delete_preview_unavailable_reason.split(":", 1)[0].strip()
        plan.unavailable_reason = (
            f"the set of rows to delete could not be determined ({error_class}); "
            "see the job log or run `drt run --dry-run --diff` locally for details"
        )
        return plan
    if diff.truncated:
        plan.available = False
        plan.unavailable_reason = "the change set was truncated; a plan must be complete"
        return plan
    if not key_columns:
        plan.available = False
        plan.unavailable_reason = "destination.upsert_key is required to identify changed rows"
        return plan

    hashed = mask_columns or set()
    effective_key_columns = diff.resolved_key_columns or key_columns

    def key(record: dict[str, Any]) -> dict[str, Any]:
        return _key_of(record, effective_key_columns, hashed, redact_keys, plan_key)

    skipped_columns = exclude_columns or set()

    def value(record: dict[str, Any]) -> str:
        # Engine-written bookkeeping columns (synced_at, run_id) differ between
        # a plan and the run it describes by construction; they are not drift.
        row = {k: v for k, v in record.items() if k not in skipped_columns}
        return hash_value({"sync": sync_name, "row": row}, plan_key)

    entries: list[PlanEntry] = []
    for record in diff.added:
        entries.append(PlanEntry(key=key(record), action="create", value_hash=value(record)))
    for record in diff.inserted:
        entries.append(PlanEntry(key=key(record), action="insert", value_hash=value(record)))
    for old, new in diff.updated:
        columns = sorted(DiffResult.changed_fields(old, new))
        entries.append(
            PlanEntry(key=key(new), action="update", changed_columns=columns, value_hash=value(new))
        )
    for old, new in diff.replaced:
        columns = sorted(DiffResult.changed_fields(old, new, include_removed=True))
        entries.append(
            PlanEntry(
                key=key(new), action="replace", changed_columns=columns, value_hash=value(new)
            )
        )
    for record in diff.deleted:
        entries.append(
            PlanEntry(key=key(record), action="delete", delete_reason=diff.delete_reason)
        )

    plan.entries = sorted(entries, key=_entry_sort_key)
    if ai_review_rows:
        changed_keys = {_canonical(entry.key) for entry in plan.entries if entry.action != "delete"}
        for record in ai_review_rows:
            review_field: str
            review_value: Any
            mapped_review: dict[str, Any] | None = None
            if isinstance(record.get("ai"), dict):
                review_field = "ai"
                review_value = record["ai"]
                if ai_output_columns:
                    mapped_review = {
                        destination_column: record[destination_column]
                        for destination_column in ai_output_columns.values()
                        if destination_column in record
                    }
            elif ai_output_columns:
                mapped_review = {
                    destination_column: record[destination_column]
                    for destination_column in ai_output_columns.values()
                    if destination_column in record
                }
                if not mapped_review:
                    continue
                review_field = "output_columns"
                review_value = mapped_review
            else:
                continue
            record_key = key(record)
            if _canonical(record_key) not in changed_keys:
                continue
            plan.ai_review_total += 1
            if len(plan.ai_review) >= AI_REVIEW_ROWS:
                continue
            bounded, shortened = _bounded_ai_review_value(review_value)
            if shortened:
                plan.ai_review_shortened += 1
            item: dict[str, Any] = {"key": record_key, review_field: bounded}
            if review_field == "ai" and mapped_review:
                bounded_mapped, mapped_shortened = _bounded_ai_review_value(mapped_review)
                if mapped_shortened:
                    plan.ai_review_shortened += 1
                item["output_columns"] = bounded_mapped
            plan.ai_review.append(item)
    if ai_realtime is not None:
        assert plan.ai is not None
        plan.ai["review"] = {
            "hidden": max(plan.ai_review_total - len(plan.ai_review), 0),
            "shortened": plan.ai_review_shortened,
        }
    if guards is not None:
        plan.guards_configured = guards.model_dump(exclude_none=True)
        counts = plan.summary
        plan.guard_trips = evaluate_guards(
            guards,
            creates=counts["create"] + counts["insert"],
            updates=counts["update"] + counts["replace"],
            deletes=counts["delete"],
            source_rows=plan.total_source_rows,
            delete_baseline=plan.delete_baseline,
        )
    return plan


class PlanDocumentError(ValueError):
    """A plan file that must not be applied (unreadable, tampered or unusable)."""


def load_plan_document(text: str, plan_key: bytes) -> dict[str, Any]:
    """Parse and authenticate a ``plan.json``.

    The keyed seal, digest and ``plan_id`` are recomputed, so a plan that was
    edited by hand, truncated, or made with another plan key is rejected.
    """
    try:
        doc = json.loads(text)
    except json.JSONDecodeError as e:
        raise PlanDocumentError(f"plan file is not valid JSON: {e}") from e
    if not isinstance(doc, dict):
        raise PlanDocumentError("plan file must contain a JSON object")
    try:
        version = doc["schema_version"]
        if version not in _SUPPORTED_PLAN_SCHEMA_VERSIONS:
            raise PlanDocumentError(
                f"unsupported plan schema_version {version!r} "
                f"(this drt reads {sorted(_SUPPORTED_PLAN_SCHEMA_VERSIONS)})"
            )
        has_api_reads = "api_reads" in doc
        if has_api_reads != (version == API_READS_PLAN_SCHEMA_VERSION):
            raise PlanDocumentError(
                "plan schema_version 3 is required exactly when api_reads is present"
            )
        if not doc["status"]["available"]:
            raise PlanDocumentError("the plan is marked unavailable and cannot be applied")
        if doc["options"]["key_id"] != key_id_of(plan_key):
            raise PlanDocumentError(
                "the plan was made with a different plan key, so it cannot be verified here"
            )
        if not hmac.compare_digest(seal_of(doc, plan_key), str(doc["seal"])):
            raise PlanDocumentError("plan seal does not match its contents (file was modified)")
        fingerprints = doc["fingerprints"]
        if has_api_reads:
            digest = digest_of(
                doc["sync"]["name"],
                fingerprints["config_hash"],
                fingerprints["environment_hash"],
                doc["entries"],
                doc.get("ai"),
                api_reads={
                    "calls": doc["api_reads"]["calls"],
                    "rows": doc["api_reads"]["rows"],
                },
            )
        else:
            # Main-era plans have no api_reads input at all; preserve that digest exactly.
            digest = digest_of(
                doc["sync"]["name"],
                fingerprints["config_hash"],
                fingerprints["environment_hash"],
                doc["entries"],
                ai=doc.get("ai"),
            )
        if digest != doc["digest"]:
            raise PlanDocumentError("plan digest does not match its entries (file was modified)")
        if plan_id_of(digest, fingerprints["cursor_hash"], doc["created_at"]) != doc["plan_id"]:
            raise PlanDocumentError("plan_id does not match the plan contents")
        doc["options"]["redact_keys"]
        doc["options"]["key_id"]
        doc["drt_version"]
        ddl = doc.get("ddl", [])
        if not isinstance(ddl, list) or any(not isinstance(item, str) for item in ddl):
            raise PlanDocumentError("plan ddl must be an array of SQL strings")
        hooks = doc.get("hooks")
        if hooks is not None:
            if not isinstance(hooks, dict):
                raise PlanDocumentError("plan hooks must be an object")
            if (
                not isinstance(hooks.get("digest"), str)
                or not isinstance(hooks.get("phases"), list)
                or any(not isinstance(phase, str) for phase in hooks["phases"])
            ):
                raise PlanDocumentError("plan hooks must contain a digest and phase names")
    except (KeyError, TypeError) as e:
        raise PlanDocumentError(f"plan file is missing or malformed field: {e}") from e
    return doc


def drift_report(planned: list[dict[str, Any]], current: list[dict[str, Any]]) -> dict[str, Any]:
    """Compare two entry lists as multisets (duplicate keys count each time).

    ``removed`` are planned entries that no longer exist, ``added`` are entries
    that were not planned; an entry whose action or values changed appears in
    both. ``drifted`` is the larger of the two, so a changed entry counts once.
    """
    old = Counter(_canonical(e) for e in planned)
    new = Counter(_canonical(e) for e in current)
    removed = [json.loads(k) for k in sorted((old - new).elements())]
    added = [json.loads(k) for k in sorted((new - old).elements())]
    return {"removed": removed, "added": added, "drifted": max(len(removed), len(added))}


MANIFEST_SCHEMA_VERSION = 1


def build_manifest(
    syncs: list[dict[str, Any]], plan_key: bytes, created_at: str | None = None
) -> dict[str, Any]:
    """The authenticated index of one ``drt plan --all`` run.

    Every sync appears with a status (``planned`` / ``unavailable`` / ``error``),
    so a directory of plans that is missing a sync, holds a stale file, or comes
    from a run where a sync failed to plan can be recognised by ``drt apply``.
    """
    document: dict[str, Any] = {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "kind": "drt-plan-manifest",
        "created_at": created_at or datetime.now(timezone.utc).isoformat(),
        "key_id": key_id_of(plan_key),
        "syncs": syncs,
    }
    document["seal"] = seal_of(document, plan_key)
    return document


def load_manifest(text: str, plan_key: bytes) -> dict[str, Any]:
    try:
        doc = json.loads(text)
        if not isinstance(doc, dict) or doc.get("kind") != "drt-plan-manifest":
            raise PlanDocumentError("not a drt plan manifest")
        if doc["schema_version"] != MANIFEST_SCHEMA_VERSION:
            raise PlanDocumentError(
                f"unsupported manifest schema_version {doc['schema_version']!r}"
            )
        if doc["key_id"] != key_id_of(plan_key):
            raise PlanDocumentError(
                "the manifest was made with a different plan key, so it cannot be verified here"
            )
        if not hmac.compare_digest(seal_of(doc, plan_key), str(doc["seal"])):
            raise PlanDocumentError("manifest seal does not match its contents (file was modified)")
        if not isinstance(doc["syncs"], list):
            raise PlanDocumentError("manifest syncs must be a list")
    except json.JSONDecodeError as e:
        raise PlanDocumentError(f"manifest is not valid JSON: {e}") from e
    except (KeyError, TypeError) as e:
        raise PlanDocumentError(f"manifest is missing or malformed field: {e}") from e
    return doc


def unsupported_reason(sync: Any) -> str | None:
    """Why this sync cannot be planned *yet*, checked before anything runs.

    These are cases where a plan would be wrong or would not be read-only, so
    the answer is "unavailable, with a reason" rather than a best effort.
    """
    options = sync.sync
    if getattr(getattr(sync, "destination", None), "type", None) == "redshift":
        return (
            "Redshift destination does not support writes through plan/dry-run in ADR 0029 "
            "PR slice 2; append INSERT is write-only and planning must not inspect or mutate "
            "the target."
        )
    if getattr(options, "backfill", None) is not None:
        return (
            "sync.backfill is not supported by drt plan/apply yet "
            "(ADR 0021 slices 5-6 will seal and verify complete window ranges)"
        )
    policy = getattr(options, "match_policy", "upsert")
    destination_type = getattr(getattr(sync, "destination", None), "type", None)
    if policy != "upsert" and destination_type != "duckdb":
        return (
            f"sync.match_policy: {policy} is not supported by drt plan yet "
            "(the destination's plan integration has not been enabled for this connector)"
        )
    if getattr(options, "incremental_strategy", "cursor") == "diff":
        return (
            "incremental_strategy: diff is not supported by drt plan yet "
            "(snapshot extraction writes scratch tables, so it is not read-only)"
        )
    overlap = destination_key_overlaps(
        options, getattr(sync.destination, "upsert_key", None)
    ).run_varying_metadata
    if overlap:
        return (
            f"upsert_key includes engine-written metadata column(s) {list(overlap)}; "
            "their values differ between a plan and a real run"
        )
    return None


PLAN_JSON_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "drt plan",
    "type": "object",
    "required": [
        "schema_version",
        "plan_id",
        "created_at",
        "drt_version",
        "sync",
        "destination",
        "options",
        "fingerprints",
        "status",
        "summary",
        "guards",
        "digest",
        "seal",
        "entries",
    ],
    "properties": {
        "schema_version": {"enum": sorted(_SUPPORTED_PLAN_SCHEMA_VERSIONS)},
        "plan_id": {"type": "string", "pattern": "^plan-[0-9a-f]{16}$"},
        "created_at": {"type": "string"},
        "drt_version": {"type": "string"},
        "sync": {
            "type": "object",
            "required": ["name", "mode", "match_policy"],
            "properties": {
                "name": {"type": "string"},
                "mode": {"type": "string"},
                "match_policy": {"type": "string"},
            },
        },
        "destination": {"type": "string"},
        "options": {
            "type": "object",
            "required": ["redact_keys", "key_id"],
            "properties": {"redact_keys": {"type": "boolean"}, "key_id": {"type": "string"}},
        },
        "fingerprints": {
            "type": "object",
            "required": ["config_hash", "environment_hash", "cursor_hash"],
            "properties": {
                "config_hash": {"type": "string"},
                "environment_hash": {"type": "string"},
                "cursor_hash": {"type": ["string", "null"]},
            },
        },
        "hooks": {
            "type": "object",
            "required": ["digest", "phases"],
            "properties": {
                "digest": {"type": "string"},
                "phases": {"type": "array", "items": {"type": "string"}},
            },
        },
        "status": {
            "type": "object",
            "required": ["available", "reason"],
            "properties": {
                "available": {"type": "boolean"},
                "reason": {"type": ["string", "null"]},
            },
        },
        "summary": {
            "type": "object",
            "required": [*_ACTION_ORDER, "total_source_rows", "total_destination_rows"],
            "properties": {
                **{action: {"type": "integer", "minimum": 0} for action in _ACTION_ORDER},
                "total_source_rows": {"type": "integer", "minimum": 0},
                "total_destination_rows": {"type": ["integer", "null"], "minimum": 0},
                "delete_baseline": {"type": ["integer", "null"], "minimum": 0},
                "kept_values": {"type": "integer", "minimum": 0},
            },
        },
        "guards": {
            "type": "object",
            "required": ["configured", "tripped"],
            "properties": {
                "configured": {"type": ["object", "null"]},
                "tripped": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["guard", "limit", "observed", "message"],
                        "properties": {
                            "guard": {"type": "string"},
                            "limit": {"type": "number"},
                            "observed": {"type": ["number", "null"]},
                            "message": {"type": "string"},
                        },
                    },
                },
            },
        },
        "digest": {"type": "string", "pattern": "^sha256:[0-9a-f]{64}$"},
        "seal": {"type": "string", "pattern": "^hmac-sha256:[0-9a-f]{64}$"},
        "ai": {
            "type": "object",
            "additionalProperties": False,
            "anyOf": [{"required": ["narrative"]}, {"required": ["realtime"]}],
            "properties": {
                "narrative": {
                    "type": "object",
                    "required": [
                        "status",
                        "input",
                        "row_count",
                        "digest",
                        "order_by",
                        "snapshot_key",
                        "materialized",
                        "provider_calls",
                        "generation",
                    ],
                    "additionalProperties": False,
                    "properties": {
                        "status": {"type": "string"},
                        "input": {"type": "string"},
                        "row_count": {"type": "integer", "minimum": 0},
                        "digest": {"type": "string", "pattern": "^sha256:[0-9a-f]{64}$"},
                        "order_by": {"type": "array", "items": {"type": "string"}},
                        "snapshot_key": {"type": ["string", "null"]},
                        "materialized": {"type": "boolean"},
                        "provider_calls": {"type": "integer", "minimum": 0},
                        "generation": {"type": "string"},
                    },
                },
                "realtime": {
                    "type": "object",
                    "required": ["status"],
                    "additionalProperties": False,
                    "properties": {"status": {"const": "generated"}},
                },
                "review": {
                    "type": "object",
                    "required": ["hidden", "shortened"],
                    "additionalProperties": False,
                    "properties": {
                        "hidden": {"type": "integer", "minimum": 0},
                        "shortened": {"type": "integer", "minimum": 0},
                    },
                },
            },
        },
        "payload": {
            "type": "object",
            "required": ["sha256", "rows", "bytes"],
            "properties": {
                "sha256": {"type": "string", "pattern": "^sha256:[0-9a-f]{64}$"},
                "rows": {"type": "integer", "minimum": 0},
                "bytes": {"type": "integer", "minimum": 0},
            },
            "additionalProperties": False,
        },
        "api_reads": {
            "type": "object",
            "required": ["calls", "rows", "fidelity"],
            "properties": {
                "calls": {"type": "integer", "minimum": 0},
                "rows": {"type": "integer", "minimum": 0},
                "fidelity": {"const": "conservative"},
            },
            "additionalProperties": False,
        },
        "ddl": {"type": "array", "items": {"type": "string"}},
        "entries": {
            "type": "array",
            "items": {
                "type": "object",
                "required": ["key", "action"],
                "properties": {
                    "key": {"type": "object"},
                    "action": {"enum": list(_ACTION_ORDER)},
                    "value_hash": {"type": "string"},
                    "changed_columns": {"type": "array", "items": {"type": "string"}},
                    "delete_reason": {"type": "string"},
                },
                "additionalProperties": False,
            },
        },
    },
    "allOf": [
        {
            "if": {"required": ["api_reads"]},
            "then": {"properties": {"schema_version": {"const": API_READS_PLAN_SCHEMA_VERSION}}},
            "else": {"properties": {"schema_version": {"const": PLAN_SCHEMA_VERSION}}},
        }
    ],
}

_MARKDOWN_ENTRY_LIMIT = 50
_MARKDOWN_CELL_LIMIT = 120
_MARKDOWN_REASON_LIMIT = 500
_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f\u2028\u2029]")


def _code(text: str, limit: int | None = _MARKDOWN_CELL_LIMIT) -> str:
    """Render untrusted text as one inline code span that cannot escape itself.

    Keys and column names are user data. Inside a code span HTML, links and
    emphasis are inert; control characters (newlines would end the table row or
    the paragraph) are shown as visible ``\\xNN`` escapes, the delimiter is
    longer than any backtick run in the text so distinct values stay distinct,
    and a ``|`` is escaped so it cannot split a table cell.
    """
    shown = _CONTROL_CHARS.sub(lambda m: f"\\x{ord(m.group()):02x}", text)
    if limit is not None and len(shown) > limit:
        shown = f"{shown[:limit]}... (+{len(shown) - limit} chars)"
    longest = max((len(run) for run in re.findall(r"`+", shown)), default=0)
    fence = "`" * (longest + 1)
    pad = " " if shown.startswith("`") or shown.endswith("`") else ""
    return f"{fence}{pad}{shown.replace('|', chr(92) + '|')}{pad}{fence}"


def _ai_review_notes(plan: Plan) -> list[str]:
    """Say what the AI review above does not show."""
    notes: list[str] = []
    hidden = plan.ai_review_total - len(plan.ai_review)
    if hidden > 0:
        notes.append(
            f"NOT SHOWN: {hidden} of {plan.ai_review_total} AI outputs. "
            "Applying this plan delivers them too."
        )
    if plan.ai_review_shortened:
        notes.append(f"SHORTENED: {plan.ai_review_shortened} shown value(s) exceed 500 characters.")
    return notes


def _ai_review_value(item: dict[str, Any]) -> Any:
    """Return the sensitive value from either AI review representation."""
    if "output_columns" in item and "ai" in item:
        return {"ai": item["ai"], "output_columns": item["output_columns"]}
    return item.get("ai", item.get("output_columns"))


def render_markdown(plan: Plan) -> str:
    """Markdown for a PR comment or a CI job summary (the JSON stays the artifact).

    Every value that comes from data or configuration goes through :func:`_code`.
    """
    if not plan.available:
        reason = _code(plan.unavailable_reason or "", _MARKDOWN_REASON_LIMIT)
        return f"### drt plan: {_code(plan.sync_name)}\n\n**Plan unavailable.** {reason}\n"
    summary = plan.summary
    lines = [f"### drt plan: {_code(plan.sync_name)} -> {_code(plan.destination)}", ""]
    if not plan.entries:
        lines.append("No changes.")
    else:
        lines += ["| Action | Count |", "|---|---:|"]
        lines += [f"| {a} | {summary[a]} |" for a in _ACTION_ORDER if summary[a]]
        lines += ["", "| Action | Key | Changed columns |", "|---|---|---|"]
        for entry in plan.entries[:_MARKDOWN_ENTRY_LIMIT]:
            key = ", ".join(f"{k}={v}" for k, v in entry.key.items())
            columns = ", ".join(_code(c, 60) for c in entry.changed_columns) or "-"
            lines.append(f"| {entry.action} | {_code(key)} | {columns} |")
        hidden = len(plan.entries) - _MARKDOWN_ENTRY_LIMIT
        if hidden > 0:
            lines.append(
                f"\n_{hidden} more entries not shown; the full list is in the JSON plan "
                "(`drt plan ... --out plan.json`)._"
            )
    if plan.kept_values:
        lines += ["", f"{plan.kept_values} existing value(s) kept (`write_policy: fill_empty`)."]
    if plan.ddl:
        lines += ["", "DDL that would run:"]
        lines += [f"- {_code(statement, _MARKDOWN_REASON_LIMIT)}" for statement in plan.ddl]
    if plan.ai_review:
        lines += ["", "AI output review (sensitive):", "", "| Key | output |", "|---|---|"]
        for item in plan.ai_review:
            # AI review values are bounded by _bounded_ai_review_value before
            # they enter the plan. Do not bound again after Markdown escaping:
            # escaped pipes add characters and would create a visible
            # truncation without increasing the sealed shortened count.
            rendered_value = _code(
                json.dumps(_ai_review_value(item), sort_keys=True, default=str),
                limit=None,
            )
            lines.append(
                f"| {_code(json.dumps(item['key'], sort_keys=True, default=str))} | "
                f"{rendered_value} |"
            )
        lines += [f"**{note}**" for note in _ai_review_notes(plan)]
    for trip in plan.guard_trips:
        lines += ["", f"**Guard tripped:** {_code(trip.message, _MARKDOWN_REASON_LIMIT)}"]
    lines += ["", f"{_code(plan.plan_id)} - digest {_code(plan.digest[:23])}", ""]
    return "\n".join(lines)


def render_text(plan: Plan) -> str:
    """Human summary for the terminal (the JSON file is the reviewable artifact)."""
    lines = [f"Plan for sync '{plan.sync_name}' -> {plan.destination}"]
    if not plan.available:
        lines.append(f"  Plan unavailable: {plan.unavailable_reason}")
        return "\n".join(lines) + "\n"
    summary = plan.summary
    parts = [f"{summary[a]} to {a}" for a in _ACTION_ORDER if summary[a]]
    lines.append("  " + (", ".join(parts) if parts else "No changes."))
    if plan.kept_values:
        lines.append(f"  {plan.kept_values} existing value(s) kept (write_policy: fill_empty)")
    for statement in plan.ddl:
        lines.append(f"  DDL: {statement}")
    lines.append(f"  Source rows: {plan.total_source_rows}")
    if plan.total_destination_rows is not None:
        lines.append(f"  Destination rows read: {plan.total_destination_rows}")
    if plan.api_reads is not None:
        lines.append(
            f"  Vendor API read calls: {plan.api_reads['calls']} "
            "(an update may be a formatting difference; comparison is conservative)"
        )
    for trip in plan.guard_trips:
        lines.append(f"  GUARD TRIPPED: {trip.message}")
    if plan.ai_review:
        lines.append("  AI output review (sensitive):")
        for item in plan.ai_review:
            lines.append(
                "    "
                + json.dumps(
                    {"key": item["key"], "output": _ai_review_value(item)},
                    sort_keys=True,
                    default=str,
                )
            )
        lines += [f"    {note}" for note in _ai_review_notes(plan)]
    lines.append(f"  plan_id: {plan.plan_id}")
    lines.append(f"  digest:  {plan.digest}")
    return "\n".join(lines) + "\n"
