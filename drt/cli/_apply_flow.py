"""The guarded apply, as a function (#1217, #1220).

``drt apply`` and the MCP ``drt_apply`` tool both call :func:`apply_plan`, so a
plan is verified, claimed and written the same way whichever door it comes
through. This module prints nothing and never exits: a refusal is an
:class:`ApplyRefused`, and the caller decides how to show it.

Verify-by-replan: the plan is recomputed through the same code ``drt plan``
uses and compared before anything is written. A plan can be applied once: a
claim file under ``.drt/applied_plans/`` is created atomically (``O_EXCL``)
before the write and updated with the outcome. GCS and S3 state backends use
the equivalent conditional object under ``applied_plans/``; all other
backends retain the local file.
"""

from __future__ import annotations

import errno
import json
import logging
import math
import os
import re
import stat
import tempfile
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from drt import __version__

if TYPE_CHECKING:
    from drt.mcp._context import DescriptorSafeManifestPath
    from drt.state.plan_claim import PlanClaimStore

_DURATION = re.compile(r"^(\d+)([smhd])$")
_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}
_DRIFT_SHOWN = 10
_CLOCK_SKEW = timedelta(minutes=5)
_DRIFT_ITEM_CHARS = 300
PLAN_ID_PATTERN = re.compile(r"plan-[0-9a-f]{16}")  # use fullmatch(): `$` allows a trailing newline


class ApplyRefused(Exception):
    """Nothing was written, for the reason in the message."""


class ApplyAborted(ApplyRefused):
    """The person declined the confirmation: nothing was written, and it is not an error."""


@dataclass
class ApplyOutcome:
    plan_id: str
    sync: str
    applied: bool
    message: str = ""
    run_id: str | None = None
    entry: dict[str, Any] = field(default_factory=dict)
    had_error: bool = False
    guards_forced: list[dict[str, Any]] = field(default_factory=list)
    drifted: int = 0


@dataclass(frozen=True)
class LoadedExactPayload:
    """Decrypted rows plus the identity of the sidecar they came from."""

    records: list[dict[str, Any]]
    identity: tuple[int, int]


def _validate_partial_review_option(
    doc: dict[str, Any], *, exact: bool, accept_partial_review: bool
) -> None:
    """Refuse an unacknowledged incomplete generated-AI review.

    The counts are part of the sealed plan document. Exact replay callers must
    therefore use the recorded counts rather than trying to infer completeness
    from the decrypted payload or from a newly rendered review.
    """
    if accept_partial_review and not exact:
        raise ApplyRefused("--accept-partial-review is only valid with --exact.")

    ai = doc.get("ai")
    generated_ai = (
        isinstance(ai, dict)
        and isinstance(ai.get("realtime"), dict)
        and ai["realtime"].get("status") == "generated"
    )
    if not generated_ai:
        if accept_partial_review:
            raise ApplyRefused(
                "--accept-partial-review is only valid for an exact replay plan with "
                "generated AI output."
            )
        return
    if not exact:
        return

    review = ai.get("review") if isinstance(ai, dict) else None
    if (
        not isinstance(review, dict)
        or not isinstance(review.get("hidden"), int)
        or not isinstance(review.get("shortened"), int)
    ):
        raise ApplyRefused(
            "The generated-AI plan has no authenticated AI review counts; re-run "
            "`drt plan --generate-ai`."
        )
    hidden = review["hidden"]
    shortened = review["shortened"]
    if hidden < 0 or shortened < 0:
        raise ApplyRefused(
            "The generated-AI plan has invalid authenticated AI review counts; re-run "
            "`drt plan --generate-ai`."
        )
    if hidden or shortened:
        if accept_partial_review:
            return
        raise ApplyRefused(
            "Exact apply refuses this incomplete AI review: "
            f"{hidden} output(s) hidden beyond the review row limit and "
            f"{shortened} value(s) shortened/bounded. Pass --accept-partial-review "
            "to acknowledge these counts and apply."
        )


class _ExactReplaySource:
    """In-memory source whose rows already passed source-side transforms."""

    def __init__(self, rows: list[dict[str, Any]], column_types: dict[str, str]) -> None:
        self._rows = rows
        self._column_types = column_types

    def extract(
        self,
        _query: str,
        _config: Any,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Iterator[dict[str, Any]]:
        del query_tags
        for row in self._rows:
            yield dict(row)

    def test_connection(self, _config: Any) -> bool:
        return True

    def source_column_types(self) -> dict[str, str]:
        """Reproduce only config-declared types; cursor metadata was not sealed."""
        return dict(self._column_types)


def _exact_replay_sync(sync: Any) -> Any:
    """Clone a sync and disable transforms already represented in the payload."""
    replay = sync.model_copy(deep=True)
    replay.columns = None
    replay.contract = None
    replay.sync.computed_fields = None
    replay.sync.field_mappings = None
    replay.sync.mask = None
    # A generated-AI payload is authoritative. Removing the config before the
    # engine sees the replay makes exact verification and delivery incapable of
    # consulting the cache, estimating tokens, or calling a provider.
    replay.sync.ai = None
    if hasattr(replay.destination, "lookups"):
        replay.destination.lookups = None
    return replay


def parse_duration(text: str) -> timedelta:
    match = _DURATION.match(text.strip())
    if not match:
        raise ValueError("use a number and a unit: 30m, 24h, 7d")
    return timedelta(seconds=int(match.group(1)) * _UNITS[match.group(2)])


def describe_drift(report: dict[str, Any]) -> str:
    lines = ["The world no longer matches the plan:"]
    for label, items in (
        ("planned but no longer the case", report["removed"]),
        ("not in the plan", report["added"]),
    ):
        if not items:
            continue
        lines.append(f"  {len(items)} entr{'y' if len(items) == 1 else 'ies'} {label}:")
        for item in items[:_DRIFT_SHOWN]:
            shown = {"action": item.get("action"), "key": item.get("key")}
            text = json.dumps(shown, default=str, sort_keys=True)
            if len(text) > _DRIFT_ITEM_CHARS:
                text = f"{text[:_DRIFT_ITEM_CHARS]}... (+{len(text) - _DRIFT_ITEM_CHARS} chars)"
            lines.append(f"    - {text}")
        if len(items) > _DRIFT_SHOWN:
            lines.append(f"    ... and {len(items) - _DRIFT_SHOWN} more")
    return "\n".join(lines)


def claims_dir(project_dir: Path) -> Path:
    return project_dir / ".drt" / "applied_plans"


def _claim_path(project_dir: Path, plan_id: str) -> Path:
    return claims_dir(project_dir) / f"{plan_id}.json"


def _read_claim(
    project_dir: Path, plan_id: str, claim_store: PlanClaimStore | None = None
) -> dict[str, Any] | None:
    if claim_store is not None:
        return claim_store.read(plan_id)
    try:
        text = _claim_path(project_dir, plan_id).read_text(encoding="utf-8")
        value = json.loads(text)
        return value if isinstance(value, dict) else None
    except (OSError, ValueError):
        return None


def _refuse_if_claimed(
    project_dir: Path, plan_id: str, claim_store: PlanClaimStore | None = None
) -> None:
    from drt.cli._plan_runner import PlanCliError

    try:
        claim = _read_claim(project_dir, plan_id, claim_store)
    except Exception as exc:  # noqa: BLE001 - shared claims must fail closed
        location = (
            claim_store.location(plan_id)
            if claim_store is not None
            else str(_claim_path(project_dir, plan_id))
        )
        raise PlanCliError(
            f"Cannot read the shared claim for plan {plan_id} at {location}; refusing to apply."
        ) from exc
    if claim is None and (
        claim_store is not None or not _claim_path(project_dir, plan_id).exists()
    ):
        return
    state = (claim or {}).get("state", "unknown")
    when = (claim or {}).get("claimed_at", "?")
    if state == "success":
        message = f"Plan {plan_id} was already applied ({when})."
    elif state == "pending":
        claim_location: str = (
            claim_store.location(plan_id)
            if claim_store is not None
            else str(_claim_path(project_dir, plan_id))
        )
        message = (
            f"Plan {plan_id} is being applied, or an earlier apply stopped part-way "
            f"(claimed {when}). Check the destination before doing anything else; "
            f"{claim_location} records the attempt."
        )
    else:
        message = f"Plan {plan_id} was already attempted (state: {state}, {when})."
    raise PlanCliError(f"{message} A plan is single-use; run `drt plan` again.")


def _claim(
    project_dir: Path,
    plan_id: str,
    sync_name: str,
    run_id: str,
    forced: list[str] | None = None,
    approved_by: str | None = None,
    claim_store: PlanClaimStore | None = None,
) -> None:
    """Atomically take the plan. Raises ``FileExistsError`` if someone already did."""
    record = {
        "plan_id": plan_id,
        "sync": sync_name,
        "run_id": run_id,
        "state": "pending",
        "claimed_at": datetime.now(timezone.utc).isoformat(),
        **({"guards_forced": forced} if forced else {}),
        **({"approved_by": approved_by} if approved_by else {}),
    }
    if claim_store is not None:
        from drt.state.plan_claim import PlanClaimAlreadyExists, PlanClaimError

        try:
            claim_store.create(record)
        except PlanClaimAlreadyExists as exc:
            raise FileExistsError from exc
        except PlanClaimError as exc:
            raise RuntimeError(
                f"Cannot write the shared claim for plan {plan_id}; refusing to apply: {exc}"
            ) from exc
        except Exception as exc:  # noqa: BLE001 - never fall back to local claims
            raise RuntimeError(
                f"Cannot write the shared claim for plan {plan_id}; refusing to apply."
            ) from exc
        return
    claims_dir(project_dir).mkdir(parents=True, exist_ok=True)
    fd = os.open(_claim_path(project_dir, plan_id), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(record, handle)


def _finish_claim(
    project_dir: Path,
    plan_id: str,
    state: str,
    claim_store: PlanClaimStore | None = None,
) -> None:
    """Record the outcome. Never raises: by now the destination may already have
    been written, and a bookkeeping failure must not hide that (or an earlier error)."""
    log = logging.getLogger(__name__)
    try:
        if claim_store is not None:
            claim_store.finish(plan_id, state)
            return
        claim = _read_claim(project_dir, plan_id) or {"plan_id": plan_id}
        claim.update(state=state, finished_at=datetime.now(timezone.utc).isoformat())
        # Private, exclusive temp file in the same directory (mkstemp is 0600 and
        # does not follow a pre-existing symlink), then an atomic rename.
        fd, tmp_name = tempfile.mkstemp(
            dir=claims_dir(project_dir), prefix=f".{plan_id}.", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(claim, handle)
            os.replace(tmp_name, _claim_path(project_dir, plan_id))
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
    except Exception as e:  # noqa: BLE001 - see docstring
        log.warning(
            "Could not record the outcome of plan %s (%s); %s still says 'pending'.",
            plan_id,
            e,
            claim_store.location(plan_id)
            if claim_store is not None
            else _claim_path(project_dir, plan_id),
        )


def preflight_document(
    plan_text: str, *, project_dir: Path = Path("."), max_age: timedelta = timedelta(hours=24)
) -> dict[str, Any]:
    """Every check on a plan that needs no source or destination access.

    Authenticity (keyed seal, digest, plan id), drt major version, age, and the
    single-use claim. ``drt apply <dir>`` runs this on every plan *before* the
    first write, so a plan that is already refusable cannot leave a deployment
    half applied.
    """
    from drt.cli._plan_runner import PlanCliError, load_plan_key
    from drt.engine.plan import PlanDocumentError, load_plan_document

    try:
        doc = load_plan_document(plan_text, load_plan_key(project_dir))
    except PlanDocumentError as e:
        message = f"Cannot apply the plan: {e}"
        if "plan key" in str(e):
            message += (
                ". Set the same DRT_PLAN_KEY where you plan and where you apply, or apply "
                "from the workspace that made the plan."
            )
        raise ApplyRefused(message) from e

    plan_major = str(doc["drt_version"]).split(".")[0]
    if plan_major != __version__.split(".")[0]:
        raise ApplyRefused(
            f"The plan was made by drt {doc['drt_version']} and cannot be applied by "
            f"drt {__version__} (different major version). Re-run `drt plan`."
        )

    try:
        created = datetime.fromisoformat(doc["created_at"])
    except ValueError as e:
        raise ApplyRefused("The plan's created_at is not a valid timestamp.") from e
    if created.tzinfo is None:
        created = created.replace(tzinfo=timezone.utc)
    age = datetime.now(timezone.utc) - created
    if age < -_CLOCK_SKEW:
        raise ApplyRefused(
            "The plan's created_at is in the future; refusing it. Re-run `drt plan`."
        )
    if age > max_age:
        raise ApplyRefused(
            f"The plan is {age} old, older than --max-age {max_age}. Re-run `drt plan`."
        )
    try:
        _refuse_if_claimed(project_dir, doc["plan_id"])
    except PlanCliError as e:
        raise ApplyRefused(str(e)) from e
    ai = doc.get("ai")
    if isinstance(ai, dict) and isinstance(ai.get("narrative"), dict):
        raise ApplyRefused(
            "Plans for sync.ai.narrative are not applicable: narrative execution is not "
            "implemented, so this plan cannot be applied."
        )
    return doc


def load_exact_payload(
    plan_text: str,
    payload_path: Path,
    *,
    project_dir: Path = Path("."),
    max_age: timedelta = timedelta(hours=24),
    accept_partial_review: bool = False,
) -> LoadedExactPayload:
    """Vetted, decrypted sidecar rows. Plaintext never leaves memory."""
    doc = preflight_document(plan_text, project_dir=project_dir, max_age=max_age)
    _validate_partial_review_option(doc, exact=True, accept_partial_review=accept_partial_review)
    expected = doc.get("payload")
    if not isinstance(expected, dict):
        raise ApplyRefused(
            "The plan has no exact replay payload. Re-run `drt plan --include-values`."
        )
    sealed_bytes = expected["bytes"]
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    if nofollow:
        flags |= nofollow
    elif payload_path.is_symlink():
        # O_NOFOLLOW is unavailable on this platform. Preserve the explicit
        # refusal even though POSIX platforms take the race-free branch above.
        raise ApplyRefused(
            f"Exact replay sidecar must be a regular file, not a symlink: {payload_path}"
        )
    try:
        fd = os.open(payload_path, flags)
    except FileNotFoundError as e:
        raise ApplyRefused(f"Exact replay sidecar is missing: {payload_path}") from e
    except OSError as e:
        if nofollow and e.errno == errno.ELOOP:
            raise ApplyRefused(
                f"Exact replay sidecar must be a regular file, not a symlink: {payload_path}"
            ) from e
        raise ApplyRefused(f"Cannot read exact replay sidecar {payload_path}: {e}") from e
    try:
        with os.fdopen(fd, "rb") as handle:
            file_stat = os.fstat(handle.fileno())
            if not stat.S_ISREG(file_stat.st_mode):
                raise ApplyRefused(f"Exact replay sidecar must be a regular file: {payload_path}")
            # The byte count is authenticated by the plan seal. One extra byte
            # is enough to detect growth without ever reading an unbounded file.
            ciphertext = handle.read(sealed_bytes + 1)
    except OSError as e:
        raise ApplyRefused(f"Cannot read exact replay sidecar {payload_path}: {e}") from e
    if len(ciphertext) > sealed_bytes:
        raise ApplyRefused(
            "Cannot apply the exact replay payload: the sidecar is larger than "
            "the byte count sealed in the plan."
        )

    from drt.cli._plan_payload import PlanPayloadError, decrypt_rows

    try:
        records = decrypt_rows(ciphertext, expected)
        return LoadedExactPayload(
            records=records,
            identity=(file_stat.st_dev, file_stat.st_ino),
        )
    except PlanPayloadError as e:
        raise ApplyRefused(f"Cannot apply the exact replay payload: {e}") from e


MANIFEST_NAME = "manifest.json"
_PLAN_FILE = re.compile(r"\d{3,}-[A-Za-z0-9._-]+\.json")


def load_plan_directory(
    directory: Path, *, project_dir: Path = Path("."), max_age: timedelta = timedelta(hours=24)
) -> list[tuple[str, str]]:
    """The plans in a ``drt plan --all`` directory, in apply order, fully vetted.

    A directory is only trusted through its authenticated manifest. It must come
    from a run in which every sync was planned or knowingly unavailable (a sync
    that *failed* to plan means the run was incomplete), hold exactly the files
    the manifest lists, and each file must be the plan the manifest names. Every
    plan then passes the offline checks before anything is written.
    """
    from drt.cli._plan_runner import load_plan_key
    from drt.engine.plan import PlanDocumentError, load_manifest

    try:
        manifest = load_manifest(
            (directory / MANIFEST_NAME).read_text(encoding="utf-8"), load_plan_key(project_dir)
        )
    except FileNotFoundError as e:
        raise ApplyRefused(
            f"{directory} has no {MANIFEST_NAME}. Plans are applied from a directory written "
            "by `drt plan --all`, which records every sync it planned."
        ) from e
    except (OSError, PlanDocumentError) as e:
        message = f"Cannot apply {directory}: {e}"
        if "plan key" in str(e):
            message += (
                ". Set the same DRT_PLAN_KEY secret where you plan and where you apply "
                "(an unset or empty secret makes each runner invent its own key)."
            )
        raise ApplyRefused(message) from e

    failed = [e["sync"] for e in manifest["syncs"] if e.get("status") == "error"]
    if failed:
        raise ApplyRefused(
            "The plan run was incomplete: "
            + ", ".join(str(n) for n in failed)
            + " could not be planned. Nothing was applied; fix the cause and re-run the plan."
        )

    planned = [e for e in manifest["syncs"] if e.get("status") == "planned"]
    listed = {str(e["file"]) for e in planned}
    present = {p.name for p in directory.glob("*.json") if p.name != MANIFEST_NAME}
    if present != listed or any(not _PLAN_FILE.fullmatch(name) for name in listed):
        extra, missing = sorted(present - listed), sorted(listed - present)
        raise ApplyRefused(
            "The plan files do not match the manifest"
            + (f"; not in the manifest: {', '.join(extra)}" if extra else "")
            + (f"; missing: {', '.join(missing)}" if missing else "")
            + ". Re-run `drt plan --all` into an empty directory."
        )

    plans: list[tuple[str, str]] = []
    for entry in planned:
        name = str(entry["file"])
        text = (directory / name).read_text(encoding="utf-8")
        doc = preflight_document(text, project_dir=project_dir, max_age=max_age)
        if doc["plan_id"] != entry.get("plan_id") or doc["sync"]["name"] != entry["sync"]:
            raise ApplyRefused(f"{name} is not the plan the manifest recorded; refusing it.")
        plans.append((name, text))
    return plans


def apply_plan(
    plan_text: str,
    *,
    project_dir: Path = Path("."),
    approved: bool = False,
    approved_by: str | None = None,
    confirm: Callable[[str], bool] | None = None,
    max_age: timedelta = timedelta(hours=24),
    allow_drift_pct: float = 0.0,
    force_guards: bool = False,
    cursor_value: str | None = None,
    cli_vars: dict[str, Any] | None = None,
    profile_name: str | None = None,
    manifest_path: Path | DescriptorSafeManifestPath | None = None,
    json_output: bool = False,
    notify: Callable[[str], None] | None = None,
    expect_plan_id: str | None = None,
    exact_records: list[dict[str, Any]] | None = None,
    allow_hooks: bool = False,
    accept_partial_review: bool = False,
) -> ApplyOutcome:
    """Verify a plan against the live world and, only if it still matches, write it.

    ``approved`` is the caller's assertion that a human said yes (``--auto-approve``,
    or the MCP client's permission prompt); without it ``confirm`` is asked, and
    with neither nothing is written. ``approved_by`` is recorded, not checked.
    """
    from drt._identifiers import new_run_id
    from drt.cli._helpers import get_source
    from drt.cli._plan_runner import (
        PlanCliError,
        compute_plan,
        compute_plan_from_records,
    )
    from drt.cli.commands.run import (
        _run_one,
        _RunContext,
        _sanitize_entry_for_artifact,
        _write_run_results,
    )
    from drt.engine.plan import drift_report

    say = notify or (lambda _message: None)

    if not math.isfinite(allow_drift_pct) or allow_drift_pct < 0 or allow_drift_pct > 100:
        raise ApplyRefused("allow_drift_pct must be between 0 and 100.")

    doc = preflight_document(plan_text, project_dir=project_dir, max_age=max_age)
    exact = exact_records is not None
    _validate_partial_review_option(doc, exact=exact, accept_partial_review=accept_partial_review)
    plan_id = doc["plan_id"]
    sync_name = doc["sync"]["name"]
    if expect_plan_id is not None and plan_id != expect_plan_id:
        # The caller asked for one plan and was handed another (a file swapped
        # under a different name); applying it would bypass the approval that
        # named the requested one.
        raise ApplyRefused(
            f"The stored plan is {plan_id}, not the requested {expect_plan_id}; refusing it. "
            "Call drt_plan again."
        )
    ai = doc.get("ai")
    generated_ai = (
        isinstance(ai, dict)
        and isinstance(ai.get("realtime"), dict)
        and ai["realtime"].get("status") == "generated"
    )
    has_api_reads = isinstance(doc.get("api_reads"), dict)
    if has_api_reads and not exact:
        raise ApplyRefused(
            "Plans that use API reads require --exact so the verified replay payload is the "
            "only data written. Re-run apply with --exact and the plan payload."
        )
    if generated_ai and not exact:
        raise ApplyRefused(
            "This plan contains generated AI output and can only be applied with --exact; "
            "refusing non-exact apply so it cannot call a model or regenerate row.ai."
        )
    if exact and not isinstance(doc.get("payload"), dict):
        raise ApplyRefused(
            "The plan has no exact replay payload. Re-run `drt plan --include-values`."
        )

    claimed_run_id: str | None = None

    def preflight(_project: Any, _state_bundle: Any, _sync: Any) -> None:
        claim_store = getattr(_state_bundle, "plan_claim", None)
        if claimed_run_id is not None:
            claim = _read_claim(project_dir, plan_id, claim_store)
            if (
                isinstance(claim, dict)
                and claim.get("state") == "pending"
                and claim.get("run_id") == claimed_run_id
            ):
                return
        _refuse_if_claimed(project_dir, plan_id, claim_store)

    # Only a plan that was built with API reads may spend quota again while being
    # verified; anything else is refused on its fingerprints without a vendor call.
    spend_reads = doc.get("api_reads") is not None

    try:
        if exact:
            assert exact_records is not None
            ctx_plan = compute_plan_from_records(
                sync_name,
                exact_records,
                redact_keys=bool(doc["options"]["redact_keys"]),
                cursor_value=cursor_value,
                cli_vars=cli_vars,
                profile_name=profile_name,
                manifest_path=manifest_path,
                project_dir=project_dir,
                preflight=preflight,
                allow_api_reads=spend_reads,
                generated_ai=generated_ai,
                expected_fingerprints=doc["fingerprints"],
            )
        else:
            ctx_plan = compute_plan(
                sync_name,
                redact_keys=bool(doc["options"]["redact_keys"]),
                cursor_value=cursor_value,
                cli_vars=cli_vars,
                profile_name=profile_name,
                manifest_path=manifest_path,
                project_dir=project_dir,
                preflight=preflight,
                allow_api_reads=spend_reads,
                expected_fingerprints=doc["fingerprints"],
            )
    except PlanCliError as e:
        raise ApplyRefused(str(e)) from e

    current = ctx_plan.plan
    if not current.available:
        raise ApplyRefused(f"Cannot verify the plan: {current.unavailable_reason}")
    if current.config_hash != doc["fingerprints"]["config_hash"]:
        raise ApplyRefused(
            "The sync definition (or the model SQL it references) changed since the plan "
            "was made. Re-run `drt plan`."
        )
    if current.environment_hash != doc["fingerprints"]["environment_hash"]:
        raise ApplyRefused(
            "The environment differs from the one the plan was made in (profile, project "
            "vars, environment variables or the resolved destination). Re-run `drt plan` "
            "here, or apply from the environment that made the plan."
        )
    if current.to_dict().get("hooks") != doc.get("hooks"):
        raise ApplyRefused(
            "The hook configuration differs from the plan (only its keyed digest is stored). "
            "Re-run `drt plan`."
        )
    if not exact and current.cursor_hash != doc["fingerprints"]["cursor_hash"]:
        raise ApplyRefused(
            "The incremental watermark moved since the plan was made, so the plan covers a "
            "different window. Re-run `drt plan`."
        )
    if current.ddl != doc.get("ddl", []):
        if exact:
            raise ApplyRefused(
                "Exact replay could not reproduce the plan's DDL. The destination schema may "
                "have changed, or the plan may have depended on source cursor type metadata, "
                "which is not stored in the replay payload. Declare managed columns and portable "
                "types in sync.columns, then re-run `drt plan --include-values`."
            )
        raise ApplyRefused(
            "The destination schema changed since the plan was made, so the DDL preview no "
            "longer matches. Re-run `drt plan`."
        )
    planned_api_reads = doc.get("api_reads")
    current_api_reads = current.api_reads
    if planned_api_reads is not None and current_api_reads != {
        "calls": planned_api_reads["calls"],
        "rows": planned_api_reads["rows"],
    }:
        raise ApplyRefused(
            "The vendor API read cost changed since the plan was made. Re-run `drt plan`."
        )

    drifted = 0
    if current.digest != doc["digest"]:
        report = drift_report(doc["entries"], [e.to_dict() for e in current.entries])
        drifted = report["drifted"]
        pct = 100.0 * drifted / max(len(doc["entries"]), 1)
        word = "y" if drifted == 1 else "ies"
        # Zero tolerance means any difference at all; the percentage is only
        # consulted when the operator opted into some drift.
        if allow_drift_pct == 0 or pct > allow_drift_pct:
            raise ApplyRefused(
                describe_drift(report)
                + f"\n  {drifted} entr{word} drifted ({pct:.1f}% of the plan; allowed "
                f"{allow_drift_pct}%). Nothing was written."
            )
        say(f"Proceeding despite drift: {drifted} entr{word} ({pct:.1f}% <= {allow_drift_pct}%).")

    summary = current.summary
    parts = [f"{summary[a]} {a}" for a in summary if summary[a]]
    if not current.has_changes:
        hook_note = " Configured hooks were not run." if current.hook_digest is not None else ""
        return ApplyOutcome(
            plan_id,
            sync_name,
            applied=False,
            message=f"The plan has no changes; nothing to apply.{hook_note}",
        )
    if current.hook_digest is not None and not allow_hooks:
        raise ApplyRefused(
            "This apply contains SQL hooks, but hook execution is disabled by default; "
            "pass --allow-hooks to execute them. Refusing to apply."
        )

    # Guards are judged on the freshly recomputed plan. A force can waive only
    # a trip that was also present in the reviewed artifact, and only up to the
    # reviewed observed value; it is approval of that plan, not of later growth.
    tripped = [t.to_dict() for t in current.guard_trips]
    if tripped and not force_guards:
        raise ApplyRefused(
            "Change guards tripped; nothing was written:\n"
            + "\n".join(f"  - {t['message']}" for t in tripped)
            + "\nFix the cause, or review and re-run with --force-guards."
        )
    reviewed_trips = {str(t["guard"]): t for t in doc.get("guards", {}).get("tripped", [])}
    reviewed_deletes = int(doc["summary"]["delete"])
    reviewed_baseline_present = "delete_baseline" in doc["summary"]
    reviewed_baseline_value = doc["summary"].get("delete_baseline")
    reviewed_baseline = (
        int(reviewed_baseline_value) if reviewed_baseline_value is not None else None
    )
    if tripped and force_guards:
        for trip in current.guard_trips:
            reviewed = reviewed_trips.get(trip.guard)
            larger = reviewed is None
            if not larger and trip.guard == "max_deletes":
                larger = current.summary["delete"] > reviewed_deletes
            elif not larger and trip.guard == "max_delete_pct":
                if not reviewed_baseline_present:
                    raise ApplyRefused(
                        "The reviewed plan omits delete_baseline, so "
                        "--force-guards cannot safely bound max_delete_pct. Re-run `drt plan`."
                    )
                if current.delete_baseline and reviewed_baseline:
                    larger = (
                        current.summary["delete"] * reviewed_baseline
                        > reviewed_deletes * current.delete_baseline
                    )
                else:
                    larger = current.summary["delete"] > reviewed_deletes
            if larger:
                raise ApplyRefused(
                    f"{trip.message}. This trip is larger than (or was absent from) the "
                    "reviewed plan, so --force-guards cannot waive it. Re-run `drt plan`."
                )

    if tripped:
        say(
            "Applying despite tripped guards (--force-guards): "
            + "; ".join(str(t["message"]) for t in tripped)
        )

    if not approved:
        if confirm is None:
            raise ApplyRefused("Approval is required to apply a plan.")
        question = f"Apply plan {plan_id} to {current.destination}: {', '.join(parts)}."
        hook_phases = current.hook_phases
        if exact:
            hook_phases = tuple(phase for phase in hook_phases if phase == "post_load")
        if hook_phases:
            question += f" Hook phases to run: {', '.join(hook_phases)}."
        if not confirm(question):
            raise ApplyAborted("Aborted. Nothing was written.")

    project = ctx_plan.project
    state_bundle = ctx_plan.state_bundle
    claim_store = getattr(state_bundle, "plan_claim", None)
    run_id = new_run_id()
    try:
        _claim(
            project_dir,
            plan_id,
            sync_name,
            run_id,
            [str(t["guard"]) for t in tripped],
            approved_by,
            claim_store,
        )
    except RuntimeError as e:
        raise ApplyRefused(str(e)) from e
    except FileExistsError as e:
        raise ApplyRefused(
            f"Plan {plan_id} was just taken by another apply. A plan is single-use; "
            "nothing was written by this command."
        ) from e

    claimed_run_id = run_id
    from drt.engine.contract import declared_destination_types

    verified_sync = ctx_plan.sync
    verified_project = project
    exact_column_types = declared_destination_types(
        verified_sync.columns,
        verified_sync.sync.field_mappings,
        verified_sync.sync.mask,
    )
    apply_source = (
        _ExactReplaySource(exact_records or [], exact_column_types)
        if exact
        else get_source(ctx_plan.profile)
    )
    hook_outcomes: list[Any] = []
    source_hook_tags: dict[str, str] | None = None
    if project.query_tagging.enabled:
        from drt.config.query_tags import build_query_tags

        source_hook_tags = build_query_tags(sync_name, run_id, project.query_tagging.extra)

    # Source-side hooks are deliberately outside run_sync here. The claim is
    # the once-only boundary; after execution, a hook-free replan proves that
    # its source-side effects did not change the reviewed destination writes.
    from drt.engine.run_hooks import run_project_hook
    from drt.engine.sync import execute_pre_extract_hook

    # Once on_run_start has completed, on_run_end is a lifecycle obligation even
    # when a later source hook, re-verification, or sync fails. Keep the
    # invocation's original failure authoritative if the end hook also fails.
    project_hooks_started = False
    project_end_hook_ran = False
    source_hooks_ran = False
    if not exact and project.on_run_start:
        try:
            run_project_hook(
                apply_source,
                ctx_plan.profile,
                project.on_run_start,
                phase="on_run_start",
                run_id=run_id,
                rows_synced=0,
                status="running",
                project_variables=project.vars,
                query_tags=source_hook_tags,
                dry_run=False,
            )
            project_hooks_started = True
            source_hooks_ran = True
        except Exception as exc:
            _finish_claim(project_dir, plan_id, "failed", claim_store)
            raise ApplyRefused(f"Apply source hook failed: {exc}") from None
        except BaseException:
            _finish_claim(project_dir, plan_id, "failed", claim_store)
            raise
    if not exact:
        project_hooks_started = True

    def run_end_after_failure() -> None:
        """Run the end barrier once without replacing an earlier failure."""
        nonlocal project_end_hook_ran
        if exact or not project_hooks_started or project_end_hook_ran:
            return
        project_end_hook_ran = True
        try:
            run_project_hook(
                apply_source,
                ctx_plan.profile,
                verified_project.on_run_end,
                phase="on_run_end",
                run_id=run_id,
                rows_synced=0,
                status="failed",
                project_variables=verified_project.vars,
                query_tags=source_hook_tags,
                dry_run=False,
            )
        except BaseException:
            # The error that caused apply to fail is more actionable and must
            # remain the one reported to the operator.
            return

    if not exact and ctx_plan.sync.sync.hooks is not None and ctx_plan.sync.sync.hooks.pre_extract:
        sync_run_id = new_run_id()
        try:
            hook_outcomes = execute_pre_extract_hook(
                sync=ctx_plan.sync,
                source=apply_source,
                profile=ctx_plan.profile,
                query_tags=source_hook_tags,
                # Model SQL may use invocation vars, but hooks use the same
                # owner-only context as `drt run`: project vars plus DRT_VAR_*.
                project_vars=project.vars,
                run_id=run_id,
                sync_run_id=sync_run_id,
            )
            source_hooks_ran = True
        except Exception as exc:
            _finish_claim(project_dir, plan_id, "failed", claim_store)
            run_end_after_failure()
            raise ApplyRefused(f"Apply source hook failed: {exc}") from None
        except BaseException:
            _finish_claim(project_dir, plan_id, "failed", claim_store)
            run_end_after_failure()
            raise

    if not exact and source_hooks_ran:
        try:
            after_hooks_context = compute_plan(
                sync_name,
                redact_keys=bool(doc["options"]["redact_keys"]),
                cursor_value=cursor_value,
                cli_vars=cli_vars,
                profile_name=profile_name,
                manifest_path=manifest_path,
                project_dir=project_dir,
                preflight=preflight,
            )
        except PlanCliError as exc:
            _finish_claim(project_dir, plan_id, "failed", claim_store)
            run_end_after_failure()
            raise ApplyRefused(
                "Could not reverify the plan after source hooks: "
                f"{exc} Those hooks already ran and will run again on a new apply."
            ) from None
        except BaseException:
            _finish_claim(project_dir, plan_id, "failed", claim_store)
            run_end_after_failure()
            raise
        after_hooks = after_hooks_context.plan
        after_hooks_doc = after_hooks.to_dict()
        if (
            not after_hooks.available
            or after_hooks.config_hash != current.config_hash
            or after_hooks.environment_hash != current.environment_hash
            or after_hooks.cursor_hash != current.cursor_hash
            or after_hooks.digest != current.digest
            or after_hooks.ddl != current.ddl
            or after_hooks_doc.get("hooks") != doc.get("hooks")
        ):
            _finish_claim(project_dir, plan_id, "failed", claim_store)
            run_end_after_failure()
            raise ApplyRefused(
                "The plan changed after source hooks ran; refusing to write. "
                "Those hooks already ran and will run again on a new apply. "
                "Run `drt plan` again."
            )
        # Keep the exact in-memory definitions returned by the successful
        # re-verification. Do not reload sync YAMLs between this digest check
        # and the write.
        verified_sync = after_hooks_context.sync
        verified_project = after_hooks_context.project

    started_at = datetime.now(timezone.utc).isoformat()
    t0 = time.monotonic()
    replay_sync = _exact_replay_sync(verified_sync) if exact else verified_sync
    ctx = _RunContext(
        source=apply_source,
        state_mgr=state_bundle.state,
        history_mgr=state_bundle.history,
        dlq_store=state_bundle.dlq,
        history_retention_days=verified_project.history.retention_days,
        json_mode=json_output,
        dry_run=False,
        verbose=False,
        quiet=json_output,
        log_json=False,
        # The window the plan was verified over, not whatever the watermark says now.
        cursor_value=ctx_plan.cursor_value_used,
        vars=ctx_plan.project_vars,
        # Invocation vars above are for model rendering only. Hook rendering
        # receives the owner-only project mapping, with DRT_VAR_* added by the
        # hook template environment.
        project_vars=verified_project.vars,
        query_tagging=verified_project.query_tagging,
        run_id=run_id,
        sync_run_id=sync_run_id if not exact and hook_outcomes else None,
        hook_entry_point="drt apply",
        allow_hooks=allow_hooks,
        allow_project_run_hooks=True,
        pre_extract_hook_already_run=bool(hook_outcomes),
        pre_extract_hook_outcomes=hook_outcomes or None,
        # Verification already re-diffed these exact rows against the live
        # destination. Ledger filtering would make delivery disagree with the
        # verified plan and could turn a required write into a silent skip.
        idempotency_ledger=None if exact else state_bundle.ledger,
        audit_trail=state_bundle.audit_trail,
        audit_fields=verified_project.state.audit_trail.fields,
        audit_retain_days=verified_project.state.audit_trail.retain_days or 30,
        force_guards=force_guards,
        reviewed_forced_guards=set(reviewed_trips) if force_guards else None,
        reviewed_guard_deletes=reviewed_deletes if force_guards else None,
        reviewed_guard_baseline=reviewed_baseline if force_guards else None,
        plan_id=plan_id,
        approved_by=approved_by or None,
        exact=True if exact else None,
        project_dir=project_dir,
        project=verified_project,
    )
    try:
        _name, entry, had_error = _run_one(replay_sync, ctx, ctx_plan.profile)
    except BaseException:
        _finish_claim(
            project_dir, plan_id, "failed", claim_store
        )  # never raises: cannot mask this error
        run_end_after_failure()
        raise
    if project_hooks_started:
        project_end_hook_ran = True
        raw_rows_synced = entry.get("rows_synced", 0)
        rows_synced = raw_rows_synced if isinstance(raw_rows_synced, int) else 0
        run_status: Literal["success", "partial", "failed"] = (
            "success" if not had_error else ("partial" if rows_synced else "failed")
        )
        try:
            run_project_hook(
                apply_source,
                ctx_plan.profile,
                verified_project.on_run_end,
                phase="on_run_end",
                run_id=run_id,
                rows_synced=rows_synced,
                status=run_status,
                project_variables=verified_project.vars,
                query_tags=source_hook_tags,
                dry_run=False,
            )
        except Exception as exc:
            had_error = True
            entry["status"] = "failed"
            entry["error"] = f"Apply source hook failed: {exc}"
        except BaseException:
            _finish_claim(project_dir, plan_id, "failed", claim_store)
            raise
    _finish_claim(project_dir, plan_id, "failed" if had_error else "success", claim_store)
    entry["plan_id"] = plan_id
    if approved_by:
        entry["approved_by"] = approved_by
    if exact:
        entry["exact"] = True
    if tripped:
        # Apply records the reviewed override under one canonical key. The
        # engine's generic ``guards`` field is for plain run/MCP run output and
        # would duplicate the same trip here.
        entry.pop("guards", None)
        entry["guards_forced"] = tripped
    _write_run_results(
        project_dir / "target" / "drt",
        run_id=run_id,
        started_at=started_at,
        results=[_sanitize_entry_for_artifact(entry)],
        succeeded=0 if had_error else 1,
        failed=1 if had_error else 0,
        skipped=0,
        total_duration=round(time.monotonic() - t0, 2),
        exit_code=1 if had_error else 0,
    )
    return ApplyOutcome(
        plan_id,
        sync_name,
        applied=True,
        run_id=run_id,
        entry=entry,
        had_error=had_error,
        guards_forced=tripped,
        drifted=drifted,
    )
