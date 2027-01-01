"""Which destinations ``drt plan`` can plan, declared per destination type (#1223).

``drt plan`` is only as honest as its coverage: a destination that cannot report
what it currently holds (or whose writes drt cannot preview) answers *plan
unavailable, with a reason* instead of a partial plan. This module is the one
declared place that says which is which, so the answer is visible in the docs and
a new destination cannot ship without stating it.

This describes the *destination's* capability to answer "what exists today". Every
plan additionally needs a destination row-identity key (usually ``upsert_key``;
HubSpot API reads use ``id_property``) and a sync that a plan can represent (see
"When a plan is unavailable" in ``docs/guides/plan.md``); a keyless sync is reported
unavailable whatever the destination.

Status values:

``available``
    The destination can be read back, so every sync mode it implements can be
    planned with a true create/update/delete change set.
``partial``
    Only some write shapes can be planned (for example append-only
    ``mode: insert``, whose write is known exactly without reading the target,
    or a destination whose keyed read-back is limited to merge).
``api-reads``
    Planned through bounded exact-key vendor API reads (#472, ADR 0018): opt-in with
    ``plan.api_reads`` in the sync, create/update only, a call budget, comparison is
    conservative. The destination implements ``KeyedReadDestination``.
``needs-api-diff``
    The destination has an API that could answer "what exists today"; planning it
    is the API-based diff work of #472. Not planned today.
``unavailable``
    There is no target state to diff (a message, event, file or object sink).
    Not planned, and not expected to be.

The declaration is checked against the real code paths by
``tests/unit/test_plan_coverage.py``: it cannot say ``available`` for a destination
whose rows ``drt`` cannot read. ``scripts/check_drift.sh`` and that test fail when a
built-in destination has no entry. Third-party (plugin) destinations need no entry
and are not listed; whether one can be planned depends on what it implements.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

PlanStatus = Literal["available", "partial", "api-reads", "needs-api-diff", "unavailable"]

PLAN_STATUSES: tuple[PlanStatus, ...] = (
    "available",
    "partial",
    "api-reads",
    "needs-api-diff",
    "unavailable",
)


@dataclass(frozen=True)
class PlanCoverage:
    status: PlanStatus
    reason: str = ""  # required for everything except ``available``


_SQL_READ = PlanCoverage("available")
_EVENT = "Event/message sink: there is no stored target state to diff."
_OBJECT = "Writes whole files or objects; there are no keyed target rows to diff."
_API = "Records live behind an API that could be read back by key (API-based diff, #472)."
_PROFILE_EVENT_API = (
    "Events and user/people profiles are written through an API that drt cannot read back "
    "by key, so there is no plan."
)

PLAN_COVERAGE: dict[str, PlanCoverage] = {
    "postgres": PlanCoverage(
        "available", "Managed-table CREATE/ALTER statements are previewed without execution."
    ),
    "mysql": PlanCoverage(
        "available", "Managed-table CREATE/ALTER statements are previewed without execution."
    ),
    "snowflake": _SQL_READ,
    "databricks": _SQL_READ,
    "sqlserver": PlanCoverage(
        "partial",
        "Append-only insert and merge can be planned; managed-table CREATE/ALTER statements "
        "are previewed without execution. Truncate replace, plain-table swap, and runtime mirror "
        "are supported, but mirror is not a target-read planning capability and swap staging is "
        "not represented by target read-back. Merge diffs use exact-match-only "
        "key comparisons for string keys; SQL Server collation-equivalent keys are not "
        "identified in the dry-run diff.",
    ),
    "duckdb": PlanCoverage(
        "partial",
        "Read-only keyed target rows make plans available for DuckDB's supported "
        "destination modes (`insert` and `merge`) and sync modes (`full`, "
        "`incremental`, `upsert`, `replace`, and destination-strategy `mirror`); managed "
        "CREATE/ALTER DDL is previewed "
        "without execution. Replace previews show the full rebuild's physical delete set; "
        "a plan without destination.upsert_key is unavailable rather than guessed.",
    ),
    "clickhouse": PlanCoverage(
        "available",
        "Managed-table CREATE/ALTER statements are previewed for append/upsert-family syncs; "
        "ClickHouse supports on_schema_change: fail, ignore, and append_new_columns; managed "
        "mirror and replace configurations are rejected. Keyed dry-run reads are not supported; "
        "the diff falls back to a full-table scan.",
    ),
    "bigquery": PlanCoverage(
        "partial",
        "Destination `destination.mode: merge` (upsert) can be planned through one read-only, "
        "parameterized keyed target query containing at most 1,000 distinct source keys and "
        "10,000 total key parameters. Larger key sets are unavailable before a target query "
        "is issued. `sync.mode: mirror` and `replace` remain unavailable. NULL keys, duplicate "
        "source upsert-key tuples, duplicate target keys, non-default STRING key collations, "
        "unknown collation metadata, and key types that do not compare exactly fail closed. "
        "The read uses a fixed `maximum_bytes_billed` limit of 1 GiB (1,073,741,824 bytes); "
        "a BigQuery rejection for exceeding it is unavailable with that limit named. These "
        "preview reads are query jobs and can incur BigQuery bytes-scanned charges; fake-client "
        "tests only, not verified against live BigQuery.",
    ),
    "redshift": PlanCoverage(
        "unavailable",
        "Redshift append INSERT is write-only in ADR 0029 PR slice 2; plans and dry-run "
        "read-back remain refused because the destination has no target-read capability.",
    ),
    "airtable": PlanCoverage("needs-api-diff", _API),
    "elasticsearch": PlanCoverage("needs-api-diff", _API),
    "google_sheets": PlanCoverage("needs-api-diff", _API),
    "hubspot": PlanCoverage(
        "api-reads",
        "Opt in with `plan.api_reads` in the sync: the plan reads the rows it would write "
        "through HubSpot's batch read (100 per call, within a call budget). Create/update "
        "only (no mirror/replace), `write_policy: fill_empty` not yet, and an update can be "
        "a formatting difference. Not exposed through MCP.",
    ),
    "intercom": PlanCoverage("needs-api-diff", _API),
    "jira": PlanCoverage("needs-api-diff", _API),
    "linear": PlanCoverage("needs-api-diff", _API),
    "notion": PlanCoverage("needs-api-diff", _API),
    "pipedrive": PlanCoverage("needs-api-diff", _API),
    "salesforce_bulk": PlanCoverage("needs-api-diff", _API),
    "zendesk": PlanCoverage("needs-api-diff", _API),
    "amplitude": PlanCoverage("unavailable", _PROFILE_EVENT_API),
    "mixpanel": PlanCoverage("unavailable", _PROFILE_EVENT_API),
    "klaviyo": PlanCoverage("unavailable", _PROFILE_EVENT_API),
    "meta_conversions": PlanCoverage("unavailable", _EVENT),
    "google_ads": PlanCoverage("unavailable", "Conversion upload: " + _EVENT),
    "discord": PlanCoverage("unavailable", _EVENT),
    "slack": PlanCoverage("unavailable", _EVENT),
    "teams": PlanCoverage("unavailable", _EVENT),
    "email_smtp": PlanCoverage("unavailable", _EVENT),
    "sendgrid": PlanCoverage("unavailable", _EVENT),
    "twilio": PlanCoverage("unavailable", _EVENT),
    "sqs": PlanCoverage("unavailable", "Queue: " + _EVENT),
    "kafka": PlanCoverage("unavailable", "Topic: " + _EVENT),
    "github_actions": PlanCoverage("unavailable", "Triggers a workflow run; " + _EVENT),
    "rest_api": PlanCoverage(
        "unavailable", "Generic HTTP endpoint: drt has no read-back contract for it."
    ),
    "staged_upload": PlanCoverage("unavailable", "Staged file upload: " + _OBJECT),
    "s3": PlanCoverage("unavailable", _OBJECT),
    "gcs": PlanCoverage("unavailable", _OBJECT),
    "azure_blob": PlanCoverage("unavailable", _OBJECT),
    "parquet": PlanCoverage("unavailable", _OBJECT),
    "file": PlanCoverage("unavailable", _OBJECT),
}


def plan_coverage(destination_type: str) -> PlanCoverage | None:
    """The declared coverage of a built-in destination type, or ``None`` (undeclared).

    ``None`` does not mean "cannot be planned": the planner decides from the
    destination itself. It only means the matrix says nothing about this type.
    """
    return PLAN_COVERAGE.get(destination_type)
