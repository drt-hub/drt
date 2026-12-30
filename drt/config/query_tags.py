"""Query tagging — cost-attribution payload shared by every connector (#768).

Every extract and destination-side query drt issues arrives at the warehouse
anonymously today: no BigQuery job label, no Snowflake ``QUERY_TAG``, no
Databricks session tag, not even a SQL comment. Warehouse admins can't answer
"what does reverse ETL cost us" without falling back to account-level spend
(see the #710/#738 smoke-account digest). This module builds one tag payload
— ``app`` / ``sync`` / ``run_id`` plus the project's ``query_tagging.extra``
— that every connector renders in whatever shape its warehouse understands:
a leading SQL comment (universal fallback, every dialect), a BigQuery job
label dict, a Snowflake session parameter, a Databricks ``query_tags`` kwarg.

Lives in ``drt/config/`` rather than ``drt/engine/`` so both directions can
import it without a cycle: ``engine/sync.py`` builds the payload, and the
BigQuery/Snowflake/Databricks *sources* (one layer below the engine) render
it into their native tagging call — a source importing from the engine
would run backwards against ``Config → Source → Engine → Destination``.

Pure, no I/O — safe to call from ``engine/sync.py``'s Rust-boundary.
"""

from __future__ import annotations

import os
import re
import uuid
from urllib.parse import parse_qs, urlparse

_COMMENT_UNSAFE = re.compile(r"\*/|/\*|;|[\r\n]")
_NATIVE_CONTROL_UNSAFE = re.compile(r"[\x00-\x1f\x7f]")


def new_run_id() -> str:
    """A short identifier for one sync's single execution.

    Not the engine-wide ``run_id`` / ``sync_run_id`` concept #762 shipped
    (``drt._identifiers.new_run_id``) — kept separate on purpose rather than
    reconciled, even though both are now generated once per ``run_sync()``
    call. That first-class id is a full UUID4 string, unconstrained; this one
    feeds SQL comments and BigQuery job labels, which carry hard length/charset
    budgets this format was chosen to fit without truncation math. Scoped
    narrowly to "distinguish this query from the last one this sync ran",
    which is all cost attribution needs. Lowercase hex only, so it never
    needs the BigQuery label normalization below.
    """
    return uuid.uuid4().hex[:12]


def build_query_tags(sync_name: str, run_id: str, extra: dict[str, str]) -> dict[str, str]:
    """The canonical, unnormalized tag payload for one sync run.

    ``extra`` is merged last so a project's own keys can override drt's
    defaults (e.g. supplying a custom ``app``) — same override direction as
    every other ``extra``-shaped config in this codebase.
    """
    return {"app": "drt", "sync": sync_name, "run_id": run_id, **extra}


def _comment_safe(text: str) -> str:
    """Remove comment delimiters, ``;`` and newlines until none are left.

    One pass is not enough: removing ``;`` from ``*;/`` creates a new ``*/``.
    ``/*`` goes too, because PostgreSQL and SQL Server nest block comments.
    """
    while (cleaned := _COMMENT_UNSAFE.sub("", text)) != text:
        text = cleaned
    return text


def render_comment_header(tags: dict[str, str]) -> str:
    """``/* drt sync=... run_id=... key=val ... */`` — universal SQL fallback.

    Every dialect drt speaks (including the in-memory DuckDB the lakehouse
    sources register against) accepts a leading block comment ahead of a
    statement, so this needs no per-connector support to be useful.

    The rendered keys and values are cleaned together, so nothing can close the
    comment early. They come from project config (sync names,
    ``query_tagging.extra``) rather than request-time user input, so this is
    corruption-proofing, not an injection defense against an adversarial value.
    """
    parts = _comment_safe(" ".join(f"{k}={v}" for k, v in tags.items()))
    return f"/* drt {parts} */"


def normalize_bigquery_label(value: str, *, max_len: int = 63) -> str:
    """BigQuery job/table label constraint: lowercase ``[a-z0-9_-]``, <=63 chars.

    Everything outside that set collapses to ``-`` rather than being dropped,
    so ``"Users -> HubSpot"`` stays recognizable as ``users---hubspot``
    instead of losing word boundaries.
    """
    normalized = re.sub(r"[^a-z0-9_-]", "-", value.lower())
    return normalized[:max_len]


def _bounded_native_tag(tags: dict[str, str], max_bytes: int) -> str:
    """Render a safe, bounded value for a driver's native tag field."""
    text = _comment_safe(" ".join(f"{key}={value}" for key, value in tags.items()))
    text = _NATIVE_CONTROL_UNSAFE.sub("", text)
    rendered = f"drt {text}"
    return rendered.encode("utf-8")[:max_bytes].decode("utf-8", errors="ignore")


def render_postgres_application_name(tags: dict[str, str]) -> str:
    """Render PostgreSQL's bounded ``application_name`` startup parameter."""
    return _bounded_native_tag(tags, 63)


def postgres_application_name_is_available(connection_string: str | None) -> bool:
    """Return whether drt may supply PostgreSQL's native application name.

    libpq gives an explicit DSN value and ``PGAPPNAME`` precedence over a
    keyword passed to ``psycopg2.connect``.  If the DSN cannot be inspected,
    preserve the user's connection unchanged rather than risk overwriting it.
    """
    if "PGAPPNAME" in os.environ:
        return False
    if not connection_string:
        return True
    try:
        from psycopg2.extensions import parse_dsn

        return "application_name" not in parse_dsn(connection_string)
    except Exception:  # noqa: BLE001 — preserving an opaque user DSN is safest
        return False


def render_mysql_program_name(tags: dict[str, str]) -> str:
    """Render PyMySQL's bounded ``program_name`` connection attribute."""
    return _bounded_native_tag(tags, 255)


def mysql_program_name_from_connection_string(connection_string: str) -> str | None:
    """Return a user-supplied MySQL URL ``program_name``, if present."""
    values = parse_qs(urlparse(connection_string).query, keep_blank_values=True).get("program_name")
    return values[-1] if values else None


def render_clickhouse_log_comment(tags: dict[str, str]) -> str:
    """Render ClickHouse's bounded ``log_comment`` query setting."""
    return _bounded_native_tag(tags, 256)
