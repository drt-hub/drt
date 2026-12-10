"""Small, presentation-only helpers for retry-safety MCP responses."""

from __future__ import annotations

import re
from typing import Any

from drt.state.dlq import is_delivery_unknown_message

_ERROR_CATEGORIES = {
    "auth": frozenset(
        {
            "autherror",
            "authenticationerror",
            "credentialerror",
            "forbidden",
            "invalidcredentials",
            "permissionerror",
            "unauthorized",
        }
    ),
    "rate_limit": frozenset({"ratelimit", "ratelimiterror", "toomanyrequests"}),
    "network": frozenset(
        {
            "connectionerror",
            "connecterror",
            "connecttimeout",
            "networkerror",
            "readtimeout",
            "requesterror",
            "timeouterror",
            "transporterror",
        }
    ),
    "validation": frozenset(
        {"configerror", "configurationerror", "typeerror", "validationerror", "valueerror"}
    ),
}
_SENSITIVE_TEXT = re.compile(
    r"(?i)(?:\b(?:sk_live|ghp_|xox[baprs]-|akia)[a-z0-9_-]+\b|"
    r"\b(?:[a-z0-9]+_)+(?:secret|token|key)[a-z0-9_-]*\b|"
    r"\b(?:secret|token|password|passwd|api[_-]?key)\s*[=:]\s*\S+)"
)
_VALUE_PLACEHOLDER = "value omitted"


def exception_category(error: BaseException | str | None) -> str:
    """Map an error to a fixed, content-free category.

    String errors are deliberately always ``unknown``: persisted/CLI error text
    is not a trustworthy type signal and must never be reflected by MCP.
    """
    if not isinstance(error, BaseException):
        return "unknown"
    for error_type in type(error).__mro__:
        name = error_type.__name__.lower()
        for category, names in _ERROR_CATEGORIES.items():
            if name in names:
                return category
    return "unknown"


def error_summary(error: BaseException | str | None, count: int = 1) -> dict[str, Any]:
    """Return only a stable category and count; never return error text."""
    category = exception_category(error)
    return {
        "error_category": category,
        "error_count": count,
        "error_categories": {category: count},
    }


def safe_error_text(error: BaseException | str | None, *, limit: int | None = 500) -> str:
    """Keep stable authored diagnostics while removing credential-like text."""
    text = str(error) if error is not None else ""
    text = _SENSITIVE_TEXT.sub("credential omitted", text)
    return text if limit is None else text[:limit]


def safe_record(value: Any) -> Any:
    """Project a record without exposing any of its string values."""
    if isinstance(value, str):
        return _VALUE_PLACEHOLDER
    if isinstance(value, dict):
        return {str(key): safe_record(item) for key, item in value.items()}
    if isinstance(value, list):
        return [safe_record(item) for item in value]
    return value


_SAFE_STATUS_VALUES = frozenset(
    {
        "auth",
        "available",
        "created",
        "delivery_unknown",
        "deleted",
        "dry_run",
        "env",
        "error",
        "failed",
        "incremental",
        "invalid",
        "mirror",
        "network",
        "no_syncs",
        "no_tests",
        "not set",
        "passed",
        "partial",
        "pending",
        "project",
        "rate_limit",
        "replace",
        "row_error",
        "runtime",
        "set",
        "skipped",
        "success",
        "unchanged",
        "unknown",
        "unparseable",
        "unavailable",
        "updated",
        "validation",
        "warn",
        "warning",
    }
)


def safe_mcp_output(value: Any) -> Any:
    """Apply the shared MCP output boundary to every tool response.

    The boundary is deliberately based on value shape rather than field names:
    only primitive numbers, booleans, nulls, and a fixed set of status/category
    words can leave it unchanged. Every other string is replaced, including
    strings nested in records and lists.
    """
    if isinstance(value, str):
        return value if value in _SAFE_STATUS_VALUES else _VALUE_PLACEHOLDER
    if isinstance(value, dict):
        return {key: safe_mcp_output(item) for key, item in value.items()}
    if isinstance(value, list):
        return [safe_mcp_output(item) for item in value]
    if isinstance(value, tuple):
        return [safe_mcp_output(item) for item in value]
    if value is None or isinstance(value, (bool, int)):
        return value
    return _VALUE_PLACEHOLDER


def safe_history_entry(entry: Any) -> dict[str, Any]:
    """Project history to MCP-safe fields and stable error counts.

    History persists connector/record exception text for local operator use.
    That text is not part of the MCP contract, even when it is already stored
    on a typed ``HistoryEntry``.
    """
    data = dict(entry.to_json_dict())
    errors = data.pop("errors", [])
    data.update(error_summary(None, len(errors)))
    return data


def safe_dead_letter(entry: Any) -> dict[str, Any]:
    """Expose DLQ metadata without records or destination error text."""
    return {
        "record": safe_record(entry.record),
        "http_status": entry.http_status,
        "timestamp": entry.timestamp,
        "attempts": entry.attempts,
        "sync_run_id": entry.sync_run_id,
        "category": "delivery_unknown" if is_delivery_unknown(entry.error_message) else "row_error",
    }


def is_delivery_unknown(message: str) -> bool:
    """Recognize the stable delivery-unknown wording in row/DLQ messages."""
    return is_delivery_unknown_message(message)


def row_error_category(error: Any) -> str:
    """Return the only row-error classification exposed through MCP."""
    return "delivery_unknown" if is_delivery_unknown(str(error.error_message)) else "row_error"


def row_error_to_dict(error: Any) -> dict[str, Any]:
    """Expose metadata and a stable category, never row/error text or previews."""
    category = row_error_category(error)
    return {
        "batch_index": error.batch_index,
        "http_status": error.http_status,
        "timestamp": error.timestamp,
        "category": category,
        "delivery_unknown": category == "delivery_unknown",
    }
