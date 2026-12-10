"""Small, presentation-only helpers for retry-safety MCP responses."""

from __future__ import annotations

import re
from typing import Any, cast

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
    if isinstance(value, (list, tuple)):
        return [safe_record(item) for item in value]
    return value


_RUNTIME_FIELDS = frozenset({"detail", "message", "record_preview", "traceback"})
_RUNTIME_RECORD_FIELDS = frozenset({"preview", "record", "records"})
_RUNTIME_ERROR_FIELDS = frozenset({"errors"})


def safe_mcp_output(value: Any) -> Any:
    """Remove free-text runtime fields without rewriting ordinary strings.

    This is intentionally a narrow projection for callers handling an
    untrusted runtime payload. It is not a blanket string sanitizer: names,
    descriptions, models, paths, schema text, and config-authored validation
    messages must remain readable to MCP clients. ``error`` is likewise left
    alone because several tools use it for authored validation diagnostics;
    tool-specific exception paths use :func:`error_summary` instead.
    """
    if isinstance(value, dict):
        result: dict[Any, Any] = {}
        for key, item in value.items():
            field = str(key).casefold()
            if field in _RUNTIME_FIELDS:
                continue
            if field in _RUNTIME_RECORD_FIELDS:
                result[key] = safe_record(item)
                continue
            if field in _RUNTIME_ERROR_FIELDS and _contains_text(item):
                continue
            if field == "error" and isinstance(item, str):
                # Validation errors authored by drt remain readable; only
                # credential-like substrings are removed here. Exception
                # paths in the tools themselves use ``error_summary`` and do
                # not pass their exception text to this projection.
                result[key] = safe_error_text(item)
                continue
            result[key] = safe_mcp_output(item)
        return result
    if isinstance(value, list):
        return [safe_mcp_output(item) for item in value]
    if isinstance(value, tuple):
        return [safe_mcp_output(item) for item in value]
    return value


def _contains_text(value: Any) -> bool:
    """Whether a runtime field contains text at any nesting level."""
    if isinstance(value, str):
        return True
    if isinstance(value, dict):
        return any(_contains_text(item) for item in value.values())
    if isinstance(value, (list, tuple)):
        return any(_contains_text(item) for item in value)
    return False


def safe_history_entry(entry: Any) -> dict[str, Any]:
    """Project history to MCP-safe fields and stable error counts.

    History persists connector/record exception text for local operator use.
    That text is not part of the MCP contract, even when it is already stored
    on a typed ``HistoryEntry``.
    """
    raw = dict(entry.to_json_dict())
    errors = raw.pop("errors", [])
    data = cast(dict[str, Any], safe_mcp_output(raw))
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
