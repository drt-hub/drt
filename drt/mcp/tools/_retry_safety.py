"""Small, presentation-only helpers for retry-safety MCP responses."""

from __future__ import annotations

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


def safe_record(value: Any) -> Any:
    """Project a record without exposing any of its string values."""
    if isinstance(value, str):
        return _VALUE_PLACEHOLDER
    if isinstance(value, dict):
        return {str(key): safe_record(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [safe_record(item) for item in value]
    return value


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
