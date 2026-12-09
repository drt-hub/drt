"""Small, presentation-only helpers for retry-safety MCP responses."""

from __future__ import annotations

from typing import Any

from drt.state.dlq import is_delivery_unknown_message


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
