"""Small, presentation-only helpers for retry-safety MCP responses."""

from __future__ import annotations

from typing import Any


def is_delivery_unknown(message: str) -> bool:
    """Recognize the stable delivery-unknown wording in row/DLQ messages."""
    normalized = message.casefold()
    return (
        "delivery is unknown" in normalized
        or "delivery-unknown" in normalized
        or "delivery unknown" in normalized
    )


def row_error_to_dict(error: Any) -> dict[str, Any]:
    """Expose row-error diagnostics without returning the potentially sensitive row preview."""
    message = str(error.error_message)
    return {
        "batch_index": error.batch_index,
        "http_status": error.http_status,
        "error_message": message,
        "timestamp": error.timestamp,
        "delivery_unknown": is_delivery_unknown(message),
    }
