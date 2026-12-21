"""Iceberg destination seam; the writer lands in ADR 0031 PR 3."""

from __future__ import annotations

from typing import Any

from drt.config.models import DestinationConfig, IcebergDestinationConfig, SyncOptions
from drt.destinations._lakehouse import require_pyarrow
from drt.destinations.base import SyncResult


def require_pyiceberg() -> Any:
    """Import PyIceberg lazily with the standard connector install hint."""
    try:
        import pyiceberg
    except ImportError as exc:
        raise ImportError("Iceberg destination requires: pip install drt-core[iceberg]") from exc
    return pyiceberg


class IcebergDestination:
    """Fail-closed placeholder for the future Iceberg writer."""

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, IcebergDestinationConfig)
        del records, sync_options
        raise NotImplementedError(
            "Iceberg destination writer not implemented yet; no table was touched."
        )


__all__ = ["IcebergDestination", "require_pyiceberg", "require_pyarrow"]
