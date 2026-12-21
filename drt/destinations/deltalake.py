"""Delta Lake destination seam; the writer lands in ADR 0031 PR 2."""

from __future__ import annotations

from typing import Any

from drt.config.models import DeltaLakeDestinationConfig, DestinationConfig, SyncOptions
from drt.destinations._lakehouse import require_pyarrow
from drt.destinations.base import SyncResult


def require_deltalake() -> Any:
    """Import delta-rs lazily with the standard connector install hint."""
    try:
        import deltalake
    except ImportError as exc:
        raise ImportError(
            "Delta Lake destination requires: pip install drt-core[deltalake]"
        ) from exc
    return deltalake


class DeltaLakeDestination:
    """Fail-closed placeholder for the future Delta Lake writer."""

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, DeltaLakeDestinationConfig)
        del records, sync_options
        raise NotImplementedError(
            "Delta Lake destination writer not implemented yet; no table was touched."
        )


__all__ = ["DeltaLakeDestination", "require_deltalake", "require_pyarrow"]
