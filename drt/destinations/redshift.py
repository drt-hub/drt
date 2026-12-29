"""Redshift destination foundation for ADR 0029 PR slice 1.

This slice only establishes configuration and driver wiring. It deliberately
does not write to Redshift: ``load`` fails before calling ``_connect``. The
parameter construction in ``_connect`` is kept here so the optional driver can
be tested with a local double and the later write slice has one connection
boundary to extend.
"""

from __future__ import annotations

from typing import Any

from drt.config.credentials import resolve_env
from drt.config.models import DestinationConfig, RedshiftDestinationConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.destinations.sql_utils import redshift_quote_ident, redshift_quote_ident_part

# Short implementation-local names make SQL builders in later slices read
# naturally while keeping the helpers importable for unit tests.
_quote_ident = redshift_quote_ident_part
_quote_qualified_ident = redshift_quote_ident


class RedshiftDestination:
    """Redshift destination, intentionally fail-closed until PR slice 2."""

    writes_enabled = False

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Refuse all writes before resolving credentials or opening a socket."""
        assert isinstance(config, RedshiftDestinationConfig)
        raise RuntimeError(
            "Redshift destination writes are not implemented yet (ADR 0029 PR slice 1); "
            "no connection was opened."
        )

    def _connect(self, config: RedshiftDestinationConfig) -> Any:
        """Create a driver connection, importing the optional driver lazily."""
        try:
            import redshift_connector
        except ImportError as exc:
            raise ImportError(
                "Redshift destination support requires: pip install 'drt-core[redshift]'"
            ) from exc

        connect_kwargs: dict[str, Any] = {
            "host": config.host,
            "port": config.port,
            "database": config.database,
            "user": config.user,
            "ssl": config.ssl,
            "sslmode": config.sslmode,
        }
        if config.auth == "password":
            connect_kwargs["password"] = resolve_env(None, config.password_env)
        else:
            connect_kwargs.update(
                {
                    "iam": True,
                    "region": config.region,
                    "db_user": config.user,
                }
            )
            if config.cluster_identifier:
                connect_kwargs["cluster_identifier"] = config.cluster_identifier
            else:
                connect_kwargs.update(
                    {
                        "is_serverless": True,
                        "serverless_work_group": config.workgroup_name,
                    }
                )
        return redshift_connector.connect(**connect_kwargs)


__all__ = [
    "RedshiftDestination",
    "redshift_quote_ident",
    "redshift_quote_ident_part",
]
