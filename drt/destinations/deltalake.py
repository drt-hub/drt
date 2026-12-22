"""Delta Lake destination writer (ADR 0031)."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from drt.config.credentials import resolve_env_dict
from drt.config.models import DeltaLakeDestinationConfig, DestinationConfig, SyncOptions
from drt.destinations._lakehouse import (
    LakehouseBatchMetadata,
    build_batch_metadata,
    records_to_arrow_table,
)
from drt.destinations.base import SyncResult
from drt.destinations.retry import DeliveryUnknownError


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
    """Write batches to an existing Delta table with commit-aware semantics.

    Delta-rs commits are deliberately made once.  If the call raises, the
    table is reloaded and the application marker is inspected.  A matching
    marker proves that the commit happened; anything else is delivery
    unknown and is surfaced to the operator instead of being replayed.
    """

    def _load_table(self, config: DeltaLakeDestinationConfig) -> Any:
        deltalake = require_deltalake()
        storage_options = resolve_env_dict(config.storage_options) or None
        try:
            return deltalake.DeltaTable(
                config.location,
                storage_options=storage_options,
            )
        except Exception as exc:
            if type(exc).__name__ == "TableNotFoundError":
                raise ValueError(
                    "Delta Lake destination requires an existing table at "
                    f"{config.location!r}; managed tables are not supported."
                ) from exc
            raise

    @staticmethod
    def _destination_name(config: DeltaLakeDestinationConfig) -> str:
        return config.table or config.location

    def _metadata(
        self,
        table: Any,
        records: list[dict[str, Any]],
        config: DeltaLakeDestinationConfig,
        sync_options: SyncOptions,
    ) -> LakehouseBatchMetadata:
        sync_name = getattr(sync_options, "_sync_name", None) or "unnamed"
        destination = self._destination_name(config)
        app_id = f"drt/default/{sync_name}/{destination}"
        current_version = table.transaction_version(app_id)

        # The content hash is independent of the logical version.  A repeated
        # call for the same engine-assigned logical batch can reuse its marker;
        # otherwise allocate a fresh version so an intentional later append of
        # identical rows is not mistaken for a retry of an earlier batch.
        probe = build_batch_metadata(
            project="default",
            sync_name=sync_name,
            destination=destination,
            run_id=None,
            batch_number=1,
            records=records,
        )
        requested_version = getattr(sync_options, "_lakehouse_batch_number", None)
        if requested_version is not None:
            for entry in table.history():
                if (
                    entry.get("drt.app_id") == app_id
                    and str(entry.get("drt.batch_version")) == str(requested_version)
                    and entry.get("drt.content_hash") == probe.content_hash
                ):
                    return replace(
                        probe,
                        app_id=app_id,
                        version=requested_version,
                        batch_number=requested_version,
                    )
        version = max(
            requested_version or 1,
            1 if current_version is None else current_version + 1,
        )
        return replace(probe, app_id=app_id, version=version, batch_number=version)

    @staticmethod
    def _validate_keys(records: list[dict[str, Any]], key_columns: list[str]) -> None:
        seen: set[tuple[Any, ...]] = set()
        for index, record in enumerate(records):
            values: list[Any] = []
            for column in key_columns:
                if column not in record or record[column] is None:
                    raise ValueError(
                        f"Delta Lake merge key column {column!r} is missing or NULL "
                        f"in source row {index}; keys must be present and non-null."
                    )
                values.append(record[column])
            try:
                key = tuple(values)
                if key in seen:
                    raise ValueError(
                        f"Delta Lake merge source contains duplicate upsert_key {key!r}; "
                        "source keys must be unique within a batch."
                    )
                seen.add(key)
            except TypeError as exc:
                raise TypeError(
                    f"Delta Lake merge key in source row {index} is not a scalar/hashable value."
                ) from exc

    @staticmethod
    def _aligned_table(source: Any, target: Any, schema_mode: str) -> tuple[Any, bool]:
        """Return source columns in target order, with explicit nulls for gaps."""
        pa = require_pyarrow()
        target_schema = target.to_pyarrow_table().schema
        target_fields = {field.name: field for field in target_schema}
        source_fields = {field.name: field for field in source.schema}
        new_columns = [name for name in source.column_names if name not in target_fields]
        if new_columns and schema_mode == "fail":
            raise ValueError(
                "Delta Lake schema mismatch: source has new column(s) "
                f"{', '.join(new_columns)}; set destination.schema_mode: merge to add "
                "nullable columns."
            )

        arrays: dict[str, Any] = {}
        ordered_names = [field.name for field in target_schema] + new_columns
        for name in ordered_names:
            if name in source_fields:
                source_field = source_fields[name]
                target_field = target_fields.get(name)
                if target_field is not None and not pa.types.is_null(source_field.type):
                    if source_field.type != target_field.type:
                        raise TypeError(
                            f"Delta Lake column {name!r} type mismatch: source is "
                            f"{source_field.type}, target is {target_field.type}; "
                            "implicit type changes are not supported."
                        )
                if target_field is not None and pa.types.is_null(source_field.type):
                    arrays[name] = pa.nulls(len(source), type=target_field.type)
                else:
                    arrays[name] = source[name]
            else:
                arrays[name] = pa.nulls(len(source), type=target_fields[name].type)
        return pa.table(arrays), bool(new_columns)

    @staticmethod
    def _commit_properties(metadata: LakehouseBatchMetadata) -> Any:
        deltalake = require_deltalake()
        return deltalake.CommitProperties(
            custom_metadata=metadata.commit_properties,
            # The marker makes an identical retry a no-op.  delta-rs commit
            # retries are disabled so this call never hides an ambiguous state.
            max_commit_retries=0,
            app_transactions=[
                deltalake.Transaction(metadata.app_id, metadata.version),
            ],
        )

    def _before_commit(self, table: Any, metadata: LakehouseBatchMetadata) -> None:
        """Test seam for forcing two real writers onto one table snapshot."""
        del table, metadata

    def _commit_insert(
        self, table: Any, source: Any, metadata: LakehouseBatchMetadata, *, new_columns: bool
    ) -> None:
        deltalake = require_deltalake()
        deltalake.write_deltalake(
            table,
            source,
            mode="append",
            schema_mode="merge" if new_columns else None,
            commit_properties=self._commit_properties(metadata),
        )

    def _commit_merge(
        self,
        table: Any,
        source: Any,
        metadata: LakehouseBatchMetadata,
        key_columns: list[str],
    ) -> None:
        predicate = " AND ".join(
            f'target."{column.replace(chr(34), chr(34) * 2)}" = '
            f'source."{column.replace(chr(34), chr(34) * 2)}"'
            for column in key_columns
        )
        (
            table.merge(
                source,
                predicate,
                source_alias="source",
                target_alias="target",
                merge_schema=True,
                commit_properties=self._commit_properties(metadata),
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )

    @staticmethod
    def _marker_committed(
        config: DeltaLakeDestinationConfig, metadata: LakehouseBatchMetadata
    ) -> bool:
        deltalake = require_deltalake()
        fresh = deltalake.DeltaTable(
            config.location,
            storage_options=resolve_env_dict(config.storage_options) or None,
        )
        if fresh.transaction_version(metadata.app_id) is None:
            return False
        return any(
            entry.get("drt.app_id") == metadata.app_id
            and str(entry.get("drt.batch_version")) == str(metadata.version)
            and entry.get("drt.content_hash") == metadata.content_hash
            for entry in fresh.history()
        )

    def _commit_once(
        self,
        table: Any,
        source: Any,
        metadata: LakehouseBatchMetadata,
        config: DeltaLakeDestinationConfig,
        *,
        new_columns: bool,
    ) -> None:
        self._before_commit(table, metadata)
        try:
            if config.mode == "insert":
                self._commit_insert(table, source, metadata, new_columns=new_columns)
            else:
                assert config.upsert_key is not None
                self._commit_merge(table, source, metadata, config.upsert_key)
        except Exception as exc:
            # A lost response can happen after the Delta log is committed. A
            # fresh marker read is the only condition under which success is
            # safe; otherwise never replay this batch automatically.
            try:
                committed = self._marker_committed(config, metadata)
            except Exception:
                committed = False
            if committed:
                return
            raise DeliveryUnknownError(
                "Delta Lake commit delivery is unknown: the commit may have "
                "succeeded, but its application marker was not observed. "
                "Inspect the table and replay explicitly if needed.",
                cause=exc,
                attempt=1,
            ) from exc

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, DeltaLakeDestinationConfig)
        if not records:
            return SyncResult()

        source = records_to_arrow_table(records)
        if config.mode == "merge":
            assert config.upsert_key is not None
            self._validate_keys(records, config.upsert_key)
        table = self._load_table(config)
        source, new_columns = self._aligned_table(source, table, config.schema_mode)
        metadata = self._metadata(table, records, config, sync_options)
        if self._marker_committed(config, metadata):
            return SyncResult(success=len(records))
        self._commit_once(
            table,
            source,
            metadata,
            config,
            new_columns=new_columns,
        )
        return SyncResult(success=len(records))


def require_pyarrow() -> Any:
    """Import PyArrow lazily through the shared helper."""
    from drt.destinations._lakehouse import require_pyarrow as _require_pyarrow

    return _require_pyarrow("deltalake")


__all__ = ["DeltaLakeDestination", "require_deltalake", "require_pyarrow"]
