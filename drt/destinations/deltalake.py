"""Delta Lake destination writer (ADR 0031)."""

from __future__ import annotations

import uuid
from dataclasses import replace
from typing import Any

from drt.config.destinations_lakehouse import delta_location_label
from drt.config.models import DeltaLakeDestinationConfig, DestinationConfig, SyncOptions
from drt.destinations._lakehouse import (
    LakehouseBatchMetadata,
    build_batch_metadata,
    records_to_arrow_table,
    resolve_write_options,
)
from drt.destinations.base import SyncResult
from drt.destinations.retry import DeliveryUnknownError

_MARKER_HISTORY_LIMIT = 10_000


def require_deltalake() -> Any:
    """Import delta-rs lazily with the standard connector install hint."""
    try:
        import deltalake
    except ImportError as exc:
        raise ImportError(
            "Delta Lake destination requires: pip install drt-core[deltalake]"
        ) from exc
    return deltalake


def _quote_merge_identifier(column: str) -> str:
    """Quote a Delta merge identifier using delta-rs SQL syntax."""
    return f"`{column.replace('`', '``')}`"


class DeltaLakeDestination:
    """Write batches to an existing Delta table with commit-aware semantics.

    Delta-rs commits are deliberately made once.  If the call raises, the
    table is reloaded and the application marker is inspected.  A matching
    marker proves that the commit happened; anything else is delivery
    unknown and is surfaced to the operator instead of being replayed.
    """

    def _load_table(self, config: DeltaLakeDestinationConfig) -> Any:
        deltalake = require_deltalake()
        storage_options = resolve_write_options(config.storage_options) or None
        try:
            return deltalake.DeltaTable(
                config.location,
                storage_options=storage_options,
            )
        except Exception as exc:
            if type(exc).__name__ == "TableNotFoundError":
                raise ValueError(
                    "Delta Lake destination requires an existing table; managed "
                    "tables are not supported."
                ) from None
            raise RuntimeError("Delta Lake table could not be opened.") from None

    @staticmethod
    def _destination_name(config: DeltaLakeDestinationConfig) -> str:
        return config.table or delta_location_label(config.location)

    def _metadata(
        self,
        table: Any,
        records: list[dict[str, Any]],
        config: DeltaLakeDestinationConfig,
        sync_options: SyncOptions,
    ) -> LakehouseBatchMetadata:
        sync_name = getattr(sync_options, "_sync_name", None) or "unnamed"
        destination = self._destination_name(config)
        marker = uuid.uuid4().hex
        query_tags = getattr(sync_options, "_query_tags", None) or {}
        run_id = query_tags.get("run_id") or marker
        metadata = build_batch_metadata(
            project="default",
            sync_name=sync_name,
            destination=destination,
            run_id=run_id,
            batch_number=1,
            records=records,
        )
        # This marker is deliberately commit metadata, not a Delta application
        # transaction.  A fresh load must always reach the writer; the marker
        # is consulted only after that writer raises.
        return replace(
            metadata,
            app_id=f"drt/delta/{marker}",
            version=1,
            batch_number=1,
        )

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
                        "Delta Lake merge source contains duplicate upsert keys; "
                        "source keys must be unique within a batch."
                    )
                seen.add(key)
            except TypeError as exc:
                raise TypeError(
                    f"Delta Lake merge key in source row {index} is not a scalar/hashable value."
                ) from exc

    @staticmethod
    def _aligned_table(
        source: Any,
        target: Any,
        schema_mode: str,
        *,
        preserve_source_columns: bool = False,
    ) -> tuple[Any, bool]:
        """Validate types and align columns without reading target data files."""
        pa = require_pyarrow()
        target_schema = target.schema().to_arrow()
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
        ordered_names = (
            list(source.column_names)
            if preserve_source_columns
            else [field.name for field in target_schema] + new_columns
        )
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
            elif not preserve_source_columns:
                arrays[name] = pa.nulls(len(source), type=target_fields[name].type)
        return pa.table(arrays), bool(new_columns)

    @staticmethod
    def _commit_properties(metadata: LakehouseBatchMetadata) -> Any:
        deltalake = require_deltalake()
        return deltalake.CommitProperties(
            custom_metadata=metadata.commit_properties,
            # Delta-rs commit retries are disabled so this call never hides an
            # ambiguous state. The unique marker is custom metadata rather
            # than an app transaction, which avoids unbounded txn-id growth.
            max_commit_retries=0,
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
        *,
        merge_schema: bool,
    ) -> None:
        update_columns = [column for column in source.column_names if column not in key_columns]
        insert_updates = {
            _quote_merge_identifier(column): f"source.{_quote_merge_identifier(column)}"
            for column in source.column_names
        }
        predicate = " AND ".join(
            f'target."{column.replace(chr(34), chr(34) * 2)}" = '
            f'source."{column.replace(chr(34), chr(34) * 2)}"'
            for column in key_columns
        )
        merger = table.merge(
            source,
            predicate,
            source_alias="source",
            target_alias="target",
            merge_schema=merge_schema,
            commit_properties=self._commit_properties(metadata),
        )
        if update_columns:
            merger = merger.when_matched_update(
                updates={
                    _quote_merge_identifier(column): f"source.{_quote_merge_identifier(column)}"
                    for column in update_columns
                }
            )
        merger.when_not_matched_insert(updates=insert_updates).execute()

    @staticmethod
    def _marker_committed(
        config: DeltaLakeDestinationConfig, metadata: LakehouseBatchMetadata
    ) -> bool:
        deltalake = require_deltalake()
        fresh = deltalake.DeltaTable(
            config.location,
            storage_options=resolve_write_options(config.storage_options) or None,
        )
        return any(
            entry.get("drt.app_id") == metadata.app_id
            and entry.get("drt.run_id") == metadata.run_id
            and entry.get("drt.content_hash") == metadata.content_hash
            for entry in fresh.history(limit=_MARKER_HISTORY_LIMIT)
        )

    @staticmethod
    def _is_definite_precommit_failure(exc: Exception) -> bool:
        return type(exc).__name__ in {
            "CommitFailedError",
            "SchemaMismatchError",
            "TableNotFoundError",
            # delta-rs uses Python ValueError/TypeError for some write-time
            # schema and validation checks that happen before commit.
            "TypeError",
            "ValueError",
        }

    @staticmethod
    def _ordinary_failure(exc: Exception) -> Exception:
        kind = type(exc).__name__
        if kind == "CommitFailedError":
            return RuntimeError("Delta Lake commit conflict occurred before commit.")
        if kind == "SchemaMismatchError":
            return ValueError("Delta Lake schema validation failed before commit.")
        if kind == "TableNotFoundError":
            return ValueError("Delta Lake table was not found before commit.")
        if kind in {"TypeError", "ValueError"}:
            return type(exc)("Delta Lake validation failed before commit.")
        raise AssertionError(f"unexpected pre-commit failure classification: {kind}")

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
                self._commit_merge(
                    table,
                    source,
                    metadata,
                    config.upsert_key,
                    merge_schema=config.schema_mode == "merge" and new_columns,
                )
        except Exception as exc:
            if self._is_definite_precommit_failure(exc):
                raise self._ordinary_failure(exc) from None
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
                # delta-rs text can carry resolved storage options, so only the
                # exception type leaves this function.
                cause=RuntimeError(type(exc).__name__),
                attempt=1,
            ) from None

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        assert isinstance(config, DeltaLakeDestinationConfig)
        if not records:
            return SyncResult()

        # Arrow would write an empty record as an all-null row, or as nothing,
        # and count it as delivered.
        empty = [index for index, record in enumerate(records) if not record]
        if empty:
            raise ValueError(f"records at index {empty} have no fields at all -- nothing to write")

        source = records_to_arrow_table(records)
        if config.mode == "merge":
            assert config.upsert_key is not None
            column_sets = {frozenset(record) for record in records}
            if len(column_sets) != 1:
                raise ValueError(
                    "Delta Lake merge batches must use the same source columns "
                    "in every row; heterogeneous rows are not supported."
                )
            self._validate_keys(records, config.upsert_key)
        table = self._load_table(config)
        source, new_columns = self._aligned_table(
            source,
            table,
            config.schema_mode,
            preserve_source_columns=config.mode == "merge",
        )
        metadata = self._metadata(table, records, config, sync_options)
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
