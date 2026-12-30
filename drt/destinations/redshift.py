"""Redshift destination implementation for ADR 0029 PR slice 2.

Slice 2 supports append-only writes to an operator-created table. It uses the
Redshift-specific connector, quoted identifiers, multi-row parameterized INSERT
statements, explicit transactions, and no automatic replay after an ambiguous
commit. MERGE and all destructive/target-read capabilities remain out of scope.
"""

from __future__ import annotations

from typing import Any

from drt.config.credentials import resolve_env
from drt.config.models import RedshiftDestinationConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.destinations.retry import DeliveryUnknownError
from drt.destinations.sql_base import BaseSqlDestination
from drt.destinations.sql_utils import redshift_quote_ident, redshift_quote_ident_part

# Short implementation-local names make SQL builders in later slices read
# naturally while keeping the helpers importable for unit tests.
_quote_ident = redshift_quote_ident_part
_quote_qualified_ident = redshift_quote_ident


_MAX_PARAMETERS = 16_000
_MAX_STATEMENT_BYTES = 8 * 1024 * 1024


class RedshiftDestination(BaseSqlDestination):
    """Append records to an existing Redshift table.

    The class inherits the SQL destination lifecycle so empty batches, quoted
    record validation, and standard row-error accounting stay aligned with the
    PostgreSQL/MySQL implementations. Only the insert hook is implemented;
    configuration rejects every other Redshift destination mode in this slice.
    """

    writes_enabled = True
    PARAMETER_BUDGET = _MAX_PARAMETERS
    STATEMENT_SIZE_BUDGET = _MAX_STATEMENT_BYTES

    def load(
        self,
        records: list[dict[str, Any]],
        config: Any,
        sync_options: SyncOptions,
    ) -> SyncResult:
        """Refuse unsupported destination modes before opening Redshift."""
        assert isinstance(config, RedshiftDestinationConfig)
        if config.mode != "insert":
            raise ValueError(
                f"Redshift destination.mode: only 'insert' is supported; got {config.mode!r}."
            )
        if sync_options.mode not in {"full", "incremental"}:
            raise ValueError(
                "Redshift appends rows: only sync.mode full or incremental is supported; "
                f"got {sync_options.mode!r}."
            )
        return super().load(records, config, sync_options)

    def _dialect_connect(self, config: Any, query_tags: dict[str, str] | None = None) -> Any:
        del query_tags
        assert isinstance(config, RedshiftDestinationConfig)
        return self._connect(config)

    def _qualify_ident(self, name: str) -> str:
        return _quote_qualified_ident(name)

    def _table_ident(self, config: RedshiftDestinationConfig) -> str:
        table = config.table
        return _quote_qualified_ident(table if "." in table else f"{config.schema_}.{table}")

    @classmethod
    def _build_insert_sql(cls, table: str, columns: list[str], row_count: int = 1) -> str:
        """Build a quoted, parameter-only multi-row INSERT statement."""
        if not columns:
            raise ValueError("Redshift cannot insert a record with no columns.")
        if row_count <= 0:
            raise ValueError("row_count must be positive")
        target = table if table.startswith('"') else _quote_qualified_ident(table)
        quoted_columns = ", ".join(_quote_ident(column) for column in columns)
        row_placeholders = "(" + ", ".join(["%s"] * len(columns)) + ")"
        return f"INSERT INTO {target} ({quoted_columns}) VALUES " + ", ".join(
            [row_placeholders] * row_count
        )

    @classmethod
    def _rows_per_statement(cls, columns: list[str], table: str = "s.t") -> int:
        """Return the safe row count for both Redshift statement limits."""
        parameters_per_row = len(columns)
        if parameters_per_row <= 0:
            raise ValueError("Redshift cannot insert a record with no columns.")
        if parameters_per_row > cls.PARAMETER_BUDGET:
            raise ValueError(
                f"Redshift INSERT has {parameters_per_row} parameters per row, above the "
                f"conservative limit of {cls.PARAMETER_BUDGET}."
            )
        target = table if table.startswith('"') else _quote_qualified_ident(table)
        table_prefix = f"INSERT INTO {target} ("
        quoted_columns = ", ".join(_quote_ident(column) for column in columns)
        prefix_bytes = len((table_prefix + quoted_columns + ") VALUES ").encode("utf-8"))
        row_bytes = len(("(" + ", ".join(["%s"] * parameters_per_row) + ")").encode("utf-8"))
        rows_by_size = (cls.STATEMENT_SIZE_BUDGET - prefix_bytes + 2) // (row_bytes + 2)
        return max(1, min(cls.PARAMETER_BUDGET // parameters_per_row, rows_by_size))

    @staticmethod
    def _flatten_values(records: list[dict[str, Any]], columns: list[str]) -> tuple[Any, ...]:
        return tuple(
            value for record in records for value in (record[column] for column in columns)
        )

    @staticmethod
    def _raise_delivery_unknown(conn: Any, cause: Exception, *, committed_count: int = 0) -> None:
        """Reset best-effort, then make ambiguous commit outcomes terminal."""
        try:
            conn.rollback()
        except Exception:
            pass
        committed = (
            f" after {committed_count} row(s) committed during replay" if committed_count else ""
        )
        raise DeliveryUnknownError(
            "Redshift transaction delivery is unknown"
            f"{committed}: the batch may have committed. Verify the destination before "
            "replay; no automatic write retry was attempted.",
            cause=cause,
            attempt=1,
        ) from cause

    @staticmethod
    def _is_delivery_unknown(exc: Exception) -> bool:
        """Return whether a driver failure leaves statement delivery uncertain."""
        if isinstance(exc, (BrokenPipeError, ConnectionError, EOFError, TimeoutError)):
            return True
        message = str(exc).casefold()
        return any(
            marker in message
            for marker in (
                "connection reset",
                "connection closed",
                "connection lost",
                "communication link failure",
                "broken pipe",
                "socket",
                "timed out",
                "timeout",
            )
        )

    @staticmethod
    def _rollback_or_raise_unknown(conn: Any, cause: Exception) -> None:
        try:
            conn.rollback()
        except Exception as rollback_error:
            RedshiftDestination._raise_delivery_unknown(conn, rollback_error)
        del cause

    def _replay_rows(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns_by_record: list[list[str]],
        table: str,
        result: SyncResult,
        sync_options: SyncOptions,
        cause: Exception,
    ) -> None:
        """Attribute a known failed multi-row statement without blind replay.

        The original transaction was rolled back before this method starts.
        ``on_error: skip`` commits each known-good row independently. In
        ``on_error: fail`` the first failing row rolls the diagnostic
        transaction back and all rows are reported as failed, matching the
        existing SQL destination contract.
        """
        if sync_options.on_error == "fail":
            cur.execute("BEGIN")
            for index, (record, columns) in enumerate(zip(records, columns_by_record, strict=True)):
                try:
                    cur.execute(
                        self._build_insert_sql(table, columns),
                        self._flatten_values([record], columns),
                    )
                except Exception as exc:
                    if self._is_delivery_unknown(exc):
                        self._raise_delivery_unknown(conn, exc)
                    self._rollback_or_raise_unknown(conn, exc)
                    self._record_row_error(result, index, record, exc)
                    self._mark_batch_aborted(result, records, index)
                    return
            self._rollback_or_raise_unknown(conn, RuntimeError("diagnostic rollback"))
            raise RuntimeError(
                "Redshift rejected a parameterized batch, but no individual row was "
                "identified as the cause."
            ) from cause

        committed = 0
        for index, (record, columns) in enumerate(zip(records, columns_by_record, strict=True)):
            try:
                cur.execute("BEGIN")
            except Exception as exc:
                if committed or self._is_delivery_unknown(exc):
                    self._raise_delivery_unknown(conn, exc, committed_count=committed)
                raise
            try:
                cur.execute(
                    self._build_insert_sql(table, columns),
                    self._flatten_values([record], columns),
                )
            except Exception as exc:
                if committed:
                    self._raise_delivery_unknown(conn, exc, committed_count=committed)
                if self._is_delivery_unknown(exc):
                    self._raise_delivery_unknown(conn, exc)
                self._rollback_or_raise_unknown(conn, exc)
                self._record_row_error(result, index, record, exc)
                continue
            try:
                conn.commit()
            except Exception as exc:
                self._raise_delivery_unknown(conn, exc, committed_count=committed)
            committed += 1
            result.success += 1

    def _load_upsert(
        self,
        conn: Any,
        cur: Any,
        records: list[dict[str, Any]],
        columns: list[str],
        config: Any,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del columns
        assert isinstance(config, RedshiftDestinationConfig)
        result = SyncResult()
        table = self._table_ident(config)
        all_columns: list[list[str]] = []
        all_records: list[dict[str, Any]] = []
        for run_columns, run_records in self._contiguous_signature_runs(records):
            all_columns.extend([run_columns] * len(run_records))
            all_records.extend(run_records)

        try:
            cur.execute("BEGIN")
            offset = 0
            for run_columns, run_records in self._contiguous_signature_runs(records):
                chunk_size = self._rows_per_statement(run_columns, table)
                for chunk_start in range(0, len(run_records), chunk_size):
                    chunk = run_records[chunk_start : chunk_start + chunk_size]
                    statement = self._build_insert_sql(table, run_columns, len(chunk))
                    if len(statement.encode("utf-8")) > self.STATEMENT_SIZE_BUDGET:
                        raise ValueError(
                            "Redshift INSERT statement exceeds the conservative UTF-8 "
                            f"limit of {self.STATEMENT_SIZE_BUDGET} bytes."
                        )
                    try:
                        cur.execute(statement, self._flatten_values(chunk, run_columns))
                    except Exception as exc:
                        if self._is_delivery_unknown(exc):
                            self._raise_delivery_unknown(conn, exc)
                        self._rollback_or_raise_unknown(conn, exc)
                        self._replay_rows(
                            conn,
                            cur,
                            all_records,
                            all_columns,
                            table,
                            result,
                            sync_options,
                            exc,
                        )
                        return result
                    offset += len(chunk)
            try:
                conn.commit()
            except Exception as exc:
                self._raise_delivery_unknown(conn, exc)
            result.success = offset
            return result
        except DeliveryUnknownError:
            raise
        except Exception:
            try:
                conn.rollback()
            except Exception as rollback_error:
                self._raise_delivery_unknown(conn, rollback_error)
            raise

    # BaseSqlDestination's replace/finalize hooks are deliberately unreachable:
    # SyncConfig rejects those shapes for Redshift in this slice.
    def _load_replace_swap(self, *args: Any, **kwargs: Any) -> SyncResult:
        raise NotImplementedError("Redshift replace is not supported")

    def _load_replace(self, *args: Any, **kwargs: Any) -> SyncResult:
        raise NotImplementedError("Redshift replace is not supported")

    def _shadow_name(self, table: str) -> str:
        raise NotImplementedError(f"Redshift shadow tables are not supported: {table}")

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
            "ssl": True,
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
