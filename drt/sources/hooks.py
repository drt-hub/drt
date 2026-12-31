"""Shared implementation details for additive SQL hooks.

The engine supplies rendered SQL; this module keeps DB-API driver-facing work
inside the connector layer. In particular, exceptions are reduced before they
cross the connector boundary so SQL text cannot reach history, alerts, or logs.
"""

from __future__ import annotations

import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from drt.config.query_tags import render_comment_header
from drt.sources.base import (
    HookExecutionStatement,
    HookStatementOutcome,
    SqlHookExecutionError,
)

_SAFE_CODE = re.compile(r"^[A-Za-z0-9_.-]{1,32}$")


def hook_sql(sql: str, phase: str, query_tags: dict[str, str] | None) -> str:
    """Add the universal safe query-comment attribution to one statement."""
    if query_tags is None:
        return sql
    tags = dict(query_tags or {})
    tags["hook_phase"] = phase
    return f"{render_comment_header(tags)}\n{sql}"


def safe_driver_code(exc: BaseException) -> str | None:
    """Return only a bounded SQLSTATE/vendor code, never exception text."""
    for name in ("sqlstate", "pgcode", "sql_state", "errno"):
        value = getattr(exc, name, None)
        if isinstance(value, int):
            return str(value)[:12]
        if isinstance(value, str) and _SAFE_CODE.fullmatch(value):
            return value
    args = getattr(exc, "args", ())
    if isinstance(args, tuple) and args and isinstance(args[0], int):
        return str(args[0])[:12]
    return None


def safe_error_code(exc: BaseException) -> str:
    code = safe_driver_code(exc)
    return f"{type(exc).__name__}:{code}" if code else type(exc).__name__


def _outcome(
    phase: str,
    index: int,
    status: str,
    started: float,
    error_code: str | None = None,
) -> HookStatementOutcome:
    return HookStatementOutcome(
        phase=phase,
        index=index,
        status=status,  # type: ignore[arg-type]
        duration_seconds=round(time.perf_counter() - started, 3),
        error_code=error_code,
    )


def _rollback_failure(outcome: HookStatementOutcome) -> HookStatementOutcome:
    """Mark an outcome unknown when its rollback could not be completed."""
    category = outcome.error_code or outcome.status
    prefix = "hook_rollback_failed:"
    category = category[: 64 - len(prefix)]
    error_code = f"{prefix}{category}"
    if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,64}", error_code):
        error_code = "hook_rollback_failed"
    return HookStatementOutcome(
        phase=outcome.phase,
        index=outcome.index,
        status="unknown",
        duration_seconds=outcome.duration_seconds,
        error_code=error_code,
    )


def execute_hook_statements(
    statements: Sequence[HookExecutionStatement],
    context: Mapping[str, Any],
    query_tags: dict[str, str] | None,
    *,
    connect: Callable[[], Any],
    execute: Callable[[Any, str, float], None],
    close: Callable[[Any], None] | None = None,
    begin: Callable[[Any], None] | None = None,
    commit: Callable[[Any], None] | None = None,
    rollback: Callable[[Any], None] | None = None,
    cancel: Callable[[Any], bool | None] | None = None,
    client_watchdog: bool = True,
    is_timeout: Callable[[BaseException], bool] | None = None,
    is_unknown_timeout: Callable[[BaseException], bool] | None = None,
    is_unknown: Callable[[BaseException], bool] | None = None,
    map_error_code: Callable[[BaseException], str] | None = None,
) -> list[HookStatementOutcome]:
    """Run a phase on one fresh connection, with no retry.

    ``execute`` is connector-specific and is responsible for applying the
    backend's per-statement timeout. When ``client_watchdog`` is enabled,
    ``cancel`` is required as the local escape hatch: without it, a blocked
    driver call cannot be interrupted by this function. Connectors with a
    server-side timeout may disable the watchdog and provide ``is_timeout``.
    ``is_unknown_timeout`` identifies read/transport failures that prevent a
    watchdog cancellation from proving that the statement was terminated.
    """
    phase = str(context["phase"])
    if statements and client_watchdog and cancel is None:
        failure = _outcome(
            phase,
            1,
            "failed",
            time.perf_counter(),
            "timeout_unenforceable",
        )
        raise SqlHookExecutionError(failure) from None

    conn: Any | None = None
    outcomes: list[HookStatementOutcome] = []
    committed = False
    failure_outcome: HookStatementOutcome | None = None
    try:
        conn = connect()
        assert conn is not None
        if begin is not None:
            begin(conn)
        for index, statement in enumerate(statements, start=1):
            started = time.perf_counter()
            timed_out = threading.Event()
            cancellation_failed = threading.Event()
            cancellation_unconfirmed = threading.Event()
            timer: threading.Timer | None = None
            watchdog_lock = threading.Lock()
            statement_token = object()
            watchdog_active = True
            callback_running = False
            callback_finished = threading.Event()

            def stop_watchdog() -> None:
                nonlocal watchdog_active
                if timer is None:
                    return
                with watchdog_lock:
                    watchdog_active = False
                    timer.cancel()
                    wait_for_callback = callback_running
                if wait_for_callback:
                    callback_finished.wait()

            if client_watchdog and cancel is not None:

                def interrupt(callback_token: object = statement_token) -> None:
                    nonlocal callback_running
                    with watchdog_lock:
                        if callback_token is not statement_token or not watchdog_active:
                            return
                        callback_running = True
                        timed_out.set()
                    try:
                        cancelled = cancel(conn)
                        if cancelled is False:
                            cancellation_unconfirmed.set()
                    except Exception:
                        cancellation_failed.set()
                    finally:
                        with watchdog_lock:
                            callback_running = False
                        callback_finished.set()

                timer = threading.Timer(statement.timeout_seconds, interrupt)
                timer.daemon = True
                timer.start()
            try:
                execute(conn, hook_sql(statement.sql, phase, query_tags), statement.timeout_seconds)
                # Close this statement's cancellation window before inspecting
                # the result or advancing to the next statement. A timer that
                # already entered the callback is allowed to finish, but it
                # cannot race with a later statement on the same connection.
                stop_watchdog()
                if timed_out.is_set():
                    error_code = (
                        "timeout_cancellation_unconfirmed"
                        if cancellation_unconfirmed.is_set()
                        else "timeout_cancellation_failed"
                        if cancellation_failed.is_set()
                        else "hook_timed_out"
                    )
                    status = (
                        "unknown"
                        if error_code
                        in {"timeout_cancellation_unconfirmed", "timeout_cancellation_failed"}
                        else "timeout"
                    )
                    failure = _outcome(phase, index, status, started, error_code)
                    outcomes.append(failure)
                    raise SqlHookExecutionError(failure) from None
            except Exception as exc:
                if isinstance(exc, SqlHookExecutionError):
                    failure_outcome = exc.outcome
                    raise
                status = (
                    "unknown"
                    if is_unknown is not None
                    and is_unknown(exc)
                    or timed_out.is_set()
                    and (
                        cancellation_unconfirmed.is_set()
                        or cancellation_failed.is_set()
                        or is_unknown_timeout is not None
                        and is_unknown_timeout(exc)
                    )
                    else "timeout"
                    if timed_out.is_set() or (is_timeout is not None and is_timeout(exc))
                    else "failed"
                )
                code = (
                    "hook_delivery_unknown"
                    if status == "unknown" and is_unknown is not None and is_unknown(exc)
                    else "timeout_cancellation_unconfirmed"
                    if status == "timeout" and cancellation_unconfirmed.is_set()
                    else "timeout_cancellation_failed"
                    if status == "timeout" and cancellation_failed.is_set()
                    else "hook_timed_out"
                    if status == "timeout"
                    else map_error_code(exc)
                    if map_error_code is not None
                    else safe_error_code(exc)
                )
                failure = _outcome(phase, index, status, started, code)
                outcomes.append(failure)
                failure_outcome = failure
                raise SqlHookExecutionError(failure) from None
            except BaseException:
                # KeyboardInterrupt/SystemExit are process-control signals, not
                # ordinary hook failures.  The finally block still cancels the
                # watchdog and closes the owned connection.
                raise
            finally:
                stop_watchdog()
            outcomes.append(_outcome(phase, index, "success", started))
        if commit is not None:
            commit(conn)
            committed = True
        return outcomes
    except SqlHookExecutionError as exc:
        failure_outcome = exc.outcome
        raise
    except Exception as exc:
        # Connection/setup/commit failures are assigned to statement 1.  The
        # resulting diagnostic remains content-free and preserves phase order.
        index = len(outcomes) + 1
        status = (
            "unknown"
            if is_unknown is not None and is_unknown(exc)
            else "timeout"
            if is_timeout is not None and is_timeout(exc)
            else "failed"
        )
        failure = _outcome(
            phase,
            index,
            status,
            time.perf_counter(),
            "hook_delivery_unknown"
            if status == "unknown" and is_unknown is not None and is_unknown(exc)
            else "hook_timed_out"
            if status == "timeout"
            else map_error_code(exc)
            if map_error_code is not None
            else safe_error_code(exc),
        )
        failure_outcome = failure
        raise SqlHookExecutionError(failure) from None
    except BaseException:
        raise
    finally:
        rollback_error: Exception | None = None
        if not committed and rollback is not None:
            if conn is not None:
                try:
                    rollback(conn)
                except Exception as exc:
                    rollback_error = exc
        if close is not None and conn is not None:
            try:
                close(conn)
            except Exception:
                pass
        if rollback_error is not None and failure_outcome is not None:
            raise SqlHookExecutionError(_rollback_failure(failure_outcome)) from None


def dbapi_hook_executor(
    statements: Sequence[HookExecutionStatement],
    context: Mapping[str, Any],
    query_tags: dict[str, str] | None,
    *,
    connect: Callable[[], Any],
    cursor: Callable[[Any], Any],
    execute: Callable[[Any, Any, str, float], None] | None = None,
    configure_timeout: Callable[[Any, Any, float], None] | None = None,
    validate_statement: Callable[[HookExecutionStatement], None] | None = None,
    cancel: Callable[[Any], bool | None] | None = None,
    autocommit: bool = False,
    client_watchdog: bool = True,
    is_timeout: Callable[[BaseException], bool] | None = None,
    is_unknown_timeout: Callable[[BaseException], bool] | None = None,
    is_unknown: Callable[[BaseException], bool] | None = None,
    execute_statement: Callable[[Any, Any, HookExecutionStatement, str, float], None] | None = None,
    map_error_code: Callable[[BaseException], str] | None = None,
) -> list[HookStatementOutcome]:
    """Adapt a DB-API cursor to :func:`execute_hook_statements`."""
    holder: dict[str, Any] = {}
    statement_index = 0
    conn: Any | None = None
    try:
        conn = connect()
        holder["cursor"] = cursor(conn)
    except Exception as exc:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        status = (
            "unknown"
            if is_unknown is not None and is_unknown(exc)
            else "timeout"
            if is_timeout is not None and is_timeout(exc)
            else "failed"
        )
        outcome = _outcome(
            str(context["phase"]),
            1,
            status,
            time.perf_counter(),
            "hook_delivery_unknown"
            if status == "unknown"
            else "hook_timed_out"
            if status == "timeout"
            else safe_error_code(exc),
        )
        raise SqlHookExecutionError(outcome) from None
    except BaseException:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        raise

    def run(conn: Any, sql: str, timeout_seconds: float) -> None:
        nonlocal statement_index
        cur = holder["cursor"]
        statement = statements[statement_index]
        if validate_statement is not None:
            validate_statement(statement)
        if configure_timeout is not None:
            configure_timeout(conn, cur, timeout_seconds)
        statement_index += 1
        if execute_statement is not None:
            execute_statement(conn, cur, statement, sql, timeout_seconds)
        elif execute is not None:
            execute(conn, cur, sql, timeout_seconds)
        else:
            cur.execute(sql)

    def close(conn: Any) -> None:
        cur = holder.pop("cursor", None)
        if cur is not None:
            try:
                cur.close()
            finally:
                conn.close()

    def do_cancel(_conn: Any) -> bool | None:
        if cancel is not None:
            return cancel(_conn)
        connection_cancel = getattr(_conn, "cancel", None)
        if callable(connection_cancel):
            # psycopg2 exposes cancellation on the connection, not its cursor.
            # Connector-specific callbacks still take precedence because some
            # drivers need a second session or a connection close instead.
            connection_cancel()
            return None
        cursor_cancel = getattr(holder.get("cursor"), "cancel", None)
        if callable(cursor_cancel):
            cursor_cancel()
        return None

    return execute_hook_statements(
        statements,
        context,
        query_tags,
        connect=lambda: conn,
        execute=run,
        close=close,
        begin=None,
        commit=None if autocommit else lambda conn: conn.commit(),
        rollback=None if autocommit else lambda conn: conn.rollback(),
        cancel=do_cancel
        if client_watchdog
        and (
            cancel is not None
            or callable(getattr(conn, "cancel", None))
            or callable(getattr(holder["cursor"], "cancel", None))
        )
        else None,
        client_watchdog=client_watchdog,
        is_timeout=is_timeout,
        is_unknown_timeout=is_unknown_timeout,
        is_unknown=is_unknown,
        map_error_code=map_error_code,
    )
