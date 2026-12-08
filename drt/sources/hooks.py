"""Shared implementation details for additive SQL source hooks.

The engine supplies rendered SQL; this module keeps all driver-facing work in
the source layer.  In particular, exceptions are reduced before they cross
the connector boundary so SQL text cannot reach history, alerts, or logs.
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
_CANCELLATION_WAIT_SECONDS = 1.0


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
    cancel: Callable[[Any], None] | None = None,
    cancellation_wait_seconds: float = _CANCELLATION_WAIT_SECONDS,
) -> list[HookStatementOutcome]:
    """Run a phase on one fresh connection, with no retry.

    ``execute`` is connector-specific and is responsible for applying the
    backend's per-statement timeout.  ``cancel`` is required as the local
    escape hatch: without it, a blocked driver call cannot be interrupted by
    this function and the timeout would not be enforceable.
    """
    phase = str(context["phase"])
    if statements and cancel is None:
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
    try:
        conn = connect()
        assert conn is not None
        if begin is not None:
            begin(conn)
        for index, statement in enumerate(statements, start=1):
            started = time.perf_counter()
            timed_out = threading.Event()
            cancellation_failed = threading.Event()
            timer: threading.Timer | None = None
            watchdog_lock = threading.Lock()
            statement_token = object()
            watchdog_active = True
            cancellation_running = False
            cancellation_finished = threading.Event()
            cancellation_waited = False

            def stop_watchdog() -> None:
                nonlocal watchdog_active, cancellation_waited
                if timer is None:
                    return
                with watchdog_lock:
                    watchdog_active = False
                    wait_for_cancellation = cancellation_running and not cancellation_waited
                    cancellation_waited = True
                timer.cancel()
                if wait_for_cancellation:
                    if not cancellation_finished.wait(timeout=cancellation_wait_seconds):
                        cancellation_failed.set()
                        # The cancellation callback may be blocked in a
                        # driver's control connection. Closing the primary
                        # connection is the bounded local fallback.
                        try:
                            conn.close()
                        except Exception:
                            pass

            if cancel is not None:

                def interrupt(callback_token: object = statement_token) -> None:
                    nonlocal cancellation_running
                    with watchdog_lock:
                        if callback_token is not statement_token or not watchdog_active:
                            return
                        cancellation_running = True
                        timed_out.set()
                    try:
                        cancelled = cancel(conn)
                        if cancelled is False:
                            cancellation_failed.set()
                    except Exception:
                        cancellation_failed.set()
                    finally:
                        with watchdog_lock:
                            cancellation_running = False
                            cancellation_finished.set()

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
                        "timeout_cancellation_failed"
                        if cancellation_failed.is_set()
                        else "hook_timed_out"
                    )
                    failure = _outcome(phase, index, "timeout", started, error_code)
                    outcomes.append(failure)
                    raise SqlHookExecutionError(failure) from None
            except Exception as exc:
                if isinstance(exc, SqlHookExecutionError):
                    raise
                status = "timeout" if timed_out.is_set() else "failed"
                code = (
                    "timeout_cancellation_failed"
                    if status == "timeout" and cancellation_failed.is_set()
                    else "hook_timed_out"
                    if status == "timeout"
                    else safe_error_code(exc)
                )
                failure = _outcome(phase, index, status, started, code)
                outcomes.append(failure)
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
    except SqlHookExecutionError:
        raise
    except Exception as exc:
        # Connection/setup/commit failures are assigned to statement 1.  The
        # resulting diagnostic remains content-free and preserves phase order.
        if rollback is not None:
            if conn is not None:
                try:
                    rollback(conn)
                except Exception:
                    pass
        index = len(outcomes) + 1
        failure = _outcome(phase, index, "failed", time.perf_counter(), safe_error_code(exc))
        raise SqlHookExecutionError(failure) from None
    except BaseException:
        raise
    finally:
        if not committed and rollback is not None:
            if conn is not None:
                try:
                    rollback(conn)
                except Exception:
                    pass
        if close is not None and conn is not None:
            try:
                close(conn)
            except Exception:
                pass


def dbapi_hook_executor(
    statements: Sequence[HookExecutionStatement],
    context: Mapping[str, Any],
    query_tags: dict[str, str] | None,
    *,
    connect: Callable[[], Any],
    cursor: Callable[[Any], Any],
    execute: Callable[[Any, Any, str, float], None] | None = None,
    configure_timeout: Callable[[Any, Any, float], None] | None = None,
    cancel: Callable[[Any], None] | None = None,
    autocommit: bool = False,
    cancellation_wait_seconds: float = 1.0,
) -> list[HookStatementOutcome]:
    """Adapt a DB-API cursor to :func:`execute_hook_statements`."""
    holder: dict[str, Any] = {}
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
        outcome = _outcome(
            str(context["phase"]), 1, "failed", time.perf_counter(), safe_error_code(exc)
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
        cur = holder["cursor"]
        if configure_timeout is not None:
            configure_timeout(conn, cur, timeout_seconds)
        if execute is not None:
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

    def do_cancel(_conn: Any) -> None:
        if cancel is not None:
            cancel(_conn)
        else:
            cur = holder.get("cursor")
            if cur is not None and callable(getattr(cur, "cancel", None)):
                cur.cancel()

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
        if cancel is not None or callable(getattr(holder["cursor"], "cancel", None))
        else None,
        cancellation_wait_seconds=cancellation_wait_seconds,
    )
