"""Failure-boundary and aggregation tests for project-level run hooks."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any, cast

import pytest

from drt.config.hooks import HookStatement
from drt.config.profiles import ProfileConfigLike, SQLiteProfile
from drt.engine import run_hooks
from drt.sources.base import (
    HookExecutionStatement,
    HookStatementOutcome,
    Source,
    SqlHookExecutionError,
)
from drt.sources.sqlite import SQLiteSource


def _sqlite_source(tmp_path: Path) -> tuple[SQLiteSource, SQLiteProfile]:
    database = tmp_path / "source.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE hook_events (event TEXT)")
    return SQLiteSource(), SQLiteProfile(type="sqlite", database=str(database))


def _run(
    source: Source,
    profile: ProfileConfigLike,
    statements: Sequence[HookStatement] | None = None,
) -> list[HookStatementOutcome]:
    return run_hooks.run_project_hook(
        source,
        profile,
        statements or [HookStatement(sql="INSERT INTO hook_events VALUES ('run')")],
        phase="on_run_end",
        run_id="run-1",
        rows_synced=2,
        status="success",
        project_variables=None,
        query_tags=None,
        dry_run=False,
    )


class _SourceWithoutHooks:
    def extract(
        self, query: str, config: ProfileConfigLike, *, query_tags: dict[str, str] | None = None
    ) -> Iterator[dict[str, Any]]:
        yield from ()

    def test_connection(self, config: ProfileConfigLike) -> bool:
        return True


def test_run_hook_rejects_source_without_sql_hook_capability(tmp_path: Path) -> None:
    _source, profile = _sqlite_source(tmp_path)

    with pytest.raises(SqlHookExecutionError) as raised:
        _run(_SourceWithoutHooks(), profile)

    assert raised.value.outcome.error_code == "unsupported_source_capability"


def test_run_hook_wraps_renderer_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source, profile = _sqlite_source(tmp_path)

    def fail_render(*args: Any, **kwargs: Any) -> str:
        raise ValueError("template failure")

    monkeypatch.setattr(run_hooks, "render_hook_sql", fail_render)

    with pytest.raises(SqlHookExecutionError) as raised:
        _run(source, profile)

    assert raised.value.outcome.error_code == "render:ValueError"


def test_run_hook_wraps_unexpected_source_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, profile = _sqlite_source(tmp_path)

    def fail_execute(
        statements: Sequence[HookExecutionStatement],
        profile: ProfileConfigLike,
        context: Mapping[str, Any],
        query_tags: dict[str, str] | None,
    ) -> list[HookStatementOutcome]:
        raise RuntimeError("driver failure")

    monkeypatch.setattr(source, "execute_hook", fail_execute)

    with pytest.raises(SqlHookExecutionError) as raised:
        _run(source, profile)

    assert raised.value.outcome.error_code == "RuntimeError"


def test_run_hook_reraises_process_cancellation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, profile = _sqlite_source(tmp_path)

    def cancel_execute(
        statements: Sequence[HookExecutionStatement],
        profile: ProfileConfigLike,
        context: Mapping[str, Any],
        query_tags: dict[str, str] | None,
    ) -> list[HookStatementOutcome]:
        raise KeyboardInterrupt

    monkeypatch.setattr(source, "execute_hook", cancel_execute)

    with pytest.raises(KeyboardInterrupt):
        _run(source, profile)


def test_run_hook_wraps_sql_hook_error_from_real_sqlite_source(tmp_path: Path) -> None:
    source, profile = _sqlite_source(tmp_path)

    with pytest.raises(SqlHookExecutionError) as raised:
        _run(source, profile, [HookStatement(sql="INSERT INTO missing VALUES (1)")])

    assert raised.value.outcome.status == "failed"
    assert raised.value.outcome.error_code == "OperationalError"


@pytest.mark.parametrize(
    "outcomes",
    [
        [],
        [object()],
        [HookStatementOutcome("on_run_end", 1, "failed", 0.0, "OperationalError")],
    ],
)
def test_run_hook_rejects_invalid_source_outcomes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    outcomes: object,
) -> None:
    source, profile = _sqlite_source(tmp_path)

    def return_outcomes(
        statements: Sequence[HookExecutionStatement],
        profile: ProfileConfigLike,
        context: Mapping[str, Any],
        query_tags: dict[str, str] | None,
    ) -> list[HookStatementOutcome]:
        return cast(list[HookStatementOutcome], outcomes)

    monkeypatch.setattr(source, "execute_hook", return_outcomes)

    with pytest.raises(SqlHookExecutionError) as raised:
        _run(source, profile)

    assert raised.value.outcome.error_code == "hook_outcome_invalid"


def test_safe_outcome_falls_back_when_exception_outcome_is_invalid() -> None:
    error = SqlHookExecutionError(HookStatementOutcome("on_run_end", 0, "success", 0.0, None))
    setattr(error, "outcome", object())

    outcome = run_hooks._safe_outcome(error, phase="on_run_end", index=3)

    assert outcome == HookStatementOutcome("on_run_end", 3, "failed", 0.0, "hook_execution_failed")


@pytest.mark.parametrize(
    ("results", "failed", "skipped", "interrupted", "expected"),
    [
        ([{"rows_synced": 2}], 0, 0, False, (2, "success")),
        ([{"rows_synced": 2}], 1, 0, False, (2, "partial")),
        ([{"status": "success", "rows_synced": 0}], 1, 0, False, (0, "failed")),
        ([{"rows_synced": 0}], 1, 0, False, (0, "failed")),
        ([{"rows_synced": 2}], 0, 0, True, (2, "interrupted")),
    ],
)
def test_aggregate_run_hook_context(
    results: list[dict[str, object]],
    failed: int,
    skipped: int,
    interrupted: bool,
    expected: tuple[int, str],
) -> None:
    assert (
        run_hooks.aggregate_run_hook_context(
            results, failed=failed, skipped=skipped, interrupted=interrupted
        )
        == expected
    )
