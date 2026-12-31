"""Shared once-per-invocation project-hook lifecycle."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from drt.config.models import ProjectConfig
from drt.engine.invocation import InvocationHookService


def _project() -> ProjectConfig:
    return ProjectConfig.model_validate(
        {
            "name": "demo",
            "on_run_start": [{"sql": "SELECT 1"}],
            "on_run_end": [{"sql": "SELECT 2"}],
        }
    )


def _service(calls: list[dict[str, Any]], *, dry_run: bool = False) -> InvocationHookService:
    def execute_hook(*args: Any, **kwargs: Any) -> list[Any]:
        del args
        calls.append(kwargs)
        return []

    return InvocationHookService(
        source=object(),
        profile=object(),
        project=_project(),
        run_id="run-1",
        project_variables={},
        query_tags={"run_id": "run-1"},
        dry_run=dry_run,
        hook_executor=execute_hook,
    )


def _summary(value: Any) -> tuple[list[dict[str, object]], int, int, bool]:
    del value
    return ([{"rows_synced": 3}], 0, 0, False)


def test_service_runs_start_and_end_once_with_aggregate_context() -> None:
    calls: list[dict[str, Any]] = []
    service = _service(calls)

    assert service.execute(lambda: "done", summarize=_summary) == "done"

    assert [(call["phase"], call["rows_synced"], call["status"]) for call in calls] == [
        ("on_run_start", 0, "running"),
        ("on_run_end", 3, "success"),
    ]


def test_service_runs_end_after_operation_failure_without_replacing_it() -> None:
    calls: list[dict[str, Any]] = []
    service = _service(calls)

    with pytest.raises(RuntimeError, match="sync failed"):
        service.execute(
            lambda: (_ for _ in ()).throw(RuntimeError("sync failed")),
            summarize=_summary,
        )

    assert [(call["phase"], call["status"]) for call in calls] == [
        ("on_run_start", "running"),
        ("on_run_end", "failed"),
    ]


@pytest.mark.parametrize("metadata_attribute", ["_drt_sync_failure", "_drt_hook_failure"])
def test_service_uses_failure_metadata_for_end_hook_counts(
    metadata_attribute: str,
) -> None:
    calls: list[dict[str, Any]] = []
    service = _service(calls)
    error = RuntimeError("sync failed after delivery")
    setattr(
        error,
        metadata_attribute,
        {"rows_synced": 7, "rows_skipped": 2},
    )

    with pytest.raises(RuntimeError, match="after delivery"):
        service.execute(lambda: (_ for _ in ()).throw(error), summarize=_summary)

    end_call = calls[-1]
    assert end_call["phase"] == "on_run_end"
    assert end_call["rows_synced"] == 7
    assert end_call["status"] == "failed"


def test_service_skips_both_phases_for_dry_run() -> None:
    calls: list[dict[str, Any]] = []
    service = _service(calls, dry_run=True)

    assert service.execute(lambda: "preview", summarize=_summary) == "preview"
    assert calls == []


def test_service_does_not_run_end_when_start_fails() -> None:
    calls: list[str] = []

    def execute_hook(*args: Any, **kwargs: Any) -> list[Any]:
        del args
        calls.append(str(kwargs["phase"]))
        if kwargs["phase"] == "on_run_start":
            raise RuntimeError("start failed")
        return []

    service = InvocationHookService(
        source=object(),
        profile=object(),
        project=_project(),
        run_id="run-1",
        project_variables=None,
        query_tags=None,
        dry_run=False,
        hook_executor=execute_hook,
    )

    with pytest.raises(RuntimeError, match="start failed"):
        service.execute(lambda: "unreachable", summarize=_summary)

    assert calls == ["on_run_start"]


def test_service_returns_completed_value_and_exposes_end_failure() -> None:
    calls: list[str] = []

    def execute_hook(*args: Any, **kwargs: Any) -> list[Any]:
        del args
        phase = str(kwargs["phase"])
        calls.append(phase)
        if phase == "on_run_end":
            raise RuntimeError("end failed")
        return []

    service = InvocationHookService(
        source=object(),
        profile=object(),
        project=_project(),
        run_id="run-1",
        project_variables=None,
        query_tags=None,
        dry_run=False,
        hook_executor=execute_hook,
    )

    assert service.execute(lambda: "completed", summarize=_summary) == "completed"
    assert isinstance(service.end_error, RuntimeError)
    assert calls == ["on_run_start", "on_run_end"]


def test_service_preserves_sync_error_when_end_hook_also_fails() -> None:
    def execute_hook(*args: Any, **kwargs: Any) -> list[Any]:
        del args
        if kwargs["phase"] == "on_run_end":
            raise RuntimeError("end hook failed")
        return []

    service = InvocationHookService(
        source=object(),
        profile=object(),
        project=_project(),
        run_id="run-1",
        project_variables=None,
        query_tags=None,
        dry_run=False,
        hook_executor=execute_hook,
    )

    with pytest.raises(ValueError, match="sync failed"):
        service.execute(
            lambda: (_ for _ in ()).throw(ValueError("sync failed")),
            summarize=_summary,
        )

    assert isinstance(service.end_error, RuntimeError)


@pytest.mark.parametrize(
    "cancellation",
    [KeyboardInterrupt(), asyncio.CancelledError(), SystemExit("stop")],
    ids=["keyboard-interrupt", "asyncio-cancelled", "other-base-exception"],
)
def test_service_reports_base_exception_cancellation_as_interrupted(
    cancellation: BaseException,
) -> None:
    calls: list[dict[str, Any]] = []

    def execute_hook(*args: Any, **kwargs: Any) -> list[Any]:
        del args
        calls.append(kwargs)
        return []

    service = InvocationHookService(
        source=object(),
        profile=object(),
        project=_project(),
        run_id="run-1",
        project_variables=None,
        query_tags=None,
        dry_run=False,
        hook_executor=execute_hook,
    )

    with pytest.raises(type(cancellation)) as raised:
        service.execute(
            lambda: (_ for _ in ()).throw(cancellation),
            summarize=_summary,
        )

    assert raised.value is cancellation
    assert [(call["phase"], call["status"]) for call in calls] == [
        ("on_run_start", "running"),
        ("on_run_end", "interrupted"),
    ]
