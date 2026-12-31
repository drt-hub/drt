"""A broken hook observer must never change the outcome of a sync."""

from __future__ import annotations

from drt.destinations.base import SyncResult
from drt.engine.observer import HookObserver, NullObserver
from drt.engine.sync import _record_hook_outcome
from drt.sources.base import HookStatementOutcome


class _Broken(NullObserver):
    def on_hook_outcome(self, *args: object) -> None:
        raise RuntimeError("compact")

    def on_hook_outcome_detail(self, *args: object) -> None:
        raise RuntimeError("detail")

    def on_warning(self, sync_name: str, message: str) -> None:
        raise RuntimeError("warning")


class _CompactOnly:
    def on_hook_outcome(self, sync_name: str, phase: str, index: int, status: str) -> None: ...


def test_broken_detail_and_warning_sinks_do_not_escape() -> None:
    result = SyncResult()
    outcome = HookStatementOutcome(
        phase="post_load", index=0, status="success", duration_seconds=0.1
    )
    _record_hook_outcome(result, _Broken(), "users", outcome)
    assert result.hook_outcomes == [outcome.to_safe_dict()]


def test_compact_only_observers_still_satisfy_hook_observer() -> None:
    assert isinstance(_CompactOnly(), HookObserver)
