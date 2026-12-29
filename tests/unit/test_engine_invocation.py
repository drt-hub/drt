"""Focused tests for the shared invocation preparation seam."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from drt.config.models import SyncConfig
from drt.engine.invocation import SyncInvocationContext, run_sync_once
from drt.security import PermissionAction, PermissionDeniedError


def _sync() -> SyncConfig:
    return SyncConfig.model_validate(
        {
            "name": "users",
            "model": "SELECT 1",
            "destination": {"type": "file", "path": "out.jsonl", "format": "jsonl"},
        }
    )


def _context(tmp_path: Path) -> SyncInvocationContext:
    return SyncInvocationContext(
        source=MagicMock(),
        state_mgr=MagicMock(),
        history_mgr=None,
        dlq_store=MagicMock(),
        history_retention_days=30,
        json_mode=True,
        dry_run=False,
        verbose=False,
        quiet=True,
        log_json=False,
        cursor_value=None,
        project_dir=tmp_path,
    )


def test_permission_is_checked_before_destination_or_watermark_setup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _Deny:
        def check(
            self,
            action: PermissionAction,
            sync_name: str | None,
            *,
            principal: str | None = None,
        ) -> None:
            assert action is PermissionAction.RUN
            assert sync_name == "users"
            assert principal is None
            raise PermissionDeniedError("run denied")

    monkeypatch.setattr("drt.security.get_permission_checker", lambda: _Deny())
    destination_called = False
    watermark_called = False

    def destination_factory(_sync: SyncConfig) -> Any:
        nonlocal destination_called
        destination_called = True
        raise AssertionError("permission must be checked first")

    def watermark_factory(_sync: SyncConfig, _project_dir: Path) -> Any:
        nonlocal watermark_called
        watermark_called = True
        raise AssertionError("permission must be checked first")

    with pytest.raises(PermissionDeniedError, match="run denied"):
        run_sync_once(
            _sync(),
            _context(tmp_path),
            SimpleNamespace(),
            destination_factory=destination_factory,
            watermark_factory=watermark_factory,
        )

    assert not destination_called
    assert not watermark_called


def test_run_sync_once_preserves_the_original_traceback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise RuntimeError("source failure")

    monkeypatch.setattr("drt.engine.sync.run_sync", fail)
    with pytest.raises(RuntimeError, match="source failure") as exc_info:
        run_sync_once(
            _sync(),
            _context(tmp_path),
            SimpleNamespace(),
            destination_factory=lambda _sync: MagicMock(),
            watermark_factory=lambda _sync, _project_dir: None,
        )

    filenames: list[str] = []
    traceback = exc_info.value.__traceback__
    while traceback is not None:
        filenames.append(traceback.tb_frame.f_code.co_filename)
        traceback = traceback.tb_next
    assert any(filename.endswith("test_engine_invocation.py") for filename in filenames)
    assert any(filename.endswith("drt/engine/invocation.py") for filename in filenames)
    assert not hasattr(exc_info.value, "_drt_invocation_no_stage")
