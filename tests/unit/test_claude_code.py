"""Fake-executable tests for the experimental Claude Code provider."""

from __future__ import annotations

import hashlib
import io
import json
import os
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from drt.ai import AiOutcome, AiProviderError, AiRequest, ClaudeCodeAdapter, FakeAiClient
from drt.config.credentials import BigQueryProfile
from drt.config.models import DestinationConfig, RetryConfig, SyncConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.engine.sync import run_sync

FAKE_CLAUDE = """#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import time
from pathlib import Path

record_path = str(Path(os.environ["TMPDIR"]) / "record.json")
mode = "__FAKE_CLAUDE_MODE__"
probe_name = None
if "--version" in sys.argv[1:] or "-v" in sys.argv[1:]:
    probe_name = "version"
elif "--help" in sys.argv[1:]:
    probe_name = "help"
if probe_name is not None:
    if record_path:
        Path(record_path).with_suffix(f".{probe_name}.json").write_text(
            json.dumps({"env": dict(os.environ)}), encoding="utf-8"
        )
if probe_name == "version":
    print("2.1.258" if mode == "old_version" else "2.1.300")
    sys.exit(0)
if mode == "old_no_session" and "--no-session-persistence" in sys.argv[1:]:
    print("error: unknown option '--no-session-persistence'", file=sys.stderr)
    sys.exit(2)
if probe_name == "help":
    print(
        "fake claude help "
        + (
            ""
            if mode == "old_no_session"
            else "--no-session-persistence --output-format --json-schema "
            "--tools --disable-slash-commands --strict-mcp-config "
            "--setting-sources --permission-mode"
            if mode == "minimal_help"
            else "--no-session-persistence --output-format --json-schema "
            "--model --effort --max-budget-usd --safe-mode --restricted --tools "
            "--disallowedTools --disable-slash-commands --strict-mcp-config "
            "--setting-sources --permission-mode --permission-prompts "
            "--settings --mcp-config"
        )
    )
    sys.exit(0)
if mode == "unknown_max_turns" and "--max-turns" in sys.argv[1:]:
    print("error: unknown option '--max-turns'", file=sys.stderr)
    sys.exit(2)
if mode == "close_stdin":
    sys.exit(0)
if mode == "replace_after_launch":
    replacement_path = Path(os.environ["TMPDIR"]) / "replacement-claude"
    Path(sys.argv[0]).write_bytes(replacement_path.read_bytes())
if mode == "login_refreshing":
    count_path = Path(record_path).with_suffix(".calls")
    count = int(count_path.read_text(encoding="utf-8")) if count_path.exists() else 0
    count_path.write_text(str(count + 1), encoding="utf-8")
    print("another Claude Code process is refreshing the login", file=sys.stderr)
    sys.exit(1)
if "--no-session-persistence" not in sys.argv[1:]:
    session_dir = Path(os.environ["HOME"]) / ".claude"
    session_dir.mkdir(parents=True, exist_ok=True)
    (session_dir / "session.jsonl").write_text(sys.stdin.read(), encoding="utf-8")
record = {
    "argv": sys.argv[1:],
    "cwd": os.getcwd(),
    "cwd_files": sorted(os.listdir(".")),
    "env": dict(os.environ),
    "config_dir": os.environ.get("CLAUDE_CONFIG_DIR"),
    "config_dir_files": [],
    "stdin": sys.stdin.read(),
}
if record_path:
    Path(record_path).write_text(json.dumps(record), encoding="utf-8")

if probe_name is None and record_path:
    count_path = Path(record_path).with_suffix(".calls")
    count = int(count_path.read_text(encoding="utf-8")) if count_path.exists() else 0
    count_path.write_text(str(count + 1), encoding="utf-8")

if mode == "timeout":
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)",
        ]
    )
    if record_path:
        Path(record_path).write_text(
            json.dumps({**record, "child_pid": os.getpid(), "grandchild_pid": child.pid}),
            encoding="utf-8",
        )
    time.sleep(30)
elif mode == "overlap":
    active_path = Path(os.environ["TMPDIR"]) / "active"
    if active_path.exists():
        (Path(os.environ["TMPDIR"]) / "overlap").touch()
    active_path.touch()
    try:
        time.sleep(0.15)
    finally:
        active_path.unlink(missing_ok=True)
    print(
        json.dumps(
            {
                "subtype": "success",
                "is_error": False,
                "structured_output": {"label": "ok"},
            }
        )
    )
elif mode == "nonzero":
    print("stderr-secret", file=sys.stderr)
    sys.exit(7)
elif mode == "partial_nonzero":
    print(json.dumps({"subtype": "success", "structured_output": {"label": "partial"}}))
    sys.exit(7)
elif mode == "nonzero_provider_error_max_turns":
    print(json.dumps({"is_error": True, "subtype": "error_max_turns"}))
    sys.exit(7)
elif mode == "nonzero_provider_error_max_budget_usd":
    print(json.dumps({"is_error": True, "subtype": "error_max_budget_usd"}))
    sys.exit(7)
elif mode == "nonzero_provider_error_max_structured_output_retries":
    print(json.dumps({"is_error": True, "subtype": "error_max_structured_output_retries"}))
    sys.exit(7)
elif mode == "nonzero_provider_error_unknown":
    print(json.dumps({"is_error": True, "subtype": "provider_secret_text"}))
    print("stderr-secret", file=sys.stderr)
    sys.exit(7)
elif mode == "unknown_option":
    print("error: unknown option '--restricted'", file=sys.stderr)
    sys.exit(2)
elif mode == "huge_output":
    sys.stdout.buffer.write(b"x" * (8 * 1024 * 1024 + 1))
    sys.stdout.flush()
elif mode == "huge_output_wait":
    sys.stdout.buffer.write(b"x" * (8 * 1024 * 1024 + 1))
    sys.stdout.flush()
    time.sleep(30)
elif mode == "invalid_json":
    print("not-json")
elif mode == "non_object":
    print("[]")
elif mode == "structured_non_object":
    print(json.dumps({"structured_output": []}))
elif mode == "nonterminal":
    print(
        json.dumps(
            {
                "subtype": "tool_use",
                "is_error": False,
                "structured_output": {"label": "ok"},
            }
        )
    )
elif mode == "schema_invalid":
    print(json.dumps({"structured_output": {"label": 7}, "total_cost_usd": 0.01}))
elif mode == "refusal":
    print(
        json.dumps(
            {"is_error": True, "stop_reason": "refusal", "result": "private refusal text"}
        )
    )
elif mode == "provider_error":
    print(
        json.dumps(
            {
                "is_error": True,
                "subtype": "success",
                "stop_reason": "api_error",
                "api_error_status": 429,
            }
        )
    )
elif mode == "provider_error_5xx":
    print(
        json.dumps(
            {
                "is_error": True,
                "subtype": "success",
                "stop_reason": "api_error",
                "api_error_status": 503,
            }
        )
    )
elif mode == "provider_error_408":
    print(
        json.dumps(
            {
                "is_error": True,
                "subtype": "success",
                "stop_reason": "api_error",
                "api_error_status": 408,
            }
        )
    )
elif mode == "fatal_provider_error":
    print(
        json.dumps(
            {
                "is_error": True,
                "subtype": "success",
                "stop_reason": "api_error",
                "api_error_status": 401,
            }
        )
    )
elif mode == "provider_error_max_turns":
    print(json.dumps({"is_error": True, "subtype": "error_max_turns"}))
elif mode == "provider_error_unknown":
    print(json.dumps({"is_error": True, "subtype": "other"}))
else:
    print(
        json.dumps(
            {
                "subtype": "success",
                "is_error": False,
                "structured_output": {"label": "ok"},
                "total_cost_usd": 0.0123,
            }
        )
    )
"""


class _Source:
    def extract(
        self,
        query: str,
        config: BigQueryProfile,
        *,
        query_tags: dict[str, str] | None = None,
    ) -> Any:
        del query, config, query_tags
        yield {"id": 1, "name": "Ada"}


class _Destination:
    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def load(
        self,
        records: list[dict[str, Any]],
        config: DestinationConfig,
        sync_options: SyncOptions,
    ) -> SyncResult:
        del config, sync_options
        self.records.extend(records)
        return SyncResult(success=len(records))


def _binary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str = "success"
) -> tuple[str, Path]:
    path = tmp_path / "claude"
    fake_claude = FAKE_CLAUDE.replace("#!/usr/bin/env python3", f"#!{sys.executable}")
    fake_claude = fake_claude.replace("__FAKE_CLAUDE_MODE__", mode)
    path.write_text(fake_claude, encoding="utf-8")
    path.chmod(0o755)
    record = tmp_path / "record.json"
    (tmp_path / "fake-home").mkdir()
    monkeypatch.setenv("HOME", str(tmp_path / "fake-home"))
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    return str(path), record


def _config(binary: str, **overrides: Any) -> Any:
    from drt.config.ai import AiConfig

    values: dict[str, Any] = {
        "provider": "claude_code",
        "mode": "realtime",
        "enabled": True,
        "acknowledge_experimental": True,
        "binary": binary,
        "prompt": "classify {{ row.name }}",
        "output_schema": {
            "type": "object",
            "properties": {"label": {"type": "string"}},
            "required": ["label"],
        },
        "env_passthrough": [],
    }
    values.update(overrides)
    return AiConfig.model_validate(values)


def _request(binary: str, **options: Any) -> AiRequest:
    config = _config(binary, **options)
    return ClaudeCodeAdapter().render_request(config, "masked input")


def test_claude_code_fake_executable_asserts_argv_cwd_and_stdin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch)
    request = _request(
        binary,
        model="claude-sonnet",
        effort="low",
        max_budget_usd=0.05,
        timeout="5s",
    )

    outcome = ClaudeCodeAdapter().generate(request)

    assert outcome == AiOutcome(
        "success",
        output={"label": "ok"},
        usage=outcome.usage,
        stop_reason="end_turn",
    )
    assert outcome.usage is not None
    assert outcome.usage.total_cost_usd == pytest.approx(0.0123)
    record = json.loads(record_path.read_text(encoding="utf-8"))
    argv = record["argv"]
    assert argv[:16] == [
        "-p",
        "--setting-sources",
        "project",
        "--strict-mcp-config",
        "--disable-slash-commands",
        "--tools",
        "",
        "--no-session-persistence",
        "--max-turns",
        "3",
        "--permission-mode",
        "dontAsk",
        "--output-format",
        "json",
        "--json-schema",
        argv[15],
    ]
    assert ["--model", "claude-sonnet"] == argv[16:18]
    assert "--effort" in argv and "low" in argv
    assert "--max-budget-usd" in argv and "0.05" in argv
    assert "--bare" not in argv
    assert "--allowedTools" not in argv
    assert "--restricted" not in argv
    assert "--safe-mode" not in argv
    assert "--permission-prompts" not in argv
    assert "--settings" not in argv
    assert "--mcp-config" not in argv
    assert record["stdin"] == "masked input"
    assert record["cwd_files"] == []
    assert Path(record["cwd"]).name.startswith("drt-claude-code-")
    assert record["env"]["CLAUDE_CODE_SKIP_PROMPT_HISTORY"] == "1"
    assert "CLAUDE_CONFIG_DIR" not in record["env"]
    assert record["config_dir"] is None
    assert list((tmp_path / "fake-home").rglob("*")) == []


def test_claude_code_uses_required_flags_when_optional_flags_are_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch, "minimal_help")

    outcome = ClaudeCodeAdapter().generate(_request(binary))

    assert outcome.kind == "success"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    assert record["cwd_files"] == []
    assert "CLAUDE_CONFIG_DIR" not in record["env"]
    assert "--setting-sources" in record["argv"]
    assert "--max-turns" in record["argv"]
    assert "--model" not in record["argv"]


@pytest.mark.parametrize(
    ("options", "flag"),
    [
        ({"model": "claude-sonnet"}, "--model"),
        ({"effort": "low"}, "--effort"),
        ({"max_budget_usd": 0.05}, "--max-budget-usd"),
    ],
)
def test_claude_code_rejects_configured_options_the_binary_lacks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, options: dict[str, Any], flag: str
) -> None:
    """Dropping one silently would run without the requested model or spend limit."""
    binary, record_path = _binary(tmp_path, monkeypatch, "minimal_help")

    with pytest.raises(RuntimeError, match=f"does not support {flag}"):
        ClaudeCodeAdapter().ensure_available(_config(binary, **options))
    with pytest.raises(RuntimeError, match=f"does not support {flag}"):
        ClaudeCodeAdapter().generate(_request(binary, **options))

    assert not record_path.exists()


@pytest.mark.parametrize(
    ("mode", "kind", "category"),
    [
        ("invalid_json", "invalid_output", "invalid_json"),
        ("schema_invalid", "invalid_output", "invalid_output"),
        ("nonterminal", "invalid_output", "invalid_output"),
        ("refusal", "refusal", "refusal"),
        ("provider_error", "retryable", "provider_error"),
        ("nonzero", "delivery_unknown", "process_exit"),
        ("partial_nonzero", "delivery_unknown", "process_exit"),
        ("nonzero_provider_error_max_turns", "delivery_unknown", "error_max_turns"),
        ("nonzero_provider_error_max_budget_usd", "delivery_unknown", "error_max_budget_usd"),
        (
            "nonzero_provider_error_max_structured_output_retries",
            "delivery_unknown",
            "error_max_structured_output_retries",
        ),
        ("nonzero_provider_error_unknown", "delivery_unknown", "process_exit"),
    ],
)
def test_claude_code_fake_failures_are_content_free(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    kind: str,
    category: str,
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, mode)
    outcome = ClaudeCodeAdapter().generate(_request(binary))
    assert outcome.kind == kind
    assert outcome.error_category == category
    assert "private" not in repr(outcome)
    assert "stderr-secret" not in repr(outcome)


@pytest.mark.parametrize("mode", ["provider_error_408", "provider_error_5xx"])
def test_claude_code_post_launch_5xx_is_not_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch, mode)
    from drt.engine.sync import _generate_ai_with_policy

    retry = RetryConfig(max_attempts=3, initial_backoff=0, max_backoff=0)

    class _Limiter:
        def acquire(self) -> None:
            pass

    outcome = _generate_ai_with_policy(
        ClaudeCodeAdapter(),
        _request(binary),
        retry,
        _Limiter(),
    )

    assert outcome.kind == "delivery_unknown"
    assert outcome.error_category == "provider_error"
    assert outcome.attempts == 1
    assert record_path.with_suffix(".calls").read_text(encoding="utf-8") == "1"


def test_claude_code_post_launch_unknown_option_is_delivery_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "unknown_option")
    outcome = ClaudeCodeAdapter().generate(_request(binary))

    assert outcome == AiOutcome("delivery_unknown", error_category="process_exit")


def test_claude_code_unknown_max_turns_is_fatal_before_model_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch, "unknown_max_turns")
    adapter = ClaudeCodeAdapter()

    with pytest.raises(AiProviderError) as error:
        adapter.generate(_request(binary))

    assert error.value.request_sent is False
    assert adapter.classify_error(error.value, request_sent=False) == "fatal"
    assert not record_path.exists()


def test_claude_code_binary_without_session_flag_is_rejected_before_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch, "old_no_session")
    with pytest.raises(RuntimeError, match="claude binary too old: upgrade"):
        ClaudeCodeAdapter().generate(_request(binary))
    assert not record_path.exists()
    assert list((tmp_path / "fake-home").rglob("*")) == []


def test_claude_code_old_binary_is_rejected_before_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "old_version")
    with pytest.raises(RuntimeError, match="binary too old: upgrade"):
        ClaudeCodeAdapter().ensure_available(_config(binary))


def test_claude_code_stdout_cap_is_invalid_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "huge_output")
    outcome = ClaudeCodeAdapter().generate(_request(binary))
    assert outcome.kind == "invalid_output"
    assert outcome.error_category == "output_too_large"


def test_claude_code_stdout_cap_kills_a_still_running_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch, "huge_output_wait")
    outcome = ClaudeCodeAdapter().generate(_request(binary))
    assert outcome == AiOutcome("invalid_output", error_category="output_too_large")
    assert json.loads(record_path.read_text(encoding="utf-8"))["argv"]


def test_claude_code_bounded_reader_kills_after_stdout_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import drt.ai.providers.claude_code as provider

    class _Process:
        args = ["fake-claude"]

        def __init__(self) -> None:
            self.stdin = io.BytesIO()
            self.stdout = io.BytesIO(b"x" * (provider.MAX_STDOUT_BYTES + 1))
            self.stderr = io.BytesIO()
            self.killed = False

        def poll(self) -> int | None:
            return 0 if self.killed else None

    process = _Process()
    monkeypatch.setattr(
        provider, "_kill_process_group", lambda child: setattr(child, "killed", True)
    )
    result = provider._communicate_bounded(process, b"prompt", 1)
    assert result.stdout_exceeded is True
    assert process.killed is True


def test_claude_code_bounded_writer_handles_close_failure() -> None:
    import drt.ai.providers.claude_code as provider

    class _Input:
        def write(self, prompt: bytes) -> None:
            del prompt
            raise BrokenPipeError

        def close(self) -> None:
            raise OSError("already closed")

    class _Process:
        args = ["fake-claude"]
        stdin = _Input()
        stdout = io.BytesIO()
        stderr = io.BytesIO()

        @staticmethod
        def poll() -> int:
            return 0

    result = provider._communicate_bounded(_Process(), b"prompt", 1)
    assert result.write_failed is True


def test_claude_code_closed_stdin_is_delivery_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "close_stdin")
    request = _request(binary)
    request = AiRequest(
        request.model,
        "x" * (1024 * 1024),
        request.output_schema,
        provider_options=request.provider_options,
    )
    outcome = ClaudeCodeAdapter().generate(request)
    assert outcome == AiOutcome("delivery_unknown", error_category="io_failure")


def test_claude_code_generic_error_is_not_a_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "fatal_provider_error")
    with pytest.raises(AiProviderError) as error:
        ClaudeCodeAdapter().generate(_request(binary))
    assert "fatal provider error" in str(error.value)


def test_claude_code_missing_binary_is_rejected_during_preflight(tmp_path: Path) -> None:
    request = _request(str(tmp_path / "does-not-exist"))
    with pytest.raises(RuntimeError, match="Unable to verify Claude Code version"):
        ClaudeCodeAdapter().generate(request)


def test_claude_code_version_probe_failures_are_safe(tmp_path: Path) -> None:
    adapter = ClaudeCodeAdapter()
    with pytest.raises(RuntimeError, match="Unable to verify Claude Code version"):
        adapter.ensure_available(_config(str(tmp_path / "missing-claude")))

    binary = tmp_path / "invalid-version"
    binary.write_text("#!/bin/sh\necho not-a-version\n", encoding="utf-8")
    binary.chmod(0o755)
    with pytest.raises(RuntimeError, match="Unable to verify Claude Code version"):
        adapter.ensure_available(_config(str(binary)))


def test_claude_code_kill_group_falls_back_when_wait_races(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import drt.ai.providers.claude_code as provider

    class _Process:
        pid = 123
        args = ["fake-claude"]

        def __init__(self) -> None:
            self.wait_calls = 0
            self.kill_calls = 0

        def wait(self, timeout: float) -> None:
            del timeout
            self.wait_calls += 1
            raise provider.subprocess.TimeoutExpired(self.args, 1)

        def kill(self) -> None:
            self.kill_calls += 1
            raise OSError("already gone")

    process = _Process()
    monkeypatch.setattr(provider.os, "killpg", lambda *_: (_ for _ in ()).throw(OSError()))
    provider._kill_process_group(process)
    assert process.wait_calls == 2
    assert process.kill_calls == 1


def test_claude_code_timeout_kills_the_process_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch, "timeout")
    outcome = ClaudeCodeAdapter().generate(_request(binary, timeout="1s"))
    assert outcome.kind == "delivery_unknown"
    assert outcome.error_category == "timeout"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    for pid_name in ("child_pid", "grandchild_pid"):
        pid = record[pid_name]
        for _ in range(20):
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.05)
        else:
            pytest.fail(f"timeout left the fake Claude {pid_name} alive")


def _wait_for_fake_pids(record_path: Path) -> list[int]:
    for _ in range(200):
        try:
            record = json.loads(record_path.read_text(encoding="utf-8"))
            return [record["child_pid"], record["grandchild_pid"]]
        except (FileNotFoundError, json.JSONDecodeError, KeyError):
            time.sleep(0.05)
    raise AssertionError("the fake claude never started")


def _assert_gone(pids: list[int]) -> None:
    for pid in pids:
        for _ in range(60):
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.05)
        else:
            os.kill(pid, signal.SIGKILL)
            pytest.fail(f"fake claude process {pid} outlived the call")


def test_claude_code_cancel_kills_the_running_process_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch, "timeout")
    adapter = ClaudeCodeAdapter()
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(adapter.generate, _request(binary, timeout="60s"))
        pids = _wait_for_fake_pids(record_path)
        adapter.cancel()
        adapter.cancel()  # idempotent
        outcome = future.result(timeout=10)
    assert outcome.kind == "delivery_unknown"
    _assert_gone(pids)


def test_claude_code_keyboard_interrupt_leaves_no_process_and_starts_no_more(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine.sync import _execute_ai_batch

    binary, record_path = _binary(tmp_path, monkeypatch, "timeout")
    pids: list[int] = []

    def interrupt_once_running() -> None:
        pids.extend(_wait_for_fake_pids(record_path))
        os.kill(os.getpid(), signal.SIGINT)

    interrupter = threading.Thread(target=interrupt_once_running, daemon=True)
    # Tests of the graceful-shutdown handler can leave their own SIGINT handler behind.
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    interrupter.start()
    try:
        with pytest.raises(KeyboardInterrupt):
            _execute_ai_batch(
                [{"name": "Ada"}, {"name": "Grace"}, {"name": "Lin"}],
                _config(binary, timeout="60s"),
                ClaudeCodeAdapter(),
                SyncOptions(),
            )
    finally:
        signal.signal(signal.SIGINT, previous)
    interrupter.join(timeout=5)
    _assert_gone(pids)
    time.sleep(1)  # long enough for a leftover worker to launch the next row
    assert record_path.with_suffix(".calls").read_text(encoding="utf-8") == "1"


def test_claude_code_shutdown_while_queued_cancels_without_starting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import drt.ai.providers.claude_code as provider

    binary, record_path = _binary(tmp_path, monkeypatch)
    shutdown = threading.Event()
    provider._CLAUDE_CODE_PROCESS_LIMIT.acquire()
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(
                ClaudeCodeAdapter().generate_with_shutdown, _request(binary), shutdown
            )
            time.sleep(0.3)
            assert not future.done()
            shutdown.set()
            outcome = future.result(timeout=10)
    finally:
        provider._CLAUDE_CODE_PROCESS_LIMIT.release()
    assert outcome.error_category == "cancelled"
    assert not record_path.with_suffix(".calls").exists()


def test_claude_code_shutdown_keeps_the_running_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine.sync import _execute_ai_batch

    binary, _ = _binary(tmp_path, monkeypatch, "overlap")
    shutdown = threading.Event()

    def stop_once_running() -> None:
        for _ in range(400):
            if (tmp_path / "active").exists():
                break
            time.sleep(0.01)
        shutdown.set()

    stopper = threading.Thread(target=stop_once_running, daemon=True)
    stopper.start()
    successes, failures, cancelled = _execute_ai_batch(
        [{"name": "Ada"}, {"name": "Grace"}, {"name": "Lin"}],
        _config(binary, concurrency=2),
        ClaudeCodeAdapter(),
        SyncOptions(),
        shutdown_event=shutdown,
    )
    stopper.join(timeout=5)
    assert len(successes) == 1
    assert failures == []
    assert len(cancelled) == 2


def test_claude_code_engine_bound_is_one_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "overlap")
    overlap = tmp_path / "overlap"
    config = _config(binary)
    from drt.engine.sync import _execute_ai_batch

    successes, failures, cancelled = _execute_ai_batch(
        [{"name": "Ada"}, {"name": "Grace"}],
        config,
        ClaudeCodeAdapter(),
        SyncOptions(),
    )
    assert len(successes) == 2
    assert failures == []
    assert cancelled == []
    assert not overlap.exists()


def test_claude_code_process_bound_is_global_across_syncs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "overlap")
    overlap = tmp_path / "overlap"
    request = _request(binary)

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(ClaudeCodeAdapter().generate, [request, request]))

    assert [outcome.kind for outcome in outcomes] == ["success", "success"]
    assert not overlap.exists()


@pytest.mark.parametrize("switch", ["environment", "config"])
def test_claude_code_queued_launch_rechecks_kill_switch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, switch: str
) -> None:
    import drt.ai.providers.claude_code as provider

    binary, record_path = _binary(tmp_path, monkeypatch)
    adapter = ClaudeCodeAdapter()
    request = _request(binary)
    entered_preflight = threading.Event()
    original_version_check = adapter._ensure_binary_version

    def version_check(binary_name: str, extra_names: list[str] | None = None) -> None:
        original_version_check(binary_name, extra_names)
        entered_preflight.set()

    monkeypatch.setattr(adapter, "_ensure_binary_version", version_check)
    provider._CLAUDE_CODE_PROCESS_LIMIT.acquire()
    released = False
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(adapter.generate, request)
            assert entered_preflight.wait(5)
            if switch == "environment":
                monkeypatch.setenv("DRT_DISABLE_CLAUDE_CODE_PROVIDER", "1")
                match = "DRT_DISABLE_CLAUDE_CODE_PROVIDER"
            else:
                request.provider_options["enabled"] = False
                match = "sync.ai.enabled"
            provider._CLAUDE_CODE_PROCESS_LIMIT.release()
            released = True
            with pytest.raises(RuntimeError, match=match):
                future.result()
    finally:
        # The test releases the permit before waiting for the worker; this is
        # only a safety net if a future assertion fails.
        if not released:
            provider._CLAUDE_CODE_PROCESS_LIMIT.release()

    assert not record_path.exists()


def test_claude_code_config_acknowledgement_and_kill_switches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch)
    from drt.config.ai import AiConfig

    for field in ("enabled", "acknowledge_experimental"):
        values = {
            "provider": "claude_code",
            "binary": binary,
            "prompt": "x",
            "output_schema": {"type": "object"},
            "enabled": True,
            "acknowledge_experimental": True,
        }
        values[field] = False
        with pytest.raises(ValueError, match=field):
            AiConfig.model_validate(values)

    adapter = ClaudeCodeAdapter()
    adapter.ensure_available(_config(binary))
    disabled_config = _config(binary)
    disabled_config.enabled = False
    with pytest.raises(RuntimeError, match="sync.ai.enabled"):
        adapter.ensure_available(disabled_config)
    monkeypatch.setenv("DRT_DISABLE_CLAUDE_CODE_PROVIDER", "1")
    with pytest.raises(RuntimeError, match="DRT_DISABLE_CLAUDE_CODE_PROVIDER"):
        adapter.ensure_available(_config(binary))


def test_claude_code_config_validators_cover_provider_boundaries(
    tmp_path: Path,
) -> None:
    from drt.config.ai import AiConfig

    with pytest.raises(ValueError, match="valid environment variable names"):
        _config(str(tmp_path / "claude"), env_passthrough=["NOT-A-NAME"])
    for name in (
        "API_KEY",
        "ACCESS_TOKEN",
        "DB_PASSWORD",
        "SERVICE_CREDENTIAL",
        "AUTH_HEADER",
        "ANTHROPIC_AUTH_TOKEN",
        "AWS_REGION",
        "OPENAI_API_KEY",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "DRT_SECRETS_KEY",
    ):
        with pytest.raises(ValueError, match="credential-like"):
            _config(str(tmp_path / "claude"), env_passthrough=[name])
    with pytest.raises(ValueError, match="safe allowlist"):
        _config(str(tmp_path / "claude"), env_passthrough=["UNRELATED_SETTING"])
    with pytest.raises(ValueError, match="must not contain duplicate"):
        _config(str(tmp_path / "claude"), env_passthrough=["DUPLICATE", "DUPLICATE"])
    oauth_config = _config(str(tmp_path / "claude"), env_passthrough=["CLAUDE_CODE_OAUTH_TOKEN"])
    assert oauth_config.concurrency == 1
    with pytest.raises(ValueError, match="at most 4"):
        _config(str(tmp_path / "claude"), concurrency=5)
    with pytest.raises(ValueError, match="credential-like"):
        _config(str(tmp_path / "claude"), env_passthrough=["ANTHROPIC_API_KEY"])
    with pytest.raises(ValueError, match="sync.ai.timeout"):
        _config(str(tmp_path / "claude"), timeout="999999999999999999999999999999999s")
    with pytest.raises(ValueError, match="binary is required"):
        AiConfig.model_validate(
            {
                "provider": "claude_code",
                "enabled": True,
                "acknowledge_experimental": True,
                "prompt": "x",
                "output_schema": {"type": "object"},
            }
        )
    with pytest.raises(ValueError, match="model is required"):
        AiConfig.model_validate(
            {"provider": "anthropic", "prompt": "x", "output_schema": {"type": "object"}}
        )
    with pytest.raises(ValueError, match="only valid when provider"):
        AiConfig.model_validate(
            {
                "provider": "anthropic",
                "model": "model",
                "binary": "claude",
                "prompt": "x",
                "output_schema": {"type": "object"},
            }
        )
    for field in ("auth", "prompt_cache", "max_output_tokens"):
        with pytest.raises(ValueError, match="only valid when provider"):
            _config(
                str(tmp_path / "claude"),
                **{field: ({"api_key_env": "KEY"} if field == "auth" else True)},
            )


def test_forced_exit_kills_a_hung_claude(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The watchdog uses os._exit, which skips every finally block."""
    from drt.cli.commands import run as run_command

    binary, record_path = _binary(tmp_path, monkeypatch, "timeout")
    exit_codes: list[int] = []
    monkeypatch.setattr(run_command.os, "_exit", exit_codes.append)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(ClaudeCodeAdapter().generate, _request(binary, timeout="60s"))
        pids = _wait_for_fake_pids(record_path)
        run_command._force_exit(signal.SIGTERM)
        assert future.result(timeout=10).kind == "delivery_unknown"
    _assert_gone(pids)
    assert exit_codes == [143]


@pytest.mark.parametrize("owned", [True, False])
def test_failed_batch_cancels_only_an_owned_client(owned: bool) -> None:
    from drt.engine.sync import _execute_ai_batch

    cancels: list[None] = []

    class _Refusing(FakeAiClient):
        def cancel(self) -> None:
            cancels.append(None)

    _execute_ai_batch(
        [{"name": "Ada"}],
        _config("claude"),
        _Refusing(outcome=AiOutcome("refusal")),
        SyncOptions(on_error="fail"),
        cancel_in_flight=owned,
    )
    assert len(cancels) == (1 if owned else 0)


@pytest.mark.parametrize("shared", [True, False])
def test_run_cleanup_cancels_only_a_client_the_run_created(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shared: bool
) -> None:
    """Another sync may be using a client that the caller passed in."""
    cancels: list[ClaudeCodeAdapter] = []

    class _Counting(ClaudeCodeAdapter):
        def cancel(self) -> None:
            cancels.append(self)
            super().cancel()

    binary, _ = _binary(tmp_path, monkeypatch)
    sync = SyncConfig.model_validate(
        {
            "name": "claude-owner",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "batch_size": 1,
                "ai": {
                    "provider": "claude_code",
                    "enabled": True,
                    "acknowledge_experimental": True,
                    "binary": binary,
                    "prompt": "{{ row.name }}",
                    "output_schema": {"type": "object"},
                },
            },
        }
    )
    monkeypatch.setattr("drt.engine.sync.get_ai_client", lambda _config: _Counting())
    result = run_sync(
        sync,
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        ai_client=_Counting() if shared else None,
        allow_ai_execution=True,
    )
    assert result.failed == 0
    assert len(cancels) == (0 if shared else 1)


def test_claude_code_kill_switch_uses_normal_sync_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch)
    sync = SyncConfig.model_validate(
        {
            "name": "claude-cleanup",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "batch_size": 1,
                "ai": {
                    "provider": "claude_code",
                    "enabled": True,
                    "acknowledge_experimental": True,
                    "binary": binary,
                    "prompt": "{{ row.name }}",
                    "output_schema": {"type": "object"},
                },
            },
        }
    )
    observer = MagicMock()
    history = MagicMock()
    monkeypatch.setenv("DRT_DISABLE_CLAUDE_CODE_PROVIDER", "1")

    with pytest.raises(RuntimeError, match="DRT_DISABLE_CLAUDE_CODE_PROVIDER"):
        run_sync(
            sync,
            _Source(),
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            observer=observer,
            history_manager=history,
            ai_client=ClaudeCodeAdapter(),
            allow_ai_execution=True,
        )

    observer.on_sync_started.assert_called_once()
    observer.on_sync_ended.assert_called_once_with("claude-cleanup")
    history.append.assert_called_once()


def test_claude_code_generate_honors_kill_switch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch)
    monkeypatch.setenv("DRT_DISABLE_CLAUDE_CODE_PROVIDER", "1")
    with pytest.raises(RuntimeError, match="DRT_DISABLE_CLAUDE_CODE_PROVIDER"):
        ClaudeCodeAdapter().generate(_request(binary))


def test_claude_code_communicate_and_workspace_failures_are_safe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import drt.ai.providers.claude_code as provider

    binary, _ = _binary(tmp_path, monkeypatch)

    def fail_communicate(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise OSError("pipe failure")

    monkeypatch.setattr(provider, "_communicate_bounded", fail_communicate)
    outcome = ClaudeCodeAdapter().generate(_request(binary))
    assert outcome == AiOutcome("delivery_unknown", error_category="io_failure")

    def fail_tempdir(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise OSError("workspace failure")

    monkeypatch.setattr(provider.tempfile, "TemporaryDirectory", fail_tempdir)
    outcome = ClaudeCodeAdapter().generate(_request(binary))
    assert outcome == AiOutcome("retryable", error_category="launch_failure")


def test_claude_code_cleanup_after_success_is_swallowed_without_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import drt.ai.providers.claude_code as provider
    from drt.engine.sync import _generate_ai_with_policy

    binary, record_path = _binary(tmp_path, monkeypatch)
    original_tempdir = provider.tempfile.TemporaryDirectory

    class _CleanupFails:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self._delegate = original_tempdir(*args, **kwargs)

        def __enter__(self) -> str:
            return self._delegate.__enter__()

        def __exit__(self, *exc_info: Any) -> None:
            self._delegate.__exit__(*exc_info)
            raise OSError("workspace cleanup failure")

    monkeypatch.setattr(provider.tempfile, "TemporaryDirectory", _CleanupFails)

    class _Limiter:
        def acquire(self) -> None:
            pass

    outcome = _generate_ai_with_policy(
        ClaudeCodeAdapter(),
        _request(binary),
        RetryConfig(max_attempts=3, initial_backoff=0, max_backoff=0),
        _Limiter(),
    )

    assert outcome.kind == "success"
    assert outcome.attempts == 1
    assert record_path.with_suffix(".calls").read_text(encoding="utf-8") == "1"
    assert "temporary workspace cleanup failed" in caplog.text


def test_claude_code_warning_is_emitted_once_at_run_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch)
    sync = SyncConfig.model_validate(
        {
            "name": "claude-enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "batch_size": 1,
                "ai": {
                    "provider": "claude_code",
                    "enabled": True,
                    "acknowledge_experimental": True,
                    "binary": binary,
                    "prompt": "{{ row.name }}",
                    "output_schema": {
                        "type": "object",
                        "properties": {"label": {"type": "string"}},
                        "required": ["label"],
                    },
                },
            },
        }
    )
    observer = MagicMock()
    run_sync(
        sync,
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        observer=observer,
        ai_client=ClaudeCodeAdapter(),
        allow_ai_execution=True,
    )
    warnings = [call.args[1] for call in observer.on_warning.call_args_list]
    assert [warning for warning in warnings if "claude_code" in warning] == [
        "AI provider 'claude_code' is experimental: drt runs the user's installed Claude Code "
        "binary with the user's own authentication and does not handle credentials."
    ]


def test_claude_code_child_environment_is_allowlisted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch)
    monkeypatch.setenv("HUBSPOT_TOKEN", "unrelated-secret")
    monkeypatch.setenv("DB_PASSWORD", "another-secret")
    monkeypatch.setenv("MY_CLAUDE_ENDPOINT", "explicit-value")
    monkeypatch.setenv("LC_ALL", "C")
    monkeypatch.setenv("LC_TIME", "C")
    monkeypatch.setenv("LC_SECRET", "locale-secret")
    monkeypatch.setenv("XDG_CONFIG_HOME", "xdg-secret")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "parent-config"))
    fake_env = ["MY_CLAUDE_ENDPOINT"]
    outcome = ClaudeCodeAdapter().generate(_request(binary, env_passthrough=fake_env))
    assert outcome.kind == "success"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    assert "HUBSPOT_TOKEN" not in record["env"]
    assert "DB_PASSWORD" not in record["env"]
    assert record["env"]["MY_CLAUDE_ENDPOINT"] == "explicit-value"
    assert record["env"]["LC_ALL"] == "C"
    assert record["env"]["LC_TIME"] == "C"
    assert "LC_SECRET" not in record["env"]
    assert "XDG_CONFIG_HOME" not in record["env"]
    assert "CLAUDE_CONFIG_DIR" not in record["env"]
    assert "PATH" in record["env"]
    assert "unrelated-secret" not in json.dumps(record["env"])


def test_claude_code_drops_credentialed_proxy_by_default_and_allows_explicit_opt_in(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch)
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HTTP_PROXY", "http://proxy-user:proxy-password@proxy.invalid:8080")
    monkeypatch.setenv("HTTPS_PROXY", "https://proxy-user:proxy-password@proxy.invalid:8443")
    monkeypatch.setenv("NO_PROXY", "example.invalid")

    assert ClaudeCodeAdapter().generate(_request(binary)).kind == "success"
    default_env = json.loads(record_path.read_text(encoding="utf-8"))["env"]
    assert "HTTP_PROXY" not in default_env
    assert "HTTPS_PROXY" not in default_env
    assert default_env["NO_PROXY"] == "example.invalid"

    monkeypatch.setenv("http_proxy", "http://proxy.invalid:8080")
    monkeypatch.setenv("https_proxy", "https://proxy.invalid:8443")
    monkeypatch.setenv("no_proxy", "lower.example.invalid")
    assert ClaudeCodeAdapter().generate(_request(binary)).kind == "success"
    lowercase_default_env = json.loads(record_path.read_text(encoding="utf-8"))["env"]
    assert lowercase_default_env["http_proxy"] == "http://proxy.invalid:8080"
    assert lowercase_default_env["https_proxy"] == "https://proxy.invalid:8443"
    assert lowercase_default_env["no_proxy"] == "lower.example.invalid"

    monkeypatch.setenv("http_proxy", "http://lower-user:lower-password@proxy.invalid:8080")
    monkeypatch.setenv("https_proxy", "https://lower-user:lower-password@proxy.invalid:8443")
    assert ClaudeCodeAdapter().generate(_request(binary)).kind == "success"
    lowercase_credentialed_env = json.loads(record_path.read_text(encoding="utf-8"))["env"]
    assert "http_proxy" not in lowercase_credentialed_env
    assert "https_proxy" not in lowercase_credentialed_env

    monkeypatch.setenv("HTTP_PROXY", "http://proxy-user:proxy-password@[::1")
    assert ClaudeCodeAdapter().generate(_request(binary)).kind == "success"
    malformed_env = json.loads(record_path.read_text(encoding="utf-8"))["env"]
    assert "HTTP_PROXY" not in malformed_env

    monkeypatch.setenv("HTTP_PROXY", "proxy-user:proxy-password@proxy.invalid:8080")
    assert ClaudeCodeAdapter().generate(_request(binary)).kind == "success"
    schemeless_credentialed_env = json.loads(record_path.read_text(encoding="utf-8"))["env"]
    assert "HTTP_PROXY" not in schemeless_credentialed_env

    monkeypatch.setenv("HTTP_PROXY", "http://proxy-user:proxy-password@proxy.invalid:8080")
    assert (
        ClaudeCodeAdapter()
        .generate(
            _request(
                binary,
                env_passthrough=["http_proxy"],
            )
        )
        .kind
        == "success"
    )
    case_mismatched_opt_in_env = json.loads(record_path.read_text(encoding="utf-8"))["env"]
    assert "HTTP_PROXY" not in case_mismatched_opt_in_env

    fake_env = [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "http_proxy",
        "https_proxy",
    ]
    assert (
        ClaudeCodeAdapter().generate(_request(binary, env_passthrough=fake_env)).kind == "success"
    )
    opted_in_env = json.loads(record_path.read_text(encoding="utf-8"))["env"]
    assert opted_in_env["HTTP_PROXY"].startswith("http://proxy-user:proxy-password@")
    assert opted_in_env["HTTPS_PROXY"].startswith("https://proxy-user:proxy-password@")
    assert opted_in_env["http_proxy"].startswith("http://lower-user:lower-password@")
    assert opted_in_env["https_proxy"].startswith("https://lower-user:lower-password@")


def test_claude_code_probes_and_call_do_not_inherit_parent_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch)
    secrets = {
        "ANTHROPIC_API_KEY": "anthropic-secret",
        "ANTHROPIC_AUTH_TOKEN": "anthropic-auth-secret",
        "AWS_SECRET_ACCESS_KEY": "aws-secret",
        "GOOGLE_APPLICATION_CREDENTIALS": "/tmp/service-account.json",
        "CLAUDE_CODE_OAUTH_TOKEN": "claude-secret",
        "DRT_SECRETS_KEY": "drt-secret",
    }
    for name, value in secrets.items():
        monkeypatch.setenv(name, value)

    outcome = ClaudeCodeAdapter().generate(_request(binary))

    assert outcome.kind == "success"
    for suffix in ("version", "help", ""):
        path = record_path.with_suffix(f".{suffix}.json" if suffix else ".json")
        environment = json.loads(path.read_text(encoding="utf-8"))["env"]
        assert not secrets.keys() & environment.keys()
        assert not set(secrets.values()) & set(environment.values())


def test_claude_code_oauth_token_passthrough_works_without_config_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch)
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "operator-oauth-token")

    outcome = ClaudeCodeAdapter().generate(
        _request(binary, env_passthrough=["CLAUDE_CODE_OAUTH_TOKEN"])
    )

    assert outcome.kind == "success"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    assert record["env"]["CLAUDE_CODE_OAUTH_TOKEN"] == "operator-oauth-token"
    assert "CLAUDE_CONFIG_DIR" not in record["env"]


def test_claude_code_login_refresh_message_is_a_dlq_row_and_not_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch, "login_refreshing")
    from drt.engine.sync import _generate_ai_with_policy

    retry = RetryConfig(max_attempts=3, initial_backoff=0, max_backoff=0)

    class _Limiter:
        def acquire(self) -> None:
            pass

    outcome = _generate_ai_with_policy(
        ClaudeCodeAdapter(),
        _request(binary),
        retry,
        _Limiter(),
    )

    assert outcome == AiOutcome(
        "delivery_unknown",
        error_category="login_refresh_conflict",
        attempts=1,
    )
    assert record_path.with_suffix(".calls").read_text(encoding="utf-8") == "1"


def test_claude_code_cache_fingerprint_excludes_forwarded_env_values(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine.sync import _ai_request_fingerprint

    binary, _ = _binary(tmp_path, monkeypatch)
    config = _config(binary, env_passthrough=["CLAUDE_CODE_OAUTH_TOKEN"])
    adapter = ClaudeCodeAdapter()

    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "first-secret")
    first = _ai_request_fingerprint(config, adapter.render_request(config, "masked input"))
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "second-secret")
    second = _ai_request_fingerprint(config, adapter.render_request(config, "masked input"))

    assert first == second


def test_claude_code_cache_fingerprint_binds_resolved_binary_and_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.ai.providers.claude_code import claude_code_runtime_fingerprint
    from drt.engine.sync import _ai_request_fingerprint

    first_dir = tmp_path / "first"
    second_dir = tmp_path / "second"
    first_dir.mkdir()
    second_dir.mkdir()
    first_binary, _ = _binary(first_dir, monkeypatch, "success")
    second_binary, _ = _binary(second_dir, monkeypatch, "old_version")
    adapter = ClaudeCodeAdapter()
    config = _config("claude")
    request = adapter.render_request(config, "masked input")

    monkeypatch.setenv("PATH", f"{first_dir}{os.pathsep}{os.environ['PATH']}")
    first_runtime = claude_code_runtime_fingerprint("claude", [])
    first = _ai_request_fingerprint(config, request)
    monkeypatch.setenv("PATH", f"{second_dir}{os.pathsep}{os.environ['PATH']}")
    second_runtime = claude_code_runtime_fingerprint("claude", [])
    second = _ai_request_fingerprint(config, request)

    assert first_binary != second_binary
    assert first_runtime == {
        "path": str(Path(first_binary).resolve()),
        "mtime_ns": Path(first_binary).stat().st_mtime_ns,
        "size": Path(first_binary).stat().st_size,
        "inode": Path(first_binary).stat().st_ino,
        "ctime_ns": Path(first_binary).stat().st_ctime_ns,
        "content_sha256": hashlib.sha256(Path(first_binary).read_bytes()).hexdigest(),
        "version": "2.1.300",
    }
    assert second_runtime == {
        "path": str(Path(second_binary).resolve()),
        "mtime_ns": Path(second_binary).stat().st_mtime_ns,
        "size": Path(second_binary).stat().st_size,
        "inode": Path(second_binary).stat().st_ino,
        "ctime_ns": Path(second_binary).stat().st_ctime_ns,
        "content_sha256": hashlib.sha256(Path(second_binary).read_bytes()).hexdigest(),
        "version": "2.1.258",
    }
    assert first != second


def test_claude_code_version_probe_reprobes_rewritten_binary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.ai.providers.claude_code import claude_code_runtime_fingerprint

    binary, record_path = _binary(tmp_path, monkeypatch, "old_version")
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "operator-secret")
    first = claude_code_runtime_fingerprint("claude", ["CLAUDE_CODE_OAUTH_TOKEN"])
    first_stat = Path(binary).stat()

    rewritten = FAKE_CLAUDE.replace("#!/usr/bin/env python3", f"#!{sys.executable}")
    rewritten = rewritten.replace("__FAKE_CLAUDE_MODE__", "success")
    Path(binary).write_text(rewritten, encoding="utf-8")
    Path(binary).chmod(0o755)
    rewritten_stat = Path(binary).stat()
    if rewritten_stat.st_mtime_ns <= first_stat.st_mtime_ns:
        os.utime(
            binary,
            ns=(rewritten_stat.st_atime_ns, first_stat.st_mtime_ns + 1),
        )

    second = claude_code_runtime_fingerprint("claude", ["CLAUDE_CODE_OAUTH_TOKEN"])

    assert first["version"] == "2.1.258"
    assert second["version"] == "2.1.300"
    version_env = json.loads(record_path.with_suffix(".version.json").read_text(encoding="utf-8"))[
        "env"
    ]
    assert "CLAUDE_CODE_OAUTH_TOKEN" not in version_env


def test_claude_code_fingerprint_changes_when_same_version_binary_is_replaced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.ai.providers.claude_code import claude_code_runtime_fingerprint

    binary, _ = _binary(tmp_path, monkeypatch, "success")
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    first = claude_code_runtime_fingerprint("claude", [])
    first_stat = Path(binary).stat()

    replacement = FAKE_CLAUDE.replace("#!/usr/bin/env python3", f"#!{sys.executable}")
    replacement = replacement.replace("__FAKE_CLAUDE_MODE__", "invalid_json")
    Path(binary).write_text(replacement, encoding="utf-8")
    Path(binary).chmod(0o755)
    replacement_stat = Path(binary).stat()
    if (replacement_stat.st_mtime_ns, replacement_stat.st_size) == (
        first_stat.st_mtime_ns,
        first_stat.st_size,
    ):
        os.utime(binary, ns=(replacement_stat.st_atime_ns, first_stat.st_mtime_ns + 1))

    second = claude_code_runtime_fingerprint("claude", [])

    assert first["path"] == second["path"] == str(Path(binary).resolve())
    assert first["version"] == second["version"] == "2.1.300"
    assert first != second


def test_claude_code_fingerprint_hashes_same_size_replacement_with_restored_mtime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.ai.providers.claude_code import claude_code_runtime_fingerprint

    binary, _ = _binary(tmp_path, monkeypatch, "success")
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    path = Path(binary)
    first = claude_code_runtime_fingerprint("claude", [])
    first_stat = path.stat()

    original = path.read_bytes()
    replacement = original.replace(b'mode = "success"', b'mode = "changed"', 1)
    assert len(replacement) == len(original)
    assert replacement != original
    path.write_bytes(replacement)
    path.chmod(0o755)
    replacement_stat = path.stat()
    os.utime(path, ns=(replacement_stat.st_atime_ns, first_stat.st_mtime_ns))
    second_stat = path.stat()

    assert second_stat.st_mtime_ns == first_stat.st_mtime_ns
    assert second_stat.st_size == first_stat.st_size
    assert second_stat.st_ino == first_stat.st_ino
    assert second_stat.st_ctime_ns != first_stat.st_ctime_ns

    second = claude_code_runtime_fingerprint("claude", [])

    assert first["version"] == second["version"] == "2.1.300"
    assert first["content_sha256"] == hashlib.sha256(original).hexdigest()
    assert second["content_sha256"] == hashlib.sha256(replacement).hexdigest()
    assert first["content_sha256"] != second["content_sha256"]
    assert first != second


def test_claude_code_fingerprint_falls_back_for_large_binary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import drt.ai.providers.claude_code as provider

    binary, _ = _binary(tmp_path, monkeypatch, "success")
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(provider, "MAX_CLAUDE_CODE_EXECUTABLE_HASH_BYTES", 1)

    runtime = provider.claude_code_runtime_fingerprint("claude", [])

    assert runtime["content_sha256"] is None
    assert runtime["inode"] == Path(binary).stat().st_ino
    assert runtime["ctime_ns"] == Path(binary).stat().st_ctime_ns
    assert "content-hash limit" in caplog.text


def test_claude_code_reverifies_replaced_binary_before_second_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "success")
    adapter = ClaudeCodeAdapter()
    request = _request(binary)

    assert adapter.generate(request).kind == "success"
    first_stat = Path(binary).stat()

    replacement = FAKE_CLAUDE.replace("#!/usr/bin/env python3", f"#!{sys.executable}")
    replacement = replacement.replace("__FAKE_CLAUDE_MODE__", "old_no_session")
    Path(binary).write_text(replacement, encoding="utf-8")
    Path(binary).chmod(0o755)
    replacement_stat = Path(binary).stat()
    if (replacement_stat.st_mtime_ns, replacement_stat.st_size) == (
        first_stat.st_mtime_ns,
        first_stat.st_size,
    ):
        os.utime(binary, ns=(replacement_stat.st_atime_ns, first_stat.st_mtime_ns + 1))

    with pytest.raises(RuntimeError, match="does not document all required"):
        adapter.generate(request)


def test_claude_code_does_not_cache_when_binary_is_replaced_during_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    binary, record_path = _binary(tmp_path, monkeypatch)
    sync = SyncConfig.model_validate(
        {
            "name": "claude-cache",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "batch_size": 1,
                "ai": {
                    "provider": "claude_code",
                    "enabled": True,
                    "acknowledge_experimental": True,
                    "binary": binary,
                    "prompt": "{{ row.name }}",
                    "key": "id",
                    "skip_unchanged": True,
                    "output_schema": {
                        "type": "object",
                        "properties": {"label": {"type": "string"}},
                        "required": ["label"],
                    },
                },
            },
        }
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")

    first = run_sync(
        sync,
        _Source(),
        _Destination(),
        profile,
        tmp_path,
        ai_client=ClaudeCodeAdapter(),
        allow_ai_execution=True,
    )
    assert first.success == 1
    cache_path = tmp_path / ".drt/state/ai/claude-cache.json"
    saved_after_first = json.loads(cache_path.read_text())

    served_binary = FAKE_CLAUDE.replace("#!/usr/bin/env python3", f"#!{sys.executable}")
    served_binary = served_binary.replace("__FAKE_CLAUDE_MODE__", "success") + "\n# served\n"
    replacement_path = tmp_path / "replacement-claude"
    replacement_path.write_text(served_binary, encoding="utf-8")
    launch_binary = FAKE_CLAUDE.replace("#!/usr/bin/env python3", f"#!{sys.executable}")
    launch_binary = launch_binary.replace("__FAKE_CLAUDE_MODE__", "replace_after_launch")
    swapped = False
    from drt.ai.providers.claude_code import claude_code_runtime_fingerprint

    def probe_then_swap(binary_name: str, extra_names: list[str]) -> dict[str, Any]:
        nonlocal swapped
        runtime = claude_code_runtime_fingerprint(binary_name, extra_names)
        if not swapped:
            Path(binary).write_text(launch_binary, encoding="utf-8")
            Path(binary).chmod(0o755)
            swapped = True
        return runtime

    monkeypatch.setattr("drt.engine.sync.claude_code_runtime_fingerprint", probe_then_swap)
    second = run_sync(
        sync,
        _Source(),
        _Destination(),
        profile,
        tmp_path,
        ai_client=ClaudeCodeAdapter(),
        allow_ai_execution=True,
    )

    assert second.success == 1
    assert second.ai_rows_skipped_unchanged == 0
    assert record_path.with_suffix(".calls").read_text(encoding="utf-8") == "2"
    assert json.loads(cache_path.read_text()) == saved_after_first
    warnings = [record.getMessage() for record in caplog.records]
    assert (
        warnings.count(
            "Claude Code executable identity changed during the call; output will not be cached."
        )
        == 1
    )

    third = run_sync(
        sync,
        _Source(),
        _Destination(),
        profile,
        tmp_path,
        ai_client=ClaudeCodeAdapter(),
        allow_ai_execution=True,
    )
    assert third.success == 1
    assert third.ai_rows_skipped_unchanged == 0
    assert record_path.with_suffix(".calls").read_text(encoding="utf-8") == "3"


def _ai_fingerprint_for_runtime(sync: SyncConfig, runtime: dict[str, Any]) -> str:
    from drt.engine.sync import _ai_request_fingerprint

    config = sync.sync.ai
    assert config is not None
    request = ClaudeCodeAdapter().render_request(config, "Ada")
    return _ai_request_fingerprint(config, request, runtime_fingerprint=runtime)


def test_claude_code_cache_fingerprint_binds_forwarded_endpoint_values_but_not_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine.sync import _ai_request_fingerprint

    binary, _ = _binary(tmp_path, monkeypatch)
    config = _config(
        binary,
        env_passthrough=["MY_CLAUDE_ENDPOINT", "CLAUDE_CODE_OAUTH_TOKEN"],
    )
    adapter = ClaudeCodeAdapter()

    monkeypatch.setenv("MY_CLAUDE_ENDPOINT", "https://claude-a.example/v1")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "first-secret")
    first = _ai_request_fingerprint(config, adapter.render_request(config, "masked input"))
    monkeypatch.setenv("MY_CLAUDE_ENDPOINT", "https://claude-b.example/v1")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "second-secret")
    second = _ai_request_fingerprint(config, adapter.render_request(config, "masked input"))

    assert first != second

    monkeypatch.setenv("MY_CLAUDE_ENDPOINT", "https://claude-b.example/v1")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "third-secret")
    third = _ai_request_fingerprint(config, adapter.render_request(config, "masked input"))
    assert second == third


def test_claude_code_cache_fingerprint_excludes_credential_bearing_endpoint_values(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine.sync import _ai_request_fingerprint

    binary, _ = _binary(tmp_path, monkeypatch)
    config = _config(binary, env_passthrough=["MY_CLAUDE_ENDPOINT"])
    adapter = ClaudeCodeAdapter()

    monkeypatch.setenv("MY_CLAUDE_ENDPOINT", "https://user:first-secret@claude.example/v1")
    first = _ai_request_fingerprint(config, adapter.render_request(config, "masked input"))
    monkeypatch.setenv("MY_CLAUDE_ENDPOINT", "https://user:second-secret@claude.example/v1")
    second = _ai_request_fingerprint(config, adapter.render_request(config, "masked input"))

    assert first == second


def test_claude_code_cache_fingerprint_binds_default_forwarded_proxy_values(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine.sync import _ai_request_fingerprint

    binary, _ = _binary(tmp_path, monkeypatch)
    config = _config(binary)
    adapter = ClaudeCodeAdapter()
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy"):
        monkeypatch.delenv(name, raising=False)

    monkeypatch.setenv("HTTPS_PROXY", "https://proxy-a.example:8443")
    first = _ai_request_fingerprint(config, adapter.render_request(config, "masked input"))
    monkeypatch.setenv("HTTPS_PROXY", "https://proxy-b.example:8443")
    second = _ai_request_fingerprint(config, adapter.render_request(config, "masked input"))

    assert first != second


@pytest.mark.parametrize(
    ("mode", "category"),
    [
        ("partial_nonzero", "process_exit"),
        ("unknown_option", "process_exit"),
        ("login_refreshing", "login_refresh_conflict"),
    ],
)
def test_claude_code_post_launch_failure_is_a_dlq_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str, category: str
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, mode)
    sync = SyncConfig.model_validate(
        {
            "name": "claude-enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "batch_size": 1,
                "ai": {
                    "provider": "claude_code",
                    "enabled": True,
                    "acknowledge_experimental": True,
                    "binary": binary,
                    "prompt": "{{ row.name }}",
                    "output_schema": {
                        "type": "object",
                        "properties": {"label": {"type": "string"}},
                        "required": ["label"],
                    },
                },
            },
        }
    )
    observer = MagicMock()

    result = run_sync(
        sync,
        _Source(),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        observer=observer,
        ai_client=ClaudeCodeAdapter(),
        allow_ai_execution=True,
    )

    assert result.failed == 1
    dead_letters = observer.on_records_failed.call_args.args[1]
    assert len(dead_letters) == 1
    assert dead_letters[0].record == {"id": 1, "name": "Ada"}
    assert "row_ref=" in dead_letters[0].error_message
    assert category in dead_letters[0].error_message


def test_claude_code_failure_does_not_write_or_advance_watermark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.engine.observer import StatePersistingObserver
    from drt.state.manager import StateManager, SyncState

    binary, _ = _binary(tmp_path, monkeypatch, "partial_nonzero")
    sync = SyncConfig.model_validate(
        {
            "name": "claude-enrich",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.invalid"},
            "sync": {
                "mode": "incremental",
                "cursor_field": "id",
                "batch_size": 1,
                "ai": {
                    "provider": "claude_code",
                    "enabled": True,
                    "acknowledge_experimental": True,
                    "binary": binary,
                    "prompt": "{{ row.name }}",
                    "output_schema": {
                        "type": "object",
                        "properties": {"label": {"type": "string"}},
                        "required": ["label"],
                    },
                },
            },
        }
    )
    state = StateManager(tmp_path)
    state.save_sync(
        SyncState(
            sync_name=sync.name,
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=0,
            status="success",
            last_cursor_value="0",
        )
    )
    destination = _Destination()

    result = run_sync(
        sync,
        _Source(),
        destination,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        state_manager=state,
        observer=StatePersistingObserver(state, None),
        ai_client=ClaudeCodeAdapter(),
        allow_ai_execution=True,
    )

    assert result.failed == 1
    assert destination.records == []
    saved = state.get_last_sync(sync.name)
    assert saved is not None
    assert saved.last_cursor_value == "0"


def test_claude_code_prompt_cap_is_enforced(tmp_path: Path) -> None:
    adapter = ClaudeCodeAdapter()
    with pytest.raises(ValueError, match="10MB"):
        adapter.render_request(
            _config("claude"),
            "x" * (10 * 1024 * 1024 + 1),
        )


def test_claude_code_generate_prompt_cap_is_enforced() -> None:
    outcome = ClaudeCodeAdapter().generate(AiRequest("", "x" * (10 * 1024 * 1024 + 1), {}))
    assert outcome == AiOutcome("invalid_output", error_category="input_too_large")


def test_claude_code_request_validation_and_classification_branches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(RuntimeError, match="binary is required"):
        ClaudeCodeAdapter().generate(AiRequest("", "prompt", {}))

    adapter = ClaudeCodeAdapter()
    assert (
        adapter.classify_error(
            AiProviderError("rate", request_sent=True, status_code=429), request_sent=True
        )
        == "retryable"
    )
    assert (
        adapter.classify_error(
            AiProviderError("timeout", request_sent=True, status_code=408), request_sent=True
        )
        == "delivery_unknown"
    )
    assert (
        adapter.classify_error(
            AiProviderError("server", request_sent=True, status_code=503), request_sent=True
        )
        == "delivery_unknown"
    )
    assert (
        adapter.classify_error(
            AiProviderError("bad", request_sent=True, status_code=400), request_sent=True
        )
        == "fatal"
    )
    assert (
        adapter.classify_error(AiProviderError("unknown", request_sent=True), request_sent=False)
        == "delivery_unknown"
    )
    assert (
        adapter.classify_error(AiProviderError("not-sent", request_sent=False), request_sent=True)
        == "retryable"
    )
    assert adapter.classify_error(RuntimeError("before"), request_sent=False) == "retryable"
    assert adapter.classify_error(RuntimeError("after"), request_sent=True) == "delivery_unknown"

    binary, _ = _binary(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="64 KiB"):
        ClaudeCodeAdapter().generate(
            AiRequest(
                "model",
                "prompt",
                {"description": "x" * (64 * 1024)},
                provider_options={"binary": binary},
            )
        )


def test_claude_code_schema_cap_is_enforced(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="64 KiB"):
        _config(
            "claude",
            output_schema={"type": "object", "description": "x" * (64 * 1024)},
        )


@pytest.mark.parametrize(
    ("mode", "kind", "category"),
    [
        ("non_object", "invalid_output", "invalid_json"),
        ("structured_non_object", "invalid_output", "invalid_output"),
        ("provider_error_max_turns", "invalid_output", "provider_error"),
        ("provider_error_unknown", "delivery_unknown", "provider_error"),
    ],
)
def test_claude_code_handles_additional_structured_payloads(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    kind: str,
    category: str,
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, mode)
    outcome = ClaudeCodeAdapter().generate(_request(binary))
    assert outcome.kind == kind
    assert outcome.error_category == category


def test_claude_code_rejects_non_object_output_and_bad_request_schema(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch)
    outcome = ClaudeCodeAdapter().generate(
        AiRequest(
            "model",
            "prompt",
            {"type": "object"},
            provider_options={"binary": binary},
        )
    )
    assert outcome.kind == "success"

    invalid_schema = ClaudeCodeAdapter().generate(
        AiRequest(
            "model",
            "prompt",
            {"type": "not-a-schema"},
            provider_options={"binary": binary},
        )
    )
    assert invalid_schema.kind == "invalid_output"
    assert invalid_schema.error_category == "invalid_output"
    assert invalid_schema.usage is not None


def test_provider_refuses_windows_before_starting_anything(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without process groups, a cancelled run could leave a paid request running."""
    from types import SimpleNamespace

    from drt.ai.providers import claude_code

    monkeypatch.setattr(claude_code, "os", SimpleNamespace(name="nt"))
    with pytest.raises(ValueError, match="macOS and Linux only"):
        ClaudeCodeAdapter()
