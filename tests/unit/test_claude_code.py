"""Fake-executable tests for the experimental Claude Code provider."""

from __future__ import annotations

import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from drt.ai import AiOutcome, AiProviderError, AiRequest, ClaudeCodeAdapter
from drt.config.credentials import BigQueryProfile
from drt.config.models import DestinationConfig, SyncConfig, SyncOptions
from drt.destinations.base import SyncResult
from drt.engine.sync import run_sync

FAKE_CLAUDE = """#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import time
from pathlib import Path

record_path = os.environ.get("DRT_FAKE_CLAUDE_RECORD")
if "--version" in sys.argv[1:] or "-v" in sys.argv[1:]:
    print(os.environ.get("DRT_FAKE_CLAUDE_VERSION", "2.1.300"))
    sys.exit(0)
record = {
    "argv": sys.argv[1:],
    "cwd": os.getcwd(),
    "cwd_files": sorted(os.listdir(".")),
    "env": dict(os.environ),
    "stdin": sys.stdin.read(),
}
if record_path:
    Path(record_path).write_text(json.dumps(record), encoding="utf-8")

mode = os.environ.get("DRT_FAKE_CLAUDE_MODE", "success")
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
    active_path = Path(os.environ["DRT_FAKE_CLAUDE_ACTIVE"])
    if active_path.exists():
        Path(os.environ["DRT_FAKE_CLAUDE_OVERLAP"]).touch()
    active_path.touch()
    try:
        time.sleep(0.15)
    finally:
        active_path.unlink(missing_ok=True)
    print(json.dumps({"structured_output": {"label": "ok"}}))
elif mode == "nonzero":
    print("stderr-secret", file=sys.stderr)
    sys.exit(7)
elif mode == "unknown_option":
    print("error: unknown option '--restricted'", file=sys.stderr)
    sys.exit(2)
elif mode == "huge_output":
    sys.stdout.buffer.write(b"x" * (8 * 1024 * 1024 + 1))
    sys.stdout.flush()
elif mode == "invalid_json":
    print("not-json")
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
else:
    print(json.dumps({"structured_output": {"label": "ok"}, "total_cost_usd": 0.0123}))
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
    path.write_text(FAKE_CLAUDE, encoding="utf-8")
    path.chmod(0o755)
    record = tmp_path / "record.json"
    monkeypatch.setenv("DRT_FAKE_CLAUDE_RECORD", str(record))
    monkeypatch.setenv("DRT_FAKE_CLAUDE_MODE", mode)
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
        "concurrency": 4,
        "env_passthrough": [
            "DRT_FAKE_CLAUDE_RECORD",
            "DRT_FAKE_CLAUDE_MODE",
            "DRT_FAKE_CLAUDE_ACTIVE",
            "DRT_FAKE_CLAUDE_OVERLAP",
        ],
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
    assert argv[:5] == ["-p", "--output-format", "json", "--json-schema", argv[4]]
    assert "--allowedTools" not in argv
    assert ["--model", "claude-sonnet"] == argv[5:7]
    assert "--effort" in argv and "low" in argv
    assert "--max-budget-usd" in argv and "0.05" in argv
    assert "--bare" not in argv
    assert argv[argv.index("--restricted") :].index("--tools") == 1
    assert argv[argv.index("--tools") + 1] == ""
    assert argv[argv.index("--disallowedTools") + 1] == "mcp__*"
    assert "--disable-slash-commands" in argv
    assert argv[argv.index("--setting-sources") + 1] == ""
    assert "--strict-mcp-config" in argv
    assert argv[argv.index("--permission-mode") : argv.index("--permission-mode") + 2] == [
        "--permission-mode",
        "dontAsk",
    ]
    assert argv[argv.index("--permission-prompts") :] == [
        "--permission-prompts",
        "none",
        "--settings",
        "{}",
        "--mcp-config",
        "{}",
    ]
    assert record["stdin"] == "masked input"
    assert record["cwd_files"] == []
    assert Path(record["cwd"]).name.startswith("drt-claude-code-")


@pytest.mark.parametrize(
    ("mode", "kind", "category"),
    [
        ("invalid_json", "invalid_output", "invalid_json"),
        ("schema_invalid", "invalid_output", "invalid_output"),
        ("refusal", "refusal", "refusal"),
        ("provider_error", "retryable", "provider_error"),
        ("nonzero", "delivery_unknown", "process_exit"),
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


def test_claude_code_unknown_option_is_fatal_pre_send_configuration_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "unknown_option")
    with pytest.raises(AiProviderError, match="binary too old: upgrade"):
        ClaudeCodeAdapter().generate(_request(binary))


def test_claude_code_old_binary_is_rejected_before_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch)
    monkeypatch.setenv("DRT_FAKE_CLAUDE_VERSION", "2.1.258")
    with pytest.raises(RuntimeError, match="binary too old: upgrade"):
        ClaudeCodeAdapter().ensure_available(_config(binary))


def test_claude_code_stdout_cap_is_invalid_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "huge_output")
    outcome = ClaudeCodeAdapter().generate(_request(binary))
    assert outcome.kind == "invalid_output"
    assert outcome.error_category == "output_too_large"


def test_claude_code_generic_error_is_not_a_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "fatal_provider_error")
    with pytest.raises(AiProviderError) as error:
        ClaudeCodeAdapter().generate(_request(binary))
    assert "fatal provider error" in str(error.value)


def test_claude_code_launch_failure_is_pre_send_retryable(tmp_path: Path) -> None:
    request = _request(str(tmp_path / "does-not-exist"))
    outcome = ClaudeCodeAdapter().generate(request)
    assert outcome.kind == "retryable"
    assert outcome.error_category == "launch_failure"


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


def test_claude_code_engine_bound_is_one_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "overlap")
    active = tmp_path / "active"
    overlap = tmp_path / "overlap"
    monkeypatch.setenv("DRT_FAKE_CLAUDE_ACTIVE", str(active))
    monkeypatch.setenv("DRT_FAKE_CLAUDE_OVERLAP", str(overlap))
    config = _config(binary)
    from drt.engine.sync import _execute_ai_batch

    successes, failures = _execute_ai_batch(
        [{"name": "Ada"}, {"name": "Grace"}],
        config,
        ClaudeCodeAdapter(),
        SyncOptions(),
    )
    assert len(successes) == 2
    assert failures == []
    assert not overlap.exists()


def test_claude_code_process_bound_is_global_across_syncs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    binary, _ = _binary(tmp_path, monkeypatch, "overlap")
    active = tmp_path / "active"
    overlap = tmp_path / "overlap"
    monkeypatch.setenv("DRT_FAKE_CLAUDE_ACTIVE", str(active))
    monkeypatch.setenv("DRT_FAKE_CLAUDE_OVERLAP", str(overlap))
    request = _request(binary)

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(ClaudeCodeAdapter().generate, [request, request]))

    assert [outcome.kind for outcome in outcomes] == ["success", "success"]
    assert not overlap.exists()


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
    monkeypatch.setenv("DRT_DISABLE_CLAUDE_CODE_PROVIDER", "1")
    with pytest.raises(RuntimeError, match="DRT_DISABLE_CLAUDE_CODE_PROVIDER"):
        adapter.ensure_available(_config(binary))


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
    monkeypatch.setenv("DRT_EXPLICIT_VALUE", "explicit-value")
    fake_env = [
        "DRT_FAKE_CLAUDE_RECORD",
        "DRT_FAKE_CLAUDE_MODE",
        "DRT_FAKE_CLAUDE_ACTIVE",
        "DRT_FAKE_CLAUDE_OVERLAP",
        "DRT_EXPLICIT_VALUE",
    ]
    outcome = ClaudeCodeAdapter().generate(_request(binary, env_passthrough=fake_env))
    assert outcome.kind == "success"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    assert "HUBSPOT_TOKEN" not in record["env"]
    assert "DB_PASSWORD" not in record["env"]
    assert record["env"]["DRT_EXPLICIT_VALUE"] == "explicit-value"
    assert "PATH" in record["env"]
    assert "unrelated-secret" not in json.dumps(record["env"])


def test_claude_code_prompt_cap_is_enforced(tmp_path: Path) -> None:
    adapter = ClaudeCodeAdapter()
    with pytest.raises(ValueError, match="10MB"):
        adapter.render_request(
            _config("claude"),
            "x" * (10 * 1024 * 1024 + 1),
        )


def test_claude_code_schema_cap_is_enforced(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="64 KiB"):
        _config(
            "claude",
            output_schema={"type": "object", "description": "x" * (64 * 1024)},
        )
