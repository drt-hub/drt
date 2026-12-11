"""Experimental adapter for the user's installed Claude Code executable.

This adapter is deliberately a subprocess boundary.  drt does not inspect or
handle Claude credentials, session files, login state, or provider text.  The
child inherits the user's environment and is otherwise constrained to an
empty working directory, no tools, and one process at a time.
"""

from __future__ import annotations

import json
import math
import os
import signal
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from drt.ai.contract import (
    AiClient,
    AiErrorKind,
    AiOutcome,
    AiProviderError,
    AiRequest,
    AiUsage,
)
from drt.config.ai import AiConfig
from drt.config.duration import parse_duration

MAX_STDIN_BYTES = 10 * 1024 * 1024
DEFAULT_TIMEOUT_SECONDS = 120.0
CLAUDE_CODE_DISABLE_ENV = "DRT_DISABLE_CLAUDE_CODE_PROVIDER"
CLAUDE_CODE_STARTUP_WARNING = (
    "AI provider 'claude_code' is experimental: drt runs the user's installed Claude Code "
    "binary with the user's own authentication and does not handle credentials."
)


def _schema_text(schema: dict[str, Any]) -> str:
    return json.dumps(schema, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _timeout_seconds(value: str | None) -> float:
    if value is None:
        return DEFAULT_TIMEOUT_SECONDS
    return parse_duration(value, field_name="sync.ai.timeout").total_seconds()


def _safe_cost(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    cost = float(value)
    return cost if math.isfinite(cost) and cost >= 0 else None


def _kill_process_group(process: subprocess.Popen[bytes]) -> None:
    try:
        if os.name == "posix":
            os.killpg(process.pid, signal.SIGKILL)
        else:  # pragma: no cover - CI and supported development hosts are POSIX
            process.kill()
    except (OSError, ProcessLookupError):
        pass
    try:
        process.communicate(timeout=1)
    except (OSError, subprocess.TimeoutExpired):
        try:
            process.kill()
        except OSError:
            pass


@dataclass
class ClaudeCodeAdapter(AiClient):
    """Run one isolated, structured-output Claude Code process per row."""

    # This is an adapter property, not a change to the provider-neutral config
    # concurrency setting.  The engine observes it only for this provider.
    max_concurrency: int = 1

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest:
        if len(prompt.encode("utf-8")) > MAX_STDIN_BYTES:
            raise ValueError("sync.ai prompt exceeds Claude Code's 10MB stdin limit.")
        options: dict[str, Any] = {
            "binary": config.binary,
            "effort": config.effort,
            "max_budget_usd": config.max_budget_usd,
            "timeout": config.timeout,
        }
        return AiRequest(
            model=config.model or "",
            prompt=prompt,
            output_schema=self.output_schema(config),
            provider_options=options,
        )

    def output_schema(self, config: AiConfig) -> dict[str, Any]:
        return config.output_schema

    def estimate_tokens(self, request: AiRequest) -> int:
        # Claude Code has no count-only subprocess operation.  This is a
        # bounded client-side estimate used only by the existing spend guard.
        return max(1, math.ceil(len(request.prompt.encode("utf-8")) / 4))

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind:
        if isinstance(error, AiProviderError):
            return "delivery_unknown" if error.request_sent else "retryable"
        return "delivery_unknown" if request_sent else "retryable"

    def report_usage(self, usage: AiUsage) -> None:
        del usage

    def ensure_available(self, config: AiConfig) -> None:
        del config
        if CLAUDE_CODE_DISABLE_ENV in os.environ:
            raise RuntimeError(
                "AI provider 'claude_code' is disabled by DRT_DISABLE_CLAUDE_CODE_PROVIDER."
            )

    @property
    def startup_warning(self) -> str:
        return CLAUDE_CODE_STARTUP_WARNING

    @staticmethod
    def _argv(request: AiRequest) -> list[str]:
        options = request.provider_options
        binary = options.get("binary")
        if not isinstance(binary, str) or not binary:
            raise RuntimeError("sync.ai.binary is required for provider 'claude_code'.")
        argv = [
            binary,
            "-p",
            "--output-format",
            "json",
            "--json-schema",
            _schema_text(request.output_schema),
        ]
        if request.model:
            argv.extend(("--model", request.model))
        for option, flag in (("effort", "--effort"), ("max_budget_usd", "--max-budget-usd")):
            value = options.get(option)
            if value is not None:
                argv.extend((flag, str(value)))
        argv.extend(
            (
                "--permission-mode",
                "dontAsk",
                "--permission-prompts",
                "none",
                "--settings",
                "{}",
                "--mcp-config",
                "{}",
            )
        )
        return argv

    def generate(self, request: AiRequest) -> AiOutcome:
        prompt_bytes = request.prompt.encode("utf-8")
        if len(prompt_bytes) > MAX_STDIN_BYTES:
            return AiOutcome("invalid_output", error_category="input_too_large")

        try:
            argv = self._argv(request)
        except RuntimeError:
            raise

        process: subprocess.Popen[bytes] | None = None
        try:
            with tempfile.TemporaryDirectory(prefix="drt-claude-code-") as workdir:
                process = subprocess.Popen(
                    argv,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    cwd=Path(workdir),
                    env=None,
                    start_new_session=True,
                )
                try:
                    stdout, _stderr = process.communicate(
                        input=prompt_bytes,
                        timeout=_timeout_seconds(request.provider_options.get("timeout")),
                    )
                except subprocess.TimeoutExpired:
                    _kill_process_group(process)
                    return AiOutcome("delivery_unknown", error_category="timeout")
        except (OSError, ValueError):
            # Popen failed before a process accepted input.  Do not preserve
            # the OS message: it can contain paths or credential-bearing text.
            return AiOutcome("retryable", error_category="launch_failure")

        if process.returncode != 0:
            # Once Popen succeeded, communicate may have sent input even when
            # the child exits non-zero.  This is therefore never replayed.
            return AiOutcome("delivery_unknown", error_category="process_exit")

        try:
            payload = json.loads(stdout.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return AiOutcome("invalid_output", error_category="invalid_json")
        if not isinstance(payload, dict):
            return AiOutcome("invalid_output", error_category="invalid_json")

        usage = AiUsage(total_cost_usd=_safe_cost(payload.get("total_cost_usd")))
        if payload.get("is_error") is True:
            return AiOutcome(
                "refusal", usage=usage, stop_reason="refusal", error_category="refusal"
            )
        output = payload.get("structured_output")
        if not isinstance(output, dict):
            return AiOutcome("invalid_output", usage=usage, error_category="invalid_output")
        try:
            valid = Draft202012Validator(request.output_schema).is_valid(output)
        except Exception:
            valid = False
        if not valid:
            return AiOutcome("invalid_output", usage=usage, error_category="invalid_output")
        return AiOutcome("success", output=output, usage=usage, stop_reason="end_turn")
