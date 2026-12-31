"""Experimental adapter for the user's installed Claude Code executable.

This adapter is deliberately a subprocess boundary.  drt does not inspect or
handle Claude credentials, session files, login state, or provider text.  The
child receives an explicit minimal runtime environment allowlist and is
otherwise constrained to an empty working directory, no tools, and one process
at a time.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import shutil
import signal
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from jsonschema import Draft202012Validator

from drt.ai.contract import (
    AiClient,
    AiErrorKind,
    AiOutcome,
    AiProviderError,
    AiRequest,
    AiUsage,
    parse_ai_output,
)
from drt.config.ai import MAX_CLAUDE_CODE_SCHEMA_BYTES, AiConfig
from drt.config.ai_prompt import context_preamble
from drt.config.duration import parse_duration

MAX_STDIN_BYTES = 10 * 1024 * 1024
MAX_STDOUT_BYTES = 8 * 1024 * 1024
MAX_STDERR_BYTES = 64 * 1024
DEFAULT_TIMEOUT_SECONDS = 120.0
# Structured output can need more than one turn; with one, some rows failed
# with error_max_turns on a real run.
MAX_TURNS = 3
CLAUDE_CODE_DISABLE_ENV = "DRT_DISABLE_CLAUDE_CODE_PROVIDER"
CLAUDE_CODE_SKIP_PROMPT_HISTORY_ENV = "CLAUDE_CODE_SKIP_PROMPT_HISTORY"
NO_SESSION_PERSISTENCE_FLAG = "--no-session-persistence"
MIN_CLAUDE_CODE_VERSION = (2, 1, 259)
MIN_CLAUDE_CODE_VERSION_TEXT = ".".join(str(part) for part in MIN_CLAUDE_CODE_VERSION)
CLAUDE_CODE_STARTUP_WARNING = (
    "AI provider 'claude_code' is experimental: drt runs the user's installed Claude Code "
    "binary with the user's own authentication and does not handle credentials."
)
_CLAUDE_CODE_PROCESS_LIMIT = threading.Semaphore(1)
_PROXY_ENV_NAMES = frozenset({"http_proxy", "https_proxy", "no_proxy"})
_PASSTHROUGH_ENV_NAMES = frozenset(
    {
        "CLAUDE_CODE_OAUTH_TOKEN",
        "MY_CLAUDE_ENDPOINT",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
    }
)
_NEVER_FORWARD_ENV_NAMES = frozenset({"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"})
_SECRET_ENV_NAME_RE = re.compile(r"(?:KEY|TOKEN|SECRET|PASSWORD|CREDENTIAL|AUTH)", re.IGNORECASE)
_RELOGIN_MESSAGE = re.compile(r"another Claude Code process is refreshing the login", re.IGNORECASE)
_CLAUDE_CODE_ERROR_SUBTYPES = frozenset(
    {
        "error_max_turns",
        "error_max_budget_usd",
        "error_max_structured_output_retries",
    }
)
logger = logging.getLogger(__name__)

# Hashing is bounded so a malformed or unexpectedly large executable cannot
# make every cache lookup read an unbounded amount of data. Normal Claude Code
# executables are well below this 64 MiB limit; larger files use stat metadata
# only, and a warning explains that same-metadata replacements are not detected.
MAX_CLAUDE_CODE_EXECUTABLE_HASH_BYTES = 64 * 1024 * 1024
_CLAUDE_CODE_EXECUTABLE_HASH_CHUNK_BYTES = 1024 * 1024
_ExecutableStatKey = tuple[str, int, int, int, int]
_ExecutableIdentity = tuple[str, int, int, int, int, str | None]
_CLAUDE_CODE_EXECUTABLE_HASH_CACHE: dict[_ExecutableStatKey, str | None] = {}
_CLAUDE_CODE_EXECUTABLE_HASH_CACHE_LOCK = threading.Lock()
_CLAUDE_CODE_VERSION_CACHE: dict[_ExecutableStatKey, str] = {}
_CLAUDE_CODE_VERSION_CACHE_LOCK = threading.Lock()
_CLAUDE_CODE_CACHE_WARNING = (
    "Claude Code executable identity changed during the call; output will not be cached."
)
_CLAUDE_CODE_LARGE_EXECUTABLE_WARNING = (
    "Claude Code executable %s is larger than the %d-byte content-hash limit; "
    "using path, mtime, size, ctime, and inode metadata only."
)


def _claude_code_prompt(system_prompt: str, prompt: str) -> str:
    """Render provider-neutral system content ahead of the row prompt."""
    if not system_prompt:
        return prompt
    return f"{system_prompt}\n\n{prompt}"


def _proxy_has_userinfo(value: str) -> bool:
    """Return whether a proxy URL contains a username or password."""
    if "@" in value:
        return True
    try:
        return urlsplit(value).username is not None
    except ValueError:
        # Keep malformed proxy values out when their authority still visibly
        # contains userinfo.  The child should not receive a credential just
        # because the URL is malformed enough for urlsplit() to reject it.
        authority = value.split("://", 1)[1].split("/", 1)[0] if "://" in value else ""
        return "@" in authority


def _child_environment(extra_names: list[str]) -> dict[str, str]:
    """Return the deliberately narrow environment allowed into Claude Code."""
    exact = {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "TMPDIR",
        "LANG",
        "TERM",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "LC_ALL",
        "LC_CTYPE",
        "LC_MESSAGES",
        "LC_COLLATE",
        "LC_TIME",
        "LC_NUMERIC",
        "LC_MONETARY",
    }
    # Keep proxy variable spellings usable without broadening the allowlist to
    # arbitrary case variants of other environment variables.
    requested = set(extra_names) & _PASSTHROUGH_ENV_NAMES
    child_env: dict[str, str] = {}
    for name, value in os.environ.items():
        if name in _NEVER_FORWARD_ENV_NAMES:
            continue
        is_proxy_name = name.casefold() in _PROXY_ENV_NAMES
        if not (name in exact or is_proxy_name or name in requested):
            continue
        if is_proxy_name and _proxy_has_userinfo(value) and name not in requested:
            continue
        child_env[name] = value
    return child_env


def _resolved_binary(binary: str, child_env: dict[str, str]) -> str | None:
    resolved = shutil.which(binary, path=child_env.get("PATH"))
    if resolved is None:
        return None
    return str(Path(resolved).resolve())


def _reported_version(resolved_binary: str) -> str | None:
    """Return one binary's version, probing with the same minimal child env.

    The cache identity includes executable metadata so an in-place replacement
    is re-probed. Forwarded token values are never cache keys or returned to the
    caller.
    """
    stat_key = _executable_stat_key(resolved_binary)
    if stat_key is None:
        return None
    with _CLAUDE_CODE_VERSION_CACHE_LOCK:
        cached = _CLAUDE_CODE_VERSION_CACHE.get(stat_key)
        if cached is not None:
            return cached
        child_env = _child_environment([])
        try:
            version_probe = subprocess.run(
                [resolved_binary, "--version"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                check=False,
                timeout=5,
                env=child_env,
            )
        except (OSError, subprocess.TimeoutExpired):
            return None
        if version_probe.returncode != 0:
            return None
        version_text = version_probe.stdout.decode("utf-8", errors="replace").strip()
        if not version_text:
            return None
        # A malicious or broken binary must not be able to echo a forwarded
        # credential into the cache identity through its version output.
        for name, value in child_env.items():
            if value and _SECRET_ENV_NAME_RE.search(name):
                version_text = version_text.replace(value, "<redacted>")
        _CLAUDE_CODE_VERSION_CACHE[stat_key] = version_text
        return version_text


def _executable_stat_key(path: str) -> _ExecutableStatKey | None:
    try:
        stat = Path(path).stat()
    except OSError:
        return None
    return path, stat.st_mtime_ns, stat.st_size, stat.st_ino, stat.st_ctime_ns


def _executable_content_sha256(path: str, stat_key: _ExecutableStatKey) -> str | None:
    """Hash a bounded executable once for each relevant stat tuple.

    ``st_ctime_ns`` is part of the key because an in-place rewrite can restore
    mtime and preserve size and inode while still changing the file contents.
    """
    with _CLAUDE_CODE_EXECUTABLE_HASH_CACHE_LOCK:
        if stat_key in _CLAUDE_CODE_EXECUTABLE_HASH_CACHE:
            return _CLAUDE_CODE_EXECUTABLE_HASH_CACHE[stat_key]

        size = stat_key[2]
        if size > MAX_CLAUDE_CODE_EXECUTABLE_HASH_BYTES:
            logger.warning(
                _CLAUDE_CODE_LARGE_EXECUTABLE_WARNING,
                path,
                MAX_CLAUDE_CODE_EXECUTABLE_HASH_BYTES,
            )
            digest: str | None = None
        else:
            hasher = hashlib.sha256()
            try:
                with Path(path).open("rb") as executable:
                    while chunk := executable.read(_CLAUDE_CODE_EXECUTABLE_HASH_CHUNK_BYTES):
                        hasher.update(chunk)
            except OSError:
                digest = None
            else:
                digest = hasher.hexdigest()
        _CLAUDE_CODE_EXECUTABLE_HASH_CACHE[stat_key] = digest
        return digest


def _runtime_fingerprint_for_resolved_binary(
    resolved: str,
) -> dict[str, str | int | None]:
    stat_key = _executable_stat_key(resolved)
    if stat_key is None:
        return {
            "path": resolved,
            "mtime_ns": None,
            "size": None,
            "inode": None,
            "ctime_ns": None,
            "content_sha256": None,
            "version": None,
        }
    path, mtime_ns, size, inode, ctime_ns = stat_key
    return {
        "path": path,
        "mtime_ns": mtime_ns,
        "size": size,
        "inode": inode,
        "ctime_ns": ctime_ns,
        "content_sha256": _executable_content_sha256(resolved, stat_key),
        "version": _reported_version(resolved),
    }


def _binary_identity(path: str) -> _ExecutableIdentity | None:
    """Return the executable identity used for the cache safety check."""
    stat_key = _executable_stat_key(path)
    if stat_key is None:
        return None
    return (*stat_key, _executable_content_sha256(path, stat_key))


def _runtime_identity(runtime: dict[str, str | int | None]) -> _ExecutableIdentity | None:
    path = runtime.get("path")
    mtime_ns = runtime.get("mtime_ns")
    size = runtime.get("size")
    inode = runtime.get("inode")
    ctime_ns = runtime.get("ctime_ns")
    content_sha256 = runtime.get("content_sha256")
    if (
        not isinstance(path, str)
        or not isinstance(mtime_ns, int)
        or isinstance(mtime_ns, bool)
        or not isinstance(size, int)
        or isinstance(size, bool)
        or not isinstance(inode, int)
        or isinstance(inode, bool)
        or not isinstance(ctime_ns, int)
        or isinstance(ctime_ns, bool)
        or (content_sha256 is not None and not isinstance(content_sha256, str))
    ):
        return None
    return path, mtime_ns, size, inode, ctime_ns, content_sha256


def claude_code_runtime_fingerprint(
    binary: str, extra_names: list[str]
) -> dict[str, str | int | None]:
    """Return the safe executable identity used by the Claude Code cache."""
    child_env = _child_environment(extra_names)
    resolved = _resolved_binary(binary, child_env)
    if resolved is None:
        return {
            "path": None,
            "mtime_ns": None,
            "size": None,
            "inode": None,
            "ctime_ns": None,
            "content_sha256": None,
            "version": None,
        }
    return _runtime_fingerprint_for_resolved_binary(resolved)


def _schema_text(schema: dict[str, Any]) -> str:
    text = json.dumps(schema, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    if len(text.encode("utf-8")) > MAX_CLAUDE_CODE_SCHEMA_BYTES:
        raise ValueError(
            "sync.ai.output_schema is too large for Claude Code's inline --json-schema "
            f"argument (maximum {MAX_CLAUDE_CODE_SCHEMA_BYTES // 1024} KiB)."
        )
    return text


def _timeout_seconds(value: str | None) -> float:
    if value is None:
        return DEFAULT_TIMEOUT_SECONDS
    return parse_duration(value, field_name="sync.ai.timeout").total_seconds()


def _safe_cost(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    cost = float(value)
    return cost if math.isfinite(cost) and cost >= 0 else None


_ALL_RUNNING: dict[int, subprocess.Popen[bytes]] = {}
_ALL_RUNNING_LOCK = threading.Lock()


def kill_running_children() -> None:
    """Kill every running ``claude`` in this process, for a forced exit.

    ``os._exit`` skips ``finally`` blocks, and the children have their own
    session, so nothing else would stop them. Never waits.
    """
    # The caller is about to exit, so a held lock must not block it.
    locked = _ALL_RUNNING_LOCK.acquire(timeout=1)
    try:
        processes = list(_ALL_RUNNING.values())
    finally:
        if locked:
            _ALL_RUNNING_LOCK.release()
    for process in processes:
        try:
            if os.name == "posix":
                os.killpg(process.pid, signal.SIGKILL)
            else:
                process.kill()
        except OSError:
            pass


def _kill_process_group(process: subprocess.Popen[bytes]) -> None:
    try:
        if os.name == "posix":
            os.killpg(process.pid, signal.SIGKILL)
        else:  # pragma: no cover - CI and supported development hosts are POSIX
            process.kill()
    except (OSError, ProcessLookupError):
        pass
    try:
        process.wait(timeout=1)
    except (OSError, subprocess.TimeoutExpired):
        try:
            process.kill()
        except OSError:
            pass
        try:
            process.wait(timeout=1)
        except (OSError, subprocess.TimeoutExpired):
            pass


@dataclass(frozen=True)
class _BoundedChildOutput:
    stdout: bytes
    stderr: bytes
    stdout_exceeded: bool
    write_failed: bool


def _read_bounded_pipe(
    pipe: Any,
    *,
    limit: int,
    exceeded: threading.Event | None = None,
) -> bytes:
    chunks: list[bytes] = []
    size = 0
    while True:
        chunk = pipe.read(64 * 1024)
        if not chunk:
            return b"".join(chunks)
        allowed = max(0, limit - size)
        if size < limit:
            kept = chunk[:allowed]
            chunks.append(kept)
            size += len(kept)
        if exceeded is not None and len(chunk) > allowed:
            exceeded.set()


def _communicate_bounded(
    process: subprocess.Popen[bytes], prompt: bytes, timeout: float
) -> _BoundedChildOutput:
    stdout_exceeded = threading.Event()
    stdout_result: list[bytes] = []
    stderr_result: list[bytes] = []
    write_failed = [False]

    def read_stdout() -> None:
        stdout_result.append(
            _read_bounded_pipe(
                process.stdout,
                limit=MAX_STDOUT_BYTES,
                exceeded=stdout_exceeded,
            )
        )

    def read_stderr() -> None:
        stderr_result.append(_read_bounded_pipe(process.stderr, limit=MAX_STDERR_BYTES))

    readers = [
        threading.Thread(target=read_stdout, name="drt-claude-stdout", daemon=True),
        threading.Thread(target=read_stderr, name="drt-claude-stderr", daemon=True),
    ]
    for reader in readers:
        reader.start()

    def write_stdin() -> None:
        try:
            assert process.stdin is not None
            process.stdin.write(prompt)
            process.stdin.close()
        except (BrokenPipeError, OSError, ValueError):
            write_failed[0] = True
            try:
                if process.stdin is not None:
                    process.stdin.close()
            except (OSError, ValueError):
                pass

    writer = threading.Thread(target=write_stdin, name="drt-claude-stdin", daemon=True)
    writer.start()

    deadline = time.monotonic() + timeout
    while process.poll() is None:
        if stdout_exceeded.is_set():
            _kill_process_group(process)
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            _kill_process_group(process)
            raise subprocess.TimeoutExpired(process.args, timeout)
        time.sleep(min(0.05, remaining))

    for reader in readers:
        reader.join(timeout=1)
    writer.join(timeout=1)
    return _BoundedChildOutput(
        stdout=stdout_result[0] if stdout_result else b"",
        stderr=stderr_result[0] if stderr_result else b"",
        stdout_exceeded=stdout_exceeded.is_set(),
        write_failed=write_failed[0],
    )


def _version_tuple(text: str | None) -> tuple[int, int, int] | None:
    if text is None:
        return None
    match = re.search(r"\b(\d+)\.(\d+)\.(\d+)\b", text)
    if match is None:
        return None
    return int(match.group(1)), int(match.group(2)), int(match.group(3))


def _unknown_option(stderr: bytes) -> bool:
    text = stderr.decode("utf-8", errors="replace")
    return bool(
        re.search(
            r"(?:unknown|unrecognized|invalid)\s+(?:option|flag|argument)",
            text,
            re.IGNORECASE,
        )
    )


def _unknown_option_name(stderr: bytes) -> str | None:
    text = stderr.decode("utf-8", errors="replace")
    match = re.search(
        r"(?:unknown|unrecognized|invalid)\s+(?:option|flag|argument)\s*[:=]?\s*"
        r"['\"`]?((?:--?)[A-Za-z0-9][A-Za-z0-9_-]*)",
        text,
        re.IGNORECASE,
    )
    return match.group(1) if match is not None else None


def _login_refreshing(stderr: bytes) -> bool:
    return _RELOGIN_MESSAGE.search(stderr.decode("utf-8", errors="replace")) is not None


@dataclass
class ClaudeCodeAdapter(AiClient):
    """Run one isolated, structured-output Claude Code process per row."""

    # This is an adapter property, not a change to the provider-neutral config
    # concurrency setting.  The engine observes it only for this provider.
    max_concurrency: int = 1
    _verified_binaries: dict[str, _ExecutableIdentity] = field(
        default_factory=dict, init=False, repr=False
    )
    _supported_flags: dict[str, frozenset[str]] = field(
        default_factory=dict, init=False, repr=False
    )
    _version_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _process_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _cancel_epoch: int = field(default=0, init=False, repr=False)
    _running_processes: dict[int, subprocess.Popen[bytes]] = field(
        default_factory=dict, init=False, repr=False
    )

    def __post_init__(self) -> None:
        if os.name != "posix":
            # Cancelling needs process groups to stop what the CLI started.
            raise ValueError(
                "sync.ai provider 'claude_code' supports macOS and Linux only; on Windows "
                "drt cannot stop every process the CLI starts. Run drt in WSL instead."
            )

    def cancel(self) -> None:
        """Cancel this adapter's active and queued calls.

        The epoch makes cancellation apply only to calls that were already
        admitted or waiting when it was requested.  A later run using the
        same adapter starts with a fresh epoch.
        """
        with self._process_lock:
            self._cancel_epoch += 1
            processes = list(self._running_processes.values())
        for process in processes:
            _kill_process_group(process)

    def _cancelled(self, epoch: int, shutdown_event: threading.Event | None) -> bool:
        with self._process_lock:
            cancelled = self._cancel_epoch != epoch
        return cancelled or (shutdown_event is not None and shutdown_event.is_set())

    @contextmanager
    def _process_slot(self, shutdown_event: threading.Event | None) -> Any:
        with self._process_lock:
            epoch = self._cancel_epoch
        while not _CLAUDE_CODE_PROCESS_LIMIT.acquire(timeout=0.05):
            if self._cancelled(epoch, shutdown_event):
                yield None
                return
        if self._cancelled(epoch, shutdown_event):
            _CLAUDE_CODE_PROCESS_LIMIT.release()
            yield None
            return
        try:
            yield epoch
        finally:
            _CLAUDE_CODE_PROCESS_LIMIT.release()

    def _unregister_process(self, process: subprocess.Popen[bytes] | None) -> None:
        if process is None:
            return
        with self._process_lock:
            self._running_processes.pop(id(process), None)
        with _ALL_RUNNING_LOCK:
            _ALL_RUNNING.pop(id(process), None)

    def render_request(self, config: AiConfig, prompt: str) -> AiRequest:
        system_prompt = context_preamble(config)
        if len(_claude_code_prompt(system_prompt, prompt).encode("utf-8")) > MAX_STDIN_BYTES:
            raise ValueError("sync.ai prompt exceeds Claude Code's 10MB stdin limit.")
        options: dict[str, Any] = {
            "binary": config.binary,
            "enabled": config.enabled,
            "acknowledge_experimental": config.acknowledge_experimental,
            "concurrency": config.concurrency,
            "effort": config.effort,
            "max_budget_usd": config.max_budget_usd,
            "timeout": config.timeout,
            # Store only the names.  The child environment is resolved at
            # launch time, and forwarded values—including OAuth tokens—must
            # never enter a cache fingerprint.
            "env_passthrough": config.env_passthrough,
        }
        return AiRequest(
            model=config.model or "",
            prompt=prompt,
            output_schema=self.output_schema(config),
            system_prompt=system_prompt,
            # Claude Code uses the operator's existing login or an explicitly
            # forwarded OAuth token, never an AI API-key environment default.
            api_key_env="",
            provider=config.provider,
            provider_options=options,
        )

    def output_schema(self, config: AiConfig) -> dict[str, Any]:
        return config.output_schema

    def estimate_tokens(self, request: AiRequest) -> int:
        # Claude Code has no count-only subprocess operation.  This is a
        # bounded client-side estimate used only by the existing spend guard.
        prompt = _claude_code_prompt(request.system_prompt, request.prompt)
        return max(1, math.ceil(len(prompt.encode("utf-8")) / 4))

    def classify_error(self, error: BaseException, *, request_sent: bool) -> AiErrorKind:
        if isinstance(error, AiProviderError):
            status = error.status_code
            if status == 429:
                return "retryable"
            # A 408 does not prove that the request did no work, like a 5xx.
            if status == 408 or (isinstance(status, int) and status >= 500):
                return "delivery_unknown" if error.request_sent or request_sent else "retryable"
            if isinstance(status, int) and 400 <= status < 500:
                return "fatal"
            return "delivery_unknown" if error.request_sent else "retryable"
        return "delivery_unknown" if request_sent else "retryable"

    def report_usage(self, usage: AiUsage) -> None:
        del usage

    def ensure_available(self, config: AiConfig) -> None:
        if config.enabled is not True:
            raise RuntimeError("AI provider 'claude_code' is disabled by sync.ai.enabled.")
        if CLAUDE_CODE_DISABLE_ENV in os.environ:
            raise RuntimeError(
                "AI provider 'claude_code' is disabled by DRT_DISABLE_CLAUDE_CODE_PROVIDER."
            )
        if config.binary is None:  # pragma: no cover - config validation owns this invariant
            raise RuntimeError("sync.ai.binary is required for provider 'claude_code'.")
        self._ensure_binary_version(config.binary, config.env_passthrough)
        self._require_option_support(
            config.binary,
            model=config.model,
            effort=config.effort,
            max_budget_usd=config.max_budget_usd,
        )

    def _ensure_binary_version(
        self, binary: str, extra_names: list[str] | None = None
    ) -> dict[str, str | int | None]:
        with self._version_lock:
            names = extra_names or []
            child_env = _child_environment(names)
            resolved = _resolved_binary(binary, child_env)
            identity: _ExecutableIdentity | None = None
            if resolved is not None:
                identity = _binary_identity(resolved)
                if identity is None:
                    resolved = None
            if identity is not None and self._verified_binaries.get(binary) == identity:
                assert resolved is not None
                return _runtime_fingerprint_for_resolved_binary(resolved)
            version_text = _reported_version(resolved) if resolved is not None else None
            version = _version_tuple(version_text)
            if version is None or identity is None:
                raise RuntimeError(
                    "Unable to verify Claude Code version with `claude --version`; "
                    "refusing to run the claude_code provider."
                )
            resolved = identity[0]
            if version < MIN_CLAUDE_CODE_VERSION:
                raise RuntimeError(
                    "claude binary too old: upgrade; Claude Code "
                    f"v{MIN_CLAUDE_CODE_VERSION_TEXT} or later is required for the "
                    "documented isolation flags."
                )
            try:
                flag_probe = subprocess.run(
                    [resolved, "--help"],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    check=False,
                    timeout=5,
                    env=child_env,
                )
            except (OSError, subprocess.TimeoutExpired) as exc:
                raise RuntimeError(
                    "Unable to verify Claude Code session-persistence flags; refusing to "
                    "run the claude_code provider."
                ) from exc
            help_text = flag_probe.stdout + flag_probe.stderr
            if flag_probe.returncode != 0 or _unknown_option(help_text):
                raise RuntimeError(
                    "claude binary too old: upgrade; it does not support "
                    f"{NO_SESSION_PERSISTENCE_FLAG}."
                )
            help_text_decoded = help_text.decode("utf-8", errors="replace")
            supported = frozenset(
                flag
                for flag in {
                    "--output-format",
                    "--json-schema",
                    "--model",
                    "--effort",
                    "--max-budget-usd",
                    NO_SESSION_PERSISTENCE_FLAG,
                    "--tools",
                    "--disable-slash-commands",
                    "--strict-mcp-config",
                    "--setting-sources",
                    "--permission-mode",
                }
                if flag in help_text_decoded
            )
            required = {
                "--output-format",
                "--json-schema",
                NO_SESSION_PERSISTENCE_FLAG,
                "--setting-sources",
                "--strict-mcp-config",
                "--disable-slash-commands",
                "--tools",
                "--permission-mode",
            }
            if not required <= supported:
                raise RuntimeError(
                    "claude binary too old: upgrade; it does not document all required "
                    "structured-output flags."
                )
            self._supported_flags[binary] = supported
            self._verified_binaries[binary] = identity
            return _runtime_fingerprint_for_resolved_binary(resolved)

    @property
    def startup_warning(self) -> str:
        return CLAUDE_CODE_STARTUP_WARNING

    def _require_option_support(
        self, binary: str, *, model: Any, effort: Any, max_budget_usd: Any
    ) -> None:
        """Refuse a configured option the CLI cannot honour, before any model call."""
        supported = self._supported_flags.get(binary, frozenset())
        for name, value, flag in (
            ("model", model or None, "--model"),
            ("effort", effort, "--effort"),
            ("max_budget_usd", max_budget_usd, "--max-budget-usd"),
        ):
            if value is not None and flag not in supported:
                raise RuntimeError(
                    f"sync.ai.{name} is configured, but the installed Claude Code binary does "
                    f"not support {flag}; upgrade it or remove the setting."
                )

    @staticmethod
    def _argv(request: AiRequest, supported_flags: frozenset[str] | None = None) -> list[str]:
        options = request.provider_options
        binary = options.get("binary")
        if not isinstance(binary, str) or not binary:
            raise RuntimeError("sync.ai.binary is required for provider 'claude_code'.")
        supported = supported_flags or frozenset(
            {
                "--output-format",
                "--json-schema",
                "--model",
                "--effort",
                "--max-budget-usd",
                NO_SESSION_PERSISTENCE_FLAG,
                "--tools",
                "--disable-slash-commands",
                "--strict-mcp-config",
                "--setting-sources",
                "--permission-mode",
            }
        )
        argv = [
            binary,
            "-p",
            "--setting-sources",
            "project",
            "--strict-mcp-config",
            "--disable-slash-commands",
            "--tools",
            "",
            NO_SESSION_PERSISTENCE_FLAG,
            "--max-turns",
            str(MAX_TURNS),
            "--permission-mode",
            "dontAsk",
            "--output-format",
            "json",
            "--json-schema",
            _schema_text(request.output_schema),
        ]
        if request.model:
            if "--model" not in supported:
                raise RuntimeError(
                    "sync.ai.model is configured, but the installed Claude Code binary does "
                    "not support --model; refusing to run with a different model."
                )
            argv.extend(("--model", request.model))
        for option, flag in (("effort", "--effort"), ("max_budget_usd", "--max-budget-usd")):
            value = options.get(option)
            if value is not None and flag in supported:
                argv.extend((flag, str(value)))
        return argv

    @staticmethod
    def _assert_launch_allowed(request: AiRequest) -> None:
        if request.provider_options.get("enabled", True) is not True:
            raise RuntimeError("AI provider 'claude_code' is disabled by sync.ai.enabled.")
        if CLAUDE_CODE_DISABLE_ENV in os.environ:
            raise RuntimeError(
                "AI provider 'claude_code' is disabled by DRT_DISABLE_CLAUDE_CODE_PROVIDER."
            )

    def generate(self, request: AiRequest) -> AiOutcome:
        return self._generate(request, shutdown_event=None)

    def generate_with_shutdown(
        self, request: AiRequest, shutdown_event: threading.Event
    ) -> AiOutcome:
        """Generate while allowing a queued process-slot wait to shut down."""
        return self._generate(request, shutdown_event=shutdown_event)

    def _generate(self, request: AiRequest, *, shutdown_event: threading.Event | None) -> AiOutcome:
        prompt_bytes = _claude_code_prompt(request.system_prompt, request.prompt).encode("utf-8")
        if len(prompt_bytes) > MAX_STDIN_BYTES:
            return AiOutcome("invalid_output", error_category="input_too_large")

        self._assert_launch_allowed(request)

        binary = request.provider_options.get("binary")
        if not isinstance(binary, str) or not binary:
            raise RuntimeError("sync.ai.binary is required for provider 'claude_code'.")
        self._ensure_binary_version(
            binary,
            request.provider_options.get("env_passthrough", []),
        )
        self._require_option_support(
            binary,
            model=request.model,
            effort=request.provider_options.get("effort"),
            max_budget_usd=request.provider_options.get("max_budget_usd"),
        )

        process: subprocess.Popen[bytes] | None = None
        child_output: _BoundedChildOutput | None = None
        try:
            with self._process_slot(shutdown_event) as launch_epoch:
                if launch_epoch is None:
                    return AiOutcome("delivery_unknown", error_category="cancelled")
                with tempfile.TemporaryDirectory(prefix="drt-claude-code-") as workdir:
                    try:
                        child_env = _child_environment(
                            request.provider_options.get("env_passthrough", [])
                        )
                        # The CLI documents this variable as equivalent to
                        # --no-session-persistence.  Set it explicitly so a
                        # parent value cannot weaken the child boundary.
                        child_env[CLAUDE_CODE_SKIP_PROMPT_HISTORY_ENV] = "1"
                        # A queued request may have passed the first check while
                        # another Claude process held the semaphore. Re-check
                        # both kill switches and the executable identity at the
                        # final launch boundary.
                        self._assert_launch_allowed(request)
                        launch_runtime = self._ensure_binary_version(
                            binary,
                            request.provider_options.get("env_passthrough", []),
                        )
                        self._require_option_support(
                            binary,
                            model=request.model,
                            effort=request.provider_options.get("effort"),
                            max_budget_usd=request.provider_options.get("max_budget_usd"),
                        )
                        argv = self._argv(request, self._supported_flags.get(binary))
                        launch_path = launch_runtime["path"]
                        if not isinstance(launch_path, str):
                            return AiOutcome("retryable", error_category="launch_failure")

                        fingerprint_identity = _runtime_identity(launch_runtime)
                        warned_about_cache = False
                        cacheable = True

                        def mark_non_cacheable() -> None:
                            nonlocal cacheable, warned_about_cache
                            cacheable = False
                            if not warned_about_cache:
                                logger.warning(_CLAUDE_CODE_CACHE_WARNING)
                                warned_about_cache = True

                        pre_spawn_identity = _binary_identity(launch_path)

                        def verify_after_exit() -> None:
                            post_exit_identity = _binary_identity(launch_path)
                            if (
                                pre_spawn_identity is None
                                or fingerprint_identity is None
                                or pre_spawn_identity != fingerprint_identity
                                or post_exit_identity != pre_spawn_identity
                                or post_exit_identity != fingerprint_identity
                            ):
                                mark_non_cacheable()

                        def served(outcome: AiOutcome) -> AiOutcome:
                            return replace(
                                outcome,
                                runtime_fingerprint=launch_runtime,
                                cacheable=cacheable,
                            )

                        # Execute the same resolved path whose identity was
                        # captured at the final launch boundary.  The earlier
                        # preflight probe is only for cache lookup/guards.
                        argv[0] = launch_path
                        with self._process_lock:
                            if self._cancel_epoch != launch_epoch or (
                                shutdown_event is not None and shutdown_event.is_set()
                            ):
                                return AiOutcome("delivery_unknown", error_category="cancelled")
                            process = subprocess.Popen(
                                argv,
                                stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE,
                                cwd=Path(workdir),
                                env=child_env,
                                start_new_session=True,
                            )
                            self._running_processes[id(process)] = process
                            with _ALL_RUNNING_LOCK:
                                _ALL_RUNNING[id(process)] = process
                        if (
                            pre_spawn_identity is None
                            or fingerprint_identity is None
                            or pre_spawn_identity != fingerprint_identity
                        ):
                            mark_non_cacheable()
                    except OSError:
                        # No child exists, so no input could have been delivered.
                        return AiOutcome("retryable", error_category="launch_failure")
                    try:
                        child_output = _communicate_bounded(
                            process,
                            prompt_bytes,
                            _timeout_seconds(request.provider_options.get("timeout")),
                        )
                    except subprocess.TimeoutExpired:
                        _kill_process_group(process)
                        verify_after_exit()
                        return served(AiOutcome("delivery_unknown", error_category="timeout"))
                    except (OSError, ValueError):
                        # Popen succeeded: a write/read/close failure is ambiguous
                        # even if the exception happened before communicate returned.
                        _kill_process_group(process)
                        verify_after_exit()
                        return served(AiOutcome("delivery_unknown", error_category="io_failure"))
                    with self._process_lock:
                        cancelled = self._cancel_epoch != launch_epoch
                    if cancelled:
                        verify_after_exit()
                        return served(
                            AiOutcome("delivery_unknown", error_category="delivery_unknown")
                        )
                    verify_after_exit()
        except OSError as exc:
            if process is not None:
                logger.warning("Claude Code temporary workspace cleanup failed: %s", exc)
                if child_output is None:
                    return served(AiOutcome("delivery_unknown", error_category="cleanup_failure"))
            else:
                # Temporary-directory setup failed before a child existed.
                return AiOutcome("retryable", error_category="launch_failure")
        finally:
            self._unregister_process(process)

        assert child_output is not None
        if child_output.stdout_exceeded:
            return served(AiOutcome("invalid_output", error_category="output_too_large"))

        if process.returncode != 0:
            unknown_option = _unknown_option_name(child_output.stderr)
            if unknown_option is not None and unknown_option in argv:
                raise AiProviderError(
                    "Claude Code rejected a configured CLI option before sending the prompt.",
                    request_sent=False,
                    status_code=400,
                    error_code="invalid_cli_option",
                )
            if _login_refreshing(child_output.stderr):
                # The child was launched, so this diagnostic does not prove
                # that the request was never sent. Keep it as a row-level DLQ
                # outcome rather than replaying an ambiguous invocation.
                return served(
                    AiOutcome("delivery_unknown", error_category="login_refresh_conflict")
                )
            try:
                payload = parse_ai_output(child_output.stdout.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                payload = None
            if isinstance(payload, dict) and payload.get("is_error") is True:
                subtype = payload.get("subtype")
                if isinstance(subtype, str) and subtype in _CLAUDE_CODE_ERROR_SUBTYPES:
                    usage = AiUsage(total_cost_usd=_safe_cost(payload.get("total_cost_usd")))
                    return served(
                        AiOutcome(
                            "delivery_unknown",
                            usage=usage,
                            error_category=subtype,
                        )
                    )
            # Once Popen succeeded, communicate may have sent input even when
            # the child exits non-zero.  This is therefore never replayed.
            return served(AiOutcome("delivery_unknown", error_category="process_exit"))

        if child_output.write_failed:
            return served(AiOutcome("delivery_unknown", error_category="io_failure"))

        try:
            payload = parse_ai_output(child_output.stdout.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return served(AiOutcome("invalid_output", error_category="invalid_json"))
        if not isinstance(payload, dict):
            return served(AiOutcome("invalid_output", error_category="invalid_json"))

        usage = AiUsage(total_cost_usd=_safe_cost(payload.get("total_cost_usd")))
        if payload.get("is_error") is True and payload.get("stop_reason") == "refusal":
            return served(
                AiOutcome("refusal", usage=usage, stop_reason="refusal", error_category="refusal")
            )
        if payload.get("is_error") is True:
            status = payload.get("api_error_status")
            subtype = payload.get("subtype")
            if isinstance(status, int) and 400 <= status < 500 and status not in (408, 429):
                raise AiProviderError(
                    "Claude Code reported a fatal provider error.",
                    request_sent=True,
                    status_code=status,
                )
            if status == 429:  # rejected before any work
                return served(AiOutcome("retryable", usage=usage, error_category="provider_error"))
            if status == 408 or (isinstance(status, int) and status >= 500):
                return served(
                    AiOutcome("delivery_unknown", usage=usage, error_category="provider_error")
                )
            if isinstance(subtype, str) and subtype in _CLAUDE_CODE_ERROR_SUBTYPES:
                return served(
                    AiOutcome("invalid_output", usage=usage, error_category="provider_error")
                )
            return served(
                AiOutcome("delivery_unknown", usage=usage, error_category="provider_error")
            )
        if payload.get("subtype") != "success" or payload.get("is_error") is not False:
            return served(AiOutcome("invalid_output", usage=usage, error_category="invalid_output"))
        output = payload.get("structured_output")
        if not isinstance(output, dict):
            return served(AiOutcome("invalid_output", usage=usage, error_category="invalid_output"))
        try:
            valid = Draft202012Validator(request.output_schema).is_valid(output)
        except Exception:
            valid = False
        if not valid:
            return served(AiOutcome("invalid_output", usage=usage, error_category="invalid_output"))
        return served(AiOutcome("success", output=output, usage=usage, stop_reason="end_turn"))
