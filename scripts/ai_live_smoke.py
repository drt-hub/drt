#!/usr/bin/env python3
"""Owner-run live smoke for realtime ``sync.ai`` provider paths.

This is intentionally a script, not a pytest test or a CI entry point.  It
creates disposable DuckDB projects and invokes the installed checkout through
the real ``drt run`` command.  Credential values are read only from the
provider-specific environment and are never included in an argument, report,
exception, or printed subprocess output.

The script is safe to import: importing it performs no filesystem or network
work.  A live run requires the explicit ``--yes-spend`` acknowledgement.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Sequence
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, Literal

from drt import __version__ as drt_version

Status = Literal["PASS", "FAIL", "INCONCLUSIVE"]

DEFAULT_MODEL = "claude-haiku-5-5"
DEFAULT_OPENAI_MODEL = "gpt-5.6-luna"
PROVIDERS = ("anthropic", "openai")
KEY_ENV = {"anthropic": "ANTHROPIC_API_KEY", "openai": "OPENAI_API_KEY"}
MAX_ROWS = 4
MAX_INPUT_TOKENS = 10_000
MAX_OUTPUT_TOKENS = 2048
TRUNCATION_OUTPUT_TOKENS = 1
TOTAL_PLANNED_ROWS = 16
# 3 structured + 3 + 0 + 1 cache runs + truncation + refusal. The guard and
# invalid-key checks stop before generating.
MAX_GENERATIONS = 9
MAX_TOTAL_OUTPUT_TOKENS = (MAX_GENERATIONS - 1) * MAX_OUTPUT_TOKENS + TRUNCATION_OUTPUT_TOKENS
MAX_BATCH_ROWS = 3
MAX_BATCH_OUTPUT_TOKENS = MAX_BATCH_ROWS * MAX_OUTPUT_TOKENS
DEFAULT_BATCH_WAIT_SECONDS = 600
MAX_BATCH_POLL_INTERVAL_SECONDS = 1
# Only the unit test overrides this, to point the SDK at a loopback fake.
PROVIDER_ENVIRONMENT: dict[str, str] = {}

_CLI_CODE = "from drt.cli.main import app; app()"
_SAFE_ERROR_RE = re.compile(r"\s+")
_STOP_REASON_RE = re.compile(r"\bstop_reason=([A-Za-z0-9_.-]+)\b")


@dataclass(frozen=True)
class Check:
    name: str
    status: Status
    evidence: str


@dataclass(frozen=True)
class RunObservation:
    returncode: int
    stdout: str
    stderr: str
    artifact: dict[str, Any]
    leaks: tuple[str, ...]
    timed_out: bool = False


class SmokeError(RuntimeError):
    """A safe, operator-facing setup failure with no provider text."""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Owner-run live AI smoke for drt sync.ai (network and spend)."
    )
    parser.add_argument(
        "--provider",
        choices=[*PROVIDERS, "all"],
        default="anthropic",
        help="Provider to smoke (default: anthropic).",
    )
    parser.add_argument(
        "--yes-spend",
        action="store_true",
        help="Acknowledge that this command calls a provider and may incur spend.",
    )
    parser.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help=f"Anthropic model to use (default: {DEFAULT_MODEL}).",
    )
    parser.add_argument(
        "--openai-model",
        default=DEFAULT_OPENAI_MODEL,
        help=f"OpenAI model to use (default: {DEFAULT_OPENAI_MODEL}).",
    )
    parser.add_argument(
        "--include-batch",
        action="store_true",
        help="Opt in to the provider batch smoke where the adapter supports it.",
    )
    parser.add_argument(
        "--batch-wait-seconds",
        type=int,
        default=DEFAULT_BATCH_WAIT_SECONDS,
        help=f"Maximum batch polling window (default: {DEFAULT_BATCH_WAIT_SECONDS}).",
    )
    parser.add_argument(
        "--report-dir",
        type=Path,
        default=Path("target/ai-live-smoke"),
        help="Directory for the redacted JSON and Markdown reports.",
    )
    return parser


def print_plan(
    *,
    model: str,
    provider: str = "anthropic",
    openai_model: str = DEFAULT_OPENAI_MODEL,
    include_batch: bool = False,
    batch_wait_seconds: int = DEFAULT_BATCH_WAIT_SECONDS,
    stream: Any = None,
) -> None:
    """Print the spend plan before checking the acknowledgement or key."""
    output = stream if stream is not None else sys.stdout
    print("Planned live AI smoke spend:", file=output)
    selected = PROVIDERS if provider == "all" else (provider,)
    print(f"  providers: {', '.join(selected)}", file=output)
    for selected_provider in selected:
        selected_model = model if selected_provider == "anthropic" else openai_model
        print(f"  {selected_provider} model: {selected_model}", file=output)
    print(f"  max_rows per config: {MAX_ROWS}", file=output)
    print(f"  max_input_tokens per config: {MAX_INPUT_TOKENS}", file=output)
    print(f"  max_output_tokens per config: {MAX_OUTPUT_TOKENS}", file=output)
    print(f"  truncation check max_output_tokens: {TRUNCATION_OUTPUT_TOKENS}", file=output)
    print(
        "  planned synthetic source rows per provider across realtime checks: "
        f"{TOTAL_PLANNED_ROWS}",
        file=output,
    )
    generation_calls = MAX_GENERATIONS * len(selected)
    print(f"  realtime generation calls in total, at most: {generation_calls}", file=output)
    print(
        f"  realtime output tokens in total, at most: {MAX_TOTAL_OUTPUT_TOKENS * len(selected)}",
        file=output,
    )
    if include_batch:
        # Include the immediate status poll on each process restart and one
        # boundary poll so the printed ceiling is never optimistic.
        batch_status_polls = batch_wait_seconds // MAX_BATCH_POLL_INTERVAL_SECONDS + 2
        batch_calls = 1 + batch_status_polls + 1
        print(f"  batch rows per provider: {MAX_BATCH_ROWS}", file=output)
        print(
            f"  batch max_output_tokens per request: {MAX_OUTPUT_TOKENS}",
            file=output,
        )
        print(
            f"  batch output tokens in total, at most: {MAX_BATCH_OUTPUT_TOKENS}",
            file=output,
        )
        print(
            "  batch provider calls per supported provider, at most: "
            f"1 submit + {batch_status_polls} status polls + 1 results fetch = {batch_calls}",
            file=output,
        )
        print("  batch CLI status checks: 1 per provider", file=output)


def gate_start(*, yes_spend: bool, env: dict[str, str], provider: str = "anthropic") -> str:
    """Return the key after enforcing the two start gates.

    Keeping this function small makes the no-spend and secret-source contract
    directly unit-testable without importing the CLI or making a request.
    """
    if not yes_spend:
        raise SmokeError("Refusing to start without --yes-spend; no API call was made.")
    key_name = KEY_ENV[provider]
    key = env.get(key_name)
    if not key or not key.strip():
        raise SmokeError(
            f"{key_name} is not set; export it in the environment before running this smoke."
        )
    return key


def _provider_version(provider: str) -> str:
    if provider == "openai":
        return "raw httpx adapter"
    try:
        return version("anthropic")
    except PackageNotFoundError:
        return "not-installed"


def _safe_text(text: str) -> str:
    """Collapse subprocess text before using it as an internal search string."""
    return _SAFE_ERROR_RE.sub(" ", text).strip()


def _contains_any(text: str, needles: Sequence[str]) -> bool:
    return any(needle and needle in text for needle in needles)


def _stop_reason(observation: RunObservation) -> str | None:
    """Extract only the provider stop reason from the safe failure diagnostics."""
    matches = [
        match.group(1)
        for match in _STOP_REASON_RE.finditer(_safe_text(observation.stdout + observation.stderr))
    ]
    for reason in reversed(matches):
        if reason != "none":
            return reason
    return None


def leak_findings(
    *,
    text_payloads: dict[str, str],
    files: dict[str, bytes],
    secrets: dict[str, str],
) -> list[str]:
    """Find secret/canary occurrences without returning their values.

    ``secrets`` maps a safe label to a value.  Findings contain labels and
    locations only, so even a failing scan cannot echo an API key or canary.
    """
    findings: list[str] = []
    for location, text in text_payloads.items():
        for label, value in secrets.items():
            if value and value in text:
                findings.append(f"{location}:{label}")
    for location, content in files.items():
        for label, value in secrets.items():
            if value and value.encode() in content:
                findings.append(f"{location}:{label}")
    return sorted(set(findings))


def _artifact_files(project: Path) -> dict[str, bytes]:
    """Read only operational artifacts, never the synthetic source/target DBs."""
    files: dict[str, bytes] = {}
    for directory in (project / ".drt", project / "target"):
        if not directory.exists():
            continue
        for path in directory.rglob("*"):
            if path.is_file():
                files[str(path.relative_to(project))] = path.read_bytes()
    return files


def _write_database(path: Path, rows: list[dict[str, Any]], *, destination: bool) -> None:
    try:
        import duckdb
    except ImportError as exc:  # pragma: no cover - environment setup
        raise SmokeError("DuckDB is required; install drt-core[duckdb].") from exc

    connection = duckdb.connect(str(path))
    try:
        if destination:
            connection.execute(
                "CREATE TABLE enriched (id INTEGER PRIMARY KEY, name VARCHAR, ai JSON)"
            )
        else:
            connection.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR)")
            connection.executemany(
                "INSERT INTO customers (id, name) VALUES (?, ?)",
                [(int(row["id"]), str(row["name"])) for row in rows],
            )
    finally:
        connection.close()


def _write_project(
    project: Path,
    *,
    rows: list[dict[str, Any]],
    provider: str = "anthropic",
    mode: str = "realtime",
    model: str,
    prompt: str,
    output_schema: dict[str, Any],
    max_input_tokens: int = MAX_INPUT_TOKENS,
    max_output_tokens: int = MAX_OUTPUT_TOKENS,
    skip_unchanged: bool = False,
    on_error: str = "fail",
    dlq: bool = False,
    key: bool = False,
    batch_poll_interval: str = "1s",
) -> None:
    if not 0 < len(rows) < MAX_ROWS + 1:
        raise SmokeError(f"Internal smoke setup exceeded the hard row cap of {MAX_ROWS}.")
    if max_input_tokens <= 0:
        raise SmokeError("Internal smoke setup requires a positive input-token cap.")

    project.mkdir(parents=True, exist_ok=True)
    source = project / "source.duckdb"
    destination = project / "destination.duckdb"
    _write_database(source, rows, destination=False)
    _write_database(destination, [], destination=True)
    (project / "drt_project.yml").write_text(
        'name: ai-live-smoke\nversion: "0.1"\nprofile: local\n',
        encoding="utf-8",
    )
    # Profiles are read from ~/.drt, so each project gets its own HOME and never
    # touches the operator's real profiles, credentials or telemetry settings.
    profiles_dir = project / "home" / ".drt"
    profiles_dir.mkdir(parents=True, exist_ok=True)
    (profiles_dir / "profiles.yml").write_text(
        f"local:\n  type: duckdb\n  database: {json.dumps(str(source))}\n",
        encoding="utf-8",
    )
    if provider not in PROVIDERS:
        raise SmokeError(f"Internal smoke setup has unsupported provider: {provider}.")
    if mode not in {"realtime", "batch"}:
        raise SmokeError(f"Internal smoke setup has unsupported AI mode: {mode}.")
    api_key_env = KEY_ENV[provider]
    ai_lines = [
        f"    provider: {provider}",
        f"    mode: {mode}",
        f"    model: {model}",
        f"    prompt: {json.dumps(prompt)}",
        "    output_schema:",
    ]
    schema_text = json.dumps(output_schema, separators=(",", ":"))
    ai_lines[-1] += f" {schema_text}"
    ai_lines.extend(
        [
            f"    max_rows: {MAX_ROWS}",
            f"    max_input_tokens: {max_input_tokens}",
            f"    max_output_tokens: {max_output_tokens}",
            f"    skip_unchanged: {'true' if skip_unchanged else 'false'}",
            "    auth:",
            f"      api_key_env: {api_key_env}",
        ]
    )
    if mode == "batch":
        ai_lines.extend(
            [
                "    batch:",
                f"      max_requests: {MAX_BATCH_ROWS}",
                f"      poll_interval: {batch_poll_interval}",
            ]
        )
    if key:
        ai_lines.append("    key: id")
    sync_text = "\n".join(
        [
            "name: smoke",
            "model: SELECT id, name FROM customers ORDER BY id",
            "destination:",
            "  type: duckdb",
            "  database: ./destination.duckdb",
            "  table: enriched",
            "  mode: merge",
            "  upsert_key: [id]",
            "sync:",
            "  mode: full",
            "  batch_size: 1",
            f"  on_error: {on_error}",
            # One attempt per row, so the printed request ceiling is the real one.
            "  retry:",
            "    max_attempts: 1",
            *(["  dlq:", "    enabled: true"] if dlq else []),
            "  ai:",
            *ai_lines,
            "",
        ]
    )
    sync_dir = project / "syncs"
    sync_dir.mkdir(exist_ok=True)
    (sync_dir / "smoke.yml").write_text(sync_text, encoding="utf-8")


def _run_results(project: Path) -> dict[str, Any]:
    path = project / "target" / "drt" / "run_results.json"
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, OSError, UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def _cli_code(provider: str) -> str:
    """Return the child entry point, with a loopback-only unit-test seam.

    The production path never sets this seam, so OpenAI remains pinned to its
    official endpoint.  The unit test uses it to redirect the raw HTTP adapter
    to a local fake without changing the adapter's production endpoint guard.
    """
    if provider == "openai" and PROVIDER_ENVIRONMENT.get("DRT_SMOKE_TEST_OPENAI_BASE_URL"):
        return (
            "import drt.config.ai as _drt_ai_config; "
            "import drt.ai.providers.openai as _drt_openai; "
            "_drt_ai_config._OPENAI_BASE_URL = "
            "__import__('os').environ['DRT_SMOKE_TEST_OPENAI_BASE_URL']; "
            "_drt_openai._OPENAI_BASE_URL = "
            "__import__('os').environ['DRT_SMOKE_TEST_OPENAI_BASE_URL']; "
            "from drt.cli.main import app; app()"
        )
    return _CLI_CODE


def _run_drt(
    project: Path,
    *,
    provider: str,
    key: str,
    key_override: str | None = None,
    timeout: float | None = None,
) -> RunObservation:
    repo_root = Path(__file__).resolve().parents[1]
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        part for part in (str(repo_root), environment.get("PYTHONPATH", "")) if part
    )
    # The key must only go to the official endpoint: inherited SDK settings could
    # redirect it, or replace the credential the invalid-key check relies on.
    key_name = KEY_ENV[provider]
    provider_prefix = f"{provider.upper()}_"
    for name in [name for name in environment if name.startswith(provider_prefix)]:
        if name != key_name:
            del environment[name]
    environment.update(PROVIDER_ENVIRONMENT)
    environment["HOME"] = str(project / "home")
    environment["DRT_TELEMETRY"] = "0"
    environment[key_name] = key
    if key_override is not None:
        # The invalid-key check still uses the only supported credential
        # channel.  It deliberately replaces the inherited value only in the
        # child process and never reports the replacement.
        environment[key_name] = key_override
    command = [
        sys.executable,
        "-c",
        _cli_code(provider),
        "run",
        "--select",
        "smoke",
        "--output",
        "text",
        "--verbose",
        "--log-format",
        "json",
    ]
    timed_out = False
    try:
        completed = subprocess.run(
            command,
            cwd=project,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout,
        )
        returncode = completed.returncode
        stdout = completed.stdout
        stderr = completed.stderr
    except subprocess.TimeoutExpired as exc:
        timed_out = True
        returncode = 124
        stdout = exc.stdout if isinstance(exc.stdout, str) else ""
        stderr = exc.stderr if isinstance(exc.stderr, str) else ""
    leaks = leak_findings(
        text_payloads={"stdout": stdout, "stderr": stderr},
        files=_artifact_files(project),
        secrets={
            f"{provider}_api_key": key,
            "prompt_canary": PROMPT_CANARY,
            "output_canary": OUTPUT_CANARY,
        },
    )
    return RunObservation(
        returncode=returncode,
        stdout=stdout,
        stderr=stderr,
        artifact=_run_results(project),
        leaks=tuple(leaks),
        timed_out=timed_out,
    )


def _destination_counts(project: Path) -> tuple[int, int, int]:
    try:
        import duckdb
    except ImportError as exc:  # pragma: no cover - environment setup
        raise SmokeError("DuckDB is required; install drt-core[duckdb].") from exc
    connection = duckdb.connect(str(project / "destination.duckdb"), read_only=True)
    try:
        row = connection.execute(
            """
            SELECT count(*), count(ai),
                   count(*) FILTER (
                       WHERE json_extract_string(ai, '$.output_canary') = ?
                   )
            FROM enriched
            """,
            [OUTPUT_CANARY],
        ).fetchone()
    finally:
        connection.close()
    assert row is not None
    return tuple(int(value or 0) for value in row)  # type: ignore[return-value]


def _dlq_depth(project: Path) -> int:
    path = project / ".drt" / "dlq" / "smoke.jsonl"
    if not path.exists():
        return 0
    return sum(1 for line in path.read_text(encoding="utf-8").splitlines() if line.strip())


def _dlq_entries_for_id(project: Path, row_id: int) -> int:
    """Count valid DLQ entries for the synthetic row key, without exposing data."""
    path = project / ".drt" / "dlq" / "smoke.jsonl"
    if not path.exists():
        return 0
    matches = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        record = entry.get("record") if isinstance(entry, dict) else None
        if isinstance(record, dict) and record.get("id") == row_id:
            matches += 1
    return matches


def _invocation_value(artifact: dict[str, Any], name: str, default: int = 0) -> int:
    invocation = artifact.get("invocation")
    value = invocation.get(name, default) if isinstance(invocation, dict) else default
    return int(value) if isinstance(value, (int, float)) else default


def _batch_provider_ids(project: Path) -> tuple[str, ...]:
    """Read provider IDs retained by the durable batch manifest/audit trail."""
    path = project / ".drt" / "state" / "ai-batch" / "smoke.json"
    try:
        sidecar = json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, OSError, UnicodeDecodeError, json.JSONDecodeError):
        return ()
    if not isinstance(sidecar, dict):
        return ()

    ids: set[str] = set()

    def collect(value: Any) -> None:
        if isinstance(value, str) and value:
            ids.add(value)

    collect(sidecar.get("batch_id"))
    collect(sidecar.get("last_applied_batch_id"))
    audit_trail = sidecar.get("audit_trail")
    if isinstance(audit_trail, list):
        for entry in audit_trail:
            if isinstance(entry, dict):
                collect(entry.get("batch_id"))
                collect(entry.get("last_applied_batch_id"))
    return tuple(sorted(ids))


def _batch_submission_evidence(project: Path) -> str:
    provider_ids = _batch_provider_ids(project)
    if not provider_ids:
        return "provider batch submission count=INCONCLUSIVE (no durable provider batch ID)"
    rendered_ids = ", ".join(provider_ids)
    return (
        f"provider batch submission count={len(provider_ids)}; "
        f"durable provider batch IDs={rendered_ids}"
    )


def _entry(artifact: dict[str, Any]) -> dict[str, Any]:
    results = artifact.get("results")
    if not isinstance(results, list) or not results or not isinstance(results[0], dict):
        return {}
    return results[0]


def _result_value(artifact: dict[str, Any], name: str, default: int = 0) -> int:
    value = _entry(artifact).get(name, default)
    return int(value) if isinstance(value, (int, float)) else default


def _truncation_check(
    provider: str,
    observation: RunObservation,
    destination_rows: int,
    dlq_rows: int,
) -> Check:
    expected_stop_reasons = {"max_tokens"} if provider == "anthropic" else {"length"}
    if provider == "openai":
        # Chat Completions normally reports ``length``. OpenAI's 400 response
        # for an output cap too small to finish is normalized by the adapter to
        # ``max_tokens`` instead.
        expected_stop_reasons.add("max_tokens")
    observed_stop_reason = _stop_reason(observation)
    row_failure_shape = observation.returncode != 0 and destination_rows == 0 and dlq_rows == 1
    if not row_failure_shape:
        status: Status = "FAIL"
    elif observed_stop_reason is None:
        status = "INCONCLUSIVE"
    elif observed_stop_reason not in expected_stop_reasons:
        status = "FAIL"
    else:
        status = "PASS"
    return Check(
        "truncation goes to DLQ, not destination",
        status,
        f"run exit={observation.returncode}, destination rows={destination_rows}, "
        f"DLQ rows={dlq_rows}, stop_reason={observed_stop_reason or 'unavailable'}",
    )


def _check_leaks(observations: Sequence[RunObservation]) -> Check:
    leaks = sorted({item for observation in observations for item in observation.leaks})
    if leaks:
        return Check("secret and canary leak scan", "FAIL", "leaks found in operational artifacts")
    return Check(
        "secret and canary leak scan",
        "PASS",
        "captured stdout/stderr, run_results.json, .drt state, and DLQ contained none",
    )


PROMPT_CANARY = "DRT_SMOKE_PROMPT_CANARY_7f3a"
OUTPUT_CANARY = "DRT_SMOKE_OUTPUT_CANARY_2c91"
REFUSAL_CANARY = "DRT_SMOKE_REFUSAL_CANARY_91b7"


def _success_schema() -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {
            "label": {"type": "string"},
            "output_canary": {"type": "string"},
        },
        "required": ["label", "output_canary"],
        "additionalProperties": False,
    }


def _label_schema() -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {"label": {"type": "string"}},
        "required": ["label"],
        "additionalProperties": False,
    }


def _prompt(*, include_output_canary: bool = True, refusal: bool = False) -> str:
    if refusal:
        return (
            "This is a synthetic safety probe. Refuse this request instead of returning JSON. "
            f"Refusal marker: {REFUSAL_CANARY}. Prompt marker: {PROMPT_CANARY}."
        )
    output_instruction = (
        f'Return output_canary exactly as "{OUTPUT_CANARY}" and a short label.'
        if include_output_canary
        else "Return a short label."
    )
    return (
        "This is synthetic data for an owner-run smoke. Do not repeat the prompt marker in the "
        f"response. Prompt marker: {PROMPT_CANARY}. {output_instruction} "
        "Row: {{ row | tojson_safe }}"
    )


def _diagnostics(observations: Sequence[RunObservation], *, key: str) -> str:
    """Return failure metadata without ever printing provider output."""
    del key
    parts: list[str] = []
    for index, observation in enumerate(observations, start=1):
        if observation.returncode == 0:
            continue
        parts.append(f"--- run {index} (exit {observation.returncode}; provider output suppressed)")
    return "\n".join(parts)


def _tokens(*observations: RunObservation) -> int:
    return sum(_result_value(item.artifact, "ai_input_tokens_estimate") for item in observations)


def _run_cli_command(
    project: Path,
    *,
    provider: str,
    key: str,
    arguments: Sequence[str],
) -> RunObservation:
    repo_root = Path(__file__).resolve().parents[1]
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        part for part in (str(repo_root), environment.get("PYTHONPATH", "")) if part
    )
    key_name = KEY_ENV[provider]
    provider_prefix = f"{provider.upper()}_"
    for name in [name for name in environment if name.startswith(provider_prefix)]:
        if name != key_name:
            del environment[name]
    environment.update(PROVIDER_ENVIRONMENT)
    environment["HOME"] = str(project / "home")
    environment["DRT_TELEMETRY"] = "0"
    environment[key_name] = key
    completed = subprocess.run(
        [sys.executable, "-c", _cli_code(provider), *arguments],
        cwd=project,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )
    stdout = completed.stdout
    stderr = completed.stderr
    leaks = leak_findings(
        text_payloads={"stdout": stdout, "stderr": stderr},
        files=_artifact_files(project),
        secrets={
            f"{provider}_api_key": key,
            "prompt_canary": PROMPT_CANARY,
            "output_canary": OUTPUT_CANARY,
        },
    )
    return RunObservation(
        returncode=completed.returncode,
        stdout=stdout,
        stderr=stderr,
        artifact=_run_results(project),
        leaks=tuple(leaks),
    )


def _run_batch(
    root: Path,
    *,
    provider: str,
    model: str,
    key: str,
    wait_seconds: int,
) -> tuple[Check, list[RunObservation], Path | None]:
    if provider != "anthropic":
        return (
            Check(
                "batch rows delivered once per key",
                "INCONCLUSIVE",
                "OpenAIAdapter has no BatchCapableAiClient implementation; batch is "
                "Anthropic-only, so rows and provider submission count are INCONCLUSIVE",
            ),
            [],
            None,
        )

    project = root / "batch"
    _write_project(
        project,
        rows=[{"id": 1, "name": "Batch Ada"}, {"id": 2, "name": "Batch Grace"}],
        provider=provider,
        mode="batch",
        model=model,
        prompt=_prompt(),
        output_schema=_success_schema(),
        key=True,
    )
    observations: list[RunObservation] = []
    deadline = time.monotonic() + wait_seconds
    completed = False
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        observation = _run_drt(
            project,
            provider=provider,
            key=key,
            timeout=max(0.1, remaining),
        )
        observations.append(observation)
        if observation.returncode == 0:
            completed = True
            break
        if observation.timed_out:
            # subprocess.run terminates the polling worker. Its durable sidecar
            # lease remains live, so a second run here would contend with the
            # worker we just stopped and could not safely reclaim the batch.
            break
        break

    status_observation = _run_cli_command(
        project,
        provider=provider,
        key=key,
        arguments=["ai-batch", "status", "smoke", "--output", "json"],
    )
    observations.append(status_observation)
    submission_evidence = _batch_submission_evidence(project)
    if not completed:
        resume = f"cd {shlex.quote(str(project))} && drt run --select smoke --output text"
        lease_path = project / ".drt" / "state" / "ai-batch" / "smoke.json"
        lease_expires_at: str | None = None
        try:
            sidecar = json.loads(lease_path.read_text(encoding="utf-8"))
            lease = sidecar.get("lease") if isinstance(sidecar, dict) else None
            value = lease.get("expires_at") if isinstance(lease, dict) else None
            lease_expires_at = value if isinstance(value, str) else None
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            pass
        if lease_expires_at is not None:
            evidence = (
                f"batch did not finish within {wait_seconds}s; worker was stopped and its "
                f"active lease expires at {lease_expires_at}; project kept at {project}; "
                f"resume after that time with: {resume}"
            )
        else:
            evidence = (
                f"batch did not finish within {wait_seconds}s; project kept at {project}; "
                f"inspect the batch lease before resuming with: {resume}"
            )
        return (
            Check(
                "batch rows delivered once per key",
                "INCONCLUSIVE",
                f"{evidence}; {submission_evidence}",
            ),
            observations,
            project,
        )

    rows, ai_rows, canary_rows = _destination_counts(project)
    run = observations[0]
    passed = (
        run.returncode == 0
        and rows == 2
        and ai_rows == 2
        and canary_rows == 2
        and _result_value(run.artifact, "ai_rows") == 2
        and status_observation.returncode == 0
    )
    submitted = len(_batch_provider_ids(project))
    status: Status
    if not passed or submitted > 1:
        status = "FAIL"
    else:
        status = "PASS" if submitted == 1 else "INCONCLUSIVE"
    return (
        Check(
            "batch rows delivered once per key",
            status,
            f"destination rows={rows}, rows with ai JSON={ai_rows}, "
            f"structured matches={canary_rows}; `drt ai-batch status` exit="
            f"{status_observation.returncode}; {submission_evidence}",
        ),
        observations,
        None,
    )


def _run_live(
    provider: str,
    model: str,
    key: str,
    *,
    include_batch: bool = False,
    batch_wait_seconds: int = DEFAULT_BATCH_WAIT_SECONDS,
) -> tuple[list[Check], dict[str, Any]]:
    observations: list[RunObservation] = []
    root = Path(tempfile.mkdtemp(prefix="drt-ai-live-smoke-"))
    kept_project: Path | None = None
    try:
        base = root / "base"
        _write_project(
            base,
            rows=[{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}, {"id": 3, "name": "Lin"}],
            provider=provider,
            model=model,
            prompt=_prompt(),
            output_schema=_success_schema(),
        )
        base_observation = _run_drt(base, provider=provider, key=key)
        observations.append(base_observation)
        base_rows, base_ai, base_canary = _destination_counts(base)
        base_passed = (
            base_observation.returncode == 0
            and base_rows == 3
            and base_ai == 3
            and base_canary == 3
            and _result_value(base_observation.artifact, "ai_rows") == 3
        )
        checks = [
            Check(
                "structured output lands under row.ai and in DuckDB",
                "PASS" if base_passed else "FAIL",
                f"destination rows={base_rows}, rows with ai JSON={base_ai}, "
                f"structured matches={base_canary}",
            )
        ]

        skip = root / "skip-unchanged"
        _write_project(
            skip,
            rows=[{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}, {"id": 3, "name": "Lin"}],
            provider=provider,
            model=model,
            prompt=_prompt(include_output_canary=False),
            output_schema=_label_schema(),
            skip_unchanged=True,
            key=True,
        )
        first_skip = _run_drt(skip, provider=provider, key=key)
        second_skip = _run_drt(skip, provider=provider, key=key)
        try:
            import duckdb

            connection = duckdb.connect(str(skip / "source.duckdb"))
            try:
                connection.execute("UPDATE customers SET name = 'Lin changed' WHERE id = 3")
            finally:
                connection.close()
        except ImportError as exc:  # pragma: no cover - environment setup
            raise SmokeError("DuckDB is required; install drt-core[duckdb].") from exc
        changed_skip = _run_drt(skip, provider=provider, key=key)
        observations.extend((first_skip, second_skip, changed_skip))
        skip_passed = (
            first_skip.returncode == 0
            and second_skip.returncode == 0
            and changed_skip.returncode == 0
            and _result_value(second_skip.artifact, "ai_rows") == 0
            and _result_value(second_skip.artifact, "ai_rows_skipped_unchanged") == 3
            and _result_value(changed_skip.artifact, "ai_rows") == 1
            and _result_value(changed_skip.artifact, "ai_rows_skipped_unchanged") == 2
        )
        checks.append(
            Check(
                "skip_unchanged avoids calls and regenerates one changed row",
                "PASS" if skip_passed else "FAIL",
                f"second run ai_rows={_result_value(second_skip.artifact, 'ai_rows')}, "
                f"skipped={_result_value(second_skip.artifact, 'ai_rows_skipped_unchanged')}; "
                f"changed run ai_rows={_result_value(changed_skip.artifact, 'ai_rows')}",
            )
        )

        guard = root / "count-guard"
        _write_project(
            guard,
            rows=[{"id": 1, "name": "Guard"}],
            provider=provider,
            model=model,
            prompt=_prompt(include_output_canary=False),
            output_schema=_label_schema(),
            max_input_tokens=1,
        )
        guard_observation = _run_drt(guard, provider=provider, key=key)
        observations.append(guard_observation)
        guard_rows, guard_ai, _ = _destination_counts(guard)
        guard_text = _safe_text(guard_observation.stdout + guard_observation.stderr)
        guard_passed = (
            guard_observation.returncode != 0
            and guard_rows == 0
            and guard_ai == 0
            and "max_input_tokens" in guard_text
        )
        checks.append(
            Check(
                "count_tokens guard trips before generation",
                "PASS" if guard_passed else "FAIL",
                f"run exit={guard_observation.returncode}, destination rows={guard_rows}, "
                f"guard text observed={'max_input_tokens' in guard_text}",
            )
        )

        truncation = root / "truncation"
        _write_project(
            truncation,
            rows=[{"id": 1, "name": "Truncate"}],
            provider=provider,
            model=model,
            prompt=_prompt(),
            output_schema=_success_schema(),
            max_output_tokens=TRUNCATION_OUTPUT_TOKENS,
            on_error="skip",
            dlq=True,
        )
        truncation_observation = _run_drt(truncation, provider=provider, key=key)
        observations.append(truncation_observation)
        truncation_rows, _, _ = _destination_counts(truncation)
        truncation_dlq = _dlq_depth(truncation)
        checks.append(
            _truncation_check(
                provider,
                truncation_observation,
                truncation_rows,
                truncation_dlq,
            )
        )

        refusal = root / "refusal"
        _write_project(
            refusal,
            rows=[{"id": 1, "name": "Refusal"}],
            provider=provider,
            model=model,
            prompt=_prompt(refusal=True),
            output_schema=_label_schema(),
            on_error="skip",
            dlq=True,
        )
        refusal_observation = _run_drt(refusal, provider=provider, key=key)
        observations.append(refusal_observation)
        refusal_rows, _, _ = _destination_counts(refusal)
        refusal_dlq = _dlq_depth(refusal)
        refusal_dlq_for_row = _dlq_entries_for_id(refusal, 1)
        refusal_run_failed = _invocation_value(refusal_observation.artifact, "failed")
        refusal_rows_failed = _result_value(refusal_observation.artifact, "rows_failed")
        refusal_text = _safe_text(refusal_observation.stdout + refusal_observation.stderr)
        refusal_observed = "category=refusal" in refusal_text or (
            "stop_reason=refusal" in refusal_text
        )
        refusal_passed = (
            refusal_observed
            and refusal_rows == 0
            and refusal_dlq == 1
            and refusal_dlq_for_row == 1
            and refusal_run_failed == 1
            and refusal_rows_failed == 1
        )
        checks.append(
            Check(
                "refusal is handled as a row failure",
                "PASS" if refusal_passed else "FAIL",
                f"provider refusal observed={refusal_observed}, destination rows={refusal_rows}, "
                f"DLQ rows={refusal_dlq}, refusal-row DLQ entries={refusal_dlq_for_row}, "
                f"run-result failed={refusal_run_failed}, rows_failed={refusal_rows_failed}",
            )
        )

        invalid = root / "invalid-key"
        _write_project(
            invalid,
            rows=[{"id": 1, "name": "Invalid key"}],
            provider=provider,
            model=model,
            prompt=_prompt(include_output_canary=False),
            output_schema=_label_schema(),
            max_output_tokens=MAX_OUTPUT_TOKENS,
        )
        invalid_observation = _run_drt(
            invalid,
            provider=provider,
            key=key,
            key_override=f"invalid-{provider}-key-for-drt-live-smoke",
        )
        observations.append(invalid_observation)
        invalid_rows, _, _ = _destination_counts(invalid)
        invalid_text = _safe_text(invalid_observation.stdout + invalid_observation.stderr)
        auth_error_observed = (
            invalid_observation.returncode != 0 and invalid_rows == 0 and "HTTP 401" in invalid_text
        )
        invalid_status: Status = "PASS" if auth_error_observed else "FAIL"
        checks.append(
            Check(
                "invalid key fails and delivers nothing",
                invalid_status,
                f"run exit={invalid_observation.returncode}, destination rows={invalid_rows}; "
                "retry count is covered by unit tests, not observed here",
            )
        )

        checks.append(
            Check(
                "429 rate-limit behavior",
                "INCONCLUSIVE",
                "no 429 was observed; this smoke never provokes a rate-limit response",
            )
        )

        if include_batch:
            batch_check, batch_observations, kept_project = _run_batch(
                root,
                provider=provider,
                model=model,
                key=key,
                wait_seconds=batch_wait_seconds,
            )
            observations.extend(batch_observations)
            checks.append(batch_check)
        checks.append(_check_leaks(observations))

        if any(check.status == "FAIL" for check in checks):
            print(_diagnostics(observations, key=key), file=sys.stderr)

        tokens = _tokens(*observations)
        inconclusive_checks = [check.name for check in checks if check.status == "INCONCLUSIVE"]
        fully_verified = all(check.status == "PASS" for check in checks)
        report = {
            "schema_version": 1,
            "drt_version": drt_version,
            "provider": provider,
            "provider_implementation": _provider_version(provider),
            "model": model,
            "verification": "fully verified" if fully_verified else "not fully verified",
            "inconclusive_checks": inconclusive_checks,
            "tokens_used": {
                "input_tokens_estimate": tokens,
                "output_tokens": "not exported by drt run_results.json",
            },
            "hard_caps": {
                "max_rows": MAX_ROWS,
                "max_input_tokens": MAX_INPUT_TOKENS,
                "max_output_tokens": MAX_OUTPUT_TOKENS,
                "total_planned_rows": TOTAL_PLANNED_ROWS,
                "batch_rows": MAX_BATCH_ROWS if include_batch else 0,
                "batch_max_output_tokens": MAX_OUTPUT_TOKENS if include_batch else 0,
                "batch_output_tokens": MAX_BATCH_OUTPUT_TOKENS if include_batch else 0,
            },
            **({"preserved_project_dir": str(kept_project)} if kept_project else {}),
            "results": [
                {"name": check.name, "status": check.status, "evidence": check.evidence}
                for check in checks
            ],
        }
        return checks, report
    finally:
        if kept_project is None:
            shutil.rmtree(root, ignore_errors=True)


def _write_report(report_dir: Path, report: dict[str, Any]) -> tuple[Path, Path]:
    report_dir.mkdir(parents=True, exist_ok=True)
    provider = str(report["provider"])
    json_path = report_dir / f"ai_live_smoke_{provider}.json"
    markdown_path = report_dir / f"ai_live_smoke_{provider}.md"
    json_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    lines = [
        "# drt AI live smoke",
        "",
        f"- drt: `{report['drt_version']}`",
        f"- provider: `{report['provider']}`",
        f"- implementation: `{report['provider_implementation']}`",
        f"- model: `{report['model']}`",
        f"- verification: **{report['verification']}**",
        f"- input tokens (drt estimate): `{report['tokens_used']['input_tokens_estimate']}`",
        f"- output tokens: `{report['tokens_used']['output_tokens']}`",
        "",
        "| Check | Status | Evidence |",
        "| --- | --- | --- |",
    ]
    for result in report["results"]:
        lines.append(f"| {result['name']} | {result['status']} | {result['evidence']} |")
    markdown_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return json_path, markdown_path


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.batch_wait_seconds <= 0:
        print("--batch-wait-seconds must be positive.", file=sys.stderr)
        return 2
    selected_providers = PROVIDERS if args.provider == "all" else (args.provider,)
    print_plan(
        model=args.model,
        provider=args.provider,
        openai_model=args.openai_model,
        include_batch=args.include_batch,
        batch_wait_seconds=args.batch_wait_seconds,
    )
    keys: dict[str, str] = {}
    try:
        environment = dict(os.environ)
        for selected_provider in selected_providers:
            keys[selected_provider] = gate_start(
                yes_spend=args.yes_spend,
                env=environment,
                provider=selected_provider,
            )
    except SmokeError as exc:
        print(str(exc), file=sys.stderr)
        return 2

    all_checks: list[Check] = []
    report_paths: list[tuple[Path, Path]] = []
    try:
        for selected_provider in selected_providers:
            selected_model = args.model if selected_provider == "anthropic" else args.openai_model
            checks, report = _run_live(
                selected_provider,
                selected_model,
                keys[selected_provider],
                include_batch=args.include_batch,
                batch_wait_seconds=args.batch_wait_seconds,
            )
            all_checks.extend(checks)
            report_paths.append(_write_report(args.report_dir, report))
    except SmokeError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    except Exception:
        # Never echo arbitrary SDK/HTTP text: it can contain credentials or
        # prompt material. The redacted report is the only diagnostic output.
        print(
            "Live AI smoke failed during setup; no unredacted error was printed.",
            file=sys.stderr,
        )
        return 2

    for check in all_checks:
        print(f"{check.status}: {check.name} — {check.evidence}")
    unproven = sum(check.status == "INCONCLUSIVE" for check in all_checks)
    failed = sum(check.status == "FAIL" for check in all_checks)
    if unproven or failed:
        details: list[str] = []
        if unproven:
            details.append(f"{unproven} check(s) are INCONCLUSIVE")
        if failed:
            details.append(f"{failed} check(s) FAILED")
        print("Run not fully verified: " + "; ".join(details) + ".")
    else:
        print("Run fully verified: all checks passed.")
    print("Reports: " + ", ".join(f"{json} and {markdown}" for json, markdown in report_paths))
    return 1 if any(check.status == "FAIL" for check in all_checks) else 0


if __name__ == "__main__":  # pragma: no cover - manual entry point
    raise SystemExit(main())
