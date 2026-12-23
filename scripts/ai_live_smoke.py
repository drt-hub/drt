#!/usr/bin/env python3
"""Owner-run live smoke for the realtime ``sync.ai`` Anthropic path.

This is intentionally a script, not a pytest test or a CI entry point.  It
creates disposable DuckDB projects and invokes the installed checkout through
the real ``drt run`` command.  The only credential source is
``ANTHROPIC_API_KEY``; the value is never included in an argument, report,
exception, or printed subprocess output.

The script is safe to import: importing it performs no filesystem or network
work.  A live run requires the explicit ``--yes-spend`` acknowledgement.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, Literal

from drt import __version__ as drt_version

Status = Literal["PASS", "FAIL", "INCONCLUSIVE"]

DEFAULT_MODEL = "claude-haiku-5-5"
MAX_ROWS = 4
MAX_INPUT_TOKENS = 10_000
MAX_OUTPUT_TOKENS = 128
TRUNCATION_OUTPUT_TOKENS = 1
TOTAL_PLANNED_ROWS = 16
# 3 structured + 3 + 0 + 1 cache runs + truncation + refusal. The guard and
# invalid-key checks stop before generating.
MAX_GENERATIONS = 9
MAX_TOTAL_OUTPUT_TOKENS = (MAX_GENERATIONS - 1) * MAX_OUTPUT_TOKENS + TRUNCATION_OUTPUT_TOKENS
# Only the unit test overrides this, to point the SDK at a loopback fake.
PROVIDER_ENVIRONMENT: dict[str, str] = {}

_CLI_CODE = "from drt.cli.main import app; app()"
_SAFE_ERROR_RE = re.compile(r"\s+")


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


class SmokeError(RuntimeError):
    """A safe, operator-facing setup failure with no provider text."""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Owner-run live Anthropic smoke for drt sync.ai (network and spend)."
    )
    parser.add_argument(
        "--yes-spend",
        action="store_true",
        help="Acknowledge that this command calls Anthropic and may incur spend.",
    )
    parser.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help=f"Anthropic model to use (default: {DEFAULT_MODEL}).",
    )
    parser.add_argument(
        "--report-dir",
        type=Path,
        default=Path("target/ai-live-smoke"),
        help="Directory for the redacted JSON and Markdown reports.",
    )
    return parser


def print_plan(*, model: str, stream: Any = None) -> None:
    """Print the spend plan before checking the acknowledgement or key."""
    output = stream if stream is not None else sys.stdout
    print("Planned live AI smoke spend:", file=output)
    print(f"  model: {model}", file=output)
    print(f"  max_rows per config: {MAX_ROWS}", file=output)
    print(f"  max_input_tokens per config: {MAX_INPUT_TOKENS}", file=output)
    print(f"  max_output_tokens per config: {MAX_OUTPUT_TOKENS}", file=output)
    print(f"  truncation check max_output_tokens: {TRUNCATION_OUTPUT_TOKENS}", file=output)
    print(f"  planned synthetic source rows across checks: {TOTAL_PLANNED_ROWS}", file=output)
    print(f"  generation calls in total, at most: {MAX_GENERATIONS}", file=output)
    print(f"  output tokens in total, at most: {MAX_TOTAL_OUTPUT_TOKENS}", file=output)


def gate_start(*, yes_spend: bool, env: dict[str, str]) -> str:
    """Return the key after enforcing the two start gates.

    Keeping this function small makes the no-spend and secret-source contract
    directly unit-testable without importing the CLI or making a request.
    """
    if not yes_spend:
        raise SmokeError("Refusing to start without --yes-spend; no API call was made.")
    key = env.get("ANTHROPIC_API_KEY")
    if not key or not key.strip():
        raise SmokeError(
            "ANTHROPIC_API_KEY is not set; export it in the environment before running this smoke."
        )
    return key


def _provider_version() -> str:
    try:
        return version("anthropic")
    except PackageNotFoundError:
        return "not-installed"


def _safe_text(text: str) -> str:
    """Collapse subprocess text before using it as an internal search string."""
    return _SAFE_ERROR_RE.sub(" ", text).strip()


def _contains_any(text: str, needles: Sequence[str]) -> bool:
    return any(needle and needle in text for needle in needles)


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
    model: str,
    prompt: str,
    output_schema: dict[str, Any],
    max_input_tokens: int = MAX_INPUT_TOKENS,
    max_output_tokens: int = MAX_OUTPUT_TOKENS,
    skip_unchanged: bool = False,
    on_error: str = "fail",
    dlq: bool = False,
    key: bool = False,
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
    ai_lines = [
        "    provider: anthropic",
        "    mode: realtime",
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
            "      api_key_env: ANTHROPIC_API_KEY",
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


def _run_drt(project: Path, *, key: str, key_override: str | None = None) -> RunObservation:
    repo_root = Path(__file__).resolve().parents[1]
    environment = os.environ.copy()
    environment["PYTHONPATH"] = os.pathsep.join(
        part for part in (str(repo_root), environment.get("PYTHONPATH", "")) if part
    )
    # The key must only go to the official endpoint: inherited SDK settings could
    # redirect it, or replace the credential the invalid-key check relies on.
    for name in [name for name in environment if name.startswith("ANTHROPIC_")]:
        if name != "ANTHROPIC_API_KEY":
            del environment[name]
    environment.update(PROVIDER_ENVIRONMENT)
    environment["HOME"] = str(project / "home")
    environment["DRT_TELEMETRY"] = "0"
    if key_override is not None:
        # The invalid-key check still uses the only supported credential
        # channel.  It deliberately replaces the inherited value only in the
        # child process and never reports the replacement.
        environment["ANTHROPIC_API_KEY"] = key_override
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            _CLI_CODE,
            "run",
            "--select",
            "smoke",
            "--output",
            "text",
            "--verbose",
            "--log-format",
            "json",
        ],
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
            "anthropic_api_key": key,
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


def _entry(artifact: dict[str, Any]) -> dict[str, Any]:
    results = artifact.get("results")
    if not isinstance(results, list) or not results or not isinstance(results[0], dict):
        return {}
    return results[0]


def _result_value(artifact: dict[str, Any], name: str, default: int = 0) -> int:
    value = _entry(artifact).get(name, default)
    return int(value) if isinstance(value, (int, float)) else default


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
            f"Prompt marker: {PROMPT_CANARY}."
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
    """Child output of failed runs with the key and canaries removed.

    The data is synthetic, so once those are gone the text is safe to show.
    """
    parts: list[str] = []
    for index, observation in enumerate(observations, start=1):
        if observation.returncode == 0:
            continue
        text = observation.stdout + observation.stderr
        for secret in (key, PROMPT_CANARY, OUTPUT_CANARY):
            text = text.replace(secret, "[redacted]")
        parts.append(f"--- run {index} (exit {observation.returncode})\n{text[-1500:].strip()}")
    return "\n".join(parts)


def _tokens(*observations: RunObservation) -> int:
    return sum(_result_value(item.artifact, "ai_input_tokens_estimate") for item in observations)


def _run_live(model: str, key: str) -> tuple[list[Check], dict[str, Any]]:
    observations: list[RunObservation] = []
    with tempfile.TemporaryDirectory(prefix="drt-ai-live-smoke-") as temporary:
        root = Path(temporary)

        base = root / "base"
        _write_project(
            base,
            rows=[{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}, {"id": 3, "name": "Lin"}],
            model=model,
            prompt=_prompt(),
            output_schema=_success_schema(),
        )
        base_observation = _run_drt(base, key=key)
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
            model=model,
            prompt=_prompt(include_output_canary=False),
            output_schema=_label_schema(),
            skip_unchanged=True,
            key=True,
        )
        first_skip = _run_drt(skip, key=key)
        second_skip = _run_drt(skip, key=key)
        try:
            import duckdb

            connection = duckdb.connect(str(skip / "source.duckdb"))
            try:
                connection.execute("UPDATE customers SET name = 'Lin changed' WHERE id = 3")
            finally:
                connection.close()
        except ImportError as exc:  # pragma: no cover - environment setup
            raise SmokeError("DuckDB is required; install drt-core[duckdb].") from exc
        changed_skip = _run_drt(skip, key=key)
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
            model=model,
            prompt=_prompt(include_output_canary=False),
            output_schema=_label_schema(),
            max_input_tokens=1,
        )
        guard_observation = _run_drt(guard, key=key)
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
            model=model,
            prompt=_prompt(),
            output_schema=_success_schema(),
            max_output_tokens=TRUNCATION_OUTPUT_TOKENS,
            on_error="skip",
            dlq=True,
        )
        truncation_observation = _run_drt(truncation, key=key)
        observations.append(truncation_observation)
        truncation_rows, _, _ = _destination_counts(truncation)
        truncation_dlq = _dlq_depth(truncation)
        truncation_text = _safe_text(truncation_observation.stdout + truncation_observation.stderr)
        truncation_passed = (
            truncation_observation.returncode != 0
            and truncation_rows == 0
            and truncation_dlq == 1
            and "stop_reason=max_tokens" in truncation_text
        )
        checks.append(
            Check(
                "truncation goes to DLQ, not destination",
                "PASS" if truncation_passed else "FAIL",
                f"run exit={truncation_observation.returncode}, "
                f"destination rows={truncation_rows}, "
                f"DLQ rows={truncation_dlq}",
            )
        )

        refusal = root / "refusal"
        _write_project(
            refusal,
            rows=[{"id": 1, "name": "Refusal"}],
            model=model,
            prompt=_prompt(refusal=True),
            output_schema=_label_schema(),
            on_error="skip",
            dlq=True,
        )
        refusal_observation = _run_drt(refusal, key=key)
        observations.append(refusal_observation)
        refusal_rows, _, _ = _destination_counts(refusal)
        refusal_text = _safe_text(refusal_observation.stdout + refusal_observation.stderr)
        refusal_observed = "category=refusal" in refusal_text or (
            "stop_reason=refusal" in refusal_text
        )
        refusal_status: Status = "PASS" if refusal_observed else "INCONCLUSIVE"
        checks.append(
            Check(
                "refusal is handled as a row failure",
                refusal_status,
                f"provider refusal observed={refusal_observed}, destination rows={refusal_rows}; "
                "a non-refusal model response is inconclusive",
            )
        )

        invalid = root / "invalid-key"
        _write_project(
            invalid,
            rows=[{"id": 1, "name": "Invalid key"}],
            model=model,
            prompt=_prompt(include_output_canary=False),
            output_schema=_label_schema(),
            max_output_tokens=MAX_OUTPUT_TOKENS,
        )
        invalid_observation = _run_drt(
            invalid,
            key=key,
            key_override="invalid-anthropic-key-for-drt-live-smoke",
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
        checks.append(_check_leaks(observations))

        if any(check.status == "FAIL" for check in checks):
            print(_diagnostics(observations, key=key), file=sys.stderr)

        tokens = _tokens(*observations)
        report = {
            "schema_version": 1,
            "drt_version": drt_version,
            "anthropic_sdk_version": _provider_version(),
            "model": model,
            "tokens_used": {
                "input_tokens_estimate": tokens,
                "output_tokens": "not exported by drt run_results.json",
            },
            "hard_caps": {
                "max_rows": MAX_ROWS,
                "max_input_tokens": MAX_INPUT_TOKENS,
                "max_output_tokens": MAX_OUTPUT_TOKENS,
                "total_planned_rows": TOTAL_PLANNED_ROWS,
            },
            "results": [
                {"name": check.name, "status": check.status, "evidence": check.evidence}
                for check in checks
            ],
        }
    return checks, report


def _write_report(report_dir: Path, report: dict[str, Any]) -> tuple[Path, Path]:
    report_dir.mkdir(parents=True, exist_ok=True)
    json_path = report_dir / "ai_live_smoke.json"
    markdown_path = report_dir / "ai_live_smoke.md"
    json_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    lines = [
        "# drt AI live smoke",
        "",
        f"- drt: `{report['drt_version']}`",
        f"- Anthropic SDK: `{report['anthropic_sdk_version']}`",
        f"- model: `{report['model']}`",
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
    print_plan(model=args.model)
    try:
        key = gate_start(yes_spend=args.yes_spend, env=dict(os.environ))
    except SmokeError as exc:
        print(str(exc), file=sys.stderr)
        return 2

    try:
        checks, report = _run_live(args.model, key)
        json_path, markdown_path = _write_report(args.report_dir, report)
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

    for check in checks:
        print(f"{check.status}: {check.name} — {check.evidence}")
    unproven = sum(check.status == "INCONCLUSIVE" for check in checks)
    print(f"{unproven} check(s) INCONCLUSIVE: not verified by this run.")
    print(f"Reports: {json_path} and {markdown_path}")
    return 1 if any(check.status == "FAIL" for check in checks) else 0


if __name__ == "__main__":  # pragma: no cover - manual entry point
    raise SystemExit(main())
