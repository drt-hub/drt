"""Local-only contract tests for the owner-run AI live smoke script."""

from __future__ import annotations

import io
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from scripts import ai_live_smoke


def test_defaults_and_printed_token_totals_account_for_reasoning_budget() -> None:
    assert ai_live_smoke.DEFAULT_OPENAI_MODEL == "gpt-5.6-luna"
    assert ai_live_smoke.MAX_OUTPUT_TOKENS == 2048
    assert ai_live_smoke.TRUNCATION_OUTPUT_TOKENS == 1
    output = io.StringIO()

    ai_live_smoke.print_plan(model=ai_live_smoke.DEFAULT_MODEL, stream=output)

    rendered = output.getvalue()
    assert "max_output_tokens per config: 2048" in rendered
    assert "truncation check max_output_tokens: 1" in rendered
    assert "realtime output tokens in total, at most: 16385" in rendered

    batch_output = io.StringIO()
    ai_live_smoke.print_plan(
        model=ai_live_smoke.DEFAULT_MODEL,
        include_batch=True,
        stream=batch_output,
    )
    batch_rendered = batch_output.getvalue()
    assert "batch max_output_tokens per request: 2048" in batch_rendered
    assert "batch output tokens in total, at most: 6144" in batch_rendered


class _FakeProvider:
    """Fake flow input used to prove the scanner sees provider material safely."""

    def __init__(self, prompt: str, output: str) -> None:
        self.prompt = prompt
        self.output = output

    def flow_payloads(self) -> dict[str, str]:
        return {"provider_prompt": self.prompt, "provider_output": self.output}


def test_spend_gate_requires_yes_spend_before_secret_lookup() -> None:
    with pytest.raises(ai_live_smoke.SmokeError, match="--yes-spend"):
        ai_live_smoke.gate_start(yes_spend=False, env={})


def test_secret_gate_requires_anthropic_api_key_env_only() -> None:
    with pytest.raises(ai_live_smoke.SmokeError, match="ANTHROPIC_API_KEY"):
        ai_live_smoke.gate_start(yes_spend=True, env={})


def test_secret_gate_returns_only_environment_value() -> None:
    key = "sk-ant-test-key-that-must-never-be-printed"
    assert ai_live_smoke.gate_start(yes_spend=True, env={"ANTHROPIC_API_KEY": key}) == key


def test_secret_gate_supports_openai_api_key_env_only() -> None:
    key = "sk-openai-test-key-that-must-never-be-printed"
    assert (
        ai_live_smoke.gate_start(
            yes_spend=True,
            env={"OPENAI_API_KEY": key, "OPENAI_BASE_URL": "https://example.invalid"},
            provider="openai",
        )
        == key
    )


def test_openai_batch_is_reported_inconclusive_without_a_provider_call(tmp_path: Path) -> None:
    check, observations, kept_project = ai_live_smoke._run_batch(
        tmp_path,
        provider="openai",
        model=ai_live_smoke.DEFAULT_OPENAI_MODEL,
        key="loopback-openai-key",
        wait_seconds=1,
    )
    assert check.status == "INCONCLUSIVE"
    assert "Anthropic-only" in check.evidence
    assert observations == []
    assert kept_project is None


def test_batch_timeout_keeps_the_project_without_a_second_worker_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_calls: list[Path] = []

    def fake_write_project(project: Path, **kwargs: Any) -> None:
        del kwargs
        project.mkdir(parents=True, exist_ok=True)

    def fake_run_drt(project: Path, **kwargs: Any) -> ai_live_smoke.RunObservation:
        del kwargs
        run_calls.append(project)
        lease_path = project / ".drt" / "state" / "ai-batch" / "smoke.json"
        lease_path.parent.mkdir(parents=True, exist_ok=True)
        lease_path.write_text(
            json.dumps({"lease": {"expires_at": "2099-01-01T00:05:00+00:00"}}),
            encoding="utf-8",
        )
        return ai_live_smoke.RunObservation(124, "", "", {}, (), timed_out=True)

    def fake_status(project: Path, **kwargs: Any) -> ai_live_smoke.RunObservation:
        del project, kwargs
        return ai_live_smoke.RunObservation(0, "{}", "", {}, ())

    monkeypatch.setattr(ai_live_smoke, "_write_project", fake_write_project)
    monkeypatch.setattr(ai_live_smoke, "_run_drt", fake_run_drt)
    monkeypatch.setattr(ai_live_smoke, "_run_cli_command", fake_status)

    check, observations, kept_project = ai_live_smoke._run_batch(
        tmp_path,
        provider="anthropic",
        model=ai_live_smoke.DEFAULT_MODEL,
        key="loopback-key",
        wait_seconds=1,
    )

    assert check.status == "INCONCLUSIVE"
    assert len(run_calls) == 1
    assert len(observations) == 2
    assert kept_project is not None
    assert "resume after that time" in check.evidence


def test_batch_submission_count_is_inconclusive_without_durable_provider_id(
    tmp_path: Path,
) -> None:
    assert "submission count=INCONCLUSIVE" in ai_live_smoke._batch_submission_evidence(tmp_path)


@pytest.mark.parametrize(
    ("provider", "stop_reason", "status"),
    [
        ("anthropic", "max_tokens", "PASS"),
        ("openai", "length", "PASS"),
        ("openai", "max_tokens", "PASS"),
        ("anthropic", "end_turn", "FAIL"),
        ("anthropic", None, "INCONCLUSIVE"),
    ],
)
def test_truncation_check_requires_the_provider_stop_reason(
    provider: str, stop_reason: str | None, status: ai_live_smoke.Status
) -> None:
    diagnostics = "category=invalid_output"
    if stop_reason is not None:
        diagnostics += f", stop_reason={stop_reason}"
    observation = ai_live_smoke.RunObservation(1, diagnostics, "", {}, ())

    check = ai_live_smoke._truncation_check(provider, observation, 0, 1)

    assert check.status == status
    assert f"stop_reason={stop_reason or 'unavailable'}" in check.evidence
    assert "output" not in check.evidence


def test_leak_scanner_reports_labels_not_secret_values(tmp_path: Path) -> None:
    key = "sk-ant-test-key-that-must-never-be-printed"
    prompt_canary = "prompt-only-canary"
    output_canary = "output-only-canary"
    provider = _FakeProvider(prompt_canary, output_canary)
    findings = ai_live_smoke.leak_findings(
        text_payloads=provider.flow_payloads(),
        files={"target/drt/run_results.json": key.encode()},
        secrets={
            "anthropic_api_key": key,
            "prompt_canary": prompt_canary,
            "output_canary": output_canary,
        },
    )

    assert findings == [
        "provider_output:output_canary",
        "provider_prompt:prompt_canary",
        "target/drt/run_results.json:anthropic_api_key",
    ]
    rendered = " ".join(findings)
    assert key not in rendered
    assert prompt_canary not in rendered
    assert output_canary not in rendered


def test_leak_scanner_accepts_clean_operational_artifacts() -> None:
    assert (
        ai_live_smoke.leak_findings(
            text_payloads={"stdout": "PASS: rows=3"},
            files={".drt/state/state.json": b'{"rows": 3}'},
            secrets={
                "anthropic_api_key": "secret-key",
                "prompt_canary": "prompt-canary",
                "output_canary": "output-canary",
            },
        )
        == []
    )


class _FakeAnthropic(BaseHTTPRequestHandler):
    """Loopback stand-in for the Messages API, so the whole flow runs without spend."""

    key = "loopback-key-never-a-real-credential"
    generations = 0
    batches = 0
    batch_custom_ids: list[str] = []

    def log_message(self, *args: Any) -> None:
        del args

    def do_POST(self) -> None:  # noqa: N802 - http.server API
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        sent = {self.headers.get("x-api-key"), self.headers.get("authorization")}
        status = 200
        reply: dict[str, Any]
        if not sent & {self.key, f"Bearer {self.key}"}:
            status = 401
            reply = {"type": "error", "error": {"type": "authentication_error", "message": "no"}}
        elif self.path.endswith("/messages/batches"):
            type(self).batches += 1
            type(self).batch_custom_ids = [item["custom_id"] for item in body["requests"]]
            reply = {"id": "msgbatch_1", "processing_status": "in_progress"}
        elif self.path.endswith("/count_tokens"):
            reply = {"input_tokens": 100}
        else:
            type(self).generations += 1
            text = json.dumps({"label": "x", "output_canary": ai_live_smoke.OUTPUT_CANARY})
            if "output_canary" not in body["output_config"]["format"]["schema"]["properties"]:
                text = json.dumps({"label": "x"})
            stop = "end_turn"
            if body["max_tokens"] == ai_live_smoke.TRUNCATION_OUTPUT_TOKENS:
                stop, text = "max_tokens", '{"la'
            elif ai_live_smoke.REFUSAL_CANARY in json.dumps(body["messages"]):
                stop, text = "refusal", ""
            reply = {
                "id": "msg_1",
                "type": "message",
                "role": "assistant",
                "model": body["model"],
                "content": [{"type": "text", "text": text}] if text else [],
                "stop_reason": stop,
                "stop_sequence": None,
                "usage": {"input_tokens": 100, "output_tokens": 5},
            }
        payload = json.dumps(reply).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        sent = {self.headers.get("x-api-key"), self.headers.get("authorization")}
        if not sent & {self.key, f"Bearer {self.key}"}:
            self.send_response(401)
            self.end_headers()
            return
        if self.path.endswith("/results"):
            lines = []
            for custom_id in type(self).batch_custom_ids:
                lines.append(
                    json.dumps(
                        {
                            "custom_id": custom_id,
                            "result": {
                                "type": "succeeded",
                                "message": {
                                    "content": [
                                        {
                                            "type": "text",
                                            "text": json.dumps(
                                                {
                                                    "label": "batch",
                                                    "output_canary": ai_live_smoke.OUTPUT_CANARY,
                                                }
                                            ),
                                        }
                                    ],
                                    "stop_reason": "end_turn",
                                    "usage": {"input_tokens": 100, "output_tokens": 5},
                                },
                            },
                        }
                    )
                )
            body = ("\n".join(lines) + "\n").encode()
        else:
            body = json.dumps({"id": "msgbatch_1", "processing_status": "ended"}).encode()
        self.send_response(200)
        self.send_header(
            "content-type",
            "application/jsonl" if self.path.endswith("/results") else "application/json",
        )
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class _FakeOpenAI(BaseHTTPRequestHandler):
    """Loopback stand-in for the raw OpenAI adapter."""

    key = "loopback-openai-key-never-a-real-credential"
    generations = 0
    truncation_status = 200

    def log_message(self, *args: Any) -> None:
        del args

    def do_POST(self) -> None:  # noqa: N802 - http.server API
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        status = 200
        reply: dict[str, Any]
        if self.headers.get("authorization") != f"Bearer {self.key}":
            status = 401
            reply = {"error": {"type": "authentication_error", "message": "no"}}
        elif self.path.endswith("/responses/input_tokens"):
            reply = {"input_tokens": 100}
        else:
            type(self).generations += 1
            schema = body["response_format"]["json_schema"]["schema"]
            output: dict[str, str] = {"label": "x"}
            if "output_canary" in schema["properties"]:
                output["output_canary"] = ai_live_smoke.OUTPUT_CANARY
            message: dict[str, Any] = {"content": json.dumps(output)}
            finish_reason = "stop"
            if body["max_completion_tokens"] == ai_live_smoke.TRUNCATION_OUTPUT_TOKENS:
                if type(self).truncation_status == 400:
                    status = 400
                    reply = {
                        "error": {
                            "type": "invalid_request_error",
                            "code": None,
                            "message": (
                                "Could not finish the message because max_tokens or model output "
                                "limit was reached. Please try again with higher max_tokens."
                            ),
                        }
                    }
                else:
                    finish_reason = "length"
            elif ai_live_smoke.REFUSAL_CANARY in json.dumps(body["messages"]):
                message = {"refusal": "synthetic refusal"}
            if status == 200:
                reply = {
                    "id": "chatcmpl_1",
                    "model": body["model"],
                    "choices": [{"message": message, "finish_reason": finish_reason}],
                    "usage": {"prompt_tokens": 100, "completion_tokens": 5},
                }
        payload = json.dumps(reply).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def test_whole_smoke_passes_against_a_loopback_provider(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    pytest.importorskip("anthropic")
    pytest.importorskip("duckdb")
    _FakeAnthropic.generations = 0
    _FakeAnthropic.batches = 0
    _FakeAnthropic.batch_custom_ids = []
    try:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _FakeAnthropic)
    except PermissionError:
        pytest.skip("the test environment does not permit loopback listeners")
    threading.Thread(target=server.serve_forever, daemon=True).start()
    # An inherited endpoint must be ignored; only the explicit test hook applies.
    monkeypatch.setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:9")
    monkeypatch.setattr(
        ai_live_smoke,
        "PROVIDER_ENVIRONMENT",
        {"ANTHROPIC_BASE_URL": f"http://127.0.0.1:{server.server_port}"},
    )
    monkeypatch.setenv("ANTHROPIC_API_KEY", _FakeAnthropic.key)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    try:
        exit_code = ai_live_smoke.main(
            [
                "--yes-spend",
                "--include-batch",
                "--batch-wait-seconds",
                # An upper bound, not a sleep: a slow runner needs the headroom.
                "60",
                "--report-dir",
                str(tmp_path),
            ]
        )
    finally:
        server.shutdown()
        server.server_close()

    report = json.loads((tmp_path / "ai_live_smoke_anthropic.json").read_text())
    statuses = {item["name"]: item["status"] for item in report["results"]}
    assert exit_code == 0, statuses
    assert report["verification"] == "not fully verified"
    assert report["inconclusive_checks"] == ["429 rate-limit behavior"]
    assert statuses.pop("429 rate-limit behavior") == "INCONCLUSIVE"
    assert {k: v for k, v in statuses.items() if v != "PASS"} == {}
    captured = capsys.readouterr()
    assert "Run not fully verified: 1 check(s) are INCONCLUSIVE." in captured.out
    assert (
        "- verification: **not fully verified**"
        in (tmp_path / "ai_live_smoke_anthropic.md").read_text()
    )
    for sensitive in (
        _FakeAnthropic.key,
        ai_live_smoke.PROMPT_CANARY,
        ai_live_smoke.OUTPUT_CANARY,
        ai_live_smoke.REFUSAL_CANARY,
    ):
        assert sensitive not in captured.out + captured.err
    refusal = next(item for item in report["results"] if "refusal" in item["name"])
    assert "destination rows=0" in refusal["evidence"]
    assert "DLQ rows=1" in refusal["evidence"]
    assert "refusal-row DLQ entries=1" in refusal["evidence"]
    assert "run-result failed=1" in refusal["evidence"]
    truncation = next(item for item in report["results"] if "truncation" in item["name"])
    assert "stop_reason=max_tokens" in truncation["evidence"]
    batch = next(item for item in report["results"] if item["name"].startswith("batch "))
    assert batch["name"] == "batch rows delivered once per key"
    assert "provider batch submission count=1" in batch["evidence"]
    assert "durable provider batch IDs=msgbatch_1" in batch["evidence"]
    assert _FakeAnthropic.generations == ai_live_smoke.MAX_GENERATIONS
    assert _FakeAnthropic.batches == 1


def test_openai_smoke_uses_only_the_explicit_loopback_test_endpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("duckdb")
    _FakeOpenAI.generations = 0
    _FakeOpenAI.truncation_status = 200
    try:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _FakeOpenAI)
    except PermissionError:
        pytest.skip("the test environment does not permit loopback listeners")
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("OPENAI_API_KEY", _FakeOpenAI.key)
    monkeypatch.setenv("OPENAI_BASE_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("OPENAI_ORG_ID", "inherited-org-must-be-scrubbed")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setattr(
        ai_live_smoke,
        "PROVIDER_ENVIRONMENT",
        {"DRT_SMOKE_TEST_OPENAI_BASE_URL": f"http://127.0.0.1:{server.server_port}"},
    )
    try:
        exit_code = ai_live_smoke.main(
            ["--yes-spend", "--provider", "openai", "--report-dir", str(tmp_path)]
        )
    finally:
        server.shutdown()
        server.server_close()

    report = json.loads((tmp_path / "ai_live_smoke_openai.json").read_text())
    statuses = {item["name"]: item["status"] for item in report["results"]}
    assert exit_code == 0, statuses
    assert report["verification"] == "not fully verified"
    assert report["inconclusive_checks"] == ["429 rate-limit behavior"]
    assert statuses.pop("429 rate-limit behavior") == "INCONCLUSIVE"
    assert {k: v for k, v in statuses.items() if v != "PASS"} == {}
    truncation = next(item for item in report["results"] if "truncation" in item["name"])
    assert "stop_reason=length" in truncation["evidence"]
    assert _FakeOpenAI.generations == ai_live_smoke.MAX_GENERATIONS


def test_openai_smoke_accepts_the_output_limit_400_stop_reason(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("duckdb")
    _FakeOpenAI.generations = 0
    _FakeOpenAI.truncation_status = 400
    try:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _FakeOpenAI)
    except PermissionError:
        pytest.skip("the test environment does not permit loopback listeners")
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("OPENAI_API_KEY", _FakeOpenAI.key)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setattr(
        ai_live_smoke,
        "PROVIDER_ENVIRONMENT",
        {"DRT_SMOKE_TEST_OPENAI_BASE_URL": f"http://127.0.0.1:{server.server_port}"},
    )
    try:
        exit_code = ai_live_smoke.main(
            ["--yes-spend", "--provider", "openai", "--report-dir", str(tmp_path)]
        )
    finally:
        server.shutdown()
        server.server_close()

    report = json.loads((tmp_path / "ai_live_smoke_openai.json").read_text())
    statuses = {item["name"]: item["status"] for item in report["results"]}
    assert exit_code == 0, statuses
    assert report["verification"] == "not fully verified"
    assert report["inconclusive_checks"] == ["429 rate-limit behavior"]
    assert statuses.pop("429 rate-limit behavior") == "INCONCLUSIVE"
    assert {k: v for k, v in statuses.items() if v != "PASS"} == {}
    truncation = next(item for item in report["results"] if "truncation" in item["name"])
    assert "stop_reason=max_tokens" in truncation["evidence"]
    assert _FakeOpenAI.generations == ai_live_smoke.MAX_GENERATIONS
