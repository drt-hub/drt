"""Local-only contract tests for the owner-run AI live smoke script."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from scripts import ai_live_smoke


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
            elif "Refuse this request" in json.dumps(body["messages"]):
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


def test_whole_smoke_passes_against_a_loopback_provider(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("anthropic")
    pytest.importorskip("duckdb")
    _FakeAnthropic.generations = 0
    server = ThreadingHTTPServer(("127.0.0.1", 0), _FakeAnthropic)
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
        exit_code = ai_live_smoke.main(["--yes-spend", "--report-dir", str(tmp_path)])
    finally:
        server.shutdown()
        server.server_close()

    report = json.loads((tmp_path / "ai_live_smoke.json").read_text())
    statuses = {item["name"]: item["status"] for item in report["results"]}
    assert exit_code == 0, statuses
    assert statuses.pop("429 rate-limit behavior") == "INCONCLUSIVE"
    assert set(statuses.values()) == {"PASS"}, statuses
    assert _FakeAnthropic.generations == ai_live_smoke.MAX_GENERATIONS
