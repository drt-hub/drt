"""Unit tests for the drt MCP server tools.

Requires: pip install drt-core[mcp]
These tests are skipped automatically when fastmcp is not installed.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

pytest.importorskip("fastmcp", reason="requires drt-core[mcp]")

from typing import Any

from fastmcp import FastMCP  # noqa: E402

from drt.mcp.server import create_server  # noqa: E402

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def call(server: FastMCP, tool_name: str, **kwargs: Any) -> Any:
    """Call an MCP tool and return the structured result.

    FastMCP wraps non-dict returns in {"result": value};
    dict returns are passed through directly.
    """
    result = await server.call_tool(tool_name, kwargs)
    sc = result.structured_content
    # list / scalar returns are wrapped in {"result": ...}
    if isinstance(sc, dict) and list(sc.keys()) == ["result"]:
        return sc["result"]
    return sc


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def project_dir(tmp_path: Path) -> Path:
    (tmp_path / "drt_project.yml").write_text("name: test-project\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "notify.yml").write_text(
        "name: notify\n"
        "model: ref('users')\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/hook\n"
    )
    return tmp_path


@pytest.fixture()
def server(project_dir: Path) -> FastMCP:
    return create_server(project_dir)


def _write_backfill_sync(project_dir: Path, *, dlq: bool = False) -> None:
    dlq_config = "  on_error: skip\n  dlq:\n    enabled: true\n    max_records: 25\n" if dlq else ""
    (project_dir / "syncs" / "backfill.yml").write_text(
        "name: backfill\n"
        "model: SELECT id FROM events\n"
        "sync:\n"
        "  mode: incremental\n"
        "  cursor_field: id\n"
        "  backfill:\n"
        "    window: 10\n"
        "    start: 0\n"
        f"{dlq_config}"
        "destination:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: test\n"
        "  table: events\n"
        "  upsert_key: [id]\n"
    )


# ---------------------------------------------------------------------------
# Server creation
# ---------------------------------------------------------------------------


def test_create_server_returns_fastmcp_instance() -> None:
    from fastmcp import FastMCP

    assert isinstance(create_server(), FastMCP)


@pytest.mark.asyncio
async def test_server_has_expected_tools() -> None:
    srv = create_server()
    tools = await srv._local_provider._list_tools()
    tool_names = {t.name for t in tools}
    expected = {
        "drt_list_syncs",
        "drt_run_sync",
        "drt_run_test",
        "drt_get_status",
        "drt_validate",
        "drt_get_schema",
    }
    assert expected <= tool_names


@pytest.mark.asyncio
async def test_every_registered_tool_enters_project_secrets_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The registration choke point scopes every tool, including future ones."""

    class ScopeEntered(Exception):
        pass

    canonical = tmp_path.resolve()

    @contextmanager
    def stop_on_scope(project_dir: Path) -> Iterator[None]:
        assert project_dir == canonical
        raise ScopeEntered
        yield

    monkeypatch.setattr("drt.mcp.server.secrets_project_dir", stop_on_scope)
    tools = await create_server(tmp_path)._local_provider._list_tools()

    for tool in tools:
        with pytest.raises(ScopeEntered):
            tool.fn()


# ---------------------------------------------------------------------------
# drt_list_syncs
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_syncs_returns_sync(server: FastMCP) -> None:
    result = await call(server, "drt_list_syncs")
    assert len(result) == 1
    assert result[0]["name"] == "notify"
    assert result[0]["destination_type"] == "rest_api"


@pytest.mark.asyncio
async def test_list_syncs_empty_project(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text("name: empty\nprofile: default\n")
    (tmp_path / "syncs").mkdir()
    srv = create_server(tmp_path)
    result = await call(srv, "drt_list_syncs")
    assert result == []


# ---------------------------------------------------------------------------
# drt_validate
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_validate_returns_valid_syncs(server: FastMCP) -> None:
    result = await call(server, "drt_validate")
    assert "notify" in result["valid"]
    assert result["errors"] == {}


@pytest.mark.asyncio
async def test_validate_reports_content_free_diagnostic_for_malformed_non_hook_project(
    tmp_path: Path,
) -> None:
    leaked_value = "ghp_NON_HOOK_PROJECT_YAML_SECRET"
    (tmp_path / "drt_project.yml").write_text(f'name: demo\nvars: [\n  - "{leaked_value}"\n')
    (tmp_path / "syncs").mkdir()

    result = await call(create_server(tmp_path), "drt_validate")

    assert result["valid"] == []
    assert result["errors"] == {
        "drt_project": ["drt_project.yml: invalid YAML at line 3, column 3"]
    }
    assert leaked_value not in str(result)
    assert '- "' not in str(result)


@pytest.mark.asyncio
async def test_validate_preserves_computed_field_brackets(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "computed.yml").write_text(
        "name: computed\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/api\n"
        "sync:\n"
        "  computed_fields:\n"
        "    'amount[usd]': '{{'\n"
    )

    result = await call(create_server(tmp_path), "drt_validate")

    assert any("computed_fields['amount[usd]']" in error for error in result["errors"]["computed"])


def test_validate_only_strips_controls_from_ordinary_errors(tmp_path: Path) -> None:
    from drt.config.parser import SyncLoadResult
    from drt.mcp.tools.validate import validate as validate_tool

    ordinary_error = "amount[usd] " + "x" * 1600 + "\nnext"

    class _Context:
        project_dir = tmp_path

        @staticmethod
        def load_syncs_safe(manifest_path: str | None = None) -> SyncLoadResult:
            return SyncLoadResult(errors={"computed": [ordinary_error]})

    response = validate_tool(_Context())

    assert response["errors"]["computed"] == [ordinary_error.replace("\n", "?")]


@pytest.mark.asyncio
async def test_validate_warns_on_hardcoded_secret(tmp_path: Path) -> None:
    """Matches ``drt validate``'s non-strict behaviour: a hardcoded secret is
    a warning, not an error — the sync stays valid (#870)."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "secret.yml").write_text(
        "name: secret\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/api\n"
        "  method: POST\n"
        "  auth:\n"
        "    type: bearer\n"
        f"    token: sk-{'a' * 32}\n"
    )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_validate")
    assert "secret" in result["valid"]
    assert result["errors"] == {}
    assert "hardcoded secret" in result["warnings"]["secret"][0]


@pytest.mark.asyncio
async def test_validate_strict_promotes_secret_warning_to_error(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "secret.yml").write_text(
        "name: secret\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/api\n"
        "  method: POST\n"
        "  auth:\n"
        "    type: bearer\n"
        f"    token: sk-{'b' * 32}\n"
    )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_validate", strict=True)
    assert "secret" not in result["valid"]
    assert "hardcoded secret" in result["errors"]["secret"][0]


@pytest.mark.asyncio
async def test_validate_check_connection_reports_per_sync(
    project_dir: Path, monkeypatch: Any
) -> None:
    """``check_connection=True`` adds a ``connection_tests`` entry per sync
    (mirrors ``drt validate --check-connection``, #870). ``notify`` is a
    rest_api destination without ``ConnectionTestable``, so the helper skips it."""
    srv = create_server(project_dir)
    result = await call(srv, "drt_validate", check_connection=True)
    assert result["connection_tests"]["notify"]["skipped"] is True


@pytest.mark.asyncio
async def test_validate_reports_secret_warning_for_invalid_sync(tmp_path: Path) -> None:
    """A sync that fails schema validation (unknown destination type) still
    gets scanned for hardcoded secrets — ``find_hardcoded_secrets`` reads
    raw YAML before Pydantic validation runs. The CLI reports the warning
    alongside the parse error rather than dropping it; the MCP tool had
    only merged findings for successfully-parsed syncs (#870 review)."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "broken.yml").write_text(
        "name: broken\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: nonexistent\n"
        "  auth:\n"
        "    type: bearer\n"
        f"    token: sk-{'e' * 32}\n"
    )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_validate")
    assert "broken" in result["errors"]
    assert "hardcoded secret" in result["warnings"]["broken"][0]


@pytest.mark.asyncio
async def test_validate_warns_on_ineffective_native_idempotency_key(tmp_path: Path) -> None:
    """#897 (Codex review of PR #1150, finding 3): the MCP validate path had
    only ever called the secret-scan collector, so an MCP caller got no
    warning that native_idempotency_key is a no-op on slack today (Incoming
    Webhooks have no native dedup mechanism to wire this to)."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "idem.yml").write_text(
        "name: idem\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: slack\n"
        "  native_idempotency_key: '{{ row.id }}'\n"
    )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_validate")
    assert "idem" in result["valid"]
    assert "no effect" in result["idempotency_warnings"]["idem"][0]


@pytest.mark.asyncio
async def test_validate_does_not_warn_for_a_wired_destination_type(tmp_path: Path) -> None:
    """#897: rest_api implements NativeIdempotencyCapable (both body_mode:
    record and body_mode: batch are wired) -- no warning for it."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "idem.yml").write_text(
        "name: idem\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/api\n"
        "  method: POST\n"
        "  native_idempotency_key: '{{ row.id }}'\n"
    )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_validate")
    assert "idem" in result["valid"]
    assert "idempotency_warnings" not in result


@pytest.mark.asyncio
async def test_validate_native_idempotency_warning_does_not_promote_under_strict(
    tmp_path: Path,
) -> None:
    """Deliberately lower severity than the secret-scan warning, matching
    the CLI: a no-op idempotency key is a missed opportunity, not a
    security issue, so --strict must not fail the sync over it alone."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "idem.yml").write_text(
        "name: idem\n"
        "model: SELECT 1\n"
        "destination:\n"
        "  type: slack\n"
        "  native_idempotency_key: '{{ row.id }}'\n"
    )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_validate", strict=True)
    assert "idem" in result["valid"]
    assert "idem" not in result["errors"]
    assert "no effect" in result["idempotency_warnings"]["idem"][0]


# ---------------------------------------------------------------------------
# drt_run_test
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_test_no_syncs(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text("name: empty\nprofile: default\n")
    (tmp_path / "syncs").mkdir()
    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test")
    assert result == {"status": "no_syncs", "results": []}


@pytest.mark.asyncio
async def test_run_test_sync_not_found(server: FastMCP) -> None:
    result = await call(server, "drt_run_test", sync_name="nonexistent")
    assert "error" in result


@pytest.mark.asyncio
async def test_run_test_no_tests_defined(server: FastMCP) -> None:
    # The default fixture sync has no `tests:` block
    result = await call(server, "drt_run_test")
    assert result == {"status": "no_tests", "results": []}


@pytest.mark.asyncio
async def test_run_test_dry_run_previews_without_executing(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """``dry_run=True`` (#870) lists the test plan without connecting to the
    destination or running queries (mirrors ``drt test --dry-run``)."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "orders.yml").write_text(
        "name: orders\n"
        "model: ref('orders')\n"
        "destination:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: test\n"
        "  table: orders\n"
        "  upsert_key: [id]\n"
        "tests:\n"
        "  - not_null: { columns: [email] }\n"
    )
    from drt.destinations import query as query_module

    monkeypatch.setattr(query_module, "is_queryable", lambda d: True)

    def fail_if_called(*_a: Any, **_k: Any) -> int:
        raise AssertionError("dry_run must not execute a query")

    monkeypatch.setattr(query_module, "execute_test_query", fail_if_called)

    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test", dry_run=True)

    assert result["dry_run"] is True
    assert result["results"][0]["tests"][0]["dry_run"] is True


@pytest.mark.asyncio
async def test_run_test_fail_fast_skips_remaining_syncs(tmp_path: Path, monkeypatch: Any) -> None:
    """``fail_fast=True`` (#870) stops after the first sync with a failing
    test; remaining syncs are reported skipped, not run (mirrors ``drt test
    --fail-fast``)."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    for name in ("first", "second"):
        (syncs_dir / f"{name}.yml").write_text(
            f"name: {name}\n"
            "model: ref('orders')\n"
            "destination:\n"
            "  type: postgres\n"
            "  host: localhost\n"
            "  dbname: test\n"
            "  table: orders\n"
            "  upsert_key: [id]\n"
            "tests:\n"
            "  - not_null: { columns: [email] }\n"
        )
    from drt.destinations import query as query_module

    monkeypatch.setattr(query_module, "is_queryable", lambda d: True)
    monkeypatch.setattr(query_module, "get_table_name", lambda d: "orders")
    monkeypatch.setattr(query_module, "execute_test_query", lambda d, q: 3)  # fails not_null

    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test", fail_fast=True)

    assert result["status"] == "failed"
    assert len(result["results"]) == 2
    assert result["results"][1]["skipped"] is True
    assert result["results"][1]["reason"] == "fail_fast"


@pytest.mark.asyncio
async def test_run_test_skips_non_queryable_destination(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    # rest_api is not queryable — tests should report skipped
    (syncs_dir / "notify.yml").write_text(
        "name: notify\n"
        "model: ref('users')\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/hook\n"
        "tests:\n"
        "  - row_count: { min: 1 }\n"
    )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test", sync_name="notify")
    assert result["status"] == "passed"
    assert len(result["results"]) == 1
    assert result["results"][0]["skipped"] is True
    assert "rest_api" in result["results"][0]["reason"]


@pytest.mark.asyncio
async def test_run_test_severity_warn_failure_does_not_flip_status(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """#836: severity: warn parity between drt_run_test and drt test /
    drt build was enforced only by a comment. A warn-severity failure must
    still be reported, but must not flip the top-level status to "failed" —
    the exact rule #400 was a drift bug about."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "orders.yml").write_text(
        "name: orders\n"
        "model: ref('orders')\n"
        "destination:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: test\n"
        "  table: orders\n"
        "  upsert_key: [id]\n"
        "tests:\n"
        "  - name: warn_test\n"
        "    severity: warn\n"
        "    not_null: { columns: [email] }\n"
    )
    from drt.destinations import query as query_module

    monkeypatch.setattr(query_module, "is_queryable", lambda d: True)
    monkeypatch.setattr(query_module, "get_table_name", lambda d: "orders")
    monkeypatch.setattr(query_module, "execute_test_query", lambda d, q: 3)  # 3 nulls -> fails

    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test")

    test_entry = result["results"][0]["tests"][0]
    assert test_entry["passed"] is False
    assert test_entry["severity"] == "warn"
    # The failure is visible, but doesn't fail the run — same rule drt test
    # and drt build apply.
    assert result["status"] == "passed"


@pytest.mark.asyncio
async def test_run_test_severity_warn_exception_does_not_flip_status(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """The exception path needs the same guard as the pass/fail path — a
    severity: warn test that errors (destination unreachable, bad query)
    must not flip status either."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "orders.yml").write_text(
        "name: orders\n"
        "model: ref('orders')\n"
        "destination:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: test\n"
        "  table: orders\n"
        "  upsert_key: [id]\n"
        "tests:\n"
        "  - name: warn_test\n"
        "    severity: warn\n"
        "    not_null: { columns: [email] }\n"
    )
    from drt.destinations import query as query_module

    def _raise(dest: object, q: str) -> int:
        raise RuntimeError("connection refused")

    monkeypatch.setattr(query_module, "is_queryable", lambda d: True)
    monkeypatch.setattr(query_module, "get_table_name", lambda d: "orders")
    monkeypatch.setattr(query_module, "execute_test_query", _raise)

    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test")

    test_entry = result["results"][0]["tests"][0]
    assert test_entry["passed"] is False
    assert test_entry["severity"] == "warn"
    assert "error" not in test_entry
    assert test_entry["error_category"] == "unknown"
    assert "connection refused" not in str(test_entry)
    assert result["status"] == "passed"


@pytest.mark.asyncio
async def test_run_test_error_severity_failure_flips_status(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """The other half of the severity rule: a default-severity failure MUST
    flip the top-level status. Without this, `status: "passed"` could be
    hardcoded and the two warn tests above would still pass."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "orders.yml").write_text(
        "name: orders\n"
        "model: ref('orders')\n"
        "destination:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: test\n"
        "  table: orders\n"
        "  upsert_key: [id]\n"
        "tests:\n"
        "  - not_null: { columns: [email] }\n"
    )
    from drt.destinations import query as query_module

    monkeypatch.setattr(query_module, "is_queryable", lambda d: True)
    monkeypatch.setattr(query_module, "get_table_name", lambda d: "orders")
    monkeypatch.setattr(query_module, "execute_test_query", lambda d, q: 3)  # 3 nulls -> fails

    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test")

    test_entry = result["results"][0]["tests"][0]
    assert test_entry == {
        "name": "not_null(email)",
        "passed": False,
        "value_category": "runtime",
        "severity": "error",
    }
    assert result["status"] == "failed"


@pytest.mark.asyncio
async def test_run_test_writes_nothing_to_the_console(
    tmp_path: Path, monkeypatch: Any, capsys: Any
) -> None:
    """#851: the tool now runs the same execution path as `drt test`, which
    prints a header + a line per test. MCP speaks over stdio — a stray print
    corrupts the transport, so the tool must stay silent on both the pass
    and the skip path."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "orders.yml").write_text(
        "name: orders\n"
        "model: ref('orders')\n"
        "destination:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: test\n"
        "  table: orders\n"
        "  upsert_key: [id]\n"
        "tests:\n"
        "  - not_null: { columns: [email] }\n"
    )
    # A second, non-queryable sync exercises the skip branch's printing too.
    (syncs_dir / "notify.yml").write_text(
        "name: notify\n"
        "model: ref('users')\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/hook\n"
        "tests:\n"
        "  - row_count: { min: 1 }\n"
    )
    from drt.destinations import query as query_module

    monkeypatch.setattr(query_module, "get_table_name", lambda d: "orders")
    monkeypatch.setattr(query_module, "execute_test_query", lambda d, q: 0)

    srv = create_server(tmp_path)
    capsys.readouterr()  # drop anything the fixtures above emitted
    result = await call(srv, "drt_run_test")

    captured = capsys.readouterr()
    # stdout only: `drt.cli.output.console` is a plain `Console()`, so that is
    # where the CLI's test header and per-test lines would land, and stdout is
    # the channel an MCP stdio server may not put non-protocol bytes on.
    # stderr is the sanctioned place for a server to log — asserting it empty
    # would turn any future warning from fastmcp / pydantic / a DB driver into
    # a failure of a test about console leakage.
    assert captured.out == ""
    assert result["status"] == "passed"


@pytest.mark.asyncio
async def test_run_test_does_not_store_failure_samples_by_default(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """`--store-failures` (#779) writes .drt/test_failures/… to disk.

    `drt_run_test` defaults `store_failures=False` (#870) — same default as
    `drt test` — so a failing test through MCP leaves the filesystem
    untouched unless the caller opts in. Opting in is covered by
    ``test_run_test_store_failures_writes_sample_and_reports_path`` below;
    this test only pins the unchanged default."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "orders.yml").write_text(
        "name: orders\n"
        "model: ref('orders')\n"
        "destination:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: test\n"
        "  table: orders\n"
        "  upsert_key: [id]\n"
        "tests:\n"
        "  - not_null: { columns: [email] }\n"
    )
    from drt.destinations import query as query_module

    monkeypatch.setattr(query_module, "is_queryable", lambda d: True)
    monkeypatch.setattr(query_module, "get_table_name", lambda d: "orders")
    monkeypatch.setattr(query_module, "execute_test_query", lambda d, q: 3)
    # Samples land under `project_dir` — which the tool resolves from the
    # context, but which `execute_tests_for_sync` defaults to `Path(".")`.
    # Pointing the cwd at tmp_path too means a regression on *either* — the
    # store_failures flag or the project_dir argument — writes inside the tmp
    # dir where the assertion below can see it, rather than silently into the
    # repo checkout, where it would pass and leave a stray file behind.
    monkeypatch.chdir(tmp_path)

    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test")

    assert result["status"] == "failed"
    assert not (tmp_path / ".drt" / "test_failures").exists()
    assert "failures_stored" not in result["results"][0]["tests"][0]


@pytest.mark.asyncio
async def test_run_test_store_failures_writes_sample_and_reports_path(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """``store_failures=True`` (#870) is the opt-in twin of the default-off
    test above — the sample now writes under ``project_dir``, masked, and
    the entry's ``failures_stored`` carries the path an MCP caller with its
    own filesystem access (Read/Bash on the same checkout) can open."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "orders.yml").write_text(
        "name: orders\n"
        "model: ref('orders')\n"
        "destination:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: test\n"
        "  table: orders\n"
        "  upsert_key: [id]\n"
        "tests:\n"
        "  - not_null: { columns: [email] }\n"
    )
    from drt.destinations import query as query_module

    monkeypatch.setattr(query_module, "is_queryable", lambda d: True)
    monkeypatch.setattr(query_module, "get_table_name", lambda d: "orders")
    monkeypatch.setattr(query_module, "execute_test_query", lambda d, q: 3)
    monkeypatch.setattr(
        query_module,
        "fetch_failing_rows",
        lambda dest, query, limit: [{"id": 1, "email": None}],
    )
    monkeypatch.chdir(tmp_path)

    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test", store_failures=True, store_failures_limit=5)

    assert result["status"] == "failed"
    stored = result["results"][0]["tests"][0]["failures_stored"]
    assert stored["count"] == 1
    assert Path(stored["path"]).exists()


@pytest.mark.asyncio
async def test_run_test_redacts_store_failure_error(tmp_path: Path, monkeypatch: Any) -> None:
    """A failing sample fetch is summarized before it crosses the MCP boundary."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "orders.yml").write_text(
        "name: orders\n"
        "model: ref('orders')\n"
        "destination:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: test\n"
        "  table: orders\n"
        "  upsert_key: [id]\n"
        "tests:\n"
        "  - not_null: { columns: [email] }\n"
    )
    from drt.destinations import query as query_module

    store_error = "recognisable_sample_storage_error_1430"
    monkeypatch.setattr(query_module, "is_queryable", lambda d: True)
    monkeypatch.setattr(query_module, "get_table_name", lambda d: "orders")
    monkeypatch.setattr(query_module, "execute_test_query", lambda d, q: 3)

    def _raise_fetch(*args: object, **kwargs: object) -> list[dict[str, Any]]:
        raise ConnectionError(store_error)

    monkeypatch.setattr(query_module, "fetch_failing_rows", _raise_fetch)

    result = await call(
        create_server(tmp_path),
        "drt_run_test",
        store_failures=True,
        store_failures_limit=5,
    )

    test_entry = result["results"][0]["tests"][0]
    assert test_entry["failures_stored"] == {
        "error_category": "unknown",
        "error_count": 1,
        "error_categories": {"unknown": 1},
    }
    assert store_error not in str(result)


@pytest.mark.asyncio
async def test_run_test_store_failures_rejects_nonpositive_limit(project_dir: Path) -> None:
    """Unvalidated, a non-positive limit reaches ``fetch_failing_rows`` as a
    SQL ``LIMIT`` — 0 silently returns no sample, negative is invalid SQL on
    several destinations. The CLI enforces ``min=1``; MCP must reject before
    running the suite, matching ``drt_run_sync``'s ``limit`` guard (#870
    review)."""
    srv = create_server(project_dir)
    result = await call(srv, "drt_run_test", store_failures=True, store_failures_limit=0)
    assert "error" in result
    assert "positive" in result["error"]


# ---------------------------------------------------------------------------
# drt_run_test — unit=True (#780)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_test_unit_rejects_dry_run_and_store_failures(server: FastMCP) -> None:
    """``unit`` is mutually exclusive with ``dry_run``/``store_failures`` —
    both are destination-connected concepts unit tests don't have (mirrors
    the CLI's own guard in ``drt/cli/commands/test.py``)."""
    result = await call(server, "drt_run_test", unit=True, dry_run=True)
    assert "error" in result
    assert "unit" in result["error"]

    result = await call(server, "drt_run_test", unit=True, store_failures=True)
    assert "error" in result


@pytest.mark.asyncio
async def test_run_test_unit_no_unit_tests_defined(server: FastMCP) -> None:
    """The default fixture sync has no unit_tests: block. sync.tests: alone
    (a different sync than this fixture, checked below) must not count."""
    result = await call(server, "drt_run_test", unit=True)
    assert result == {"status": "no_tests", "results": []}


@pytest.mark.asyncio
async def test_run_test_unit_ignores_syncs_with_only_quality_tests(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "notify.yml").write_text(
        "name: notify\n"
        "model: ref('users')\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/hook\n"
        "tests:\n"
        "  - row_count: { min: 1 }\n"
    )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test", unit=True)
    assert result == {"status": "no_tests", "results": []}


@pytest.mark.asyncio
async def test_run_test_unit_pass_and_fail(tmp_path: Path) -> None:
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "notify.yml").write_text(
        "name: notify\n"
        "model: ref('users')\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/hook\n"
        "sync:\n"
        "  field_mappings: { first: given_name }\n"
        "unit_tests:\n"
        "  - name: renames\n"
        "    given: [{ id: 1, first: Alice }]\n"
        "    expect: [{ id: 1, given_name: Alice }]\n"
        "  - name: wrong\n"
        "    given: [{ id: 1 }]\n"
        "    expect: [{ id: 999 }]\n"
    )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test", unit=True)

    assert result["status"] == "failed"
    [sync_result] = result["results"]
    by_name = {t["name"]: t for t in sync_result["tests"]}
    assert by_name["renames"]["passed"] is True
    assert by_name["renames"]["mismatches"] == []
    assert by_name["wrong"]["passed"] is False
    assert by_name["wrong"]["mismatch_count"] == 1


@pytest.mark.asyncio
async def test_run_test_unit_fail_fast_skips_remaining_syncs(tmp_path: Path) -> None:
    """``fail_fast`` (#870 review) must also apply to the ``unit=True`` path
    — it was silently ignored there prior to routing through the shared
    ``run_unit_test_suite`` (same fix as the non-unit ``sync.tests`` path)."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    for name in ("first", "second"):
        (syncs_dir / f"{name}.yml").write_text(
            f"name: {name}\n"
            "model: ref('users')\n"
            "destination:\n"
            "  type: rest_api\n"
            "  url: https://example.com/hook\n"
            "unit_tests:\n"
            "  - name: wrong\n"
            "    given: [{ id: 1 }]\n"
            "    expect: [{ id: 999 }]\n"
        )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test", unit=True, fail_fast=True)

    assert result["status"] == "failed"
    assert len(result["results"]) == 2
    assert result["results"][1]["skipped"] is True
    assert result["results"][1]["reason"] == "fail_fast"


@pytest.mark.asyncio
async def test_run_test_unit_lookups_reported_as_failure(tmp_path: Path) -> None:
    """No fake lookup table yet (#780's own stated scope) — a sync with
    destination.lookups fails the unit test rather than silently running
    without the lookup step."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "orders.yml").write_text(
        "name: orders\n"
        "model: ref('orders')\n"
        "destination:\n"
        "  type: postgres\n"
        "  host_env: H\n"
        "  dbname_env: D\n"
        "  user_env: U\n"
        "  password_env: P\n"
        "  table: orders\n"
        "  upsert_key: [id]\n"
        "  lookups:\n"
        "    account_id: { table: accounts, match: { email: email }, select: id }\n"
        "unit_tests:\n"
        "  - name: cannot_run\n"
        "    given: [{ id: 1 }]\n"
        "    expect: [{ id: 1 }]\n"
    )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test", unit=True)

    assert result["status"] == "failed"
    test_entry = result["results"][0]["tests"][0]
    assert test_entry["passed"] is False
    assert "error" not in test_entry
    assert test_entry["error_category"] == "unknown"
    assert "lookups" not in str(test_entry)


@pytest.mark.asyncio
async def test_run_test_unit_sync_name_filters_first(tmp_path: Path) -> None:
    """unit=True composes with sync_name the same way the tests: path does."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    for name in ("a", "b"):
        (syncs_dir / f"{name}.yml").write_text(
            f"name: {name}\n"
            "model: ref('t')\n"
            "destination:\n"
            "  type: rest_api\n"
            "  url: https://example.com\n"
            "unit_tests:\n"
            "  - name: t\n"
            "    given: [{ id: 1 }]\n"
            "    expect: [{ id: 1 }]\n"
        )
    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_test", sync_name="a", unit=True)
    assert [r["sync"] for r in result["results"]] == ["a"]


# ---------------------------------------------------------------------------
# drt_get_status
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_status_no_history(server: FastMCP) -> None:
    result = await call(server, "drt_get_status")
    assert result == {}


@pytest.mark.asyncio
async def test_get_status_specific_not_found(server: FastMCP) -> None:
    result = await call(server, "drt_get_status", sync_name="nonexistent")
    assert "error" in result


@pytest.mark.asyncio
async def test_get_status_after_state_saved(server, project_dir: Path) -> None:
    from drt.state.manager import StateManager, SyncState

    StateManager(project_dir).save_sync(
        SyncState(
            sync_name="notify",
            last_run_at="2026-03-30T12:00:00",
            records_synced=42,
            status="success",
        )
    )
    result = await call(server, "drt_get_status", sync_name="notify")
    assert result["notify"]["records_synced"] == 42
    assert result["notify"]["status"] == "success"


@pytest.mark.asyncio
async def test_get_status_redacts_runtime_error_and_cursor(
    server: FastMCP, project_dir: Path
) -> None:
    from drt.state.manager import StateManager, SyncState

    secret_error = "recognisable_status_exception_1430"
    secret_cursor = "recognisable_status_cursor_1430"
    StateManager(project_dir).save_sync(
        SyncState(
            sync_name="notify",
            last_run_at="2026-03-30T12:00:00",
            records_synced=0,
            status="failed",
            error=secret_error,
            last_cursor_value=secret_cursor,
        )
    )

    result = await call(server, "drt_get_status", sync_name="notify")

    assert secret_error not in str(result)
    assert secret_cursor not in str(result)
    assert result["notify"]["status"] == "failed"
    assert result["notify"]["error"] is None
    assert result["notify"]["error_category"] == "runtime"
    assert result["notify"]["last_cursor_value"] is None
    assert result["notify"]["has_cursor"] is True


def test_get_status_rejects_allow_empty_without_check() -> None:
    from drt.mcp.tools.get_status import get_status

    result = get_status(object(), allow_empty=True)

    assert result == {"error": "allow_empty only applies together with check=True."}


def test_get_status_check_keeps_only_freshness_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from drt.mcp.tools.get_status import get_status

    class _State:
        @staticmethod
        def get_all() -> dict[str, object]:
            return {}

    class _Verdict:
        sync_name = "daily"

        @staticmethod
        def to_dict() -> dict[str, object]:
            return {"sync": "daily", "state": "never_run", "severity": "warn"}

    bundle = SimpleNamespace(history=object(), state=_State())
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_args: bundle)
    monkeypatch.setattr("drt.engine.freshness.evaluate_freshness", lambda *_args: [_Verdict()])
    monkeypatch.setattr("drt.engine.freshness.has_failure", lambda _verdicts: False)

    ctx = SimpleNamespace(
        project_dir=None,
        load_project_for_state=lambda: SimpleNamespace(),
        load_syncs=lambda: [SimpleNamespace(name="daily"), SimpleNamespace(name="unmonitored")],
    )

    result = get_status(ctx, check=True)

    assert result["ok"] is True
    assert result["checked"] == 1
    assert result["unmonitored"] == ["unmonitored"]
    assert result["syncs"] == [{"sync": "daily", "state": "never_run", "severity": "warn"}]


# ---------------------------------------------------------------------------
# drt_get_schema
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_schema_sync(server: FastMCP) -> None:
    schema = await call(server, "drt_get_schema", schema_type="sync")
    assert isinstance(schema, dict)
    assert "$defs" in schema or "properties" in schema
    assert "columns" in schema["properties"]
    assert "contract" in schema["properties"]
    assert schema["then"] == {
        "properties": {"columns": {"type": "array", "minItems": 1}},
        "required": ["columns"],
    }
    assert schema["$defs"]["ColumnConfig"]["properties"]["name"]["minLength"] == 1
    assert schema["$defs"]["ColumnConfig"]["properties"]["name"]["pattern"] == r"\S"


@pytest.mark.asyncio
async def test_get_schema_project(server: FastMCP) -> None:
    schema = await call(server, "drt_get_schema", schema_type="project")
    assert isinstance(schema, dict)
    assert "$defs" in schema or "properties" in schema


# ---------------------------------------------------------------------------
# drt_run_sync — compute_diff parameter (#413 parity)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_sync_returns_error_for_unknown_sync(project_dir: Path, monkeypatch: Any) -> None:
    """Unknown ``sync_name`` returns a structured error (no engine call).

    Bypasses ``load_profile`` (which would otherwise try to read the
    real ``~/.drt/profiles.yml`` on the developer's machine) — the
    sync-name match happens after profile loading in the flow.
    """
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())
    srv = create_server(project_dir)
    result = await call(srv, "drt_run_sync", sync_name="nonexistent")
    assert "error" in result
    assert "nonexistent" in result["error"]


@pytest.mark.asyncio
async def test_run_sync_compute_diff_requires_dry_run(server: FastMCP) -> None:
    """``compute_diff=True`` without ``dry_run=True`` is a contract
    violation — matches the CLI ``drt run --diff`` requiring
    ``--dry-run``. Returns a structured error rather than executing
    the sync against a live destination.
    """
    result = await call(
        server, "drt_run_sync", sync_name="notify", compute_diff=True, dry_run=False
    )
    assert "error" in result
    assert "dry_run" in result["error"]


@pytest.mark.asyncio
async def test_run_sync_diff_fields_requires_compute_diff(server: FastMCP) -> None:
    result = await call(server, "drt_run_sync", sync_name="notify", diff_fields="id")
    assert result["error"] == "diff_fields requires compute_diff=True."


@pytest.mark.asyncio
async def test_run_sync_diff_fields_rejects_invalid_list(server: FastMCP) -> None:
    result = await call(
        server,
        "drt_run_sync",
        sync_name="notify",
        dry_run=True,
        compute_diff=True,
        diff_fields="!secret",
    )
    assert "positive field names" in result["error"]


@pytest.mark.asyncio
async def test_run_sync_returns_unknown_diff_field_as_structured_failure(
    server: FastMCP, monkeypatch: Any
) -> None:
    def fail_with_unknown_field(*_args: Any, **_kwargs: Any) -> Any:
        raise ValueError("Unknown --diff-fields field(s): missing. Available columns: id.")

    monkeypatch.setattr("drt.engine.sync.run_sync", fail_with_unknown_field)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    result = await call(
        server,
        "drt_run_sync",
        sync_name="notify",
        dry_run=True,
        compute_diff=True,
        diff_fields="id",
    )

    assert result["failed"] == 1
    assert result["errors"] == ["Unknown --diff-fields field(s): missing. Available columns: id."]


@pytest.mark.asyncio
async def test_run_sync_compute_diff_threads_diff_into_response(
    project_dir: Path, monkeypatch: Any
) -> None:
    """``compute_diff=True`` + ``dry_run=True`` → response carries a
    ``diff`` field built from ``diff_to_dict``. This is the success
    path that exercises the load_project / run_sync / response-with-diff
    branch — which the error-path tests can't reach.

    Patches the engine + source/destination factory functions at
    their source modules so the inside-function imports resolve to
    the test doubles, avoiding a real warehouse / HTTP destination.
    """
    from drt.engine.sync import SyncResult

    fake_diff = object()  # diff_to_dict tolerates None / unknown shapes
    engine_kwargs: dict[str, Any] = {}

    def fake_run_sync(*_args: Any, **_kwargs: Any) -> SyncResult:
        engine_kwargs.update(_kwargs)
        result = SyncResult()
        result.success = 1
        result.failed = 0
        result.skipped_ai_filter = 2
        result.ai_rows_delivered_without_ai = 3
        result.warnings = ["AI cache read failed for sync 'notify' (OSError)"]
        result.diff = fake_diff  # type: ignore[attr-defined]
        return result

    def fake_diff_to_dict(_diff: object) -> dict[str, Any]:
        return {"added": [{"id": 1}], "updated": [], "deleted": [], "unchanged": []}

    # Patch the engine + factory layers at their source modules so the
    # inside-function imports inside `drt_run_sync` pick up the doubles.
    monkeypatch.setattr("drt.engine.sync.run_sync", fake_run_sync)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())
    monkeypatch.setattr("drt.cli.output.diff_to_dict", fake_diff_to_dict)

    srv = create_server(project_dir)
    result = await call(
        srv,
        "drt_run_sync",
        sync_name="notify",
        dry_run=True,
        compute_diff=True,
        diff_fields="id,score",
    )

    assert "diff" in result
    assert result["rows_skipped_ai_filter"] == 2
    assert result["ai_rows_delivered_without_ai"] == 3
    assert result["warnings"] == ["AI cache read failed for sync 'notify' (OSError)"]
    assert result["diff"] == {
        "added": [{"id": 1}],
        "updated": [],
        "deleted": [],
        "unchanged": [],
    }
    assert result["dry_run"] is True
    assert result["success"] == 1
    assert engine_kwargs["diff_fields"] == ["id", "score"]


@pytest.mark.asyncio
async def test_run_sync_forwards_safe_ai_artifact_metadata(
    project_dir: Path, monkeypatch: Any
) -> None:
    from drt.config.models import SyncConfig
    from drt.engine.sync import SyncResult

    ai_sync = SyncConfig.model_validate(
        {
            "name": "notify",
            "model": "SELECT 1",
            "destination": {"type": "rest_api", "url": "https://example.com/hook"},
            "sync": {
                "ai": {
                    "provider": "anthropic",
                    "model": "fake-model",
                    "prompt": "Summarize {{ row | tojson_safe }}",
                    "output_schema": {"type": "object"},
                    "group_by": ["segment"],
                    "group_summary_delivery": {
                        "type": "run_artifact",
                        "path": "summaries/{sync_name}/{sync_run_id}.json",
                    },
                }
            },
        }
    )
    monkeypatch.setattr("drt.mcp._context.McpContext.find_sync", lambda *_args, **_kwargs: ai_sync)

    def fake_run_sync(*_args: Any, **_kwargs: Any) -> SyncResult:
        result = SyncResult(success=1)
        result.ai_narrative = {
            "status": "delivered",
            "artifact_path": "narratives/notify/run-1.json",
            "provider_calls": 1,
        }
        result.ai_group_summary = {
            "status": "complete",
            "artifact_path": "summaries/notify/run-1.json",
            "provider_calls": 2,
            "generated_summary": "must not cross this boundary",
        }
        return result

    monkeypatch.setattr("drt.engine.sync.run_sync", fake_run_sync)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    result = await call(
        create_server(project_dir, allow_ai_execution=True),
        "drt_run_sync",
        sync_name="notify",
    )

    assert result["ai_narrative"]["artifact_path"] == "narratives/notify/run-1.json"
    assert result["ai_group_summary"]["provider_calls"] == 2
    assert "generated_summary" not in result["ai_group_summary"]


@pytest.mark.asyncio
async def test_run_sync_dry_run_without_compute_diff_omits_diff_field(
    project_dir: Path, monkeypatch: Any
) -> None:
    """``compute_diff=False`` → response has no ``diff`` field even
    when ``dry_run=True``. Exercises the response-building path
    without the diff serialisation branch."""
    from drt.engine.sync import SyncResult

    def fake_run_sync(*_args: Any, **_kwargs: Any) -> SyncResult:
        result = SyncResult()
        result.success = 1
        result.guards = {"tripped": [{"guard": "max_deletes"}], "forced": True}
        result.ddl = ["ALTER TABLE users ADD COLUMN score BIGINT"]
        return result

    monkeypatch.setattr("drt.engine.sync.run_sync", fake_run_sync)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    srv = create_server(project_dir)
    result = await call(srv, "drt_run_sync", sync_name="notify", dry_run=True)

    assert "diff" not in result
    assert result["dry_run"] is True
    assert result["success"] == 1
    assert result["guards"]["forced"] is True
    assert result["ddl"] == ["ALTER TABLE users ADD COLUMN score BIGINT"]


# ---------------------------------------------------------------------------
# drt_run_sync — limit / vars parameters (#870)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_sync_limit_and_vars_reach_the_engine(
    project_dir: Path, monkeypatch: Any
) -> None:
    """``limit``/``vars`` (#870) must actually reach ``engine.sync.run_sync``
    as ``extract_limit``/``vars`` — not just be accepted and dropped."""
    from drt.engine.sync import SyncResult

    captured: dict[str, Any] = {}

    def fake_run_sync(*_args: Any, **kwargs: Any) -> SyncResult:
        captured.update(kwargs)
        result = SyncResult()
        result.success = 1
        result.limit_applied = kwargs.get("extract_limit")
        return result

    monkeypatch.setattr("drt.engine.sync.run_sync", fake_run_sync)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    srv = create_server(project_dir)
    result = await call(
        srv,
        "drt_run_sync",
        sync_name="notify",
        limit=5,
        vars={"lookback_days": 1},
        force_guards=True,
        approved_by="reviewer@example.com",
    )

    assert captured["extract_limit"] == 5
    assert captured["vars"]["lookback_days"] == 1
    assert captured["force_guards"] is True
    assert result["approved_by"] == "reviewer@example.com"
    assert result["limit_applied"] == 5


@pytest.mark.asyncio
async def test_run_sync_force_guards_requires_named_approver(project_dir: Path) -> None:
    srv = create_server(project_dir)

    missing = await call(srv, "drt_run_sync", sync_name="notify", force_guards=True)
    blank = await call(
        srv,
        "drt_run_sync",
        sync_name="notify",
        force_guards=True,
        approved_by="   ",
    )

    assert "approved_by is required" in missing["error"]
    assert "approved_by is required" in blank["error"]


@pytest.mark.asyncio
async def test_run_sync_guard_refusal_is_structured(project_dir: Path, monkeypatch: Any) -> None:
    from drt.config.sync_options import GuardsConfig
    from drt.engine.guards import GuardTripped, evaluate_guards

    trip = evaluate_guards(
        GuardsConfig(max_deletes=0),
        creates=0,
        updates=0,
        deletes=1,
        source_rows=0,
        delete_baseline=2,
    )

    def guarded(*_args: Any, **_kwargs: Any) -> Any:
        raise GuardTripped(trip)

    monkeypatch.setattr("drt.engine.sync.run_sync", guarded)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    result = await call(create_server(project_dir), "drt_run_sync", sync_name="notify")

    assert result["failed"] == 1
    assert result["guards"]["forced"] is False
    assert result["guards"]["tripped"][0]["guard"] == "max_deletes"


@pytest.mark.asyncio
async def test_run_sync_non_guard_exception_still_propagates(
    project_dir: Path, monkeypatch: Any
) -> None:
    error = RuntimeError("ordinary failure")
    setattr(
        error,
        "_drt_sync_failure",
        {
            "rows_extracted": 5,
            "rows_synced": 0,
            "rows_failed": 1,
            "rows_skipped": 4,
            "sync_run_id": "sync-123",
        },
    )

    def boom(*_args: Any, **_kwargs: Any) -> Any:
        raise error

    monkeypatch.setattr("drt.engine.sync.run_sync", boom)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    with pytest.raises(Exception, match="ordinary failure"):
        await call(create_server(project_dir), "drt_run_sync", sync_name="notify")


@pytest.mark.asyncio
async def test_run_sync_failure_preserves_delivery_counts(
    project_dir: Path, monkeypatch: Any
) -> None:
    """A raised engine failure keeps the rows delivered before the failure.

    The engine attaches only bounded counters and correlation metadata to the
    exception. MCP must project those fields just like the CLI does, without
    exposing row values or changing the existing error text.
    """
    error = RuntimeError("destination unavailable")
    setattr(
        error,
        "_drt_sync_failure",
        {
            "rows_extracted": 5,
            "rows_synced": 3,
            "rows_failed": 1,
            "rows_skipped": 1,
            "rows_skipped_ai_filter": 2,
            "ai_rows_delivered_without_ai": 3,
            "sync_run_id": "sync-123",
        },
    )

    def fail(*_args: Any, **_kwargs: Any) -> Any:
        raise error

    monkeypatch.setattr("drt.engine.sync.run_sync", fail)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    result = await call(create_server(project_dir), "drt_run_sync", sync_name="notify")

    assert result["success"] == 3
    assert result["failed"] == 1
    assert result["status"] == "partial"
    assert result["errors"] == ["destination unavailable"]
    assert result["rows_extracted"] == 5
    assert result["rows_synced"] == 3
    assert result["rows_failed"] == 1
    assert result["rows_skipped"] == 1
    assert result["rows_skipped_ai_filter"] == 2
    assert result["ai_rows_delivered_without_ai"] == 3
    assert result["sync_run_id"] == "sync-123"
    assert "row_errors" not in result
    assert "records" not in result


@pytest.mark.asyncio
async def test_run_sync_replace_failure_is_not_reported_as_partial_delivery(
    project_dir: Path, monkeypatch: Any
) -> None:
    sync_file = next((project_dir / "syncs").glob("*.yml"))
    sync_file.write_text(sync_file.read_text() + "sync:\n  mode: replace\n")
    error = RuntimeError("swap failed after loading the shadow table")
    setattr(error, "_drt_sync_failure", {"rows_extracted": 3, "rows_synced": 3})

    def fail(*_args: Any, **_kwargs: Any) -> Any:
        raise error

    monkeypatch.setattr("drt.engine.sync.run_sync", fail)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    with pytest.raises(Exception, match="swap failed"):
        await call(create_server(project_dir), "drt_run_sync", sync_name="notify")


@pytest.mark.asyncio
async def test_run_sync_dry_run_failure_is_not_reported_as_partial_delivery(
    project_dir: Path, monkeypatch: Any
) -> None:
    error = RuntimeError("extraction failed after a preview batch")
    setattr(error, "_drt_sync_failure", {"rows_extracted": 3, "rows_synced": 3})

    def fail(*_args: Any, **_kwargs: Any) -> Any:
        raise error

    monkeypatch.setattr("drt.engine.sync.run_sync", fail)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    with pytest.raises(Exception, match="extraction failed"):
        await call(create_server(project_dir), "drt_run_sync", sync_name="notify", dry_run=True)


@pytest.mark.asyncio
async def test_run_sync_sql_hook_failure_preserves_delivery_counts_and_hook_fields(
    project_dir: Path, monkeypatch: Any
) -> None:
    """A SQL hook failure after delivery returns both counter sets and hook details."""
    from drt.sources.base import HookStatementOutcome, SqlHookExecutionError

    error = SqlHookExecutionError(
        HookStatementOutcome("post_load", 1, "failed", 0.01, "hook_timed_out")
    )
    setattr(
        error,
        "_drt_hook_failure",
        {
            "status": "partial",
            "rows_synced": 3,
            "rows_failed": 0,
            "hook_outcomes": [error.outcome.to_safe_dict()],
            "warnings": ["post-load hook warning"],
        },
    )
    setattr(
        error,
        "_drt_sync_failure",
        {
            "rows_extracted": 5,
            "rows_synced": 3,
            "rows_failed": 0,
            "rows_skipped": 2,
            "sync_run_id": "sync-123",
        },
    )

    def fail(*_args: Any, **_kwargs: Any) -> Any:
        raise error

    monkeypatch.setattr("drt.engine.sync.run_sync", fail)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    result = await call(create_server(project_dir), "drt_run_sync", sync_name="notify")

    assert result["success"] == 3
    assert result["failed"] == 0
    assert result["rows_extracted"] == 5
    assert result["rows_synced"] == 3
    assert result["rows_failed"] == 0
    assert result["rows_skipped"] == 2
    assert result["sync_run_id"] == "sync-123"
    assert result["hook_outcomes"] == [error.outcome.to_safe_dict()]
    assert result["warnings"] == ["post-load hook warning"]


@pytest.mark.asyncio
async def test_run_sync_limit_rejects_non_positive(project_dir: Path, monkeypatch: Any) -> None:
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())
    srv = create_server(project_dir)
    result = await call(srv, "drt_run_sync", sync_name="notify", limit=0)
    assert "error" in result
    assert "positive" in result["error"]


@pytest.mark.asyncio
async def test_run_sync_limit_rejected_for_mirror_mode(tmp_path: Path, monkeypatch: Any) -> None:
    """Matches the CLI guard (#774): a sampled mirror would DELETE the
    destination rows the sample skipped."""
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "mirror_sync.yml").write_text(
        "name: mirror_sync\n"
        "model: ref('users')\n"
        "sync:\n"
        "  mode: mirror\n"
        "  upsert_key: [id]\n"
        "destination:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: test\n"
        "  table: users\n"
        "  upsert_key: [id]\n"
    )
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())
    srv = create_server(tmp_path)
    result = await call(srv, "drt_run_sync", sync_name="mirror_sync", limit=5)
    assert "error" in result
    assert "mirror" in result["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("arguments", "expected"),
    [
        ({"dry_run": True, "compute_diff": True}, "compute_diff"),
        ({"limit": 1}, "limit"),
        ({"cursor_value": "10"}, "cursor_value"),
        ({"full_refresh": True}, "full_refresh"),
    ],
)
async def test_run_sync_refuses_backfill_incompatible_options_before_setup(
    project_dir: Path,
    monkeypatch: Any,
    arguments: dict[str, Any],
    expected: str,
) -> None:
    """Unsafe backfill options refuse before credentials, connectors, or state stores."""
    _write_backfill_sync(project_dir)

    def unexpected(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("runtime setup must not run for a refused backfill")

    monkeypatch.setattr("drt.config.credentials.load_profile", unexpected)
    monkeypatch.setattr("drt.cli.main._get_source", unexpected)
    monkeypatch.setattr("drt.cli.main._get_destination", unexpected)
    monkeypatch.setattr("drt.state.factory.build_state_bundle", unexpected)

    result = await call(
        create_server(project_dir),
        "drt_run_sync",
        sync_name="backfill",
        **arguments,
    )

    assert expected in result["error"]
    assert "sync.backfill" in result["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("arguments", "expected"),
    [
        ({"backfill_start": "3", "cursor_value": "10"}, "cursor_value"),
        ({"backfill_end": "9", "full_refresh": True}, "full_refresh"),
        ({"backfill_start": "3", "limit": 1}, "limit"),
    ],
)
async def test_run_sync_range_override_exclusions_fail_before_setup(
    project_dir: Path,
    monkeypatch: Any,
    arguments: dict[str, Any],
    expected: str,
) -> None:
    """backfill_start/backfill_end are exclusive with the other overrides (ADR 0021 s5)."""
    _write_backfill_sync(project_dir)

    def unexpected(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("runtime setup must not run for a refused range override")

    monkeypatch.setattr("drt.config.credentials.load_profile", unexpected)
    monkeypatch.setattr("drt.cli.main._get_source", unexpected)
    monkeypatch.setattr("drt.cli.main._get_destination", unexpected)
    monkeypatch.setattr("drt.state.factory.build_state_bundle", unexpected)

    result = await call(
        create_server(project_dir), "drt_run_sync", sync_name="backfill", **arguments
    )

    assert "mutually exclusive" in result["error"]
    assert expected in result["error"]


@pytest.mark.asyncio
async def test_run_sync_range_override_requires_a_backfill_sync(
    project_dir: Path, monkeypatch: Any
) -> None:
    def unexpected(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("runtime setup must not run for a refused range override")

    monkeypatch.setattr("drt.config.credentials.load_profile", unexpected)
    monkeypatch.setattr("drt.cli.main._get_source", unexpected)

    syncs = sorted(path.stem for path in (project_dir / "syncs").glob("*.yml"))
    assert syncs, "the fixture project must contain at least one sync"
    result = await call(
        create_server(project_dir), "drt_run_sync", sync_name=syncs[0], backfill_start="1"
    )

    assert "only valid for a sync with sync.backfill" in result["error"]


@pytest.mark.asyncio
async def test_run_sync_forwards_the_range_to_the_engine(
    project_dir: Path, monkeypatch: Any
) -> None:
    _write_backfill_sync(project_dir)
    seen: dict[str, Any] = {}

    def fake_engine(*args: Any, **kwargs: Any) -> Any:
        seen.update(kwargs)
        seen["dry_run"] = args[5]
        from drt.destinations.base import SyncResult

        result = SyncResult()
        result.backfill = {"ledger_bypassed": True}
        result.windows = [{"low": 3, "high": 6}]
        return result

    class _Bundle:
        state = object()
        history = object()
        dlq = object()
        ledger = None
        audit_trail = None

    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.state.factory.build_state_bundle", lambda *_a, **_k: _Bundle())
    monkeypatch.setattr("drt.cli._helpers.get_watermark_storage", lambda *_a, **_k: None)
    monkeypatch.setattr("drt.engine.sync.run_sync", fake_engine)
    monkeypatch.setattr(
        "drt.config.credentials.resolve_profile_paths", lambda profile, _dir: profile
    )

    result = await call(
        create_server(project_dir),
        "drt_run_sync",
        sync_name="backfill",
        dry_run=True,
        backfill_start="3",
        backfill_end="9",
    )

    assert seen["backfill_start"] == "3" and seen["backfill_end"] == "9"
    assert seen["dry_run"] is True
    assert seen["allow_backfill_execution"] is True
    assert result["backfill"]["ledger_bypassed"] is True
    assert result["windows"] == [{"low": 3, "high": 6}]


@pytest.mark.asyncio
async def test_run_sync_real_engine_writes_one_aggregate_history_and_one_degraded_alert(
    project_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sqlite3
    from unittest.mock import MagicMock

    import yaml

    from drt.config.credentials import SQLiteProfile
    from drt.config.models import DestinationConfig, SyncOptions
    from drt.config.parser import load_project
    from drt.destinations.base import SyncResult
    from drt.state.factory import build_state_bundle
    from drt.state.history import LocalHistoryManager

    database = project_dir / "events.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE events (id INTEGER PRIMARY KEY)")
        connection.executemany("INSERT INTO events VALUES (?)", [(value,) for value in range(20)])
    (project_dir / "drt_project.yml").write_text(
        yaml.safe_dump(
            {
                "name": "test-project",
                "profile": "default",
                "history": {"retention_days": 17},
            }
        )
    )
    (project_dir / "syncs" / "backfill.yml").write_text(
        yaml.safe_dump(
            {
                "name": "backfill",
                "model": "SELECT id FROM events",
                "alerts": {
                    "on_degraded": {
                        "channels": [{"type": "webhook", "url": "https://example.test"}],
                        "conditions": {"rows_extracted": {"gt": 0}},
                    }
                },
                "sync": {
                    "mode": "incremental",
                    "cursor_field": "id",
                    "backfill": {"window": 10, "start": 0, "end": 20},
                },
                "destination": {
                    "type": "postgres",
                    "host": "localhost",
                    "dbname": "test",
                    "table": "events",
                    "upsert_key": ["id"],
                },
            }
        )
    )

    class SuccessfulDestination:
        @classmethod
        def backfill_unsupported_reason(cls, config: DestinationConfig) -> str | None:
            return None

        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            return SyncResult(success=len(records))

    send = MagicMock()
    prune_calls: list[tuple[str, int]] = []
    real_prune = LocalHistoryManager.prune

    def record_prune(self: LocalHistoryManager, sync_name: str, retention_days: int) -> int:
        prune_calls.append((sync_name, retention_days))
        return real_prune(self, sync_name, retention_days)

    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: SQLiteProfile(type="sqlite", database=str(database)),
    )
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: SuccessfulDestination())
    monkeypatch.setattr("drt.alerts.dispatcher.send_webhook_alert", send)
    monkeypatch.setattr(LocalHistoryManager, "prune", record_prune)

    response = await call(create_server(project_dir), "drt_run_sync", sync_name="backfill")

    history = build_state_bundle(load_project(project_dir), project_dir).history.read("backfill")
    assert response["success"] == 20
    assert len(response["windows"]) == 2
    assert [item["metric"] for item in response["conditions_tripped"]] == ["rows_extracted"]
    assert len(history) == 1
    assert history[0].backfill is not None
    assert history[0].backfill["windows_completed"] == 2
    assert prune_calls == [("backfill", 17)]
    send.assert_called_once()


@pytest.mark.asyncio
async def test_run_sync_ordinary_run_writes_no_history_and_dispatches_no_degraded_alert(
    project_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sqlite3
    from unittest.mock import MagicMock

    import yaml

    from drt.config.credentials import SQLiteProfile
    from drt.config.models import DestinationConfig, SyncOptions
    from drt.config.parser import load_project
    from drt.destinations.base import SyncResult
    from drt.state.factory import build_state_bundle

    database = project_dir / "ordinary.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE events (id INTEGER PRIMARY KEY)")
        connection.execute("INSERT INTO events VALUES (1)")
    (project_dir / "drt_project.yml").write_text(
        yaml.safe_dump(
            {
                "name": "test-project",
                "profile": "default",
                "history": {"retention_days": 17},
            }
        )
    )
    (project_dir / "syncs" / "notify.yml").write_text(
        yaml.safe_dump(
            {
                "name": "notify",
                "model": "SELECT id FROM events",
                "alerts": {
                    "on_degraded": {
                        "channels": [{"type": "webhook", "url": "https://example.test"}],
                        "conditions": {"rows_extracted": {"gt": 0}},
                    }
                },
                "destination": {"type": "rest_api", "url": "https://example.test/hook"},
            }
        )
    )

    class SuccessfulDestination:
        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            return SyncResult(success=len(records))

    send = MagicMock()
    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: SQLiteProfile(type="sqlite", database=str(database)),
    )
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: SuccessfulDestination())
    monkeypatch.setattr("drt.alerts.dispatcher.send_webhook_alert", send)

    response = await call(create_server(project_dir), "drt_run_sync", sync_name="notify")

    history = build_state_bundle(load_project(project_dir), project_dir).history.read("notify")
    assert response["success"] == 1
    assert "conditions_tripped" not in response
    assert history == []
    send.assert_not_called()


@pytest.mark.asyncio
async def test_run_sync_real_engine_failure_returns_sanitized_window_metadata(
    project_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sqlite3

    import yaml

    from drt.config.credentials import SQLiteProfile
    from drt.config.models import DestinationConfig, SyncOptions
    from drt.destinations.base import SyncResult

    database = project_dir / "events.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, payload TEXT)")
        connection.executemany(
            "INSERT INTO events VALUES (?, ?)",
            [(value, f"row-secret-{value}") for value in range(4)],
        )
    (project_dir / "syncs" / "backfill.yml").write_text(
        yaml.safe_dump(
            {
                "name": "backfill",
                "model": "SELECT id, payload FROM events",
                "sync": {
                    "mode": "incremental",
                    "cursor_field": "id",
                    "batch_size": 1,
                    "backfill": {"window": 2, "start": 0, "end": 4},
                },
                "destination": {
                    "type": "postgres",
                    "host": "localhost",
                    "dbname": "test",
                    "table": "events",
                    "upsert_key": ["id"],
                },
            }
        )
    )

    class ExplodingDestination:
        def __init__(self) -> None:
            self.calls = 0

        @classmethod
        def backfill_unsupported_reason(cls, config: DestinationConfig) -> str | None:
            return None

        def load(
            self,
            records: list[dict[str, Any]],
            config: DestinationConfig,
            sync_options: SyncOptions,
        ) -> SyncResult:
            self.calls += 1
            if self.calls == 4:
                raise RuntimeError("destination unavailable")
            return SyncResult(success=len(records))

    class MultiBatchSource:
        def __init__(self) -> None:
            self.calls = 0

        def extract(
            self,
            query: str,
            profile: SQLiteProfile,
            *,
            query_tags: dict[str, str] | None = None,
        ) -> Iterator[dict[str, Any]]:
            low = self.calls * 2
            self.calls += 1
            yield {"id": low, "payload": f"row-secret-{low}"}
            yield {"id": low + 1, "payload": f"row-secret-{low + 1}"}

    destination = ExplodingDestination()
    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: SQLiteProfile(type="sqlite", database=str(database)),
    )
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: MultiBatchSource())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: destination)

    response = await call(create_server(project_dir), "drt_run_sync", sync_name="backfill")

    assert response["failed"] == 1
    assert response["sync_run_id"]
    assert response["rows_extracted"] == 4
    assert response["rows_synced"] == 3
    assert response["backfill"]["failed_window_bounds"] == {"low": 2, "high": 4}
    assert [window["status"] for window in response["windows"]] == ["success", "failed"]
    failed_window = response["windows"][1]
    assert failed_window["rows_extracted"] == 2
    assert failed_window["rows_synced"] == 1
    assert failed_window["rows_failed"] == 0
    assert failed_window["rows_skipped"] == 0
    assert all("error" not in window for window in response["windows"])
    assert "row-secret" not in repr(response["backfill"]) + repr(response["windows"])


@pytest.mark.asyncio
async def test_run_sync_backfill_with_skip_wires_dlq_observer(
    project_dir: Path, monkeypatch: Any
) -> None:
    """MCP must persist pinpointed skipped rows just like the CLI composition."""
    from drt.config.parser import load_project
    from drt.engine.sync import SyncResult
    from drt.state.dlq import DeadLetter
    from drt.state.factory import build_state_bundle

    _write_backfill_sync(project_dir, dlq=True)

    def fake_run_sync(*_args: Any, **kwargs: Any) -> SyncResult:
        observer = kwargs["observer"]
        observer.on_records_failed(
            "backfill",
            [DeadLetter(record={"id": 7}, error_message="destination rejected row")],
        )
        observer.on_sync_ended("backfill")
        result = SyncResult()
        result.failed = 1
        result.skipped = 1
        return result

    monkeypatch.setattr("drt.engine.sync.run_sync", fake_run_sync)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    result = await call(create_server(project_dir), "drt_run_sync", sync_name="backfill")

    queue = build_state_bundle(load_project(project_dir), project_dir)
    assert result["failed"] == 1
    assert queue.dlq.read("backfill")[0].record == {"id": 7}


# ---------------------------------------------------------------------------
# drt_doctor — environment diagnostics (mirrors `drt doctor` CLI)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_doctor_returns_structured_report(project_dir: Path, monkeypatch: Any) -> None:
    """``drt_doctor`` returns ``{passed, checks}`` with at minimum
    Python version + drt version + project file rows.
    """
    # `_check_*` helpers in drt/cli/doctor.py read from CWD; cd into
    # the temp project so project_file and profile checks see real
    # files instead of whatever the test runner's CWD is.
    monkeypatch.chdir(project_dir)
    srv = create_server(project_dir)

    result = await call(srv, "drt_doctor")
    assert "passed" in result
    assert "checks" in result
    assert isinstance(result["checks"], list)
    # At minimum: Python version, drt version, project file
    names = {c["name"] for c in result["checks"]}
    assert "Python version" in names
    assert "drt version" in names
    assert "Project file" in names
    # Each check has the documented shape
    for check in result["checks"]:
        assert set(check.keys()) >= {"category", "name", "ok", "message"}


@pytest.mark.asyncio
async def test_doctor_passes_on_well_formed_project(project_dir: Path, monkeypatch: Any) -> None:
    """On a well-formed project (project file + profile file + syncs/),
    ``passed`` is True. The fixture creates exactly this shape, so any
    regression that breaks the happy path surfaces here."""
    monkeypatch.chdir(project_dir)

    # Profile fixture: ~/.drt/profiles.yml gets read by _check_profile.
    # The fixture project references profile "default"; provide a
    # minimal profiles.yml under a fake HOME to keep the test
    # self-contained and avoid touching the developer's real
    # ~/.drt/profiles.yml.
    fake_home = project_dir / "fake_home"
    (fake_home / ".drt").mkdir(parents=True)
    (fake_home / ".drt" / "profiles.yml").write_text("default: { type: duckdb }\n")
    monkeypatch.setenv("HOME", str(fake_home))

    srv = create_server(project_dir)
    result = await call(srv, "drt_doctor")
    assert result["passed"] is True


@pytest.mark.asyncio
async def test_doctor_fails_without_project_file(tmp_path: Path, monkeypatch: Any) -> None:
    """Outside a drt project, ``passed`` is False — the project-file
    check is required for a green report."""
    srv = create_server(tmp_path)
    monkeypatch.chdir(tmp_path)  # empty dir, no drt_project.yml
    result = await call(srv, "drt_doctor")
    assert result["passed"] is False
    project_file_row = next(c for c in result["checks"] if c["name"] == "Project file")
    assert project_file_row["ok"] is False


@pytest.mark.asyncio
async def test_server_lists_drt_doctor_tool() -> None:
    """The newly added `drt_doctor` is registered alongside the
    existing tools."""
    srv = create_server()
    tools = await srv._local_provider._list_tools()
    tool_names = {t.name for t in tools}
    assert "drt_doctor" in tool_names


# ---------------------------------------------------------------------------
# drt_list_connectors — inventory / registry parity (#718)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_connectors_matches_connector_ssot(server: FastMCP) -> None:
    """The MCP inventory must list *exactly* the registered connector types.

    This is the test-time guard against the drift that let `salesforce_bulk`
    silently fall out of the inventory: comparing against the `drt.config.
    connectors` SSoT (kept in lockstep with the registry by
    `test_cli_list_connectors`) catches both missing and extra entries.
    """
    from drt.config.connectors import DESTINATIONS, SOURCES

    result = await call(server, "drt_list_connectors")
    assert {c["type"] for c in result["destinations"]} == {t for t, _ in DESTINATIONS}
    assert {c["type"] for c in result["sources"]} == {t for t, _ in SOURCES}


# ---------------------------------------------------------------------------
# drt_dlq — Dead Letter Queue inspection (#718, v0.7.9 parity)
# ---------------------------------------------------------------------------


def _seed_dlq(project_dir: Path, ids: list[int]) -> None:
    from drt.state.dlq import DeadLetter, DlqStore

    DlqStore(project_dir).append(
        "notify",
        [DeadLetter(record={"id": i}, error_message="boom") for i in ids],
    )


@pytest.mark.asyncio
async def test_dlq_empty_project_reports_no_depths(server: FastMCP) -> None:
    result = await call(server, "drt_dlq")
    assert result == {"depths": {}}


@pytest.mark.asyncio
async def test_dlq_reports_depth_and_records(server: FastMCP, project_dir: Path) -> None:
    _seed_dlq(project_dir, [1, 2, 3])
    result = await call(server, "drt_dlq", sync_name="notify")
    assert result["depth"] == 3
    assert [r["record"]["id"] for r in result["records"]] == [1, 2, 3]
    assert result["truncated"] is False


@pytest.mark.asyncio
async def test_dlq_truncates_records_to_limit(server: FastMCP, project_dir: Path) -> None:
    _seed_dlq(project_dir, [1, 2, 3, 4, 5])
    result = await call(server, "drt_dlq", sync_name="notify", limit=2)
    assert result["depth"] == 5
    assert len(result["records"]) == 2
    assert result["truncated"] is True


@pytest.mark.asyncio
async def test_dlq_all_depths(server: FastMCP, project_dir: Path) -> None:
    _seed_dlq(project_dir, [1, 2])
    result = await call(server, "drt_dlq")
    assert result["depths"] == {"notify": 2}


# ---------------------------------------------------------------------------
# drt_retry — Dead Letter Queue replay (#718, mirrors `drt retry`)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_retry_empty_queue(server: FastMCP) -> None:
    result = await call(server, "drt_retry", sync_name="notify")
    assert result["status"] == "empty"


@pytest.mark.asyncio
async def test_retry_unknown_sync(server: FastMCP) -> None:
    result = await call(server, "drt_retry", sync_name="nope")
    assert "error" in result


@pytest.mark.asyncio
async def test_retry_negative_limit(server: FastMCP) -> None:
    result = await call(server, "drt_retry", sync_name="notify", limit=-1)
    assert "error" in result


@pytest.mark.asyncio
async def test_retry_dry_run_sends_nothing(server: FastMCP, project_dir: Path) -> None:
    _seed_dlq(project_dir, [1, 2, 3])
    result = await call(server, "drt_retry", sync_name="notify", dry_run=True)
    assert result["status"] == "dry_run"
    assert result["would_retry"] == 3
    from drt.state.dlq import DlqStore

    assert DlqStore(project_dir).depth("notify") == 3  # untouched


@pytest.mark.asyncio
async def test_retry_clear(server: FastMCP, project_dir: Path) -> None:
    _seed_dlq(project_dir, [1, 2, 3])
    result = await call(server, "drt_retry", sync_name="notify", clear=True)
    assert result["status"] == "cleared"
    assert result["cleared"] == 3
    from drt.state.dlq import DlqStore

    assert DlqStore(project_dir).depth("notify") == 0


# ---------------------------------------------------------------------------
# drt_get_manifest — sync catalog + lineage (#718, `drt docs` JSON)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_manifest_returns_catalog(server: FastMCP) -> None:
    result = await call(server, "drt_get_manifest")
    assert isinstance(result, dict)
    assert "schema_version" in result
    assert [s["name"] for s in result["syncs"]] == ["notify"]


@pytest.mark.asyncio
async def test_get_manifest_labels_are_docs_safe_by_default(server: FastMCP) -> None:
    """The manifest is the same artifact `drt docs generate` ships (#696), so
    the MCP tool defaults to the same safe labels as the CLI."""
    import json

    result = await call(server, "drt_get_manifest")
    assert result["destinations"][0]["label"] == "rest_api"
    assert "example.com" not in json.dumps(result)


@pytest.mark.asyncio
async def test_get_manifest_full_labels_opts_in(server: FastMCP) -> None:
    """`full_labels=True` mirrors `drt docs generate --full-labels`."""
    result = await call(server, "drt_get_manifest", full_labels=True)
    assert result["destinations"][0]["label"] == "rest_api (https://example.com/hook)"


def _seed_history(project_dir: Path, n: int) -> None:
    import json

    hist_dir = project_dir / ".drt" / "history"
    hist_dir.mkdir(parents=True, exist_ok=True)
    (hist_dir / "notify.jsonl").write_text(
        "".join(
            json.dumps(
                {
                    "sync_name": "notify",
                    "started_at": f"2026-05-14T0{i}:00:00+00:00",
                    "completed_at": f"2026-05-14T0{i}:00:05+00:00",
                    "duration_seconds": 5.0,
                    "status": "success",
                    "records_synced": 10,
                    "records_failed": 0,
                    "errors": [],
                    "cursor_value_used": None,
                    "dry_run": False,
                }
            )
            + "\n"
            for i in range(n)
        )
    )


@pytest.mark.asyncio
async def test_get_manifest_history_depth_mirrors_cli(server: FastMCP, project_dir: Path) -> None:
    """`history_depth` mirrors `drt docs generate --history-depth` (schema v2, #698):
    runs ride along with `include_state`, newest first, capped at the depth."""
    _seed_history(project_dir, 3)

    result = await call(server, "drt_get_manifest", include_state=True, history_depth=2)
    runs = result["syncs"][0]["runs"]
    assert len(runs) == 2
    assert runs[0]["started_at"] == "2026-05-14T02:00:00+00:00"
    assert result["syncs"][0]["dlq_depth"] == 0

    # Without include_state the manifest stays catalog-only, like the CLI.
    result = await call(server, "drt_get_manifest", history_depth=2)
    assert "runs" not in result["syncs"][0]


@pytest.mark.asyncio
async def test_run_test_drops_runtime_record_values(tmp_path: Path) -> None:
    """Unit-test mismatch text can contain the compared record values."""
    record_value = "recognisable_record_value_1430"
    (tmp_path / "drt_project.yml").write_text("name: test\nprofile: default\n")
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    (syncs_dir / "notify.yml").write_text(
        "name: notify\n"
        "model: ref('users')\n"
        "destination:\n"
        "  type: rest_api\n"
        "  url: https://example.com/hook\n"
        "unit_tests:\n"
        "  - name: mismatch\n"
        f"    given: [{{ id: 1, email: {record_value} }}]\n"
        "    expect: [{ id: 999 }]\n"
    )

    result = await call(create_server(tmp_path), "drt_run_test", unit=True)

    assert record_value not in str(result)
    test_entry = result["results"][0]["tests"][0]
    assert test_entry["mismatch_count"] == 1
    assert "mismatches" not in test_entry


@pytest.mark.asyncio
async def test_get_manifest_drops_runtime_values_even_with_full_labels(
    server: FastMCP, project_dir: Path
) -> None:
    exception_text = "recognisable_runtime_exception_1430"
    import json

    (project_dir / ".drt").mkdir()
    (project_dir / ".drt" / "state.json").write_text(
        json.dumps(
            {
                "notify": {
                    "sync_name": "notify",
                    "last_run_at": "2026-05-14T00:00:00Z",
                    "records_synced": 0,
                    "status": "failed",
                    "error": exception_text,
                    "last_cursor_value": "recognisable_manifest_cursor_1430",
                }
            }
        )
    )
    (project_dir / ".drt" / "history").mkdir()
    (project_dir / ".drt" / "history" / "notify.jsonl").write_text(
        json.dumps(
            {
                "sync_name": "notify",
                "started_at": "2026-05-14T00:00:00+00:00",
                "completed_at": "2026-05-14T00:00:05+00:00",
                "duration_seconds": 5.0,
                "status": "failed",
                "records_synced": 0,
                "records_failed": 1,
                "errors": [exception_text],
                "cursor_value_used": "recognisable_manifest_run_cursor_1430",
                "dry_run": False,
            }
        )
        + "\n"
    )

    safe = await call(server, "drt_get_manifest", include_state=True)
    assert exception_text not in str(safe)
    assert "recognisable_manifest_cursor_1430" not in str(safe)
    assert "recognisable_manifest_run_cursor_1430" not in str(safe)
    assert safe["syncs"][0]["state"]["last_error"] is None
    assert safe["syncs"][0]["state"]["last_cursor_value"] is None
    assert safe["syncs"][0]["runs"][0]["errors"] == []
    assert safe["syncs"][0]["runs"][0]["cursor_value_used"] is None

    full = await call(server, "drt_get_manifest", include_state=True, full_labels=True)
    assert exception_text not in str(full)
    assert "recognisable_manifest_cursor_1430" not in str(full)
    assert "recognisable_manifest_run_cursor_1430" not in str(full)
    assert full["syncs"][0]["state"]["last_error"] is None
    assert full["syncs"][0]["state"]["last_cursor_value"] is None
    assert full["syncs"][0]["runs"][0]["errors"] == []
    assert full["syncs"][0]["runs"][0]["cursor_value_used"] is None
    assert full["destinations"][0]["label"] == "rest_api (https://example.com/hook)"


@pytest.mark.asyncio
async def test_get_history_categorizes_errors_and_drops_cursor_values(
    server: FastMCP, project_dir: Path
) -> None:
    import json

    secret_error = "recognisable_history_exception_1430"
    secret_cursor = "recognisable_history_cursor_1430"
    history_dir = project_dir / ".drt" / "history"
    history_dir.mkdir(parents=True)
    (history_dir / "notify.jsonl").write_text(
        json.dumps(
            {
                "sync_name": "notify",
                "started_at": "2026-05-14T00:00:00+00:00",
                "completed_at": "2026-05-14T00:00:05+00:00",
                "duration_seconds": 5.0,
                "status": "failed",
                "records_synced": 0,
                "records_failed": 1,
                "errors": [secret_error, "second runtime error"],
                "cursor_value_used": secret_cursor,
                "dry_run": False,
            }
        )
        + "\n"
    )

    result = await call(server, "drt_get_history", sync_name="notify")
    entry = result["entries"][0]

    assert secret_error not in str(result)
    assert secret_cursor not in str(result)
    assert entry["errors"] == ["runtime", "runtime"]
    assert entry["cursor_value_used"] is None


@pytest.mark.asyncio
async def test_get_history_redacts_backfill_cursor_values(
    server: FastMCP, project_dir: Path
) -> None:
    import json

    secrets = {
        "requested": "recognisable_backfill_requested_cursor_1430",
        "effective": "recognisable_backfill_effective_cursor_1430",
        "ceiling": "recognisable_backfill_ceiling_cursor_1430",
        "low": "recognisable_backfill_low_cursor_1430",
        "high": "recognisable_backfill_high_cursor_1430",
        "last": "recognisable_backfill_last_cursor_1430",
        "checkpoint": "recognisable_backfill_checkpoint_1430",
    }
    history_dir = project_dir / ".drt" / "history"
    history_dir.mkdir(parents=True)
    (history_dir / "notify.jsonl").write_text(
        json.dumps(
            {
                "sync_name": "notify",
                "started_at": "2026-05-14T00:00:00+00:00",
                "completed_at": "2026-05-14T00:00:05+00:00",
                "duration_seconds": 5.0,
                "status": "success",
                "records_synced": 3,
                "records_failed": 0,
                "errors": [],
                "cursor_value_used": secrets["last"],
                "dry_run": False,
                "backfill": {
                    "requested_start": secrets["requested"],
                    "effective_start": secrets["effective"],
                    "ceiling": secrets["ceiling"],
                    "window": 10,
                    "windows": [
                        {
                            "low": secrets["low"],
                            "high": secrets["high"],
                            "last_cursor": secrets["last"],
                            "rows_synced": 3,
                        }
                    ],
                    "failed_window_bounds": {
                        "low": secrets["low"],
                        "high": secrets["high"],
                    },
                    "final_checkpoint": secrets["checkpoint"],
                },
            }
        )
        + "\n"
    )

    result = await call(server, "drt_get_history", sync_name="notify")
    entry = result["entries"][0]

    assert not any(secret in str(result) for secret in secrets.values())
    assert entry["cursor_value_used"] is None
    assert entry["backfill"]["requested_start"] is None
    assert entry["backfill"]["effective_start"] is None
    assert entry["backfill"]["ceiling"] is None
    assert entry["backfill"]["window"] == 10
    assert entry["backfill"]["windows"][0] == {
        "low": None,
        "high": None,
        "last_cursor": None,
        "rows_synced": 3,
    }
    assert entry["backfill"]["failed_window_bounds"] == {"low": None, "high": None}
    assert entry["backfill"]["final_checkpoint"] is None


def test_history_projection_handles_unexpected_metadata_shapes() -> None:
    from types import SimpleNamespace

    from drt.mcp.tools.get_history import _history_entry_to_mcp_dict

    projected = _history_entry_to_mcp_dict(
        SimpleNamespace(to_json_dict=lambda: {1: "safe", "errors": "unexpected"})
    )

    assert projected == {1: "safe", "errors": [], "cursor_value_used": None}


@pytest.mark.asyncio
async def test_get_manifest_skips_malformed_sync_entries(
    project_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from drt.docs import builder

    monkeypatch.setattr(
        builder,
        "build_manifest",
        lambda *args, **kwargs: SimpleNamespace(
            to_dict=lambda: {"syncs": [None, {"state": {"last_error": "secret"}}]}
        ),
    )

    result = await call(create_server(project_dir), "drt_get_manifest")

    assert result["syncs"] == [None, {"state": {"last_error": None}}]


# ---------------------------------------------------------------------------
# drt_list_profiles / drt_test_profile — credential diagnostics (#718)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_profiles(server: FastMCP, monkeypatch: Any) -> None:
    monkeypatch.setattr(
        "drt.config.credentials.load_raw_profiles",
        lambda: {"default": {"type": "duckdb"}, "prod": {"type": "bigquery"}},
    )
    result = await call(server, "drt_list_profiles")
    assert result["profiles"] == [
        {"name": "default", "type": "duckdb"},
        {"name": "prod", "type": "bigquery"},
    ]


@pytest.mark.asyncio
async def test_test_profile_not_found(server: FastMCP, monkeypatch: Any) -> None:
    def _raise(_name: str) -> Any:
        raise KeyError("Profile 'nope' not found.")

    monkeypatch.setattr("drt.config.credentials.load_profile", _raise)
    result = await call(server, "drt_test_profile", name="nope")
    assert result["ok"] is False
    assert "error" in result


@pytest.mark.asyncio
async def test_test_profile_ok(server: FastMCP, monkeypatch: Any) -> None:
    from types import SimpleNamespace

    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: SimpleNamespace(type="duckdb"),
    )
    monkeypatch.setattr(
        "drt.connectors.registry.get_source",
        lambda _profile: SimpleNamespace(test_connection=lambda _p: True),
    )
    result = await call(server, "drt_test_profile", name="default")
    assert result == {"name": "default", "type": "duckdb", "ok": True}


@pytest.mark.asyncio
async def test_test_profile_connection_error(server: FastMCP, monkeypatch: Any) -> None:
    """A source whose test_connection raises → ok=False with the error message
    (the profile loaded fine, so `type` is still reported)."""
    from types import SimpleNamespace

    def _boom(_profile: object) -> bool:
        raise ConnectionError("connection refused")

    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: SimpleNamespace(type="postgres"),
    )
    monkeypatch.setattr(
        "drt.connectors.registry.get_source",
        lambda _profile: SimpleNamespace(test_connection=_boom),
    )
    result = await call(server, "drt_test_profile", name="prod")
    assert result["ok"] is False
    assert result["type"] == "postgres"
    assert "connection refused" in result["error"]


@pytest.mark.asyncio
async def test_test_profile_resolves_secrets_from_server_project_not_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.config.credentials import resolve_env

    project = tmp_path / "project"
    cwd = tmp_path / "cwd"
    fake_home = tmp_path / "home"
    for path in (project, cwd, fake_home / ".drt"):
        path.mkdir(parents=True)
    (project / ".drt").mkdir()
    (cwd / ".drt").mkdir()
    (project / ".drt" / "secrets.toml").write_text('[sources]\nMCP_PASSWORD = "project-secret"\n')
    (cwd / ".drt" / "secrets.toml").write_text('[sources]\nMCP_PASSWORD = "wrong-cwd-secret"\n')
    (fake_home / ".drt" / "profiles.yml").write_text(
        "default:\n"
        "  type: postgres\n"
        "  host: localhost\n"
        "  dbname: analytics\n"
        "  user: drt\n"
        "  password_env: MCP_PASSWORD\n"
    )
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.delenv("MCP_PASSWORD", raising=False)
    monkeypatch.chdir(cwd)
    seen: list[str | None] = []

    def get_source(_profile: Any) -> Any:
        def test_connection(profile: Any) -> bool:
            seen.append(resolve_env(profile.password, profile.password_env))
            return True

        return type("Source", (), {"test_connection": staticmethod(test_connection)})()

    monkeypatch.setattr("drt.connectors.registry.get_source", get_source)
    result = await call(create_server(project), "drt_test_profile", name="default")

    assert result == {"name": "default", "type": "postgres", "ok": True}
    assert seen == ["project-secret"]


# ---------------------------------------------------------------------------
# drt_run_sync — cursor_value / profile_name overrides (#718)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_sync_threads_profile_override_and_full_mode_cursor_guard(
    project_dir: Path, monkeypatch: Any
) -> None:
    """`profile_name` is resolved via `resolve_profile_name(override, default)`,
    and `cursor_value` is suppressed for a non-incremental sync (the fixture
    `notify` is full-mode), mirroring the `drt run` guard."""
    from drt.engine.sync import SyncResult

    resolve_args: dict[str, Any] = {}
    captured: dict[str, Any] = {}

    def fake_resolve(override: str | None, default: str) -> str:
        resolve_args["value"] = (override, default)
        return "default"

    def fake_run_sync(*_args: Any, **kwargs: Any) -> SyncResult:
        captured.update(kwargs)
        return SyncResult()

    monkeypatch.setattr("drt.cli._helpers.resolve_profile_name", fake_resolve)
    monkeypatch.setattr("drt.engine.sync.run_sync", fake_run_sync)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())

    srv = create_server(project_dir)
    await call(srv, "drt_run_sync", sync_name="notify", cursor_value="100", profile_name="prod")

    assert resolve_args["value"] == ("prod", "default")
    assert captured["cursor_value_override"] is None  # full-mode sync → guarded off


@pytest.mark.asyncio
async def test_server_lists_new_parity_tools() -> None:
    srv = create_server()
    tools = await srv._local_provider._list_tools()
    names = {t.name for t in tools}
    assert {
        "drt_dlq",
        "drt_retry",
        "drt_get_manifest",
        "drt_list_profiles",
        "drt_test_profile",
    } <= names


# ---------------------------------------------------------------------------
# drt_state_show / drt_state_reset (#776)
# ---------------------------------------------------------------------------
#
# Added with the feature rather than retrofitted. The #870 audit found the
# v0.8.0 flag wave (--limit / --fail-fast / --failed / --vars) never reached
# MCP at all, so an agent driving drt could not do the safe thing. Shipping
# the CLI and the tool together is the fix for that pattern, not just for
# this feature.


@pytest.mark.asyncio
async def test_state_show_reports_no_state(server: FastMCP) -> None:
    result = await call(server, "drt_state_show", sync_name="never-run")
    assert result.get("state") is None


@pytest.mark.asyncio
async def test_state_show_redacts_the_stored_watermark(server: FastMCP, project_dir: Path) -> None:
    from drt.state.manager import StateManager, SyncState

    StateManager(project_dir).save_sync(
        SyncState(
            sync_name="users",
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=7,
            status="success",
            last_cursor_value="recognisable_state_cursor_1430",
        )
    )

    result = await call(server, "drt_state_show", sync_name="users")

    assert "recognisable_state_cursor_1430" not in str(result)
    assert result["state"]["last_cursor_value"] is None


@pytest.mark.asyncio
async def test_state_reset_requires_a_level(server: FastMCP, project_dir: Path) -> None:
    """Same safety property as the CLI: never treat "no level" as "all of it".

    An agent is *more* likely to call this with defaults than a human is, so
    the refusal matters more here, not less.
    """
    from drt.state.manager import StateManager, SyncState

    StateManager(project_dir).save_sync(
        SyncState(
            sync_name="users",
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=7,
            status="success",
        )
    )

    result = await call(server, "drt_state_reset", sync_name="users")

    assert "error" in result
    assert StateManager(project_dir).get_last_sync("users") is not None


@pytest.mark.asyncio
async def test_state_reset_runs_clears_state(server: FastMCP, project_dir: Path) -> None:
    from drt.state.manager import StateManager, SyncState

    StateManager(project_dir).save_sync(
        SyncState(
            sync_name="users",
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=7,
            status="success",
        )
    )

    result = await call(server, "drt_state_reset", sync_name="users", runs=True)

    assert result.get("reset") == ["runs"]
    assert StateManager(project_dir).get_last_sync("users") is None


@pytest.mark.asyncio
async def test_state_reset_dry_run_changes_nothing(server: FastMCP, project_dir: Path) -> None:
    from drt.state.manager import StateManager, SyncState

    StateManager(project_dir).save_sync(
        SyncState(
            sync_name="users",
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=7,
            status="success",
        )
    )

    await call(server, "drt_state_reset", sync_name="users", runs=True, dry_run=True)

    assert StateManager(project_dir).get_last_sync("users") is not None


@pytest.mark.asyncio
async def test_state_show_all_syncs(server: FastMCP, project_dir: Path) -> None:
    from drt.state.manager import StateManager, SyncState

    StateManager(project_dir).save_sync(
        SyncState(
            sync_name="users",
            last_run_at="2026-01-01T00:00:00Z",
            records_synced=1,
            status="success",
        )
    )

    result = await call(server, "drt_state_show")

    assert "users" in result["states"]


@pytest.mark.asyncio
async def test_state_reset_watermark_level(server: FastMCP, project_dir: Path) -> None:
    """The watermark branch — no backend configured, so this exercises the
    loop without a storage delete and must still report the level."""
    result = await call(server, "drt_state_reset", sync_name="users", watermark=True)

    assert result["reset"] == ["watermark"]


@pytest.mark.asyncio
async def test_state_reset_runs_preserves_exclusive_checkpoint_pair(
    server: FastMCP, project_dir: Path
) -> None:
    from drt.state.manager import StateManager, SyncState

    manager = StateManager(project_dir)
    manager.save_sync(
        SyncState(
            "notify",
            "2026-01-01T00:00:00Z",
            42,
            "partial",
            last_cursor_value="30",
            cursor_boundary="exclusive",
        )
    )

    await call(server, "drt_state_reset", sync_name="notify", runs=True)

    state = manager.get_last_sync("notify")
    assert state is not None
    assert (state.last_cursor_value, state.cursor_boundary) == ("30", "exclusive")
    assert (state.last_run_at, state.records_synced, state.status) == ("", 0, "success")


@pytest.mark.asyncio
async def test_state_reset_watermark_clears_storage_and_fallback_pair(
    project_dir: Path,
) -> None:
    from drt.state.manager import StateManager, SyncState
    from drt.state.watermark import LocalWatermarkStorage

    sync_path = project_dir / "syncs" / "notify.yml"
    sync_path.write_text(
        sync_path.read_text()
        + "sync:\n"
        + "  mode: incremental\n"
        + "  cursor_field: id\n"
        + "  watermark:\n"
        + "    storage: local\n"
    )
    manager = StateManager(project_dir)
    manager.save_sync(
        SyncState(
            "notify",
            "2026-01-01T00:00:00Z",
            42,
            "partial",
            last_cursor_value="30",
            cursor_boundary="exclusive",
        )
    )
    storage = LocalWatermarkStorage(project_dir)
    storage.save("notify", "30")
    server = create_server(project_dir)

    await call(server, "drt_state_reset", sync_name="notify", watermark=True)

    state = manager.get_last_sync("notify")
    assert storage.get("notify") is None
    assert state is not None
    assert (state.last_cursor_value, state.cursor_boundary) == (None, None)


@pytest.mark.asyncio
async def test_state_reset_tracked_mirror_warns(server: FastMCP, project_dir: Path) -> None:
    """An agent has no help text, so the re-baseline consequence has to be in
    the response itself (#686)."""
    result = await call(server, "drt_state_reset", sync_name="no-such-sync", tracked_mirror=True)

    # Unknown sync: no destination to touch, but the level is still reported
    # rather than silently dropped.
    assert result["reset"] == ["tracked-mirror"]


def test_databricks_state_reset_inherited_unimplemented_stays_unsupported() -> None:
    from importlib import import_module
    from types import SimpleNamespace
    from unittest.mock import MagicMock, patch

    from drt.mcp.tools.state import state_reset

    destination = "drt.destinations.databricks.DatabricksDestination"
    destination_type = "databricks"
    module_name, class_name = destination.rsplit(".", 1)
    destination_class = getattr(import_module(module_name), class_name)
    sync = SimpleNamespace(
        name="users",
        destination=SimpleNamespace(type=destination_type),
    )
    ctx = MagicMock()
    ctx.load_syncs.return_value = [sync]
    with patch("drt.cli._helpers.get_destination", return_value=destination_class()):
        result = state_reset(ctx, "users", tracked_mirror=True)

    assert result["warning"] == (f"{destination_type} does not support tracked mirror.")
    assert "keys_removed" not in result


@pytest.mark.asyncio
async def test_run_sync_rejects_full_refresh_with_cursor_value(
    server: FastMCP,
) -> None:
    """Mutually exclusive, same as the CLI: one says "start from nothing",
    the other "start from here"."""
    result = await call(
        server,
        "drt_run_sync",
        sync_name="anything",
        full_refresh=True,
        cursor_value="2026-01-01",
    )

    assert "mutually exclusive" in result["error"]


@pytest.mark.asyncio
async def test_run_sync_full_refresh_dry_run_does_not_clear_watermark(
    project_dir: Path, monkeypatch: Any
) -> None:
    """``dry_run=True`` is documented as a preview — ``full_refresh=True``
    combined with it must not actually delete the stored watermark (#876:
    it did, silently, mirroring the same bug fixed in the CLI's
    ``drt run --full-refresh --dry-run``)."""
    from unittest.mock import MagicMock

    from drt.engine.sync import SyncResult

    def fake_run_sync(*_args: Any, **_kwargs: Any) -> SyncResult:
        return SyncResult()

    storage = MagicMock()
    monkeypatch.setattr("drt.engine.sync.run_sync", fake_run_sync)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())
    monkeypatch.setattr("drt.cli._helpers.get_watermark_storage", lambda *_a, **_k: storage)

    srv = create_server(project_dir)
    await call(srv, "drt_run_sync", sync_name="notify", dry_run=True, full_refresh=True)

    storage.delete.assert_not_called()


@pytest.mark.asyncio
async def test_run_sync_full_refresh_real_run_clears_watermark(
    project_dir: Path, monkeypatch: Any
) -> None:
    """The other half of the #876 fix: a real (non-dry-run) run with
    ``full_refresh=True`` must still actually clear the watermark — the
    ``not dry_run`` guard must not have swallowed the real path too."""
    from unittest.mock import MagicMock

    from drt.engine.sync import SyncResult

    def fake_run_sync(*_args: Any, **_kwargs: Any) -> SyncResult:
        return SyncResult()

    storage = MagicMock()
    monkeypatch.setattr("drt.engine.sync.run_sync", fake_run_sync)
    monkeypatch.setattr("drt.cli.main._get_source", lambda _profile: object())
    monkeypatch.setattr("drt.cli.main._get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.config.credentials.load_profile", lambda _name: object())
    monkeypatch.setattr("drt.cli._helpers.get_watermark_storage", lambda *_a, **_k: storage)

    srv = create_server(project_dir)
    await call(srv, "drt_run_sync", sync_name="notify", dry_run=False, full_refresh=True)

    storage.delete.assert_called_once_with("notify")


@pytest.mark.asyncio
async def test_run_sync_source_hook_rejects_full_refresh_before_state_change(
    project_dir: Path, monkeypatch: Any
) -> None:
    from unittest.mock import MagicMock

    from drt.config.credentials import DuckDBProfile
    from drt.state.manager import StateManager, SyncState

    (project_dir / "syncs" / "notify.yml").write_text(
        "name: notify\n"
        "model: SELECT 1 AS id\n"
        "destination: {type: rest_api, url: https://example.com/hook}\n"
        "sync:\n"
        "  mode: incremental\n"
        "  cursor_field: id\n"
        "  hooks:\n"
        "    pre_extract:\n"
        "      - sql: SELECT 1\n"
    )
    state = StateManager(project_dir)
    state.save_sync(
        SyncState("notify", "2026-01-01T00:00:00Z", 1, "success", last_cursor_value="30")
    )
    storage = MagicMock()
    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: DuckDBProfile(type="duckdb", database=":memory:"),
    )
    monkeypatch.setattr("drt.cli._helpers.get_watermark_storage", lambda *_a, **_k: storage)

    result = await call(
        create_server(project_dir), "drt_run_sync", sync_name="notify", full_refresh=True
    )

    assert "--full-refresh is not allowed" in result["error"]
    assert "source hooks are configured" in result["error"]
    storage.delete.assert_not_called()
    restored = state.get_last_sync("notify")
    assert restored is not None and restored.last_cursor_value == "30"


@pytest.mark.asyncio
async def test_non_cwd_real_sqlite_profile_resolves_against_project_dir(
    tmp_path_factory: Any, monkeypatch: Any
) -> None:
    """#1243: relative SQLite database paths resolve against project_dir, not cwd."""
    import sqlite3

    import yaml

    from drt.config.credentials import SQLiteProfile

    proj = tmp_path_factory.mktemp("sqlite_proj")
    elsewhere = tmp_path_factory.mktemp("elsewhere_cwd")
    (proj / "data").mkdir()
    db_path = proj / "data" / "warehouse.sqlite"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)")
    conn.execute("INSERT INTO users (id, email) VALUES (1, 'ada@example.com')")
    conn.commit()
    conn.close()

    (proj / "drt_project.yml").write_text(
        yaml.dump({"name": "sqlite-non-cwd", "version": "0.1", "profile": "local"})
    )
    (proj / "syncs").mkdir()
    (proj / "syncs" / "users_out.yml").write_text(
        yaml.dump(
            {
                "name": "users_out",
                "model": "SELECT id, email FROM users",
                "destination": {
                    "type": "rest_api",
                    "url": "https://example.invalid/hook",
                },
                "sync": {"mode": "full"},
            }
        )
    )

    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: SQLiteProfile(type="sqlite", database="data/warehouse.sqlite"),
    )
    monkeypatch.chdir(elsewhere)

    srv = create_server(proj)

    tested = await call(srv, "drt_test_profile", name="local")
    assert tested == {"name": "local", "type": "sqlite", "ok": True}

    run_res = await call(srv, "drt_run_sync", sync_name="users_out", dry_run=True)
    assert run_res["success"] == 1
    assert run_res["failed"] == 0
    assert not (elsewhere / "data").exists()


@pytest.mark.asyncio
async def test_plan_apply_reads_relative_sqlite_from_project(
    project_dir: Path, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Plan, replan and apply read the real SQLite source outside the process cwd."""
    import sqlite3

    import yaml

    from drt.cli import _plan_runner
    from drt.cli.commands import run as run_cmd
    from drt.config.credentials import SQLiteProfile
    from drt.destinations.base import SyncResult
    from drt.engine.diff import DiffResult

    db_path = project_dir / "data" / "warehouse.sqlite"
    db_path.parent.mkdir()
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE users (id INTEGER, name TEXT)")
        conn.execute("INSERT INTO users VALUES (1, 'Ada')")

    (project_dir / "syncs" / "notify.yml").write_text(
        yaml.safe_dump(
            {
                "name": "notify",
                "model": "SELECT id, name FROM users",
                "destination": {
                    "type": "postgres",
                    "host": "localhost",
                    "dbname": "d",
                    "user": "u",
                    "password": "p",
                    "table": "users",
                    "upsert_key": ["id"],
                },
                "sync": {"mode": "upsert"},
            }
        )
    )
    writes: list[dict[str, Any]] = []

    class LocalDestination:
        def load(self, records: list[dict[str, Any]], *_args: Any) -> SyncResult:
            writes.extend(records)
            return SyncResult(success=len(records))

    def local_diff(records: list[dict[str, Any]], *_args: Any, **_kwargs: Any) -> DiffResult:
        return DiffResult(added=records, total_source_rows=len(records))

    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: SQLiteProfile(type="sqlite", database="data/warehouse.sqlite"),
    )
    monkeypatch.setattr(_plan_runner, "get_destination", lambda _sync: LocalDestination())
    monkeypatch.setattr(run_cmd, "get_destination", lambda _sync: LocalDestination())
    monkeypatch.setattr("drt.engine.diff.compute_diff", local_diff)
    elsewhere = tmp_path_factory.mktemp("plan_apply_cwd")
    monkeypatch.chdir(elsewhere)

    srv = create_server(project_dir)
    planned = await call(srv, "drt_plan", sync_name="notify")
    assert planned["available"] and planned["summary"]["create"] == 1, planned
    assert writes == []
    applied = await call(srv, "drt_apply", plan_id=planned["plan_id"], approved_by="reviewer")
    assert applied["applied"] is True, applied
    assert writes == [{"id": 1, "name": "Ada"}]
    assert not (elsewhere / "data").exists()


@pytest.mark.asyncio
async def test_non_cwd_duckdb_profile_resolves_against_project_dir(
    tmp_path_factory: Any, monkeypatch: Any
) -> None:
    """#1243: relative DuckDB database paths resolve against project_dir, not cwd."""
    duckdb = pytest.importorskip("duckdb")
    import yaml

    from drt.config.credentials import DuckDBProfile

    proj = tmp_path_factory.mktemp("duckdb_proj")
    elsewhere = tmp_path_factory.mktemp("elsewhere_cwd")
    (proj / "data").mkdir()
    db_path = proj / "data" / "warehouse.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE users (id INTEGER, email VARCHAR)")
    conn.execute("INSERT INTO users VALUES (1, 'ada@example.com')")
    conn.close()

    (proj / "drt_project.yml").write_text(
        yaml.dump({"name": "duckdb-non-cwd", "version": "0.1", "profile": "local"})
    )
    (proj / "syncs").mkdir()
    (proj / "syncs" / "users_out.yml").write_text(
        yaml.dump(
            {
                "name": "users_out",
                "model": "SELECT id, email FROM users",
                "destination": {
                    "type": "rest_api",
                    "url": "https://example.invalid/hook",
                },
                "sync": {"mode": "full"},
            }
        )
    )

    monkeypatch.setattr(
        "drt.config.credentials.load_profile",
        lambda _name: DuckDBProfile(type="duckdb", database="data/warehouse.duckdb"),
    )
    monkeypatch.chdir(elsewhere)

    srv = create_server(proj)

    tested = await call(srv, "drt_test_profile", name="local")
    assert tested == {"name": "local", "type": "duckdb", "ok": True}

    run_res = await call(srv, "drt_run_sync", sync_name="users_out", dry_run=True)
    assert run_res["success"] == 1
    assert run_res["failed"] == 0
    assert not (elsewhere / "data").exists()


def test_resolve_profile_paths_preserves_absolute_memory_and_file_uri(
    tmp_path: Path,
) -> None:
    """#1243: absolute paths, :memory:, and file: URIs stay untouched."""
    from drt.config.credentials import SQLiteProfile, resolve_profile_paths

    abs_db = str((tmp_path / "abs.sqlite").resolve())
    assert (
        resolve_profile_paths(SQLiteProfile(type="sqlite", database=abs_db), tmp_path).database
        == abs_db
    )
    assert (
        resolve_profile_paths(SQLiteProfile(type="sqlite", database=":memory:"), tmp_path).database
        == ":memory:"
    )
    for uri in ("file:data.sqlite?mode=ro", "file:../outside.sqlite?mode=rw"):
        assert (
            resolve_profile_paths(SQLiteProfile(type="sqlite", database=uri), tmp_path).database
            == uri
        )


@pytest.mark.parametrize(
    "database",
    [
        "md:analytics",
        "motherduck:analytics",
        "s3://bucket/db.duckdb",
        "https://host/db",
        "gcs://bucket/db",
        "azure://container/db",
    ],
)
def test_resolve_profile_paths_preserves_duckdb_connection_schemes(
    tmp_path: Path, database: str
) -> None:
    from drt.config.credentials import DuckDBProfile, resolve_profile_paths

    profile = DuckDBProfile(type="duckdb", database=database)
    assert resolve_profile_paths(profile, tmp_path) is profile


def test_resolve_profile_paths_canonicalises_noncanonical_project_dir(tmp_path: Path) -> None:
    from drt.config.credentials import SQLiteProfile, resolve_profile_paths

    project = tmp_path / "project"
    project.mkdir()
    profile = SQLiteProfile(type="sqlite", database="data/db.sqlite")
    resolved = resolve_profile_paths(profile, project / ".." / "project")
    assert resolved.database == str(project / "data" / "db.sqlite")
    with pytest.raises(ValueError, match="escapes project directory"):
        resolve_profile_paths(
            SQLiteProfile(type="sqlite", database="../outside.sqlite"), project / ".." / "project"
        )


def test_resolve_profile_paths_rejects_parent_escape(tmp_path: Path) -> None:
    """#1243: relative paths with '..' escaping project_dir are rejected."""
    from drt.config.credentials import SQLiteProfile, resolve_profile_paths

    proj = tmp_path / "proj"
    proj.mkdir()
    with pytest.raises(ValueError, match="escapes project directory"):
        resolve_profile_paths(SQLiteProfile(type="sqlite", database="../outside.sqlite"), proj)


def test_resolve_profile_paths_rejects_symlink_escape(tmp_path: Path) -> None:
    """#1243: relative symlinks pointing outside project_dir are rejected."""
    from drt.config.credentials import SQLiteProfile, resolve_profile_paths

    proj = tmp_path / "proj"
    proj.mkdir()
    outside = tmp_path / "outside.sqlite"
    outside.write_bytes(b"")
    link = proj / "link.sqlite"
    try:
        link.symlink_to(outside)
    except OSError as exc:
        if getattr(exc, "winerror", None) == 1314:
            pytest.skip("symlink creation requires developer mode or admin on Windows")
        raise

    with pytest.raises(ValueError, match="escapes project directory"):
        resolve_profile_paths(SQLiteProfile(type="sqlite", database="link.sqlite"), proj)
