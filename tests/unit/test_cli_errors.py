"""Tests for drt.cli.errors — ErrorFormatter."""

from __future__ import annotations

import os

import pytest

from drt.cli.errors import (
    FormattedError,
    Stage,
    classify_filename,
    format_error,
    infer_stage,
    suggest,
)

# ---------------------------------------------------------------------------
# classify_filename (pure)
# ---------------------------------------------------------------------------


def _p(*parts: str) -> str:
    """Build a filename with the OS-native separator."""
    return os.sep + os.sep.join(parts)


@pytest.mark.parametrize(
    "filename, expected",
    [
        (_p("repo", "drt", "sources", "postgres.py"), Stage.SOURCE),
        (_p("repo", "drt", "destinations", "rest_api.py"), Stage.DESTINATION),
        (_p("repo", "drt", "engine", "sync.py"), Stage.ENGINE),
        (_p("repo", "drt", "state", "manager.py"), Stage.STATE),
        (_p("repo", "drt", "cli", "main.py"), Stage.UNKNOWN),
        (_p("site-packages", "httpx", "_client.py"), Stage.UNKNOWN),
        ("", Stage.UNKNOWN),
    ],
)
def test_classify_filename(filename: str, expected: Stage) -> None:
    assert classify_filename(filename) == expected


def test_classify_filename_ignores_shared_invocation_plumbing() -> None:
    assert classify_filename(_p("repo", "drt", "engine", "invocation.py")) is Stage.UNKNOWN


# ---------------------------------------------------------------------------
# infer_stage (traceback walk via real raises from drt modules)
# ---------------------------------------------------------------------------


def test_infer_stage_returns_source_when_raised_from_source_module() -> None:
    """A real exception raised inside drt.sources.duckdb is classified SOURCE.

    Uses the existing AssertionError path in DuckDBSource.extract() when the
    config type doesn't match — no extra setup needed.
    """
    pytest.importorskip("duckdb")
    from drt.sources.duckdb import DuckDBSource

    class FakeConfig:
        database = ":memory:"

    try:
        list(DuckDBSource().extract("SELECT 1", FakeConfig()))  # type: ignore[arg-type]
    except AssertionError as e:
        assert infer_stage(e) is Stage.SOURCE
    else:
        pytest.fail("Expected AssertionError from DuckDBSource.extract on bad config")


def test_infer_stage_falls_back_to_unknown_for_plain_exception() -> None:
    """An exception raised in a test module (no drt path) lands on UNKNOWN."""
    try:
        raise ValueError("plain test failure")
    except ValueError as e:
        assert infer_stage(e) is Stage.UNKNOWN


def test_infer_stage_picks_deepest_drt_frame() -> None:
    """When the traceback crosses multiple drt modules, the deepest wins.

    Simulates source code raising → engine catching/re-raising. The
    re-raise from the engine frame should NOT override the original
    source attribution.
    """
    pytest.importorskip("duckdb")
    from drt.engine import sync as engine_sync  # noqa: F401 — frame visibility
    from drt.sources.duckdb import DuckDBSource

    class FakeConfig:
        database = ":memory:"

    def engine_wrapper() -> None:
        # Frame inside drt/engine/* re-raising; the inner frame is in drt/sources/*
        try:
            list(DuckDBSource().extract("x", FakeConfig()))  # type: ignore[arg-type]
        except Exception:
            raise

    # Patch this function into the engine module so its frame's co_filename
    # claims drt/engine path.
    engine_wrapper.__code__ = engine_wrapper.__code__.replace(co_filename=engine_sync.__file__)

    try:
        engine_wrapper()
    except AssertionError as e:
        # Deepest drt frame is the source raise — even though the outer
        # call chain went through engine — so SOURCE wins.
        assert infer_stage(e) is Stage.SOURCE


# ---------------------------------------------------------------------------
# suggest
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "stage, message, hint_substring",
    [
        (Stage.SOURCE, "connection refused", "drt validate --check-connection"),
        (Stage.SOURCE, "Could not connect to host", "drt validate --check-connection"),
        (Stage.SOURCE, "401 Unauthorized", "auth env vars"),
        (Stage.SOURCE, "permission denied for table users", "auth env vars"),
        (Stage.DESTINATION, "401 Unauthorized", "token / api key"),
        (Stage.DESTINATION, "HTTP 429 Too Many Requests", "rate_limit"),
        (Stage.DESTINATION, "Read timeout", "network reachability"),
        (Stage.STATE, "anything", ".drt/state.json"),
    ],
)
def test_suggest_returns_actionable_hint(stage: Stage, message: str, hint_substring: str) -> None:
    hint = suggest(stage, RuntimeError(message))
    assert hint is not None
    assert hint_substring in hint


def test_suggest_returns_none_for_engine_stage() -> None:
    """Engine errors are usually programming bugs — let the traceback speak."""
    assert suggest(Stage.ENGINE, RuntimeError("internal engine assertion")) is None


def test_suggest_returns_none_for_unknown_stage() -> None:
    assert suggest(Stage.UNKNOWN, RuntimeError("mystery")) is None


def test_suggest_falls_through_to_generic_when_no_keyword_matches() -> None:
    """SOURCE / DESTINATION return a generic hint even without keyword match."""
    hint = suggest(Stage.SOURCE, RuntimeError("table 'orders' has no column 'price'"))
    assert hint is not None
    assert "source profile" in hint or "query/table" in hint


@pytest.mark.parametrize(
    "exc",
    [
        RuntimeError(1044, "Access denied for user to database 'analytics'"),
        RuntimeError(1142, "CREATE command denied for table 'scores'"),
    ],
)
def test_suggest_identifies_mysql_grant_errors(exc: BaseException) -> None:
    assert suggest(Stage.DESTINATION, exc) == (
        "Check the destination database GRANTs for the sync user"
    )


@pytest.mark.parametrize("attribute", ["pgcode", "sqlstate"])
def test_suggest_identifies_insufficient_privilege_sqlstate(attribute: str) -> None:
    exc = RuntimeError("insufficient privilege")
    setattr(exc, attribute, "42501")

    assert suggest(Stage.DESTINATION, exc) == (
        "Check the destination database GRANTs for the sync user"
    )


def test_suggest_identifies_snowflake_insufficient_privilege_errno() -> None:
    exc = RuntimeError("SQL access control error: insufficient privileges")
    setattr(exc, "errno", 3001)

    assert suggest(Stage.DESTINATION, exc) == (
        "Check the destination database GRANTs for the sync user"
    )


# ---------------------------------------------------------------------------
# format_error (integration of the pieces)
# ---------------------------------------------------------------------------


def test_format_error_populates_all_fields() -> None:
    exc = RuntimeError("connection refused")
    # Manually set stage via classify_filename behaviour — see that fields land.
    fe = format_error("my_sync", exc)

    assert isinstance(fe, FormattedError)
    assert fe.sync_name == "my_sync"
    assert fe.error_type == "RuntimeError"
    assert fe.message == "connection refused"
    # Stage is UNKNOWN here (raised from test file), suggestion is therefore None
    assert fe.stage is Stage.UNKNOWN
    assert fe.suggestion is None


def test_formatted_error_to_dict_round_trip() -> None:
    fe = FormattedError(
        sync_name="s",
        stage=Stage.SOURCE,
        error_type="ConnectionError",
        message="refused",
        suggestion="check it",
    )
    d = fe.to_dict()
    assert d == {
        "sync_name": "s",
        "stage": "source",
        "error_type": "ConnectionError",
        "message": "refused",
        "suggestion": "check it",
    }


# ---------------------------------------------------------------------------
# Integration with cli._run_one: enriched entry fields land on the failed path
# ---------------------------------------------------------------------------


def test_run_one_failed_entry_includes_error_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    """The JSON entry dict on a failed run carries the new structured fields.

    Locks in the contract for ``drt run --output json`` consumers:
    ``error`` (str, preserved for back-compat), plus new siblings
    ``error_type``, ``error_stage``, ``error_suggestion``.
    """
    from drt.cli.main import _run_one
    from drt.engine.sync import SyncResult  # noqa: F401  — type used by patched fn

    def boom(*_a: object, **_k: object) -> SyncResult:
        raise RuntimeError("connection refused")

    monkeypatch.setattr("drt.engine.sync.run_sync", boom)
    monkeypatch.setattr("drt.cli.main.run_sync", boom, raising=False)

    # Minimal sync + ctx + profile — reuse the project's existing helpers
    # if available, otherwise stub the bare minimum.
    from tests.unit.test_cli_run_telemetry import _ctx, _fake_profile, _fake_sync

    name, entry, had_err = _run_one(_fake_sync(), _ctx(json_mode=True), _fake_profile())

    assert had_err is True
    assert entry["status"] == "failed"
    assert entry["error"] == "connection refused"
    assert entry["error_type"] == "RuntimeError"
    # Stage is UNKNOWN here because the exception was raised inside the test
    # module, not inside drt/<area>/.
    assert entry["error_stage"] == "unknown"
    # Suggestion None for UNKNOWN stage
    assert entry["error_suggestion"] is None


def test_run_one_guard_failure_has_structured_json_and_force_reaches_engine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from drt.cli.main import _run_one
    from drt.config.sync_options import GuardsConfig
    from drt.engine.guards import GuardTripped, evaluate_guards

    captured: dict[str, object] = {}
    trip = evaluate_guards(
        GuardsConfig(max_deletes=1),
        creates=0,
        updates=0,
        deletes=2,
        source_rows=0,
        delete_baseline=3,
    )

    def boom(*_args: object, **kwargs: object) -> object:
        captured.update(kwargs)
        raise GuardTripped(trip)

    monkeypatch.setattr("drt.engine.sync.run_sync", boom)
    monkeypatch.setattr("drt.cli.commands.run.get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.cli.commands.run.get_watermark_storage", lambda _sync, _project: None)
    from tests.unit.test_cli_run_telemetry import _ctx, _fake_profile, _fake_sync

    _name, entry, had_error = _run_one(
        _fake_sync(), _ctx(json_mode=True, force_guards=True), _fake_profile()
    )

    assert had_error is True
    assert captured["force_guards"] is True
    assert entry["guards"] == {
        "tripped": [trip[0].to_dict()],
        "forced": False,
    }


def test_run_one_forced_guard_result_has_structured_json(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from drt.cli.main import _run_one
    from drt.destinations.base import SyncResult

    outcome = {"tripped": [{"guard": "max_deletes"}], "forced": True}

    def success(*_args: object, **_kwargs: object) -> SyncResult:
        return SyncResult(success=1, guards=outcome)

    monkeypatch.setattr("drt.engine.sync.run_sync", success)
    monkeypatch.setattr("drt.cli.commands.run.get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.cli.commands.run.get_watermark_storage", lambda _sync, _project: None)
    from tests.unit.test_cli_run_telemetry import _ctx, _fake_profile, _fake_sync

    _name, entry, had_error = _run_one(_fake_sync(), _ctx(json_mode=True), _fake_profile())

    assert had_error is False
    assert entry["guards"] == outcome


def test_run_one_preserves_forced_guard_metadata_when_cleanup_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from drt.cli.main import _run_one

    outcome = {"tripped": [{"guard": "max_deletes", "observed": 2}], "forced": True}

    def boom(*_args: object, **_kwargs: object) -> object:
        error = RuntimeError("old-table cleanup failed")
        error._drt_guards = outcome  # type: ignore[attr-defined]
        raise error

    monkeypatch.setattr("drt.engine.sync.run_sync", boom)
    monkeypatch.setattr("drt.cli.commands.run.get_destination", lambda _sync: object())
    monkeypatch.setattr("drt.cli.commands.run.get_watermark_storage", lambda _sync, _project: None)
    from tests.unit.test_cli_run_telemetry import _ctx, _fake_profile, _fake_sync

    _name, entry, had_error = _run_one(_fake_sync(), _ctx(json_mode=True), _fake_profile())

    assert had_error is True
    assert entry["guards"] == outcome


def test_render_to_console_does_not_crash() -> None:
    """Smoke test: the Rich panel renderer is callable end-to-end."""
    from drt.cli.errors import render_to_console

    fe = FormattedError(
        sync_name="my_sync",
        stage=Stage.SOURCE,
        error_type="ConnectionError",
        message="refused",
        suggestion="Verify with: drt validate --check-connection",
    )
    render_to_console(fe)  # writes to project console; no return value


def test_render_to_console_keeps_brackets_in_exception_text() -> None:
    from drt.cli.errors import render_to_console
    from drt.cli.output import console

    fe = FormattedError(
        sync_name="my_sync",
        stage=Stage.ENGINE,
        error_type="ImportError",
        message="pip install 'drt-core[ai]' [/unmatched]",
        suggestion="uv add 'drt-core[ai]'",
    )
    with console.capture() as capture:
        render_to_console(fe)
    text = capture.get()
    assert "pip install 'drt-core[ai]' [/unmatched]" in text
    assert "uv add 'drt-core[ai]'" in text


def test_render_to_console_omits_suggestion_when_none() -> None:
    """Smoke test: no suggestion line for engine / unknown stages."""
    from drt.cli.errors import render_to_console

    fe = FormattedError(
        sync_name="my_sync",
        stage=Stage.ENGINE,
        error_type="AssertionError",
        message="internal invariant",
        suggestion=None,
    )
    render_to_console(fe)


# ---------------------------------------------------------------------------
# #544 retrofit: infer_stage prefers engine-emitted ``_drt_stage`` attr
# over the traceback-walk heuristic
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "tag, expected",
    [
        ("source", Stage.SOURCE),
        ("destination", Stage.DESTINATION),
        ("engine", Stage.ENGINE),
        ("state", Stage.STATE),
    ],
)
def test_infer_stage_uses_drt_stage_attr_when_present(tag: str, expected: Stage) -> None:
    """An exception carrying ``_drt_stage = "<tag>"`` returns the matching enum."""
    exc = RuntimeError("boom")
    exc._drt_stage = tag  # type: ignore[attr-defined]
    assert infer_stage(exc) is expected


def test_infer_stage_attr_overrides_traceback_walk() -> None:
    """The attr is authoritative — even when traceback would say otherwise.

    Raises from inside drt.sources.duckdb (which the walk classifies as
    SOURCE) but pre-tags with "destination". infer_stage must trust the
    explicit tag, not re-derive from the traceback.
    """
    pytest.importorskip("duckdb")
    from drt.sources.duckdb import DuckDBSource

    class FakeConfig:
        database = ":memory:"

    try:
        list(DuckDBSource().extract("SELECT 1", FakeConfig()))  # type: ignore[arg-type]
    except AssertionError as e:
        e._drt_stage = "destination"  # type: ignore[attr-defined]
        # Without the attr this would return SOURCE (proven by an existing test);
        # with the attr it must return DESTINATION.
        assert infer_stage(e) is Stage.DESTINATION


def test_infer_stage_falls_back_to_walk_for_unknown_attr_value() -> None:
    """Unknown tag strings shouldn't crash — fall through to the walk."""
    exc = RuntimeError("boom")
    exc._drt_stage = "not-a-real-stage"  # type: ignore[attr-defined]
    # Raised in this test module → no drt path → UNKNOWN from walk
    assert infer_stage(exc) is Stage.UNKNOWN


def test_infer_stage_accepts_stage_enum_as_attr_value() -> None:
    """Future-proofing: if engine ever attaches the enum directly, accept it."""
    exc = RuntimeError("boom")
    exc._drt_stage = Stage.DESTINATION  # type: ignore[attr-defined]
    assert infer_stage(exc) is Stage.DESTINATION


def test_infer_stage_no_attr_uses_walk_unchanged() -> None:
    """Back-compat: exceptions raised outside any _stage_ctx block (library
    callers using run_sync directly without going through engine wrapping)
    still get the walk-based classification.
    """
    pytest.importorskip("duckdb")
    from drt.sources.duckdb import DuckDBSource

    class FakeConfig:
        database = ":memory:"

    try:
        list(DuckDBSource().extract("SELECT 1", FakeConfig()))  # type: ignore[arg-type]
    except AssertionError as e:
        # No _drt_stage attr → walk fallback finds drt/sources/duckdb.py frame
        assert not hasattr(e, "_drt_stage")
        assert infer_stage(e) is Stage.SOURCE


# ---------------------------------------------------------------------------
# Engine _stage_ctx: attaches the right tag on raise
# ---------------------------------------------------------------------------


def test_engine_stage_ctx_attaches_tag_first_writer_wins() -> None:
    """The context manager attaches ``_drt_stage`` and does NOT overwrite a
    previously-set value (so inner blocks take precedence over outer ones,
    which is what gives a source-raised error the SOURCE tag even when it
    bubbles through a destination-stage block).
    """
    from drt.engine.sync import _stage_ctx

    try:
        with _stage_ctx("destination"):
            with _stage_ctx("source"):
                raise RuntimeError("from source")
    except RuntimeError as e:
        # Inner block (source) wins — first writer
        assert e._drt_stage == "source"  # type: ignore[attr-defined]


def test_engine_stage_ctx_tags_uncaught_exception() -> None:
    """A plain raise inside the block gets tagged with the stage."""
    from drt.engine.sync import _stage_ctx

    try:
        with _stage_ctx("destination"):
            raise ValueError("kaboom")
    except ValueError as e:
        assert e._drt_stage == "destination"  # type: ignore[attr-defined]


def test_engine_stage_ctx_does_not_swallow_exception() -> None:
    """``_stage_ctx`` is tagging-only; the exception still propagates."""
    from drt.engine.sync import _stage_ctx

    with pytest.raises(RuntimeError, match="propagated"):
        with _stage_ctx("source"):
            raise RuntimeError("propagated")
