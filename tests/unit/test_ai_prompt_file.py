"""Tests for repository-owned AI prompt files."""

from __future__ import annotations

import errno
import hashlib
import os
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

import drt.config.ai_prompt as prompt_module
from drt.ai import AiOutcome, FakeAiClient
from drt.cli.output import print_dry_run_summary
from drt.config.ai_prompt import MAX_PROMPT_FILE_BYTES, load_prompt_file
from drt.config.credentials import BigQueryProfile
from drt.config.fingerprint import resolved_sync_fingerprint
from drt.config.parser import load_syncs, load_syncs_safe
from drt.engine.plan import config_hash
from drt.engine.sync import run_sync
from tests.unit.test_ai import _ai, _Destination, _Source, _sync


def _prompt_file_ai(prompt_file: str, **overrides: Any) -> dict[str, Any]:
    value = _ai(**overrides)
    value.pop("prompt")
    value["prompt_file"] = prompt_file
    return value


def _write_prompt_file_sync(project: Path, prompt_file: str = "prompts/classify.md") -> None:
    (project / "syncs").mkdir(exist_ok=True)
    (project / "syncs" / "enrich.yml").write_text(
        f"""name: enrich
model: SELECT 1
destination:
  type: rest_api
  url: https://example.invalid
sync:
  ai:
    provider: anthropic
    mode: realtime
    model: claude-sonnet-test
    prompt_file: {prompt_file}
    output_schema:
      type: object
      properties:
        label:
          type: string
"""
    )


def test_ai_prompt_file_loads_and_reports_safe_metadata(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "classify.md").write_text("Classify {{ row.name }}")
    _write_prompt_file_sync(tmp_path)
    sync = load_syncs(tmp_path)[0]

    assert sync.sync.ai is not None
    assert sync.sync.ai.prompt is None
    assert sync.sync.ai.prompt_file == "prompts/classify.md"
    assert sync.sync.ai._prompt_file_info is not None

    result = run_sync(
        sync,
        _Source([{"name": "Ada"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        ai_client=FakeAiClient(estimated_tokens=1),
    )
    assert result.ai_prompt_source == {
        "kind": "file",
        "path": "prompts/classify.md",
        "byte_size": len(b"Classify {{ row.name }}"),
        "sha256": hashlib.sha256(b"Classify {{ row.name }}").hexdigest(),
    }

    print_dry_run_summary(
        sync,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        result.success,
        ai_rows=result.ai_rows,
        ai_input_tokens_estimate=result.ai_input_tokens_estimate,
        ai_prompt_source=result.ai_prompt_source,
    )
    output = capsys.readouterr().out
    assert "AI prompt_source: file" in output
    assert "AI prompt_file: prompts/classify.md" in output
    assert "AI prompt_file_sha256:" in output
    assert "Classify {{ row.name }}" not in output


def test_ai_prompt_file_verbose_preview_is_rendered_and_not_raw_template(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "classify.md").write_text("Classify {{ row.name }}")
    _write_prompt_file_sync(tmp_path)
    sync = load_syncs(tmp_path)[0]

    result = run_sync(
        sync,
        _Source([{"name": "Ada"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        ai_client=FakeAiClient(estimated_tokens=1),
        ai_preview=True,
    )
    print_dry_run_summary(
        sync,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        result.success,
        ai_prompt_source=result.ai_prompt_source,
        ai_prompt_previews=result.ai_prompt_previews,
    )

    output = capsys.readouterr().out
    assert "AI prompt preview: Classify Ada" in output
    assert "Classify {{ row.name }}" not in output


def test_ai_prompt_file_static_verbose_preview_does_not_dump_file_contents(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "classify.md").write_text("private static prompt")
    _write_prompt_file_sync(tmp_path)
    sync = load_syncs(tmp_path)[0]

    result = run_sync(
        sync,
        _Source([{"name": "Ada"}]),
        _Destination(),
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        tmp_path,
        dry_run=True,
        ai_client=FakeAiClient(estimated_tokens=1),
        ai_preview=True,
    )
    print_dry_run_summary(
        sync,
        BigQueryProfile(type="bigquery", project="p", dataset="d"),
        result.success,
        ai_prompt_source=result.ai_prompt_source,
        ai_prompt_previews=result.ai_prompt_previews,
    )

    assert result.ai_prompt_previews == []
    assert "private static prompt" not in capsys.readouterr().out


def test_ai_prompt_file_direct_sync_execution_validates_before_source_or_model(
    tmp_path: Path,
) -> None:
    prompt = tmp_path / "prompt.md"
    prompt.write_text("Classify {{ row.name }}")
    sync = _sync(**_prompt_file_ai("prompt.md"))
    source = _Source([{"name": "Ada"}])
    client = FakeAiClient(estimated_tokens=1)
    prompt.unlink()

    with pytest.raises(ValueError, match="file does not exist"):
        run_sync(
            sync,
            source,
            _Destination(),
            BigQueryProfile(type="bigquery", project="p", dataset="d"),
            tmp_path,
            dry_run=True,
            ai_client=client,
        )

    assert source.extract_calls == 0
    assert client.requests == []


def test_ai_prompt_file_content_change_changes_resolved_plan_fingerprint(tmp_path: Path) -> None:
    (tmp_path / "prompts").mkdir()
    prompt = tmp_path / "prompts" / "classify.md"
    prompt.write_text("Classify {{ row.name }}")
    _write_prompt_file_sync(tmp_path)
    first = load_syncs(tmp_path)[0]
    before = resolved_sync_fingerprint(first, tmp_path)

    prompt.write_text("Reclassify {{ row.name }}")
    second = load_syncs(tmp_path)[0]

    assert before is not None
    assert resolved_sync_fingerprint(second, tmp_path) != before


@pytest.mark.parametrize(
    "prompt_file", ["../prompt.md", "/tmp/prompt.md", "https://x/p.md", "{{ row.x }}"]
)
def test_ai_prompt_file_rejects_unsafe_references(prompt_file: str) -> None:
    with pytest.raises(ValueError, match="sync.ai.prompt_file"):
        _sync(**_prompt_file_ai(prompt_file))


@pytest.mark.parametrize("prompt_file", ["", ".", "bad\\path.md", "bad\x00path.md"])
def test_ai_prompt_file_rejects_empty_root_and_invalid_path_components(prompt_file: str) -> None:
    with pytest.raises(ValueError, match="sync.ai.prompt_file"):
        _sync(**_prompt_file_ai(prompt_file))


@pytest.mark.parametrize("content, message", [(b"", "must not be empty"), (b"\xff", "UTF-8")])
def test_ai_prompt_file_validation_rejects_empty_and_non_utf8(
    tmp_path: Path, content: bytes, message: str
) -> None:
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "classify.md").write_bytes(content)
    _write_prompt_file_sync(tmp_path)

    result = load_syncs_safe(tmp_path)
    assert "enrich" not in result.syncs
    assert message in result.errors["enrich"][0]


def test_ai_prompt_file_rejects_binary_and_invalid_jinja_content(tmp_path: Path) -> None:
    (tmp_path / "binary.md").write_bytes(b"safe\x00content")
    with pytest.raises(ValueError, match="binary content"):
        load_prompt_file(tmp_path, "binary.md")

    (tmp_path / "invalid.md").write_text("{{ row.name", encoding="utf-8")
    with pytest.raises(ValueError, match="invalid Jinja syntax"):
        load_prompt_file(tmp_path, "invalid.md")


def test_ai_prompt_file_reports_safe_loader_failures(tmp_path: Path) -> None:
    for value in ("", "\x00prompt.md"):
        with pytest.raises(ValueError, match="sync.ai.prompt_file"):
            load_prompt_file(tmp_path, value)
    with patch.object(prompt_module, "urlsplit", side_effect=ValueError):
        with pytest.raises(ValueError, match="valid project-relative"):
            load_prompt_file(tmp_path, "prompt.md")
    with patch.object(prompt_module.os, "O_NOFOLLOW", None):
        with pytest.raises(ValueError, match="no-symlink reads"):
            load_prompt_file(tmp_path, "prompt.md")

    with patch.object(prompt_module.os, "open", side_effect=PermissionError):
        with pytest.raises(ValueError, match="not readable"):
            load_prompt_file(tmp_path, "prompt.md")
    with patch.object(prompt_module.os, "open", side_effect=OSError(errno.EIO, "blocked")):
        with pytest.raises(ValueError, match="opened safely"):
            load_prompt_file(tmp_path, "prompt.md")
    with patch.object(
        prompt_module.os,
        "open",
        side_effect=OSError(getattr(errno, "ELOOP", 40), "link"),
    ):
        with pytest.raises(ValueError, match="symlink"):
            load_prompt_file(tmp_path, "prompt.md")

    path = tmp_path / "prompt.md"
    path.write_text("safe", encoding="utf-8")
    with patch.object(prompt_module.os, "read", side_effect=OSError("read failed")):
        with pytest.raises(ValueError, match="could not be read safely"):
            load_prompt_file(tmp_path, "prompt.md")
    with patch.object(prompt_module.os, "close", side_effect=OSError("close failed")):
        assert load_prompt_file(tmp_path, "prompt.md").text == "safe"


def test_ai_prompt_file_validation_rejects_missing_file(tmp_path: Path) -> None:
    _write_prompt_file_sync(tmp_path)
    result = load_syncs_safe(tmp_path)
    assert "file does not exist" in result.errors["enrich"][0]


@pytest.mark.parametrize("prompt_file", ["", "bad\\prompt.md", "bad\x00prompt.md", "."])
def test_ai_prompt_file_rejects_invalid_path_shape(prompt_file: str) -> None:
    with pytest.raises(ValueError, match="sync.ai.prompt_file"):
        _sync(**_prompt_file_ai(prompt_file))


def test_ai_prompt_file_validation_rejects_invalid_jinja_and_directory(
    tmp_path: Path,
) -> None:
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "classify.md").write_text("{{ row.name ")
    _write_prompt_file_sync(tmp_path)
    result = load_syncs_safe(tmp_path)
    assert "invalid Jinja" in result.errors["enrich"][0]

    (tmp_path / "prompts" / "classify.md").unlink()
    _write_prompt_file_sync(tmp_path, "prompts")
    result = load_syncs_safe(tmp_path)
    assert "regular file" in result.errors["enrich"][0]


def test_ai_prompt_file_runtime_rejects_change_after_validation(tmp_path: Path) -> None:
    prompt = tmp_path / "prompt.md"
    prompt.write_text("Classify {{ row.name }}")
    info = load_prompt_file(tmp_path, "prompt.md")
    prompt.write_text("Changed {{ row.name }}")

    with pytest.raises(ValueError, match="changed since configuration validation"):
        load_prompt_file(tmp_path, "prompt.md", expected=info)


def test_ai_prompt_file_rejects_platform_without_safe_open(monkeypatch: pytest.MonkeyPatch) -> None:
    from drt.config import ai_prompt

    monkeypatch.delattr(ai_prompt.os, "O_NOFOLLOW", raising=False)
    with pytest.raises(ValueError, match="safe no-symlink reads"):
        load_prompt_file(Path.cwd(), "README.md")


def test_ai_prompt_file_loader_reports_low_level_read_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from drt.config import ai_prompt

    with pytest.raises(ValueError, match="must not be empty"):
        load_prompt_file(tmp_path, "")
    with pytest.raises(ValueError, match="invalid character"):
        load_prompt_file(tmp_path, "bad\x00name.md")
    monkeypatch.setattr(ai_prompt, "urlsplit", lambda _: (_ for _ in ()).throw(ValueError()))
    with pytest.raises(ValueError, match="valid project-relative"):
        load_prompt_file(tmp_path, "prompt.md")
    from urllib.parse import urlsplit

    monkeypatch.setattr(ai_prompt, "urlsplit", urlsplit)

    monkeypatch.setattr(ai_prompt.os, "O_NOFOLLOW", 1)
    monkeypatch.setattr(ai_prompt.os, "O_DIRECTORY", 2)
    monkeypatch.setattr(
        ai_prompt.os,
        "open",
        lambda *args, **kwargs: (_ for _ in ()).throw(PermissionError()),
    )
    with pytest.raises(ValueError, match="not readable"):
        load_prompt_file(tmp_path, "prompt.md")

    monkeypatch.setattr(
        ai_prompt.os,
        "open",
        lambda *args, **kwargs: (_ for _ in ()).throw(OSError(getattr(errno, "ELOOP", 40), "loop")),
    )
    with pytest.raises(ValueError, match="symlink"):
        load_prompt_file(tmp_path, "prompt.md")

    monkeypatch.setattr(
        ai_prompt.os,
        "open",
        lambda *args, **kwargs: (_ for _ in ()).throw(OSError(5, "io")),
    )
    with pytest.raises(ValueError, match="opened safely"):
        load_prompt_file(tmp_path, "prompt.md")

    monkeypatch.setattr(ai_prompt.os, "close", lambda _: (_ for _ in ()).throw(OSError()))
    ai_prompt._close_all([1])


def test_ai_prompt_file_rejects_directory_and_oversized_file(tmp_path: Path) -> None:
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "directory.md").mkdir()
    with pytest.raises(ValueError, match="regular file"):
        from drt.config.ai_prompt import load_prompt_file

        load_prompt_file(tmp_path, "prompts/directory.md")

    oversized = tmp_path / "oversized.md"
    oversized.write_bytes(b"x" * (MAX_PROMPT_FILE_BYTES + 1))
    with pytest.raises(ValueError, match="exceeds"):
        load_prompt_file(tmp_path, "oversized.md")


def test_ai_prompt_file_rejects_changed_during_read_and_expected_hash_mismatch(
    tmp_path: Path,
) -> None:
    from drt.config.ai_prompt import load_prompt_file

    path = tmp_path / "prompt.md"
    path.write_text("safe", encoding="utf-8")
    original_stat = os.stat(path)
    changed_values = [list(original_stat), list(original_stat)]
    changed_values[1][6] += 1
    changed_stat = os.stat_result(changed_values[1])
    with patch(
        "drt.config.ai_prompt.os.fstat",
        side_effect=[original_stat, changed_stat],
    ):
        with pytest.raises(ValueError, match="changed while"):
            load_prompt_file(tmp_path, "prompt.md")

    info = load_prompt_file(tmp_path, "prompt.md")
    path.write_text("changed", encoding="utf-8")
    with pytest.raises(ValueError, match="changed since configuration validation"):
        load_prompt_file(tmp_path, "prompt.md", expected=info)


def test_ai_prompt_file_validation_rejects_symlinked_file_and_directory(tmp_path: Path) -> None:
    outside = tmp_path / "outside.md"
    outside.write_text("Classify {{ row.name }}")
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "classify.md").symlink_to(outside)
    _write_prompt_file_sync(tmp_path)
    result = load_syncs_safe(tmp_path)
    assert "symlink" in result.errors["enrich"][0]

    (tmp_path / "prompts" / "classify.md").unlink()
    (tmp_path / "linked-prompts").symlink_to(tmp_path / "prompts", target_is_directory=True)
    _write_prompt_file_sync(tmp_path, "linked-prompts/classify.md")
    result = load_syncs_safe(tmp_path)
    assert "symlink" in result.errors["enrich"][0]


def test_ai_prompt_file_content_change_invalidates_skip_unchanged_cache(tmp_path: Path) -> None:
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "classify.md").write_text("Classify {{ row.name }}")
    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "enrich.yml").write_text(
        """name: enrich
model: SELECT 1
destination:
  type: rest_api
  url: https://example.invalid
sync:
  ai:
    provider: anthropic
    mode: realtime
    model: claude-sonnet-test
    prompt_file: prompts/classify.md
    output_schema:
      type: object
      properties:
        label:
          type: string
    skip_unchanged: true
    key: id
"""
    )
    profile = BigQueryProfile(type="bigquery", project="p", dataset="d")
    first = load_syncs(tmp_path)[0]
    first_config_hash = config_hash(first)
    run_sync(
        first,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=FakeAiClient(outcome=AiOutcome("success", output={"label": "old"})),
        allow_ai_execution=True,
    )

    (tmp_path / "prompts" / "classify.md").write_text("Reclassify {{ row.name }}")
    second = load_syncs(tmp_path)[0]
    assert config_hash(second) != first_config_hash
    client = FakeAiClient(outcome=AiOutcome("success", output={"label": "new"}))
    result = run_sync(
        second,
        _Source([{"id": 1, "name": "Ada"}]),
        _Destination(),
        profile,
        tmp_path,
        ai_client=client,
        allow_ai_execution=True,
    )
    assert client.generated == 1
    assert result.ai_rows_skipped_unchanged == 0
