"""Tests for `drt docs generate --format html` (P3 of #499)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from drt.docs.html import render_html
from drt.docs.manifest import (
    SCHEMA_VERSION,
    Destination,
    Edge,
    Manifest,
    Project,
    Source,
    Sync,
    SyncColumn,
    SyncRun,
    SyncStateSnapshot,
)


def _manifest() -> Manifest:
    return Manifest(
        schema_version=SCHEMA_VERSION,
        drt_version="9.9.9",
        generated_at="2026-06-28T00:00:00Z",
        project=Project(name="acme", profile="default"),
        sources=[Source(name="default", type="duckdb")],
        destinations=[
            Destination(name="dest_discord_x", type="discord", label="discord (webhook)"),
            Destination(name="dest_pg_users", type="postgres", label="postgres (public.users)"),
        ],
        syncs=[
            Sync(
                name="customers_to_discord",
                source="default",
                destination="dest_discord_x",
                mode="full",
                description="VIP customers to Discord",
                tags=("growth",),
                columns=(
                    SyncColumn(name="email", type="string", description="Primary identifier"),
                    SyncColumn(name="score", type="number"),
                ),
                state=SyncStateSnapshot(
                    last_sync_at="2026-06-27T06:47:32Z",
                    last_cursor_value=None,
                    rows_synced=3,
                    last_status="success",
                    last_error=None,
                ),
            ),
            Sync(
                name="users_to_pg",
                source="default",
                destination="dest_pg_users",
                mode="upsert",
            ),
        ],
        edges=[Edge(kind="source_to_sync", from_="default", to="customers_to_discord")],
    )


@pytest.fixture
def site(tmp_path: Path) -> Path:
    out = tmp_path / "docs"
    render_html(_manifest(), out)
    return out


def test_output_tree_matches_layout(site: Path) -> None:
    for rel in [
        "index.html",
        "dag.html",
        "manifest.json",
        "assets/style.css",
        "assets/app.js",
        "assets/pygments-default.css",
        "sync/customers-to-discord.html",
        "sync/users-to-pg.html",
        "source/default.html",
        "destination/dest-discord-x.html",
        "destination/dest-pg-users.html",
    ]:
        assert (site / rel).exists(), f"missing {rel}"


def test_no_runtime_fetch_anywhere(site: Path) -> None:
    """file:// safety — no fetch() / XHR that would CORS-fail on local open."""
    for f in site.rglob("*.html"):
        assert "fetch(" not in f.read_text(encoding="utf-8")


def test_each_page_inlines_parseable_json(site: Path) -> None:
    for f in site.rglob("*.html"):
        m = re.search(r'id="drt-data">(.*?)</script>', f.read_text(encoding="utf-8"), re.S)
        assert m, f"{f.name} has no inline data block"
        json.loads(m.group(1))  # raises if malformed


def test_manifest_json_still_emitted(site: Path) -> None:
    data = json.loads((site / "manifest.json").read_text(encoding="utf-8"))
    assert data["schema_version"] == SCHEMA_VERSION
    assert len(data["syncs"]) == 2


def test_sync_page_has_highlighted_yaml_and_state(site: Path) -> None:
    html = (site / "sync/customers-to-discord.html").read_text(encoding="utf-8")
    assert 'class="highlight"' in html  # pygments output
    assert "success" in html  # state block
    assert "../source/default.html" in html  # cross-link
    assert "../destination/dest-discord-x.html" in html
    assert "Column contract" in html
    assert "Primary identifier" in html
    assert "<code>score</code>" in html
    assert "<code>number</code>" in html


def test_overview_sync_table_lists_every_sync_with_deterministic_operational_fields(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    from drt.docs.manifest import DestinationPlan

    manifest = _manifest()
    manifest.syncs[0] = replace(
        manifest.syncs[0], plan=DestinationPlan(status="available", reason="")
    )
    manifest.destinations[1] = replace(
        manifest.destinations[1],
        plan=DestinationPlan(status="partial", reason="Append-only planning."),
    )
    out = tmp_path / "docs"
    render_html(manifest, out)

    html = (out / "index.html").read_text(encoding="utf-8")
    table = re.search(r'<table class="overview-sync-table"[^>]*>(.*?)</table>', html, re.S).group(1)
    rows = re.findall(r'<tr class="overview-sync-row".*?</tr>', table, re.S)

    assert len(rows) == len(manifest.syncs) == 2
    for column in ("Name", "Sources", "Destination", "Status", "Last run", "Plan coverage"):
        assert f'<th scope="col" role="columnheader">{column}</th>' in table
    assert 'href="sync/customers-to-discord.html"' in rows[0]
    assert 'href="source/default.html">default</a>' in rows[0]
    assert "discord (webhook)" in rows[0]
    assert "success" in rows[0]
    assert "2026-06-27T06:47:32Z" in rows[0]
    assert "available" in rows[0]
    assert 'href="sync/users-to-pg.html"' in rows[1]
    assert "postgres (public.users)" in rows[1]
    assert rows[1].count("—") >= 2  # no state: status and last run
    assert "partial" in rows[1]  # destination coverage is the fallback
    assert not re.search(r"\b(?:ago|just now|yesterday)\b", table, re.I)


def _first_overview_row(manifest: Manifest, tmp_path: Path) -> str:
    out = tmp_path / "docs"
    render_html(manifest, out)
    html = (out / "index.html").read_text(encoding="utf-8")
    return re.search(r'<tr class="overview-sync-row".*?</tr>', html, re.S).group(0)


def test_overview_sync_table_prefers_newer_failed_history_over_state(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    run = SyncRun(
        started_at="2026-11-07T01:00:04Z",
        completed_at="2026-11-07T01:00:05Z",
        duration_seconds=1.0,
        status="failed",
        records_synced=0,
        records_failed=1,
    )
    old_state = SyncStateSnapshot(
        # Same instant as 01:00 UTC, in a different valid ISO form. Comparison
        # must use parsed UTC datetimes while preserving the chosen run string.
        last_sync_at="2026-11-07T10:00:00+09:00",
        last_cursor_value=None,
        rows_synced=3,
        last_status="success",
        last_error=None,
    )
    manifest = _manifest()
    manifest.syncs[0] = replace(manifest.syncs[0], state=old_state, runs=(run,))

    row = _first_overview_row(manifest, tmp_path)

    assert "2026-11-07T01:00:05Z" in row
    assert "2026-11-07T10:00:00+09:00" not in row
    assert "status-failed" in row
    assert "status-success" not in row


def test_overview_sync_table_uses_state_when_history_is_absent(tmp_path: Path) -> None:
    row = _first_overview_row(_manifest(), tmp_path)

    assert "2026-06-27T06:47:32Z" in row
    assert "status-success" in row


def test_overview_sync_table_uses_history_when_state_is_absent(tmp_path: Path) -> None:
    from dataclasses import replace

    run = SyncRun(
        started_at="2026-11-07 01:00:00+00:00",
        completed_at="2026-11-07 01:00:03+00:00",
        duration_seconds=3.0,
        status="partial",
        records_synced=2,
        records_failed=1,
    )
    manifest = _manifest()
    manifest.syncs[0] = replace(manifest.syncs[0], state=None, runs=(run,))

    row = _first_overview_row(manifest, tmp_path)

    assert "2026-11-07 01:00:03+00:00" in row
    assert "status-partial" in row


def test_overview_sync_table_uses_em_dash_without_state_or_history(tmp_path: Path) -> None:
    from dataclasses import replace

    manifest = _manifest()
    manifest.syncs[0] = replace(manifest.syncs[0], state=None, runs=())

    row = _first_overview_row(manifest, tmp_path)

    assert re.search(r'data-label="Status">.*?—.*?</td>', row, re.S)
    assert re.search(r'data-label="Last run"[^>]*>—</td>', row)


def test_overview_sync_table_has_one_responsive_dom_shape(site: Path) -> None:
    html = (site / "index.html").read_text(encoding="utf-8")
    css = (site / "assets/style.css").read_text(encoding="utf-8")

    assert html.count('class="overview-sync-row"') == 2
    assert html.count('data-label="Name"') == 2
    assert html.count('data-label="Sources"') == 2
    assert '<table class="overview-sync-table" role="table">' in html
    assert '<thead role="rowgroup"><tr role="row">' in html
    assert '<tbody role="rowgroup">' in html
    assert html.count('role="columnheader"') == 6
    assert '<th scope="col" role="columnheader">Name</th>' in html
    assert '<th scope="col" role="columnheader">Sources</th>' in html
    assert html.count('class="overview-sync-row" role="row"') == 2
    assert html.count('role="cell" data-label=') == 12
    assert ".overview-sync-table tr" in css
    assert "content:attr(data-label)" in css
    assert ".overview-sync-table tr[hidden]" in css
    assert ".overview-sync-table thead {\n    position:absolute" in css
    assert ".overview-sync-table thead { display:none; }" not in css
    widths = [
        int(width)
        for width in re.findall(r"\.overview-sync-table th:nth-child\(\d\) \{ width:(\d+)%", css)
    ]
    assert len(widths) == 6
    assert sum(widths) == 100


def _contrast_ratio(foreground: str, background: str) -> float:
    def luminance(value: str) -> float:
        channels = [int(value[index : index + 2], 16) / 255 for index in (1, 3, 5)]
        linear = [
            channel / 12.92 if channel <= 0.04045 else ((channel + 0.055) / 1.055) ** 2.4
            for channel in channels
        ]
        return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]

    lighter, darker = sorted((luminance(foreground), luminance(background)), reverse=True)
    return (lighter + 0.05) / (darker + 0.05)


def test_overview_sync_links_meet_dark_theme_contrast(site: Path) -> None:
    css = (site / "assets/style.css").read_text(encoding="utf-8")

    assert css.count(".overview-sync-table a { color:var(--brand-400); }") == 2
    assert ':root[data-theme="dark"] .overview-sync-table a' in css
    brand = re.search(r"--brand-400:(#[0-9a-f]{6})", css).group(1)
    page = re.search(r"--ink-900:(#[0-9a-f]{6})", css).group(1)
    card = re.search(r"--ink-800:(#[0-9a-f]{6})", css).group(1)

    assert _contrast_ratio(brand, page) >= 4.5
    assert _contrast_ratio(brand, card) >= 4.5


def test_overview_sync_responsive_cards_are_screen_only_and_filter_does_not_print(
    site: Path,
) -> None:
    css = (site / "assets/style.css").read_text(encoding="utf-8")
    print_rules = re.search(r"@media print \{(.*?)\n\}", css, re.S).group(1)

    assert "@media screen and (max-width:860px)" in css
    assert "@media (max-width:860px)" not in css
    assert ".overview-sync-filter" in print_rules


def test_dag_is_static_svg(site: Path) -> None:
    """The DAG page inlines the layout-engine SVG (#701) — no Mermaid, no CDN."""
    html = (site / "dag.html").read_text(encoding="utf-8")
    assert "<svg" in html
    assert "mermaid" not in html
    assert "cdn.jsdelivr.net" not in html


def test_assets_referenced_with_correct_relative_paths(site: Path) -> None:
    assert 'href="assets/style.css"' in (site / "index.html").read_text(encoding="utf-8")
    sub = (site / "sync/customers-to-discord.html").read_text(encoding="utf-8")
    assert 'href="../assets/style.css"' in sub


def test_empty_project_renders_without_crashing(tmp_path: Path) -> None:
    empty = Manifest(
        schema_version=SCHEMA_VERSION,
        drt_version="9.9.9",
        generated_at="2026-06-28T00:00:00Z",
        project=Project(name="empty", profile="default"),
        sources=[Source(name="default", type="duckdb")],
    )
    out = tmp_path / "docs"
    render_html(empty, out)
    assert (out / "index.html").exists()
    assert "No syncs found" in (out / "dag.html").read_text(encoding="utf-8")


def _hostile() -> str:
    return "x</script><script>alert(1)</script>&<img src=y onerror=alert(2)>"


def test_manifest_strings_are_escaped_no_xss(tmp_path: Path) -> None:
    """Hostile names/description/error must not produce executable markup."""
    bad = _hostile()
    manifest = Manifest(
        schema_version=SCHEMA_VERSION,
        drt_version="9.9.9",
        generated_at="2026-06-28T00:00:00Z",
        project=Project(name=bad, profile="default"),
        sources=[Source(name="default", type="duckdb")],
        destinations=[Destination(name="dest_x", type="discord", label=bad)],
        syncs=[
            Sync(
                name=bad,
                source="default",
                destination="dest_x",
                mode="full",
                description=bad,
                tags=(bad,),
                state=SyncStateSnapshot(
                    last_sync_at="2026-06-27T00:00:00Z",
                    last_cursor_value=None,
                    rows_synced=0,
                    last_status="failed",
                    last_error=bad,
                ),
            )
        ],
    )
    out = tmp_path / "docs"
    render_html(manifest, out)
    for f in out.rglob("*.html"):
        text = f.read_text(encoding="utf-8")
        # No un-escaped hostile <script> anywhere in the markup.
        assert "<script>alert(1)</script>" not in text
        # The inline JSON island must not be broken out of by a "</script>".
        m = re.search(r'id="drt-data">(.*?)</script>', text, re.S)
        if m:
            assert "</script>" not in m.group(1)
            json.loads(m.group(1))  # still valid JSON


def test_removed_sync_leaves_no_orphan_page(tmp_path: Path) -> None:
    """Re-rendering with a sync removed must not leave its old page behind."""
    out = tmp_path / "docs"
    render_html(_manifest(), out)  # two syncs
    assert (out / "sync/users-to-pg.html").exists()

    one_sync = Manifest(
        schema_version=SCHEMA_VERSION,
        drt_version="9.9.9",
        generated_at="2026-06-28T00:00:00Z",
        project=Project(name="acme", profile="default"),
        sources=[Source(name="default", type="duckdb")],
        destinations=[
            Destination(name="dest_discord_x", type="discord", label="discord (webhook)")
        ],
        syncs=[
            Sync(
                name="customers_to_discord",
                source="default",
                destination="dest_discord_x",
                mode="full",
            )
        ],
    )
    render_html(one_sync, out)  # re-render with users-to-pg gone
    assert (out / "sync/customers-to-discord.html").exists()
    assert not (out / "sync/users-to-pg.html").exists()
    assert not (out / "destination/dest-pg-users.html").exists()


# --- #703 hardening: slug allocation, rmtree guard, ImportError hint ------------


def test_slug_collision_gets_stable_suffixes(tmp_path: Path) -> None:
    manifest = Manifest(
        schema_version=SCHEMA_VERSION,
        drt_version="9.9.9",
        generated_at="2026-06-28T00:00:00Z",
        project=Project(name="p", profile="default"),
        sources=[Source(name="default", type="duckdb")],
        destinations=[Destination(name="d", type="discord", label="discord")],
        syncs=[
            Sync(name="sales-data", source="default", destination="d", mode="full"),
            Sync(name="sales_data", source="default", destination="d", mode="full"),
            Sync(name="sales-data-2", source="default", destination="d", mode="full"),
        ],
    )
    output = tmp_path / "docs"
    render_html(manifest, output)

    assert (output / "sync/sales-data.html").exists()
    assert (output / "sync/sales-data-2.html").exists()
    assert (output / "sync/sales-data-3.html").exists()


def test_rmtree_guard_refuses_non_docs_directory(tmp_path: Path) -> None:
    target = tmp_path / "precious"
    target.mkdir()
    keep = target / "thesis.txt"
    keep.write_text("do not delete", encoding="utf-8")
    with pytest.raises(ValueError, match="Refusing to delete"):
        render_html(_manifest(), target)
    assert keep.exists()


def test_rmtree_guard_errors_on_file_target(tmp_path: Path) -> None:
    target = tmp_path / "afile"
    target.write_text("x", encoding="utf-8")
    with pytest.raises(ValueError, match="must be a directory"):
        render_html(_manifest(), target)


def test_rmtree_guard_allows_empty_and_prior_build(tmp_path: Path) -> None:
    empty = tmp_path / "docs"
    empty.mkdir()
    render_html(_manifest(), empty)
    assert (empty / "index.html").exists()
    render_html(_manifest(), empty)
    assert (empty / "index.html").exists()


def test_html_format_missing_extra_prints_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    import sys

    from typer.testing import CliRunner

    from drt.cli.main import app

    monkeypatch.setitem(sys.modules, "drt.docs.html", None)
    result = CliRunner().invoke(app, ["docs", "generate", "--format", "html"])
    assert result.exit_code == 1
    assert "pip install drt-core[docs]" in result.output


def test_render_guard_surfaces_as_clean_cli_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A render_html guard (ValueError) must land as a clean CLI error + exit 1,
    not a traceback (#703 follow-up)."""
    import yaml
    from typer.testing import CliRunner

    from drt.cli.main import app

    project = tmp_path / "proj"
    project.mkdir()
    (project / "drt_project.yml").write_text(
        yaml.safe_dump(
            {"name": "demo", "version": "0.1", "profile": "p", "source": {"type": "bigquery"}}
        )
    )
    # populated, non-drt-docs directory → the rmtree guard must refuse
    target = project / "notdocs"
    target.mkdir()
    (target / "keep.txt").write_text("precious", encoding="utf-8")

    monkeypatch.chdir(project)
    result = CliRunner().invoke(
        app, ["docs", "generate", "--format", "html", "--output", str(target)]
    )
    assert result.exit_code == 1
    assert "Refusing to delete" in result.output
    # clean exit, not an unhandled ValueError traceback
    assert not isinstance(result.exception, ValueError)
    assert (target / "keep.txt").exists()  # guard protected the dir


# ---------------------------------------------------------------------------
# --inline / self-contained single-object bundle (#818 + #821)
# ---------------------------------------------------------------------------

import re as _re  # noqa: E402

from drt.docs.html import _rewrite_bundle_links  # noqa: E402


@pytest.fixture
def inline_site(tmp_path: Path) -> Path:
    out = tmp_path / "docs"
    render_html(_manifest(), out, inline_assets=True)
    return out


def _sections(index_html: str) -> list[str]:
    return _re.findall(r'<section class="page[^"]*" id="([^"]+)">', index_html)


def test_inline_is_a_single_html_object(inline_site: Path) -> None:
    """#821: the whole catalog is ONE .html object — no per-page files, no
    assets/ dir. manifest.json (a data artifact) rides alongside."""
    files = {p.relative_to(inline_site).as_posix() for p in inline_site.rglob("*") if p.is_file()}
    assert files == {"index.html", "manifest.json"}
    assert not (inline_site / "assets").exists()
    assert not (inline_site / "sync").exists()


def test_inline_bundle_contains_every_page_as_a_section(inline_site: Path) -> None:
    """Overview + DAG + every sync / source / destination / tag is a <section>
    in the one document (the Elementary single-object model)."""
    ids = _sections((inline_site / "index.html").read_text(encoding="utf-8"))
    assert "overview" in ids and "dag" in ids
    # _manifest(): 2 syncs, 1 source, 2 destinations, 1 tag.
    assert sum(i.startswith("sync-") for i in ids) == 2
    assert sum(i.startswith("source-") for i in ids) == 1
    assert sum(i.startswith("destination-") for i in ids) == 2
    assert sum(i.startswith("tag-") for i in ids) == 1
    # Exactly one section is active by default (overview).
    index = (inline_site / "index.html").read_text(encoding="utf-8")
    assert index.count('class="page active"') == 1
    assert 'class="page active" id="overview"' in index


def test_inline_no_external_or_interpage_requests(inline_site: Path) -> None:
    """Acceptance: zero sub-resource requests AND zero inter-object navigation —
    the two failures (#818 styling, #821 dead-end links) that break hosting on
    an authenticated object store, both closed."""
    index = (inline_site / "index.html").read_text(encoding="utf-8")
    # No external CSS/JS (#818).
    assert "assets/style.css" not in index and "assets/app.js" not in index
    assert 'href="assets/' not in index and 'src="assets/' not in index
    # No inter-page .html links (#821) — every nav/cross link is an in-page hash.
    interpage = r'href="(?:\.\./)*(index|dag|sync/|source/|destination/|tag/)[^"]*\.html"'
    assert not _re.search(interpage, index)
    # The nav targets are hashes matching real sections.
    assert 'href="#overview"' in index and 'href="#dag"' in index


def test_inline_embeds_style_script_and_router(inline_site: Path) -> None:
    index = (inline_site / "index.html").read_text(encoding="utf-8")
    assert "<style>" in index and "<script>" in index and "--brand" in index
    assert 'rel="icon" href="data:image/svg+xml' in index  # favicon stays data:
    # The router + progressive-enhancement CSS are present (#821).
    assert "wireRouter" in index
    assert ".main > .page:not(.active)" in index


def test_inline_bundle_content_matches_multifile(tmp_path: Path) -> None:
    """Acceptance: display byte-identical to the default. Each multi-file page's
    main content equals its bundle <section> — only link *delivery* differs."""
    m = _manifest()
    d, i = tmp_path / "d", tmp_path / "i"
    render_html(m, d)
    render_html(m, i, inline_assets=True)
    index = (i / "index.html").read_text(encoding="utf-8")

    def inner_main(html: str) -> str:
        body = _re.search(r'<main class="main" id="main">(.*?)</main>', html, _re.S).group(1)
        body = _re.sub(r'<div class="footer">.*?</div>', "", body, flags=_re.S)
        return _re.sub(r"\s+", " ", body).strip()

    def section(pid: str) -> str:
        pat = rf'<section class="page[^"]*" id="{_re.escape(pid)}">(.*?)</section>'
        body = _re.search(pat, index, _re.S).group(1)
        return _re.sub(r"\s+", " ", body).strip()

    for rel, pid in [
        ("index.html", "overview"),
        ("dag.html", "dag"),
        ("sync/customers-to-discord.html", "sync-customers-to-discord"),
        ("source/default.html", "source-default"),
    ]:
        mf = _rewrite_bundle_links(inner_main((d / rel).read_text(encoding="utf-8")))
        assert mf == section(pid), pid


def test_inline_regeneration_is_byte_identical(tmp_path: Path) -> None:
    """#697's bar holds for the single-object bundle too — deterministic bytes."""
    m = _manifest()
    a, b = tmp_path / "a", tmp_path / "b"
    render_html(m, a, inline_assets=True)
    render_html(m, b, inline_assets=True)
    assert (a / "index.html").read_bytes() == (b / "index.html").read_bytes()


def test_inline_default_output_unchanged(tmp_path: Path) -> None:
    """Default (multi-file) output still links assets/ + emits per-page files —
    single-object bundling is opt-in via --inline."""
    out = tmp_path / "docs"
    render_html(_manifest(), out)  # default
    assert (out / "assets/style.css").exists()
    assert (out / "sync/customers-to-discord.html").exists()
    idx = (out / "index.html").read_text(encoding="utf-8")
    assert 'href="assets/style.css"' in idx
    assert 'href="sync/customers-to-discord.html"' in idx  # real inter-page link
    assert '<section class="page' not in idx  # no bundle sections in multi-file


def test_inline_regenerates_over_prior_inline_build(tmp_path: Path) -> None:
    """The rmtree guard (index.html + manifest.json) recognises a prior
    single-object --inline build (which has no dag.html/assets/) — regen clean."""
    out = tmp_path / "docs"
    render_html(_manifest(), out, inline_assets=True)
    render_html(_manifest(), out, inline_assets=True)
    assert (out / "index.html").exists()


def test_regeneration_is_byte_identical(tmp_path: Path) -> None:
    """#697's acceptance bar: same manifest -> same bytes, across the whole site."""
    m = _manifest()
    out1, out2 = tmp_path / "a", tmp_path / "b"
    render_html(m, out1)
    render_html(m, out2)
    files1 = sorted(p.relative_to(out1) for p in out1.rglob("*") if p.is_file())
    files2 = sorted(p.relative_to(out2) for p in out2.rglob("*") if p.is_file())
    assert files1 == files2
    for rel in files1:
        assert (out1 / rel).read_bytes() == (out2 / rel).read_bytes(), str(rel)


def test_yaml_tab_prefers_raw_text_and_notes_fallback(tmp_path: Path) -> None:
    """With sync_yaml_texts, the YAML tab shows the file as written (incl.
    model SQL); syncs without an entry keep the manifest view plus a note."""
    raw = (
        "name: customers_to_discord\n"
        'description: "VIP customers to Discord"\n'
        "model: ref('vip_customers')\n"
        "destination:\n  type: discord\n"
    )
    out = tmp_path / "docs"
    render_html(
        _manifest(), out, sync_yaml_texts={"customers_to_discord": ("syncs/customers.yml", raw)}
    )

    with_raw = (out / "sync" / "customers-to-discord.html").read_text(encoding="utf-8")
    assert "ref(&#39;vip_customers&#39;)" in with_raw or "vip_customers" in with_raw
    assert "Rendered from the manifest" not in with_raw
    assert "syncs/customers.yml" in with_raw  # code header shows the file path
    assert 'class="linenos"' in with_raw  # line numbers

    without_raw = (out / "sync" / "users-to-pg.html").read_text(encoding="utf-8")
    assert "Rendered from the manifest" in without_raw


def test_raw_yaml_is_escaped(tmp_path: Path) -> None:
    hostile = 'name: customers_to_discord\ndescription: "</script><script>alert(1)</script>"\n'
    out = tmp_path / "docs"
    render_html(
        _manifest(), out, sync_yaml_texts={"customers_to_discord": ("syncs/customers.yml", hostile)}
    )
    page = (out / "sync" / "customers-to-discord.html").read_text(encoding="utf-8")
    assert "<script>alert(1)</script>" not in page


def test_collect_sync_yaml_texts_best_effort(tmp_path: Path) -> None:
    from drt.docs.builder import collect_sync_yaml_texts

    syncs = tmp_path / "syncs"
    syncs.mkdir()
    (syncs / "good.yml").write_text("name: good_sync\nmode: full\n", encoding="utf-8")
    (syncs / "broken.yml").write_text("name: [unclosed\n", encoding="utf-8")
    (syncs / "nameless.yml").write_text("description: no name here\n", encoding="utf-8")

    texts = collect_sync_yaml_texts(tmp_path)
    assert texts == {"good_sync": ("syncs/good.yml", "name: good_sync\nmode: full")}
    # no syncs dir at all -> empty map, no crash
    assert collect_sync_yaml_texts(tmp_path / "nowhere") == {}


def test_collect_sync_yaml_texts_non_dict_yaml_is_skipped(tmp_path: Path) -> None:
    """#752①: valid-but-non-mapping YAML (e.g. a list) must be skipped, not crash
    the whole docs build on an uncaught AttributeError."""
    from drt.docs.builder import collect_sync_yaml_texts

    syncs = tmp_path / "syncs"
    syncs.mkdir()
    (syncs / "list.yml").write_text("- one\n- two\n", encoding="utf-8")  # a list, not a dict
    (syncs / "scalar.yml").write_text("just a string\n", encoding="utf-8")
    (syncs / "good.yml").write_text("name: ok\nmode: full\n", encoding="utf-8")

    texts = collect_sync_yaml_texts(tmp_path)  # must not raise
    assert set(texts) == {"ok"}


def test_collect_sync_yaml_texts_skips_symlinks(tmp_path: Path) -> None:
    """#752②: symlinks are not followed — a link could read outside syncs/ while
    the code header shows the in-project path."""
    from drt.docs.builder import collect_sync_yaml_texts

    outside = tmp_path / "OUTSIDE.yml"
    outside.write_text("name: leaked\npassword: hunter2\n", encoding="utf-8")
    syncs = tmp_path / "syncs"
    syncs.mkdir()
    (syncs / "real.yml").write_text("name: real\nmode: full\n", encoding="utf-8")
    try:
        (syncs / "innocent.yml").symlink_to(outside)
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not supported on this platform")

    texts = collect_sync_yaml_texts(tmp_path)
    assert set(texts) == {"real"}  # the symlinked external file is not read


def test_collect_sync_yaml_texts_caps_size(tmp_path: Path) -> None:
    """#752③: an oversized file is truncated with a note, not embedded whole."""
    from drt.docs.builder import collect_sync_yaml_texts

    syncs = tmp_path / "syncs"
    syncs.mkdir()
    big = "name: big\nmodel: |\n" + "  select 1\n" * 20000  # well over 64 KiB
    (syncs / "big.yml").write_text(big, encoding="utf-8")

    _, text = collect_sync_yaml_texts(tmp_path)["big"]
    assert len(text.encode("utf-8")) < 70 * 1024
    assert "truncated by drt docs" in text


def test_collect_sync_yaml_texts_redacts_secrets(tmp_path: Path) -> None:
    """#752④ / #696: inline secrets, endpoints, and PII are masked in the raw
    tab; *_env references are preserved."""
    from drt.docs.builder import collect_sync_yaml_texts

    syncs = tmp_path / "syncs"
    syncs.mkdir()
    (syncs / "leaky.yml").write_text(
        "name: leaky\n"
        "destination:\n"
        "  type: postgres\n"
        "  password: hunter2-SUPERSECRET\n"
        "  password_env: PG_PASSWORD\n"
        "  token: xoxb-REALSLACKTOKEN\n"
        "  host: prod-db.internal.acme.com\n"
        "  admin_email: oncall@acme.com\n"
        "  phone: +1-555-123-4567\n"
        "  batch_size: 100\n",
        encoding="utf-8",
    )

    _, text = collect_sync_yaml_texts(tmp_path)["leaky"]
    for leaked in (
        "hunter2-SUPERSECRET",
        "xoxb-REALSLACKTOKEN",
        "prod-db.internal.acme.com",
        "oncall@acme.com",
        "+1-555-123-4567",
    ):
        assert leaked not in text, f"{leaked!r} leaked into the raw-YAML tab"
    assert "PG_PASSWORD" in text  # *_env reference preserved
    assert "batch_size: 100" in text  # non-sensitive value preserved
    assert "inline secrets / PII masked" in text  # redaction note shown


def test_collect_sync_yaml_texts_omits_hook_sql_block_scalars_and_aliases(tmp_path: Path) -> None:
    from drt.docs.builder import collect_sync_yaml_texts

    syncs = tmp_path / "syncs"
    syncs.mkdir()
    (syncs / "hooks.yml").write_text(
        "name: hooks\n"
        "secret_sql: &hook |\n"
        "  SELECT 'BLOCK_TEMPLATE_SECRET'\n"
        "sync:\n"
        "  hooks:\n"
        "    pre_extract:\n"
        "      - sql: *hook\n"
        "    post_load:\n"
        "      - sql: |\n"
        "          UPDATE users SET token = 'INLINE_TEMPLATE_SECRET'\n",
        encoding="utf-8",
    )

    _, text = collect_sync_yaml_texts(tmp_path)["hooks"]
    assert "BLOCK_TEMPLATE_SECRET" not in text
    assert "INLINE_TEMPLATE_SECRET" not in text
    assert text.count("« hook SQL omitted »") == 2


def _ops_manifest(**sync_fields: object) -> Manifest:
    from dataclasses import replace

    base = _manifest()
    first = replace(base.syncs[0], **sync_fields)  # type: ignore[arg-type]
    return replace(base, syncs=[first, *base.syncs[1:]])


def test_sync_page_shows_owner_declared_freshness_and_last_plan(tmp_path: Path) -> None:
    from drt.docs.manifest import SyncFreshness, SyncMeta, SyncRun

    run = SyncRun(
        started_at="2026-06-27T06:00:00Z",
        completed_at="2026-06-27T06:01:00Z",
        duration_seconds=60.0,
        status="success",
        records_synced=3,
        records_failed=0,
        plan_id="sha256:abc123",
    )
    out = tmp_path / "docs"
    render_html(
        _ops_manifest(
            meta=SyncMeta(owner="Growth team", maturity="medium"),
            freshness=SyncFreshness(max_age_seconds=21600),
            runs=(run,),
        ),
        out,
    )

    html = (out / "sync/customers-to-discord.html").read_text(encoding="utf-8")

    assert "owner: Growth team" in html and "maturity: <code>medium</code>" in html
    assert "last success within <code>6h</code>" in html
    assert "last applied plan: sha256:abc123" in html


def test_sync_run_history_plan_coverage_provenance_and_managed_table_render(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    from drt.docs.manifest import DestinationPlan, SyncRun

    base = _manifest()
    destination = replace(
        base.destinations[0],
        plan=DestinationPlan("needs-api-diff", "Records require bounded API reads."),
    )
    run = SyncRun(
        started_at="2026-11-07T01:00:00+00:00",
        completed_at="2026-11-07T01:00:05+00:00",
        duration_seconds=5.0,
        status="partial",
        records_synced=8,
        records_failed=2,
        plan_id="sha256:reviewed",
        guards={"tripped": [{"guard": "max_deletes"}], "forced": True},
        approved_by="alice",
        exact=True,
    )
    sync = replace(
        base.syncs[0],
        runs=(run,),
        columns_source="dbt",
        plan=DestinationPlan("unavailable", "This sync has a planner blocker."),
        manage_table=True,
        on_schema_change="append_new_columns",
    )
    manifest = replace(base, destinations=[destination, *base.destinations[1:]], syncs=[sync])

    first, second = tmp_path / "first", tmp_path / "second"
    render_html(manifest, first)
    render_html(manifest, second)

    sync_html = (first / "sync/customers-to-discord.html").read_text(encoding="utf-8")
    destination_html = (first / "destination/dest-discord-x.html").read_text(encoding="utf-8")
    assert "Run history" in sync_html and "Time (UTC)" in sync_html
    assert "8 synced · 2 failed" in sync_html
    assert "sha256:reviewed" in sync_html
    assert "tripped: max_deletes (forced)" in sync_html
    assert ">exact<" in sync_html and ">alice<" in sync_html
    assert "dbt-derived" in sync_html
    assert "drt plan:" in sync_html and "unavailable" in sync_html
    assert "This sync has a planner blocker." in sync_html
    assert "manage_table: true" in sync_html
    assert "on_schema_change: append_new_columns" in sync_html
    assert "drt plan:" in destination_html
    assert "Records require bounded API reads." in destination_html
    assert "Managed table:" not in destination_html
    assert "manage_table" not in destination_html
    assert (first / "sync/customers-to-discord.html").read_bytes() == (
        second / "sync/customers-to-discord.html"
    ).read_bytes()


def test_run_history_omits_approver_column_when_no_run_has_one(tmp_path: Path) -> None:
    from drt.docs.manifest import SyncRun

    run = SyncRun(
        started_at="2026-11-07T01:00:00Z",
        completed_at="2026-11-07T01:00:01Z",
        duration_seconds=1.0,
        status="success",
        records_synced=1,
        records_failed=0,
        guards={"tripped": [], "forced": False},
    )
    out = tmp_path / "docs"
    render_html(_ops_manifest(runs=(run,)), out)

    html = (out / "sync/customers-to-discord.html").read_text(encoding="utf-8")
    history = html[html.index("Run history") :]
    assert "<th>Approver</th>" not in history
    assert "passed" in history


def _scale_manifest(sync_count: int) -> Manifest:
    from dataclasses import replace

    from drt.docs.manifest import SyncMeta

    base = _manifest()
    syncs = [
        replace(
            base.syncs[0],
            name=f"sync_{index}",
            description=f"Description {index}",
            tags=("growth",) if index % 2 == 0 else ("ops",),
            meta=SyncMeta(owner="Growth" if index % 2 == 0 else "Platform", maturity="medium"),
        )
        for index in range(sync_count)
    ]
    return replace(base, syncs=syncs, edges=[])


def test_scale_mode_threshold_and_facets(tmp_path: Path) -> None:
    from drt.docs.html import SCALE_MODE_SYNC_THRESHOLD

    assert SCALE_MODE_SYNC_THRESHOLD == 8
    small, large, inline = tmp_path / "small", tmp_path / "large", tmp_path / "inline"
    render_html(_scale_manifest(SCALE_MODE_SYNC_THRESHOLD - 1), small)
    render_html(_scale_manifest(SCALE_MODE_SYNC_THRESHOLD), large)
    render_html(_scale_manifest(SCALE_MODE_SYNC_THRESHOLD), inline, inline_assets=True)

    small_html = (small / "index.html").read_text(encoding="utf-8")
    large_html = (large / "index.html").read_text(encoding="utf-8")
    inline_html = (inline / "index.html").read_text(encoding="utf-8")
    assert "data-scale-filter-root" not in small_html
    assert "data-scale-sync" not in small_html
    assert small_html.count('class="overview-sync-row"') == SCALE_MODE_SYNC_THRESHOLD - 1
    assert "data-scale-filter-root" in large_html
    assert large_html.count("data-scale-sync") == SCALE_MODE_SYNC_THRESHOLD
    assert large_html.count('class="overview-sync-row"') == SCALE_MODE_SYNC_THRESHOLD
    assert 'id="drt-scale-filters" hidden' in large_html
    assert "All owners" in large_html
    assert "All maturities" in large_html
    assert "All tags" in large_html
    assert (
        'data-search="sync_0 description 0 discord (webhook) default growth growth"' in large_html
    )
    assert large_html.index("data-scale-filter-root") < large_html.index(
        'class="overview-sync-table"'
    )
    topbar = large_html[large_html.index('<header class="topbar">') : large_html.index("</header>")]
    sidebar = large_html[large_html.index('<aside class="sidebar">') : large_html.index("</aside>")]
    assert "data-scale-filter-root" not in topbar
    assert "data-scale-sync" not in sidebar
    assert "applyScaleFilters" in (large / "assets/app.js").read_text(encoding="utf-8")
    assert "data-scale-filter-root" in inline_html and "applyScaleFilters" in inline_html
    assert inline_html.count('class="overview-sync-row"') == SCALE_MODE_SYNC_THRESHOLD
    assert 'href="#sync-sync-0"' in inline_html


def test_scale_metadata_stays_on_overview_and_output_does_not_grow_quadratically(
    tmp_path: Path,
) -> None:
    out = tmp_path / "large"
    render_html(_scale_manifest(200), out)

    sync_page = (out / "sync/sync-0.html").read_text(encoding="utf-8")
    overview = (out / "index.html").read_text(encoding="utf-8")

    assert "Description 199" not in sync_page
    assert '"search_text"' not in sync_page
    assert "description 199" in overview


def test_scale_filter_tags_are_json_arrays_and_preserve_pipe_characters(tmp_path: Path) -> None:
    from dataclasses import replace

    manifest = _scale_manifest(8)
    manifest.syncs[0] = replace(manifest.syncs[0], tags=("customer|vip",))
    out = tmp_path / "pipe-tag"
    render_html(manifest, out)

    overview = (out / "index.html").read_text(encoding="utf-8")
    app_js = (out / "assets/app.js").read_text(encoding="utf-8")

    assert "customer|vip" in overview
    assert 'data-tags="[&#34;customer|vip&#34;]"' in overview
    assert 'JSON.parse(row.getAttribute("data-tags") || "[]")' in app_js


def test_overview_sync_name_and_scale_filter_tag_are_escaped(tmp_path: Path) -> None:
    from dataclasses import replace

    manifest = _scale_manifest(8)
    manifest.syncs[0] = replace(manifest.syncs[0], name="<sync_0>", tags=("<customer>",))
    out = tmp_path / "escaped"
    render_html(manifest, out)

    overview = (out / "index.html").read_text(encoding="utf-8")

    assert "<sync_0>" not in overview
    assert "<customer>" not in overview
    assert "&lt;sync_0&gt;" in overview
    assert "&lt;customer&gt;" in overview
    assert 'data-tags="[&#34;&lt;customer&gt;&#34;]"' in overview


def test_overview_lists_and_searches_all_sources_with_escaped_names(tmp_path: Path) -> None:
    from dataclasses import replace

    source_names = ("sales.orders", 'table <raw> & "quoted"')
    manifest = _scale_manifest(8)
    manifest.sources = [
        *manifest.sources,
        *(Source(name=name, type="postgres") for name in source_names),
    ]
    manifest.syncs[0] = replace(
        manifest.syncs[0],
        source=source_names[0],
        sources=source_names,
    )
    first, second = tmp_path / "first", tmp_path / "second"
    render_html(manifest, first)
    render_html(manifest, second)

    overview = (first / "index.html").read_text(encoding="utf-8")
    row = re.search(r'<tr class="overview-sync-row".*?</tr>', overview, re.S).group(0)

    assert 'href="source/sales-orders.html">sales.orders</a>' in row
    assert 'href="source/table-raw-quoted.html">table &lt;raw&gt; &amp; &#34;quoted&#34;</a>' in row
    assert 'data-label="Sources"' in row
    assert "sales.orders table &lt;raw&gt; &amp; &#34;quoted&#34;" in row
    assert "table <raw>" not in row
    assert (first / "index.html").read_bytes() == (second / "index.html").read_bytes()


def test_escape_focus_guard_prevents_the_facet_panel_from_reopening(site: Path) -> None:
    app_js = (site / "assets/app.js").read_text(encoding="utf-8")

    assert "if (suppressPanelOpen) return;" in app_js
    escape_handler = app_js[app_js.index('if (event.key === "Escape")') :]
    assert escape_handler.index("suppressPanelOpen = true") < escape_handler.index("input.focus()")
    assert escape_handler.index("input.focus()") < escape_handler.index("suppressPanelOpen = false")


def test_sync_page_is_unchanged_without_operational_metadata(site: Path) -> None:
    html = (site / "sync/customers-to-discord.html").read_text(encoding="utf-8")

    assert "owner:" not in html and "freshness:" not in html and "last applied plan" not in html


def test_owner_text_is_escaped_in_the_sync_page(tmp_path: Path) -> None:
    from drt.docs.manifest import SyncMeta

    out = tmp_path / "docs"
    render_html(_ops_manifest(meta=SyncMeta(owner="<script>alert(1)</script>")), out)

    html = (out / "sync/customers-to-discord.html").read_text(encoding="utf-8")

    assert "<script>alert(1)</script>" not in html and "&lt;script&gt;" in html


@pytest.mark.parametrize(
    "yaml_text",
    [
        "name: s\nmeta: {owner: Growth, owner_email: growth@example.com}\n",
        "name: s\nmeta:\n  owner: Growth\n  owner_email: growth@example.com\n",
        "name: s\nmeta: &m\n  owner: Growth\n  owner_email: growth@example.com\nalias: *m\n",
        (
            "name: s\nnote: |\n  contact growth@example.com\n"
            "meta:\n  owner_email: growth@example.com\n"
        ),
    ],
)
def test_owner_email_never_reaches_the_raw_yaml_tab(tmp_path: Path, yaml_text: str) -> None:
    from drt.docs.builder import collect_sync_yaml_texts

    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "s.yml").write_text(yaml_text)

    _path, shown = collect_sync_yaml_texts(tmp_path)["s"]

    assert "growth@example.com" not in shown
    if "Growth" in yaml_text:  # the display name stays; only the address is masked
        assert "Growth" in shown


def test_a_sensitive_key_inside_any_flow_mapping_is_masked(tmp_path: Path) -> None:
    from drt.docs.builder import collect_sync_yaml_texts

    (tmp_path / "syncs").mkdir()
    (tmp_path / "syncs" / "s.yml").write_text(
        "name: s\ndestination: {type: rest_api, auth: {token: hunter2}, password: pw9}\n"
    )

    _path, shown = collect_sync_yaml_texts(tmp_path)["s"]

    assert "hunter2" not in shown and "pw9" not in shown


def test_native_search_escape_does_not_reopen_the_facet_panel(site: Path) -> None:
    # A search input's native Escape clears its value and fires `input` right after the
    # keydown (verified in a browser against the generated fixture). The input handler must
    # skip openPanel() for that event, and the flag must be released on the next task.
    app_js = (site / "assets/app.js").read_text(encoding="utf-8")

    assert "if (!escaping) openPanel();" in app_js
    escape_handler = app_js[app_js.index('if (event.key === "Escape")') :]
    assert "escaping = true;" in escape_handler
    assert "setTimeout(function () { escaping = false; }, 0);" in escape_handler
