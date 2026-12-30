"""Unit tests for the query-tagging payload builder (#768)."""

from __future__ import annotations

import re

import pytest

from drt.config.base import QueryTaggingConfig
from drt.config.query_tags import (
    build_query_tags,
    mysql_program_name_from_connection_string,
    new_run_id,
    normalize_bigquery_label,
    postgres_application_name_is_available,
    render_clickhouse_log_comment,
    render_comment_header,
    render_mysql_program_name,
    render_postgres_application_name,
)


def test_new_run_id_is_lowercase_hex() -> None:
    run_id = new_run_id()
    assert re.fullmatch(r"[0-9a-f]{12}", run_id)


def test_new_run_id_is_unique_per_call() -> None:
    assert new_run_id() != new_run_id()


def test_build_query_tags_includes_app_sync_run_id() -> None:
    tags = build_query_tags("users_to_hubspot", "abc123", {})
    assert tags == {"app": "drt", "sync": "users_to_hubspot", "run_id": "abc123"}


def test_build_query_tags_extra_can_override_defaults() -> None:
    tags = build_query_tags("s", "r", {"app": "custom", "team": "growth"})
    assert tags == {"app": "custom", "sync": "s", "run_id": "r", "team": "growth"}


def test_render_comment_header_shape() -> None:
    header = render_comment_header({"app": "drt", "sync": "users", "run_id": "abc123"})
    assert header == "/* drt app=drt sync=users run_id=abc123 */"


def test_render_comment_header_strips_comment_terminator() -> None:
    """A value containing ``*/`` must not be able to close the comment early
    and let the rest of the payload land in live SQL."""
    header = render_comment_header({"sync": "evil*/DROP TABLE x;--"})
    assert "*/" not in header[:-3]  # not before the header's own closing */
    assert header.endswith("*/")


def test_render_comment_header_strips_semicolons() -> None:
    header = render_comment_header({"sync": "safe; DROP TABLE users"})

    assert ";" not in header[:-2]
    assert header.endswith("*/")


def test_render_comment_header_strips_newlines() -> None:
    header = render_comment_header({"sync": "a\nb\rc"})
    assert "\n" not in header
    assert "\r" not in header


def test_render_comment_header_preserves_quotes() -> None:
    header = render_comment_header({"sync": "a'b\"c"})

    assert "a'b\"c" in header


@pytest.mark.parametrize("text", ["*;/", "**//", "*\n/", "*/", "/*", "/;*", "*/;*/"])
@pytest.mark.parametrize("in_key", [True, False])
def test_render_comment_header_is_one_comment_for_any_key_or_value(text: str, in_key: bool) -> None:
    tags = {f"team{text}x": "growth"} if in_key else {"team": f"a{text}x"}
    header = render_comment_header(tags)

    assert header.startswith("/* drt ") and header.endswith(" */")
    assert not re.search(r"\*/|/\*|;|[\r\n]", header[2:-2])


def test_existing_extra_keys_with_spaces_or_slashes_still_work() -> None:
    config = QueryTaggingConfig(extra={"cost center/team": "growth"})
    header = render_comment_header(build_query_tags("s", "r", config.extra))

    assert header == "/* drt app=drt sync=s run_id=r cost center/team=growth */"


def test_normalize_bigquery_label_lowercases_and_substitutes() -> None:
    assert normalize_bigquery_label("Users -> HubSpot") == "users----hubspot"


def test_normalize_bigquery_label_truncates_to_63_chars() -> None:
    assert len(normalize_bigquery_label("x" * 100)) == 63


def test_normalize_bigquery_label_leaves_valid_input_untouched() -> None:
    assert normalize_bigquery_label("users_to_hubspot-v2") == "users_to_hubspot-v2"


@pytest.mark.parametrize(
    ("renderer", "limit"),
    [
        (render_postgres_application_name, 63),
        (render_mysql_program_name, 255),
        (render_clickhouse_log_comment, 256),
    ],
)
def test_native_tag_renderers_bound_and_escape_values(renderer, limit) -> None:
    rendered = renderer({"sync": "x" * 500 + "*/;\n\x00"})

    assert len(rendered.encode("utf-8")) <= limit
    assert "*/" not in rendered
    assert "/*" not in rendered
    assert ";" not in rendered
    assert "\n" not in rendered
    assert "\x00" not in rendered


def test_postgres_native_tag_yields_to_pgappname(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PGAPPNAME", "user-app")

    assert postgres_application_name_is_available(None) is False


def test_postgres_native_tag_yields_to_connection_string_application_name() -> None:
    assert (
        postgres_application_name_is_available(
            "postgresql://user:password@localhost/db?application_name=user-app"
        )
        is False
    )


def test_postgres_native_tag_is_disabled_for_an_opaque_connection_string() -> None:
    assert postgres_application_name_is_available("not a libpq dsn") is False


def test_mysql_program_name_is_read_from_connection_string() -> None:
    assert (
        mysql_program_name_from_connection_string(
            "mysql://user:password@localhost/db?program_name=user-app"
        )
        == "user-app"
    )
