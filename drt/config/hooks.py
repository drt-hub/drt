"""Configuration, rendering, and validation for SQL hooks (ADR 0022, PR 1).

This module deliberately contains no execution code.  Hook SQL stays as an
authored template until a later lifecycle slice calls :func:`render_hook_sql`.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
from collections.abc import Mapping, Sequence
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import yaml
from jinja2 import BaseLoader, StrictUndefined, nodes, select_autoescape
from jinja2.exceptions import TemplateError, TemplateSyntaxError
from jinja2.sandbox import ImmutableSandboxedEnvironment
from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic_core import PydanticCustomError

from drt.config.duration import DURATION_JSON_PATTERN, parse_duration
from drt.config.vars import env_vars

if TYPE_CHECKING:
    from drt.config.base import ProjectConfig
    from drt.config.sync_options import SyncConfig

HookPhase = Literal["pre_extract", "post_load", "on_run_start", "on_run_end"]
HookStatus = Literal["running", "success", "partial", "failed", "interrupted"]

DEFAULT_HOOK_TIMEOUT = "5m"
MAX_HOOK_TIMEOUT = timedelta(hours=1)
MAX_HOOK_SQL_LENGTH = 64 * 1024
_DURATION_JSON_PATTERN = DURATION_JSON_PATTERN

# Source hooks require a cancellation path in addition to a native statement
# timeout. BigQuery provides both through its query-job API; ClickHouse and
# Snowflake source hooks remain outside this static matrix because they do not
# provide a safe callback that can interrupt a blocked client execute. Snowflake
# destination hooks use the warehouse's server-side timeout.
SOURCE_HOOK_TYPES = frozenset(
    {
        "bigquery",
        "databricks",
        "duckdb",
        "mysql",
        "postgres",
        "redshift",
        "sqlite",
        "sqlserver",
    }
)
DESTINATION_HOOK_TYPES = frozenset({"postgres", "mysql", "snowflake", "databricks", "duckdb"})
MYSQL_HOOK_DDL_UNSUPPORTED = (
    "MySQL post_load hooks allow one transactional DML or SELECT statement; "
    "DDL and transaction-control statements are not supported because MySQL may "
    "implicitly commit them."
)
MYSQL_HOOK_SELECT_INTO_UNSUPPORTED = (
    "MySQL SELECT ... INTO hooks are not supported because they can write outside "
    "the hook transaction."
)
_HOOK_IDENTIFIER = r'(?:[A-Za-z_][A-Za-z0-9_$]*|"(?:[^"\\;]|"")*")'
POSTGRES_REFRESH_MATERIALIZED_VIEW = re.compile(
    rf"\s*REFRESH\s+MATERIALIZED\s+VIEW\s+"
    rf"{_HOOK_IDENTIFIER}(?:\.{_HOOK_IDENTIFIER})?\s*;?\s*",
    re.IGNORECASE,
)
POSTGRES_REFRESH_MATERIALIZED_VIEW_CONCURRENTLY = re.compile(
    r"\s*REFRESH\s+MATERIALIZED\s+VIEW\s+CONCURRENTLY(?:\s|$)",
    re.IGNORECASE,
)
POSTGRES_REFRESH_CONCURRENTLY_UNSUPPORTED = (
    "REFRESH MATERIALIZED VIEW CONCURRENTLY is not supported in hooks because "
    "hooks run inside a transaction block."
)


class HookSqlValidationError(ValueError):
    """A content-free error for an invalid cheap hook SQL check."""


def validate_hook_sql_shape(sql: str) -> None:
    """Run only cheap checks; the PostgreSQL server validates executable SQL."""
    if not sql.strip():
        raise HookSqlValidationError("hook SQL must be non-blank.")
    if len(sql) > MAX_HOOK_SQL_LENGTH:
        raise HookSqlValidationError("hook SQL exceeds the 64 KiB size limit.")


def validate_postgres_hook_sql_shape(sql: str) -> None:
    """Run the checks specific to PostgreSQL destination hooks.

    This is intentionally separate from :func:`validate_hook_sql_shape`:
    ``REFRESH MATERIALIZED VIEW`` is a PostgreSQL destination policy, not a
    rule for every hook phase or connector.
    """
    validate_hook_sql_shape(sql)
    if sql.lstrip().upper().startswith("REFRESH"):
        if is_postgres_refresh_materialized_view_concurrently(sql):
            raise HookSqlValidationError(POSTGRES_REFRESH_CONCURRENTLY_UNSUPPORTED)
        if not is_postgres_refresh_materialized_view(sql):
            raise HookSqlValidationError(
                "REFRESH MATERIALIZED VIEW hooks must use the supported identifier form."
            )

    # This is deliberately a textual check, not a SQL tokenizer.  A semicolon
    # in a string, comment, or dollar-quoted body is therefore rejected too.
    stripped = sql.rstrip()
    semicolon = stripped.find(";")
    if semicolon < 0:
        return
    if not stripped[:semicolon].strip() or semicolon != len(stripped) - 1:
        raise HookSqlValidationError(
            "PostgreSQL hook statements must not contain ';' except as one final "
            "terminator; put SQL that needs semicolons in a SQL function or view "
            "called by the hook."
        )


_SNOWFLAKE_DML_TYPES = frozenset({"INSERT", "UPDATE", "DELETE", "MERGE"})
_SQL_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")


def snowflake_hook_statement_type(sql: str) -> str | None:
    """Return the top-level DML keyword for a Snowflake hook statement.

    This is intentionally a small scanner, not a SQL parser.  It skips quoted
    strings/identifiers and nested CTE bodies so a CTE-wrapped DML statement is
    classified correctly, while comments at the beginning remain forbidden.
    """
    leading = sql.lstrip()
    if leading.startswith(("--", "/*")):
        raise HookSqlValidationError(
            "Snowflake hook statements must not start with a SQL comment; "
            "put the statement keyword first."
        )
    match = _SQL_WORD.match(leading)
    if match is None:
        return None
    keyword = match.group(0).upper()
    if keyword != "WITH":
        return keyword

    depth = 0
    index = match.end()
    quote: str | None = None
    while index < len(leading):
        char = leading[index]
        if quote is not None:
            if char == quote:
                if index + 1 < len(leading) and leading[index + 1] == quote:
                    index += 2
                    continue
                quote = None
            index += 1
            continue
        if char in {"'", '"'}:
            quote = char
            index += 1
            continue
        if char == "-" and index + 1 < len(leading) and leading[index + 1] == "-":
            newline = leading.find("\n", index + 2)
            index = len(leading) if newline < 0 else newline + 1
            continue
        if char == "/" and index + 1 < len(leading) and leading[index + 1] == "*":
            end_comment = leading.find("*/", index + 2)
            index = len(leading) if end_comment < 0 else end_comment + 2
            continue
        if char == "(":
            depth += 1
            index += 1
            continue
        if char == ")":
            depth = max(0, depth - 1)
            index += 1
            continue
        if depth == 0:
            word = _SQL_WORD.match(leading, index)
            if word is not None:
                candidate = word.group(0).upper()
                if candidate in _SNOWFLAKE_DML_TYPES:
                    return candidate
                index = word.end()
                continue
        index += 1
    return None


def validate_snowflake_hook_sql_shape(sql: str) -> None:
    """Validate the conservative single-DML Snowflake hook contract."""
    validate_hook_sql_shape(sql)
    stripped = sql.rstrip()
    semicolon = stripped.find(";")
    if semicolon >= 0 and semicolon != len(stripped) - 1:
        raise HookSqlValidationError(
            "Snowflake hook statements must be one DML statement with at most one trailing ';'."
        )
    if snowflake_hook_statement_type(sql) not in _SNOWFLAKE_DML_TYPES:
        raise HookSqlValidationError(
            "Snowflake hooks support only INSERT, UPDATE, DELETE, or MERGE statements."
        )


def validate_databricks_hook_sql_shape(sql: str) -> None:
    """Validate Databricks' one-item, single-DML hook contract.

    Databricks executes each statement as its own transaction by default. The
    hook path deliberately does not open an explicit transaction, so only one
    DML statement is accepted and there is no rollback claim to make.
    """
    validate_hook_sql_shape(sql)
    stripped = sql.rstrip()
    semicolon = stripped.find(";")
    if semicolon >= 0 and semicolon != len(stripped) - 1:
        raise HookSqlValidationError(
            "Databricks hook statements must be one DML statement with at most one trailing ';'."
        )
    if snowflake_hook_statement_type(sql) not in _SNOWFLAKE_DML_TYPES:
        raise HookSqlValidationError(
            "Databricks hooks support only INSERT, UPDATE, DELETE, or MERGE statements."
        )


def validate_duckdb_hook_sql_shape(sql: str) -> None:
    """Validate DuckDB's one-statement destination hook contract.

    DuckDB's Python interrupt is a connection-level watchdog. Keep the hook
    phase to one authored statement so an interrupt cannot leave a later
    statement in the same submitted string with an ambiguous delivery result.
    The trusted SQL author may use any statement shape; this is not a DML
    allowlist.
    """
    validate_hook_sql_shape(sql)
    stripped = sql.rstrip()
    semicolon = stripped.find(";")
    if semicolon >= 0 and (not stripped[:semicolon].strip() or semicolon != len(stripped) - 1):
        raise HookSqlValidationError(
            "DuckDB hook statements must be one statement with at most one trailing ';'."
        )


_MYSQL_HOOK_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")
_MYSQL_TRANSACTIONAL_HOOK_WORDS = frozenset(
    {"SELECT", "INSERT", "UPDATE", "DELETE", "REPLACE", "VALUES", "WITH"}
)


def _mysql_hook_words(sql: str) -> list[tuple[str, int]]:
    """Return SQL words outside comments and quoted values/identifiers."""
    words: list[tuple[str, int]] = []
    index = 0
    depth = 0
    while index < len(sql):
        char = sql[index]
        if char.isspace():
            index += 1
            continue
        if sql.startswith("--", index) and (index + 2 == len(sql) or sql[index + 2].isspace()):
            newline = sql.find("\n", index + 2)
            index = len(sql) if newline < 0 else newline + 1
            continue
        if char == "#":
            newline = sql.find("\n", index + 1)
            index = len(sql) if newline < 0 else newline + 1
            continue
        if sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            index = len(sql) if end < 0 else end + 2
            continue
        if char in {"'", '"', "`"}:
            quote = char
            index += 1
            while index < len(sql):
                if sql[index] == "\\" and quote != "`":
                    index += 2
                elif sql[index] == quote:
                    if index + 1 < len(sql) and sql[index + 1] == quote:
                        index += 2
                    else:
                        index += 1
                        break
                else:
                    index += 1
            continue
        if char == "(":
            depth += 1
            index += 1
            continue
        if char == ")":
            depth = max(0, depth - 1)
            index += 1
            continue
        match = _MYSQL_HOOK_WORD.match(sql, index)
        if match is not None:
            words.append((match.group(0).upper(), depth))
            index = match.end()
            continue
        index += 1
    return words


def validate_mysql_hook_sql_shape(sql: str) -> None:
    """Validate the MySQL subset that preserves the PostgreSQL hook contract.

    MySQL DDL implicitly commits in common configurations, so accepting it in
    a hook would make rollback and replay semantics differ silently from
    PostgreSQL.  This is a deliberately small lexical guard, not a SQL parser;
    the server remains responsible for validating the statement itself.
    """
    validate_hook_sql_shape(sql)
    stripped = sql.lstrip()
    if stripped.startswith(("--", "/*")):
        raise HookSqlValidationError(
            "MySQL hook statements must not start with a SQL comment; put the "
            "statement keyword first."
        )
    words = _mysql_hook_words(stripped)
    if not words or words[0][0] not in _MYSQL_TRANSACTIONAL_HOOK_WORDS:
        raise HookSqlValidationError(MYSQL_HOOK_DDL_UNSUPPORTED)

    main_statement = words[0][0]
    if main_statement == "WITH":
        for word, depth in words[1:]:
            if depth == 0 and word in _MYSQL_TRANSACTIONAL_HOOK_WORDS - {"WITH"}:
                main_statement = word
                break
    if main_statement == "SELECT" and any(word == "INTO" for word, _ in words):
        raise HookSqlValidationError(MYSQL_HOOK_SELECT_INTO_UNSUPPORTED)

    # Match PostgreSQL's single-statement contract.  This intentionally errs
    # on the side of rejecting semicolons inside literals/comments rather than
    # attempting to tokenize arbitrary trusted SQL here.
    stripped_end = sql.rstrip()
    semicolon = stripped_end.find(";")
    if semicolon >= 0 and (
        not stripped_end[:semicolon].strip() or semicolon != len(stripped_end) - 1
    ):
        raise HookSqlValidationError(
            "MySQL hook statements must contain at most one statement terminator; "
            "put SQL that needs semicolons in a stored routine called by the hook."
        )


def is_postgres_refresh_materialized_view(sql: str) -> bool:
    """Return whether *sql* is the one supported PostgreSQL utility hook."""
    return POSTGRES_REFRESH_MATERIALIZED_VIEW.fullmatch(sql) is not None


def is_postgres_refresh_materialized_view_concurrently(sql: str) -> bool:
    """Return whether *sql* starts with the unsupported concurrent refresh form."""
    return POSTGRES_REFRESH_MATERIALIZED_VIEW_CONCURRENTLY.match(sql) is not None


def _not_executed_yet(phase: str) -> str:
    if phase == "post_load":
        return "sync.hooks.post_load is not executed yet."
    return f"{phase} hooks are not executed yet."


def source_hook_type_supported(source_type: str | None) -> bool:
    """Return the shared source-hook eligibility decision.

    Built-ins use the ADR's static matrix.  Registered plugin sources may opt
    in by declaring the optional ``SqlHookSource`` capability; the registry
    inspects their class lazily and does not resolve lazy built-in connectors.
    """
    if source_type is None:
        return False
    if source_type in SOURCE_HOOK_TYPES:
        return True
    from drt.connectors.registry import registered_source_supports_sql_hooks

    return registered_source_supports_sql_hooks(source_type)


def destination_hook_type_supported(destination_type: str | None) -> bool:
    """Return whether a destination declares the ``post_load`` capability."""
    if destination_type is None:
        return False
    if destination_type in DESTINATION_HOOK_TYPES:
        return True
    from drt.connectors.registry import registered_destination_supports_sql_hooks

    return registered_destination_supports_sql_hooks(destination_type)


class HookStatement(BaseModel):
    """One ordered SQL statement in a hook phase."""

    model_config = ConfigDict(extra="forbid")

    sql: str = Field(
        min_length=1,
        max_length=MAX_HOOK_SQL_LENGTH,
        json_schema_extra={"pattern": r"\S"},
    )
    timeout: str = Field(
        default=DEFAULT_HOOK_TIMEOUT,
        pattern=_DURATION_JSON_PATTERN,
        description="Positive per-statement duration, at most 1 hour.",
    )

    @field_validator("sql", mode="before")
    @classmethod
    def _hook_sql_size(cls, value: Any) -> Any:
        if isinstance(value, str) and len(value) > MAX_HOOK_SQL_LENGTH:
            raise PydanticCustomError(
                "hook_sql_too_long", "hook SQL exceeds the 64 KiB size limit."
            )
        return value

    @field_validator("sql")
    @classmethod
    def _non_blank_sql(cls, value: str) -> str:
        if not value.strip():
            raise PydanticCustomError("hook_sql_blank", "hook sql must be non-blank.") from None
        syntax_error = False
        try:
            # SQL text, not HTML: select_autoescape (not a bare ``autoescape=False``) keeps
            # CodeQL's py/jinja2/autoescape-false rule quiet, as elsewhere in the engine.
            environment = ImmutableSandboxedEnvironment(
                loader=BaseLoader(),
                autoescape=select_autoescape(default_for_string=False, default=False),
            )
            environment.globals.clear()
            environment.parse(value)
        except TemplateSyntaxError:
            # Jinja's message may quote the authored token or nearby template
            # source.  Leave the exception handler before raising so neither
            # ``__cause__`` nor ``__context__`` can retain its ``.source``.
            # Loader boundaries additionally rebuild ValidationError without
            # Pydantic's original input or validator context (see parser.py).
            syntax_error = True
        if syntax_error:
            raise PydanticCustomError(
                "hook_sql_template",
                "hook SQL template error type TemplateSyntaxError.",
            ) from None
        try:
            validate_hook_sql_shape(value)
        except HookSqlValidationError as exc:
            raise PydanticCustomError("hook_sql_unsafe", str(exc)) from None
        return value

    @field_validator("timeout")
    @classmethod
    def _valid_timeout(cls, value: str) -> str:
        invalid_duration = False
        try:
            duration = parse_duration(value, field_name="hook timeout")
        except ValueError:
            # parse_duration diagnostics reproduce their input.  Hook field
            # validators expose only a fixed policy message and do not retain
            # the parser exception in their chain.
            invalid_duration = True
            duration = timedelta(0)
        if invalid_duration:
            raise PydanticCustomError(
                "hook_timeout_invalid", "hook timeout must be a positive duration."
            ) from None
        if duration > MAX_HOOK_TIMEOUT:
            raise PydanticCustomError(
                "hook_timeout_too_long", "hook timeout must be at most 1 hour."
            ) from None
        return value

    @property
    def timeout_seconds(self) -> float:
        """Parsed timeout for future connector executors."""
        return parse_duration(self.timeout, field_name="hook timeout").total_seconds()


class SyncHooksConfig(BaseModel):
    """Per-sync source and destination hook phases."""

    model_config = ConfigDict(extra="forbid")

    pre_extract: list[HookStatement] | None = Field(default=None, min_length=1)
    post_load: list[HookStatement] | None = Field(default=None, min_length=1)


def _trusted_var(variables: Mapping[str, Any]) -> Any:
    missing = object()

    def var(name: str, default: Any = missing) -> Any:
        if name in variables:
            return variables[name]
        if default is not missing:
            return default
        # The requested name can itself be credential-shaped.  Diagnostics
        # must never reproduce it (or a default value) at any boundary.
        raise ValueError("hook var is undefined and has no default.")

    return var


def _hook_environment(
    project_variables: Mapping[str, Any] | None,
) -> ImmutableSandboxedEnvironment:
    """Build the deliberately small, strict hook template environment."""
    trusted_variables = dict(project_variables or {})
    trusted_variables.update(env_vars())
    environment = ImmutableSandboxedEnvironment(
        loader=BaseLoader(),
        undefined=StrictUndefined,
        autoescape=select_autoescape(default_for_string=False, default=False),
    )
    # Jinja installs cycler/joiner/namespace/range/dict/lipsum by default.  A
    # sandbox alone is not the hook contract: none of those helpers are part of
    # ADR 0022's context, so remove every default before adding the sole helper.
    environment.globals.clear()
    environment.globals["var"] = _trusted_var(trusted_variables)
    return environment


_PHASE_CONTEXT_NAMES: dict[HookPhase, frozenset[str]] = {
    "on_run_start": frozenset({"run_id", "rows_synced", "status"}),
    "pre_extract": frozenset({"run_id", "rows_synced", "status", "sync_name", "sync_run_id"}),
    "post_load": frozenset({"run_id", "rows_synced", "status", "sync_name", "sync_run_id"}),
    "on_run_end": frozenset({"run_id", "rows_synced", "status"}),
}


def _node_type(node: nodes.Node) -> str:
    """Return only Jinja's node class name, never node attributes."""
    return type(node).__name__


class _HookAstError(ValueError):
    """A rejected AST node whose message is safe by construction."""


def _validate_hook_ast(parsed: nodes.Template, phase: HookPhase) -> None:
    """Enforce ADR 0022's interpolation-only template language.

    The sandbox is defence in depth.  This allowlist is the actual language:
    literal template data, documented phase variables, and ``var()`` with one
    or two constant positional arguments.  Error text deliberately describes
    only the phase and node shape; it never includes authored or rendered SQL.
    """
    allowed_names = _PHASE_CONTEXT_NAMES[phase]

    def reject(node: nodes.Node) -> None:
        raise _HookAstError(f"disallowed hook template node type {_node_type(node)}.")

    def visit(node: nodes.Node, parent: nodes.Node | None = None) -> None:
        if isinstance(node, (nodes.Template, nodes.Output, nodes.TemplateData)):
            pass
        elif isinstance(node, nodes.Name):
            is_var_callee = (
                isinstance(parent, nodes.Call) and parent.node is node and node.name == "var"
            )
            if not is_var_callee and node.name not in allowed_names:
                reject(node)
        elif isinstance(node, nodes.Call):
            if not isinstance(node.node, nodes.Name) or node.node.name != "var":
                reject(node)
            if node.kwargs or node.dyn_args is not None or node.dyn_kwargs is not None:
                reject(node)
            if len(node.args) not in {1, 2} or not all(
                isinstance(argument, nodes.Const) for argument in node.args
            ):
                reject(node)
            first = node.args[0]
            if not isinstance(first, nodes.Const) or not isinstance(first.value, str):
                reject(node)
        elif isinstance(node, nodes.Const):
            is_var_argument = isinstance(parent, nodes.Call) and node in parent.args
            if not is_var_argument:
                reject(node)
        else:
            reject(node)

        for child in node.iter_child_nodes():
            visit(child, node)

    visit(parsed)


def hook_template_context(
    phase: HookPhase,
    *,
    run_id: str,
    rows_synced: int,
    status: HookStatus,
    sync_name: str | None = None,
    sync_run_id: str | None = None,
) -> dict[str, Any]:
    """Return the exact phase-aware context from ADR 0022 section 4."""
    expected_statuses: dict[HookPhase, frozenset[str]] = {
        "on_run_start": frozenset({"running"}),
        "pre_extract": frozenset({"running"}),
        "post_load": frozenset({"success", "partial"}),
        "on_run_end": frozenset({"success", "partial", "failed", "interrupted"}),
    }
    if status not in expected_statuses[phase]:
        allowed = ", ".join(sorted(expected_statuses[phase]))
        raise ValueError(f"hook phase {phase!r} requires status in {{{allowed}}}, got {status!r}.")
    if rows_synced < 0:
        raise ValueError("hook rows_synced must be non-negative.")

    context: dict[str, Any] = {
        "run_id": run_id,
        "rows_synced": rows_synced,
        "status": status,
    }
    if phase in {"pre_extract", "post_load"}:
        if not sync_name or not sync_run_id:
            raise ValueError(f"hook phase {phase!r} requires sync_name and sync_run_id.")
        context.update(sync_name=sync_name, sync_run_id=sync_run_id)
    return context


def render_hook_sql(
    statement: HookStatement,
    phase: HookPhase,
    *,
    run_id: str,
    rows_synced: int,
    status: HookStatus,
    project_variables: Mapping[str, Any] | None = None,
    sync_name: str | None = None,
    sync_run_id: str | None = None,
) -> str:
    """Render hook SQL strictly without accepting invocation-provided vars."""
    context = hook_template_context(
        phase,
        run_id=run_id,
        rows_synced=rows_synced,
        status=status,
        sync_name=sync_name,
        sync_run_id=sync_run_id,
    )
    rendered: str | None = None
    diagnostic: str | None = None
    try:
        environment = _hook_environment(project_variables)
        parsed = environment.parse(statement.sql)
        _validate_hook_ast(parsed, phase)
        # Compile the already-inspected AST rather than parsing the authored SQL
        # through a second path between validation and rendering.
        template = environment.template_class.from_code(
            environment,
            environment.compile(parsed),
            environment.globals,
        )
        rendered = template.render(**context)
        validate_hook_sql_shape(rendered)
    except (TemplateError, ValueError) as exc:
        # Jinja exception messages and helper ValueErrors may embed authored
        # identifiers, constants, or source fragments.  Preserve only a safe
        # AST node classification; every other failure is identified by its
        # exception type.  Statement phase/index is added by the caller.  Raise
        # after leaving this handler so the original exception is absent from
        # both ``__cause__`` and ``__context__``.
        if isinstance(exc, (_HookAstError, HookSqlValidationError)):
            diagnostic = f"{phase} hook template error: {exc}"
        else:
            diagnostic = f"{phase} hook template error type {type(exc).__name__}."
    if diagnostic is not None:
        raise ValueError(diagnostic) from None
    assert rendered is not None
    return rendered


def _phase_statements(
    project: ProjectConfig, sync: SyncConfig
) -> list[tuple[HookPhase, Sequence[HookStatement]]]:
    phases: list[tuple[HookPhase, Sequence[HookStatement]]] = []
    if project.on_run_start:
        phases.append(("on_run_start", project.on_run_start))
    if project.on_run_end:
        phases.append(("on_run_end", project.on_run_end))
    if sync.sync.hooks is not None:
        if sync.sync.hooks.pre_extract:
            phases.append(("pre_extract", sync.sync.hooks.pre_extract))
        if sync.sync.hooks.post_load:
            phases.append(("post_load", sync.sync.hooks.post_load))
    return phases


def hooks_configured(project: ProjectConfig, syncs: Sequence[SyncConfig]) -> bool:
    return bool(
        project.on_run_start
        or project.on_run_end
        or any(isinstance(getattr(sync.sync, "hooks", None), SyncHooksConfig) for sync in syncs)
    )


def hook_validation_errors(
    project: ProjectConfig,
    syncs: Sequence[SyncConfig],
    *,
    source_type: str | None,
    allow_project_run_hooks: bool = False,
) -> dict[str, list[str]]:
    """Validate hook templates, connector eligibility, and backfill conflicts.

    ``source_type=None`` means the source profile could not be resolved (for
    example offline CI): source-connector eligibility is then skipped here and
    enforced by ``drt run``, which always has the profile.

    The mapping shape plugs directly into CLI/MCP validation diagnostics.  It
    performs no connector construction and cannot execute SQL.
    """
    errors: dict[str, list[str]] = {}
    run_phases: list[HookPhase] = []
    if project.on_run_start:
        run_phases.append("on_run_start")
    if project.on_run_end:
        run_phases.append("on_run_end")
    if (
        allow_project_run_hooks
        and run_phases
        and source_type is not None
        and not source_hook_type_supported(source_type)
    ):
        errors["drt_project"] = [
            f"project run hooks are not supported for source connector {source_type!r}."
        ]
    elif not allow_project_run_hooks:
        for phase in run_phases:
            errors.setdefault("drt_project", []).append(_not_executed_yet(phase))

    for sync in syncs:
        hooks = sync.sync.hooks
        sync_errors = sync_hook_capability_errors(sync, source_type=source_type)
        if sync.sync.backfill is not None and hooks is not None:
            sync_errors.append(
                "sync.backfill cannot be combined with sync.hooks in hook v1; "
                "both features require incompatible checkpoint ordering."
            )
        if sync.sync.backfill is not None and run_phases:
            sync_errors.append(
                "sync.backfill cannot be combined with project run-level hooks "
                f"({', '.join(run_phases)}) in hook v1."
            )

        for phase, statements in _phase_statements(project, sync):
            # Project phases are reported once under drt_project below.
            if phase in {"on_run_start", "on_run_end"}:
                continue
            status: HookStatus = "running" if phase == "pre_extract" else "success"
            for index, statement in enumerate(statements, start=1):
                try:
                    rendered_sql = render_hook_sql(
                        statement,
                        phase,
                        run_id="validation-run-id",
                        rows_synced=0,
                        status=status,
                        project_variables=project.vars,
                        sync_name=sync.name,
                        sync_run_id="validation-sync-run-id",
                    )
                    if phase == "post_load":
                        if sync.destination.type == "postgres":
                            validate_postgres_hook_sql_shape(rendered_sql)
                        elif sync.destination.type == "snowflake":
                            validate_snowflake_hook_sql_shape(rendered_sql)
                        elif sync.destination.type == "databricks":
                            validate_databricks_hook_sql_shape(rendered_sql)
                        elif sync.destination.type == "mysql":
                            validate_mysql_hook_sql_shape(rendered_sql)
                        elif sync.destination.type == "duckdb":
                            validate_duckdb_hook_sql_shape(rendered_sql)
                except ValueError as exc:
                    sync_errors.append(f"sync.hooks.{phase}[{index}]: {exc}")
        if sync_errors:
            errors[sync.name] = sync_errors

    project_phases: tuple[
        tuple[HookPhase, list[HookStatement] | None],
        tuple[HookPhase, list[HookStatement] | None],
    ] = (
        ("on_run_start", project.on_run_start),
        ("on_run_end", project.on_run_end),
    )
    for project_phase, project_statements in project_phases:
        if not project_statements:
            continue
        project_status: HookStatus = "running" if project_phase == "on_run_start" else "success"
        for index, statement in enumerate(project_statements, start=1):
            try:
                render_hook_sql(
                    statement,
                    project_phase,
                    run_id="validation-run-id",
                    rows_synced=0,
                    status=project_status,
                    project_variables=project.vars,
                )
            except ValueError as exc:
                errors.setdefault("drt_project", []).append(f"{project_phase}[{index}]: {exc}")
    return errors


def sync_hook_capability_errors(
    sync: SyncConfig,
    *,
    source_type: str | None,
    destination_type: str | None = None,
) -> list[str]:
    """Connector errors available to direct single-sync library callers."""
    hooks = sync.sync.hooks
    if hooks is None:
        return []
    errors: list[str] = []
    if hooks.post_load:
        actual_destination_type = destination_type or sync.destination.type
        if not destination_hook_type_supported(actual_destination_type):
            errors.append(f"post_load is not supported for {actual_destination_type} yet.")
        elif actual_destination_type == "databricks" and len(hooks.post_load) != 1:
            errors.append("Databricks post_load requires exactly one hook item.")
        elif actual_destination_type == "duckdb" and len(hooks.post_load) != 1:
            errors.append("DuckDB post_load requires exactly one hook item.")
    if (
        hooks.pre_extract
        and source_type is not None
        and not source_hook_type_supported(source_type)
    ):
        errors.append(
            f"sync.hooks.pre_extract is not supported for source connector {source_type!r}."
        )
    return errors


def ensure_sync_hook_capabilities(
    sync: SyncConfig, *, source_type: str, destination_type: str | None = None
) -> None:
    """Fail before connector calls when a direct library call is unsupported."""
    errors = sync_hook_capability_errors(
        sync, source_type=source_type, destination_type=destination_type
    )
    if errors:
        raise ValueError("Invalid hook configuration: " + "; ".join(errors))


def ensure_hook_configuration(
    project: ProjectConfig,
    syncs: Sequence[SyncConfig],
    *,
    source_type: str,
    allow_project_run_hooks: bool = False,
) -> None:
    """Raise before an invocation when any configured hook is invalid."""
    errors = hook_validation_errors(
        project,
        syncs,
        source_type=source_type,
        allow_project_run_hooks=allow_project_run_hooks,
    )
    if not errors:
        return
    details = "; ".join(
        f"{name}: {message}" for name, messages in errors.items() for message in messages
    )
    raise ValueError(f"Invalid hook configuration: {details}")


def project_hook_validation_errors(
    project_dir: Path,
    syncs: Sequence[SyncConfig],
    *,
    profile_name: str | None = None,
    allow_project_run_hooks: bool = False,
) -> dict[str, list[str]]:
    """Load project/profile context and return hook diagnostics for tooling."""
    from pydantic import ValidationError

    from drt.config.credentials import load_profile
    from drt.config.parser import (
        ConfigYamlError,
        _format_validation_errors,
        _yaml_error_message,
        load_project,
    )

    try:
        project = load_project(project_dir)
    except FileNotFoundError as exc:
        if any(isinstance(getattr(sync.sync, "hooks", None), SyncHooksConfig) for sync in syncs):
            return {"drt_project": [f"sync.hooks requires drt_project.yml: {exc}"]}
        return {}
    except ConfigYamlError as exc:
        return {"drt_project": [exc.diagnostic]}
    except yaml.YAMLError as exc:
        return {"drt_project": [_yaml_error_message(project_dir / "drt_project.yml", exc)]}
    except ValidationError as exc:
        return {"drt_project": _format_validation_errors(exc)}
    except ValueError as exc:
        return {"drt_project": [str(exc)]}

    if not hooks_configured(project, syncs):
        return {}
    needs_source_profile = bool(
        project.on_run_start
        or project.on_run_end
        or any(
            isinstance((hooks := getattr(sync.sync, "hooks", None)), SyncHooksConfig)
            and hooks.pre_extract
            for sync in syncs
        )
    )
    if not needs_source_profile:
        return hook_validation_errors(
            project,
            syncs,
            source_type="",
            allow_project_run_hooks=allow_project_run_hooks,
        )
    # Same precedence as ``drt run``: --profile > DRT_PROFILE > drt_project.yml.
    resolved_name = profile_name or os.environ.get("DRT_PROFILE") or project.profile
    try:
        source_type: str | None = load_profile(resolved_name).type
    except Exception:  # noqa: BLE001 - deliberately broad, see below
        # Source-connector eligibility is a convenience check here: it needs a loadable
        # profile. If the profile is missing, unreadable, malformed or incomplete for ANY
        # reason, skip only that check. `drt run` always has the real profile, enforces the
        # same rule, and reports profile problems through its own established paths. This
        # keeps validation from parsing profile files itself (and never echoes loader text,
        # which can contain authored values).
        source_type = None
    return hook_validation_errors(
        project,
        syncs,
        source_type=source_type,
        allow_project_run_hooks=allow_project_run_hooks,
    )


def hook_config_digest(
    project: ProjectConfig,
    sync: SyncConfig,
    *,
    key: bytes,
) -> str | None:
    """Return a keyed digest of hook config, never SQL or rendered values."""
    phases = {
        phase: [statement.model_dump(mode="json") for statement in statements]
        for phase, statements in _phase_statements(project, sync)
    }
    if not phases:
        return None
    encoded = json.dumps(phases, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return "hmac-sha256:" + hmac.new(key, encoded, hashlib.sha256).hexdigest()


def configured_hook_phases(project: ProjectConfig, sync: SyncConfig) -> tuple[HookPhase, ...]:
    """Safe plan/reporting metadata: phase names only, in lifecycle order."""
    configured = {phase for phase, _statements in _phase_statements(project, sync)}
    lifecycle_order: tuple[HookPhase, ...] = (
        "on_run_start",
        "pre_extract",
        "post_load",
        "on_run_end",
    )
    return tuple(phase for phase in lifecycle_order if phase in configured)
