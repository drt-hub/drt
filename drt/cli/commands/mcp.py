"""`drt mcp run` — start the drt MCP server."""

from __future__ import annotations

import typer

from drt.cli._app import app
from drt.cli.output import print_error

mcp_app = typer.Typer(name="mcp", help="MCP server commands.", no_args_is_help=True)
app.add_typer(mcp_app)


@mcp_app.command(name="run")
def mcp_run(
    allow_hooks: bool = typer.Option(
        False,
        "--allow-hooks",
        help="Server-owner opt-in: execute configured SQL hooks for MCP runs.",
    ),
    allow_ai_execution: bool = typer.Option(
        False,
        "--allow-ai-execution",
        help="Server-owner opt-in: allow configured AI provider calls for MCP runs.",
    ),
) -> None:
    """Start the drt MCP server (stdio transport).

    Requires: pip install drt-core[mcp]

    Add to Claude Desktop or Cursor:
        {
          "mcpServers": {
            "drt": {
              "command": "uvx",
              "args": ["drt-core[mcp]", "mcp", "run"]
            }
          }
        }
    """
    try:
        from drt.mcp.server import run as mcp_server_run
    except ImportError:
        print_error("MCP server requires: pip install drt-core[mcp]")
        raise typer.Exit(1)

    if allow_hooks or allow_ai_execution:
        mcp_server_run(
            allow_hooks=allow_hooks,
            allow_ai_execution=allow_ai_execution,
        )
    else:
        mcp_server_run()
