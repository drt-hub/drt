"""`drt list` — list all sync definitions in the project."""

from __future__ import annotations

import json
from pathlib import Path

import typer

from drt.cli._app import app
from drt.cli.output import print_error, print_sync_table


@app.command(name="list")
def list_syncs(
    output: str = typer.Option("text", "--output", "-o", help="Output format: text or json."),
) -> None:
    """List all sync definitions in the project.

    Examples:
      drt list
      drt list --output json
    """
    from pydantic import ValidationError

    from drt.config.parser import format_validation_error, load_syncs

    try:
        syncs = load_syncs(Path("."))
    except ValidationError as e:
        print_error(format_validation_error(e))
        raise typer.Exit(1)
    except ValueError as e:
        print_error(str(e))
        raise typer.Exit(1)

    if output == "json":
        print(
            json.dumps(
                {
                    "syncs": [
                        {
                            "name": s.name,
                            "destination_type": s.destination.type,
                            "mode": s.sync.mode,
                            "description": s.description,
                        }
                        for s in syncs
                    ],
                },
                indent=2,
            )
        )
        return

    print_sync_table(syncs)
