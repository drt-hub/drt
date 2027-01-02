"""Per-command CLI handler modules.

Importing this package triggers each command module's import, which in
turn runs the ``@app.command()`` decorators that register the command on
the shared ``typer.Typer`` instance in ``drt.cli._app``.

New commands extracted from ``drt/cli/main.py`` should land here in their
own module, importing ``from drt.cli._app import app``. See
``drt/cli/commands/doctor.py`` as the minimal template.
"""

from __future__ import annotations

# Side-effect imports — each module's @app.command decorators register
# the command on drt.cli._app.app. Namespace sub-Typers (config, cloud,
# docs, mcp) sit alongside top-level commands.
from drt.cli.commands import (
    ai_batch,  # noqa: F401 — registers `drt ai-batch` recovery commands
    ai_compare,  # noqa: F401 — registers `drt ai-compare` (CLI-only, #1573)
    ai_preview,  # noqa: F401 — registers `drt ai-preview` (CLI-only, #1551)
    apply,  # noqa: F401 — registers `drt apply` (#1217)
    build,  # noqa: F401 — registers `drt build` (run + test in one pass)
    clean,  # noqa: F401
    cloud,  # noqa: F401
    config,  # noqa: F401
    connectors,  # noqa: F401 — registers `drt sources` + `drt destinations`
    deploy,  # noqa: F401 — registers `drt deploy` sub-app (github-actions)
    docs,  # noqa: F401
    doctor,  # noqa: F401
    encryption,  # noqa: F401 — registers `drt encrypt` + `drt decrypt` (#303)
    init,  # noqa: F401
    list_syncs,  # noqa: F401
    mcp,  # noqa: F401
    plan,  # noqa: F401 — registers `drt plan` (#1216)
    plugins,  # noqa: F401 — registers `drt plugins` sub-app (#297)
    profile,  # noqa: F401 — registers `drt profile` sub-app
    retry,  # noqa: F401 — registers `drt retry` (DLQ replay)
    run,  # noqa: F401 — registers `drt run`
    serve,  # noqa: F401
    state,  # noqa: F401 — registers `drt state` sub-app (#776)
    status,  # noqa: F401 — registers `drt status`
    test,  # noqa: F401 — registers `drt test`
    validate,  # noqa: F401 — registers `drt validate`
)
