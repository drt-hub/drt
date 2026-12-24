# CLAUDE.md — AI Agent Context for drt

This file gives AI agents (Claude Code, Cursor, etc.) the context needed to work effectively in this codebase.

## What is drt?

**drt** (data reverse tool) is a CLI tool that syncs data from a data warehouse (BigQuery) to external services via declarative YAML configuration. Think of it as the reverse of dlt: `dlt` loads data *into* a DWH; `drt` activates data *out of* a DWH.

**Tagline:** "Reverse ETL as code — no UI, no lock-in, no per-row bill." (see [ADR 0011](docs/adr/0011-subtraction-positioning-vs-reverse-etl.md) for the rationale)

## Architecture

```
Config Parser → Source (BigQuery) → Sync Engine → Destination (REST API)
                                                         ↓
                                                   State Manager
```

Key design principle: **module boundaries are drawn for a possible future Rust core (PyO3)**. The `engine/sync.py` module is the primary candidate if that happens — keep it pure (no I/O side effects beyond protocol calls). Logging and state/watermark persistence MUST flow through `drt.engine.observer.SyncObserver`. Direct `logger.*`, `state_manager.save_sync(...)`, or `watermark_storage.save(...)` calls inside `engine/sync.py` are guarded by `tests/unit/test_engine_observer.py` boundary checks and will fail CI. History append/prune, alert dispatch, and OTel span emission are current, accepted exceptions to that boundary — `SyncObserver`'s existing methods have nowhere to carry the outcome/duration/exception data those three need, so they stay as direct engine calls rather than forcing an awkward fit. Closing that gap doesn't need to touch the frozen `SyncObserver` Protocol (see [ADR 0007](docs/adr/0007-protocol-stability-policy.md)): a new optional capability Protocol, layered on top the same way `IncrementalSource`/`ConnectionTestable`/`StagedDestination` already are, could take over these three non-breakingly whenever it's worth building. Whether/how far the Rust-core boundary work actually goes is not yet decided — [ADR 0010](docs/adr/0010-rust-migration-decision.md) is the first real profiling evidence (#301) and explicitly defers the call to the repo owner; read it before assuming a full engine rewrite is the plan.

## Package Layout

```
drt/
├── cli/          # Typer CLI commands
├── config/       # Pydantic models + YAML parser
├── connectors/   # Connector registry — auto-discovery of sources/destinations
├── sources/      # Source Protocol + BigQuery impl
├── destinations/ # Destination Protocol + REST API impl
├── engine/       # Sync orchestration (future Rust core)
├── state/        # Local JSON state persistence
└── templates/    # Jinja2 renderer (future MiniJinja/Rust)
```

## Protocols (critical interfaces)

- `Source.extract(query: str, config: ProfileConfig) -> Iterator[dict]`
- `Destination.load(records: list[dict], config: DestinationConfig, sync_options: SyncOptions) -> SyncResult`
- `StateManager.get_last_sync / save_sync`

These interfaces are frozen since v1.0 ([ADR 0007](docs/adr/0007-protocol-stability-policy.md)): a breaking signature change requires a MAJOR version, and a deprecated method survives at least two minor releases first.

Connector dispatch uses a centralized registry (`drt/connectors/registry.py`) — adding a new connector requires registering it there, not editing `main.py`. Implementations use `assert isinstance(config, SpecificConfig)` for type narrowing. `type: ignore` is only allowed for external library issues.

## Development Commands

```bash
make dev      # install with dev + bigquery extras
make test     # pytest
make lint     # ruff + mypy
make fmt      # ruff format + fix
```

`local_sql_smoke` covers real Postgres/MySQL dialect behaviour with ephemeral
testcontainers and runs in the normal PR test job; it skips when Docker is not
available. ClickHouse and other local dialects are outside this initial scope.
Cloud-warehouse tests remain under `dwh_smoke` and require `DRT_SMOKE_*` secrets.

## Current Status

Current version: **v1.4.4** (`drt-core`). `main` may already carry unreleased work — see `[Unreleased]` in [CHANGELOG.md](CHANGELOG.md).

Release history is deliberately not kept here, because this file is loaded into every agent session. Look it up when you need it:

- What shipped, and why a fix was made that way: [CHANGELOG.md](CHANGELOG.md)
- What is planned, deferred or rejected: [ROADMAP.md](ROADMAP.md)
- Design decisions: [docs/adr/](docs/adr/)
- Supported connectors and commands: `drt sources`, `drt destinations`, `drt --help`
- Integrations: `drt/integrations/` (Airflow, Prefect, dbt), `drt/mcp/` (MCP server), and `integrations/dagster-drt`, a separately versioned package with its own `dagster-drt-v*` tags and publish workflow

## What NOT to do

- Do not add a GUI or web UI, an audience/segmentation builder, a hosted/managed runtime, or a proprietary connector catalog — this is a CLI-first tool, and [ADR 0011](docs/adr/0011-subtraction-positioning-vs-reverse-etl.md) makes the competitive case for why these four are deliberately excluded from `drt-core` (not merely unbuilt) rather than assuming the reasoning is obvious
- Do not implement or enforce RBAC/multi-tenancy in OSS — small team / personal use. [ADR 0008](docs/adr/0008-enterprise-boundary-rbac-and-audit-hooks.md) is a scoped exception: `drt.security.PermissionChecker`/`drt.observability.AuditLogger` are interface-only, no-op-by-default (`AllowAllPermissionChecker`, `NoOpAuditLogger`) Enterprise-boundary Protocols (#298/#299) — adding another no-op interface in that same spirit needs the same explicit sign-off ADR 0008 got, not a default assumption this rule forbids it outright
- Do not add `type: ignore` — only allowed for external library issues (`no-untyped-call`, `import-untyped`)
- Do not add heavy dependencies to core — extras (`[bigquery]`, `[mcp]`) exist for a reason

## Roadmap Reference

**SSoT for upcoming releases: [ROADMAP.md](ROADMAP.md)** — each version has Theme / Scope / Out of scope / Target / Progress link.

- **Shipped releases:** see [CHANGELOG.md](CHANGELOG.md) or [GitHub Releases](https://github.com/drt-hub/drt/releases)
- **Issue-level tracking:** [GitHub Milestones](https://github.com/drt-hub/drt/milestones)
- **Good First Issues:** https://github.com/drt-hub/drt/issues?q=is%3Aopen+label%3A%22good+first+issue%22

When scope shifts between versions, update ROADMAP.md first, then re-label issues to match.
