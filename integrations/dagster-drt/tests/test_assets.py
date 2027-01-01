import warnings
from dataclasses import dataclass, field
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetMaterialization,
    AssetsDefinition,
    AssetSpec,
    BackfillPolicy,
    DailyPartitionsDefinition,
    MaterializeResult,
    build_op_context,
)

SYNC_YAML = "name: test_sync\nmodel: ref('users')\ndestination:\n  type: rest_api\n  url: http://example.com\n"
PROJECT_YAML = "name: test\nversion: '0.1'\nprofile: local\n"


def _setup_project(tmp_path: Path, syncs: dict[str, str] | None = None) -> Path:
    """Create a minimal drt project structure for testing."""
    (tmp_path / "drt_project.yml").write_text(PROJECT_YAML)
    syncs_dir = tmp_path / "syncs"
    syncs_dir.mkdir()
    if syncs is None:
        syncs = {"test_sync.yml": SYNC_YAML}
    for filename, content in syncs.items():
        (syncs_dir / filename).write_text(content)
    return tmp_path


TWO_SYNCS = {
    "a.yml": "name: a\nmodel: ref('t')\ndestination:\n  type: rest_api\n  url: http://x.com\n",
    "b.yml": "name: b\nmodel: ref('t')\ndestination:\n  type: rest_api\n  url: http://x.com\n",
}


# ===================================================================
# build_drt_asset_specs()
# ===================================================================


class TestBuildDrtAssetSpecs:
    def test_returns_asset_specs(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.specs import build_drt_asset_specs

        specs = build_drt_asset_specs(project_dir=project)
        assert len(specs) == 1
        assert isinstance(specs[0], AssetSpec)

    def test_default_key(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.specs import build_drt_asset_specs

        specs = build_drt_asset_specs(project_dir=project)
        assert specs[0].key == AssetKey("drt_test_sync")

    def test_filter_by_name(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path, TWO_SYNCS)
        from dagster_drt.specs import build_drt_asset_specs

        specs = build_drt_asset_specs(project_dir=project, sync_names=["a"])
        assert len(specs) == 1
        assert specs[0].key == AssetKey("drt_a")

    def test_all_syncs(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path, TWO_SYNCS)
        from dagster_drt.specs import build_drt_asset_specs

        specs = build_drt_asset_specs(project_dir=project)
        assert len(specs) == 2

    def test_internal_metadata(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.specs import (
            META_KEY_PROJECT_DIR,
            META_KEY_SYNC_NAME,
            build_drt_asset_specs,
        )

        specs = build_drt_asset_specs(project_dir=project)
        meta = specs[0].metadata
        assert meta[META_KEY_SYNC_NAME] == "test_sync"
        assert meta[META_KEY_PROJECT_DIR] == str(project)

    def test_kinds_metadata(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.specs import build_drt_asset_specs

        specs = build_drt_asset_specs(project_dir=project)
        assert "drt" in specs[0].kinds


# ===================================================================
# DagsterDrtTranslator — get_asset_spec() (new API)
# ===================================================================


class TestTranslatorNewAPI:
    def test_get_asset_spec_default(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.specs import build_drt_asset_specs

        specs = build_drt_asset_specs(project_dir=project)
        assert specs[0].key == AssetKey("drt_test_sync")

    def test_get_asset_spec_override(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.specs import build_drt_asset_specs
        from dagster_drt.translator import DagsterDrtTranslator

        class MyTranslator(DagsterDrtTranslator):
            def get_asset_spec(self, data):
                default = super().get_asset_spec(data)
                return default.replace_attributes(
                    key=AssetKey(["custom", data.sync_config.name]),
                    group_name="reverse_etl",
                )

        specs = build_drt_asset_specs(
            project_dir=project,
            dagster_drt_translator=MyTranslator(),
        )
        assert specs[0].key == AssetKey(["custom", "test_sync"])
        assert specs[0].group_name == "reverse_etl"


# ===================================================================
# DagsterDrtTranslator — legacy per-attribute methods (backward compat)
# ===================================================================


class TestTranslatorLegacy:
    def test_legacy_group_name(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.specs import build_drt_asset_specs
        from dagster_drt.translator import DagsterDrtTranslator

        class MyTranslator(DagsterDrtTranslator):
            def get_group_name(self, sync_config):
                return "reverse_etl"

        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            specs = build_drt_asset_specs(
                project_dir=project,
                dagster_drt_translator=MyTranslator(),
            )
            assert any("deprecated" in str(warning.message).lower() for warning in w)
        assert specs[0].group_name == "reverse_etl"

    def test_legacy_asset_key(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.specs import build_drt_asset_specs
        from dagster_drt.translator import DagsterDrtTranslator

        class MyTranslator(DagsterDrtTranslator):
            def get_asset_key(self, sync_config):
                return AssetKey(["my_prefix", sync_config.name])

        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            specs = build_drt_asset_specs(
                project_dir=project,
                dagster_drt_translator=MyTranslator(),
            )
        assert specs[0].key == AssetKey(["my_prefix", "test_sync"])

    def test_legacy_deps(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.specs import build_drt_asset_specs
        from dagster_drt.translator import DagsterDrtTranslator

        class MyTranslator(DagsterDrtTranslator):
            def get_deps(self, sync_config):
                return [AssetKey("upstream_model")]

        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            specs = build_drt_asset_specs(
                project_dir=project,
                dagster_drt_translator=MyTranslator(),
            )
        dep_keys = {dep.asset_key for dep in specs[0].deps}
        assert AssetKey("upstream_model") in dep_keys


# ===================================================================
# @drt_assets decorator
# ===================================================================


class TestDrtAssetsDecorator:
    def test_creates_multi_asset(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        assert isinstance(my_syncs, AssetsDefinition)
        assert AssetKey("drt_test_sync") in my_syncs.keys

    def test_multi_asset_can_subset(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path, TWO_SYNCS)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        assert my_syncs.can_subset

    def test_filter_by_name(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path, TWO_SYNCS)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project, sync_names=["a"])
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        assert len(my_syncs.keys) == 1
        assert AssetKey("drt_a") in my_syncs.keys

    def test_group_name_override(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project, group_name="reverse_etl")
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        assert my_syncs.group_names_by_key[AssetKey("drt_test_sync")] == "reverse_etl"

    def test_custom_translator(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource
        from dagster_drt.translator import DagsterDrtTranslator

        class MyTranslator(DagsterDrtTranslator):
            def get_asset_spec(self, data):
                default = super().get_asset_spec(data)
                return default.replace_attributes(key=AssetKey(["custom", data.sync_config.name]))

        @drt_assets(project_dir=project, dagster_drt_translator=MyTranslator())
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        assert AssetKey(["custom", "test_sync"]) in my_syncs.keys


# ===================================================================
# Legacy drt_assets_legacy() function
# ===================================================================


class TestLegacyDrtAssets:
    def test_creates_asset_list(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets_legacy

        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            assets = drt_assets_legacy(project_dir=project)
        assert len(assets) == 1

    def test_emits_deprecation_warning(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets_legacy

        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            drt_assets_legacy(project_dir=project)
            assert any("deprecated" in str(warning.message).lower() for warning in w)

    def test_filter_by_name(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path, TWO_SYNCS)
        from dagster_drt.assets import drt_assets_legacy

        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            assets = drt_assets_legacy(project_dir=project, sync_names=["a"])
        assert len(assets) == 1

    def test_execution_wires_state_persisting_observer(self, tmp_path: Path) -> None:
        """Regression test (legacy execution path, direct asset invocation):
        the underlying _asset_fn must pass an observer to run_sync(), not
        just state_manager= — see the equivalent test on
        TestDagsterDrtResourceRun for why. This path had zero execution
        coverage before this test (only spec-generation was tested)."""
        from dagster import build_asset_context

        from drt.engine.observer import CompositeObserver, StatePersistingObserver

        project = _setup_project(tmp_path)
        from dagster_drt.assets import DrtConfig, drt_assets_legacy

        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            assets = drt_assets_legacy(project_dir=project)

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE) as mock_bundle,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_run.return_value = _FakeSyncResult(success=1)
            fake_state_store = mock_bundle.return_value.state

            ctx = build_asset_context()
            assets[0](context=ctx, config=DrtConfig(dry_run=True))

        observer = mock_run.call_args.kwargs["observer"]
        assert isinstance(observer, CompositeObserver)
        state_observers = [
            item for item in observer._observers if isinstance(item, StatePersistingObserver)
        ]
        assert len(state_observers) == 1
        assert state_observers[0]._state_manager is fake_state_store

    def test_execution_wires_idempotency_ledger_and_audit_trail(self, tmp_path: Path) -> None:
        """Regression test (#1118): the legacy _asset_fn never passed
        idempotency_ledger=/audit_trail=/audit_fields=/audit_retain_days=
        through to run_sync() either — the second of the two dagster-drt
        call sites #1118 names."""
        from dagster import build_asset_context

        project = _setup_project(tmp_path)
        from dagster_drt.assets import DrtConfig, drt_assets_legacy

        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            assets = drt_assets_legacy(project_dir=project)

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE) as mock_bundle,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_proj.return_value.state.audit_trail.fields = ["id"]
            mock_proj.return_value.state.audit_trail.retain_days = 30
            mock_run.return_value = _FakeSyncResult(success=1)
            fake_ledger = mock_bundle.return_value.ledger
            fake_audit_trail = mock_bundle.return_value.audit_trail

            ctx = build_asset_context()
            assets[0](context=ctx, config=DrtConfig(dry_run=True))

        assert mock_run.call_args.kwargs["idempotency_ledger"] is fake_ledger
        assert mock_run.call_args.kwargs["audit_trail"] is fake_audit_trail
        assert mock_run.call_args.kwargs["audit_fields"] == ["id"]
        assert mock_run.call_args.kwargs["audit_retain_days"] == 30


# ===================================================================
# DrtConfig
# ===================================================================


class TestDrtConfig:
    def test_defaults(self) -> None:
        from dagster_drt.assets import DrtConfig

        config = DrtConfig()
        assert config.dry_run is False

    def test_dry_run(self) -> None:
        from dagster_drt.assets import DrtConfig

        config = DrtConfig(dry_run=True)
        assert config.dry_run is True


# ===================================================================
# Public exports
# ===================================================================


# ===================================================================
# @drt_assets — partitions_def, backfill_policy, pool
# ===================================================================


class TestDrtAssetsAdvanced:
    def test_partitions_def(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        partitions = DailyPartitionsDefinition(start_date="2024-01-01")

        @drt_assets(project_dir=project, partitions_def=partitions)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        assert my_syncs.partitions_def == partitions

    def test_partitions_def_auto_backfill_policy(self, tmp_path: Path) -> None:
        """When partitions_def is set without backfill_policy, defaults to single_run."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        partitions = DailyPartitionsDefinition(start_date="2024-01-01")

        @drt_assets(project_dir=project, partitions_def=partitions)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        assert my_syncs.backfill_policy == BackfillPolicy.single_run()

    def test_explicit_backfill_policy(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        policy = BackfillPolicy.multi_run(max_partitions_per_run=5)

        @drt_assets(
            project_dir=project,
            partitions_def=DailyPartitionsDefinition(start_date="2024-01-01"),
            backfill_policy=policy,
        )
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        assert my_syncs.backfill_policy == policy

    def test_pool_parameter(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project, pool="drt_pool")
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        assert isinstance(my_syncs, AssetsDefinition)

    def test_group_name_conflict_raises(self, tmp_path: Path) -> None:
        """Raise ValueError when translator sets group and decorator also sets group."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource
        from dagster_drt.translator import DagsterDrtTranslator

        class MyTranslator(DagsterDrtTranslator):
            def get_asset_spec(self, data):
                default = super().get_asset_spec(data)
                return default.replace_attributes(group_name="from_translator")

        with pytest.raises(ValueError, match="conflicts with translator-set"):

            @drt_assets(
                project_dir=project,
                group_name="from_decorator",
                dagster_drt_translator=MyTranslator(),
            )
            def my_syncs(context, drt: DagsterDrtResource):
                yield from drt.run(context=context)


# ===================================================================
# Legacy translator — kinds preserved
# ===================================================================


class TestTranslatorLegacyKinds:
    def test_legacy_path_preserves_kinds(self, tmp_path: Path) -> None:
        """Legacy translator overrides should still produce kinds metadata."""
        project = _setup_project(tmp_path)
        from dagster_drt.specs import build_drt_asset_specs
        from dagster_drt.translator import DagsterDrtTranslator

        class MyTranslator(DagsterDrtTranslator):
            def get_group_name(self, sync_config):
                return "custom_group"

        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            specs = build_drt_asset_specs(
                project_dir=project,
                dagster_drt_translator=MyTranslator(),
            )
        assert "drt" in specs[0].kinds
        assert "rest_api" in specs[0].kinds


# ===================================================================
# DagsterDrtResource — integration tests with mocked run_sync
# ===================================================================


@dataclass
class _FakeSyncResult:
    """Minimal SyncResult stand-in for testing."""

    rows_extracted: int = 10
    success: int = 10
    failed: int = 0
    skipped: int = 0
    interrupted: bool = False
    errors: list[str] = field(default_factory=list)
    row_errors: list = field(default_factory=list)
    duration_seconds: float | None = 1.23
    cursor_value_used: str | None = None

    @property
    def total(self) -> int:
        return self.success + self.failed + self.skipped


def _make_mock_context(
    assets_def: AssetsDefinition,
    selected_keys: set[AssetKey] | None = None,
) -> MagicMock:
    """Create a mock AssetExecutionContext for resource tests."""
    ctx = MagicMock(spec=AssetExecutionContext)
    ctx.assets_def = assets_def
    ctx.selected_asset_keys = selected_keys or assets_def.keys
    ctx.log = MagicMock()
    return ctx


# Patch targets for lazy imports inside DagsterDrtResource.run().
_P_LOAD_PROJECT = "drt.config.parser.load_project"
_P_LOAD_PROFILE = "drt.config.credentials.load_profile"
_P_GET_SOURCE = "drt.cli.main._get_source"
_P_GET_DEST = "drt.cli.main._get_destination"
_P_RUN_SYNC = "drt.engine.sync.run_sync"
_P_BUILD_STATE_BUNDLE = "drt.state.factory.build_state_bundle"
_P_LOAD_SYNCS = "drt.config.parser.load_syncs"


class TestDagsterDrtResourceRun:
    def test_run_yields_materialize_result(self, tmp_path: Path) -> None:
        """Resource.run() should yield MaterializeResult per sync."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult(success=42, failed=1)

            iterator = resource.run(context=ctx)
            results = list(iterator)

        from dagster_drt.event_iterator import DrtEventIterator

        assert isinstance(iterator, DrtEventIterator)
        assert len(results) == 1
        assert isinstance(results[0], MaterializeResult)
        assert results[0].metadata["rows_synced"].value == 42
        assert results[0].metadata["rows_failed"].value == 1

    def test_run_wires_state_persisting_observer(self, tmp_path: Path) -> None:
        """Regression test: run_sync() must receive an observer that actually
        persists state — passing state_manager= alone gets cursor reads but
        no post-run save (engine/sync.py defaults to NullObserver otherwise).
        Caught in review: build_state_bundle() picked the right backend, but
        nothing wired it into an observer, so nothing was ever saved through
        either backend."""
        from drt.engine.observer import CompositeObserver, StatePersistingObserver

        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE) as mock_bundle,
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult(success=1)
            fake_state_store = mock_bundle.return_value.state

            list(resource.run(context=ctx))

        observer = mock_run.call_args.kwargs["observer"]
        assert isinstance(observer, CompositeObserver)
        state_observers = [o for o in observer._observers if isinstance(o, StatePersistingObserver)]
        assert len(state_observers) == 1
        assert state_observers[0]._state_manager is fake_state_store

    def test_run_wires_history_manager(self, tmp_path: Path) -> None:
        """Regression test (#980): run_sync() must receive history_manager=,
        or a Dagster-triggered sync's execution history stays empty on every
        state.backend — run_sync() only appends history when history_manager
        is passed (engine/sync.py). Found while fixing the identical gap in
        drt.integrations._runner.run_drt_sync() (#976); out of scope there
        since it's a separately-versioned package."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE) as mock_bundle,
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult(success=1)
            fake_history_store = mock_bundle.return_value.history

            list(resource.run(context=ctx))

        assert mock_run.call_args.kwargs["history_manager"] is fake_history_store
        assert (
            mock_run.call_args.kwargs["history_retention_days"]
            is mock_proj.return_value.history.retention_days
        )

    def test_run_wires_idempotency_ledger_and_audit_trail(self, tmp_path: Path) -> None:
        """Regression test (#1118): run_sync() must receive
        idempotency_ledger=/audit_trail=/audit_fields=/audit_retain_days=,
        or a Dagster-triggered sync silently gets neither feature even when
        the project has state.idempotency: true / state.audit_trail.enabled:
        true — same class of gap #980 found and fixed for history_manager."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE) as mock_bundle,
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_proj.return_value.state.audit_trail.fields = ["id"]
            mock_proj.return_value.state.audit_trail.retain_days = 30
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult(success=1)
            fake_ledger = mock_bundle.return_value.ledger
            fake_audit_trail = mock_bundle.return_value.audit_trail

            list(resource.run(context=ctx))

        assert mock_run.call_args.kwargs["idempotency_ledger"] is fake_ledger
        assert mock_run.call_args.kwargs["audit_trail"] is fake_audit_trail
        assert mock_run.call_args.kwargs["audit_fields"] == ["id"]
        assert mock_run.call_args.kwargs["audit_retain_days"] == 30

    def test_run_honors_history_disabled(self, tmp_path: Path) -> None:
        """Regression test: history.enabled: false must actually suppress
        history persistence, not just default retention. Caught in Codex
        review on #981: the first version of this fix passed
        history_manager=bundle.history unconditionally, ignoring the
        documented opt-out — run_sync() appends history for every non-dry
        run whenever the manager is non-None, so a project explicitly
        disabling history would still get it recorded. Matches the CLI's
        own `history_mgr = state_bundle.history if history_cfg.enabled else
        None` (drt/cli/commands/run.py:758)."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_proj.return_value.history.enabled = False
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult(success=1)

            list(resource.run(context=ctx))

        assert mock_run.call_args.kwargs["history_manager"] is None

    def test_run_subset_execution(self, tmp_path: Path) -> None:
        """Resource.run() should only execute syncs for selected asset keys."""
        project = _setup_project(tmp_path, TWO_SYNCS)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        # Only select asset "a", not "b".
        ctx = _make_mock_context(my_syncs, selected_keys={AssetKey("drt_a")})
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_a = MagicMock()
            mock_a.name = "a"
            mock_a.sync.dlq = None
            mock_b = MagicMock()
            mock_b.name = "b"
            mock_b.sync.dlq = None
            mock_load_syncs.return_value = [mock_a, mock_b]
            mock_run.return_value = _FakeSyncResult()

            results = list(resource.run(context=ctx))

        assert len(results) == 1
        assert results[0].asset_key == AssetKey("drt_a")
        # run_sync should only be called once (for "a", not "b")
        mock_run.assert_called_once()

    def test_run_dry_run_override(self, tmp_path: Path) -> None:
        """dry_run parameter passed to run() should override resource default."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project), dry_run=False)

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult()

            list(resource.run(context=ctx, dry_run=True))

        # Verify dry_run=True was passed to run_sync
        call_kwargs = mock_run.call_args
        assert call_kwargs.kwargs.get("dry_run", call_kwargs.args[5]) is True

    def test_run_passes_owner_opt_ins_to_shared_runner(self, tmp_path: Path) -> None:
        """Hook/AI permissions are resource code, never sync configuration."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(
            project_dir=str(project), allow_hooks=True, allow_ai_execution=True
        )

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult()

            list(resource.run(context=ctx))

        assert mock_run.call_args.kwargs["allow_hooks"] is True
        assert mock_run.call_args.kwargs["allow_ai_execution"] is True

    def test_run_executes_project_hooks_once_for_one_resource_invocation(
        self, tmp_path: Path
    ) -> None:
        """A multi-asset Dagster call has one project-hook lifecycle."""
        project = _setup_project(tmp_path, TWO_SYNCS)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(
            my_syncs,
            selected_keys={AssetKey("drt_a"), AssetKey("drt_b")},
        )
        resource = DagsterDrtResource(project_dir=str(project), allow_hooks=True)

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
            patch("drt.engine.invocation.InvocationHookService") as mock_hooks,
        ):
            mock_proj.return_value = MagicMock(
                profile="local",
                on_run_start=[object()],
                on_run_end=[object()],
            )
            mock_a = MagicMock(name="a")
            mock_a.name = "a"
            mock_a.sync.dlq = None
            mock_b = MagicMock(name="b")
            mock_b.name = "b"
            mock_b.sync.dlq = None
            mock_load_syncs.return_value = [mock_a, mock_b]
            mock_run.return_value = _FakeSyncResult(success=1)

            list(resource.run(context=ctx))

        mock_hooks.return_value.start.assert_called_once_with()
        mock_hooks.return_value.end.assert_called_once()
        assert mock_run.call_count == 2
        assert all(
            call.kwargs["allow_project_run_hooks"] is True for call in mock_run.call_args_list
        )

    @pytest.mark.parametrize("cancelled", [False, True])
    def test_run_reports_interruption_to_project_end_hook(
        self, tmp_path: Path, cancelled: bool
    ) -> None:
        """Result interruption and Dagster cancellation both reach on_run_end."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project), allow_hooks=True)

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
            patch("drt.engine.invocation.InvocationHookService") as mock_hooks,
        ):
            mock_proj.return_value = MagicMock(
                profile="local", on_run_start=[object()], on_run_end=[object()]
            )
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            if cancelled:
                from dagster import DagsterExecutionInterruptedError

                mock_run.side_effect = DagsterExecutionInterruptedError()
            else:
                mock_run.return_value = _FakeSyncResult(interrupted=True)

            if cancelled:
                from dagster import DagsterExecutionInterruptedError

                with pytest.raises(DagsterExecutionInterruptedError):
                    list(resource.run(context=ctx))
            else:
                list(resource.run(context=ctx))

        assert mock_hooks.return_value.end.call_args.kwargs["interrupted"] is True

    def test_run_passes_failed_sync_metadata_to_project_end_hook(self, tmp_path: Path) -> None:
        """A raised sync still reports rows delivered before the failure."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project), allow_hooks=True)
        failure = RuntimeError("observer failed after delivery")
        failure._drt_sync_failure = {"rows_synced": 7, "rows_skipped": 2}

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
            patch("drt.engine.invocation.InvocationHookService") as mock_hooks,
        ):
            mock_proj.return_value = MagicMock(
                profile="local", on_run_start=[object()], on_run_end=[object()]
            )
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.side_effect = failure

            with pytest.raises(RuntimeError, match="observer failed"):
                list(resource.run(context=ctx))

        end_call = mock_hooks.return_value.end.call_args
        assert end_call is not None
        assert end_call.args[0] == [{"rows_synced": 7, "rows_skipped": 2}]
        assert end_call.kwargs["invocation_completed"] is False

    def test_run_missing_sync_warns(self, tmp_path: Path) -> None:
        """Resource.run() should warn when sync not found for an asset key."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            # Return empty sync list — sync won't be found.
            mock_load_syncs.return_value = []

            results = list(resource.run(context=ctx))

        assert len(results) == 0
        ctx.log.warning.assert_called()

    def test_run_auto_resolve_project_dir(self, tmp_path: Path) -> None:
        """Resource should auto-resolve project_dir from asset metadata."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        # No project_dir set on resource — should auto-resolve from metadata.
        resource = DagsterDrtResource()

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult()

            results = list(resource.run(context=ctx))

        assert len(results) == 1

    def test_run_no_project_dir_raises(self, tmp_path: Path) -> None:
        """Resource should raise if project_dir can't be resolved."""
        from dagster_drt.resource import DagsterDrtResource

        resource = DagsterDrtResource()

        # Mock a context with no metadata.
        ctx = MagicMock()
        ctx.assets_def.specs_by_key = {AssetKey("x"): AssetSpec(key=AssetKey("x"))}
        ctx.selected_asset_keys = {AssetKey("x")}

        with pytest.raises(ValueError, match="project_dir must be set"):
            list(resource.run(context=ctx))

    def test_run_includes_rows_extracted(self, tmp_path: Path) -> None:
        """MaterializeResult should include rows_extracted for skip detection."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult(
                rows_extracted=100,
                success=95,
                failed=5,
            )

            results = list(resource.run(context=ctx))

        assert results[0].metadata["rows_extracted"].value == 100
        assert results[0].metadata["rows_synced"].value == 95
        assert results[0].metadata["duration_seconds"].value is not None

    def test_run_passes_watermark_storage(self, tmp_path: Path) -> None:
        """Resource.run() should pass watermark_storage to run_sync."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context)

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
            patch("drt.cli.main._get_watermark_storage") as mock_wm,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult()
            mock_wm.return_value = MagicMock()

            list(resource.run(context=ctx))

        call_kwargs = mock_run.call_args
        assert "watermark_storage" in call_kwargs.kwargs

    def test_fetch_row_count_requeries_source_for_asset_context(self, tmp_path: Path) -> None:
        """fetch_row_count() must independently re-run the source model."""
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context).fetch_row_count()

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE) as mock_get_source,
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
            patch("drt.config.query_tags.new_run_id", return_value="rowcount123"),
        ):
            from drt.config.base import QueryTaggingConfig

            mock_proj.return_value = MagicMock(
                profile="local",
                query_tagging=QueryTaggingConfig(extra={"team": "growth"}),
            )
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.model = "SELECT * FROM source_users"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult(success=99)
            mock_get_source.return_value.extract.return_value = iter(
                [{"id": 1}, {"id": 2}, {"id": 3}]
            )

            results = list(resource.run(context=ctx).fetch_row_count())

        assert results[0].metadata["dagster/row_count"] == 3
        assert results[0].metadata["rows_synced"].value == 99
        mock_get_source.return_value.extract.assert_called_once_with(
            "/* drt app=drt sync=test_sync run_id=rowcount123 team=growth */\n"
            "SELECT * FROM source_users",
            mock_get_source.call_args.args[0],
            query_tags={
                "app": "drt",
                "sync": "test_sync",
                "run_id": "rowcount123",
                "team": "growth",
            },
        )

    def test_fetch_row_count_uses_sync_cursor_for_incremental_model(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.assets import drt_assets
        from dagster_drt.resource import DagsterDrtResource

        @drt_assets(project_dir=project)
        def my_syncs(context, drt: DagsterDrtResource):
            yield from drt.run(context=context).fetch_row_count()

        ctx = _make_mock_context(my_syncs)
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE) as mock_get_source,
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.model = "SELECT * FROM source_users WHERE updated_at > '{{ cursor_value }}'"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult(cursor_value_used="2026-08-01T00:00:00Z")
            mock_get_source.return_value.extract.return_value = iter([{"id": 1}, {"id": 2}])

            results = list(resource.run(context=ctx).fetch_row_count())

        assert results[0].metadata["dagster/row_count"] == 2
        row_count_query = mock_get_source.return_value.extract.call_args.args[0]
        assert "updated_at > '2026-08-01T00:00:00Z'" in row_count_query

    def test_run_from_op_context_yields_asset_materialization(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.resource import DagsterDrtResource

        context = build_op_context()
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE) as mock_get_source,
            patch(_P_GET_DEST),
            patch(_P_RUN_SYNC) as mock_run,
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS) as mock_load_syncs,
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            mock_sync = MagicMock()
            mock_sync.name = "test_sync"
            mock_sync.model = "SELECT * FROM source_users"
            mock_sync.description = ""
            mock_sync.destination.type = "rest_api"
            mock_sync.sync.dlq = None
            mock_load_syncs.return_value = [mock_sync]
            mock_run.return_value = _FakeSyncResult(success=50)
            mock_get_source.return_value.extract.return_value = iter([{"id": 1}, {"id": 2}])

            results = list(
                resource.run(
                    context=context,
                    sync_names=["test_sync"],
                ).fetch_row_count()
            )

        assert len(results) == 1
        assert isinstance(results[0], AssetMaterialization)
        assert results[0].asset_key == AssetKey("drt_test_sync")
        assert results[0].metadata["dagster/row_count"] == 2
        assert results[0].metadata["rows_synced"].value == 50

    def test_run_from_op_context_requires_sync_names(self, tmp_path: Path) -> None:
        project = _setup_project(tmp_path)
        from dagster_drt.resource import DagsterDrtResource

        context = build_op_context()
        resource = DagsterDrtResource(project_dir=str(project))

        with (
            patch(_P_LOAD_PROJECT) as mock_proj,
            patch(_P_LOAD_PROFILE),
            patch(_P_GET_SOURCE),
            patch(_P_BUILD_STATE_BUNDLE),
            patch(_P_LOAD_SYNCS, return_value=[]),
        ):
            mock_proj.return_value = MagicMock(profile="local", on_run_start=[], on_run_end=[])
            with pytest.raises(ValueError, match="sync_names is required"):
                list(resource.run(context=context))


# ===================================================================
# Public exports
# ===================================================================


def test_public_exports() -> None:
    import dagster_drt

    assert hasattr(dagster_drt, "drt_assets")
    assert hasattr(dagster_drt, "drt_assets_legacy")
    assert hasattr(dagster_drt, "DrtConfig")
    assert hasattr(dagster_drt, "DrtEventIterator")
    assert hasattr(dagster_drt, "DrtSyncComponent")
    assert hasattr(dagster_drt, "DagsterDrtTranslator")
    assert hasattr(dagster_drt, "DrtTranslatorData")
    assert hasattr(dagster_drt, "DagsterDrtResource")
    assert hasattr(dagster_drt, "build_drt_asset_specs")


def test_resource_approvals_cannot_come_from_run_config() -> None:
    """The launchpad YAML must never be able to approve hooks or paid AI."""
    from dagster import DagsterInvalidConfigError, asset, materialize
    from dagster_drt import DagsterDrtResource

    seen: list[tuple[bool, bool]] = []

    @asset
    def probe(drt: DagsterDrtResource) -> None:
        seen.append((drt._allow_hooks, drt._allow_ai_execution))

    for name in ("allow_hooks", "allow_ai_execution"):
        with pytest.raises(DagsterInvalidConfigError):
            materialize(
                [probe],
                resources={"drt": DagsterDrtResource()},
                run_config={"resources": {"drt": {"config": {name: True}}}},
            )
    override = {"resources": {"drt": {"config": {"dry_run": True}}}}
    materialize([probe], resources={"drt": DagsterDrtResource()}, run_config=override)
    approved = DagsterDrtResource(allow_hooks=True, allow_ai_execution=True)
    materialize([probe], resources={"drt": approved}, run_config=override)

    assert seen == [(False, False), (True, True)]


def test_run_config_cannot_move_approvals_to_another_project(monkeypatch) -> None:
    from dagster import EnvVar, asset, materialize
    from dagster_drt.resource import DagsterDrtResource

    seen: list[str] = []

    @asset
    def probe(drt: DagsterDrtResource) -> None:
        seen.append(drt.project_dir)

    def override(path: str) -> dict:
        return {"resources": {"drt": {"config": {"project_dir": path}}}}

    for approval in ("allow_hooks", "allow_ai_execution"):
        approved = DagsterDrtResource(project_dir="owner", **{approval: True})
        failed = materialize(
            [probe],
            resources={"drt": approved},
            run_config=override("elsewhere"),
            raise_on_error=False,
        )
        assert not failed.success
    assert seen == []

    # Without approvals the override keeps working.
    materialize(
        [probe],
        resources={"drt": DagsterDrtResource(project_dir="owner")},
        run_config=override("elsewhere"),
    )
    # An EnvVar declared in code is not a change.
    monkeypatch.setenv("DRT_TEST_PROJECT", "from-env")
    materialize(
        [probe],
        resources={
            "drt": DagsterDrtResource(project_dir=EnvVar("DRT_TEST_PROJECT"), allow_hooks=True)
        },
    )
    assert seen == ["elsewhere", "from-env"]
