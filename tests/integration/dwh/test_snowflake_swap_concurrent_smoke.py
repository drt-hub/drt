"""Live Snowflake proof for per-run swap shadows. Small on purpose: one table.

Fake cursors cannot show that ``SHOW TABLES`` finds the leftovers, or that two
interleaved runs keep their rows apart.
"""

from __future__ import annotations

import pytest

from drt.config.models import SyncOptions
from drt.destinations.snowflake import SnowflakeDestination

from .conftest import unique_table

pytestmark = pytest.mark.dwh_smoke

pytest.importorskip("snowflake.connector")

from .test_snowflake_runtime_guards_smoke import _drop, _env  # noqa: E402


def test_interleaved_swaps_and_leftover_shadows() -> None:
    with _env() as env:
        table = unique_table("DRT_SWAP")
        leftovers = [f"{table}__drt_swap_{n:016x}" for n in range(3)]
        config = env.config(table)
        options = SyncOptions(mode="replace", replace_strategy="swap")
        try:
            env.seed(table, range(1, 3))
            first, second = SnowflakeDestination(), SnowflakeDestination()
            first.load([{"id": 10, "v": "a"}], config, options)
            second.load([{"id": 20, "v": "b"}], config, options)
            first.load([{"id": 11, "v": "a"}], config, options)
            first.finalize_sync(config, options)
            assert env.ids(table) == [10, 11]
            second.finalize_sync(config, options)
            assert env.ids(table) == [20]

            cleaner = SnowflakeDestination()
            assert cleaner.list_orphan_swap_tables(config, table) == []
            for name in leftovers:
                env.run(f"CREATE TABLE {env.fq(name)} LIKE {env.fq(table)}")
            found = cleaner.list_orphan_swap_tables(config, table)
            assert sorted(n.split(".")[-1].lower() for n in found) == sorted(
                n.lower() for n in leftovers
            )
            with pytest.raises(RuntimeError, match="3 swap shadow tables already exist"):
                SnowflakeDestination().load([{"id": 30, "v": "c"}], config, options)
            assert cleaner.drop_orphan_swap_tables(config, found) == (found, [])
            assert cleaner.list_orphan_swap_tables(config, table) == []
        finally:
            _drop(env, table, *leftovers)
