# Delta Lake and Iceberg destinations

The first slice of [ADR 0031](../adr/0031-delta-iceberg-athena-writers.md)
adds the configuration and Arrow conversion seam for direct Delta Lake and
Iceberg destinations. It does not write tables yet. `drt run` fails closed
with `writer not implemented yet` before importing a table library or touching
a target table; the Delta and Iceberg writers are follow-up implementation
PRs.

Both destination types require an explicit low-level `mode`:

```yaml
destination:
  type: deltalake
  location: ./data/activation/users
  mode: merge
  upsert_key: [user_id]
  schema_mode: fail
```

```yaml
destination:
  type: iceberg
  table: activation.users
  catalog_name: local
  catalog_uri: sqlite:////tmp/iceberg/catalog.db
  warehouse: file:///tmp/iceberg/warehouse
  mode: insert
```

Only `insert` and `merge` are accepted. `merge` requires a non-empty,
duplicate-free `upsert_key`. `replace`, `mirror`, managed-table options,
non-default match policies, `fill_empty`, sync hooks, and Athena execution are
rejected as not supported yet. Neither connector declares query, mode,
managed-table, hook, match-policy, fill-empty, or plan capabilities.

Install the optional dependency for the connector you configure:

```bash
pip install 'drt-core[deltalake]'
pip install 'drt-core[iceberg]'
```

Arrow batches use the union of columns appearing across the entire batch, with
missing values represented as nulls. Decimal values are not routed through
floating point, and a column cannot mix timezone-aware and naive datetimes.
These checks are shared by both future writers.
