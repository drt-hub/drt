# DuckDB source: local Parquet, with an S3 boundary

The runnable [DuckDB Parquet example](../../examples/duckdb_parquet_to_file/)
uses DuckDB as drt's source and a local JSONL file as its destination. It is
synthetic and offline: the seed script creates three rows, DuckDB writes a
local Parquet file, and drt reads it with `read_parquet`.

## Local run

```bash
cd examples/duckdb_parquet_to_file
pip install 'drt-core[duckdb]'
mkdir -p .demo-home/.drt
cp profiles.yml.example .demo-home/.drt/profiles.yml
python seed.py
env HOME="$PWD/.demo-home" drt validate
env HOME="$PWD/.demo-home" drt run
```

The source profile points at a local DuckDB file:

```yaml
local:
  type: duckdb
  database: ./data/source.duckdb
```

The model is ordinary DuckDB SQL. The `parquet_path` var defaults to the local
file created by `seed.py`:

```yaml
model: |
  SELECT event_id, customer_email, event_name, revenue
  FROM read_parquet('{{ var("parquet_path") }}')
  ORDER BY event_id
```

## Optional AI step

The example includes an opt-in AI config that classifies the same rows before
writing a second local JSONL file. It is not loaded by default, so the normal
run stays offline. To enable it, install the AI extra and validate the copied
config:

```bash
pip install 'drt-core[duckdb,ai]'
cp syncs/optional_ai_enrich_events.yml.example syncs/ai_enrich_events.yml
env HOME="$PWD/.demo-home" drt validate
```

Validation makes no provider request. Running `drt run --select ai_enrich_events`
does make a real model request and may incur charges; set
`ANTHROPIC_API_KEY` only when you intend to do that.

## What was verified locally

The check used the installed real DuckDB 1.5.1, synthetic rows, a synthetic S3
bucket name, and synthetic credential values. It did not contact an API, cloud
bucket, or credential provider:

- DuckDB wrote a synthetic Parquet file with `COPY ... TO ... (FORMAT PARQUET)`.
- DuckDB read it with `SELECT * FROM read_parquet(...)`.
- `drt.sources.duckdb.DuckDBSource` executed the same `read_parquet` query and
  returned the rows as drt records.
- `duckdb.connect('s3://synthetic-bucket/events.duckdb')` did not open an S3
  database; it resolved to a local filename under the working directory.
- `LOAD httpfs` was not available in the offline installation. DuckDB reported
  that the local extension file was missing. Attempts to set `s3_region`,
  `s3_access_key_id`, and `s3_secret_access_key` then tried to auto-install
  `httpfs`, so no S3 setting was claimed as verified here.

## S3 is not supported by drt's DuckDB source today

An S3 object path is **not** a supported drt source configuration today. The
DuckDB profile has only `database` and `fetch_size`; the source implementation
opens one DuckDB connection and executes the model SQL. It does not load
`httpfs`, install extensions, set S3 options, or resolve credentials. The
`s3` extra in `pyproject.toml` is for drt's S3 destination and does not change
the DuckDB source.

DuckDB may be able to read an S3 Parquet path in an independently configured
DuckDB session, for example `read_parquet('s3://bucket/key.parquet')`, but that
is not an end-to-end drt capability. The example therefore does not promise an
S3 command or add credential handling. Keep `parquet_path` local until this
boundary changes.

### Proposed follow-up

Add an explicit, opt-in DuckDB source capability rather than inferring remote
behavior from a URI:

1. Let the DuckDB profile declare required extensions and credential *references*
   (environment/secret-provider names, never raw credentials in YAML).
2. Have the source open the connection, load an already-installed `httpfs`, and
   configure the S3 session before running the model query. Only then document
   `read_parquet('s3://...')` as supported; `database: s3://...` should remain a
   separate, explicitly designed feature.
3. Prove it with an offline S3-compatible emulator smoke test covering extension
   setup, credential resolution, Parquet reads, and failure messages. Add a
   local-only example mode for that test so documentation never needs a live
   bucket.

The current example is intentionally limited to the verified local path.
