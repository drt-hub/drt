# DuckDB AI lookups

This small project joins a local `segments` table into each customer row before
the AI prompt is rendered. The lookup query is read-only and runs once; the
join happens in memory. Validation and dry-run only need DuckDB and do not need
an AI API key.

```bash
pip install 'drt-core[duckdb]'
mkdir -p .demo-home/.drt
cp profiles.yml.example .demo-home/.drt/profiles.yml
python seed.py
env HOME="$PWD/.demo-home" drt validate
env HOME="$PWD/.demo-home" drt run --dry-run
```

The dry-run reads the source rows and lookup table, renders the prompts, and
does not generate model output or write the DuckDB destination. A real run
needs an OpenAI-compatible endpoint and the environment variable named by
`sync.ai.auth.api_key_env`; set those values before running without
`--dry-run`.
