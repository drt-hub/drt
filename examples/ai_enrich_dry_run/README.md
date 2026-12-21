# AI enrichment dry-run: DuckDB → JSONL

This example previews a row-level Anthropic enrichment from a local DuckDB
file. It is intentionally small so you can inspect the prompt shape and the
two spend guards before allowing a real model call. Each successful result has
a categorical `segment` and a short per-row `explanation` under the nested
`ai` object; this example writes that nested object to JSONL.

Install the DuckDB extra and stage the example-local profile:

```bash
pip install 'drt-core[duckdb,ai]'
mkdir -p .demo-home/.drt
cp profiles.yml.example .demo-home/.drt/profiles.yml
python seed.py
env HOME="$PWD/.demo-home" drt validate
```

The safe preview is:

```bash
env HOME="$PWD/.demo-home" drt run --dry-run --verbose
```

`drt run --dry-run` renders one prompt per eligible row, counts the rows, and
estimates input tokens **without calling the model or writing the destination**.
The Anthropic adapter uses Anthropic's token-counting endpoint for that
estimate, so install the AI extra and set `ANTHROPIC_API_KEY` for the preview.
No generation request is made by this command.

The sync sets `max_rows: 3` and `max_input_tokens: 1000`. Both are checked
before generation; a run fails closed if the eligible row count or estimated
input-token total exceeds its limit. Increase them deliberately for a larger
sample. `max_output_tokens` limits each structured response, but it is not a
substitute for the input guard.

Only after reviewing the preview should you run:

```bash
env HOME="$PWD/.demo-home" drt run
```

A real run calls Anthropic with **your own** `ANTHROPIC_API_KEY` and incurs
usage charges that cost you money through your Anthropic account. The
structured result is added under the reserved `ai` row namespace and written
to `output/enriched.jsonl`. The example does not attempt to create a run-level
summary: ADR 0028 defers that separate aggregation and delivery lifecycle.

The prompt is rendered from the post-mask row. This example has no mask, but
production prompts should mask sensitive fields before they reach a provider.
