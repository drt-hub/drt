# Owner-run `sync.ai` live smoke

`scripts/ai_live_smoke.py` is a manual, spend-bearing check against the real
Anthropic Messages API. It is intentionally not imported by pytest, invoked by
CI, or part of a Make target. No network call is made unless the owner runs it
with the explicit acknowledgement flag.

## Run

Install the optional provider and local DuckDB extras, export the key, then run
from the repository root:

```bash
uv pip install -e ".[ai,duckdb]"
read -rs ANTHROPIC_API_KEY && export ANTHROPIC_API_KEY   # paste, then Enter; stays out of shell history
python scripts/ai_live_smoke.py --yes-spend
```

The key is accepted only from `ANTHROPIC_API_KEY`; there is no key option. The
script prints the planned caps before starting, uses `claude-haiku-5-5` by
default, and permits a model override with `--model`. It creates synthetic rows
and disposable source/destination DuckDB files in a temporary directory, then
invokes the ordinary `drt run` path. The temporary directory is removed when
the command exits.

Every generated config sets `max_rows` (at most 4) and
`max_input_tokens` (at most 10,000); the planned source-row total is 16, below
the 50-row ceiling. The truncation case uses `max_output_tokens: 1`.

## Checks and reports

The run reports `PASS`, `FAIL`, or `INCONCLUSIVE` for:

- structured output under `row.ai` and in the DuckDB destination;
- the input-token guard before generation;
- `skip_unchanged` (zero new rows on the second run, one after a source change);
- output truncation to the DLQ rather than the destination;
- refusal handling (`INCONCLUSIVE` when the model does not refuse);
- invalid-key fatal authentication behavior;
- 429 behavior only when naturally observed (the script never provokes 429);
- absence of the API key and unique prompt/output canaries from captured logs,
  `run_results.json`, `.drt` state, and DLQ files.

Reports contain only drt/SDK versions, model, token-count estimates, caps, and
content-free evidence. They never contain prompts, model outputs, or the key.
By default they are written to `target/ai-live-smoke/`; use `--report-dir` to
choose another local directory.

The report's output-token field says when that value is not exported by the
current `drt run` artifact. The input figure is the provider-native
`count_tokens` estimate used by drt's spend guard, not a character estimate.
