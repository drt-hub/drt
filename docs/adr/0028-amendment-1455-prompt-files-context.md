# ADR 0028 Amendment — repository prompt files and static context

- **Status:** Proposed
- **Issue:** #1455, parts 1 and 2
- **Parent:** [ADR 0028 — AI enrichment step](0028-ai-enrichment-step.md)
- **Scope:** `prompt_file` and named static `context` blocks only

## Context

ADR 0028 currently accepts an inline Jinja prompt rendered from the post-mask
row. Issue #1455 asks for two repository-owned extensions:

1. a prompt template stored in a reviewed project file; and
2. small, named static material that is sent with every row request.

The extensions must preserve the existing AI boundary: masking happens before
prompt rendering, provider calls remain bounded by the existing row and token
guards, and prompt or context content must not leak into ordinary operational
surfaces.

The current checkout already has the related operator workflow and output
features shipped:

- `drt ai-preview` makes an explicit, bounded realtime preview (default five
  rows, hard maximum twenty), uses the normal preparation/masking and token
  preflight, and does not write a destination or durable run state;
- `drt ai-compare` compares explicit prompt-file versions through a CLI-only,
  no-delivery path; and
- `sync.ai.output_columns` maps validated top-level output-schema properties to
  dedicated destination columns, with `include_ai` controlling whether the
  nested `row.ai` object is also delivered.

This amendment is design-only. It records the proposed contract for parts 1 and
2 and does not authorize a new provider, destination, protocol, or lifecycle.

## Decision

### 1. `sync.ai.prompt_file`

Add the following scalar key beside `sync.ai.prompt`:

```yaml
sync:
  ai:
    # Existing provider, mode, and model settings remain unchanged.
    prompt_file: prompts/classify-customer.md
    output_schema:
      type: object
      properties:
        segment: {type: string}
      required: [segment]
      additionalProperties: false
```

Defaults and validation are exact:

- `prompt_file` defaults to unset (`null` at the model boundary), not to a
  conventional filename;
- exactly one of `prompt` or `prompt_file` is required;
- setting both is invalid, with no precedence rule;
- the existing inline `prompt` behavior and its default remain unchanged; and
- the file is a project-relative UTF-8 Jinja template rendered with only the
  post-mask `row` value and the existing sandboxed filters.

The preparation order remains:

```text
computed_fields → destination lookups → field_mappings → sync.mask
                 → prompt_file rendering → AI request
```

The file cannot read the filesystem, environment, project configuration,
secrets, destinations, or an unmasked row. It cannot include another file or
introduce a second template language.

### 2. Path and file safety

The path is resolved relative to the project root, never relative to the
current working directory or the directory containing the sync YAML. The
loader must reject:

- empty paths, NUL bytes, backslash separators, absolute paths, Windows drive
  paths, URI schemes, and `//` paths;
- `..` components, the project root itself, and any path that escapes the
  project root;
- environment-variable or Jinja markers in the path;
- symlinked files or symlinked directory components;
- non-regular files, unreadable files, empty files, binary/NUL-containing
  content, invalid UTF-8, and files larger than **1 MiB**; and
- invalid sandboxed Jinja syntax.

Reads must use a no-follow or directory-descriptor-safe operation where the
platform supports it, and must verify that the opened file did not change
during the read. A platform that cannot enforce the no-symlink boundary must
reject `prompt_file` rather than weaken the rule.

`drt validate` performs these checks and computes the file hash. The execution
boundary repeats the safe read and compares its descriptor with the validated
descriptor. A missing file, path change, content change, or unsafe read fails
closed before source/model spend; it is not a row-level AI failure.

### 3. `sync.ai.context`

Add an ordered list with an empty-list default:

```yaml
sync:
  ai:
    prompt: 'Classify this customer: {{ row | tojson_safe }}'
    context:
      - name: classification-rubric
        file: prompts/classification-rubric.md
      - name: product-taxonomy
        text: |
          Use only these categories: core, premium, enterprise.
```

The exact contract is:

- `context` defaults to `[]`;
- at most **32** blocks are accepted;
- every block requires a non-empty `name` of at most **256** characters;
- every block requires exactly one of `text` or `file`;
- inline `text` is literal static UTF-8 content, not Jinja, environment
  interpolation, or a remote resource reference;
- `file` uses the same project-relative path, no-traversal, no-symlink,
  regular-file, UTF-8, non-empty, and **1 MiB** size boundary as
  `prompt_file`; and
- names must be unique and list order is preserved.

Blocks are provider-neutral system/preamble content, followed by the rendered
row prompt. Block names are framing and diagnostic labels only; they are not
template variables and are not exposed as `context.<name>`.

Static context is not row data. `sync.mask` applies to rows only and does not
mask inline or file context. Operators must therefore treat context as
reviewed, potentially sensitive project input. Context text is never copied to
logs, plans, run results, alerts, DLQs, sidecars, or default traces.

### 4. Token limits and spend behavior

For every uncached row, the provider-faithful input-token estimate includes the
complete effective request:

```text
provider framing + ordered static context + rendered post-mask prompt
                  + output schema
```

The existing defaults remain unchanged: `max_rows: 1000`,
`max_input_tokens: 200000`, `max_output_tokens: 1024`, and
`skip_unchanged: false` for the row AI step. Static context is counted for
each uncached row even if a provider may offer prompt caching; a cache hit
continues to be excluded from model-spend guards. If a provider cannot
establish a safe estimate, the existing fail-closed policy applies.

This amendment does not add a context-specific budget, retrieval, remote fetch,
or token-estimation fallback. The existing compatibility-endpoint rule remains
in force: an explicit unsupported `max_input_tokens` setting is rejected, while
omitting it runs without that input-token guard.

### 5. Fingerprints and cache invalidation

There are two relevant fingerprint boundaries.

#### `state:modified` / sync fingerprint

The existing sync fingerprint continues to hash the raw sync YAML bytes and
referenced model bytes. When either new feature is configured, it additionally
hashes a content descriptor for its file dependencies:

```json
[
  {"kind": "prompt", "sha256": "<full-content-hash>"},
  {"name": "classification-rubric", "kind": "file",
   "path": "prompts/classification-rubric.md", "sha256": "<full-content-hash>"},
  {"name": "product-taxonomy", "kind": "text", "sha256": "<full-content-hash>"}
]
```

The descriptor list is ordered for context blocks. The raw YAML already makes
a path/name/order configuration change visible; the dependency descriptors
also make an unchanged sync YAML visible when a referenced file changes.
Unreadable or malformed dependencies use an unavailable marker and are still
reported by normal validation as actionable configuration errors.

Most importantly, existing users' fingerprints must not change when the new
keys are unset. For an existing sync with inline `prompt` and no `context`:

- `prompt_file` is not inserted as a null field into any canonical payload;
- `context` is not inserted as an empty list into any canonical payload;
- `_prompt_file_digest` remains absent rather than hashing an empty descriptor;
- the raw YAML/model fingerprint algorithm receives exactly the same inputs; and
- the AI request fingerprint remains byte-for-byte equivalent for the same
  rendered request and configuration.

#### `skip_unchanged` AI request fingerprint

When configured, the row cache fingerprint includes:

- the normalized prompt-file path and full SHA-256, when `prompt_file` is set;
- the ordered context descriptor list, including each block's name, kind, file
  path when applicable, and full SHA-256;
- the rendered post-mask prompt and effective provider system content; and
- the existing provider, model, output schema, output-token ceiling, prompt
  cache setting, and provider-specific request settings.

Consequently, changing prompt-file content or path, context content, context
file path, block name, or block order is a cache miss. No prompt/context raw
content is stored in the cache; only the validated output and safe fingerprint
metadata are eligible for the existing sidecar boundary.

### 6. Dry-run and review surfaces

`drt run --dry-run` and `--dry-run --diff` continue to make no generation call.
They may report only bounded metadata:

- whether the prompt source is `inline` or `file`;
- the normalized prompt-file path, byte size, and SHA-256;
- each context block's name, kind, byte size, path when applicable, and
  SHA-256;
- rendered-row count, token estimate, guard outcome, and cache hit/miss count;
  and
- a prompt-source/context fingerprint change in a diff.

They must not print prompt-file contents, context contents, rendered rows,
model output, credentials, or raw provider errors. The existing explicit local
verbose preview remains bounded and redacted; a static prompt file is not
dumped merely because verbose output was requested.

The shipped `drt ai-preview` and `drt ai-compare` surfaces reuse the same
prompt-file/context loading, masking, and token-preflight rules. They remain
explicit CLI-only workflows and do not become destination, state, cache,
history, or DLQ workflows through this amendment.

## Out of scope

Only issue #1455 parts 1 and 2 are covered here:

- **Part 3:** run-level or aggregate narrative output, including its snapshot,
  chunk/reduce, delivery, persistence, replay, and cache lifecycle, is out of
  scope.
- **Part 4:** expanded AI tracing/observability behavior is out of scope.

No configuration keys or implementation commitments for either part are made
by this proposal.

## Consequences

Prompt and context changes become reviewable repository dependencies without
adding remote prompt management or a dynamic retrieval pipeline. The safety
cost is that repository-owned static context can contain sensitive material
that row masking cannot remove; the contract makes that boundary explicit and
keeps the material out of ordinary artifacts. Static context also increases
uncached token consumption because the conservative guard counts it for every
row.

The compatibility requirement preserves existing cache and state-selection
behavior for users who do not opt into the new keys. Users who do opt in get
fail-closed file validation and deterministic invalidation when a prompt or
context dependency changes.

## Open questions for the owner

1. **Where should `prompt_file` and context `file` paths be based?**
   **Recommendation:** the project root only. It is stable across CLI,
   orchestrator, and documentation entry points; users can organize files
   beneath `prompts/` or another explicit subdirectory.

2. **Should symlinks be followed when their targets remain inside the project?**
   **Recommendation:** no. Reject symlink components and fail closed on
   platforms without a safe no-follow read, so a reviewed path cannot later
   resolve to an unreviewed file.

3. **Should context blocks support Jinja or `context.<name>` variables?**
   **Recommendation:** no. Keep them literal and ordered. Dynamic context is a
   separate retrieval capability with its own masking, token, privacy, and
   retry contract.

4. **Should `sync.mask` also transform static context?**
   **Recommendation:** no automatic masking. Static prose has no reliable
   field semantics; document it as operator-owned sensitive input and exclude
   it from default operational surfaces.

5. **Should the token guard discount static context when prompt caching is on?**
   **Recommendation:** no. Count the complete context for every uncached row;
   provider cache-hit behavior is not a portable or sufficiently reliable
   spend guarantee.

6. **Should file content appear in dry-run or verbose output?**
   **Recommendation:** no by default and never for static context. Keep only
   path, size, hash, and bounded rendered previews under the existing explicit
   local-preview rules.

7. **Should adding the new schema defaults alter existing fingerprints?**
   **Recommendation:** no. Treat unset `prompt_file` and unset `context` as
   absent, not as serialized `null`/`[]`, and add regression tests asserting
   the old fingerprint for an unchanged inline-prompt sync.
