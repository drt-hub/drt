# ADR 0035 — DuckDB source: Parquet on S3 via httpfs

- **Status:** Proposed
- **Date:** 2027-01-01
- **Relates to:** [ADR 0007](0007-protocol-stability-policy.md) (frozen
  source Protocol), [ADR 0026](0026-duckdb-and-motherduck-destination.md)
  (DuckDB profile and optional extra), and [ADR 0031](0031-delta-iceberg-athena-writers.md)
  (lakehouse source evidence and offline behavior).

This is a design-only ADR. It does not add configuration, dependencies, code,
or tests.

## Context and verified current behavior

Today [`DuckDBSource`](../../drt/sources/duckdb.py) imports the optional
`duckdb` package, calls `duckdb.connect(config.database)`, executes the model
SQL unchanged, and streams rows with `fetchmany(config.fetch_size)`. It does
not install or load extensions, create DuckDB secrets, resolve AWS credentials,
or special-case `s3://` paths. `test_connection()` only opens the configured
database and runs `SELECT 1`.

[`DuckDBProfile`](../../drt/config/profiles.py) currently has exactly two
configurable values beyond `type`: `database`, default `:memory:`, and
`fetch_size`, default `10000`. The profile loader and dumper in
[`credentials.py`](../../drt/config/credentials.py) preserve those defaults. A
model can already contain arbitrary DuckDB SQL, so the first S3 design should
use DuckDB's native table function:

```sql
SELECT id, email
FROM read_parquet('s3://analytics-prod/users/*.parquet')
WHERE active
```

No new `path`, table, or catalog field is needed in the profile. This keeps the
source's existing contract and permits one query to read one file, a glob, or
several Parquet relations.

The repository's existing credential conventions are:

- `resolve_env()` resolves explicit value, OS environment variable,
  project-local `.drt/secrets.toml`, then a registered secret-provider URI.
- `resolve_env_dict()` maps keys ending in `_ENV` to environment values. The
  Delta Lake and Iceberg sources use this for library-specific storage/catalog
  options.
- The S3 destination and S3 state backend use `aws_profile`, `region`,
  `endpoint_url`, and `*_env` names to construct a boto3 session. Their
  documented default is boto3's standard credential chain.
- `profiles.yml` lives outside the project by default and is written with
  owner-only permissions, but the repository still treats literal credentials
  there as unsafe and prefers references.

DuckDB documents `httpfs` as the extension that reads S3-compatible objects and
supports Parquet globbing. Its `credential_chain` provider, supplied by the
DuckDB `aws` extension, reads the AWS SDK default chain, including environment
variables, shared AWS config/credentials, SSO, `credential_process`, web
identity, container credentials, and instance metadata. Named profiles can be
selected with `PROFILE`. DuckDB temporary secrets are held in the connection;
persistent secrets are a separate feature and are stored under
`~/.duckdb/stored_secrets`.

Evidence: [DuckDB httpfs](https://duckdb.org/docs/current/core_extensions/httpfs/overview),
[DuckDB AWS extension](https://duckdb.org/docs/current/core_extensions/aws),
[DuckDB Secrets Manager](https://duckdb.org/docs/stable/configuration/secrets_manager),
and [DuckDB extension installation](https://duckdb.org/docs/extensions/working_with_extensions).

## Decision

Add optional S3 settings to the existing `DuckDBProfile`. The profile remains a
DuckDB database connection; S3 is enabled by the presence of the `s3` block or
by a query that references `s3://`. The proposed shape is:

```yaml
s3_parquet:
  type: duckdb
  database: :memory:                 # default
  fetch_size: 10000                  # default
  s3:
    extension_policy: require_installed  # default
    region: null                     # let DuckDB/AWS resolve it
    aws_profile: null                # use AWS_PROFILE/default chain
    endpoint_url: null               # real AWS S3 by default
    url_style: vhost                 # vhost or path
    use_ssl: true                    # false for local HTTP MinIO
```

The exact profile keys and defaults are:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `database` | string | `:memory:` | Existing DuckDB database path/URI. |
| `fetch_size` | positive integer | `10000` | Existing result batch size. |
| `s3.extension_policy` | `require_installed` or `install_if_missing` | `require_installed` | Whether drt may download core extensions. |
| `s3.region` | string or null | `null` | Optional `REGION` override for the DuckDB secret. |
| `s3.aws_profile` | string or null | `null` | Optional named AWS profile, passed as `PROFILE`; otherwise use the default chain and `AWS_PROFILE`. |
| `s3.endpoint_url` | URL or null | `null` | Optional S3-compatible endpoint. Null means AWS S3. |
| `s3.url_style` | `vhost` or `path` | `vhost` | DuckDB `URL_STYLE`; MinIO normally uses `path`. |
| `s3.use_ssl` | boolean | `true` | DuckDB `USE_SSL`; set false only for an explicitly configured local/non-TLS endpoint. |

There are deliberately no `access_key`, `secret_key`, `session_token`,
`*_env`, or secret-provider URI fields in this first profile shape. AWS
credentials are supplied to DuckDB by its credential chain, not copied through
drt's YAML or interpolated into SQL. `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_PROFILE`, shared AWS files,
SSO, web identity, container credentials, and instance metadata therefore keep
their normal AWS/DuckDB precedence. `aws_profile` is a non-secret selector and
overrides the default profile selection when present. `region` may be set in
YAML because it is routing/configuration metadata, not a credential.

For each DuckDB connection that may execute an S3 query, the source should:

1. Load `httpfs` and `aws` according to `extension_policy`.
2. Create one temporary, connection-scoped secret of type `s3` using
   `PROVIDER credential_chain`. With no `aws_profile`, use the AWS default
   chain. With a named profile, use DuckDB's documented profile form. Add only
   non-secret options (`REGION`, `ENDPOINT`, `URL_STYLE`, `USE_SSL`).
3. Execute the user's query, which uses `read_parquet('s3://...')`.
4. Close the connection in the existing `finally` path, discarding the
   temporary secret.

The implementation must never use `CREATE PERSISTENT SECRET`, write a
DuckDB-secret file, print `duckdb_secrets()`, or pass resolved credentials to
the model SQL. The temporary secret may be unscoped in the first release
because a source run owns one connection; scoping to the referenced bucket can
be considered later.

### Extension installation and offline behavior

`require_installed` is the default. It must only load already-installed
`httpfs` and `aws` extensions and must fail before running the model if either
cannot be loaded. It must not cause an extension download or rely on DuckDB's
query-time autoload. The error should name the missing extension and give the
operator's one-time setup command, for example `INSTALL httpfs; INSTALL aws;`.

`install_if_missing` is an explicit opt-in. It may install only the signed core
`httpfs` and `aws` extensions from DuckDB's default/core repository, then load
them. Its network access must be documented and its installation failure must
be surfaced as a source configuration error. No arbitrary repository URL is
accepted in the drt profile.

This default makes an air-gapped run deterministic and follows the repository's
existing concern that implicit extension downloads break offline execution.
The DuckDB Python minimum version must be raised, if necessary, to the first
version covered by real tests for both `httpfs` and `aws` secret support; the
current broad `duckdb>=0.10` extra is not evidence that every proposed feature
exists in every allowed version.

### Security and error handling

- Grant only the object permissions needed by the query: `s3:GetObject` for an
  exact file; add `s3:ListBucket` only when a glob or directory discovery needs
  it. The MinIO test credentials should be similarly scoped.
- Never log or persist access keys, secret keys, session tokens, signed URLs,
  `Authorization`, `X-Amz-*` query parameters, the generated `CREATE SECRET`
  statement, or the contents of a DuckDB secret.
- Wrap DuckDB and extension exceptions in a safe source error before they reach
  normal CLI/run-result rendering. Redact credential-shaped values and signed
  URL query strings, and do not include the raw model SQL. A diagnostic may
  retain only the connector, stage, exception category, sanitized endpoint
  host, and a non-secret remediation hint.
- Treat endpoint URL, bucket/key names, and AWS profile names as potentially
  sensitive operational metadata. They may appear only where existing CLI
  output requires a connector identity, and must be stripped from generic
  error text unless the safe-output policy explicitly permits them.
- Do not use `resolve_env_dict()` to accept `AWS_SECRET_ACCESS_KEY` values from
  YAML. That helper remains appropriate for Delta Lake/Iceberg's existing
  library contracts, but DuckDB S3 should use the AWS credential chain so drt
  does not create a second, divergent secret precedence model.

## Test boundary

### Testable locally

- Profile load/dump, defaults, invalid enum values, endpoint parsing, and the
  `require_installed`/`install_if_missing` decision without network access.
- A local Parquet file through the existing DuckDB source path, proving that
  ordinary local reads remain unchanged.
- A MinIO container in the existing Docker-backed integration tier: create a
  bucket and Parquet objects, set standard AWS environment variables, configure
  `endpoint_url`, `url_style: path`, `use_ssl: false`, and verify exact-file
  reads, globs, multiple files, row streaming, and access-denied behavior.
- Assert that the generated secret is temporary, no persistent-secret file is
  created, and captured logs/errors contain neither credential values nor the
  raw `CREATE SECRET` SQL. Skip the container tests when Docker is unavailable,
  consistent with `local_sql_smoke`.

### Requires real AWS

- Private-bucket reads against AWS S3, region/virtual-hosted addressing, and
  IAM policy behavior for `GetObject` versus `ListBucket`.
- Each credential-chain source that drt claims to support in documentation:
  shared profile files, AWS SSO cache, `credential_process`, web identity/IRSA,
  ECS/EKS container credentials, and instance metadata. MinIO cannot prove
  those AWS SDK behaviors or AWS signing semantics.
- Expiring/refreshable role credentials, cross-account access, KMS-encrypted
  objects, requester-pays buckets, and AWS network/proxy behavior. These should
  be separate opt-in smoke tests, not part of ordinary local CI.

## Open questions and recommendations

| Question | Recommendation |
|---|---|
| Should the profile name a Parquet path? | No. Keep the path in model SQL so one source can query files, globs, and joins without duplicating the source protocol. |
| Should drt support explicit access-key fields or `*_env` aliases? | No for the first release. Use DuckDB's AWS default chain and standard AWS environment variables; add an additive explicit-secret capability only if a concrete deployment cannot use the chain. |
| Should `httpfs` alone be enough? | No. Load `httpfs` for S3 I/O and `aws` for `credential_chain`; test both at the selected DuckDB version. |
| Should missing extensions auto-download? | No by default. Require preinstallation; make downloads an explicit `install_if_missing` opt-in from the signed core repository. |
| Should S3-compatible endpoints be supported? | Yes, narrowly, with `endpoint_url`, `url_style`, and `use_ssl`; MinIO is the local compatibility target. Do not promise universal S3 compatibility. |
| Should secrets be persisted or shared across queries? | No. Use a temporary per-connection secret and close the connection after extraction. |
| What DuckDB version should be supported? | Raise the existing extra's lower bound to the first tested release that supports temporary S3 `credential_chain` secrets and both extensions; document the tested version range. |
| Should `drt test` make an S3 data request? | Keep the existing lightweight connection test as `SELECT 1` unless an explicit future probe option is added. A real object read has cost, IAM, and data-access side effects. |
