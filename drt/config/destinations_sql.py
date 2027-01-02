"""SQL / warehouse destination configs (#721 split from models.py).

Postgres / MySQL / ClickHouse share :class:`BaseSqlDestinationConfig`;
Snowflake / Databricks / BigQuery / Elasticsearch stand alone. All are members
of the :data:`~drt.config.sync_options.DestinationConfig` union.
"""

from __future__ import annotations

import re
from typing import Literal

from pydantic import ConfigDict, Field, StrictBool, model_validator

from drt.config.base import (
    DescribableConfig,
    LookupConfig,
    RateLimitConfig,
    RetryConfig,
    SslConfig,
)

_DUCKDB_REMOTE_DATABASE = re.compile(
    r"^(?:md|motherduck):|^[A-Za-z][A-Za-z0-9+.-]*://", re.IGNORECASE
)
_DUCKDB_MEMORY_DATABASES = {"", ":memory:"}


class DuckDBDestinationConfig(DescribableConfig):
    """Local-file DuckDB destination configuration (ADR 0026).

    ``sync.mode: mirror`` uses this destination's keyed merge path and requires
    ``upsert_key``; unsupported mirror strategies and scopes are rejected by
    the enclosing sync config. A destination ``post_load`` hook is supported
    for a local file when it contains exactly one single statement.
    """

    _detail_is_public = True

    type: Literal["duckdb"]
    database: str
    table: str
    mode: Literal["insert", "merge"] = "insert"
    # Required for mode: merge and sync.mode: mirror.
    upsert_key: list[str] | None = None
    manage_table: StrictBool = False
    on_schema_change: Literal["fail", "ignore", "append_new_columns"] = "fail"

    @model_validator(mode="after")
    def _check_local_database(self) -> DuckDBDestinationConfig:
        if self.database != self.database.strip():
            raise ValueError(
                "DuckDB destination database must not have leading or trailing whitespace."
            )
        database = self.database.strip()
        if database in _DUCKDB_MEMORY_DATABASES:
            raise ValueError(
                "DuckDB destination requires a local file path; in-memory databases are not "
                "supported because each load opens a fresh connection."
            )
        if _DUCKDB_REMOTE_DATABASE.match(database) or database.casefold().startswith("file:"):
            raise ValueError(
                "DuckDB destination supports local file paths only; MotherDuck support "
                "lands after live verification (ADR 0026 PR 7)."
            )
        if len(self.table.split(".")) > 2:
            raise ValueError(
                "DuckDB destination.table must be a table or schema.table; "
                "catalog.schema.table is not supported."
            )
        if self.mode == "merge" and not self.upsert_key:
            raise ValueError("DuckDB destination mode 'merge' requires a non-empty upsert_key.")
        if self.upsert_key is not None and not self.upsert_key:
            raise ValueError("DuckDB destination upsert_key must contain at least one column.")
        return self

    def _describe_detail(self) -> str:
        return self.table


class SnowflakeDestinationConfig(DescribableConfig):
    _detail_is_public = True  # object identity only (#696) — safe for hosted docs
    type: Literal["snowflake"]

    account_env: str
    user_env: str
    # Auth: either a password or an RSA private key (#737). Key-pair is the
    # path for ``TYPE = SERVICE`` users — new Snowflake accounts enforce MFA
    # on password sign-ins, so programmatic identities should migrate to a
    # SERVICE user + key pair. ``private_key_env`` names an env var holding
    # the PEM (PKCS#8) private key *contents*; it takes precedence over
    # ``password_env`` when both are set.
    password_env: str | None = None
    private_key_env: str | None = None
    private_key_passphrase_env: str | None = None

    database: str
    # Use alias because BaseModel.schema() shadows a plain `schema` attribute
    # under mypy strict mode; YAML key stays `schema:`.
    schema_: str = Field(alias="schema")
    table: str

    warehouse: str

    mode: Literal["insert", "merge"] = "insert"

    upsert_key: list[str] | None = None

    # FK resolution against the destination (#316/#354 lookup pattern,
    # extended to Snowflake in #468). Also makes Snowflake queryable, so
    # `drt run --dry-run --diff` produces a true diff and `drt test`
    # validation queries run against the target table.
    lookups: dict[str, LookupConfig] | None = None

    # Layer 3 (#317): introspect INFORMATION_SCHEMA once per sync to wrap
    # VARIANT/OBJECT/ARRAY columns with PARSE_JSON (so dict/list values land as
    # proper semi-structured data, not a stringified repr). On by default; set
    # false for roles without read access to information_schema.
    introspect_schema: bool = True

    @model_validator(mode="after")
    def _check_auth(self) -> SnowflakeDestinationConfig:
        if not self.password_env and not self.private_key_env:
            raise ValueError(
                "snowflake destination needs private_key_env (key-pair auth, "
                "preferred) or password_env."
            )
        return self

    def _describe_detail(self) -> str:
        return f"{self.database}.{self.schema_}.{self.table}"


class BigQueryDestinationConfig(DescribableConfig):
    """BigQuery destination — write data back to BigQuery tables.

    Auth mirrors the BigQuery source: Application Default Credentials by
    default, or a service-account ``keyfile``. The principal needs
    ``bigquery.tables.updateData`` on the target (plus ``bigquery.tables.create``
    / ``bigquery.jobs.create`` for the merge-path temp table).
    """

    _detail_is_public = True  # object identity only (#696) — safe for hosted docs

    type: Literal["bigquery"]

    project: str
    dataset: str
    table: str
    location: str | None = None

    mode: Literal["insert", "merge"] = "insert"
    upsert_key: list[str] | None = None

    # Auth — same convention as the BigQuery source (sources/bigquery.py).
    method: Literal["application_default", "keyfile"] = "application_default"
    keyfile: str | None = None

    def _describe_detail(self) -> str:
        return f"{self.project}.{self.dataset}.{self.table}"


class DatabricksDestinationConfig(DescribableConfig):
    """Databricks Delta Lake destination — write data back to Databricks tables.

    Auth via the Databricks SQL Connector: a SQL warehouse HTTP path
    plus a personal access token (PAT). The token-bearing user needs
    USAGE on the catalog + schema and INSERT/MODIFY on the target
    table.
    """

    _detail_is_public = True  # object identity only (#696) — safe for hosted docs

    type: Literal["databricks"]

    # Workspace hostname (env-var resolved), e.g.
    # ``dbc-abc12345-1234.cloud.databricks.com``.
    host_env: str
    # SQL warehouse HTTP path (env-var resolved), e.g.
    # ``/sql/1.0/warehouses/abc123def456``.
    http_path_env: str
    # Databricks personal access token (env-var resolved). Starts with ``dapi``.
    token_env: str

    # Three-part name (Unity Catalog). For Hive Metastore deployments
    # use catalog="hive_metastore".
    catalog: str
    # Field alias because BaseModel.schema() shadows a plain `schema`
    # attribute under mypy strict mode; YAML key stays `schema:`.
    schema_: str = Field(alias="schema")
    table: str

    mode: Literal["insert", "merge"] = "insert"

    # Required for merge mode and for ``sync.mode: mirror``. Composite
    # keys supported (`upsert_key: [tenant_id, user_id]`).
    upsert_key: list[str] | None = None

    # Layer 3 (#317): introspect information_schema once per sync to wrap
    # STRUCT/MAP/ARRAY columns with from_json (and VARIANT with parse_json), so
    # dict/list values land as proper complex types, not a stringified repr. On
    # by default; set false for roles without read access to information_schema.
    introspect_schema: bool = True

    def _describe_detail(self) -> str:
        return f"{self.catalog}.{self.schema_}.{self.table}"


class ElasticsearchDestinationConfig(DescribableConfig):
    """Elasticsearch / OpenSearch destination — bulk-index records via the ``_bulk`` API."""

    _detail_is_public = True  # object identity only (#696) — safe for hosted docs

    type: Literal["elasticsearch"]
    url: str  # cluster base URL, e.g. https://localhost:9200
    index: str  # target index name
    # Row field whose value becomes the document _id. None → the cluster
    # auto-generates ids (only valid with op_type="index"/"create" where
    # create without an id always inserts).
    id_field: str | None = None
    # "index" upserts (replace-if-exists); "create" fails the row if the
    # _id already exists (409). OpenSearch shares the same API surface.
    op_type: Literal["index", "create"] = "index"
    # Auth — provide an API key (direct or env) OR HTTP Basic creds (env):
    api_key: str | None = None
    api_key_env: str | None = None
    username_env: str | None = None
    password_env: str | None = None
    # TLS verification. Set False for self-signed dev clusters (local
    # OpenSearch / Elasticsearch with the bundled cert).
    verify_tls: bool = True
    # Auto-id bulk writes are blind creates; ambiguous replay is opt-in.
    retry_creates: bool = False
    retry: RetryConfig | None = None  # destination-level override of sync.retry
    rate_limit: RateLimitConfig | None = None  # destination-level override of sync.rate_limit

    def _describe_detail(self) -> str:
        return f"{self.index}"


class BaseSqlDestinationConfig(DescribableConfig):
    """Shared connection fields for host-based SQL destinations.

    Postgres, MySQL, and ClickHouse all expose the same connection
    surface (``host`` / ``host_env`` + credentials + a connection-string
    escape hatch) plus a lookups field for FK resolution. The
    destination-specific bits (``dbname`` vs ``database`` field name,
    ``ssl`` vs ``secure``, port defaults, ``json_columns`` applicability,
    ``upsert_key`` typing) stay on the concrete subclasses where they
    differ in name or semantics.

    Subclasses keep their own ``_check_connection`` model_validator
    because the database field name differs across dialects; sharing the
    validator would require a ClassVar lookup that obscures the simple
    "host + dbname required unless connection_string_env" rule.

    New host-based SQL destinations (Redshift, future Vertica/CockroachDB)
    should inherit from this class and override ``port`` for the default
    wire port; see ``MySQLDestinationConfig`` / ``ClickHouseDestinationConfig``
    for examples.
    """

    _detail_is_public = True  # object identity only (#696) — safe for hosted docs

    connection_string_env: str | None = None
    host: str | None = None
    host_env: str | None = None
    port: int = 5432  # Postgres default; subclasses override
    user: str | None = None
    user_env: str | None = None
    password: str | None = None
    password_env: str | None = None
    lookups: dict[str, LookupConfig] | None = None
    # Layer 3 (#317): introspect INFORMATION_SCHEMA once per sync to route
    # dict/list values by the column's real type (no json_columns needed).
    # On by default; set false for locked-down environments without read
    # access to information_schema. Explicit json_columns always takes priority.
    introspect_schema: bool = True


class PostgresDestinationConfig(BaseSqlDestinationConfig):
    type: Literal["postgres"]
    dbname: str | None = None
    dbname_env: str | None = None
    table: str  # e.g. "public.analytics_scores"
    upsert_key: list[str]  # columns for ON CONFLICT
    ssl: SslConfig | None = None
    json_columns: list[str] | None = None  # columns that hold JSON/JSONB data
    # Managed destination tables (#760, ADR 0016). StrictBool deliberately
    # rejects YAML strings such as ``"false"`` whose truthiness would be a
    # dangerous surprise on an option that grants drt permission to run DDL.
    manage_table: StrictBool = False
    on_schema_change: Literal["fail", "ignore", "append_new_columns"] = "fail"

    def _describe_detail(self) -> str:
        return f"{self.table}"

    @model_validator(mode="after")
    def _check_connection(self) -> PostgresDestinationConfig:
        if self.connection_string_env:
            return self  # connection string takes precedence
        if not self.host and not self.host_env:
            raise ValueError("Either host, host_env, or connection_string_env is required.")
        if not self.dbname and not self.dbname_env:
            raise ValueError("Either dbname, dbname_env, or connection_string_env is required.")
        return self


class RedshiftDestinationConfig(DescribableConfig):
    """Redshift destination configuration (ADR 0029, PR slice 3).

    The destination uses ``redshift_connector`` rather than the PostgreSQL
    source driver. Slice 3 supports existing-table append INSERT and staged
    keyed MERGE; destructive and target-read capabilities remain fail-closed
    in ``SyncConfig``.
    """

    _detail_is_public = True

    model_config = ConfigDict(extra="forbid")

    type: Literal["redshift"]
    host: str = Field(min_length=1)
    port: int = Field(default=5439, gt=0, le=65535)
    database: str = Field(min_length=1)
    user: str = Field(min_length=1)
    schema_: str = Field(default="public", alias="schema", min_length=1)
    table: str = Field(min_length=1)

    auth: Literal["password", "iam"] = "password"
    password_env: str | None = None
    region: str | None = None
    cluster_identifier: str | None = None
    workgroup_name: str | None = None

    # TLS is mandatory; retain the field as a schema-visible true-only value
    # so existing ``ssl: true`` configs remain explicit and ``ssl: false`` is
    # rejected during validation. ssl_insecure is intentionally not exposed.
    ssl: Literal[True] = True
    # redshift_connector supports only certificate-verifying modes here;
    # ``require`` is a PostgreSQL/Redshift SQL-client mode that the Python
    # connector does not accept.
    sslmode: Literal["verify-full", "verify-ca"] = "verify-full"

    mode: Literal["insert", "merge"] = "insert"
    upsert_key: list[str] | None = None

    @model_validator(mode="after")
    def _check_auth(self) -> RedshiftDestinationConfig:
        if self.auth == "password":
            if not self.password_env:
                raise ValueError(
                    "redshift destination auth='password' requires password_env; "
                    "inline passwords are not supported."
                )
            if self.region or self.cluster_identifier or self.workgroup_name:
                raise ValueError(
                    "redshift destination IAM fields (region, cluster_identifier, "
                    "workgroup_name) are only valid with auth='iam'."
                )
        else:
            if self.password_env:
                raise ValueError(
                    "redshift destination password_env is only valid with auth='password'."
                )
            if not self.region:
                raise ValueError("redshift destination auth='iam' requires region.")
            if bool(self.cluster_identifier) == bool(self.workgroup_name):
                raise ValueError(
                    "redshift destination auth='iam' requires exactly one of "
                    "cluster_identifier or workgroup_name."
                )

        if self.mode == "merge" and not self.upsert_key:
            raise ValueError("Redshift destination mode 'merge' requires a non-empty upsert_key.")
        if self.upsert_key is not None and not self.upsert_key:
            raise ValueError("Redshift destination upsert_key must contain at least one column.")
        return self

    def _describe_detail(self) -> str:
        return f"{self.schema_}.{self.table}"


class MySQLDestinationConfig(BaseSqlDestinationConfig):
    type: Literal["mysql"]
    port: int = 3306  # MySQL default
    dbname: str | None = None
    dbname_env: str | None = None
    table: str  # e.g. "interviewer_learning_profiles"
    upsert_key: list[str]  # columns for ON DUPLICATE KEY
    ssl: SslConfig | None = None
    json_columns: list[str] | None = None  # columns that hold JSON data
    manage_table: StrictBool = False
    on_schema_change: Literal["fail", "ignore", "append_new_columns"] = "fail"

    def _describe_detail(self) -> str:
        return f"{self.table}"

    @model_validator(mode="after")
    def _check_connection(self) -> MySQLDestinationConfig:
        if self.connection_string_env:
            return self  # connection string takes precedence
        if not self.host and not self.host_env:
            raise ValueError("Either host, host_env, or connection_string_env is required.")
        if not self.dbname and not self.dbname_env:
            raise ValueError("Either dbname, dbname_env, or connection_string_env is required.")
        return self


class SQLServerDestinationConfig(DescribableConfig):
    """SQL Server destination using the repository's ``pymssql`` stack.

    ``sync.mode: mirror`` is supported by the destination implementation with
    a staged destination diff; it requires ``upsert_key`` and uses the
    destination strategy without scope.
    """

    _detail_is_public = True

    type: Literal["sqlserver"]
    host: str | None = None
    host_env: str | None = None
    port: int = 1433
    database: str | None = None
    database_env: str | None = None
    user: str | None = None
    user_env: str | None = None
    password: str | None = None
    password_env: str | None = None
    schema_: str = Field(default="dbo", alias="schema")
    table: str
    mode: Literal["insert", "merge"] = "insert"
    upsert_key: list[str] | None = None
    manage_table: StrictBool = False
    on_schema_change: Literal["fail", "ignore", "append_new_columns"] = "fail"
    introspect_schema: bool = True
    json_columns: list[str] | None = None

    @model_validator(mode="after")
    def _check_connection(self) -> SQLServerDestinationConfig:
        if not self.host and not self.host_env:
            raise ValueError("Either host or host_env is required.")
        if not self.database and not self.database_env:
            raise ValueError("Either database or database_env is required.")
        if not self.schema_:
            raise ValueError("SQL Server destination.schema must not be empty.")
        parts = self.table.split(".")
        if len(parts) > 2 or any(not part for part in parts):
            raise ValueError(
                "SQL Server destination.table must be a one- or two-part name; "
                "three- and four-part names are not supported."
            )
        if self.mode == "merge" and not self.upsert_key:
            raise ValueError("SQL Server destination.mode=merge requires upsert_key.")
        if self.upsert_key is not None:
            if any(not column for column in self.upsert_key):
                raise ValueError(
                    "SQL Server destination.upsert_key must contain non-empty columns."
                )
            if len(set(self.upsert_key)) != len(self.upsert_key):
                raise ValueError("SQL Server destination.upsert_key must not contain duplicates.")
        return self

    def _describe_detail(self) -> str:
        schema, table = (
            self.table.rsplit(".", 1) if "." in self.table else (self.schema_, self.table)
        )
        return f"{schema}.{table}"


class ClickHouseDestinationConfig(BaseSqlDestinationConfig):
    type: Literal["clickhouse"]
    port: int = 8123  # ClickHouse HTTP interface; use 8443 for HTTPS
    database: str | None = None
    database_env: str | None = None
    table: str  # unqualified table name (database set via database/database_env)

    # Used by the managed INSERT path's ReplacingMergeTree ordering; this is
    # still not an update-in-place guarantee.
    upsert_key: list[str] | None = None
    # Optional monotonic version for deterministic ReplacingMergeTree merges.
    version_column: str | None = Field(
        default=None,
        min_length=1,
        description=(
            "Optional monotonic UInt/Int/DateTime column passed to "
            "ReplacingMergeTree; without it, duplicate-key replacement is "
            "merge-time and nondeterministic."
        ),
    )
    secure: bool = False  # use HTTPS/TLS; set port explicitly for your deployment (commonly 8443)
    # Managed destination tables (#760, ADR 0016). StrictBool prevents YAML
    # strings such as "false" from accidentally granting DDL permission.
    manage_table: StrictBool = False
    on_schema_change: Literal["fail", "ignore", "append_new_columns"] = "fail"

    def _describe_detail(self) -> str:
        return f"{self.table}"

    @model_validator(mode="after")
    def _check_connection(self) -> ClickHouseDestinationConfig:
        if self.connection_string_env:
            return self  # connection string takes precedence
        if not self.host and not self.host_env:
            raise ValueError("Either host, host_env, or connection_string_env is required.")
        if not self.database and not self.database_env:
            raise ValueError("Either database, database_env, or connection_string_env is required.")
        return self

    @model_validator(mode="after")
    def _check_version_column_requires_upsert_key(self) -> ClickHouseDestinationConfig:
        if self.version_column and not self.upsert_key:
            raise ValueError(
                "destination.version_column requires destination.upsert_key; configure "
                "upsert_key to use deterministic ReplacingMergeTree versions."
            )
        return self
