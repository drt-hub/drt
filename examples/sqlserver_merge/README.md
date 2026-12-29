# DuckDB → SQL Server keyed merge

This example reads a few local DuckDB rows and merges them into a SQL Server
destination. It needs a reachable SQL Server instance and credentials; it is
not an offline example.

Install the connector extras and stage the local source profile:

```bash
pip install 'drt-core[duckdb,sqlserver]'
mkdir -p .demo-home/.drt
cp profiles.yml.example .demo-home/.drt/profiles.yml
python seed.py
```

For a local SQL Server 2022 container, start one with this one-liner:

```bash
docker run --name drt-sqlserver -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD='YourStrong!Passw0rd' -p 1433:1433 -d mcr.microsoft.com/mssql/server:2022-latest
```

Create the destination database and table before running the sync. The table
must have a UNIQUE or PRIMARY KEY constraint whose columns are exactly the
configured `upsert_key`:

```sql
CREATE DATABASE activation;
GO
USE activation;
GO
CREATE TABLE dbo.customers (
    customer_id INT NOT NULL PRIMARY KEY,
    name NVARCHAR(200) NOT NULL,
    plan NVARCHAR(100) NOT NULL
);
GO
```

Export credentials through environment variables, then validate and run:

```bash
export SQLSERVER_HOST=127.0.0.1
export SQLSERVER_DATABASE=activation
export SQLSERVER_USER=sa
export SQLSERVER_PASSWORD='YourStrong!Passw0rd'
env HOME="$PWD/.demo-home" drt validate
env HOME="$PWD/.demo-home" drt run --output json
```

The destination uses SQL Server's transaction-scoped update-then-insert merge
path. `drt` checks the target key metadata before every merge; a missing,
filtered, or differently shaped UNIQUE/PRIMARY KEY is rejected before writing.
The destination table is not managed or created by this example.

