"""Seed the local DuckDB source for the SQL Server destination example."""

from pathlib import Path

import duckdb

database = Path("data/source.duckdb")
database.parent.mkdir(parents=True, exist_ok=True)
with duckdb.connect(str(database)) as connection:
    connection.execute(
        """
        CREATE OR REPLACE TABLE customers AS
        SELECT * FROM (VALUES
            (1, 'Ada Lovelace', 'enterprise'),
            (2, 'Grace Hopper', 'team')
        ) AS customers(customer_id, name, plan)
        """
    )
print("Seeded 2 rows into data/source.duckdb (customers).")
