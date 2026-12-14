"""Seed the local DuckDB source for the AI dry-run example."""

from pathlib import Path

import duckdb

database = Path("data/source.duckdb")
database.parent.mkdir(parents=True, exist_ok=True)
with duckdb.connect(str(database)) as connection:
    connection.execute(
        """
        CREATE OR REPLACE TABLE customers AS
        SELECT * FROM (VALUES
            (1, 'Ada Lovelace', 'ada@example.com', 1200),
            (2, 'Grace Hopper', 'grace@example.com', 450),
            (3, 'Katherine Johnson', 'katherine@example.com', 800)
        ) AS customers(customer_id, name, email, annual_value)
        """
    )
print("Seeded 3 rows into data/source.duckdb (customers).")
