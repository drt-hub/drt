"""Seed the raw DuckDB table used by the pre-extract hook example."""

from pathlib import Path

import duckdb

database = Path("data/source.duckdb")
database.parent.mkdir(parents=True, exist_ok=True)
with duckdb.connect(str(database)) as connection:
    connection.execute(
        """
        CREATE OR REPLACE TABLE raw_customers AS
        SELECT * FROM (VALUES
            (1, 'Ada Lovelace', 1200),
            (2, 'Grace Hopper', 450),
            (3, 'Katherine Johnson', 800)
        ) AS customers(customer_id, name, annual_value)
        """
    )
print("Seeded 3 rows into data/source.duckdb (raw_customers).")
