"""Seed the local DuckDB source and lookup tables."""

from pathlib import Path

import duckdb

database = Path("data/lookup_example.duckdb")
database.parent.mkdir(parents=True, exist_ok=True)
with duckdb.connect(str(database)) as connection:
    connection.execute(
        """
        CREATE OR REPLACE TABLE customers AS
        SELECT * FROM (VALUES
            (1, 'Avery', 'starter'),
            (2, 'Blair', 'growth'),
            (3, 'Casey', 'starter')
        ) AS customers(customer_id, name, segment_id)
        """
    )
    connection.execute(
        """
        CREATE OR REPLACE TABLE segments AS
        SELECT * FROM (VALUES
            ('starter', 'low', 'Keep the message concise.'),
            ('growth', 'high', 'Mention the next useful action.')
        ) AS segments(segment_id, tier, guidance)
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS enriched_customers (
            customer_id INTEGER PRIMARY KEY,
            name VARCHAR,
            segment_id VARCHAR,
            ai JSON
        )
        """
    )
print("Seeded customers and segments into data/lookup_example.duckdb.")
