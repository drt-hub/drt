"""Seed the source and pre-create the keyed DuckDB destination table."""

from pathlib import Path

import duckdb

data_dir = Path("data")
data_dir.mkdir(parents=True, exist_ok=True)

with duckdb.connect(str(data_dir / "source.duckdb")) as connection:
    connection.execute(
        """
        CREATE OR REPLACE TABLE customers AS
        SELECT * FROM (VALUES
            (1, 'Ada Lovelace', 'enterprise'),
            (2, 'Grace Hopper', 'team')
        ) AS customers(customer_id, name, plan)
        """
    )

with duckdb.connect(str(data_dir / "target.duckdb")) as connection:
    connection.execute("DROP TABLE IF EXISTS customers")
    connection.execute(
        """
        CREATE TABLE customers (
            customer_id INTEGER PRIMARY KEY,
            name VARCHAR,
            plan VARCHAR
        )
        """
    )
    connection.execute(
        "INSERT INTO customers VALUES (1, 'Ada (old value)', 'free'), (3, 'Linus Torvalds', 'team')"
    )

print("Seeded source rows and pre-created data/target.duckdb.customers.")
