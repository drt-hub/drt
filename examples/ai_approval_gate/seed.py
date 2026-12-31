"""Create the local DuckDB tables used by the AI approval-gate example."""

from pathlib import Path

import duckdb


def seed_database(database: Path = Path("data/approval_gate.duckdb")) -> None:
    database.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(database)) as connection:
        connection.execute(
            """
            CREATE OR REPLACE TABLE source_records (
                record_id INTEGER PRIMARY KEY,
                source_value VARCHAR NOT NULL
            )
            """
        )
        connection.execute(
            """
            INSERT INTO source_records VALUES
                (1, 'first source value'),
                (2, 'second source value')
            """
        )
        connection.execute("DROP TABLE IF EXISTS enriched_records")
        connection.execute(
            """
            CREATE TABLE enriched_records (
                record_id INTEGER PRIMARY KEY,
                source_value VARCHAR NOT NULL,
                ai JSON
            )
            """
        )
        connection.execute("DROP TABLE IF EXISTS approvals")
        connection.execute(
            """
            CREATE TABLE approvals (
                record_id INTEGER PRIMARY KEY,
                approved_value VARCHAR
            )
            """
        )
        connection.execute("INSERT INTO approvals VALUES (1, NULL), (2, NULL)")
        connection.execute("DROP TABLE IF EXISTS approved_records")
        connection.execute(
            """
            CREATE TABLE approved_records (
                record_id INTEGER PRIMARY KEY,
                source_value VARCHAR NOT NULL,
                ai JSON
            )
            """
        )


if __name__ == "__main__":
    seed_database()
    print("Seeded data/approval_gate.duckdb")
