"""Create the local DuckDB file and synthetic Parquet input for this example."""

from pathlib import Path

import duckdb


def main() -> None:
    data_dir = Path("data")
    data_dir.mkdir(parents=True, exist_ok=True)
    database = data_dir / "source.duckdb"
    parquet = data_dir / "events.parquet"

    with duckdb.connect(str(database)) as connection:
        connection.execute(
            """
            COPY (
                SELECT * FROM (VALUES
                    (101, 'ada@example.test', 'checkout_started', 12.50),
                    (102, 'grace@example.test', 'purchase_completed', 48.00),
                    (103, 'linus@example.test', 'checkout_started', 0.00)
                ) AS events(event_id, customer_email, event_name, revenue)
            ) TO ? (FORMAT PARQUET)
            """,
            [str(parquet)],
        )

    print(f"Wrote {parquet} and {database}.")


if __name__ == "__main__":
    main()
