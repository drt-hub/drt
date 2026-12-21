"""Seed the source events and the pre-created keyed narrative destination."""

from pathlib import Path

import duckdb

data_dir = Path("data")
data_dir.mkdir(parents=True, exist_ok=True)

with duckdb.connect(str(data_dir / "source.duckdb")) as connection:
    connection.execute(
        """
        CREATE OR REPLACE TABLE events AS
        SELECT * FROM (VALUES
            ('2026-12-07'::DATE, 1, 'success'),
            ('2026-12-07'::DATE, 2, 'success'),
            ('2026-12-07'::DATE, 3, 'error'),
            ('2026-12-07'::DATE, 4, 'success'),
            -- Dec 14 has no rows: it is an intentional calendar-week gap.
            ('2026-12-21'::DATE, 1, 'success'),
            ('2026-12-21'::DATE, 2, 'error'),
            ('2026-12-21'::DATE, 3, 'success'),
            ('2026-12-21'::DATE, 4, 'success'),
            ('2026-12-21'::DATE, 5, 'success')
        ) AS events(event_date, account_id, status)
        """
    )

with duckdb.connect(str(data_dir / "narrative.duckdb")) as connection:
    connection.execute("DROP TABLE IF EXISTS weekly_narratives")
    connection.execute(
        """
        CREATE TABLE weekly_narratives (
            report_week DATE PRIMARY KEY,
            total_events BIGINT,
            successful_events BIGINT,
            error_events BIGINT,
            active_accounts BIGINT,
            success_share DOUBLE,
            error_share DOUBLE,
            total_events_wow_delta BIGINT,
            success_share_wow_delta DOUBLE,
            error_share_wow_delta DOUBLE,
            active_accounts_wow_delta BIGINT,
            ai JSON
        )
        """
    )

print("Seeded data/source.duckdb and pre-created data/narrative.duckdb.")
