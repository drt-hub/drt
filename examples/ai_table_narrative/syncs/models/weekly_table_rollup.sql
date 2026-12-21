WITH weekly AS (
    SELECT
        date_trunc('week', event_date)::DATE AS report_week,
        count(*)::BIGINT AS total_events,
        count(*) FILTER (WHERE status = 'success')::BIGINT AS successful_events,
        count(*) FILTER (WHERE status = 'error')::BIGINT AS error_events,
        count(DISTINCT account_id)::BIGINT AS active_accounts
    FROM events
    GROUP BY 1
),
with_shares_and_deltas AS (
    SELECT
        report_week,
        total_events,
        successful_events,
        error_events,
        active_accounts,
        successful_events::DOUBLE / NULLIF(total_events, 0) AS success_share,
        error_events::DOUBLE / NULLIF(total_events, 0) AS error_share,
        total_events - lag(total_events) OVER (ORDER BY report_week) AS total_events_wow_delta,
        (
            successful_events::DOUBLE / NULLIF(total_events, 0)
        ) - lag(successful_events::DOUBLE / NULLIF(total_events, 0))
            OVER (ORDER BY report_week) AS success_share_wow_delta,
        (
            error_events::DOUBLE / NULLIF(total_events, 0)
        ) - lag(error_events::DOUBLE / NULLIF(total_events, 0))
            OVER (ORDER BY report_week) AS error_share_wow_delta,
        active_accounts - lag(active_accounts) OVER (ORDER BY report_week)
            AS active_accounts_wow_delta
    FROM weekly
)
SELECT
    report_week,
    total_events,
    successful_events,
    error_events,
    active_accounts,
    success_share,
    error_share,
    total_events_wow_delta,
    success_share_wow_delta,
    error_share_wow_delta,
    active_accounts_wow_delta
FROM with_shares_and_deltas
QUALIFY report_week = max(report_week) OVER ()
