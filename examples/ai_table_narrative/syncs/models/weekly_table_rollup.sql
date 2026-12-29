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
weekly_metrics AS (
    SELECT
        report_week,
        total_events,
        successful_events,
        error_events,
        active_accounts,
        successful_events::DOUBLE / NULLIF(total_events, 0) AS success_share,
        error_events::DOUBLE / NULLIF(total_events, 0) AS error_share
    FROM weekly
),
with_shares_and_deltas AS (
    SELECT
        current.report_week,
        current.total_events,
        current.successful_events,
        current.error_events,
        current.active_accounts,
        current.success_share,
        current.error_share,
        current.total_events - previous.total_events AS total_events_wow_delta,
        current.success_share - previous.success_share AS success_share_wow_delta,
        current.error_share - previous.error_share AS error_share_wow_delta,
        current.active_accounts - previous.active_accounts AS active_accounts_wow_delta
    FROM weekly_metrics AS current
    LEFT JOIN weekly_metrics AS previous
        ON previous.report_week = current.report_week - INTERVAL '7 days'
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
