-- MetricStream Analytical SQL Queries (CTEs & Window Functions)

-- 1. Onboarding Funnel Conversion
WITH user_steps AS (
    SELECT
        e.event_name,
        COUNT(DISTINCT e.user_id) AS users
    FROM fact_events e
    GROUP BY e.event_name
)
SELECT
    event_name,
    users,
    ROUND(100.0 * users / MAX(users) OVER (), 2) AS pct_of_signups
FROM user_steps;

-- 2. Monthly Cohort Retention Matrix
WITH cohort_size AS (
    SELECT signup_month, COUNT(*) AS users
    FROM dim_users
    GROUP BY signup_month
),
activity AS (
    SELECT
        u.signup_month,
        (CAST(substr(e.event_month, 1, 4) AS INTEGER) - CAST(substr(u.signup_month, 1, 4) AS INTEGER)) * 12
        + (CAST(substr(e.event_month, 6, 2) AS INTEGER) - CAST(substr(u.signup_month, 6, 2) AS INTEGER)) AS month_offset,
        COUNT(DISTINCT e.user_id) AS active_users
    FROM fact_events e
    JOIN dim_users u ON u.user_id = e.user_id
    GROUP BY u.signup_month, month_offset
)
SELECT
    c.signup_month,
    c.users AS cohort_users,
    a.month_offset,
    a.active_users,
    ROUND(100.0 * a.active_users / c.users, 1) AS retention_pct
FROM cohort_size c
JOIN activity a ON a.signup_month = c.signup_month
WHERE a.month_offset BETWEEN 0 AND 4
ORDER BY c.signup_month, a.month_offset;

-- 3. Channel Revenue & Churn Ranking (Window Function)
WITH channel_mrr AS (
    SELECT
        u.acquisition_channel,
        COUNT(DISTINCT u.user_id) AS signups,
        COUNT(s.sub_id) AS paid_users,
        COALESCE(SUM(CASE WHEN s.status = 'active' THEN s.mrr_usd ELSE 0 END), 0) AS active_mrr
    FROM dim_users u
    LEFT JOIN fact_subscriptions s ON s.user_id = u.user_id
    GROUP BY u.acquisition_channel
)
SELECT
    acquisition_channel,
    signups,
    paid_users,
    ROUND(active_mrr, 2) AS active_mrr,
    DENSE_RANK() OVER (ORDER BY active_mrr DESC) AS mrr_rank
FROM channel_mrr;
