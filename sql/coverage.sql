-- Cohort-day coverage with a rolling baseline that excludes the current day.
WITH daily AS (
    SELECT
        cohort,
        study_date,
        COUNT(*) AS expected_participants,
        COUNT(event_id) AS reporting_participants,
        COUNT(event_id) / COUNT(*) AS coverage_rate,
        ROUND(AVG(steps), 1) AS average_steps_reported,
        ROUND(AVG(sleep_minutes), 1) AS average_sleep_minutes_reported
    FROM participant_day
    GROUP BY cohort, study_date
    HAVING COUNT(*) >= 10
),
baseline AS (
    SELECT *,
        COUNT(*) OVER prior_week AS baseline_days,
        AVG(coverage_rate) OVER prior_week AS prior_7_day_coverage
    FROM daily
    WINDOW prior_week AS (
        PARTITION BY cohort ORDER BY study_date RANGE BETWEEN INTERVAL 7 DAYS PRECEDING
            AND INTERVAL 1 DAY PRECEDING
    )
)
SELECT *,
    ROUND(coverage_rate - prior_7_day_coverage, 4) AS coverage_change,
    CASE
        WHEN coverage_rate < 0.85 THEN 'below_coverage_floor'
        WHEN baseline_days >= 3 AND prior_7_day_coverage - coverage_rate >= 0.10
            THEN 'drop_from_baseline'
    END AS alert
FROM baseline
