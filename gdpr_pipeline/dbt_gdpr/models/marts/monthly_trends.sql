-- models/marts/monthly_trends.sql
-- Monthly aggregation of GDPR enforcement activity.
-- FastAPI /stats/trends reads from this table.

WITH base AS (
    SELECT * FROM {{ ref('stg_gdpr_cases') }}
    WHERE decision_date IS NOT NULL
      AND decision_year >= 2018     -- GDPR came into force May 2018
),

monthly AS (
    SELECT
        year_month,
        decision_year                           AS year,
        decision_month                          AS month,
        COUNT(*)                                AS total_cases,
        SUM(fine_amount)                        AS total_fines,
        ROUND(AVG(fine_amount)::NUMERIC, 2)     AS avg_fine,
        MAX(fine_amount)                        AS max_fine,
        COUNT(DISTINCT country)                 AS countries_active,
        COUNT(CASE WHEN fine_amount > 0
                   THEN 1 END)                  AS cases_with_fine
    FROM base
    GROUP BY year_month, decision_year, decision_month
),

with_running_total AS (
    SELECT
        *,
        SUM(total_fines) OVER (
            ORDER BY year_month
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                       AS cumulative_fines,
        SUM(total_cases) OVER (
            ORDER BY year_month
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                       AS cumulative_cases
    FROM monthly
)

SELECT * FROM with_running_total
ORDER BY year_month
