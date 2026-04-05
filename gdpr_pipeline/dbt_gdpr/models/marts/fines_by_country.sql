-- models/marts/fines_by_country.sql
-- Pre-aggregated table: total fines, case counts, averages per country.
-- FastAPI /stats/country reads directly from this table.

WITH base AS (
    SELECT * FROM {{ ref('stg_gdpr_cases') }}
),

aggregated AS (
    SELECT
        country,
        COUNT(*)                                    AS total_cases,
        SUM(fine_amount)                            AS total_fines,
        AVG(fine_amount)                            AS avg_fine,
        MAX(fine_amount)                            AS max_fine,
        MIN(CASE WHEN fine_amount > 0
                 THEN fine_amount END)              AS min_nonzero_fine,
        COUNT(CASE WHEN fine_amount > 0 THEN 1 END) AS cases_with_fine,
        COUNT(CASE WHEN fine_amount = 0 THEN 1 END) AS cases_no_fine,
        MIN(decision_date)                          AS earliest_case,
        MAX(decision_date)                          AS latest_case
    FROM base
    GROUP BY country
)

SELECT
    country,
    total_cases,
    total_fines,
    ROUND(avg_fine::NUMERIC, 2)             AS avg_fine,
    max_fine,
    min_nonzero_fine,
    cases_with_fine,
    cases_no_fine,
    ROUND(
        100.0 * cases_with_fine / NULLIF(total_cases, 0), 1
    )                                       AS pct_with_fine,
    earliest_case,
    latest_case
FROM aggregated
ORDER BY total_fines DESC NULLS LAST
