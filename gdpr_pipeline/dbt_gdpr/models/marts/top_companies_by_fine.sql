-- models/marts/top_companies_by_fine.sql
-- Top companies ranked by total fines received.
-- FastAPI /stats/companies reads from this table.

WITH base AS (
    SELECT * FROM {{ ref('stg_gdpr_cases') }}
    WHERE company_clean != 'Unknown'      -- exclude anonymised cases
),

aggregated AS (
    SELECT
        company_clean                           AS company,
        COUNT(*)                                AS total_cases,
        SUM(fine_amount)                        AS total_fines,
        ROUND(AVG(fine_amount)::NUMERIC, 2)     AS avg_fine,
        MAX(fine_amount)                        AS max_fine,
        COUNT(DISTINCT country)                 AS countries,
        STRING_AGG(DISTINCT country, ', '
            ORDER BY country)                   AS country_list,
        MIN(decision_date)                      AS first_case_date,
        MAX(decision_date)                      AS last_case_date
    FROM base
    GROUP BY company_clean
),

ranked AS (
    SELECT
        *,
        RANK() OVER (ORDER BY total_fines DESC) AS rank_by_fine
    FROM aggregated
)

SELECT * FROM ranked
ORDER BY rank_by_fine
LIMIT 100
