-- models/staging/stg_gdpr_cases.sql
-- Cleans and standardises raw_gdpr_cases for downstream mart models.
-- Materialised as a VIEW (no extra storage cost).

WITH source AS (
    SELECT * FROM raw_gdpr_cases
),

cleaned AS (
    SELECT
        id,
        case_id,
        LOWER(TRIM(country))                        AS country,
        decision_date,

        -- Treat NULL or negative fines as 0
        GREATEST(COALESCE(fine_amount, 0), 0)       AS fine_amount,

        TRIM(decision)                               AS decision,
        TRIM(company)                                AS company,

        -- Normalise 'unnamed' / blank companies
        CASE
            WHEN LOWER(TRIM(company)) IN ('unnamed', '', 'unknown')
            THEN 'Unknown'
            ELSE TRIM(company)
        END                                          AS company_clean,

        TRIM(quoted_article)                         AS quoted_article,
        TRIM(terms)                                  AS terms,

        -- Derived fields
        EXTRACT(YEAR  FROM decision_date)::INT       AS decision_year,
        EXTRACT(MONTH FROM decision_date)::INT       AS decision_month,
        TO_CHAR(decision_date, 'YYYY-MM')            AS year_month,

        -- Fine tier for grouping
        CASE
            WHEN fine_amount >= 10000000 THEN 'Major (≥10M)'
            WHEN fine_amount >=  1000000 THEN 'Large (1M–10M)'
            WHEN fine_amount >=    100000 THEN 'Medium (100K–1M)'
            WHEN fine_amount >           0 THEN 'Small (<100K)'
            ELSE 'No Fine'
        END                                          AS fine_tier,

        ingested_at
    FROM source
    WHERE decision_date IS NOT NULL
)

SELECT * FROM cleaned
