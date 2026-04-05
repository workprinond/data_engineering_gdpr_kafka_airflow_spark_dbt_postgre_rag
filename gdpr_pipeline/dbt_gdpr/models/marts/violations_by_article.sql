-- models/marts/violations_by_article.sql
-- Breaks out each quoted article reference per case (articles are comma-sep).
-- FastAPI /stats/violations reads from this table.

WITH base AS (
    SELECT * FROM {{ ref('stg_gdpr_cases') }}
),

-- Unnest comma-separated quoted_article column into individual rows
unnested AS (
    SELECT
        id,
        country,
        fine_amount,
        decision_date,
        decision_year,
        TRIM(UPPER(article_raw))            AS article
    FROM base,
    -- PostgreSQL string_to_array + unnest pattern
    LATERAL UNNEST(
        STRING_TO_ARRAY(
            REGEXP_REPLACE(quoted_article, '\s+', '', 'g'),  -- strip spaces
            ','
        )
    ) AS article_raw
    WHERE quoted_article IS NOT NULL
      AND quoted_article != ''
),

aggregated AS (
    SELECT
        article,
        COUNT(*)                            AS total_cases,
        SUM(fine_amount)                    AS total_fines,
        ROUND(AVG(fine_amount)::NUMERIC, 2) AS avg_fine,
        MAX(fine_amount)                    AS max_fine,
        COUNT(DISTINCT country)             AS countries_affected
    FROM unnested
    WHERE article != ''
    GROUP BY article
)

SELECT
    article,
    total_cases,
    total_fines,
    avg_fine,
    max_fine,
    countries_affected
FROM aggregated
ORDER BY total_cases DESC
