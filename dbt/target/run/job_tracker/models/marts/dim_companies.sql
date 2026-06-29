
  
    

  create  table "jobtracker"."public_marts"."dim_companies__dbt_tmp"
  
  
    as
  
  (
    -- models/marts/dim_companies.sql
--
-- Dimension table: one row per company.
-- Aggregates hiring signals — useful for the API's /companies endpoint
-- and as a feature for the ML layer later.



WITH postings AS (
    SELECT * FROM "jobtracker"."public_staging"."stg_job_postings"
),

company_stats AS (
    SELECT
        company,

        -- Volume
        COUNT(*)                                        AS total_open_roles,
        COUNT(*) FILTER (WHERE remote = true)           AS remote_roles,
        COUNT(*) FILTER (WHERE seniority_guess = 'senior')
                                                        AS senior_roles,
        COUNT(*) FILTER (WHERE seniority_guess = 'intern')
                                                        AS intern_roles,

        -- Sources (which ATSs does this company use)
        array_agg(DISTINCT source)                      AS sources,

        -- Recency
        MIN(scraped_at)                                 AS first_seen_at,
        MAX(scraped_at)                                 AS last_seen_at,
        MAX(posted_at)                                  AS latest_posting_at,

        -- Freshness: roles posted in last 7 days
        COUNT(*) FILTER (
            WHERE scraped_at >= NOW() - INTERVAL '7 days'
        )                                               AS roles_last_7d,

        -- Freshness: roles posted in last 30 days
        COUNT(*) FILTER (
            WHERE scraped_at >= NOW() - INTERVAL '30 days'
        )                                               AS roles_last_30d,

        -- Salary signal: how many postings include salary info
        COUNT(*) FILTER (WHERE salary_raw IS NOT NULL)  AS roles_with_salary,

        -- Common locations
        mode() WITHIN GROUP (ORDER BY location)         AS most_common_location

    FROM postings
    GROUP BY company
),

ranked AS (
    SELECT
        *,
        -- Hiring velocity score: weighted recent activity
        (roles_last_7d * 4.0 + roles_last_30d * 1.0) / NULLIF(total_open_roles, 0)
                                                        AS hiring_velocity_score,
        RANK() OVER (ORDER BY total_open_roles DESC)    AS rank_by_openings,
        RANK() OVER (ORDER BY roles_last_7d DESC)       AS rank_by_recency
    FROM company_stats
)

SELECT * FROM ranked
ORDER BY total_open_roles DESC
  );
  