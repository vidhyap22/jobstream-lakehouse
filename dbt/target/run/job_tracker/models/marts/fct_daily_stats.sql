
  
    

  create  table "jobtracker"."public_marts"."fct_daily_stats__dbt_tmp"
  
  
    as
  
  (
    -- models/marts/fct_daily_stats.sql
--
-- Daily aggregate: one row per source per day.
-- Used by Grafana dashboards and pipeline health checks.
-- Also a good freshness/quality signal: if rows stop appearing, the pipeline is broken.



WITH daily AS (
    SELECT
        source,
        DATE_TRUNC('day', scraped_at)                   AS stat_date,
        COUNT(*)                                        AS total_jobs,
        COUNT(DISTINCT company)                         AS unique_companies,
        COUNT(*) FILTER (WHERE remote = true)           AS remote_jobs,
        COUNT(*) FILTER (WHERE salary_raw IS NOT NULL)  AS jobs_with_salary,
        COUNT(*) FILTER (WHERE is_data_role = true)     AS data_roles,
        COUNT(*) FILTER (WHERE is_backend_role = true)  AS backend_roles,
        COUNT(*) FILTER (WHERE is_ml_role = true)       AS ml_roles,
        COUNT(*) FILTER (WHERE seniority_guess = 'senior') AS senior_roles,
        COUNT(*) FILTER (WHERE seniority_guess = 'intern') AS intern_roles,
        MIN(scraped_at)                                 AS first_scraped,
        MAX(scraped_at)                                 AS last_scraped
    FROM "jobtracker"."public_marts"."fct_job_postings"
    GROUP BY source, DATE_TRUNC('day', scraped_at)
)

SELECT
    *,
    -- Week-over-week change in job count (for trend detection)
    total_jobs - LAG(total_jobs, 7) OVER (
        PARTITION BY source ORDER BY stat_date
    )                                                   AS wow_change,
    RANK() OVER (PARTITION BY source ORDER BY stat_date DESC)
                                                        AS recency_rank
FROM daily
ORDER BY stat_date DESC, total_jobs DESC
  );
  