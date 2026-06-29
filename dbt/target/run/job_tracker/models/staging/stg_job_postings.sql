
  create view "jobtracker"."public_staging"."stg_job_postings__dbt_tmp"
    
    
  as (
    -- models/staging/stg_job_postings.sql
--
-- Staging layer: light cleaning on raw_job_postings.
-- Materialized as a VIEW (no data copy) — marts read from this.
--
-- Cleaning done here:
--   - Strip HTML from description
--   - Normalize source to lowercase
--   - Cast timestamps consistently
--   - Add derived boolean flags



WITH source AS (
    SELECT * FROM "jobtracker"."public"."raw_job_postings"
),

cleaned AS (
    SELECT
        id,
        fingerprint,
        lower(source)                           AS source,
        trim(company)                           AS company,
        trim(title)                             AS title,
        location,
        COALESCE(remote, false)                 AS remote,
        url,

        -- Strip basic HTML tags from description for text analysis downstream
        regexp_replace(
            COALESCE(description, ''),
            '<[^>]+>',
            ' ',
            'g'
        )                                       AS description_clean,

        salary_raw,
        posted_at AT TIME ZONE 'UTC'            AS posted_at,
        scraped_at AT TIME ZONE 'UTC'           AS scraped_at,
        raw_payload,

        -- Derived flags
        CASE
            WHEN lower(title) LIKE '%senior%'
              OR lower(title) LIKE '%staff%'
              OR lower(title) LIKE '%principal%'  THEN 'senior'
            WHEN lower(title) LIKE '%lead%'       THEN 'lead'
            WHEN lower(title) LIKE '%intern%'
              OR lower(title) LIKE '%internship%' THEN 'intern'
            WHEN lower(title) LIKE '%junior%'
              OR lower(title) LIKE '%entry%'      THEN 'junior'
            ELSE 'mid'
        END                                     AS seniority_guess,

        -- Age of posting in days
        EXTRACT(DAY FROM NOW() - COALESCE(posted_at, scraped_at))::int
                                                AS days_old

    FROM source
    WHERE
        -- Basic quality gates: must have company + title + url
        company IS NOT NULL
        AND title IS NOT NULL
        AND url IS NOT NULL
        AND trim(company) != ''
        AND trim(title) != ''
)

SELECT * FROM cleaned
  );