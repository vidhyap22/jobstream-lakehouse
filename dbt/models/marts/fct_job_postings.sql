-- models/marts/fct_job_postings.sql
--
-- Fact table: one row per job posting.
-- INCREMENTAL: only processes rows added since the last run.
-- This means dbt run stays fast even as the lake grows.
--
-- Incremental strategy: append_only on scraped_at
-- (We never update raw rows — only CDC log captures changes.)

{{
  config(
    materialized='incremental',
    unique_key='fingerprint',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
  )
}}

WITH staged AS (
    SELECT * FROM {{ ref('stg_job_postings') }}

    {% if is_incremental() %}
        -- Only process rows newer than the most recent in the existing table.
        -- This is the key to incremental efficiency.
        WHERE scraped_at > (SELECT MAX(scraped_at) FROM {{ this }})
    {% endif %}
),

enriched AS (
    SELECT
        fingerprint,
        source,
        company,
        title,
        location,
        remote,
        url,
        description_clean                               AS description,
        salary_raw,
        seniority_guess,
        days_old,
        posted_at,
        scraped_at,

        -- Tech stack signals extracted from title (simple rule-based, Phase 4 gets NLP)
        CASE WHEN lower(title) LIKE '%python%'    THEN true ELSE false END  AS has_python,
        CASE WHEN lower(title) LIKE '%go%'
              OR lower(title) LIKE '%golang%'     THEN true ELSE false END  AS has_go,
        CASE WHEN lower(title) LIKE '%rust%'      THEN true ELSE false END  AS has_rust,
        CASE WHEN lower(title) LIKE '%java%'
              AND lower(title) NOT LIKE '%javascript%'
                                                  THEN true ELSE false END  AS has_java,
        CASE WHEN lower(title) LIKE '%kubernetes%'
              OR lower(title) LIKE '%k8s%'        THEN true ELSE false END  AS has_k8s,
        CASE WHEN lower(title) LIKE '%data engineer%'
              OR lower(title) LIKE '%data platform%'
              OR lower(title) LIKE '%analytics engineer%'
                                                  THEN true ELSE false END  AS is_data_role,
        CASE WHEN lower(title) LIKE '%backend%'
              OR lower(title) LIKE '%back-end%'
              OR lower(title) LIKE '%back end%'   THEN true ELSE false END  AS is_backend_role,
        CASE WHEN lower(title) LIKE '%machine learning%'
              OR lower(title) LIKE '% ml %'
              OR lower(title) LIKE '%llm%'
              OR lower(title) LIKE '%ai %'        THEN true ELSE false END  AS is_ml_role,

        NOW()                                           AS dbt_updated_at

    FROM staged
)

SELECT * FROM enriched
