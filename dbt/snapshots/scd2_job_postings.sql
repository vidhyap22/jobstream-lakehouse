-- snapshots/scd2_job_postings.sql
--
-- SCD Type 2 snapshot: captures every meaningful change to a job posting.
-- dbt creates dbt_scd_id, dbt_updated_at, dbt_valid_from, dbt_valid_to columns.
--
-- This lets you answer:
--   "What was the salary for this role 3 weeks ago?"
--   "When did this posting go from $150k to $180k?"
--   "Which roles were available on a specific date?" (point-in-time query)
--
-- Strategy: `check` — snapshot whenever any of the listed columns change.

{% snapshot scd2_job_postings %}

{{
    config(
      target_schema='snapshots',
      unique_key='fingerprint',
      strategy='check',
      check_cols=[
          'title',
          'location',
          'salary_raw',
          'remote',
          'url',
      ],
      updated_at='scraped_at',
      invalidate_hard_deletes=True,
    )
}}

SELECT
    fingerprint,
    source,
    company,
    title,
    location,
    remote,
    url,
    salary_raw,
    seniority_guess,
    posted_at,
    scraped_at
FROM {{ ref('stg_job_postings') }}

{% endsnapshot %}
