select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      -- tests/assert_minimum_row_count.sql
--
-- Fails if any source has fewer than `min_rows` rows total.
-- This catches silent scraper failures where the pipeline runs
-- but returns 0 results (e.g. API changed, rate-limited, etc.)
--
-- Usage in schema.yml:
--   tests:
--     - assert_minimum_row_count:
--         min_rows: 10


      
    ) dbt_internal_test