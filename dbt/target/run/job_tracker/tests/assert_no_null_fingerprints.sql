select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      -- tests/assert_no_schema_drift.sql
--
-- Compares the current column list of a model against a known-good baseline.
-- Fails if new columns appear that weren't expected — signals upstream schema change.
--
-- This is a simplified version; production would compare against a stored manifest.

      
    ) dbt_internal_test