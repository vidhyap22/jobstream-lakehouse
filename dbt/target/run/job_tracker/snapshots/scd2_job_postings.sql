
      update "jobtracker"."snapshots"."scd2_job_postings"
    set dbt_valid_to = DBT_INTERNAL_SOURCE.dbt_valid_to
    from "scd2_job_postings__dbt_tmp123756083022" as DBT_INTERNAL_SOURCE
    where DBT_INTERNAL_SOURCE.dbt_scd_id::text = "jobtracker"."snapshots"."scd2_job_postings".dbt_scd_id::text
      and DBT_INTERNAL_SOURCE.dbt_change_type::text in ('update'::text, 'delete'::text)
      
        and "jobtracker"."snapshots"."scd2_job_postings".dbt_valid_to is null;
      


    insert into "jobtracker"."snapshots"."scd2_job_postings" ("fingerprint", "source", "company", "title", "location", "remote", "url", "salary_raw", "seniority_guess", "posted_at", "scraped_at", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to", "dbt_scd_id")
    select DBT_INTERNAL_SOURCE."fingerprint",DBT_INTERNAL_SOURCE."source",DBT_INTERNAL_SOURCE."company",DBT_INTERNAL_SOURCE."title",DBT_INTERNAL_SOURCE."location",DBT_INTERNAL_SOURCE."remote",DBT_INTERNAL_SOURCE."url",DBT_INTERNAL_SOURCE."salary_raw",DBT_INTERNAL_SOURCE."seniority_guess",DBT_INTERNAL_SOURCE."posted_at",DBT_INTERNAL_SOURCE."scraped_at",DBT_INTERNAL_SOURCE."dbt_updated_at",DBT_INTERNAL_SOURCE."dbt_valid_from",DBT_INTERNAL_SOURCE."dbt_valid_to",DBT_INTERNAL_SOURCE."dbt_scd_id"
    from "scd2_job_postings__dbt_tmp123756083022" as DBT_INTERNAL_SOURCE
    where DBT_INTERNAL_SOURCE.dbt_change_type::text = 'insert'::text;

  