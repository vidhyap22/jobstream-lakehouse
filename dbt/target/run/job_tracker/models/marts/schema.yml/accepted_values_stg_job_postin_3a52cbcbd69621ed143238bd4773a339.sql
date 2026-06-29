select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

with all_values as (

    select
        source as value_field,
        count(*) as n_records

    from "jobtracker"."public_staging"."stg_job_postings"
    group by source

)

select *
from all_values
where value_field not in (
    'greenhouse','lever','github_jobs','workday'
)



      
    ) dbt_internal_test