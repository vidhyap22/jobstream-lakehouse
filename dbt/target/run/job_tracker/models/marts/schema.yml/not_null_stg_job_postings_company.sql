select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select company
from "jobtracker"."public_staging"."stg_job_postings"
where company is null



      
    ) dbt_internal_test