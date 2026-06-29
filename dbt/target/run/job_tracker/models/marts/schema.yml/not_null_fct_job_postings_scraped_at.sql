select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select scraped_at
from "jobtracker"."public_marts"."fct_job_postings"
where scraped_at is null



      
    ) dbt_internal_test