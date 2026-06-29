select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select total_jobs
from "jobtracker"."public_marts"."fct_daily_stats"
where total_jobs is null



      
    ) dbt_internal_test