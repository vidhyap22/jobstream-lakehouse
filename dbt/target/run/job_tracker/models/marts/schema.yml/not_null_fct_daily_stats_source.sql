select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select source
from "jobtracker"."public_marts"."fct_daily_stats"
where source is null



      
    ) dbt_internal_test