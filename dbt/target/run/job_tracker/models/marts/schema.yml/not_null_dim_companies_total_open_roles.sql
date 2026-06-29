select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select total_open_roles
from "jobtracker"."public_marts"."dim_companies"
where total_open_roles is null



      
    ) dbt_internal_test