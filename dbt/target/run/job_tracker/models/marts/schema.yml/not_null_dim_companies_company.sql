select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select company
from "jobtracker"."public_marts"."dim_companies"
where company is null



      
    ) dbt_internal_test