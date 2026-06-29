
    
    

select
    company as unique_field,
    count(*) as n_records

from "jobtracker"."public_marts"."dim_companies"
where company is not null
group by company
having count(*) > 1


