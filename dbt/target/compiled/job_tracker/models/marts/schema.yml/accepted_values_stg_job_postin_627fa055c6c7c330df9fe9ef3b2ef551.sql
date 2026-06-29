
    
    

with all_values as (

    select
        seniority_guess as value_field,
        count(*) as n_records

    from "jobtracker"."public_staging"."stg_job_postings"
    group by seniority_guess

)

select *
from all_values
where value_field not in (
    'senior','lead','intern','junior','mid'
)


