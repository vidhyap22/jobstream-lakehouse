
    
    

select
    id as unique_field,
    count(*) as n_records

from "jobtracker"."public"."raw_job_postings"
where id is not null
group by id
having count(*) > 1


