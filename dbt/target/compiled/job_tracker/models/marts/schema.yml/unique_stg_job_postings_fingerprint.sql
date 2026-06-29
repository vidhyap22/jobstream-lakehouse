
    
    

select
    fingerprint as unique_field,
    count(*) as n_records

from "jobtracker"."public_staging"."stg_job_postings"
where fingerprint is not null
group by fingerprint
having count(*) > 1


