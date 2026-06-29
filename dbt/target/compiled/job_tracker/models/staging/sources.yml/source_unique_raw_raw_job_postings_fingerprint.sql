
    
    

select
    fingerprint as unique_field,
    count(*) as n_records

from "jobtracker"."public"."raw_job_postings"
where fingerprint is not null
group by fingerprint
having count(*) > 1


