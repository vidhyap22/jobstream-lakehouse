
      -- back compat for old kwarg name
  
  
        
            
            
        
    

    

    merge into "jobtracker"."public_marts"."fct_job_postings" as DBT_INTERNAL_DEST
        using "fct_job_postings__dbt_tmp123754171367" as DBT_INTERNAL_SOURCE
        on (
                DBT_INTERNAL_SOURCE.fingerprint = DBT_INTERNAL_DEST.fingerprint
            )

    
    when matched then update set
        "fingerprint" = DBT_INTERNAL_SOURCE."fingerprint","source" = DBT_INTERNAL_SOURCE."source","company" = DBT_INTERNAL_SOURCE."company","title" = DBT_INTERNAL_SOURCE."title","location" = DBT_INTERNAL_SOURCE."location","remote" = DBT_INTERNAL_SOURCE."remote","url" = DBT_INTERNAL_SOURCE."url","description" = DBT_INTERNAL_SOURCE."description","salary_raw" = DBT_INTERNAL_SOURCE."salary_raw","seniority_guess" = DBT_INTERNAL_SOURCE."seniority_guess","days_old" = DBT_INTERNAL_SOURCE."days_old","posted_at" = DBT_INTERNAL_SOURCE."posted_at","scraped_at" = DBT_INTERNAL_SOURCE."scraped_at","has_python" = DBT_INTERNAL_SOURCE."has_python","has_go" = DBT_INTERNAL_SOURCE."has_go","has_rust" = DBT_INTERNAL_SOURCE."has_rust","has_java" = DBT_INTERNAL_SOURCE."has_java","has_k8s" = DBT_INTERNAL_SOURCE."has_k8s","is_data_role" = DBT_INTERNAL_SOURCE."is_data_role","is_backend_role" = DBT_INTERNAL_SOURCE."is_backend_role","is_ml_role" = DBT_INTERNAL_SOURCE."is_ml_role","dbt_updated_at" = DBT_INTERNAL_SOURCE."dbt_updated_at"
    

    when not matched then insert
        ("fingerprint", "source", "company", "title", "location", "remote", "url", "description", "salary_raw", "seniority_guess", "days_old", "posted_at", "scraped_at", "has_python", "has_go", "has_rust", "has_java", "has_k8s", "is_data_role", "is_backend_role", "is_ml_role", "dbt_updated_at")
    values
        ("fingerprint", "source", "company", "title", "location", "remote", "url", "description", "salary_raw", "seniority_guess", "days_old", "posted_at", "scraped_at", "has_python", "has_go", "has_rust", "has_java", "has_k8s", "is_data_role", "is_backend_role", "is_ml_role", "dbt_updated_at")


  