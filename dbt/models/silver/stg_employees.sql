with source as (
    select * from {{ source("walmart_bronze", "employees") }}
)

select
    employee_id,
    store_id,
    nullif(trim(first_name), '') as first_name,
    nullif(trim(last_name), '') as last_name,
    lower(nullif(trim(email), '')) as email,
    nullif(trim(job_title), '') as job_title,
    salary,
    created_timestamp,
    updated_timestamp,
    upper(trim(is_active)) as is_active,
    ingestion_timestamp,
    source_table
from source
