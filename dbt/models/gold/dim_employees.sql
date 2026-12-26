select
    employee_id,
    store_id,
    nullif(concat_ws(' ', first_name, last_name), '') as employee_name,
    job_title,
    created_timestamp,
    updated_timestamp,
    is_active
from {{ ref("stg_employees") }}
