select
    customer_id,
    nullif(concat_ws(' ', first_name, last_name), '') as full_name,
    email,
    phone,
    city,
    province,
    country,
    created_timestamp,
    updated_timestamp,
    is_active
from {{ ref("stg_customers") }}
