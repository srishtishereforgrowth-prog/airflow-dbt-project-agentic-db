with source as (
    select * from {{ source("walmart_bronze", "customers") }}
)

select
    customer_id,
    nullif(trim(first_name), '') as first_name,
    nullif(trim(last_name), '') as last_name,
    lower(nullif(trim(email), '')) as email,
    nullif(trim(phone), '') as phone,
    nullif(trim(city), '') as city,
    nullif(trim(province), '') as province,
    nullif(trim(country), '') as country,
    created_timestamp,
    updated_timestamp,
    upper(trim(is_active)) as is_active,
    ingestion_timestamp,
    source_table
from source
