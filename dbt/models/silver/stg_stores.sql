with source as (
    select * from {{ source("walmart_bronze", "stores") }}
)

select
    store_id,
    nullif(trim(store_name), '') as store_name,
    nullif(trim(city), '') as city,
    nullif(trim(province), '') as province,
    nullif(trim(country), '') as country,
    created_timestamp,
    updated_timestamp,
    upper(trim(is_active)) as is_active,
    ingestion_timestamp,
    source_table
from source
