with source as (
    select * from {{ source("walmart_bronze", "products") }}
)

select
    product_id,
    nullif(trim(product_name), '') as product_name,
    nullif(trim(category), '') as category,
    nullif(trim(brand), '') as brand,
    price,
    created_timestamp,
    updated_timestamp,
    upper(trim(is_active)) as is_active,
    ingestion_timestamp,
    source_table
from source
