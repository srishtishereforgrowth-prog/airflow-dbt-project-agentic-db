with source as (
    select * from {{ source("walmart_bronze", "orders") }}
)

select
    order_id,
    customer_id,
    store_id,
    order_timestamp,
    nullif(trim(payment_method), '') as payment_method,
    nullif(trim(order_status), '') as order_status,
    total_amount,
    created_timestamp,
    updated_timestamp,
    upper(trim(is_active)) as is_active,
    ingestion_timestamp,
    source_table
from source
