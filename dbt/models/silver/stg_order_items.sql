with source as (
    select * from {{ source("walmart_bronze", "order_items") }}
)

select
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    line_amount,
    created_timestamp,
    updated_timestamp,
    upper(trim(is_active)) as is_active,
    ingestion_timestamp,
    source_table
from source
