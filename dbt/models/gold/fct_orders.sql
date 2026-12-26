select
    order_id,
    customer_id,
    store_id,
    cast(order_timestamp as date) as order_date,
    order_timestamp,
    payment_method,
    order_status,
    total_amount
from {{ ref("stg_orders") }}
