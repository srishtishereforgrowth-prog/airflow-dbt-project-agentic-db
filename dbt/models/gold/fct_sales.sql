select
    order_item.order_item_id,
    order_item.order_id,
    orders.customer_id,
    orders.store_id,
    cast(orders.order_timestamp as date) as order_date,
    order_item.product_id,
    products.category,
    products.brand,
    order_item.quantity,
    order_item.unit_price,
    order_item.line_amount as sales_amount,
    orders.order_status
from {{ ref("stg_order_items") }} as order_item
inner join {{ ref("stg_orders") }} as orders
    on order_item.order_id = orders.order_id
left join {{ ref("stg_products") }} as products
    on order_item.product_id = products.product_id
