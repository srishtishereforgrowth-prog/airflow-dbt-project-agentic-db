{{ config(tags=["obt"]) }}

select
    order_item.order_item_id,
    order_item.order_id,
    orders.customer_id,
    nullif(concat_ws(' ', customers.first_name, customers.last_name), '') as customer_name,
    customers.email as customer_email,
    orders.store_id,
    stores.store_name,
    stores.city as store_city,
    cast(orders.order_timestamp as date) as order_date,
    orders.order_timestamp,
    orders.payment_method,
    orders.order_status,
    orders.total_amount as order_total_amount,
    order_item.product_id,
    products.product_name,
    products.category,
    products.brand,
    order_item.quantity,
    order_item.unit_price,
    order_item.line_amount as sales_amount
from {{ ref("stg_order_items") }} as order_item
inner join {{ ref("stg_orders") }} as orders
    on order_item.order_id = orders.order_id
left join {{ ref("stg_customers") }} as customers
    on orders.customer_id = customers.customer_id
left join {{ ref("stg_stores") }} as stores
    on orders.store_id = stores.store_id
left join {{ ref("stg_products") }} as products
    on order_item.product_id = products.product_id
