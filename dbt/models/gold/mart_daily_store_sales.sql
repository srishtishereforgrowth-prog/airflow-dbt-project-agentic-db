select
    order_date,
    store_id,
    count(distinct order_id) as order_count,
    sum(quantity) as units_sold,
    sum(sales_amount) as sales_amount
from {{ ref("fct_sales") }}
group by order_date, store_id
