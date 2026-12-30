select
    o.id as order_id,
    o.customer_id,
    cast(o.created_at as date) as order_date,
    o.status,
    o.currency,
    sum(i.line_total) as order_value,
    sum(i.quantity) as item_count
from {{ ref('stg_orders') }} o
join {{ ref('stg_order_items') }} i on i.order_id = o.id
group by 1, 2, 3, 4, 5
