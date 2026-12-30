select
    id as order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    line_total
from {{ ref('stg_order_items') }}
