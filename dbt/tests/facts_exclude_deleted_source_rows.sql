-- Rows deleted at the source must also disappear from the facts.
select 'fact_orders' as fact, f.order_id as id
from {{ ref('fact_orders') }} f
left join {{ ref('stg_orders') }} s on s.id = f.order_id
where s.id is null
union all
select 'fact_order_items' as fact, f.order_item_id as id
from {{ ref('fact_order_items') }} f
left join {{ ref('stg_order_items') }} s on s.id = f.order_item_id
where s.id is null
