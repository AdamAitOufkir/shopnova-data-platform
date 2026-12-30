-- co_purchase_count is the number of distinct customers who bought both products.
with purchases as (
    select o.customer_id, i.product_id
    from {{ ref('fact_orders') }} o
    join {{ ref('fact_order_items') }} i on i.order_id = o.order_id
    where o.status in ('paid', 'shipped')
),
expected as (
    select
        a.product_id as purchased_product_id,
        b.product_id as recommended_product_id,
        count(distinct a.customer_id) as customers
    from purchases a
    join purchases b on b.customer_id = a.customer_id
    group by 1, 2
)
select r.*, e.customers
from {{ ref('customer_recommendations') }} r
left join expected e
  on e.purchased_product_id = r.purchased_product_id
 and e.recommended_product_id = r.recommended_product_id
where e.customers is distinct from r.co_purchase_count
