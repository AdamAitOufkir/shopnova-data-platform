-- A recommendation must be a product the customer has not already bought.
select r.customer_id, r.recommended_product_id
from {{ ref('customer_recommendations') }} r
join {{ ref('fact_orders') }} o on o.customer_id = r.customer_id
join {{ ref('fact_order_items') }} i
  on i.order_id = o.order_id
 and i.product_id = r.recommended_product_id
where o.status in ('paid', 'shipped')
