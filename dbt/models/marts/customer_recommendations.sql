with customer_products as (
    select distinct
        o.customer_id,
        i.product_id
    from {{ ref('fact_orders') }} o
    join {{ ref('fact_order_items') }} i on i.order_id = o.order_id
    where o.status in ('paid', 'shipped')
),
-- Number of distinct customers who bought both products, across all customers.
product_pairs as (
    select
        a.product_id as purchased_product_id,
        b.product_id as recommended_product_id,
        count(*) as co_purchase_count
    from customer_products a
    join customer_products b
      on a.customer_id = b.customer_id
     and a.product_id <> b.product_id
    group by 1, 2
),
-- Only suggest products the customer has not bought yet.
candidates as (
    select
        c.customer_id,
        p.purchased_product_id,
        p.recommended_product_id,
        p.co_purchase_count
    from customer_products c
    join product_pairs p on p.purchased_product_id = c.product_id
    left join customer_products owned
      on owned.customer_id = c.customer_id
     and owned.product_id = p.recommended_product_id
    where owned.product_id is null
),
ranked as (
    select
        *,
        row_number() over (
            partition by customer_id, purchased_product_id
            order by co_purchase_count desc, recommended_product_id
        ) as recommendation_rank
    from candidates
)
select
    customer_id,
    purchased_product_id,
    recommended_product_id,
    co_purchase_count,
    'co-purchase-v2' as model_version
from ranked
where recommendation_rank <= 5
