with valid_orders as (
    select *
    from {{ ref('fact_orders') }}
    where status in ('paid', 'shipped')
),
customer_items as (
    select
        o.customer_id,
        count(distinct i.product_id) as product_diversity,
        max(o.order_date) as last_order_date
    from valid_orders o
    join {{ ref('fact_order_items') }} i on i.order_id = o.order_id
    group by o.customer_id
),
customer_orders as (
    select
        customer_id,
        count(*) as frequency,
        sum(order_value) as monetary,
        avg(order_value) as average_order_value
    from valid_orders
    group by customer_id
),
observation as (
    select max(order_date) as observation_date
    from {{ ref('fact_orders') }}
)
select
    c.customer_id,
    coalesce(co.frequency, 0) as frequency,
    coalesce(co.monetary, 0)::decimal(16, 2) as monetary,
    coalesce(co.average_order_value, 0)::decimal(16, 2) as average_order_value,
    coalesce(ci.product_diversity, 0) as product_diversity,
    case
        when ci.last_order_date is null then null
        else date_diff('day', ci.last_order_date, observation.observation_date)
    end as recency_days,
    observation.observation_date
from {{ ref('dim_customers') }} c
cross join observation
left join customer_orders co on co.customer_id = c.customer_id
left join customer_items ci on ci.customer_id = c.customer_id
