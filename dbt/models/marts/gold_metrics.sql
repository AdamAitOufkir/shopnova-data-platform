with valid_orders as (
    select *
    from {{ ref('fact_orders') }}
    where status in ('paid', 'shipped')
),
daily as (
    select
        order_date,
        sum(order_value)::decimal(16, 2) as revenue,
        count(*) as order_count,
        avg(order_value)::decimal(16, 2) as average_basket_value
    from valid_orders
    group by order_date
),
cancellations as (
    select
        count(*) filter (where status = 'cancelled') as cancelled_orders,
        count(*) as total_orders
    from {{ ref('fact_orders') }}
)
select
    d.order_date,
    d.revenue,
    d.order_count,
    d.average_basket_value,
    c.cancelled_orders,
    c.total_orders,
    case
        when c.total_orders = 0 then 0
        else c.cancelled_orders::double / c.total_orders
    end as cancellation_rate
from daily d
cross join cancellations c
