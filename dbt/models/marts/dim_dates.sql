with dates as (
    select distinct cast(created_at as date) as date_day
    from {{ ref('stg_orders') }}
)
select
    date_day,
    extract(year from date_day)::integer as year,
    extract(month from date_day)::integer as month,
    extract(day from date_day)::integer as day
from dates
