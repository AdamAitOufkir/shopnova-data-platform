{% snapshot customer_snapshot %}

{{
    config(
        target_schema='main',
        unique_key='customer_id',
        strategy='check',
        check_cols=['name', 'email']
    )
}}

select
    customer_id,
    name,
    email,
    created_at
from {{ ref('dim_customers') }}

{% endsnapshot %}
