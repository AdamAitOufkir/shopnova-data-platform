select
    id as product_id,
    sku,
    name,
    price,
    created_at
from {{ ref('stg_products') }}
