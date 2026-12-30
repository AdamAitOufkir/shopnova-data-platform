with scored as (
    select
        customer_id,
        recency_days,
        frequency,
        monetary,
        average_order_value,
        product_diversity,
        observation_date,
        -- Quintile scores from 1 to 5, where 5 = best: most recent, most frequent,
        -- highest spend. cume_dist gives tied customers the same score. Customers
        -- without a valid order (null recency) receive the lowest recency score.
        ceil(5 * cume_dist() over (
            order by
                case when recency_days is null then 0 else 1 end,
                recency_days desc
        ))::integer as recency_score,
        ceil(5 * cume_dist() over (order by frequency asc))::integer as frequency_score,
        ceil(5 * cume_dist() over (order by monetary asc))::integer as monetary_score
    from {{ ref('customer_features') }}
)
select
    customer_id,
    recency_days,
    frequency,
    monetary,
    average_order_value,
    product_diversity,
    recency_score,
    frequency_score,
    monetary_score,
    concat(recency_score, frequency_score, monetary_score) as rfm_score,
    case
        when recency_score >= 4 and frequency_score >= 4 and monetary_score >= 4
            then 'champions'
        when recency_score >= 4 and frequency_score >= 3
            then 'loyal'
        when recency_score >= 4 and monetary_score >= 4
            then 'big_spenders'
        when recency_score <= 2 and frequency_score <= 2 and monetary_score <= 2
            then 'at_risk'
        when recency_score <= 2
            then 'needs_attention'
        else 'developing'
    end as segment,
    'rfm-v1' as model_version,
    observation_date as segmentation_date
from scored
