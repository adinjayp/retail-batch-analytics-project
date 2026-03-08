with source as (
    select * from {{ ref('raw_products') }}
),

cleaned as (
    select
        trim(product_id)                        as product_id,
        trim(product_name)                      as product_name,
        lower(trim(category))                   as category,
        lower(trim(sub_category))               as sub_category,
        cast(price as decimal(10,2))            as price,
        cast(cost as decimal(10,2))             as cost,

        case
            when cast(price as decimal) > 0 and cast(cost as decimal) > 0
            then round((cast(price as decimal) - cast(cost as decimal)) / cast(price as decimal) * 100, 2)
            else null
        end as margin_pct,

        case
            when lower(trim(is_active)) in ('true', '1', 'yes') then true
            else false
        end as is_active,

        cast(created_at as timestamp)           as product_created_at

    from source
    where product_id is not null
)

select * from cleaned
