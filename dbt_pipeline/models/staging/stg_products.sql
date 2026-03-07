-- Cleans raw products: casts types, calculates margin

with source as (
    select * from {{ source('raw', 'products') }}
),

cleaned as (
    select
        trim(product_id)                                    as product_id,
        trim(product_name)                                  as product_name,
        lower(trim(category))                               as category,
        lower(trim(sub_category))                           as sub_category,

        cast(nullif(trim(price), '') as numeric(10,2))      as price,
        cast(nullif(trim(cost), '') as numeric(10,2))       as cost,

        case
            when cast(nullif(trim(price), '') as numeric) > 0
                 and cast(nullif(trim(cost), '') as numeric) > 0
            then round(
                (cast(trim(price) as numeric) - cast(trim(cost) as numeric))
                / cast(trim(price) as numeric) * 100, 2)
            else null
        end as margin_pct,

        case
            when lower(trim(is_active)) in ('true', '1', 'yes') then true
            else false
        end as is_active,

        cast(nullif(trim(created_at), '') as timestamp)     as product_created_at,

        _file_name,
        _load_id,
        _loaded_at

    from source
    where trim(product_id) is not null and trim(product_id) != ''
)

select * from cleaned
