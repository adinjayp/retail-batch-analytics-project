-- Cleans raw order items: casts types, calculates line total with discount

with source as (
    select * from {{ source('raw', 'order_items') }}
),

cleaned as (
    select
        trim(order_item_id)                                 as order_item_id,
        trim(order_id)                                      as order_id,
        trim(product_id)                                    as product_id,

        cast(nullif(trim(quantity), '') as integer)          as quantity,
        cast(nullif(trim(unit_price), '') as numeric(10,2)) as unit_price,
        cast(nullif(trim(discount_pct), '') as numeric(5,2)) as discount_pct,

        round(
            cast(nullif(trim(quantity), '') as numeric)
            * cast(nullif(trim(unit_price), '') as numeric)
            * (1 - coalesce(cast(nullif(trim(discount_pct), '') as numeric), 0) / 100),
            2
        ) as line_total,

        _file_name,
        _load_id,
        _loaded_at

    from source
    where trim(order_item_id) is not null and trim(order_item_id) != ''
)

select * from cleaned
