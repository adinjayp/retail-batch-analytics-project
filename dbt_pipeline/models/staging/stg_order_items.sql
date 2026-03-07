with source as (
    select * from {{ ref('raw_order_items') }}
),

cleaned as (
    select
        trim(order_item_id)                     as order_item_id,
        trim(order_id)                          as order_id,
        trim(product_id)                        as product_id,
        cast(quantity as int)                   as quantity,
        cast(unit_price as decimal(10,2))       as unit_price,
        cast(discount_pct as decimal(5,2))      as discount_pct,

        round(
            cast(quantity as decimal)
            * cast(unit_price as decimal)
            * (1 - coalesce(cast(discount_pct as decimal), 0) / 100),
            2
        ) as line_total

    from source
    where order_item_id is not null
)

select * from cleaned
