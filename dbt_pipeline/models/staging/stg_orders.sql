-- Cleans raw orders: casts types, standardizes status, adds quality flags

with source as (
    select * from {{ source('raw', 'orders') }}
),

cleaned as (
    select
        trim(order_id)                                      as order_id,
        trim(customer_id)                                   as customer_id,

        cast(nullif(trim(order_date), '') as date)          as order_date,
        cast(nullif(trim(created_at), '') as timestamp)     as order_created_at,
        cast(nullif(trim(updated_at), '') as timestamp)     as order_updated_at,

        lower(trim(status))                                 as order_status,
        cast(nullif(trim(total_amount), '') as numeric(12,2)) as order_total,
        upper(trim(coalesce(currency, 'USD')))              as currency,
        lower(trim(payment_method))                         as payment_method,

        case
            when lower(trim(status)) in ('cancelled', 'refunded') then true
            else false
        end as is_cancelled,

        case
            when trim(order_id) = '' or order_id is null then true
            when trim(order_date) = '' or order_date is null then true
            when cast(nullif(trim(total_amount), '') as numeric) < 0 then true
            else false
        end as _has_quality_issue,

        _file_name,
        _load_id,
        _loaded_at

    from source
    where trim(order_id) is not null and trim(order_id) != ''
)

select * from cleaned
