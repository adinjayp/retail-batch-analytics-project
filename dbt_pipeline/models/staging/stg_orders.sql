with source as (
    select * from {{ ref('raw_orders') }}
),

cleaned as (
    select
        trim(order_id)                          as order_id,
        trim(customer_id)                       as customer_id,
        cast(order_date as date)                as order_date,
        cast(created_at as timestamp)           as order_created_at,
        cast(updated_at as timestamp)           as order_updated_at,
        lower(trim(status))                     as order_status,
        cast(total_amount as decimal(12,2))     as order_total,
        upper(trim(coalesce(currency, 'USD')))  as currency,
        lower(trim(payment_method))             as payment_method,

        case
            when lower(trim(status)) in ('cancelled', 'refunded') then true
            else false
        end as is_cancelled,

        case
            when total_amount is not null and cast(total_amount as decimal) < 0 then true
            else false
        end as _has_quality_issue

    from source
    where order_id is not null
)

select * from cleaned
