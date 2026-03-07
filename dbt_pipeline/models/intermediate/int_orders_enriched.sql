with orders as (
    select * from {{ ref('stg_orders') }}
),

customers as (
    select * from {{ ref('stg_customers') }}
),

order_item_agg as (
    select
        order_id,
        count(*)                        as total_line_items,
        sum(quantity)                    as total_quantity,
        sum(line_total)                  as calculated_total,
        count(distinct product_id)       as distinct_products,
        max(discount_pct)                as max_discount_applied
    from {{ ref('stg_order_items') }}
    group by order_id
),

enriched as (
    select
        o.order_id,
        o.order_date,
        o.order_status,
        o.order_total,
        o.currency,
        o.payment_method,
        o.is_cancelled,
        o.order_created_at,
        o.order_updated_at,

        o.customer_id,
        c.full_name                     as customer_name,
        c.email                         as customer_email,
        c.city                          as customer_city,
        c.state                         as customer_state,
        c.country                       as customer_country,
        c.is_valid_email,
        c.customer_created_at,

        coalesce(oi.total_line_items, 0)    as total_line_items,
        coalesce(oi.total_quantity, 0)      as total_quantity,
        coalesce(oi.distinct_products, 0)   as distinct_products,
        coalesce(oi.calculated_total, 0)    as calculated_total,
        oi.max_discount_applied,

        case
            when abs(coalesce(o.order_total, 0) - coalesce(oi.calculated_total, 0)) > 0.01
            then true else false
        end                             as has_total_mismatch,

        o._has_quality_issue,
        current_timestamp               as _loaded_at

    from orders o
    left join customers c on o.customer_id = c.customer_id
    left join order_item_agg oi on o.order_id = oi.order_id
)

select * from enriched
