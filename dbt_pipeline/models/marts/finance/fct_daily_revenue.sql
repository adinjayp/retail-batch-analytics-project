-- Gold: Daily revenue fact table by product category and country

with orders as (
    select * from {{ ref('int_orders_enriched') }}
    where not is_cancelled and not _has_quality_issue
),

order_items as (
    select
        oi.order_id,
        p.category as product_category,
        oi.quantity,
        oi.line_total,
        oi.discount_pct
    from {{ ref('stg_order_items') }} oi
    left join {{ ref('stg_products') }} p on oi.product_id = p.product_id
),

daily_agg as (
    select
        o.order_date                                    as revenue_date,
        coalesce(oi.product_category, 'uncategorized')  as product_category,
        coalesce(o.customer_country, 'unknown')         as country,

        count(distinct o.order_id)          as total_orders,
        count(distinct o.customer_id)       as unique_customers,
        sum(oi.quantity)                    as total_units,
        sum(oi.line_total)                  as gross_revenue,
        avg(o.order_total)                  as avg_order_value,
        avg(oi.discount_pct)                as avg_discount_pct,
        avg(o.total_line_items)             as avg_items_per_order,

        current_timestamp                   as _loaded_at

    from orders o
    left join order_items oi on o.order_id = oi.order_id
    group by
        o.order_date,
        coalesce(oi.product_category, 'uncategorized'),
        coalesce(o.customer_country, 'unknown')
)

select * from daily_agg
