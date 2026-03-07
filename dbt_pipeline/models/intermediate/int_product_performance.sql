-- Silver: Product-level sales metrics aggregated from order items

with order_items as (
    select
        oi.*,
        o.order_date,
        o.is_cancelled,
        o.customer_id
    from {{ ref('stg_order_items') }} oi
    inner join {{ ref('stg_orders') }} o on oi.order_id = o.order_id
    where not o.is_cancelled
),

products as (
    select * from {{ ref('stg_products') }}
),

product_metrics as (
    select
        oi.product_id,
        p.product_name,
        p.category,
        p.sub_category,
        p.price                         as current_price,
        p.cost                          as current_cost,
        p.margin_pct,
        p.is_active,

        count(distinct oi.order_id)      as total_orders,
        count(distinct oi.customer_id)   as unique_customers,
        sum(oi.quantity)                 as total_units_sold,
        sum(oi.line_total)              as total_revenue,
        avg(oi.line_total)              as avg_line_value,
        avg(oi.unit_price)              as avg_selling_price,

        min(oi.order_date)              as first_sold_date,
        max(oi.order_date)              as last_sold_date,

        sum(case when oi.order_date >= current_date - interval '30 days'
            then oi.quantity else 0 end)     as units_last_30d,
        sum(case when oi.order_date >= current_date - interval '30 days'
            then oi.line_total else 0 end)   as revenue_last_30d,

        current_timestamp               as _loaded_at

    from order_items oi
    left join products p on oi.product_id = p.product_id
    group by
        oi.product_id, p.product_name, p.category, p.sub_category,
        p.price, p.cost, p.margin_pct, p.is_active
)

select * from product_metrics
