-- Gold: Product dimension with sales performance tiers

with products as (
    select * from {{ ref('stg_products') }}
),

performance as (
    select * from {{ ref('int_product_performance') }}
),

final as (
    select
        p.product_id,
        p.product_name,
        p.category,
        p.sub_category,
        p.price,
        p.cost,
        p.margin_pct,
        p.is_active,
        p.product_created_at,

        coalesce(perf.total_orders, 0)          as total_orders,
        coalesce(perf.unique_customers, 0)      as unique_customers,
        coalesce(perf.total_units_sold, 0)      as total_units_sold,
        coalesce(perf.total_revenue, 0)         as total_revenue,
        perf.avg_selling_price,
        perf.first_sold_date,
        perf.last_sold_date,
        coalesce(perf.units_last_30d, 0)        as units_last_30d,
        coalesce(perf.revenue_last_30d, 0)      as revenue_last_30d,

        case
            when coalesce(perf.total_revenue, 0) = 0 then 'no_sales'
            when perf.total_revenue < 500 then 'niche'
            when perf.total_revenue < 5000 then 'standard'
            when perf.total_revenue < 50000 then 'popular'
            else 'bestseller'
        end as sales_tier,

        current_timestamp as _loaded_at

    from products p
    left join performance perf on p.product_id = perf.product_id
)

select * from final
