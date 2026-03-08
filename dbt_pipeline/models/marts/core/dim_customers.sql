-- Gold: Customer dimension with lifetime metrics, segmentation, and SCD Type 2 history

with current_customers as (
    select * from {{ ref('stg_customers') }}
),

-- SCD Type 2: get snapshot history if available
{% if target.type == 'databricks' %}
customer_history as (
    select
        customer_id,
        count(*) as total_versions,
        min(dbt_valid_from) as first_seen_at,
        max(case when dbt_valid_to is null then 1 else 0 end) as is_current
    from {{ ref('snp_customers') }}
    group by customer_id
),
{% endif %}

order_metrics as (
    select
        customer_id,
        count(*)                                            as lifetime_orders,
        count(case when not is_cancelled then 1 end)        as completed_orders,
        sum(case when not is_cancelled then order_total else 0 end) as lifetime_revenue,
        min(order_date)                                     as first_order_date,
        max(order_date)                                     as last_order_date,
        avg(case when not is_cancelled then order_total end) as avg_order_value
    from {{ ref('int_orders_enriched') }}
    group by customer_id
),

final as (
    select
        c.customer_id,
        c.full_name,
        c.email,
        c.is_valid_email,
        c.city,
        c.state,
        c.country,
        c.customer_created_at,

        coalesce(om.lifetime_orders, 0)     as lifetime_orders,
        coalesce(om.completed_orders, 0)    as completed_orders,
        coalesce(om.lifetime_revenue, 0)    as lifetime_revenue,
        om.first_order_date,
        om.last_order_date,
        om.avg_order_value,

        {% if target.type == 'databricks' %}
        coalesce(ch.total_versions, 1)      as scd_total_versions,
        ch.first_seen_at                    as scd_first_seen_at,
        {% endif %}

        case
            when om.lifetime_orders is null then 'prospect'
            when om.completed_orders = 1 then 'new_buyer'
            when om.completed_orders between 2 and 5 then 'active'
            when om.completed_orders between 6 and 15 then 'loyal'
            when om.completed_orders > 15 then 'vip'
            else 'unknown'
        end as customer_segment,

        case
            when coalesce(om.lifetime_revenue, 0) = 0 then 'no_revenue'
            when om.lifetime_revenue < 100 then 'low'
            when om.lifetime_revenue < 500 then 'medium'
            when om.lifetime_revenue < 2000 then 'high'
            else 'premium'
        end as value_tier,

        current_timestamp as _loaded_at

    from current_customers c
    left join order_metrics om on c.customer_id = om.customer_id
    {% if target.type == 'databricks' %}
    left join customer_history ch on c.customer_id = ch.customer_id
    {% endif %}
)

select * from final
