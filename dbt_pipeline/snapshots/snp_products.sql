-- SCD Type 2: Tracks price and status changes for products

{% snapshot snp_products %}

{{
    config(
        target_schema='snapshots',
        unique_key='product_id',
        strategy='check',
        check_cols=['price', 'cost', 'is_active', 'category'],
        invalidate_hard_deletes=True
    )
}}

    select
        product_id,
        product_name,
        category,
        sub_category,
        price,
        cost,
        margin_pct,
        is_active,
        product_created_at
    from {{ ref('stg_products') }}

{% endsnapshot %}
