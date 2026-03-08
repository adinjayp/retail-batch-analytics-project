-- SCD Type 2: Tracks historical changes to customer records
-- When a customer's city, name, or email changes, a new version is created
-- Old version gets an end date, new version becomes current

{% snapshot snp_customers %}

{{
    config(
        target_schema='snapshots',
        unique_key='customer_id',
        strategy='check',
        check_cols=['full_name', 'email', 'city', 'state', 'country'],
        invalidate_hard_deletes=True
    )
}}

    select
        customer_id,
        full_name,
        email,
        is_valid_email,
        city,
        state,
        country,
        customer_created_at,
        customer_updated_at
    from {{ ref('stg_customers') }}

{% endsnapshot %}
