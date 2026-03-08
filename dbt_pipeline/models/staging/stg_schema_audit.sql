-- Tracks the columns present in each raw seed table
-- Useful for detecting schema drift when source files change

{{ config(materialized='table', schema='staging') }}

{% set tables = ['raw_orders', 'raw_customers', 'raw_products', 'raw_order_items'] %}

{% for table_name in tables %}
    select
        '{{ table_name }}' as source_table,
        column_name,
        data_type,
        ordinal_position,
        current_timestamp as audited_at
    from information_schema.columns
    where table_name = '{{ table_name }}'
    and table_schema = 'raw'
    {% if not loop.last %}union all{% endif %}
{% endfor %}
