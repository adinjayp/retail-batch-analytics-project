with source as (
    select * from {{ ref('raw_customers') }}
),

cleaned as (
    select
        trim(customer_id)                       as customer_id,
        initcap(trim(first_name))               as first_name,
        initcap(trim(last_name))                as last_name,
        initcap(trim(first_name)) || ' ' ||
            initcap(trim(last_name))            as full_name,
        lower(trim(email))                      as email,
        trim(phone)                             as phone,
        true                                    as is_valid_email,
        initcap(trim(city))                     as city,
        upper(trim(state))                      as state,
        upper(trim(country))                    as country,
        cast(created_at as timestamp)           as customer_created_at,
        cast(updated_at as timestamp)           as customer_updated_at

    from source
    where customer_id is not null
)

select * from cleaned
