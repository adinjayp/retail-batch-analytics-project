-- Cleans raw customers: standardizes names, validates email

with source as (
    select * from {{ source('raw', 'customers') }}
),

cleaned as (
    select
        trim(customer_id)                                   as customer_id,

        initcap(trim(first_name))                           as first_name,
        initcap(trim(last_name))                            as last_name,
        initcap(trim(first_name)) || ' ' ||
            initcap(trim(last_name))                        as full_name,

        lower(trim(email))                                  as email,
        trim(phone)                                         as phone,

        case
            when lower(trim(email)) ~ '^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$'
            then true else false
        end as is_valid_email,

        initcap(trim(city))                                 as city,
        upper(trim(state))                                  as state,
        upper(trim(country))                                as country,

        cast(nullif(trim(created_at), '') as timestamp)     as customer_created_at,
        cast(nullif(trim(updated_at), '') as timestamp)     as customer_updated_at,

        _file_name,
        _load_id,
        _loaded_at

    from source
    where trim(customer_id) is not null and trim(customer_id) != ''
)

select * from cleaned
