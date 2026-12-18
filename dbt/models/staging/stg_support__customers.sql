with source as (

    select * from {{ source('support_raw', 'customers') }}
    where {{ latest_partition_as_of(source('support_raw', 'customers')) }}

)

select
    customer_id,
    customer_name,
    lower(email)                        as email,
    lower(segment)                      as segment,
    upper(region)                       as region,
    lower(tier)                         as tier,
    cast(updated_at as timestamp)       as updated_at,
    cast(dt as date)                    as _loaded_dt
from source
