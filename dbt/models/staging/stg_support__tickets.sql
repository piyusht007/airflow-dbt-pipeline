with source as (

    select * from {{ source('support_raw', 'tickets') }}
    where dt <= {{ run_date() }}

),

renamed as (

    select
        ticket_id,
        customer_id,
        assigned_agent_id                  as agent_id,
        lower(channel)                     as channel,
        lower(priority)                    as priority,
        lower(category)                    as category,
        lower(status)                      as status,
        cast(created_at as timestamp)      as created_at,
        cast(updated_at as timestamp)      as updated_at,
        cast(resolved_at as timestamp)     as resolved_at,
        cast(dt as date)                   as _loaded_dt
    from source

)

-- CDC feed -> keep the latest version of each ticket as of run_date
select *
from renamed
qualify row_number() over (
    partition by ticket_id
    order by updated_at desc, _loaded_dt desc
) = 1
