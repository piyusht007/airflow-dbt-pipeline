with source as (

    select * from {{ source('support_raw', 'interactions') }}
    where dt <= {{ run_date() }}

),

renamed as (

    select
        interaction_id,
        ticket_id,
        agent_id,
        lower(channel)                         as channel,
        cast(started_at as timestamp)          as started_at,
        cast(ended_at as timestamp)            as ended_at,
        cast(started_at as date)               as interaction_date,
        cast(handle_time_sec as integer)       as handle_time_sec,
        cast(csat_score as integer)            as csat_score,
        lower(sentiment)                       as sentiment,
        cast(dt as date)                       as _loaded_dt
    from source

)

-- Exact duplicates can arrive in the same partition; keep the first arrival of each id.
select *
from renamed
qualify row_number() over (
    partition by interaction_id
    order by _loaded_dt
) = 1
