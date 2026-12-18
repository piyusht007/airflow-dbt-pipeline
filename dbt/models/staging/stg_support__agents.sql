with source as (

    select * from {{ source('support_raw', 'agents') }}
    where {{ latest_partition_as_of(source('support_raw', 'agents')) }}

)

select
    agent_id,
    agent_name,
    lower(team)                         as team,
    cast(skill_level as integer)        as skill_level,
    lower(site)                         as site,
    cast(is_active as boolean)          as is_active,
    cast(updated_at as timestamp)       as updated_at,
    cast(dt as date)                    as _loaded_dt
from source
