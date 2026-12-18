-- Type 2 agent dimension built from the snapshot.
-- The first known version of each agent is opened back to 1900-01-01 so that facts older than
-- the first snapshot still resolve to a row (see "Design trade-offs" in the README).
with history as (

    select
        *,
        row_number() over (partition by agent_id order by dbt_valid_from) as version_number
    from {{ ref('snap_agents') }}

)

select
    {{ surrogate_key(['agent_id', 'dbt_valid_from']) }}      as agent_sk,
    agent_id,
    agent_name,
    team,
    skill_level,
    site,
    is_active,
    version_number,
    case when version_number = 1 then timestamp '1900-01-01'
         else dbt_valid_from end                            as valid_from,
    dbt_valid_to                                            as valid_to,
    dbt_valid_to = timestamp '9999-12-31'                   as is_current
from history
