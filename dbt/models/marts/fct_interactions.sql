{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='interaction_id',
        on_schema_change='append_new_columns'
    )
}}

with interactions as (

    select * from {{ ref('stg_support__interactions') }}
    where {{ incremental_window('_loaded_dt') }}

),

agents as (

    select * from {{ ref('dim_agents') }}

)

select
    i.interaction_id,
    i.ticket_id,
    i.agent_id,
    -- Point-in-time (SCD2) attributes: the agent's team/skill when the interaction happened.
    a.agent_sk,
    a.team                                   as agent_team_at_interaction,
    a.skill_level                           as agent_skill_at_interaction,
    i.channel,
    i.started_at,
    i.ended_at,
    i.interaction_date,
    i.handle_time_sec,
    i.csat_score,
    i.sentiment,
    i._loaded_dt,
    i._loaded_dt > i.interaction_date       as is_late_arriving
from interactions as i
left join agents as a
    on  i.agent_id = a.agent_id
    and i.started_at >= a.valid_from
    and i.started_at <  a.valid_to
