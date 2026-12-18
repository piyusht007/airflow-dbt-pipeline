-- Example analysis (compiled, not materialised): `dbt compile -s team_handle_time_point_in_time`.
-- Compares average handle time per team using the team the agent belonged to *at the time of the
-- interaction* (SCD2 point-in-time) versus their *current* team — the difference is exactly the
-- reporting error you get without a Type 2 dimension.
with pit as (

    select agent_team_at_interaction as team, avg(handle_time_sec) as aht_point_in_time, count(*) as n
    from {{ ref('fct_interactions') }}
    group by 1

),

current_team as (

    select a.team, avg(f.handle_time_sec) as aht_current_team
    from {{ ref('fct_interactions') }} as f
    join {{ ref('dim_agents') }} as a on f.agent_id = a.agent_id and a.is_current
    group by 1

)

select pit.team, pit.n, round(pit.aht_point_in_time, 1) as aht_point_in_time,
       round(current_team.aht_current_team, 1) as aht_current_team
from pit
full outer join current_team using (team)
order by 1
