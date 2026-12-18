with tickets as (

    select * from {{ ref('stg_support__tickets') }}

),

interactions as (

    select * from {{ ref('int_interactions__rollup_by_ticket') }}

),

sla as (

    select * from {{ ref('sla_policies') }}

),

joined as (

    select
        t.ticket_id,
        t.customer_id,
        t.agent_id,
        t.channel,
        t.priority,
        t.category,
        t.status,
        t.created_at,
        cast(t.created_at as date)                                        as created_date,
        t.updated_at,
        t.resolved_at,
        cast(t.resolved_at as date)                                       as resolved_date,
        t.status = 'resolved'                                             as is_resolved,

        coalesce(i.interaction_count, 0)                                  as interaction_count,
        coalesce(i.total_handle_time_sec, 0)                              as total_handle_time_sec,
        i.csat_responses,
        i.avg_csat_score,
        i.first_interaction_at,

        {{ minutes_between('t.created_at', 'i.first_interaction_at') }}   as first_response_minutes,
        {{ hours_between('t.created_at', 't.resolved_at') }}              as resolution_hours,

        s.first_response_target_min,
        s.resolution_target_hours,

        -- Everything that can change a ticket's row: a new ticket version or a (late) interaction.
        greatest(t._loaded_dt, coalesce(i.last_interaction_loaded_dt, t._loaded_dt)) as _last_loaded_dt

    from tickets as t
    left join interactions as i using (ticket_id)
    left join sla as s using (priority)

)

select
    *,
    first_response_minutes > first_response_target_min                   as is_first_response_breached,
    case
        when is_resolved then resolution_hours > resolution_target_hours
    end                                                                   as is_resolution_breached
from joined
