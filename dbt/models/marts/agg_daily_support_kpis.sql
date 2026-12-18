{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['kpi_date', 'channel'],
        on_schema_change='append_new_columns'
    )
}}

{#
    Daily KPIs per channel. On each incremental run every (kpi_date, channel) inside the
    lookback window is *recomputed from scratch* out of the fact tables and merged on the
    composite key — so replaying a day replaces its numbers instead of adding to them.
#}

{%- set lookback = var('lookback_days', 3) -%}

with tickets as (

    select * from {{ ref('fct_tickets') }}

),

interactions as (

    select * from {{ ref('fct_interactions') }}

),

created as (

    select created_date as kpi_date, channel, count(*) as tickets_created
    from tickets
    group by 1, 2

),

resolved as (

    select
        resolved_date                                         as kpi_date,
        channel,
        count(*)                                              as tickets_resolved,
        count(*) filter (where is_resolution_breached)        as resolution_sla_breaches,
        round(avg(resolution_hours), 4)                       as avg_resolution_hours
    from tickets
    where is_resolved
    group by 1, 2

),

touches as (

    select
        interaction_date                                      as kpi_date,
        channel,
        count(*)                                              as interactions,
        round(avg(handle_time_sec), 4)                        as avg_handle_time_sec,
        count(csat_score)                                     as csat_responses,
        round(avg(csat_score), 4)                             as avg_csat_score,
        count(*) filter (where is_late_arriving)              as late_arriving_interactions
    from interactions
    group by 1, 2

),

combined as (

    select
        coalesce(c.kpi_date, r.kpi_date, t.kpi_date)          as kpi_date,
        coalesce(c.channel, r.channel, t.channel)             as channel,
        coalesce(c.tickets_created, 0)                        as tickets_created,
        coalesce(r.tickets_resolved, 0)                       as tickets_resolved,
        coalesce(r.resolution_sla_breaches, 0)                as resolution_sla_breaches,
        r.avg_resolution_hours,
        coalesce(t.interactions, 0)                           as interactions,
        t.avg_handle_time_sec,
        coalesce(t.csat_responses, 0)                         as csat_responses,
        t.avg_csat_score,
        coalesce(t.late_arriving_interactions, 0)             as late_arriving_interactions
    from created as c
    full outer join resolved as r
        on c.kpi_date = r.kpi_date and c.channel = r.channel
    full outer join touches as t
        on coalesce(c.kpi_date, r.kpi_date) = t.kpi_date
       and coalesce(c.channel, r.channel) = t.channel

)

select
    combined.*,
    case when tickets_resolved > 0
         then round(resolution_sla_breaches / tickets_resolved, 4) end      as resolution_sla_breach_rate,
    avg_handle_time_sec <= ct.target_handle_time_sec                        as is_aht_on_target,
    {{ run_date() }}                                                        as _computed_for_run_date
from combined
left join {{ ref('channel_targets') }} as ct using (channel)
where kpi_date <= {{ run_date() }}
{% if is_incremental() %}
  and kpi_date >= {{ run_date() }} - interval ({{ lookback }}) day
{% endif %}
