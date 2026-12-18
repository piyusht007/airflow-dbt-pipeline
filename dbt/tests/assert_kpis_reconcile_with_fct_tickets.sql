-- Reconciliation: the KPI mart must agree with the ticket fact for every day it covers.
-- Catches double counting in the incremental aggregate (e.g. append instead of merge).
{{ config(tags=["dq"]) }}

with fact as (

    select created_date as kpi_date, channel, count(*) as tickets_created
    from {{ ref('fct_tickets') }}
    where created_date <= {{ run_date() }}
    group by 1, 2

),

mart as (

    select kpi_date, channel, tickets_created
    from {{ ref('agg_daily_support_kpis') }}
    where kpi_date <= {{ run_date() }}

)

select
    coalesce(f.kpi_date, m.kpi_date) as kpi_date,
    coalesce(f.channel, m.channel) as channel,
    f.tickets_created as fact_tickets_created,
    m.tickets_created as mart_tickets_created
from fact as f
full outer join mart as m
    on f.kpi_date = m.kpi_date and f.channel = m.channel
where coalesce(f.tickets_created, 0) <> coalesce(m.tickets_created, 0)
