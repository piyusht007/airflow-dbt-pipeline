-- Per-ticket rollup of all interactions that have landed as of run_date.
select
    ticket_id,
    count(*)                                         as interaction_count,
    min(started_at)                                  as first_interaction_at,
    max(ended_at)                                    as last_interaction_at,
    sum(handle_time_sec)                             as total_handle_time_sec,
    count(csat_score)                                as csat_responses,
    round(avg(csat_score), 4)                        as avg_csat_score,
    max(_loaded_dt)                                  as last_interaction_loaded_dt
from {{ ref('stg_support__interactions') }}
group by ticket_id
