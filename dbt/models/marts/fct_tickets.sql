{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='ticket_id',
        on_schema_change='append_new_columns',
        merge_update_condition='DBT_INTERNAL_SOURCE._last_loaded_dt >= DBT_INTERNAL_DEST._last_loaded_dt'
    )
}}

{#
    Merge with a lookback window:
      * the window re-reads every ticket touched in the last `lookback_days` load dates
        (new ticket versions *or* late-arriving interactions), and upserts on ticket_id;
      * `merge_update_condition` stops an older replay (e.g. backfilling an earlier day after
        a later one has already run) from regressing a ticket to a stale state.
#}

select
    t.ticket_id,
    t.customer_id,
    c.customer_sk,
    c.segment                  as customer_segment_at_creation,
    c.tier                     as customer_tier_at_creation,
    agent_id,
    channel,
    priority,
    category,
    status,
    is_resolved,
    created_at,
    created_date,
    updated_at,
    resolved_at,
    resolved_date,
    interaction_count,
    total_handle_time_sec,
    csat_responses,
    avg_csat_score,
    first_interaction_at,
    first_response_minutes,
    resolution_hours,
    first_response_target_min,
    resolution_target_hours,
    is_first_response_breached,
    is_resolution_breached,
    _last_loaded_dt
from {{ ref('int_tickets__enriched') }} as t
left join {{ ref('dim_customers') }} as c
    on  t.customer_id = c.customer_id
    and t.created_at >= c.valid_from
    and t.created_at <  c.valid_to
where {{ incremental_window('t._last_loaded_dt') }}
