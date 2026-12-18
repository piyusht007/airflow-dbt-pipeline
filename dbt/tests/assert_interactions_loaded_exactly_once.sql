-- Exactly-once guarantee: every interaction that had landed as of run_date appears in the
-- fact table exactly once (no drops from late arrivals, no double counting from duplicates
-- or replays). Rows from partitions after run_date are ignored so the test also holds while
-- backfilling an older day.
{{ config(tags=["dq"]) }}

with expected as (

    select interaction_id
    from {{ ref('stg_support__interactions') }}

),

actual as (

    select interaction_id, count(*) as n
    from {{ ref('fct_interactions') }}
    where _loaded_dt <= {{ run_date() }}
    group by interaction_id

)

select coalesce(e.interaction_id, a.interaction_id) as interaction_id,
       coalesce(a.n, 0) as times_in_fact
from expected as e
full outer join actual as a using (interaction_id)
where coalesce(a.n, 0) <> 1
