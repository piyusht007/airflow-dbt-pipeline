-- Type 2 customer dimension built from the snapshot.
-- Point-in-time join: `customer_id = ... and event_ts >= valid_from and event_ts < valid_to`.
-- Latest view: `where is_current`.
with history as (

    select
        *,
        row_number() over (partition by customer_id order by dbt_valid_from) as version_number
    from {{ ref('snap_customers') }}

)

select
    {{ surrogate_key(['customer_id', 'dbt_valid_from']) }}   as customer_sk,
    customer_id,
    customer_name,
    email,
    segment,
    region,
    tier,
    version_number,
    case when version_number = 1 then timestamp '1900-01-01'
         else dbt_valid_from end                            as valid_from,
    dbt_valid_to                                            as valid_to,
    dbt_valid_to = timestamp '9999-12-31'                   as is_current
from history
