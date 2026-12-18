{#
    Generic test: SCD2 validity windows for the same business key never overlap and
    there is exactly one open ("current") row per key.
    Expects dbt snapshot-style columns (valid_from / valid_to, with valid_to = 9999-12-31 for current rows).
#}
{% test scd2_valid_windows(model, key_column, valid_from='valid_from', valid_to='valid_to') %}
    with ordered as (
        select
            {{ key_column }} as business_key,
            {{ valid_from }} as vf,
            {{ valid_to }} as vt,
            lead({{ valid_from }}) over (partition by {{ key_column }} order by {{ valid_from }}) as next_vf
        from {{ model }}
    ),
    window_breaks as (
        select business_key, 'overlap_or_gap' as issue
        from ordered
        where next_vf is not null and vt <> next_vf
    ),
    currents as (
        select business_key, 'current_row_count_' || count(*) as issue
        from ordered
        group by business_key
        having count(*) filter (where vt = timestamp '9999-12-31') <> 1
    )
    select * from window_breaks
    union all
    select * from currents
{% endtest %}
