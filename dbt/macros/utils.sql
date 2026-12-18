{# Elapsed time between two timestamps, in fractional minutes / hours. #}
{% macro minutes_between(start_ts, end_ts) -%}
    (date_diff('second', {{ start_ts }}, {{ end_ts }}) / 60.0)
{%- endmacro %}

{% macro hours_between(start_ts, end_ts) -%}
    (date_diff('second', {{ start_ts }}, {{ end_ts }}) / 3600.0)
{%- endmacro %}

{# Deterministic surrogate key from one or more columns (null-safe). #}
{% macro surrogate_key(columns) -%}
    md5(concat_ws('||', {% for c in columns -%}
        coalesce(cast({{ c }} as varchar), '__null__'){% if not loop.last %}, {% endif %}
    {%- endfor %}))
{%- endmacro %}
