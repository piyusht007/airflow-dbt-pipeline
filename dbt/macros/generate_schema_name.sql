{#
    Use the custom schema name verbatim (staging, intermediate, marts, snapshots, reference)
    instead of dbt's default "<target_schema>_<custom_schema>" so the DuckDB catalog reads
    like a warehouse: `marts.fct_tickets` rather than `main_marts.fct_tickets`.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
