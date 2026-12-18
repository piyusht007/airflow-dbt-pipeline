{#
    Generic test: the combination of `combination_of_columns` is unique in the model.
    Used for composite grains such as (kpi_date, channel).
#}
{% test unique_combination_of_columns(model, combination_of_columns) %}
    select {{ combination_of_columns | join(', ') }}, count(*) as n_records
    from {{ model }}
    group by {{ combination_of_columns | join(', ') }}
    having count(*) > 1
{% endtest %}
