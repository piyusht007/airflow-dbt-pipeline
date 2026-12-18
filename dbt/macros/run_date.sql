{#
    Logical processing date ("as-of" date) for a run.

    Every model reads source partitions with `dt <= run_date()`, which is what makes a
    run for day D reproducible: data that landed after D is invisible, so re-running D
    later yields the same result (see docs/BACKFILL.md).
#}
{% macro run_date() -%}
    {%- set rd = var('run_date', none) -%}
    {%- if rd -%}
        cast('{{ rd }}' as date)
    {%- else -%}
        current_date
    {%- endif -%}
{%- endmacro %}


{#
    Partition window for incremental models.

    * First build / --full-refresh: every partition up to run_date.
    * Incremental build: only partitions in [run_date - lookback_days, run_date].

    The window is anchored on run_date (not on max(column) in the target table), so a
    backfill of an *older* day re-processes exactly that day's window and nothing else.
#}
{% macro incremental_window(column, lookback_days=none) -%}
    {%- set lookback = lookback_days if lookback_days is not none else var('lookback_days', 3) -%}
    {%- if is_incremental() -%}
        {{ column }} between {{ run_date() }} - interval ({{ lookback }}) day and {{ run_date() }}
    {%- else -%}
        {{ column }} <= {{ run_date() }}
    {%- endif -%}
{%- endmacro %}


{#
    Filter for full-export ("snapshot-style") sources: keep only the most recent partition
    that had landed as of run_date.
#}
{% macro latest_partition_as_of(relation, partition_column='dt') -%}
    {{ partition_column }} = (
        select max({{ partition_column }})
        from {{ relation }}
        where {{ partition_column }} <= {{ run_date() }}
    )
{%- endmacro %}
