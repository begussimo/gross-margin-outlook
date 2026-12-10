{#
  The cutoff date used by the as-of models: the date up to which we treat the world as known.
  - If a date is passed (dbt build --vars '{cutoff_date: "2025-10-31"}'), that date is used. This is how a backtest cutoff is tried out.
  - Otherwise it is the last day of the latest month with reported margin, so every scheduled run rolls forward by itself.
#}
{% macro cutoff_date() -%}
    {%- if var('cutoff_date', '') | length > 0 -%}
        to_date('{{ var("cutoff_date") }}')
    {%- else -%}
        (select last_day(max(report_month)) from {{ ref('stg_financials__company_month') }})
    {%- endif -%}
{%- endmacro %}
