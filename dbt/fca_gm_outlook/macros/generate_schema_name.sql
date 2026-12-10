{#
  Use the schema named in dbt_project.yml exactly as written, without dbt's default "<target schema>_" prefix.
  This is what sends staging/intermediate models to adyen_finance_staging and marts to adyen_finance_marts.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
