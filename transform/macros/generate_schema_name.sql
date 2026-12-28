{#
  By default dbt would call the schemas "main_staging" and "main_marts".
  We want plain "staging" and "marts", so the custom name is used as it is.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name if custom_schema_name else target.schema }}
{%- endmacro %}
