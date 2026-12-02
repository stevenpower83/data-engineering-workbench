{#
    Write-audit-publish.

    The Production job runs in two steps:
      1. dbt build --vars '{wap_audit: true}'   builds and tests every model in <schema>__audit
      2. dbt run                                 publishes to <schema>, only if step 1 passed

    dbt Cloud stops a job at the first failing step, so a failing test never reaches the
    published schema. Otherwise this matches dbt's default: <target schema>[_<custom schema>].
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set base = target.schema if custom_schema_name is none else target.schema ~ '_' ~ (custom_schema_name | trim) -%}
    {%- if var('wap_audit', false) -%}
        {{ base }}__audit
    {%- else -%}
        {{ base }}
    {%- endif -%}
{%- endmacro %}
