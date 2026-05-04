{#
    Schema-name resolution:
    - prod: respect the model's +schema config (e.g. "staging", "marts").
    - non-prod (dev): ignore +schema and use the target's schema, so each
      developer materializes into their own personal sandbox without
      colliding on shared schema names.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if target.name == 'prod' and custom_schema_name is not none -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        {{ target.schema }}
    {%- endif -%}
{%- endmacro %}
