{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {%- if target.name == 'dev' -%}
            {%- if custom_schema_name == 'staging' -%}
                nba_staging_dev
            {%- elif custom_schema_name == 'intermediate' -%}
                nba_intermediate_dev
            {%- elif custom_schema_name == 'marts' -%}
                nba_marts_dev
            {%- endif -%}
        {%- elif target.name == 'prod' -%}
            {%- if custom_schema_name == 'staging' -%}
                nba_staging
            {%- elif custom_schema_name == 'intermediate' -%}
                nba_intermediate
            {%- elif custom_schema_name == 'marts' -%}
                nba_marts
            {%- endif -%}
        {%- endif -%}
    {%- endif -%}
{%- endmacro %}