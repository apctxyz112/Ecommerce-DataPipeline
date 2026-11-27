{% macro safe_to_timestamp(col) %}
    {%- if target.type == 'snowflake' -%}
        TRY_TO_TIMESTAMP_NTZ({{ col }}::VARCHAR)
    {%- else -%}
        TRY_CAST({{ col }} AS TIMESTAMP)
    {%- endif -%}
{% endmacro %}

{% macro date_diff_days(start_col, end_col) %}
    {%- if target.type == 'snowflake' -%}
        DATEDIFF(day, {{ start_col }}, {{ end_col }})
    {%- else -%}
        DATEDIFF('day', {{ start_col }}, {{ end_col }})
    {%- endif -%}
{% endmacro %}
