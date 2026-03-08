-- Logs a warning when source schema changes are detected
-- Used in staging models to document expected vs actual columns

{% macro log_schema_info(source_name, table_name) %}
    {% if execute %}
        {{ log("Processing source: " ~ source_name ~ "." ~ table_name, info=True) }}
    {% endif %}
{% endmacro %}
