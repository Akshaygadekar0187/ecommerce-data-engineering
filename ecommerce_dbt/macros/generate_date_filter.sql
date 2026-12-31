{% macro generate_date_filter(
    column_name,
    start_date,
    end_date
) %}

    {{ column_name }} >= '{{ start_date }}'
    AND
    {{ column_name }} < '{{ end_date }}'

{% endmacro %}
