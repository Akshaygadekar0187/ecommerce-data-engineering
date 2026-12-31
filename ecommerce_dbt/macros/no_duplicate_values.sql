{% macro no_duplicate_values(model, column_name) %}

SELECT
    {{ column_name }},
    COUNT(*) AS duplicate_count

FROM {{ model }}

GROUP BY {{ column_name }}

HAVING COUNT(*) > 1

{% endmacro %}
