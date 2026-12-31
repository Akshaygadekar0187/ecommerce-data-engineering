
{% macro dynamic_null_check(model, required_columns) %}

SELECT *
FROM {{ model }}
WHERE

{% for column in required_columns %}

    {{ column }} IS NULL

    {% if not loop.last %}
        OR
    {% endif %}

{% endfor %}

{% endmacro %}

