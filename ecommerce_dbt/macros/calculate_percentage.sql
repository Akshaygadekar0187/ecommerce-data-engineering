{% macro calculate_percentage(part, total, precision=2) %}

    ROUND(
        100.0 * {{ part }}
        / NULLIF({{ total }}, 0),
        {{ precision }}
    )

{% endmacro %}
