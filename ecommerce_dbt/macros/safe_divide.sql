{% macro safe_divide(numerator, denominator, precision=2) %}

    ROUND(
        CAST({{ numerator }} AS DOUBLE)
        /
        NULLIF({{ denominator }}, 0),
        {{ precision }}
    )

{% endmacro %}
