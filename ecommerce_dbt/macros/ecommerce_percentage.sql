
{% macro ecommerce_percentage(numerator, denominator, precision=2) %}

    ROUND(
        {{ ecommerce_safe_divide(numerator, denominator) }} * 100,
        {{ precision }}
    )

{% endmacro %}
