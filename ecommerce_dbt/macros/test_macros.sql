{% macro test_ecommerce_safe_divide() %}

    {% set generated_sql =
        ecommerce_safe_divide('100', '0')
    %}

    {% do log(
        "Generated SQL: " ~ generated_sql,
        info=True
    ) %}

{% endmacro %}
