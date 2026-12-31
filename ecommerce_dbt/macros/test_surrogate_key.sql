{% macro test_surrogate_key() %}

    {% set generated_sql = ecommerce_surrogate_key([
        'customer_id'
    ]) %}

    {% do log(
        "Generated surrogate key SQL: " ~ generated_sql,
        info=True
    ) %}

{% endmacro %}
