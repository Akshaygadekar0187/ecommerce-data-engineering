
{% macro ecommerce_date_filter(
    date_column,
    start_date,
    end_date
) %}

    {{ date_column }} >= CAST('{{ start_date }}' AS TIMESTAMPTZ)

    AND

    {{ date_column }} < (
        CAST('{{ end_date }}' AS TIMESTAMPTZ)
        + INTERVAL '1 DAY'
    )

{% endmacro %}
