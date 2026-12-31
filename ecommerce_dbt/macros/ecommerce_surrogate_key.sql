{% macro ecommerce_surrogate_key(columns) %}

    MD5(
        CONCAT(
            {% for column in columns %}
                COALESCE(CAST({{ column }} AS VARCHAR), '_dbt_utils_surrogate_key_null_')
                {% if not loop.last %}
                    || '-'
                {% endif %}
            {% endfor %}
        )
    )

{% endmacro %}
