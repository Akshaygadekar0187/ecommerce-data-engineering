{{
    config(
        materialized='incremental',
        unique_key='customer_id',
        incremental_strategy='merge',
        merge_exclude_columns=['created_at']
    )
}}

SELECT
    {{ ecommerce_surrogate_key(['customer_id']) }} AS customer_key,
    customer_id,
    CURRENT_TIMESTAMP AS created_at

FROM {{ ref('stg_orders') }}

GROUP BY customer_id
