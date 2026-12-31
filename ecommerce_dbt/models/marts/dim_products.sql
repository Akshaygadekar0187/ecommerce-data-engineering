{{ config(materialized='table') }}

SELECT
    {{ dbt_utils.generate_surrogate_key(['product_id']) }} AS product_key,
    product_id,
    MAX(product_title) AS product_title,
    CURRENT_TIMESTAMP AS created_at

FROM {{ ref('stg_order_items') }}

GROUP BY product_id
