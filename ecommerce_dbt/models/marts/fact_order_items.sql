{{ config(materialized='table') }}

WITH item_summary AS (

    SELECT
        order_id,
        product_id,
        SUM(quantity) AS quantity,
        SUM(line_total) AS line_total,
        SUM(line_total) / NULLIF(SUM(quantity), 0) AS unit_price

    FROM {{ ref('stg_order_items') }}

    GROUP BY order_id, product_id

)

SELECT
    i.order_id,
    p.product_key,
    i.product_id,
    i.quantity,
    i.unit_price,
    i.line_total

FROM item_summary i

LEFT JOIN {{ ref('dim_products') }} p
    ON i.product_id = p.product_id
