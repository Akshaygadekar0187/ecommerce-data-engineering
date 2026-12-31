{{ config(materialized='view') }}

SELECT
    order_id,
    product_id,
    product_title,
    quantity,
    unit_price,
    line_total,
    ingestion_month,
    ingestion_year

FROM {{ source('silver', 'silver_order_items_source') }}
