{{ config(materialized='view') }}

SELECT
    order_id,
    customer_id,
    order_total,
    total_products,
    total_quantity,
    ingestion_timestamp,
    ingestion_month,
    ingestion_year

FROM {{ source('silver', 'silver_orders_source') }}
