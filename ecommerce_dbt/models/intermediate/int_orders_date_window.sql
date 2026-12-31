
{{ config(materialized='view') }}

SELECT
    order_id,
    customer_id,
    order_total,
    ingestion_timestamp,
    ingestion_month,
    ingestion_year

FROM {{ ref('stg_orders') }}

WHERE

{{ ecommerce_date_filter(
    'ingestion_timestamp',
    var('start_date', '1900-01-01'),
    var('end_date', '2999-12-31')
) }}
