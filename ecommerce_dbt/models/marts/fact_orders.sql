
{{ config(materialized='table') }}

SELECT
    o.order_id,
    c.customer_key,
    o.customer_id,

    o.source_order_total,
    o.calculated_revenue,
    o.total_products,
    o.total_quantity,
    o.revenue_difference,

    {{ ecommerce_percentage(
        'o.revenue_difference',
        'o.source_order_total'
    ) }} AS revenue_difference_percentage,

    o.ingestion_timestamp,
    o.ingestion_month,
    o.ingestion_year

FROM {{ ref('int_customer_orders') }} o

LEFT JOIN {{ ref('dim_customers') }} c
    ON o.customer_id = c.customer_id

