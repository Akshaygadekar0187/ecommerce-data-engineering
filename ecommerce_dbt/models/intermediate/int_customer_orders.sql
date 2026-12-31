{{ config(materialized='view') }}

WITH order_items_aggregated AS (

    SELECT
        order_id,
        COUNT(DISTINCT product_id) AS calculated_products,
        SUM(quantity) AS calculated_quantity,
        SUM(line_total) AS calculated_revenue

    FROM {{ ref('stg_order_items') }}

    GROUP BY order_id

),

final AS (

    SELECT
        o.order_id,
        o.customer_id,

        o.order_total AS source_order_total,

        COALESCE(i.calculated_revenue, 0) AS calculated_revenue,

        COALESCE(i.calculated_products, 0) AS total_products,

        COALESCE(i.calculated_quantity, 0) AS total_quantity,

        ROUND(
            o.order_total - COALESCE(i.calculated_revenue, 0),
            2
        ) AS revenue_difference,

        o.ingestion_timestamp,
        o.ingestion_month,
        o.ingestion_year

    FROM {{ ref('stg_orders') }} o

    LEFT JOIN order_items_aggregated i
        ON o.order_id = i.order_id

)

SELECT * FROM final
