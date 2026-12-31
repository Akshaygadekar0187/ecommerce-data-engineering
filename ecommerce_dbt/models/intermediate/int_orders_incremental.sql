
{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge'
    )
}}

WITH source_orders AS (

    SELECT
        order_id,
        customer_id,
        order_total,
        total_products,
        total_quantity,
        ingestion_timestamp,
        ingestion_month,
        ingestion_year

    FROM {{ ref('stg_orders') }}

    {% if is_incremental() %}

        WHERE ingestion_timestamp >= (

            SELECT
                COALESCE(
                    MAX(ingestion_timestamp) - INTERVAL '3 DAY',
                    TIMESTAMPTZ '1900-01-01 00:00:00+00'
                )

            FROM {{ this }}

        )

    {% endif %}

),

ranked_orders AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY ingestion_timestamp DESC
        ) AS row_num

    FROM source_orders

)

SELECT
    order_id,
    customer_id,
    order_total,
    total_products,
    total_quantity,
    ingestion_timestamp,
    ingestion_month,
    ingestion_year

FROM ranked_orders
WHERE row_num = 1
