SELECT *
FROM {{ ref('int_orders_incremental') }}
WHERE
    order_id IS NULL
    OR customer_id IS NULL
    OR order_total IS NULL
    OR ingestion_timestamp IS NULL
