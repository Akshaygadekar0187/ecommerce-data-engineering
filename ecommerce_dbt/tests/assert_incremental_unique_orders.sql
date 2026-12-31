SELECT
    order_id,
    COUNT(*) AS duplicate_count
FROM {{ ref('int_orders_incremental') }}
GROUP BY order_id
HAVING COUNT(*) > 1
