SELECT *
FROM {{ ref('int_orders_incremental') }}
WHERE order_total < 0
