SELECT *

FROM {{ ref('int_customer_orders') }}

WHERE ABS(
    revenue_difference -
    (source_order_total - calculated_revenue)
) > 0.01
