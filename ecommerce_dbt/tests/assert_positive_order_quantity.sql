SELECT *

FROM {{ ref('fact_order_items') }}

WHERE quantity <= 0
