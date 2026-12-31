{{ no_negative_values(
    ref('stg_orders'),
    'order_total'
) }}
