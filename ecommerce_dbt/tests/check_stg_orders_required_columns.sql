
{{ dynamic_null_check(
    ref('stg_orders'),
    [
        'order_id',
        'customer_id',
        'order_total',
        'total_products',
        'total_quantity'
    ]
) }}

