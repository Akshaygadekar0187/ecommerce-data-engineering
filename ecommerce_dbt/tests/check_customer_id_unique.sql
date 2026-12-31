{{ no_duplicate_values(
    ref('dim_customers'),
    'customer_id'
) }}
