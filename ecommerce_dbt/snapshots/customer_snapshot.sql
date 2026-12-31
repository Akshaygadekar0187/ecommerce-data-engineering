{% snapshot customer_snapshot %}

{{
    config(
        unique_key='customer_id',
        strategy='check',
        check_cols=['customer_name', 'segment']
    )
}}

SELECT
    customer_id,
    customer_name,
    segment

FROM {{ ref('customer_source') }}

{% endsnapshot %}
