SELECT
    order_id,
    payment_sequential,
    payment_type,
    payment_installments,
    payment_value,
    TRY_CAST(updated_at AS TIMESTAMP) AS updated_at,
    _batch_id
FROM {{ source('raw_silver', 'order_payments') }}
