SELECT
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state,
    TRY_CAST(updated_at AS TIMESTAMP) AS updated_at,
    _batch_id
FROM {{ source('raw_silver', 'customers') }}
