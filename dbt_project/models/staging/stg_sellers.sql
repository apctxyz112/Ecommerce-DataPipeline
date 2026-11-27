SELECT
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state,
    TRY_CAST(updated_at AS TIMESTAMP) AS updated_at,
    _batch_id
FROM {{ source('raw_silver', 'sellers') }}
