SELECT
    dbt_scd_id AS seller_sk,
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state,
    updated_at AS source_updated_at,
    dbt_valid_from,
    dbt_valid_to,
    (dbt_valid_to IS NULL) AS is_current
FROM {{ ref('snap_sellers_scd2') }}
