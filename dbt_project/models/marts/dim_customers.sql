SELECT
    dbt_scd_id AS customer_sk,
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state,
    updated_at AS source_updated_at,
    dbt_valid_from,
    dbt_valid_to,
    (dbt_valid_to IS NULL) AS is_current
FROM {{ ref('snap_customers_scd2') }}
