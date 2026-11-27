SELECT
    geolocation_zip_code_prefix AS zip_code_prefix,
    geolocation_lat AS latitude,
    geolocation_lng AS longitude,
    geolocation_city AS city,
    geolocation_state AS state,
    TRY_CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source('raw_silver', 'geolocation') }}
