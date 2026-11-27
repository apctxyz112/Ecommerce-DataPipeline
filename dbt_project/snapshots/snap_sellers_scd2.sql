{% snapshot snap_sellers_scd2 %}

{{
    config(
        target_schema='snapshots',
        unique_key='seller_id',
        strategy='timestamp',
        updated_at='updated_at',
        invalidate_hard_deletes=True
    )
}}

SELECT
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state,
    updated_at
FROM {{ ref('stg_sellers') }}

{% endsnapshot %}
