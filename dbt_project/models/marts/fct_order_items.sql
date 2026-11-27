{{
    config(
        materialized='incremental',
        unique_key=['order_id', 'order_item_id'],
        incremental_strategy='merge'
    )
}}

SELECT
    oi.order_id,
    oi.order_item_id,
    oi.product_id,
    oi.seller_id,
    o.customer_id,
    CAST(o.order_purchase_timestamp AS DATE) AS order_date,
    o.order_status,
    oi.shipping_limit_date,
    oi.price,
    oi.freight_value,
    oi.total_item_value,
    oi.updated_at
FROM {{ ref('stg_order_items') }} oi
INNER JOIN {{ ref('stg_orders') }} o
    ON oi.order_id = o.order_id
{% if is_incremental() %}
WHERE oi.updated_at > (SELECT COALESCE(MAX(updated_at), TIMESTAMP '1900-01-01') FROM {{ this }})
{% endif %}
