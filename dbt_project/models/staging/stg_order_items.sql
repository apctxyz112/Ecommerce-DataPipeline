SELECT
    order_id,
    order_item_id,
    product_id,
    seller_id,
    TRY_CAST(shipping_limit_date AS TIMESTAMP) AS shipping_limit_date,
    price,
    freight_value,
    (price + freight_value) AS total_item_value,
    TRY_CAST(updated_at AS TIMESTAMP) AS updated_at,
    _batch_id
FROM {{ source('raw_silver', 'order_items') }}
