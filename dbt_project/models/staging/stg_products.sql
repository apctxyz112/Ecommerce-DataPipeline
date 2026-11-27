SELECT
    p.product_id,
    p.product_category_name,
    COALESCE(t.product_category_name_english, p.product_category_name, 'unknown') AS product_category_name_english,
    p.product_name_lenght AS product_name_length,
    p.product_description_lenght AS product_description_length,
    p.product_photos_qty,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm,
    TRY_CAST(p.updated_at AS TIMESTAMP) AS updated_at,
    p._batch_id
FROM {{ source('raw_silver', 'products') }} p
LEFT JOIN {{ source('raw_silver', 'product_category_translation') }} t
    ON p.product_category_name = t.product_category_name
