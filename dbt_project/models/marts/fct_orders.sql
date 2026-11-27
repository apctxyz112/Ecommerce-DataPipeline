{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge'
    )
}}

WITH orders_inc AS (
    SELECT *
    FROM {{ ref('stg_orders') }}
    {% if is_incremental() %}
    WHERE updated_at > (SELECT COALESCE(MAX(updated_at), TIMESTAMP '1900-01-01') FROM {{ this }})
    {% endif %}
),

payments_primary AS (
    SELECT
        order_id,
        payment_type AS primary_payment_type
    FROM {{ ref('stg_order_payments') }}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY payment_sequential ASC) = 1
),

payments_agg AS (
    SELECT
        p.order_id,
        SUM(p.payment_value) AS total_payment_value,
        MAX(p.payment_installments) AS max_installments,
        MAX(pp.primary_payment_type) AS primary_payment_type
    FROM {{ ref('stg_order_payments') }} p
    LEFT JOIN payments_primary pp ON p.order_id = pp.order_id
    GROUP BY p.order_id
),

items_agg AS (
    SELECT
        order_id,
        COUNT(*) AS item_count,
        SUM(price) AS items_price,
        SUM(freight_value) AS total_freight_value
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
),

reviews_agg AS (
    SELECT
        order_id,
        AVG(review_score) AS avg_review_score
    FROM {{ ref('stg_order_reviews') }}
    GROUP BY order_id
)

SELECT
    o.order_id,
    o.customer_id,
    CAST(o.order_purchase_timestamp AS DATE) AS order_date,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    COALESCE(i.item_count, 0) AS item_count,
    COALESCE(i.items_price, 0.0) AS items_price,
    COALESCE(i.total_freight_value, 0.0) AS total_freight_value,
    COALESCE(p.total_payment_value, 0.0) AS total_payment_value,
    COALESCE(p.max_installments, 0) AS max_installments,
    COALESCE(p.primary_payment_type, 'unknown') AS primary_payment_type,
    r.avg_review_score,
    CASE
        WHEN o.order_delivered_customer_date IS NOT NULL AND o.order_purchase_timestamp IS NOT NULL
        THEN {{ date_diff_days('o.order_purchase_timestamp', 'o.order_delivered_customer_date') }}
        ELSE NULL
    END AS delivery_days,
    CASE
        WHEN o.order_delivered_customer_date IS NOT NULL AND o.order_estimated_delivery_date IS NOT NULL
        THEN (o.order_delivered_customer_date > o.order_estimated_delivery_date)
        ELSE FALSE
    END AS is_late_delivery,
    o.updated_at
FROM orders_inc o
LEFT JOIN payments_agg p ON o.order_id = p.order_id
LEFT JOIN items_agg i ON o.order_id = i.order_id
LEFT JOIN reviews_agg r ON o.order_id = r.order_id
