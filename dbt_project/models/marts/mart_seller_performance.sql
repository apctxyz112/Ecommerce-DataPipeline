SELECT
    s.seller_id,
    s.seller_city,
    s.seller_state,
    COUNT(DISTINCT oi.order_id) AS total_orders,
    COUNT(*) AS total_items_sold,
    ROUND(SUM(oi.price), 2) AS gross_merchandise_value,
    ROUND(SUM(oi.freight_value), 2) AS total_freight_value,
    ROUND(AVG(o.avg_review_score), 2) AS avg_review_score,
    ROUND(
        100.0 * SUM(CASE WHEN o.is_late_delivery THEN 1 ELSE 0 END) / NULLIF(COUNT(DISTINCT oi.order_id), 0),
        2
    ) AS late_delivery_pct
FROM {{ ref('fct_order_items') }} oi
INNER JOIN {{ ref('dim_sellers') }} s
    ON oi.seller_id = s.seller_id AND s.is_current = TRUE
INNER JOIN {{ ref('fct_orders') }} o
    ON oi.order_id = o.order_id
WHERE o.order_status NOT IN ('canceled', 'unavailable')
GROUP BY 1, 2, 3
