SELECT
    o.order_date,
    d.year_month,
    d.day_name,
    d.is_weekend,
    o.order_status,
    COUNT(DISTINCT o.order_id) AS total_orders,
    SUM(o.item_count) AS total_items,
    ROUND(SUM(o.total_payment_value), 2) AS total_revenue,
    ROUND(AVG(o.total_payment_value), 2) AS avg_order_value,
    ROUND(SUM(o.total_freight_value), 2) AS total_freight,
    SUM(CASE WHEN o.is_late_delivery THEN 1 ELSE 0 END) AS late_deliveries,
    ROUND(AVG(o.avg_review_score), 2) AS avg_review_score
FROM {{ ref('fct_orders') }} o
LEFT JOIN {{ ref('dim_date') }} d
    ON o.order_date = d.date_key
GROUP BY 1, 2, 3, 4, 5
