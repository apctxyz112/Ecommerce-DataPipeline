-- Ensure no delivered order has negative payment or item revenue
SELECT
    order_id,
    total_payment_value,
    items_price
FROM {{ ref('fct_orders') }}
WHERE total_payment_value < 0
   OR items_price < 0
