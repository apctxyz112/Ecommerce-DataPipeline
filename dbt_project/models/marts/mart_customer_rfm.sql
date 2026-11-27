WITH customer_orders AS (
    SELECT
        c.customer_unique_id,
        MAX(c.customer_state) AS customer_state,
        MAX(c.customer_city) AS customer_city,
        MAX(o.order_date) AS last_order_date,
        COUNT(DISTINCT o.order_id) AS frequency,
        ROUND(SUM(o.total_payment_value), 2) AS monetary
    FROM {{ ref('fct_orders') }} o
    INNER JOIN {{ ref('dim_customers') }} c
        ON o.customer_id = c.customer_id AND c.is_current = TRUE
    WHERE o.order_status NOT IN ('canceled', 'unavailable')
    GROUP BY c.customer_unique_id
),

max_date AS (
    SELECT MAX(order_date) AS ref_date FROM {{ ref('fct_orders') }}
),

rfm_calc AS (
    SELECT
        co.customer_unique_id,
        co.customer_state,
        co.customer_city,
        co.last_order_date,
        {{ date_diff_days('co.last_order_date', 'md.ref_date') }} AS recency_days,
        co.frequency,
        co.monetary,
        NTILE(5) OVER (ORDER BY {{ date_diff_days('co.last_order_date', 'md.ref_date') }} DESC) AS r_score,
        NTILE(5) OVER (ORDER BY co.frequency ASC) AS f_score,
        NTILE(5) OVER (ORDER BY co.monetary ASC) AS m_score
    FROM customer_orders co
    CROSS JOIN max_date md
)

SELECT
    customer_unique_id,
    customer_state,
    customer_city,
    last_order_date,
    recency_days,
    frequency,
    monetary,
    r_score,
    f_score,
    m_score,
    (r_score + f_score + m_score) AS rfm_total_score,
    CASE
        WHEN r_score >= 4 AND f_score >= 4 AND m_score >= 4 THEN 'Champions'
        WHEN r_score >= 3 AND f_score >= 3 THEN 'Loyal Customers'
        WHEN r_score >= 4 AND f_score <= 2 THEN 'Recent Customers'
        WHEN r_score <= 2 AND m_score >= 4 THEN 'At Risk Big Spenders'
        WHEN r_score <= 2 AND f_score <= 2 THEN 'Hibernating'
        ELSE 'Potential Loyalists'
    END AS rfm_segment
FROM rfm_calc
