-- Joining orders and customers on customer_id to aggregate order totals per customer
SELECT
    c.customer_class,
    c.customer_since,
    c.town_city,
    SUM(o.order_total) AS total_order_amount
FROM {{ ref('orders') }} o
JOIN {{ ref('CUSTOMERS') }} c
    ON o.customer_id = c.customer_id
GROUP BY
    c.customer_id,
    c.customer_class,
    c.customer_since,
    c.town_city
